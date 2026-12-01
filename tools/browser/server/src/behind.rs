//! `POST /harness/behind`: a room whose log a client of the server itself (`harness#native`)
//! writes and prunes, with a snapshot in the relay, so that a client that registers in it without
//! a cursor is behind the log, and downloads the snapshot to catch up.
//!
//! For `{"room_id", "rows": n, "more": m}`, on a new room of the schema of the snapshots
//! ([`snapshot_schema`](crate::snapshot_schema)) whose lifecycle seals a segment every few
//! operations (`ram_max_ops`), it registers the client, commits the rows `1..=n` of the
//! snapshots, acknowledges the head, which prunes the sealed segments below it, waits until the
//! tail of the log passes the start, stages a snapshot of those rows at the sequence `n` as the
//! snapshot worker of the server (`/rooms/{room}/snapshot/upload`, with the admin secret), commits
//! the rows `n + 1..=n + m`, and deregisters the client; with `"stage": false`, it leaves the
//! snapshot for `/harness/stage` to stage later. It answers
//! `{"head": n + m, "tail": <tail>, "snapshot": n}`. These requests go to the router directly,
//! without the cut of the network: they belong to the test, not to the page.

use crate::{snapshot_of, snapshot_op, text, Harness, ADMIN_SECRET, AUTH_SECRET};
use axum::body::Body;
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE};
use axum::http::{Request, Response, StatusCode};
use serde::Deserialize;
use std::error::Error;
use std::time::Duration;
use tower::ServiceExt;
use zemdb_core::{
    decode_message, encode_message, ClientId, ClientMessage, CorrelationId, MutationId, RoomId,
    SequenceNumber, ServerMessage,
};
use zemdb_server::generate_client_token;

/// The most rows of a room behind the log.
const MAX_ROWS: u64 = 10_000;

/// How long the tail of the log has to pass its start once the head is acknowledged.
const PRUNE_WAIT: Duration = Duration::from_secs(5);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Behind {
    room_id: String,
    rows: u64,
    #[serde(default)]
    more: u64,
    /// Whether the snapshot is staged now; if not, `/harness/stage` stages it later.
    #[serde(default = "now")]
    stage: bool,
}

fn now() -> bool {
    true
}

/// The client of the server in the room, and its requests to the router.
struct Native<'a> {
    harness: &'a Harness,
    room_id: RoomId,
    client_id: ClientId,
    token: String,
    correlation: u64,
}

impl<'a> Native<'a> {
    /// The client `client_id` of the server in `room_id`, with a token of five minutes.
    fn new(
        harness: &'a Harness,
        room_id: &RoomId,
        client_id: &str,
    ) -> Result<Self, Box<dyn Error>> {
        let client_id = ClientId::new(client_id)?;
        let ttl = Duration::from_secs(300);
        let token = generate_client_token(&client_id, room_id, ttl, AUTH_SECRET);
        Ok(Self {
            harness,
            room_id: room_id.clone(),
            client_id,
            token,
            correlation: 0,
        })
    }

    /// Its registration without a cursor.
    fn registration(&self, correlation_id: CorrelationId) -> ClientMessage {
        ClientMessage::RegisterClient {
            correlation_id,
            room_id: self.room_id.clone(),
            client_id: self.client_id.clone(),
            auth_token: self.token.clone(),
            current_seq: None,
            known_incarnation: None,
        }
    }

    /// Registers it without a cursor, in a room whose head is `head`.
    async fn register(&mut self, head: u64) -> Result<(), Box<dyn Error>> {
        let correlation_id = self.correlation_id();
        match self.send(self.registration(correlation_id)).await? {
            ServerMessage::Registered { head_seq, .. } if head_seq.get() == head => Ok(()),
            reply => Err(format!("the registration got {reply:?}, not a head of {head}").into()),
        }
    }

    /// Acknowledges `head`.
    async fn ack(&mut self, head: u64) -> Result<(), Box<dyn Error>> {
        let correlation_id = self.correlation_id();
        let acked = self
            .send(ClientMessage::Ack {
                correlation_id,
                room_id: self.room_id.clone(),
                client_id: self.client_id.clone(),
                ack_seq: SequenceNumber::new(head),
            })
            .await?;
        match acked {
            ServerMessage::AckConfirmed { .. } => Ok(()),
            acked => Err(format!("the ack got {acked:?}").into()),
        }
    }

    async fn deregister(&mut self) -> Result<(), Box<dyn Error>> {
        let correlation_id = self.correlation_id();
        self.send(ClientMessage::DeregisterClient {
            correlation_id,
            room_id: self.room_id.clone(),
            client_id: self.client_id.clone(),
        })
        .await?;
        Ok(())
    }

    /// Sends `message` to its endpoint, with the token of the client, and decodes the reply.
    async fn send(&mut self, message: ClientMessage) -> Result<ServerMessage, Box<dyn Error>> {
        let path = endpoint(&message);
        let request = Request::post(path)
            .header(AUTHORIZATION, format!("Bearer {}", self.token))
            .header(CONTENT_TYPE, "application/octet-stream")
            .body(Body::from(encode_message(&message)?))?;
        let response = self.harness.router.clone().oneshot(request).await?;
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await?;
        Ok(decode_message(&body)?)
    }

    fn correlation_id(&mut self) -> CorrelationId {
        self.correlation += 1;
        CorrelationId::new(self.correlation)
    }

    /// Commits the rows `from..=to` of the snapshots, each at its own sequence: the row `key` at
    /// `head + key`, in a room whose head is `head` before the row `from`.
    async fn commit(&mut self, from: u64, to: u64, head: u64) -> Result<(), Box<dyn Error>> {
        for key in from..=to {
            let seq = head + key;
            let correlation_id = self.correlation_id();
            // Unique in the room, which is new.
            let mut mutation_id = [0; 16];
            mutation_id[..8].copy_from_slice(&key.to_be_bytes());
            let reply = self
                .send(ClientMessage::Commit {
                    correlation_id,
                    room_id: self.room_id.clone(),
                    client_id: self.client_id.clone(),
                    mutation_id: MutationId::new(mutation_id),
                    last_ack_seq: SequenceNumber::new(seq - 1),
                    op: snapshot_op(key),
                })
                .await?;
            match reply {
                ServerMessage::CommitAck { assigned_seq, .. } if assigned_seq.get() == seq => {}
                reply => return Err(format!("the commit of {key} got {reply:?}").into()),
            }
        }
        Ok(())
    }
}

/// The path of the Data Plane endpoint of `message`, as the clients send it.
fn endpoint(message: &ClientMessage) -> String {
    let (room_id, endpoint) = match message {
        ClientMessage::RegisterClient { room_id, .. } => (room_id, "register"),
        ClientMessage::Commit { room_id, .. } => (room_id, "commit"),
        ClientMessage::Ack { room_id, .. } => (room_id, "ack"),
        ClientMessage::DeregisterClient { room_id, .. } => (room_id, "deregister"),
        _ => unreachable!("the client of the server sends no other message"),
    };
    format!("/rooms/{room_id}/{endpoint}")
}

/// `POST /harness/needs`: for `{"room_id", "rows": n}`, a room in which the server asks a client
/// of the page to upload a snapshot. On a room whose schema has the table of the snapshots as its
/// table 0 and whose lifecycle seals a segment every few operations, in which the clients of the
/// page registered and stay `Connected`, with its head at `"head"` (0 by default: a new room), the
/// client of the server itself (`harness#native`) registers, commits the rows `1..=n` after that
/// head, acknowledges the head and deregisters; once those clients acknowledged the head
/// too, which prunes the sealed segments below it, and the tail of the log passed its start,
/// another (`harness#needy`) registers without a cursor and stays: behind the log, with no snapshot
/// in the relay, it needs one, and the server designates a `Connected` client to upload it. It
/// answers `{"tail", "snapshot"}`, the tail of the log and the snapshot that the registration of
/// the second announced (`null`). These requests go to the router directly, without the cut of the
/// network.
pub(crate) async fn needs(harness: &Harness, body: &[u8]) -> Response<Body> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Needs {
        room_id: String,
        rows: u64,
        #[serde(default)]
        head: u64,
    }
    let request = match serde_json::from_slice::<Needs>(body) {
        Ok(request) if request.rows > 0 && request.rows <= MAX_ROWS && request.head <= MAX_ROWS => {
            request
        }
        Ok(_) => return text(StatusCode::BAD_REQUEST, "rows out of range".into()),
        Err(err) => return text(StatusCode::BAD_REQUEST, err.to_string()),
    };
    let needed = async {
        let room_id = RoomId::new(request.room_id)?;
        let mut native = Native::new(harness, &room_id, "harness#native")?;
        let (head, rows) = (request.head, request.rows);
        native.register(head).await?;
        native.commit(1, rows, head).await?;
        native.ack(head + rows).await?;
        native.deregister().await?;
        let tail = pruned(harness, &room_id).await?;
        let mut needy = Native::new(harness, &room_id, "harness#needy")?;
        let correlation_id = needy.correlation_id();
        let reply = needy.send(needy.registration(correlation_id)).await?;
        match reply {
            ServerMessage::Registered {
                active_snapshot_seq,
                ..
            } => Ok::<_, Box<dyn Error>>(format!(
                r#"{{"tail": {tail}, "snapshot": {}}}"#,
                active_snapshot_seq.map_or("null".to_string(), |seq| seq.to_string())
            )),
            reply => Err(format!("the registration got {reply:?}").into()),
        }
    };
    match needed.await {
        Ok(answer) => text(StatusCode::OK, answer),
        Err(err) => text(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
    }
}

/// `POST /harness/stage`: stages the snapshot of the rows `1..=rows` at the sequence `rows` in
/// the room `{"room_id", "rows"}`, which `/harness/behind` left without it (`"stage": false`).
pub(crate) async fn stage_later(harness: &Harness, body: &[u8]) -> Response<Body> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Stage {
        room_id: String,
        rows: u64,
    }
    let request = match serde_json::from_slice::<Stage>(body) {
        Ok(request) if request.rows > 0 && request.rows <= MAX_ROWS => request,
        Ok(_) => return text(StatusCode::BAD_REQUEST, "rows out of range".into()),
        Err(err) => return text(StatusCode::BAD_REQUEST, err.to_string()),
    };
    let staged = async {
        stage(harness, &RoomId::new(request.room_id)?, request.rows).await?;
        Ok::<_, Box<dyn Error>>(())
    };
    match staged.await {
        Ok(()) => text(StatusCode::OK, "staged".into()),
        Err(err) => text(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
    }
}

pub(crate) async fn behind(harness: &Harness, body: &[u8]) -> Response<Body> {
    let request = match serde_json::from_slice::<Behind>(body) {
        Ok(request) if request.rows > 0 && request.rows + request.more <= MAX_ROWS => request,
        Ok(_) => return text(StatusCode::BAD_REQUEST, "rows out of range".into()),
        Err(err) => return text(StatusCode::BAD_REQUEST, err.to_string()),
    };
    match made(harness, request).await {
        Ok(answer) => text(StatusCode::OK, answer),
        Err(err) => text(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
    }
}

async fn made(harness: &Harness, request: Behind) -> Result<String, Box<dyn Error>> {
    let room_id = RoomId::new(request.room_id)?;
    let mut native = Native::new(harness, &room_id, "harness#native")?;
    native.register(0).await?;
    let (rows, more) = (request.rows, request.more);
    native.commit(1, rows, 0).await?;
    native.ack(rows).await?;
    let tail = pruned(harness, &room_id).await?;
    if request.stage {
        stage(harness, &room_id, rows).await?;
    }
    native.commit(rows + 1, rows + more, 0).await?;
    native.deregister().await?;
    Ok(format!(
        r#"{{"head": {}, "tail": {tail}, "snapshot": {rows}}}"#,
        rows + more
    ))
}

/// The tail of the log of `room_id`, once it passed the start, through the Control Plane.
async fn pruned(harness: &Harness, room_id: &RoomId) -> Result<u64, Box<dyn Error>> {
    let deadline = tokio::time::Instant::now() + PRUNE_WAIT;
    loop {
        let request = Request::get(format!("/admin/rooms/{room_id}"))
            .header(AUTHORIZATION, format!("Bearer {ADMIN_SECRET}"))
            .body(Body::empty())?;
        let response = harness.router.clone().oneshot(request).await?;
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await?;
        let room: serde_json::Value = serde_json::from_slice(&body)?;
        let tail = room["tail_seq"].as_u64().unwrap_or(0);
        if tail > 1 {
            return Ok(tail);
        }
        if tokio::time::Instant::now() > deadline {
            return Err(format!("the log of the room was not pruned: {room}").into());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Stages the snapshot of the rows `1..=rows` at the sequence `rows`, as the snapshot worker.
async fn stage(harness: &Harness, room_id: &RoomId, rows: u64) -> Result<(), Box<dyn Error>> {
    let snapshot = snapshot_of(rows).await?;
    let request = Request::post(format!("/rooms/{room_id}/snapshot/upload"))
        .header(AUTHORIZATION, format!("Bearer {ADMIN_SECRET}"))
        .header(CONTENT_TYPE, "application/octet-stream")
        .header("x-snapshot-head-seq", rows.to_string())
        .body(Body::from(snapshot))?;
    let response = harness.router.clone().oneshot(request).await?;
    let body = axum::body::to_bytes(response.into_body(), usize::MAX).await?;
    match decode_message::<ServerMessage>(&body)? {
        ServerMessage::SnapshotStaged { .. } => Ok(()),
        reply => Err(format!("the snapshot was not staged: {reply:?}").into()),
    }
}
