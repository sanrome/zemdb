//! The native clients of the harness, `POST /harness/native/...`: each a `ZemdbClient` of
//! `zemdb-client` over a `MemoryStorageEngine`, with tokens of the server, in `Manual`, whose
//! requests go to the router in this process, without the cut of the network: they belong to the
//! test, as those of [`behind`](crate::behind). By its name, in the table `users` of its room:
//! - `open` `{"name", "room_id"}`: opens the client and its room, once: the open of a name that is
//!   open is that client;
//! - `write` `{"name", "rows": [[id, "name"], ...], "background"}`: inserts each row, one after
//!   another, once the write before is confirmed; in the background (`"background": true`), it
//!   answers at once, and `rows` waits for them;
//! - `rows` `{"name", "head"}`: once its writes in the background ended, syncs until its replica
//!   reaches `head`, within [`ROWS_WAIT`], and answers `{"head", "rows": [[id, "name"], ...]}`;
//! - `close` `{"name"}`: shuts it down.
//!
//! Each opens its room with an anchor beside it, another client that registers in the room at 0
//! and never syncs, and closes it with it. The server prunes the log, on each `Ack`, down to the
//! lowest cursor of the clients connected (its sealed segments: by default, each of 1000
//! operations, as in `accept_cut`); the first heartbeat of a client goes at a random
//! instant of its interval, and an `Ack` of its head follows it. Without the anchor, a native
//! client alone in its room whose first heartbeat came while it wrote, before a tab registered,
//! would prune the log down to its head: the tab would register behind the log, and wait for a
//! snapshot that the native client, in `Manual`, hears it should upload only at its next
//! heartbeat, a minute later. A tab that registers once the native client wrote has to get its
//! rows from the log, by syncing, as the steps check.

use crate::{text, Harness, AUTH_SECRET};
use async_trait::async_trait;
use axum::body::Body;
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE};
use axum::http::{Request, Response, StatusCode};
use axum::Router;
use serde::Deserialize;
use serde_json::json;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tower::ServiceExt;
use zemdb_client::{
    endpoint, ClientConfig, Freshness, MemoryMetadata, RoomHandle, Row, Scan, TokenError,
    TokenProvider, TransportClient, TransportError, ZemdbClient,
};
use zemdb_core::id::{ClientId, RoomId};
use zemdb_core::{encode_message, ClientMessage, Value};
use zemdb_server::generate_client_token;
use zemdb_storage::MemoryStorageEngine;

/// How long `rows` may sync until the replica reaches the head it asks for.
const ROWS_WAIT: Duration = Duration::from_secs(20);

/// The native clients of the harness, by name.
#[derive(Default)]
pub(crate) struct Natives(Mutex<HashMap<String, Arc<Native>>>);

struct Native {
    client: ZemdbClient,
    room: RoomHandle,
    /// The anchor of its room ([`Natives`]), with the handle of its room, which keeps it open.
    anchor: (ZemdbClient, RoomHandle),
    background: Mutex<Option<JoinHandle<Result<(), String>>>>,
}

/// The transport of a native client: the router of the server, in this process.
#[derive(Clone)]
struct InProcess(Router);

impl fmt::Debug for InProcess {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("InProcess")
    }
}

#[async_trait]
impl TransportClient for InProcess {
    async fn send(&self, message: &ClientMessage, token: &str) -> Result<Vec<u8>, TransportError> {
        let failed = |err: &dyn fmt::Display| TransportError(err.to_string());
        let body = encode_message(message).map_err(|err| failed(&err))?;
        let request = Request::post(endpoint(message))
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .header(CONTENT_TYPE, "application/octet-stream")
            .body(Body::from(body))
            .map_err(|err| failed(&err))?;
        let response = match self.0.clone().oneshot(request).await {
            Ok(response) => response,
            Err(never) => match never {},
        };
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await;
        Ok(body.map_err(|err| failed(&err))?.to_vec())
    }
}

/// The tokens of a native client, as `/harness/token` gives them.
#[derive(Debug)]
struct Tokens;

#[async_trait]
impl TokenProvider for Tokens {
    async fn token(&self, client_id: &ClientId, room_id: &RoomId) -> Result<String, TokenError> {
        let ttl = Duration::from_secs(300);
        Ok(generate_client_token(client_id, room_id, ttl, AUTH_SECRET))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Asked {
    name: String,
    room_id: Option<String>,
    #[serde(default)]
    rows: Vec<(i64, String)>,
    #[serde(default)]
    background: bool,
    head: Option<u64>,
}

fn failed(err: impl fmt::Display) -> Response<Body> {
    text(StatusCode::INTERNAL_SERVER_ERROR, err.to_string())
}

impl Natives {
    pub(crate) async fn route(
        &self,
        harness: &Harness,
        route: &str,
        body: &[u8],
    ) -> Response<Body> {
        let asked = match serde_json::from_slice::<Asked>(body) {
            Ok(asked) => asked,
            Err(err) => return text(StatusCode::BAD_REQUEST, err.to_string()),
        };
        if route == "open" {
            return self.open(harness, asked).await;
        }
        let native = self.0.lock().await.get(&asked.name).cloned();
        let Some(native) = native else {
            return text(
                StatusCode::NOT_FOUND,
                format!("no native client {}", asked.name),
            );
        };
        match route {
            "write" if asked.background => {
                let writing = tokio::spawn(write(native.room.clone(), asked.rows));
                *native.background.lock().await = Some(writing);
                text(StatusCode::ACCEPTED, String::new())
            }
            "write" => match write(native.room.clone(), asked.rows).await {
                Ok(()) => text(StatusCode::OK, String::new()),
                Err(err) => failed(err),
            },
            "rows" => native.rows(asked.head.unwrap_or(0)).await,
            "close" => {
                self.0.lock().await.remove(&asked.name);
                let shut = native.client.shutdown().await;
                match shut.and(native.anchor.0.shutdown().await) {
                    Ok(()) => text(StatusCode::OK, String::new()),
                    Err(err) => failed(err),
                }
            }
            _ => text(StatusCode::NOT_FOUND, format!("no route native/{route}")),
        }
    }

    async fn open(&self, harness: &Harness, asked: Asked) -> Response<Body> {
        let mut natives = self.0.lock().await;
        if natives.contains_key(&asked.name) {
            return text(StatusCode::OK, String::new());
        }
        let room_id = asked.room_id.as_deref().map(RoomId::new);
        let Some(Ok(room_id)) = room_id else {
            return text(StatusCode::BAD_REQUEST, "no valid room_id".to_string());
        };
        let mut config = ClientConfig::new("harness");
        config.freshness = Freshness::Manual;
        config.heartbeat_interval = Duration::from_secs(59);
        // The anchor registers first, at 0, before the native client can write.
        let anchor = match enter(harness, config.clone(), &room_id).await {
            Ok(anchor) => anchor,
            Err(err) => return failed(err),
        };
        let (client, room) = match enter(harness, config, &room_id).await {
            Ok(entered) => entered,
            Err(err) => {
                drop(anchor.0.shutdown().await);
                return failed(err);
            }
        };
        let background = Mutex::default();
        let native = Native {
            client,
            room,
            anchor,
            background,
        };
        natives.insert(asked.name, Arc::new(native));
        text(StatusCode::OK, String::new())
    }
}

/// A client of `config` over the router of the harness, and its room `room_id`, open, which
/// registers it, at the head of its replica: 0.
async fn enter(
    harness: &Harness,
    config: ClientConfig,
    room_id: &RoomId,
) -> Result<(ZemdbClient, RoomHandle), zemdb_client::ClientError> {
    let transport = InProcess(harness.router.clone());
    let (storage, metadata) = (MemoryStorageEngine::new(), MemoryMetadata::default());
    let client = ZemdbClient::open(config, storage, metadata, transport, Tokens, None).await?;
    match client.room(room_id.clone()).await {
        Ok(room) => Ok((client, room)),
        Err(err) => {
            drop(client.shutdown().await);
            Err(err)
        }
    }
}

impl Native {
    async fn rows(&self, head: u64) -> Response<Body> {
        if let Some(writing) = self.background.lock().await.take() {
            match writing.await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => return failed(format!("a write in the background: {err}")),
                Err(err) => return failed(err),
            }
        }
        let started = Instant::now();
        loop {
            if let Err(err) = self.room.sync().await {
                return failed(err);
            }
            let reached = match self.room.status().await {
                Ok(status) => status.head_seq.get(),
                Err(err) => return failed(err),
            };
            if reached >= head {
                break;
            }
            if started.elapsed() > ROWS_WAIT {
                let waited = format!("the native client reached the head {reached}, not {head}");
                return text(StatusCode::GATEWAY_TIMEOUT, waited);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let read = async {
            let head = self.room.status().await?.head_seq.get();
            let rows = self.room.table("users")?.scan(&Scan::new()).await?;
            Ok::<_, zemdb_client::ClientError>((head, rows))
        };
        let (head, rows) = match read.await {
            Ok(read) => read,
            Err(err) => return failed(err),
        };
        let rows: Result<Vec<_>, String> = rows.iter().map(pair).collect();
        match rows {
            Ok(rows) => text(
                StatusCode::OK,
                json!({ "head": head, "rows": rows }).to_string(),
            ),
            Err(err) => failed(err),
        }
    }
}

/// Inserts `rows` in the table `users` of `room`, one after another.
async fn write(room: RoomHandle, rows: Vec<(i64, String)>) -> Result<(), String> {
    let users = room.table("users").map_err(|err| err.to_string())?;
    for (id, name) in rows {
        let row = Row::new()
            .with("id", Value::Int(id))
            .with("name", Value::from(name.as_str()));
        let written = users.insert(&row).await;
        written.map_err(|err| format!("the row {id}: {err}"))?;
    }
    Ok(())
}

/// The id and the name of a row of `users`.
fn pair(row: &Row) -> Result<(i64, String), String> {
    match (row.get("id"), row.get("name")) {
        (Some(Value::Int(id)), Some(Value::String(name))) => Ok((*id, name.to_string())),
        _ => Err(format!("a row of users is {row:?}")),
    }
}
