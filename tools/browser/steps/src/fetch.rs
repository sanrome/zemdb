//! The suite `fetch`: the transport of the browser (`zemdb_client::FetchTransport`), over `fetch`,
//! against the real router of the test server, and the client over it, on the engine and the
//! metadata of the OPFS, under `harness/fetch-{run}/`. Each step reaches the router through a via of
//! the test server (`server/src/via.rs`), which records each request (its endpoint, its method, its
//! token, its cookies, the length of its body and of its response, and when it came) and gives the
//! faults of the step: responses that announce or bring more than a frame, that are silent or slow,
//! event streams with their blocks split or joined, refusals and delays. A room behind the log, with
//! a snapshot in the relay, comes from `/harness/behind`, and one in which the server asks the
//! client to upload a snapshot, from `/harness/needs`.
//!
//! The transport measures its timeouts with the clock of the browser, with an idle timeout of
//! [`IDLE_MS`]: a timeout never comes before its time, and each one, a single interval, has the
//! wide margin of the suite `client` ([`LATE_MS`]) after it, for a moment in which the machine
//! stalls; the median of the timeouts of a step has its narrow one ([`MEDIAN_LATE_MS`]), which a
//! timeout of twice its time misses. What a step checks of the worker (its retries and its permits)
//! has margins of its own, which say why. Each step fails if it does not end within [`LIMIT_MS`].

use crate::client::{
    client, engine, gaps, insert, median, note, room_id, schema, LATE_MS, MEDIAN_LATE_MS,
};
use crate::files::check;
use crate::js::{describe, failed, now, sleep, within};
use crate::server::{fetch, harness, set_network};
use async_trait::async_trait;
use futures::StreamExt;
use serde_json::{json, Value as Json};
use std::cell::{Cell, RefCell};
use std::collections::HashSet;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;
use wasm_bindgen::prelude::*;
use wasm_bindgen::JsCast;
use wasm_bindgen_futures::JsFuture;
use web_sys::ReadableStreamDefaultReader;
use zemdb_client::{
    endpoint, Client, ClientConfig, ClientError, EventStream, FetchTransport, FetchTransportConfig,
    FileMetadata, Freshness, MemoryMetadata, RoomHandle, Scan, TokenError, TokenProvider,
    TransportClient, ZemdbClient,
};
use zemdb_core::{
    decode_message, encode_message, ClientId, ClientMessage, CompactRow, CorrelationId, MutationId,
    Operation, PrimaryKey, RoomId, SequenceNumber, ServerMessage, Value, MAX_FRAME_SIZE,
};
use zemdb_storage::MemoryStorageEngine;

/// The longest a step of the suite may take.
const LIMIT_MS: i32 = 20_000;

/// The idle timeout of the transports of the steps that measure it, in milliseconds.
const IDLE_MS: f64 = 300.0;

/// The longest a step waits for what it expects to come, in milliseconds.
const WAIT_MS: f64 = 5000.0;

/// The longest the event stream may take to open, in milliseconds: well before the first
/// keep-alive of the server (15 s), with which it would open in a browser that gives a response
/// only once its body brings something, without the comment that the server sends at once.
const OPEN_MS: f64 = 1000.0;

/// The comment with which the server opens an event stream.
const OPENING: &str = ": open\n\n";

/// The bytes of a response that announces or brings more than a frame: twice a frame.
const LONG: usize = 2 * MAX_FRAME_SIZE;

/// The most bytes of such a response that the connection takes beyond what the transport reads of
/// it before the transport aborts it: the buffers of the browser and of the system, at the pace
/// at which the test server writes it (64 KiB every 10 ms).
const SLACK: usize = 4 << 20;

/// The life, in seconds, of the tokens of `fetch_abort_by_hand`, which may leave a stream open if
/// it fails: the server ends the stream then, and the step waits for it before it ends, so that the
/// steps after it do not find the connections of the origin taken.
const BY_HAND_TTL_SECS: u64 = 12;

/// The life, in seconds, of the tokens of `fetch_streams_swapped`, which may leave streams open if
/// it fails, as [`BY_HAND_TTL_SECS`]: long enough that its swaps end well before they expire, since a
/// stream left open is let go then, and the step would not see it.
const SWAPPED_TTL_SECS: u64 = 20;

thread_local! {
    /// The client of the acceptance, which the step keeps open across the reload, with the worker
    /// of its room.
    static HELD: RefCell<Option<(ZemdbClient, RoomHandle)>> = const { RefCell::new(None) };
}

pub(crate) fn fail(what: impl AsRef<str>) -> JsError {
    JsError::new(what.as_ref())
}

/// The directory of the scenario `name` of the run, relative to the root of the OPFS.
fn scenario(run: &str, name: &str) -> PathBuf {
    PathBuf::from(format!("harness/fetch-{run}/{name}"))
}

/// The room `name` of the run, created through the Control Plane with the schema of the suite
/// (that of the snapshots of the test server) and `lifecycle`.
async fn create_room(run: &str, name: &str, lifecycle: Json) -> Result<RoomId, JsError> {
    let id = format!("f-{run}-{name}");
    let schema = serde_json::to_value(schema()).map_err(|err| fail(err.to_string()))?;
    let declared = json!({ "schema_id": id, "schema": schema });
    harness("/harness/admin/schemas", declared, 201).await?;
    let room = json!({ "room_id": id, "schema_id": id, "lifecycle": lifecycle });
    harness("/harness/admin/rooms", room, 201).await?;
    room_id(&id)
}

/// A via of the test server with `faults`: the path under which the router is.
pub(crate) async fn via(id: &str, faults: Json) -> Result<String, JsError> {
    harness("/harness/fault", json!({ "id": id, "faults": faults }), 204).await?;
    Ok(format!("/harness/via/{id}"))
}

/// What the via `id` saw.
pub(crate) async fn seen(id: &str) -> Result<Json, JsError> {
    let saw = harness("/harness/fault/check", json!({ "id": id }), 200).await?;
    serde_json::from_str(&saw).map_err(|err| fail(err.to_string()))
}

/// The requests of `endpoint` that a via saw, in the order they came.
pub(crate) fn of<'a>(saw: &'a Json, endpoint: &str) -> Vec<&'a Json> {
    let requests = saw["requests"].as_array().into_iter().flatten();
    requests
        .filter(|request| request["endpoint"] == endpoint)
        .collect()
}

/// How many requests of `endpoint` a via has in flight now (`in_flight`), or had at most at once
/// (`max_in_flight`).
fn flight(saw: &Json, which: &str, endpoint: &str) -> u64 {
    saw[which][endpoint].as_u64().unwrap_or(0)
}

/// When the requests of `endpoint` came, in milliseconds of the test server.
fn times(saw: &Json, endpoint: &str) -> Vec<f64> {
    of(saw, endpoint)
        .iter()
        .filter_map(|request| request["at"].as_f64())
        .collect()
}

fn authorization(request: &Json) -> Option<&str> {
    request["authorization"].as_str()
}

/// A transport to `url` with an idle timeout of `idle_ms` and at most `max_streams` streams.
pub(crate) fn transport(
    url: &str,
    idle_ms: f64,
    max_streams: u32,
) -> Result<FetchTransport, JsError> {
    let mut config = FetchTransportConfig::new(url);
    config.idle_timeout = Duration::from_secs_f64(idle_ms / 1000.0);
    config.max_streams = max_streams;
    FetchTransport::new(config).map_err(client("FetchTransport::new"))
}

/// The tokens of the test server, each one new, as a backend issues them: how many it gave.
#[derive(Debug, Clone, Default)]
pub(crate) struct Tokens(Rc<Cell<u32>>);

impl Tokens {
    fn given(&self) -> u32 {
        self.0.get()
    }
}

#[async_trait(?Send)]
impl TokenProvider for Tokens {
    async fn token(&self, client_id: &ClientId, room_id: &RoomId) -> Result<String, TokenError> {
        let given = self.0.get() + 1;
        self.0.set(given);
        // Each with another expiry, so that each one is another token.
        let ttl = 300 + u64::from(given);
        let asked = json!({
            "client_id": client_id.as_str(),
            "room_id": room_id.as_str(),
            "ttl_secs": ttl,
        });
        let token = harness("/harness/token", asked, 200).await;
        token.map_err(|err| TokenError(describe(&JsValue::from(err))))
    }
}

/// The tokens of the test server that expire after so many seconds.
#[derive(Debug, Clone, Copy)]
struct Expiring(u64);

#[async_trait(?Send)]
impl TokenProvider for Expiring {
    async fn token(&self, client_id: &ClientId, room_id: &RoomId) -> Result<String, TokenError> {
        let asked = json!({
            "client_id": client_id.as_str(),
            "room_id": room_id.as_str(),
            "ttl_secs": self.0,
        });
        let token = harness("/harness/token", asked, 200).await;
        token.map_err(|err| TokenError(describe(&JsValue::from(err))))
    }
}

impl Expiring {
    /// Waits until a token that came at `issued` (a time of [`now`]) expired, and 2 s more, so that
    /// the server ended the streams that a failed step left open with it.
    async fn outlive(self, issued: f64) -> Result<(), JsError> {
        let left = issued + (self.0 + 2) as f64 * 1000.0 - now()?;
        if left > 0.0 {
            sleep(left.ceil() as i32).await?;
        }
        Ok(())
    }
}

/// Allocates 384 MiB, 8 MiB at a time with a pause after each, and lets them go, as an application
/// that allocates memory: the collector of the browser runs meanwhile.
async fn collect() -> Result<(), JsError> {
    let source = "return (async () => { for (let i = 0; i < 48; i++) { new ArrayBuffer(8 << 20); \
                  await new Promise((done) => setTimeout(done, 5)); } })();";
    let promise = js_sys::Function::new_no_args(source).call0(&JsValue::NULL);
    let promise: js_sys::Promise = promise.map_err(failed("collect"))?.unchecked_into();
    JsFuture::from(promise).await.map_err(failed("collect"))?;
    Ok(())
}

/// The configuration of the clients of the suite in `freshness`, with short intervals and
/// retries: a heartbeat every 300 ms, and the retries of the worker from 50 to 300 ms.
pub(crate) fn config(freshness: Freshness) -> ClientConfig {
    let mut config = ClientConfig::new("harness");
    config.freshness = freshness;
    config.heartbeat_interval = Duration::from_millis(300);
    config.retry_base = Duration::from_millis(50);
    config.retry_max = Duration::from_millis(300);
    config
}

/// The facade over the engine and the metadata of the OPFS in `dir`, over `transport`: its store
/// waits for the lock of the directory, and then for the handles of a Worker that ended.
async fn facade(
    dir: &Path,
    transport: &FetchTransport,
    config: ClientConfig,
    tokens: &Tokens,
) -> Result<ZemdbClient, JsError> {
    let (transport, tokens) = (transport.clone(), tokens.clone());
    let metadata = FileMetadata::new(dir).wait(true);
    let opened = ZemdbClient::open(config, engine(dir)?, metadata, transport, tokens, None);
    opened.await.map_err(client("ZemdbClient::open"))
}

/// Another client of the rooms, in memory, which writes as another device would, straight to the
/// router.
struct Writer {
    client: Client,
    tokens: Tokens,
    rooms: RefCell<HashSet<RoomId>>,
}

impl Writer {
    async fn new() -> Result<Self, JsError> {
        let tokens = Tokens::default();
        let (storage, metadata) = (MemoryStorageEngine::new(), MemoryMetadata::default());
        let transport = transport("/", 60_000.0, 2)?;
        let config = ClientConfig::new("writer");
        let opened = Client::open(config, storage, metadata, transport, tokens.clone());
        let opened = opened.await.map_err(client("Client::open of the writer"))?;
        Ok(Self {
            client: opened,
            tokens,
            rooms: RefCell::default(),
        })
    }

    /// Writes the row of `key` in `room_id`.
    async fn write(&self, room_id: &RoomId, key: i64) -> Result<(), JsError> {
        if !self.rooms.borrow().contains(room_id) {
            let token = self.tokens.token(&self.client.client_id(), room_id).await;
            let token = token.map_err(|err| fail(err.to_string()))?;
            let opened = self.client.open_room(room_id.clone(), token).await;
            opened.map_err(client("open_room of the writer"))?;
            self.rooms.borrow_mut().insert(room_id.clone());
        }
        let written = self.client.write(room_id.clone(), insert(key, &name(key)));
        written.await.map_err(client("write of the writer"))
    }

    async fn shutdown(self) -> Result<(), JsError> {
        self.client.shutdown().await.map_err(client("shutdown"))
    }
}

/// The name of the row of `key`, as the test server writes it too.
fn name(key: i64) -> String {
    format!("user {key}")
}

/// Waits until `done` is true, every 20 ms, for at most [`WAIT_MS`].
pub(crate) async fn until<F>(what: &str, done: impl FnMut() -> F) -> Result<(), JsError>
where
    F: Future<Output = Result<bool, JsError>>,
{
    until_within(what, WAIT_MS, done).await
}

/// Waits until `done` is true, every 20 ms, for at most `wait_ms`.
pub(crate) async fn until_within<F>(
    what: &str,
    wait_ms: f64,
    mut done: impl FnMut() -> F,
) -> Result<(), JsError>
where
    F: Future<Output = Result<bool, JsError>>,
{
    let deadline = now()? + wait_ms;
    while !done().await? {
        check(now()? < deadline, || format!("{what} within {wait_ms} ms"))?;
        sleep(20).await?;
    }
    Ok(())
}

/// How many rows the room has, and its head.
async fn rows(room: &RoomHandle) -> Result<(usize, u64), JsError> {
    let users = room.table("users").map_err(client("table"))?;
    let rows = users.scan(&Scan::new()).await.map_err(client("scan"))?;
    let status = room.status().await.map_err(client("status"))?;
    Ok((rows.len(), status.head_seq.get()))
}

/// Waits until the room has `count` rows, at the head `head`.
async fn reaches(room: &RoomHandle, count: usize, head: u64) -> Result<(), JsError> {
    let what = format!("{} has {count} rows at {head}", room.room_id());
    until(&what, || async { Ok(rows(room).await? == (count, head)) }).await
}

/// Whether the event stream of the worker of the room is open.
async fn stream_open(room: &RoomHandle) -> Result<bool, JsError> {
    let status = room.status().await.map_err(client("status"))?;
    Ok(status.worker.is_some_and(|worker| worker.stream_open))
}

/// The client id of the transport steps, and a token of the test server for it in `room_id`.
async fn bare_token(room_id: &RoomId) -> Result<(ClientId, String), JsError> {
    let client_id = ClientId::new("harness#fetch").map_err(|err| fail(err.to_string()))?;
    let token = Tokens::default().token(&client_id, room_id).await;
    Ok((client_id, token.map_err(|err| fail(err.to_string()))?))
}

fn heartbeat(room_id: &RoomId, client_id: &ClientId) -> ClientMessage {
    ClientMessage::Heartbeat {
        correlation_id: CorrelationId::new(1),
        room_id: room_id.clone(),
        client_id: client_id.clone(),
    }
}

/// Sends `message` and decodes its reply, which has to be a frame.
async fn exchange(
    transport: &FetchTransport,
    message: &ClientMessage,
    token: &str,
) -> Result<(ServerMessage, usize), JsError> {
    let reply = transport.send(message, token).await;
    let reply = reply.map_err(|err| fail(format!("{:?}: {err}", message.kind())))?;
    let decoded = decode_message(&reply).map_err(|err| fail(format!("{err}")))?;
    Ok((decoded, reply.len()))
}

/// The event stream of the router opens at once, by the transport and by `fetch` by hand, and its
/// first block, which comes at once too, is the comment with which the server opens it, in a room
/// where nothing is written:
/// a browser that gives a response only once its body brings something (Firefox) gives it then,
/// and not with the first event, or with the first keep-alive of the server, 15 s later.
#[wasm_bindgen]
pub async fn fetch_open(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "fetch_open", open(&run)).await
}

/// The first block of `reader`, as text, within [`WAIT_MS`].
async fn first_block(reader: &ReadableStreamDefaultReader) -> Result<String, JsError> {
    within(WAIT_MS as i32, "the first block of the stream", async {
        let read = JsFuture::from(reader.read())
            .await
            .map_err(failed("read"))?;
        let done = js_sys::Reflect::get(&read, &JsValue::from_str("done"));
        if done.map_err(failed("done"))?.is_truthy() {
            return Err(fail("the stream ended without a block"));
        }
        let value = js_sys::Reflect::get(&read, &JsValue::from_str("value"));
        let bytes = js_sys::Uint8Array::new(&value.map_err(failed("value"))?).to_vec();
        Ok(String::from_utf8_lossy(&bytes).into_owned())
    })
    .await
}

async fn open(run: &str) -> Result<(), JsError> {
    let room_id = create_room(run, "open", json!({})).await?;
    let (_, token) = bare_token(&room_id).await?;
    let id = format!("open-{run}");
    let path = via(&id, json!([])).await?;

    // By the transport, with an idle timeout short enough that a stream that does not open
    // fails the step soon.
    let transport = transport(&path, WAIT_MS, 2)?;
    let started = now()?;
    let opened = transport.events(&room_id, &token).await;
    let by_transport = now()? - started;
    let Ok(EventStream::Open(mut blocks)) = opened else {
        return Err(fail(format!("the stream gave {opened:?}")));
    };
    let first = within(WAIT_MS as i32, "the first block of the stream", async {
        match blocks.next().await {
            Some(Ok(block)) => Ok(block),
            other => Err(fail(format!("the stream gave {other:?}"))),
        }
    })
    .await?;
    let first_by_transport = now()? - started;
    let first = String::from_utf8_lossy(&first).into_owned();
    drop(blocks);
    check(
        by_transport < OPEN_MS && first_by_transport < OPEN_MS && first == OPENING,
        || {
            format!(
                "by the transport, the stream opened after {by_transport} ms, and its first block \
                 came after {first_by_transport} ms: {first:?}"
            )
        },
    )?;

    // By hand.
    let bearer = format!("Bearer {token}");
    let headers = [("authorization", bearer.as_str())];
    let url = format!("{path}/rooms/{room_id}/events");
    let started = now()?;
    let response = within(WAIT_MS as i32, "fetch of the stream", async {
        let response = fetch("GET", &url, &headers, None).await;
        response.map_err(failed("fetch of the stream"))
    })
    .await?;
    let by_hand = now()? - started;
    let body = response
        .body()
        .ok_or_else(|| fail("the stream has no body"))?;
    let reader: ReadableStreamDefaultReader = body.get_reader().unchecked_into();
    let read = first_block(&reader).await;
    let first_by_hand = now()? - started;
    // Its connection goes with it.
    let _ = JsFuture::from(reader.cancel()).await;
    let first = read?;
    check(
        response.status() == 200
            && by_hand < OPEN_MS
            && first_by_hand < OPEN_MS
            && first == OPENING,
        || {
            format!(
                "by hand, fetch gave the stream (HTTP {}) after {by_hand} ms, and its first block \
                 after {first_by_hand} ms: {first:?}",
                response.status()
            )
        },
    )?;
    let saw = seen(&id).await?;
    let streams = of(&saw, "events");
    check(
        streams.len() == 2 && streams.iter().all(|stream| stream["status"] == 200),
        || format!("the via saw the streams {streams:?}"),
    )?;
    note(&format!(
        "the stream opened after {by_transport:.1} ms by the transport and {by_hand:.1} ms by \
         hand, and its first block, the comment {OPENING:?}, came after {first_by_transport:.1} \
         and {first_by_hand:.1} ms"
    ));
    Ok(())
}

/// Each message of the protocol reaches its endpoint, through a `POST` with its token, without
/// cookies, with its frame as its body; its response comes back whole, also one of many blocks;
/// the event stream is a `GET` with the token in its header and not in its URL; a redirect is not
/// followed, the client takes it as a reply that is not a frame, and the transport a redirect of
/// the stream as a refusal without one; and a refusal of the stream that a browser may keep in its
/// cache does not come from it: each opening reaches the server.
#[wasm_bindgen]
pub async fn fetch_messages(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "fetch_messages", messages(&run)).await
}

async fn messages(run: &str) -> Result<(), JsError> {
    let room_id = create_room(run, "messages", json!({})).await?;
    // A cookie of the origin, which a request with credentials would carry.
    harness("/harness/cookie", json!({}), 204).await?;
    let id = format!("messages-{run}");
    let transport = transport(&via(&id, json!([])).await?, 60_000.0, 2)?;
    let (client_id, token) = bare_token(&room_id).await?;
    let correlation = Cell::new(0);
    let next = || {
        correlation.set(correlation.get() + 1);
        CorrelationId::new(correlation.get())
    };
    let mut sent: Vec<(ClientMessage, usize)> = Vec::new();
    let register = ClientMessage::RegisterClient {
        correlation_id: next(),
        room_id: room_id.clone(),
        client_id: client_id.clone(),
        auth_token: token.clone(),
        current_seq: None,
        known_incarnation: None,
    };
    let (registered, len) = exchange(&transport, &register, &token).await?;
    let ServerMessage::Registered {
        room_incarnation, ..
    } = registered
    else {
        return Err(fail(format!("register: {registered:?}")));
    };
    sent.push((register, len));
    // Rows of 60 KiB, so that the reply to the sync is many blocks long.
    const ROWS: u64 = 10;
    for key in 1..=ROWS {
        let big = CompactRow::new(vec![
            Value::Int(key as i64),
            Value::from("x".repeat(60 << 10).as_str()),
        ]);
        let mut mutation_id = [0; 16];
        mutation_id[..8].copy_from_slice(&key.to_be_bytes());
        let commit = ClientMessage::Commit {
            correlation_id: next(),
            room_id: room_id.clone(),
            client_id: client_id.clone(),
            mutation_id: MutationId::new(mutation_id),
            last_ack_seq: SequenceNumber::new(key - 1),
            op: Operation::insert(0, PrimaryKey::single(key as i64), big, 100),
        };
        let (acked, len) = exchange(&transport, &commit, &token).await?;
        check(matches!(acked, ServerMessage::CommitAck { .. }), || {
            format!("commit: {acked:?}")
        })?;
        sent.push((commit, len));
    }
    let messages = [
        ClientMessage::Sync {
            correlation_id: next(),
            room_id: room_id.clone(),
            client_id: client_id.clone(),
            from_seq: SequenceNumber::new(0),
            max_batch_size: u32::MAX,
        },
        ClientMessage::Ack {
            correlation_id: next(),
            room_id: room_id.clone(),
            client_id: client_id.clone(),
            ack_seq: SequenceNumber::new(ROWS),
        },
        heartbeat(&room_id, &client_id),
        ClientMessage::GetSchema {
            correlation_id: next(),
            room_id: room_id.clone(),
        },
        ClientMessage::RequestSnapshotChunk {
            correlation_id: next(),
            room_id: room_id.clone(),
            chunk_index: 0,
            chunk_size: 64 << 10,
            snapshot_hash: None,
            room_incarnation,
        },
        ClientMessage::UploadSnapshotChunk {
            correlation_id: next(),
            room_id: room_id.clone(),
            snapshot_head_seq: SequenceNumber::new(ROWS),
            chunk_index: 0,
            total_chunks: 1,
            total_bytes: 4,
            snapshot_hash: [0; 32],
            data: b"snap".to_vec().into(),
            room_incarnation,
        },
        ClientMessage::DeregisterClient {
            correlation_id: next(),
            room_id: room_id.clone(),
            client_id: client_id.clone(),
        },
    ];
    for message in messages {
        let (_, len) = exchange(&transport, &message, &token).await?;
        sent.push((message, len));
    }
    let opened = transport.events(&room_id, &token).await;
    let opened = opened.map_err(|err| fail(format!("events: {err}")))?;
    check(matches!(opened, EventStream::Open(_)), || {
        format!("the event stream gave {opened:?}")
    })?;
    drop(opened);

    let saw = seen(&id).await?;
    let requests = saw["requests"].as_array().cloned().unwrap_or_default();
    check(requests.len() == sent.len() + 1, || {
        format!("the via saw {} requests: {requests:?}", requests.len())
    })?;
    let bearer = format!("Bearer {token}");
    let prefix = format!("/rooms/{room_id}/");
    for ((message, len), request) in sent.iter().zip(&requests) {
        let path = endpoint(message);
        let at = path.strip_prefix(&prefix).unwrap_or(&path);
        let frame = encode_message(message).map_err(|err| fail(err.to_string()))?;
        let expected = json!({
            "endpoint": at,
            "method": "POST",
            "query": null,
            "authorization": bearer,
            "cookie": false,
            "content_type": "application/octet-stream",
            "body": frame.len(),
            "response": len,
        });
        let got = json!({
            "endpoint": request["endpoint"],
            "method": request["method"],
            "query": request["query"],
            "authorization": request["authorization"],
            "cookie": request["cookie"],
            "content_type": request["content_type"],
            "body": request["body"],
            "response": request["response"],
        });
        check(got == expected, || {
            format!(
                "{:?} reached the router as {got}, not {expected}",
                message.kind()
            )
        })?;
    }
    let stream = &requests[sent.len()];
    let expected = json!({ "endpoint": "events", "method": "GET", "query": null,
        "authorization": bearer, "cookie": false });
    let got = json!({ "endpoint": stream["endpoint"], "method": stream["method"],
        "query": stream["query"], "authorization": stream["authorization"],
        "cookie": stream["cookie"] });
    check(got == expected, || {
        format!("the stream reached the router as {got}")
    })?;
    let longest = sent.iter().map(|(_, len)| *len).max().unwrap_or(0);
    check(longest > 256 << 10, || {
        format!("the longest reply was of {longest} bytes, one block")
    })?;

    // A redirect, which is not followed.
    let id = format!("redirect-{run}");
    let faults = json!([
        { "endpoint": "heartbeat", "fault": "redirect" },
        { "endpoint": "events", "fault": "redirect" },
    ]);
    let redirecting = transport_of(&via(&id, faults).await?)?;
    let reply = redirecting
        .send(&heartbeat(&room_id, &client_id), &token)
        .await;
    check(reply.as_deref() == Ok(&[][..]), || {
        format!("a redirect gave {reply:?}, not an empty reply")
    })?;
    let opened = redirecting.events(&room_id, &token).await;
    check(
        matches!(&opened, Ok(EventStream::Refused(frame)) if frame.is_empty()),
        || format!("a redirect of the stream gave {opened:?}, not a refusal without a frame"),
    )?;
    let core = Client::open(
        ClientConfig::new("harness"),
        MemoryStorageEngine::new(),
        MemoryMetadata::default(),
        redirecting.clone(),
        Tokens::default(),
    );
    let core = core.await.map_err(client("Client::open"))?;
    let core_token = Tokens::default().token(&core.client_id(), &room_id).await;
    let core_token = core_token.map_err(|err| fail(err.to_string()))?;
    core.open_room(room_id.clone(), core_token)
        .await
        .map_err(client("open_room"))?;
    let beat = core.heartbeat(room_id.clone()).await;
    check(
        matches!(&beat, Err(ClientError::Network(err)) if err.starts_with("Invalid reply")),
        || format!("a heartbeat redirected gave {beat:?}"),
    )?;
    core.shutdown().await.map_err(client("shutdown"))?;
    let saw = seen(&id).await?;
    check(of(&saw, "landing").is_empty(), || {
        format!("the redirect was followed: {saw}")
    })?;
    let (beats, streams) = (of(&saw, "heartbeat"), of(&saw, "events"));
    let redirected = |requests: &[&Json]| {
        !requests.is_empty() && requests.iter().all(|request| request["status"] == 302)
    };
    check(redirected(&beats) && redirected(&streams), || {
        format!("the via did not redirect the heartbeats and the stream: {saw}")
    })?;

    // A refusal of the stream that a browser may keep in its cache, opened twice.
    let cache_id = format!("cache-{run}");
    let refusal = json!({ "refuse": { "code": "RoomNotFound", "max_age": 600 } });
    let faults = json!([{ "endpoint": "events", "fault": refusal }]);
    let caching = transport_of(&via(&cache_id, faults).await?)?;
    for _ in 0..2 {
        let opened = caching.events(&room_id, &token).await;
        check(
            matches!(&opened, Ok(EventStream::Refused(frame)) if !frame.is_empty()),
            || format!("a refusal of the stream gave {opened:?}"),
        )?;
    }
    let reached = of(&seen(&cache_id).await?, "events").len();
    check(reached == 2, || {
        format!(
            "of two openings refused with a response a browser may keep, {reached} reached the \
             server"
        )
    })?;
    note(&format!(
        "{} messages reached their endpoints with their token and no cookie, and their replies \
         came back whole, the longest of {longest} bytes",
        sent.len()
    ));
    Ok(())
}

fn transport_of(url: &str) -> Result<FetchTransport, JsError> {
    transport(url, 60_000.0, 2)
}

/// A request with `fetch` by hand, made as the transport makes its own: a `Request` of `a`, its
/// URL, with what the transport puts in its `RequestInit`, `b` as its token, and the signal of an
/// `AbortController`. `c` says what it reads: the first block of an event stream (`stream`, a
/// `GET`), which it leaves with a read pending, as the worker leaves one, or so many bytes of a
/// response (a `POST`, with a body). It gives the controller, the `Request`, the `Response` and
/// its reader, which [`ByHand`] holds until it aborts, as the transport holds them, with the
/// status (`status`) and what it read (`said`).
const OPEN_BY_HAND: &str = r#"
    const controller = new AbortController();
    const post = c !== 'stream';
    const headers = { authorization: `Bearer ${b}` };
    headers[post ? 'content-type' : 'accept'] =
        post ? 'application/octet-stream' : 'text/event-stream';
    const init = {
        method: post ? 'POST' : 'GET', headers, credentials: 'omit', cache: 'no-store',
        redirect: 'manual', signal: controller.signal,
    };
    if (post) {
        init.body = new Uint8Array(46);
    }
    const request = new Request(a, init);
    const response = await fetch(request);
    const reader = response.body.getReader();
    const limit = post ? Number(c) : 1;
    let read = 0;
    while (read < limit) {
        const { done, value } = await reader.read();
        if (done) {
            break;
        }
        read += value.length;
    }
    if (!post) {
        reader.read().catch(() => {});
    }
    const said = `${response.status}, ${read} bytes read`;
    return { controller, request, response, reader, status: response.status, said };
"#;

/// A request that [`OPEN_BY_HAND`] opened, held until it aborts it.
struct ByHand(JsValue);

impl ByHand {
    /// Opens [`OPEN_BY_HAND`] with `url`, `token` and `read`.
    async fn open(url: &str, token: &str, read: &str) -> Result<Self, JsError> {
        let body = format!("return (async () => {{ {OPEN_BY_HAND} }})();");
        let function = js_sys::Function::new_with_args("a, b, c", &body);
        let args = js_sys::Array::of3(&url.into(), &token.into(), &read.into());
        let promise = function.apply(&JsValue::NULL, &args);
        let promise: js_sys::Promise = promise.map_err(failed("fetch by hand"))?.unchecked_into();
        let opened = JsFuture::from(promise).await;
        Ok(Self(opened.map_err(failed("fetch by hand"))?))
    }

    /// The status of its response.
    fn status(&self) -> f64 {
        let status = js_sys::Reflect::get(&self.0, &"status".into());
        status
            .ok()
            .and_then(|status| status.as_f64())
            .unwrap_or(0.0)
    }

    /// Its status and what it read.
    fn said(&self) -> String {
        let said = js_sys::Reflect::get(&self.0, &"said".into());
        said.ok()
            .and_then(|said| said.as_string())
            .unwrap_or_default()
    }

    /// Lets the collector of the browser run, while it holds the request, and then aborts it.
    async fn abort(self) -> Result<(), JsError> {
        collect().await?;
        let abort = js_sys::Function::new_with_args("held", "held.controller.abort();");
        abort
            .call1(&JsValue::NULL, &self.0)
            .map_err(failed("abort by hand"))?;
        Ok(())
    }
}

/// Aborting a `fetch` made by hand as the transport makes its own, with its `Request` held until
/// the abort, and with its response in course, closes its connection, as the transport expects of
/// the browser: an event stream of the router, with a read pending, and a response longer than a
/// frame, without its `Content-Length`, after a part of it was read. Before its abort, which comes
/// after the collector of the browser ran, the stream is in flight at the server, and the server
/// is still writing the response. If a step of the transport finds a connection open, this one
/// says whether the browser closes it at all.
#[wasm_bindgen]
pub async fn fetch_abort_by_hand(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "fetch_abort_by_hand", abort_by_hand(&run)).await
}

async fn abort_by_hand(run: &str) -> Result<(), JsError> {
    const TOKENS: Expiring = Expiring(BY_HAND_TTL_SECS);
    let room_id = create_room(run, "by-hand", json!({})).await?;
    let id = format!("by-hand-{run}");
    let faults = json!([{ "endpoint": "heartbeat", "times": 1, "fault": { "long": {
        "len": LONG, "announce": false, "pace_ms": 10 } } }]);
    let path = via(&id, faults).await?;
    let client_id = ClientId::new("harness#fetch").map_err(|err| fail(err.to_string()))?;
    let token = TOKENS.token(&client_id, &room_id).await;
    let issued = now()?;
    let token = token.map_err(|err| fail(err.to_string()))?;
    let aborted = abort_both(&path, &id, &room_id, &token).await;
    // What a failed step left open takes a connection of the origin until its token expires.
    if aborted.is_err() {
        TOKENS.outlive(issued).await?;
    }
    note(&aborted?);
    Ok(())
}

/// Aborts an event stream by hand, and then a response, through the via `id` at `path`: what the
/// step notes, or why it fails.
async fn abort_both(
    path: &str,
    id: &str,
    room_id: &RoomId,
    token: &str,
) -> Result<String, JsError> {
    let url = format!("{path}/rooms/{room_id}/events");
    let stream = ByHand::open(&url, token, "stream").await?;
    let in_flight = flight(&seen(id).await?, "in_flight", "events");
    let (status, streamed) = (stream.status(), stream.said());
    stream.abort().await?;
    let started = now()?;
    check(status == 200.0 && in_flight == 1, || {
        format!(
            "the stream by hand gave {streamed}, with {in_flight} streams in flight at the \
             server before its abort"
        )
    })?;
    until("the server sees the stream aborted by hand go", || async {
        Ok(flight(&seen(id).await?, "in_flight", "events") == 0)
    })
    .await?;
    let stream_took = now()? - started;

    // A mebibyte of it, which the server writes in some 160 ms; it writes the rest in 5 s, so a
    // connection that the browser kept, to read the rest, would not close before its end.
    let url = format!("{path}/rooms/{room_id}/heartbeat");
    let response = ByHand::open(&url, token, &(1 << 20).to_string()).await?;
    // The server is still writing it: its connection open, and not all of it written.
    let saw = seen(id).await?;
    let writing = &saw["requests"][1];
    let in_course = writing["closed"] == false
        && writing["written"]
            .as_u64()
            .is_some_and(|written| written < LONG as u64);
    let (status, responded) = (response.status(), response.said());
    response.abort().await?;
    let started = now()?;
    check(status == 200.0 && in_course, || {
        format!(
            "the response by hand gave {responded}, and before its abort the server had {writing}"
        )
    })?;
    let written = closed(id, 1).await?;
    let response_took = now()? - started;
    Ok(format!(
        "aborted by hand, a stream ({streamed}) went within {stream_took:.0} ms, and a response \
         ({responded}) closed within {response_took:.0} ms, with {written} of its {LONG} bytes \
         written"
    ))
}

/// A response that announces more than a frame fails without being read, and its connection is
/// closed: the test server wrote little of its body. One that brings more without announcing it
/// fails once it passes the frame, and its connection is closed: the test server wrote about a
/// frame of it, not all. Meanwhile the application allocates memory, so that the collector of the
/// browser runs before the abort: in WebKit, a transport that let the `Request` of its `fetch` go
/// would not abort it then, and the response would come whole; in Chromium the abort reaches the
/// `fetch` anyway. One of exactly a frame, with its length or without, is read whole, and one of a
/// byte more fails. And a refusal of the event stream that brings more than a frame fails the same
/// way.
#[wasm_bindgen]
pub async fn fetch_limits(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "fetch_limits", limits(&run)).await
}

async fn limits(run: &str) -> Result<(), JsError> {
    let room_id = create_room(run, "limits", json!({})).await?;
    let id = format!("limits-{run}");
    let long = |len: usize, announce: bool, pace: u64| {
        json!({ "endpoint": "heartbeat", "times": 1,
            "fault": { "long": { "len": len, "announce": announce, "pace_ms": pace } } })
    };
    let faults = json!([
        long(LONG, true, 10),
        long(LONG, false, 10),
        long(MAX_FRAME_SIZE, true, 0),
        long(MAX_FRAME_SIZE, false, 0),
        long(MAX_FRAME_SIZE + 1, false, 0),
        { "endpoint": "events", "times": 1, "fault": { "long": {
            "len": LONG, "announce": false, "pace_ms": 10, "status": 404 } } },
    ]);
    let transport = transport_of(&via(&id, faults).await?)?;
    let (client_id, token) = bare_token(&room_id).await?;
    let beat = heartbeat(&room_id, &client_id);
    let too_long = |reply: &Result<Vec<u8>, zemdb_client::TransportError>| matches!(reply, Err(zemdb_client::TransportError(err)) if err.contains("longer than a frame"));

    let started = now()?;
    let announced = transport.send(&beat, &token).await;
    let took = now()? - started;
    check(too_long(&announced), || {
        format!(
            "a response that announces {LONG} bytes gave {:?}",
            announced.map(|r| r.len())
        )
    })?;
    check(took < 1000.0, || {
        format!("a response that announces {LONG} bytes failed after {took} ms: it was read")
    })?;
    let announced_written = closed(&id, 0).await?;
    check(announced_written <= SLACK, || {
        format!("of a response that announces {LONG} bytes, the server wrote {announced_written}")
    })?;

    let (brought, collected) = futures::join!(transport.send(&beat, &token), collect());
    collected?;
    check(too_long(&brought), || {
        format!(
            "a response that brings {LONG} bytes gave {:?}",
            brought.map(|r| r.len())
        )
    })?;
    let brought_written = closed(&id, 1).await?;
    check(
        (MAX_FRAME_SIZE..=MAX_FRAME_SIZE + SLACK).contains(&brought_written),
        || format!("of a response that brings {LONG} bytes, the server wrote {brought_written}"),
    )?;

    for announce in [true, false] {
        let whole = transport.send(&beat, &token).await;
        let len = whole.as_ref().map(Vec::len);
        check(len == Ok(MAX_FRAME_SIZE), || {
            format!("a response of a frame (with its length: {announce}) gave {len:?}")
        })?;
    }
    let longer = transport.send(&beat, &token).await;
    check(too_long(&longer), || {
        format!(
            "a response of a frame and a byte gave {:?}",
            longer.map(|r| r.len())
        )
    })?;

    let refused = transport.events(&room_id, &token).await;
    check(refused.is_err(), || {
        format!("a refusal of the stream longer than a frame gave {refused:?}")
    })?;
    let refused_written = closed(&id, 5).await?;
    check(refused_written <= MAX_FRAME_SIZE + SLACK, || {
        format!("of a refusal of {LONG} bytes, the server wrote {refused_written}")
    })?;
    note(&format!(
        "of responses of {LONG} bytes, the server wrote {announced_written} of the one that \
         announced it, {brought_written} of the one that brought it, and {refused_written} of \
         the refusal of the stream, before their connections closed"
    ));
    Ok(())
}

/// The bytes that the server wrote of the `long` response of the request `index` of the via
/// `id`, once its connection closed, which it has to within [`WAIT_MS`].
async fn closed(id: &str, index: usize) -> Result<usize, JsError> {
    let deadline = now()? + WAIT_MS;
    loop {
        let saw = seen(id).await?;
        let request = &saw["requests"][index];
        if request["closed"] == true {
            return Ok(request["written"].as_u64().unwrap_or(u64::MAX) as usize);
        }
        check(now()? < deadline, || {
            format!("the connection of a response too long stays open: {request}")
        })?;
        sleep(20).await?;
    }
}

/// A request is cut once it waits for its headers, or for the next block of its body, for the
/// idle timeout ([`IDLE_MS`]): never before it, and soon after it, each cut within the wide margin
/// and their median within the narrow one. One whose headers come before it, or whose body comes
/// slowly, each block before it and all of it after several, is not cut, and comes whole. Opening
/// the event stream has the same timeout until its headers. A request cut by the network fails at
/// once, with another error than a timeout, also through a fault of the via that answers without
/// the router.
#[wasm_bindgen]
pub async fn fetch_timeouts(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "fetch_timeouts", timeouts(&run)).await
}

async fn timeouts(run: &str) -> Result<(), JsError> {
    let room_id = create_room(run, "timeouts", json!({})).await?;
    let id = format!("timeouts-{run}");
    let beat = |fault: Json| json!({ "endpoint": "heartbeat", "times": 1, "fault": fault });
    let faults = json!([
        beat(json!("silent")),
        beat(json!({ "stall": { "bytes": 10 } })),
        beat(json!({ "delay": { "ms": (IDLE_MS * 2.0 / 3.0) as u64 } })),
        beat(json!({ "slow": { "pieces": 8, "ms": (IDLE_MS / 2.0) as u64 } })),
        { "endpoint": "events", "times": 1, "fault": "silent" },
        // For the request with the network cut: a fault that answers without the router, which
        // the cut answers first.
        beat(json!("silent")),
    ]);
    let transport = transport(&via(&id, faults).await?, IDLE_MS, 2)?;
    let (client_id, token) = bare_token(&room_id).await?;
    let beat = heartbeat(&room_id, &client_id);
    let stalled = |reply: &Result<Vec<u8>, zemdb_client::TransportError>| matches!(reply, Err(err) if err.0.contains("did not advance"));
    let mut cuts = Vec::new();
    for what in [
        "silent before its headers",
        "silent in the middle of its body",
    ] {
        let started = now()?;
        let reply = transport.send(&beat, &token).await;
        let took = now()? - started;
        check(stalled(&reply), || {
            format!("a request {what} gave {reply:?}")
        })?;
        check((IDLE_MS..IDLE_MS + LATE_MS).contains(&took), || {
            format!("a request {what} was cut after {took} ms, with an idle timeout of {IDLE_MS}")
        })?;
        cuts.push(took);
    }
    let started = now()?;
    let delayed = exchange(&transport, &beat, &token).await;
    let delayed_took = now()? - started;
    check(delayed.is_ok(), || {
        format!("a request whose headers came before the timeout gave {delayed:?}")
    })?;
    let started = now()?;
    let slow = exchange(&transport, &beat, &token).await;
    let slow_took = now()? - started;
    check(slow.is_ok(), || format!("a slow response gave {slow:?}"))?;
    // Seven gaps of half the timeout between its eight pieces.
    check(slow_took >= 3.0 * IDLE_MS, || {
        format!("a slow response came whole after {slow_took} ms, not slowly")
    })?;

    let started = now()?;
    let opened = transport.events(&room_id, &token).await;
    let took = now()? - started;
    let opened_stalled = matches!(&opened, Err(err) if err.0.contains("did not advance"));
    check(opened_stalled, || {
        format!("a silent opening of the stream gave {opened:?}")
    })?;
    check((IDLE_MS..IDLE_MS + LATE_MS).contains(&took), || {
        format!("a silent opening of the stream was cut after {took} ms")
    })?;
    // A moment in which the machine stalls moves one cut, not their median.
    let all = [cuts[0], cuts[1], took];
    let usual = median(&all);
    check(usual <= IDLE_MS + MEDIAN_LATE_MS, || {
        format!(
            "the cuts came after {all:?} ms, their median {usual} ms, with an idle timeout of \
             {IDLE_MS}"
        )
    })?;

    set_network(false).await?;
    let started = now()?;
    let offline = transport.send(&beat, &token).await;
    let offline_took = now()? - started;
    set_network(true).await?;
    let failed = matches!(&offline, Err(err) if err.0.contains(" failed: "));
    check(failed && !stalled(&offline), || {
        format!("a request cut by the network gave {offline:?}")
    })?;
    check(offline_took < IDLE_MS + LATE_MS, || {
        format!("a request cut by the network failed after {offline_took} ms")
    })?;
    note(&format!(
        "with an idle timeout of {IDLE_MS} ms, silent requests were cut after {cuts:.1?} ms and \
         a silent opening of the stream after {took:.1} ms; one delayed took {delayed_took:.1} \
         ms, a slow one {slow_took:.1} ms, and one cut by the network failed after \
         {offline_took:.1} ms: {}",
        offline.err().map(|err| err.0).unwrap_or_default()
    ));
    Ok(())
}

/// A request whose caller stops waiting is aborted, and its connection closed: with HTTP/1.1,
/// requests dropped while the server holds them do not keep the connections of the origin, and
/// the next request goes at once.
#[wasm_bindgen]
pub async fn fetch_dropped(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "fetch_dropped", dropped(&run)).await
}

async fn dropped(run: &str) -> Result<(), JsError> {
    let room_id = create_room(run, "dropped", json!({})).await?;
    let id = format!("dropped-{run}");
    let faults = json!([{ "endpoint": "heartbeat", "fault": "silent" }]);
    let transport = transport_of(&via(&id, faults).await?)?;
    let (client_id, token) = bare_token(&room_id).await?;
    let beat = heartbeat(&room_id, &client_id);
    // More than the connections of an origin over HTTP/1.1, six in a browser.
    const DROPPED: usize = 8;
    {
        type Sending<'a> =
            Pin<Box<dyn Future<Output = Result<Vec<u8>, zemdb_client::TransportError>> + 'a>>;
        let mut sending: Vec<Sending<'_>> = (0..DROPPED)
            .map(|_| -> Sending<'_> { Box::pin(transport.send(&beat, &token)) })
            .collect();
        let deadline = now()? + WAIT_MS;
        loop {
            for request in &mut sending {
                check(futures::poll!(request.as_mut()).is_pending(), || {
                    "a silent request ended".to_string()
                })?;
            }
            let held = flight(&seen(&id).await?, "in_flight", "heartbeat");
            if held >= 6 {
                break;
            }
            check(now()? < deadline, || {
                format!("{held} requests reached the server")
            })?;
            sleep(20).await?;
        }
    }
    let started = now()?;
    let sync = ClientMessage::Sync {
        correlation_id: CorrelationId::new(2),
        room_id: room_id.clone(),
        client_id,
        from_seq: SequenceNumber::new(0),
        max_batch_size: 10,
    };
    let reply = within(2000, "a request after the dropped ones", async {
        exchange(&transport, &sync, &token).await
    })
    .await?;
    let took = now()? - started;
    check(
        matches!(
            reply.0,
            ServerMessage::Error { .. } | ServerMessage::SyncBatch { .. }
        ),
        || format!("the request after the dropped ones gave {reply:?}"),
    )?;
    let gone = Cell::new(0);
    until("the server sees the dropped requests go", || async {
        let saw = seen(&id).await?;
        gone.set(saw["gone"].as_u64().unwrap_or(0));
        Ok(flight(&saw, "in_flight", "heartbeat") == 0)
    })
    .await?;
    let gone = gone.get();
    note(&format!(
        "after {DROPPED} requests dropped while the server held them, the next one took {took:.1} \
         ms, and the server saw {gone} of them go"
    ));
    Ok(())
}

/// The event stream comes block by block, as the server writes it: the half of an event comes
/// before its other half. Through the worker, the parser of the client takes an event split in
/// several blocks, and several events in one block (the via says it wrote them so), and applies
/// their operations, which no sync brings; and an event longer than 64 KiB closes the stream, and
/// the worker opens another one.
#[wasm_bindgen]
pub async fn fetch_stream(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "fetch_stream", stream(&run)).await
}

async fn stream(run: &str) -> Result<(), JsError> {
    let writer = Writer::new().await?;
    let blocks_room = create_room(run, "blocks", json!({})).await?;
    let id = format!("blocks-{run}");
    // The halves of each block of the stream a second apart: a browser that held the body back
    // until the event ends would give them together.
    let faults =
        json!([{ "endpoint": "events", "fault": { "split": { "pieces": 2, "ms": 1000 } } }]);
    let transport = transport_of(&via(&id, faults).await?)?;
    let (_, token) = bare_token(&blocks_room).await?;
    let opened = transport.events(&blocks_room, &token).await;
    let Ok(EventStream::Open(mut blocks)) = opened else {
        return Err(fail(format!("the stream gave {opened:?}")));
    };
    writer.write(&blocks_room, 1).await?;
    // The blocks until the end of the `ops` event, with when each came.
    let mut came: Vec<(String, f64)> = Vec::new();
    loop {
        let block = within(WAIT_MS as i32, "the next block of the stream", async {
            match blocks.next().await {
                Some(Ok(block)) => Ok(block),
                other => Err(fail(format!("the stream gave {other:?}"))),
            }
        })
        .await?;
        came.push((String::from_utf8_lossy(&block).into_owned(), now()?));
        let joined: String = came.iter().map(|(text, _)| text.as_str()).collect();
        if let Some(at) = joined.find("event: ops") {
            if joined[at..].contains("\n\n") {
                break;
            }
        }
    }
    drop(blocks);
    let first = came
        .iter()
        .position(|(text, _)| text.contains("event: ops"));
    let Some(first) = first else {
        return Err(fail("no block starts the ops event"));
    };
    check(
        !came[first].0[came[first].0.find("event: ops").unwrap_or(0)..].contains("\n\n"),
        || format!("the ops event came in one block: {came:?}"),
    )?;
    let split = came[came.len() - 1].1 - came[first].1;
    check(split >= 1000.0 - LATE_MS, || {
        format!("the halves of the ops event came {split} ms apart, not as they were written")
    })?;

    // Through the worker: split events, joined events, and an event too long.
    let mut parsed = Vec::new();
    for (name, fault) in [
        ("split", json!({ "split": { "pieces": 3, "ms": 100 } })),
        // A window that the three writes fit in, also with the machine loaded.
        ("joined", json!({ "join": { "ms": 1000 } })),
        ("oversized", json!("oversized")),
    ] {
        let room_id = create_room(run, name, json!({})).await?;
        let id = format!("{name}-{run}");
        // The first sync, once the stream opens, goes; any after it is refused, so what comes
        // comes through the events.
        let faults = json!([
            { "endpoint": "events", "times": 1, "fault": fault },
            { "endpoint": "sync", "times": 1, "fault": { "delay": { "ms": 0 } } },
            { "endpoint": "sync", "fault": { "refuse": { "code": "Unavailable" } } },
        ]);
        let transport = transport_of(&via(&id, faults).await?)?;
        let tokens = Tokens::default();
        let dir = scenario(run, name);
        let zemdb = facade(&dir, &transport, config(Freshness::Live), &tokens).await?;
        let room = zemdb.room(room_id.clone()).await.map_err(client("room"))?;
        // The stream counts as open once the via saw every opening of the scenario, at least: the
        // event too long closes the first one, and the writes of the other client, if they came
        // before the second one subscribed, would go by the first one, which the worker drops,
        // and would come by no event. One more opening is told by the check below.
        let expected_opens = if name == "oversized" { 2 } else { 1 };
        let opened = || async {
            let saw = seen(&id).await?;
            Ok(of(&saw, "events").len() >= expected_opens
                && stream_open(&room).await?
                && !of(&saw, "sync").is_empty())
        };
        until(&format!("the stream of {name} opens and syncs"), opened).await?;
        for key in 1..=3 {
            writer.write(&room_id, key).await?;
        }
        reaches(&room, 3, 3).await?;
        let saw = seen(&id).await?;
        let opens = of(&saw, "events").len();
        let syncs = of(&saw, "sync");
        let answered = syncs.iter().filter(|sync| sync["status"] == 200).count();
        check(answered == 1, || {
            format!("{answered} syncs of {name} were answered: the rows came by a sync")
        })?;
        check(opens == expected_opens, || {
            format!("the stream of {name} opened {opens} times, not {expected_opens}")
        })?;
        // The ends of an event of each block that the via wrote of the first stream, without
        // the comment with which the server opens it: its end is the first, and what the via
        // wrote before it are its pieces.
        let first = of(&saw, "events").first().copied().cloned();
        let ends: Vec<u64> = first
            .as_ref()
            .and_then(|stream| stream["blocks"].as_array())
            .map(|blocks| blocks.iter().filter_map(Json::as_u64).collect())
            .unwrap_or_default();
        let written = events_of(&ends);
        let reshaped = match name {
            "split" => written.contains(&0),
            "joined" => written.iter().any(|&ends| ends >= 2),
            _ => true,
        };
        check(reshaped, || {
            format!("the via wrote the stream of {name} in blocks of {written:?} events")
        })?;
        // The stream that the client closed is gone from the server once it sees its connection
        // close.
        until(
            &format!("the server has one stream of {name} open"),
            || async { Ok(flight(&seen(&id).await?, "in_flight", "events") == 1) },
        )
        .await?;
        parsed.push(format!(
            "{name}: {opens} streams, {} syncs, blocks of {written:?} events",
            syncs.len()
        ));
        zemdb.shutdown().await.map_err(client("shutdown"))?;
    }
    writer.shutdown().await?;
    note(&format!(
        "the halves of an event came {split:.1} ms apart; through the worker, {}",
        parsed.join("; ")
    ));
    Ok(())
}

/// The refusals of the event stream, each with its frame, and the worker reacts to each as in
/// native: `EventsDisabled` leaves it as in `Periodic` (its status says so), and it opens the
/// stream again after `events_retry`, never before, while its heartbeats catch the room up;
/// `Unauthorized` renews the token and opens the stream again at once with the new one;
/// `Forbidden` renews the token before the next request of the room once the worker took the
/// refusal: a write, before the stream opens again after a retry (a heartbeat that took the token
/// before goes with the old one), and also a heartbeat, for a refusal of one; and `RateLimited`
/// opens it again after the backoff of the worker.
#[wasm_bindgen]
pub async fn fetch_refusals(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "fetch_refusals", refusals(&run)).await
}

async fn refusals(run: &str) -> Result<(), JsError> {
    const RETRY_MS: f64 = 1000.0;
    let writer = Writer::new().await?;
    let mut reactions = Vec::new();
    for (name, code, limit) in [
        ("disabled", "EventsDisabled", None),
        ("unauthorized", "Unauthorized", Some(1)),
        ("forbidden", "Forbidden", Some(1)),
        ("limited", "RateLimited", Some(3)),
    ] {
        let room_id = create_room(run, name, json!({})).await?;
        let id = format!("{name}-{run}");
        let faults = json!([{ "endpoint": "events", "times": limit,
            "fault": { "refuse": { "code": code } } }]);
        let transport = transport_of(&via(&id, faults).await?)?;
        let tokens = Tokens::default();
        let mut config = config(Freshness::Live);
        config.events_retry = Duration::from_secs_f64(RETRY_MS / 1000.0);
        if code == "Forbidden" {
            // Heartbeats 59 s apart, and the stream opens again after a wait of up to 2 s, so
            // that the write after the refusal is, almost always, the request that renews the
            // token. The first heartbeat goes at a moment drawn within the interval, though, and
            // may be in flight when the refusal comes: one that took the token before the worker
            // took the refusal goes with the old one.
            config.heartbeat_interval = Duration::from_secs(59);
            config.retry_base = Duration::from_secs(2);
            config.retry_max = Duration::from_secs(2);
        }
        let dir = scenario(run, name);
        let zemdb = facade(&dir, &transport, config, &tokens).await?;
        let room = zemdb.room(room_id.clone()).await.map_err(client("room"))?;
        // The room asked for its first token.
        let first = 1;
        match code {
            "EventsDisabled" => {
                until("the stream is refused twice", || async {
                    Ok(of(&seen(&id).await?, "events").len() >= 2)
                })
                .await?;
                let status = room.status().await.map_err(client("status"))?;
                let worker = status
                    .worker
                    .ok_or_else(|| fail("the room has no worker"))?;
                check(
                    worker.freshness == Freshness::Live
                        && worker.effective == Freshness::Periodic
                        && !worker.stream_open,
                    || format!("with the stream turned off, the worker is {worker:?}"),
                )?;
                let gaps = gaps(&times(&seen(&id).await?, "events"));
                // Never before the retry, but for the moment between the instant the worker counts
                // from and its request.
                let off = gaps
                    .iter()
                    .find(|gap| !(RETRY_MS - 5.0..RETRY_MS + LATE_MS).contains(*gap));
                check(off.is_none(), || {
                    format!(
                        "the stream turned off was opened again after {gaps:?} ms, not {RETRY_MS}"
                    )
                })?;
                writer.write(&room_id, 1).await?;
                reaches(&room, 1, 1).await?;
                reactions.push(format!(
                    "disabled: as in Periodic, again after {gaps:.1?} ms"
                ));
            }
            "Unauthorized" => {
                until("the stream opens", || stream_open(&room)).await?;
                let saw = seen(&id).await?;
                let opens = of(&saw, "events");
                let gap =
                    opens[1]["at"].as_f64().unwrap_or(0.0) - opens[0]["at"].as_f64().unwrap_or(0.0);
                check(
                    opens.len() == 2
                        && authorization(opens[0]) != authorization(opens[1])
                        && tokens.given() == first + 1
                        && gap < LATE_MS,
                    || format!("after Unauthorized, the stream opened as {opens:?}"),
                )?;
                reactions.push(format!(
                    "unauthorized: a new token, again after {gap:.1} ms"
                ));
            }
            "Forbidden" => {
                until("the stream is refused", || async {
                    Ok(of(&seen(&id).await?, "events")
                        .first()
                        .is_some_and(|refused| refused["status"] == 403))
                })
                .await?;
                // The via has the refusal before the worker reads its frame: the write goes once
                // the worker took it, as its last error says, or a request renewed the token (a
                // heartbeat that ends well clears the last error).
                until("the worker takes the refusal", || async {
                    let status = room.status().await.map_err(client("status"))?;
                    let error = status.worker.and_then(|worker| worker.last_error);
                    Ok(matches!(&error, Some(ClientError::Network(message))
                        if message.contains("Forbidden"))
                        || tokens.given() > first)
                })
                .await?;
                let users = room.table("users").map_err(client("table"))?;
                let row = zemdb_client::Row::new()
                    .with("id", Value::Int(1))
                    .with("name", Value::from("user 1"));
                users.insert(&row).await.map_err(client("insert"))?;
                until("the stream opens", || stream_open(&room)).await?;
                let saw = seen(&id).await?;
                let refused = of(&saw, "events")[0];
                let old = authorization(refused);
                let at = refused["at"].as_f64().unwrap_or(0.0);
                let requests = saw["requests"].as_array().cloned().unwrap_or_default();
                let after: Vec<&Json> = requests
                    .iter()
                    .filter(|request| request["at"].as_f64().unwrap_or(0.0) > at)
                    .collect();
                let has = |endpoint: &str| after.iter().any(|r| r["endpoint"] == endpoint);
                // A heartbeat that took the token before the worker took the refusal has the old
                // one, and may reach the server after the refusal, before the write: from the
                // write on, every request has the new one, the stream that opens again included.
                let write = after
                    .iter()
                    .position(|request| request["endpoint"] == "commit");
                let renewed = has("events")
                    && write.is_some_and(|write| {
                        after.iter().enumerate().all(|(i, request)| {
                            authorization(request) != old
                                || (i < write && request["endpoint"] == "heartbeat")
                        })
                    })
                    && tokens.given() == first + 1;
                check(renewed, || {
                    format!("after Forbidden, the requests were {after:?}")
                })?;
                let stale = after
                    .iter()
                    .filter(|request| authorization(request) == old)
                    .count();
                let renewing = after
                    .iter()
                    .find(|request| authorization(request) != old)
                    .map_or("none", |r| r["endpoint"].as_str().unwrap_or("?"));
                reactions.push(format!(
                    "forbidden: {} requests after it, {stale} heartbeats with the old token, the \
                     first with a new one a {renewing}",
                    after.len()
                ));
            }
            _ => {
                until("the stream opens", || stream_open(&room)).await?;
                let saw = seen(&id).await?;
                let opens = of(&saw, "events");
                let gaps = gaps(&times(&saw, "events"));
                // The backoff doubles from 50 ms up to 300 ms: each retry within its longest delay
                // and the wide margin.
                let ceilings = [50.0, 100.0, 200.0];
                let late = gaps
                    .iter()
                    .zip(ceilings)
                    .find(|(gap, ceiling)| **gap > ceiling + LATE_MS);
                check(
                    opens.len() == 4 && late.is_none() && tokens.given() == first,
                    || format!("after RateLimited, the stream opened after {gaps:?} ms: {opens:?}"),
                )?;
                reactions.push(format!("rate limited: again after {gaps:.1?} ms"));
            }
        }
        zemdb.shutdown().await.map_err(client("shutdown"))?;
    }
    writer.shutdown().await?;
    reactions.push(forbidden_heartbeat(run).await?);
    note(&reactions.join("; "));
    Ok(())
}

/// A heartbeat refused with `Forbidden`: the next request of the room renews the token, here the
/// next heartbeat of the worker, in a room in `Periodic`, where nothing else is sent; it is sent
/// once the worker took the refusal, so it carries the new token.
async fn forbidden_heartbeat(run: &str) -> Result<String, JsError> {
    let room_id = create_room(run, "forbidden-beat", json!({})).await?;
    let id = format!("forbidden-beat-{run}");
    let faults = json!([{ "endpoint": "heartbeat", "times": 1,
        "fault": { "refuse": { "code": "Forbidden" } } }]);
    let transport = transport_of(&via(&id, faults).await?)?;
    let tokens = Tokens::default();
    let dir = scenario(run, "forbidden-beat");
    let zemdb = facade(&dir, &transport, config(Freshness::Periodic), &tokens).await?;
    let _room = zemdb.room(room_id).await.map_err(client("room"))?;
    until("two heartbeats reach the server", || async {
        Ok(of(&seen(&id).await?, "heartbeat").len() >= 2)
    })
    .await?;
    let saw = seen(&id).await?;
    let beats = of(&saw, "heartbeat");
    check(
        beats[0]["status"] == 403
            && authorization(beats[1]) != authorization(beats[0])
            && tokens.given() == 2,
        || format!("after a heartbeat refused with Forbidden, the heartbeats were {beats:?}"),
    )?;
    zemdb.shutdown().await.map_err(client("shutdown"))?;
    Ok("forbidden on a heartbeat: the next one with a new token".to_string())
}

/// The ends of an event of the blocks that a via wrote of a stream, `ends`, without the comment
/// with which the server opens it: its end is the first one, in the first block with an end, and
/// the blocks before that one are its pieces.
fn events_of(ends: &[u64]) -> Vec<u64> {
    let Some(at) = ends.iter().position(|&ends| ends > 0) else {
        return ends.to_vec();
    };
    let rest = (ends[at] > 1).then(|| ends[at] - 1);
    rest.into_iter()
        .chain(ends[at + 1..].iter().copied())
        .collect()
}

/// More rooms in `Live` than the streams of the transport (2): the others go on as in `Periodic`,
/// with the stream closed and `Live` in their status, and catch up by their heartbeats; the
/// requests of all of them go, over HTTP/1.1; and a room that lets its stream go (closed, or in
/// `Periodic`) lets another one in.
#[wasm_bindgen]
pub async fn fetch_streams(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "fetch_streams", streams(&run)).await
}

async fn streams(run: &str) -> Result<(), JsError> {
    // More than the connections of an origin over HTTP/1.1, six in a browser.
    const ROOMS: usize = 7;
    let writer = Writer::new().await?;
    let id = format!("streams-{run}");
    let transport = transport(&via(&id, json!([])).await?, 60_000.0, 2)?;
    let tokens = Tokens::default();
    let dir = scenario(run, "streams");
    let zemdb = facade(&dir, &transport, config(Freshness::Live), &tokens).await?;
    let mut rooms = Vec::new();
    for index in 0..ROOMS {
        let room_id = create_room(run, &format!("streams-{index}"), json!({})).await?;
        rooms.push(zemdb.room(room_id).await.map_err(client("room"))?);
    }
    let open = |rooms: Vec<RoomHandle>| async move {
        let mut open = Vec::new();
        for room in &rooms {
            open.push(stream_open(room).await?);
        }
        Ok::<_, JsError>(open)
    };
    until("two streams open", || async {
        Ok(open(rooms.clone())
            .await?
            .iter()
            .filter(|open| **open)
            .count()
            == 2)
    })
    .await?;
    sleep(500).await?;
    let opened = open(rooms.clone()).await?;
    check(opened.iter().filter(|open| **open).count() == 2, || {
        format!("the streams open are {opened:?}")
    })?;
    for room in &rooms {
        let status = room.status().await.map_err(client("status"))?;
        let worker = status
            .worker
            .ok_or_else(|| fail("a room without a worker"))?;
        check(
            worker.freshness == Freshness::Live && worker.effective == Freshness::Live,
            || format!("a room over the streams of the transport is {worker:?}"),
        )?;
    }
    let saw = seen(&id).await?;
    check(flight(&saw, "max_in_flight", "events") == 2, || {
        format!(
            "the server saw {} streams at once",
            flight(&saw, "max_in_flight", "events")
        )
    })?;
    // The error of a room over the limit, from the refusal in place, says why: the error of the
    // last step of its worker, which a heartbeat that succeeds clears.
    let limited = "The transport has its 2 event streams open";
    until("a room over the limit says why in its error", || async {
        for room in &rooms {
            let status = room.status().await.map_err(client("status"))?;
            let error = status.worker.and_then(|worker| worker.last_error);
            if error.is_some_and(|error| error.to_string().contains(limited)) {
                return Ok(true);
            }
        }
        Ok(false)
    })
    .await?;
    // The requests of every room go, and what another client writes reaches every one.
    for (key, room) in (1..).zip(&rooms) {
        let users = room.table("users").map_err(client("table"))?;
        let written = users
            .insert(
                &zemdb_client::Row::new()
                    .with("id", Value::Int(key))
                    .with("name", Value::from(name(key).as_str())),
            )
            .await;
        written.map_err(client("insert"))?;
        writer.write(room.room_id(), key + 100).await?;
    }
    for room in &rooms {
        reaches(room, 2, 2).await?;
    }
    // A room that lets its stream go lets another one in.
    let streaming: Vec<usize> = (0..ROOMS).filter(|index| opened[*index]).collect();
    let (closing, periodic) = (streaming[0], streaming[1]);
    rooms[closing].close().await.map_err(client("close"))?;
    rooms[periodic].set_freshness(Freshness::Periodic);
    let left: Vec<RoomHandle> = (0..ROOMS)
        .filter(|index| *index != closing && *index != periodic)
        .map(|index| rooms[index].clone())
        .collect();
    until("two other rooms open their streams", || async {
        Ok(open(left.clone())
            .await?
            .iter()
            .filter(|open| **open)
            .count()
            == 2)
    })
    .await?;
    // The server counts a stream until it sees its connection close, which may come after the
    // transport let its place go to another: the two streams it ends with.
    until("the server has two streams open", || async {
        Ok(flight(&seen(&id).await?, "in_flight", "events") == 2)
    })
    .await?;
    let opens = of(&seen(&id).await?, "events").len();
    zemdb.shutdown().await.map_err(client("shutdown"))?;
    writer.shutdown().await?;
    note(&format!(
        "{ROOMS} rooms in Live over 2 streams: their writes went, and the stream of a room \
         closed and of one in Periodic went to two others; {opens} openings reached the server"
    ));
    Ok(())
}

/// The longest `fetch_streams_swapped` may take: if it fails, it waits for its tokens to expire.
const SWAPPED_LIMIT_MS: i32 = 45_000;

/// Four rooms of a client in `Live` over a transport of two streams, swapped four times as an
/// application that shows two rooms at a time: once the two rooms that have their stream open
/// share none with the two that the last swap put in `Periodic`, the application allocates
/// memory, and puts those two in `Periodic` and the other two in `Live`. Each stream dropped
/// closes its connection: the streams of each swap open, two more for the server each time, and
/// afterwards a write is confirmed at once, and the server sees two streams open. A stream dropped
/// and left open would hold a connection of the origin until the server ended it, when its token
/// expired: after two swaps, the four left open and the two of the rooms in `Live` would take the
/// six connections of an origin over HTTP/1.1, and the third swap would not come through: the
/// rooms put in `Periodic` would keep their streams, as their workers wait for a connection, and
/// the streams of the others would not open, nor would the write go. The memory allocated lets the
/// collector of the browser run between the opening of each stream and its abort; and the swaps
/// have to end well before the tokens expire ([`SWAPPED_TTL_SECS`]), which would let go of a stream
/// left open. In Chromium the abort of a `fetch` reaches it whether or not its `Request` lives:
/// there this step fails only with a transport that does not abort; in WebKit, also with one that
/// lets the `Request` go.
#[wasm_bindgen]
pub async fn fetch_streams_swapped(run: String) -> Result<(), JsError> {
    within(
        SWAPPED_LIMIT_MS,
        "fetch_streams_swapped",
        streams_swapped(&run),
    )
    .await
}

/// The rooms of `rooms` whose worker has its stream open, once they are two and none of them is
/// in `not`, within [`WAIT_MS`]: a room put in `Periodic` while a heartbeat of its worker is in
/// flight keeps its stream until the heartbeat ends, so a pair with one room of `not` is a swap
/// halfway. Otherwise an error that says which have it, and what the via `id` answered then, and
/// after how long: in a browser where the streams left open hold its connections, its answer may
/// wait for them to end.
async fn two_streaming(
    opened: &Arc<Client>,
    rooms: &[RoomId],
    not: &[usize],
    id: &str,
) -> Result<Vec<usize>, JsError> {
    let deadline = now()? + WAIT_MS;
    loop {
        let mut open = Vec::new();
        for (index, room_id) in rooms.iter().enumerate() {
            let status = opened.status(room_id.clone()).await;
            let status = status.map_err(client("status"))?;
            if status.worker.is_some_and(|worker| worker.stream_open) {
                open.push(index);
            }
        }
        if open.len() == 2 && open.iter().all(|room| !not.contains(room)) {
            return Ok(open);
        }
        if now()? >= deadline {
            let asked = now()?;
            let saw = seen(id).await?;
            let took = now()? - asked;
            let (streams, most) = (
                flight(&saw, "in_flight", "events"),
                flight(&saw, "max_in_flight", "events"),
            );
            return Err(fail(format!(
                "two rooms with their stream open, none of them in {not:?}, within {WAIT_MS} ms: \
                 the rooms {open:?} have it; asked then, the via answered after {took:.0} ms that \
                 it had {streams} streams in flight, and {most} at most at once"
            )));
        }
        sleep(20).await?;
    }
}

// `Client::set_freshness` takes the client in an `Arc`: in wasm32 the client is not `Send`, and the
// `Arc` is its API all the same.
#[allow(clippy::arc_with_non_send_sync)]
async fn streams_swapped(run: &str) -> Result<(), JsError> {
    const ROOMS: usize = 4;
    const TOKENS: Expiring = Expiring(SWAPPED_TTL_SECS);
    let id = format!("swapped-{run}");
    let path = via(&id, json!([])).await?;
    let mut rooms = Vec::new();
    for index in 0..ROOMS {
        rooms.push(create_room(run, &format!("swapped-{index}"), json!({})).await?);
    }
    let mut config = config(Freshness::Live);
    config.write_timeout = Duration::from_secs(4);
    let (storage, metadata) = (MemoryStorageEngine::new(), MemoryMetadata::default());
    let first = now()?;
    let opened = Client::open(
        config,
        storage,
        metadata,
        transport(&path, 60_000.0, 2)?,
        TOKENS,
    );
    let opened = Arc::new(opened.await.map_err(client("Client::open"))?);
    for room_id in &rooms {
        let token = TOKENS.token(&opened.client_id(), room_id).await;
        let token = token.map_err(|err| fail(err.to_string()))?;
        let room = opened.open_room(room_id.clone(), token).await;
        room.map_err(client("open_room"))?;
    }
    let issued = now()?;
    let outcome = swap_and_write(&opened, &rooms, &id, first).await;
    let shut = opened.shutdown().await;
    // The streams that a failed step left open take the connections of the origin until their
    // tokens expire.
    if outcome.is_err() {
        TOKENS.outlive(issued).await?;
    }
    note(&outcome?);
    shut.map_err(client("shutdown"))
}

/// Swaps the rooms that have a stream four times ([`swap`]), and then writes in the first room:
/// what the step notes, or why it fails. The swaps have to end within 12 s of `first`, when the
/// client began to open: its tokens came from then on, and the server rounds their expiry down to
/// the second, so they end at least 7 s before the first of them expires.
async fn swap_and_write(
    opened: &Arc<Client>,
    rooms: &[RoomId],
    id: &str,
    first: f64,
) -> Result<String, JsError> {
    const ROUNDS: usize = 4;
    // The write may take its deadline (4 s), and its time with a margin: 7 s at least, as the
    // server rounds the expiry of a token down to the second.
    const BEFORE_EXPIRY_MS: f64 = 8000.0;
    swap(opened, rooms, ROUNDS, id).await?;
    let started = now()?;
    let written = opened.write(rooms[0].clone(), insert(1, &name(1))).await;
    let took = now()? - started;
    let saw = seen(id).await?;
    let (streams, most) = (
        flight(&saw, "in_flight", "events"),
        flight(&saw, "max_in_flight", "events"),
    );
    let all = of(&saw, "events").len();
    let two = until("the server has two streams open", || async {
        Ok(flight(&seen(id).await?, "in_flight", "events") == 2)
    })
    .await;
    let said = format!(
        "{ROUNDS} times, the two rooms of {} with a stream went to Periodic and the other two to \
         Live, once these had theirs open: the server saw {all} streams open, {most} at most at \
         once; then a write gave {written:?} after {took:.0} ms, and the server had {streams} \
         streams open right after it",
        rooms.len()
    );
    let swapped_in = started - first;
    let late = swapped_in > SWAPPED_TTL_SECS as f64 * 1000.0 - BEFORE_EXPIRY_MS;
    check(!late, || {
        format!(
            "{said}; but the swaps ended {swapped_in:.0} ms after the client began to open, too \
             close to the expiry of its tokens ({SWAPPED_TTL_SECS} s) for a stream left open to \
             show"
        )
    })?;
    // The streams of the rooms put in `Live` open only once those of the others went, as the
    // transport has two: each swap opens two, besides the first two.
    let least = 2 * (ROUNDS + 1);
    check(all >= least, || {
        format!("{said}; but the swaps open {least} streams at least, two each and the first two")
    })?;
    // A write past its deadline (4 s) is uncertain: well within it, it is confirmed.
    check(written.is_ok() && took <= 2000.0 && two.is_ok(), || {
        said.clone()
    })?;
    Ok(said)
}

/// `rounds` times, once two of `rooms` have their stream open, and share none with the two that
/// the last round put in `Periodic`, allocates memory and puts those two in `Periodic` and the
/// others in `Live`; and then waits for the others to have theirs open.
async fn swap(
    opened: &Arc<Client>,
    rooms: &[RoomId],
    rounds: usize,
    id: &str,
) -> Result<(), JsError> {
    for room_id in rooms {
        let live = opened.set_freshness(room_id.clone(), Freshness::Live).await;
        live.map_err(client("set_freshness"))?;
    }
    let mut before = Vec::new();
    for _ in 0..rounds {
        let streaming = two_streaming(opened, rooms, &before, id).await?;
        collect().await?;
        for (index, room_id) in rooms.iter().enumerate() {
            let freshness = if streaming.contains(&index) {
                Freshness::Periodic
            } else {
                Freshness::Live
            };
            let set = opened.set_freshness(room_id.clone(), freshness).await;
            set.map_err(client("set_freshness"))?;
        }
        before = streaming;
    }
    two_streaming(opened, rooms, &before, id).await.map(drop)
}

/// The syncs of the workers of two rooms that catch up at once go one at a time, over the
/// permit of the syncs; a sync cut while it holds the permit lets it go, and a sync that waits
/// for it is cut with its room.
#[wasm_bindgen]
pub async fn fetch_permits_syncs(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "fetch_permits_syncs", permits_syncs(&run)).await
}

async fn permits_syncs(run: &str) -> Result<(), JsError> {
    let writer = Writer::new().await?;
    let mut ids = Vec::new();
    for name in ["syncs-a", "syncs-b", "held", "waiting", "cut"] {
        let room_id = create_room(run, name, json!({})).await?;
        for key in 1..=3 {
            writer.write(&room_id, key).await?;
        }
        ids.push(room_id);
    }
    writer.shutdown().await?;
    let id = format!("syncs-{run}");
    let faults = json!([
        { "endpoint": "sync", "room": ids[2].as_str(), "fault": "silent" },
        { "endpoint": "sync", "fault": { "delay": { "ms": 400 } } },
    ]);
    let transport = transport_of(&via(&id, faults).await?)?;
    let tokens = Tokens::default();
    let dir = scenario(run, "syncs");
    let zemdb = facade(&dir, &transport, config(Freshness::Periodic), &tokens).await?;
    let a = zemdb.room(ids[0].clone()).await.map_err(client("room"))?;
    let b = zemdb.room(ids[1].clone()).await.map_err(client("room"))?;
    reaches(&a, 3, 3).await?;
    reaches(&b, 3, 3).await?;
    let seen1 = seen(&id).await?;
    let together = flight(&seen1, "max_in_flight", "sync");
    check(together == 1 && of(&seen1, "sync").len() >= 2, || {
        format!("{together} syncs of the worker were in flight at once")
    })?;

    // A sync held by the server, with the permit: the syncs of the others wait for it. Its own
    // request, which the server never answers: one more sync of the rooms before it may still be
    // in flight, and the permit would go to whichever sync asked first.
    let held = zemdb.room(ids[2].clone()).await.map_err(client("room"))?;
    until("the sync of the room held reaches the server", || async {
        let saw = seen(&id).await?;
        Ok(of(&saw, "sync")
            .iter()
            .any(|sync| sync["room"] == ids[2].as_str()))
    })
    .await?;
    let waiting = zemdb.room(ids[3].clone()).await.map_err(client("room"))?;
    let cut = zemdb.room(ids[4].clone()).await.map_err(client("room"))?;
    sleep(1000).await?;
    let syncs = of(&seen(&id).await?, "sync").len();
    check(
        rows(&waiting).await?.0 == 0 && rows(&cut).await?.0 == 0,
        || "a room synced while another sync held the permit".to_string(),
    )?;
    // The sync that waits for the permit is cut with its room.
    let started = now()?;
    cut.close().await.map_err(client("close"))?;
    let closing = now()? - started;
    check(closing < LATE_MS, || {
        format!("closing a room whose sync waits took {closing} ms")
    })?;
    // Closing the room cuts the sync that holds it, which lets it go.
    held.close().await.map_err(client("close"))?;
    let released = now()?;
    reaches(&waiting, 3, 3).await?;
    let after = now()? - released;
    zemdb.shutdown().await.map_err(client("shutdown"))?;
    note(&format!(
        "the syncs of two rooms went one at a time ({together} at once); with one held, {syncs} \
         syncs had reached the server; closing a room whose sync waited took {closing:.1} ms, \
         and the room that waited synced {after:.1} ms after the held one was cut"
    ));
    Ok(())
}

/// The downloads of the workers of two rooms behind the log go one at a time, over the permit of
/// the transfers: one of a room in `Live`, which its sync downloads once its stream opens, and one
/// of a room in `Periodic`, which the task of its transfers downloads. Meanwhile a third room syncs
/// soon, while a download is in flight: a long download, also one of a sync, does not hold back
/// the sync of another room. After its download, a sync takes the permit of the syncs again, and
/// the download of a confirmation goes over the permit of the transfers too.
#[wasm_bindgen]
pub async fn fetch_permits_transfers(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "fetch_permits_transfers", permits_transfers(&run)).await
}

async fn permits_transfers(run: &str) -> Result<(), JsError> {
    const CHUNK_MS: u64 = 2000;
    let mut behind = Vec::new();
    for name in ["behind-x", "behind-y"] {
        let room_id = create_room(run, name, json!({ "ram_max_ops": 5 })).await?;
        let made = json!({ "room_id": room_id.as_str(), "rows": 20, "more": 3 });
        harness("/harness/behind", made, 200).await?;
        behind.push(room_id);
    }
    let writer = Writer::new().await?;
    let ahead = create_room(run, "ahead", json!({})).await?;
    for key in 1..=3 {
        writer.write(&ahead, key).await?;
    }
    writer.shutdown().await?;
    let id = format!("transfers-{run}");
    let faults = json!([
        { "endpoint": "snapshot/chunk", "fault": { "delay": { "ms": CHUNK_MS } } },
        { "endpoint": "sync", "fault": { "delay": { "ms": 100 } } },
    ]);
    let transport = transport_of(&via(&id, faults).await?)?;
    let tokens = Tokens::default();
    let dir = scenario(run, "transfers");
    let zemdb = facade(&dir, &transport, config(Freshness::Periodic), &tokens).await?;
    let x = zemdb
        .room(behind[0].clone())
        .await
        .map_err(client("room"))?;
    x.set_freshness(Freshness::Live);
    let y = zemdb
        .room(behind[1].clone())
        .await
        .map_err(client("room"))?;
    until("a download reaches the server", || async {
        Ok(flight(&seen(&id).await?, "in_flight", "snapshot/chunk") == 1)
    })
    .await?;
    let started = now()?;
    let z = zemdb.room(ahead).await.map_err(client("room"))?;
    reaches(&z, 3, 3).await?;
    let synced = now()? - started;
    let seen1 = seen(&id).await?;
    check(flight(&seen1, "in_flight", "snapshot/chunk") == 1, || {
        format!("the room ahead synced only once no download was in flight, after {synced} ms")
    })?;
    // Its first heartbeat within an interval, and its sync, well before a download ends.
    let soon = CHUNK_MS as f64 - LATE_MS;
    check(synced < soon, || {
        format!("the room ahead synced after {synced} ms, while a download took {CHUNK_MS}")
    })?;
    reaches(&x, 23, 23).await?;
    reaches(&y, 23, 23).await?;
    let seen2 = seen(&id).await?;
    let together = flight(&seen2, "max_in_flight", "snapshot/chunk");
    let chunks = of(&seen2, "snapshot/chunk").len();
    check(together == 1 && chunks >= 2, || {
        format!("{together} chunks of downloads were in flight at once, of {chunks}")
    })?;
    zemdb.shutdown().await.map_err(client("shutdown"))?;
    let again = reacquired(run).await?;
    let confirmed = confirmation(run, CHUNK_MS).await?;
    note(&format!(
        "{chunks} chunks of the downloads of two rooms behind the log (one in Live, one in \
         Periodic), {together} at a time, each held {CHUNK_MS} ms by the server; meanwhile a \
         third room synced in {synced:.1} ms; {again}; {confirmed}"
    ));
    Ok(())
}

/// After the download of its sync, the sync of a room takes the permit of the syncs again before
/// it goes on: the sync of another room, which came while the download was in flight and which
/// the server never answers, holds it, and the room that downloaded installs its snapshot and
/// syncs nothing more until that sync is cut.
async fn reacquired(run: &str) -> Result<String, JsError> {
    // Long enough for the sync of the other room to come while it is in flight.
    const CHUNK_MS: u64 = 1000;
    let behind = create_room(run, "reacquired", json!({ "ram_max_ops": 5 })).await?;
    let made = json!({ "room_id": behind.as_str(), "rows": 20, "more": 3 });
    harness("/harness/behind", made, 200).await?;
    let writer = Writer::new().await?;
    let holding = create_room(run, "holding", json!({})).await?;
    for key in 1..=3 {
        writer.write(&holding, key).await?;
    }
    writer.shutdown().await?;
    let id = format!("reacquired-{run}");
    let faults = json!([
        { "endpoint": "snapshot/chunk", "fault": { "delay": { "ms": CHUNK_MS } } },
        { "endpoint": "sync", "room": holding.as_str(), "fault": "silent" },
    ]);
    let transport = transport_of(&via(&id, faults).await?)?;
    let tokens = Tokens::default();
    let dir = scenario(run, "reacquired");
    let zemdb = facade(&dir, &transport, config(Freshness::Live), &tokens).await?;
    let room = zemdb.room(behind.clone()).await.map_err(client("room"))?;
    until("the download of the sync reaches the server", || async {
        Ok(flight(&seen(&id).await?, "in_flight", "snapshot/chunk") == 1)
    })
    .await?;
    let held = zemdb.room(holding.clone()).await.map_err(client("room"))?;
    until("the sync of the room held reaches the server", || async {
        let saw = seen(&id).await?;
        Ok(of(&saw, "sync")
            .iter()
            .any(|sync| sync["room"] == holding.as_str()))
    })
    .await?;
    // It took the permit of the syncs while the download was in flight.
    check(
        flight(&seen(&id).await?, "in_flight", "snapshot/chunk") == 1,
        || "the sync held came once the download had ended".to_string(),
    )?;
    until("the download ends", || async {
        Ok(flight(&seen(&id).await?, "in_flight", "snapshot/chunk") == 0)
    })
    .await?;
    until("the room installs its snapshot", || async {
        Ok(rows(&room).await?.0 >= 20)
    })
    .await?;
    // Time for a sync that does not wait for the permit to go.
    sleep(300).await?;
    let saw = seen(&id).await?;
    let ended = of(&saw, "snapshot/chunk")
        .iter()
        .filter_map(|chunk| chunk["done"].as_f64())
        .fold(0.0, f64::max);
    let after = of(&saw, "sync")
        .iter()
        .filter(|sync| sync["room"] == behind.as_str())
        .filter(|sync| sync["at"].as_f64().is_some_and(|at| at > ended))
        .count();
    let reached = rows(&room).await?;
    check(after == 0 && reached == (20, 20), || {
        format!(
            "while another sync held the permit, the room that downloaded sent {after} syncs \
             after its download, and has {} rows at {}",
            reached.0, reached.1
        )
    })?;
    // Closing the room cuts the sync that holds the permit, which lets it go.
    held.close().await.map_err(client("close"))?;
    let released = now()?;
    reaches(&room, 23, 23).await?;
    let caught_up = now()? - released;
    zemdb.shutdown().await.map_err(client("shutdown"))?;
    Ok(format!(
        "after its download, a room waited for the permit of the syncs, which another sync held, \
         and caught up {caught_up:.1} ms after that sync was cut"
    ))
}

/// The download of a confirmation (`Transfer::Beat`) goes over the permit of the transfers too:
/// a room in `Live` that waits for a snapshot that no reply announced downloads it once the event
/// `snapshot_available` comes, with the heartbeat of the task of its transfers, while another room
/// downloads in its sync. The heartbeats of the worker are far apart, so that the event, and not
/// one of them, starts the download.
async fn confirmation(run: &str, chunk_ms: u64) -> Result<String, JsError> {
    let mut rooms = Vec::new();
    for (name, stage) in [("confirmed", false), ("downloading", true)] {
        let room_id = create_room(run, name, json!({ "ram_max_ops": 5 })).await?;
        let made = json!({ "room_id": room_id.as_str(), "rows": 20, "stage": stage });
        harness("/harness/behind", made, 200).await?;
        rooms.push(room_id);
    }
    let id = format!("confirmation-{run}");
    let faults =
        json!([{ "endpoint": "snapshot/chunk", "fault": { "delay": { "ms": chunk_ms } } }]);
    let transport = transport_of(&via(&id, faults).await?)?;
    let tokens = Tokens::default();
    let dir = scenario(run, "confirmation");
    let mut config = config(Freshness::Live);
    config.heartbeat_interval = Duration::from_secs(59);
    let zemdb = facade(&dir, &transport, config, &tokens).await?;
    let confirmed = zemdb.room(rooms[0].clone()).await.map_err(client("room"))?;
    until("the stream of the room that waits opens", || {
        stream_open(&confirmed)
    })
    .await?;
    let downloading = zemdb.room(rooms[1].clone()).await.map_err(client("room"))?;
    until("the download in a sync reaches the server", || async {
        Ok(flight(&seen(&id).await?, "in_flight", "snapshot/chunk") == 1)
    })
    .await?;
    let staged = json!({ "room_id": rooms[0].as_str(), "rows": 20 });
    harness("/harness/stage", staged, 200).await?;
    reaches(&downloading, 20, 20).await?;
    reaches(&confirmed, 20, 20).await?;
    let saw = seen(&id).await?;
    let together = flight(&saw, "max_in_flight", "snapshot/chunk");
    let chunks = of(&saw, "snapshot/chunk").len();
    check(together == 1 && chunks == 2, || {
        format!(
            "{together} chunks of a confirmation and a sync were in flight at once, of {chunks}"
        )
    })?;
    zemdb.shutdown().await.map_err(client("shutdown"))?;
    Ok(format!(
        "the download of a confirmation and that of a sync went {together} at a time"
    ))
}

/// The upload of a snapshot that the server asks of the client goes over the permit of the
/// transfers too: while a room in `Periodic`, whose client the server designates to upload a
/// snapshot (the ack of a heartbeat of its worker says so), uploads it, the download of another
/// room, behind the log, waits, and goes once the upload ended. The via never sees a chunk of the
/// one and a chunk of the other at once.
#[wasm_bindgen]
pub async fn fetch_permits_uploads(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "fetch_permits_uploads", permits_uploads(&run)).await
}

async fn permits_uploads(run: &str) -> Result<(), JsError> {
    const CHUNK_MS: u64 = 1000;
    let uploads = create_room(run, "uploads", json!({ "ram_max_ops": 5 })).await?;
    let behind = create_room(run, "downloads", json!({ "ram_max_ops": 5 })).await?;
    let made = json!({ "room_id": behind.as_str(), "rows": 20, "more": 3 });
    harness("/harness/behind", made, 200).await?;
    let id = format!("uploads-{run}");
    let faults = json!([
        { "endpoint": "snapshot/upload-chunk", "fault": { "delay": { "ms": CHUNK_MS } } },
    ]);
    let transport = transport_of(&via(&id, faults).await?)?;
    let tokens = Tokens::default();
    let dir = scenario(run, "uploads");
    let zemdb = facade(&dir, &transport, config(Freshness::Periodic), &tokens).await?;
    let uploading = zemdb.room(uploads.clone()).await.map_err(client("room"))?;
    until("the room that uploads registers", || async {
        Ok(uploading
            .status()
            .await
            .map_err(client("status"))?
            .registered)
    })
    .await?;
    // Another client writes the room and leaves; once this one acknowledged the head, which
    // prunes the log, a third registers without a cursor and needs a snapshot, which the server
    // asks of this one.
    let needs = json!({ "room_id": uploads.as_str(), "rows": 20 });
    let needed = harness("/harness/needs", needs, 200).await?;
    let needed: Json = serde_json::from_str(&needed).map_err(|err| fail(err.to_string()))?;
    check(needed["snapshot"].is_null(), || {
        format!("the client that needs a snapshot found one: {needed}")
    })?;
    until("the upload reaches the server", || async {
        Ok(flight(&seen(&id).await?, "in_flight", "snapshot/upload-chunk") == 1)
    })
    .await?;
    let started = now()?;
    let downloading = zemdb.room(behind.clone()).await.map_err(client("room"))?;
    reaches(&downloading, 23, 23).await?;
    let caught_up = now()? - started;
    until("the upload ends", || async {
        Ok(flight(&seen(&id).await?, "in_flight", "snapshot/upload-chunk") == 0)
    })
    .await?;
    let saw = seen(&id).await?;
    let (uploaded, downloaded) = (
        of(&saw, "snapshot/upload-chunk"),
        of(&saw, "snapshot/chunk"),
    );
    let staged = uploaded.iter().all(|chunk| chunk["status"] == 200);
    check(
        staged && !uploaded.is_empty() && !downloaded.is_empty(),
        || format!("the via saw the uploads {uploaded:?} and the downloads {downloaded:?}"),
    )?;
    let span = |request: &Json| (request["at"].as_f64(), request["done"].as_f64());
    let apart = uploaded.iter().all(|up| {
        downloaded.iter().all(|down| match (span(up), span(down)) {
            ((Some(up_at), Some(up_done)), (Some(down_at), Some(down_done))) => {
                up_done <= down_at || down_done <= up_at
            }
            _ => false,
        })
    });
    check(apart, || {
        format!("a chunk of an upload and one of a download were in flight at once: {saw}")
    })?;
    zemdb.shutdown().await.map_err(client("shutdown"))?;
    note(&format!(
        "the upload of a snapshot that the server asked for ({} chunks, each held {CHUNK_MS} ms \
         by the server, with the tail of the log at {}) and the download of another room ({} \
         chunks) went one at a time; the room behind the log caught up {caught_up:.1} ms after \
         it opened",
        uploaded.len(),
        needed["tail"],
        downloaded.len()
    ));
    Ok(())
}

/// The acceptance with the real server: a client in `Live` writes, and what another client
/// writes comes through its event stream; the client stays open across the reload.
#[wasm_bindgen]
pub async fn fetch_accept(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "fetch_accept", accept(&run)).await
}

async fn accept(run: &str) -> Result<(), JsError> {
    let room_id = create_room(run, "accept", json!({})).await?;
    let transport = transport_of("/")?;
    let tokens = Tokens::default();
    let dir = scenario(run, "accept");
    let zemdb = facade(&dir, &transport, config(Freshness::Live), &tokens).await?;
    let room = zemdb.room(room_id.clone()).await.map_err(client("room"))?;
    until("the stream opens", || stream_open(&room)).await?;
    let users = room.table("users").map_err(client("table"))?;
    for key in 1..=3 {
        let row = zemdb_client::Row::new()
            .with("id", Value::Int(key))
            .with("name", Value::from(name(key).as_str()));
        users.insert(&row).await.map_err(client("insert"))?;
    }
    let writer = Writer::new().await?;
    for key in 4..=5 {
        writer.write(&room_id, key).await?;
    }
    writer.shutdown().await?;
    reaches(&room, 5, 5).await?;
    HELD.with(|held| *held.borrow_mut() = Some((zemdb, room)));
    Ok(())
}

/// After the reload: another client writes, and without network the room opens from its
/// metadata, reads what it had, and a write is `Offline`; once the network is back, the worker
/// catches the room up, and in `Live` what another client writes comes through its stream.
#[wasm_bindgen]
pub async fn fetch_accept_after_reload(run: String) -> Result<(), JsError> {
    within(
        LIMIT_MS,
        "fetch_accept_after_reload",
        accept_after_reload(&run),
    )
    .await
}

async fn accept_after_reload(run: &str) -> Result<(), JsError> {
    let room_id = room_id(&format!("f-{run}-accept"))?;
    let writer = Writer::new().await?;
    for key in 6..=7 {
        writer.write(&room_id, key).await?;
    }
    set_network(false).await?;
    let offline = async {
        let transport = transport_of("/")?;
        let tokens = Tokens::default();
        let dir = scenario(run, "accept");
        let zemdb = facade(&dir, &transport, config(Freshness::Live), &tokens).await?;
        let room = zemdb.room(room_id.clone()).await.map_err(client("room"))?;
        check(rows(&room).await? == (5, 5), || {
            "offline, the room reads other rows".to_string()
        })?;
        let status = room.status().await.map_err(client("status"))?;
        check(!status.registered, || {
            "offline, the room is registered".to_string()
        })?;
        let users = room.table("users").map_err(client("table"))?;
        let row = zemdb_client::Row::new()
            .with("id", Value::Int(9))
            .with("name", Value::from(name(9).as_str()));
        let written = users.insert(&row).await;
        check(matches!(written, Err(ClientError::Offline(_))), || {
            format!("offline, a write gave {written:?}")
        })?;
        Ok::<_, JsError>((zemdb, room))
    };
    let opened = offline.await;
    set_network(true).await?;
    let (zemdb, room) = opened?;
    reaches(&room, 7, 7).await?;
    until("the stream opens", || stream_open(&room)).await?;
    writer.write(&room_id, 8).await?;
    reaches(&room, 8, 8).await?;
    writer.shutdown().await?;
    zemdb.shutdown().await.map_err(client("shutdown"))
}
