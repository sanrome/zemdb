//! The suite `client`, and the steps of the suite `quota` that use the client: the client of the
//! SDK in wasm32 (`zemdb-client` with its feature `wasm`), on the runtime of the event loop of the
//! browser, over the disk engine on the OPFS (`DiskStorageEngine<OpfsFiles>`) and its metadata on
//! the same layer (`FileMetadata`), under `harness/client-{run}/`, each scenario in a directory of
//! its own. Its transport ([`Frames`]) answers in the Worker, with frames made with `zemdb-core`,
//! as a server with one client would:
//! - the facade and its core over the engine of the OPFS: a room that registers and applies a
//!   batch, a write, a write dropped by its caller whose task of the applier ends, and a `watch`
//!   that emits; after the reload, the room opens without network from its metadata, with the
//!   same rows;
//! - the timers of the browser: the heartbeats of the worker at their interval and its backoff,
//!   the deadline of a write and its backoff, and the worker stopped with its sync cut;
//! - the metadata on the OPFS: what a save leaves, read again after the reload, which saves it
//!   again the first time, and after a save that failed, as their generations show;
//! - in the suite `quota`, with the quota of the origin full, what the application sees: the room
//!   does not open, and `discard_room` goes on and frees room.
//!
//! The steps that open a client or its store after the page reloads wait for the files of the
//! Worker that ended as the client does: its store waits in the queue of the lock of its
//! directory, and then for the handles of that Worker (`FileMetadata::wait`), with no retries of
//! their own.
//!
//! The intervals and the deadlines are short, which the configuration of the client allows, and
//! each step checks that none comes before its time: a timer never fires early. After it, each
//! interval, and each retry, has a wide margin, for a moment in which a slow machine stalls
//! ([`LATE_MS`]), and what such a moment does not move has a narrow one, which timers half late
//! miss: the median of the intervals between heartbeats ([`MEDIAN_LATE_MS`]) and the median of the
//! retries of a backoff (its longest delay). The end of a write has a margin of its own
//! ([`DEADLINE_LATE_MS`]). Each step fails if it does not end within [`LIMIT_MS`].

use crate::files::{check, entries};
use crate::js::{failed, now, sleep, within};
use crate::opfs::{file_handle, harness_dir, open};
use async_trait::async_trait;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use futures::StreamExt;
use std::cell::RefCell;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;
use wasm_bindgen::prelude::*;
use wasm_bindgen::JsCast;
use wasm_bindgen_futures::JsFuture;
use web_sys::{FileSystemDirectoryHandle, FileSystemReadWriteOptions, FileSystemSyncAccessHandle};
use zemdb_client::{
    ChangeStream, Client, ClientConfig, ClientError, FileMetadata, Freshness, Key, MetadataStore,
    RoomHandle, RoomMetadata, Row, Scan, TokenError, TokenProvider, TransportClient,
    TransportError, ZemdbClient,
};
use zemdb_core::{
    encode_message, ClientId, ClientMessage, ClientMessageKind, CompactRow, DataType, ErrorCode,
    MutationId, Operation, PrimaryKey, RoomId, Schema, SchemaId, SequencedOperation, ServerMessage,
    TableSchema, Value,
};
use zemdb_storage::{DiskStorageEngine, DiskStorageOptions};

/// The longest a step of the suite may take.
const LIMIT_MS: i32 = 20_000;

/// How late after its time a single timer of the browser may fire in these steps, in
/// milliseconds: a wide margin, for a moment in which a slow machine stalls, which moves one timer.
/// None may fire before its time.
pub(crate) const LATE_MS: f64 = 400.0;

/// How late the median of the intervals between heartbeats may be after the interval, in
/// milliseconds: a moment in which the machine stalls moves an interval, not their median. Timers
/// half late miss it.
pub(crate) const MEDIAN_LATE_MS: f64 = 50.0;

/// How late after its deadline a write may end, in milliseconds: a margin for the turn of the
/// event loop in which the write ends, once its deadline came. Timers half late miss it.
const DEADLINE_LATE_MS: f64 = 150.0;

/// How much earlier than its interval a request may reach the transport after the one before:
/// the worker counts its interval from the instant before it sends a request, which reaches the
/// transport a moment later, and that moment varies by about a millisecond (a request that came
/// later than that does not count against the one after it, up to [`LATE_REQUEST_MS`]:
/// [`early`]).
const SKEW_MS: f64 = 5.0;

/// How much earlier than its interval a request may reach the transport after one that reached
/// it late by as much, in milliseconds: with the machine loaded, a request reached it up to 10 ms
/// late, which made the gap after it shorter by as much ([`early`]).
const LATE_REQUEST_MS: f64 = 15.0;

/// How many gaps before one that came early may make up for it ([`early`]): a request that reaches
/// the transport late may come right after others that did too, and after three in a row, the
/// longer gap is the third before the shorter one.
const MADE_UP_GAPS: usize = 3;

thread_local! {
    /// The client of the suite, its transport and the handle of its room, which a step keeps
    /// open, with the worker of the room, until the Worker ends.
    static HELD: RefCell<Option<(ZemdbClient, Frames, RoomHandle)>> = const { RefCell::new(None) };
    /// The metadata that a step keeps open until the Worker ends, as a client keeps them.
    static STORE: RefCell<Option<FileMetadata>> = const { RefCell::new(None) };
}

/// The schema of the rooms of the suite: a table `users` (id 0) with an integer key `id` and a
/// string `name`.
pub(crate) fn schema() -> Schema {
    let users = TableSchema::builder("users")
        .table_id(0)
        .primary_key("id", DataType::Int)
        .column("name", DataType::String);
    Schema::builder().table(users).build()
}

/// The insert of the row of `key` with `name`, as another client writes it.
pub(crate) fn insert(key: i64, name: &str) -> Operation {
    let row = CompactRow::new(vec![Value::Int(key), Value::from(name)]);
    Operation::insert(0, PrimaryKey::single(key), row, 100)
}

/// The name of the row of `key` that the suite writes first.
pub(crate) fn name(key: i64) -> String {
    format!("user {key}")
}

fn key(key: i64) -> Key {
    Key::new().with("id", Value::Int(key))
}

fn row(key: i64, name: &str) -> Row {
    Row::new()
        .with("id", Value::Int(key))
        .with("name", Value::from(name))
}

pub(crate) fn room_id(name: &str) -> Result<RoomId, JsError> {
    RoomId::new(name).map_err(|err| JsError::new(&err.to_string()))
}

/// The directory of the scenario `name` of the run, relative to the root of the OPFS.
fn scenario(run: &str, name: &str) -> PathBuf {
    PathBuf::from(format!("harness/client-{run}/{name}"))
}

/// Makes an error of the client the failure of `what`.
pub(crate) fn client(what: &str) -> impl FnOnce(ClientError) -> JsError + '_ {
    move |err| JsError::new(&format!("{what}: {err:?}"))
}

/// Makes an error of the store the failure of `what`.
pub(crate) fn store(what: &str) -> impl FnOnce(std::io::Error) -> JsError + '_ {
    move |err| JsError::new(&format!("{what}: {err}"))
}

/// Prints `what` as a note of the run, which the runner shows (`run.mjs`), and gives it to the
/// page, which shows the notes of the step in course to a person who runs it by hand
/// (`{ note }`, `www/harness.js`).
pub(crate) fn note(what: &str) {
    web_sys::console::log_1(&format!("harness note: {what}").into());
    let message = js_sys::Object::new();
    let set = js_sys::Reflect::set(&message, &"note".into(), &what.into());
    let scope = js_sys::global().dyn_into::<web_sys::DedicatedWorkerGlobalScope>();
    if let (Ok(_), Ok(scope)) = (set, scope) {
        // A note that the page does not get is still on the console.
        let _ = scope.post_message(&message);
    }
}

/// The incarnation of the rooms of a [`Frames`].
const INCARNATION: u128 = 0x2026_1128;

/// The room that a [`Frames`] serves: its log, as a server with one client sequences it.
struct Served {
    room_id: RoomId,
    incarnation: u128,
    schema_id: SchemaId,
    schema: Schema,
    log: Vec<SequencedOperation>,
    /// The sequence of each commit, by its mutation id: a retry gets the same one.
    commits: HashMap<MutationId, u64>,
}

impl Served {
    fn head(&self) -> u64 {
        self.log.len() as u64
    }

    /// The operations after `from`, at most `max`.
    fn after(&self, from: u64, max: usize) -> Vec<SequencedOperation> {
        let from = usize::try_from(from).unwrap_or(usize::MAX);
        self.log.iter().skip(from).take(max).cloned().collect()
    }

    /// The reply of a server to `message`.
    fn answer(&mut self, message: &ClientMessage) -> ServerMessage {
        let (head, schema_id) = (self.head().into(), self.schema_id.clone());
        let schema_version = self.schema.version();
        match message.clone() {
            ClientMessage::RegisterClient {
                correlation_id,
                room_id,
                ..
            } if room_id == self.room_id => ServerMessage::Registered {
                correlation_id,
                room_id,
                head_seq: head,
                tail_seq: 1.into(),
                schema_id,
                schema: self.schema.clone(),
                active_snapshot_seq: None,
                room_incarnation: self.incarnation,
            },
            ClientMessage::Sync {
                correlation_id,
                room_id,
                from_seq,
                max_batch_size,
                ..
            } if room_id == self.room_id => {
                let ops = self.after(from_seq.get(), max_batch_size as usize);
                let reached = ops.last().map_or(from_seq.get(), |op| op.seq.get());
                ServerMessage::SyncBatch {
                    correlation_id,
                    room_id,
                    head_seq: head,
                    has_more: reached < self.head(),
                    ops,
                    snapshot_wanted: false,
                    schema_version,
                    schema_id,
                }
            }
            ClientMessage::Heartbeat {
                correlation_id,
                room_id,
                ..
            } if room_id == self.room_id => ServerMessage::HeartbeatAck {
                correlation_id,
                room_id,
                current_head_seq: head,
                snapshot_wanted: false,
                active_snapshot_seq: None,
                schema_version,
                schema_id,
            },
            ClientMessage::Ack {
                correlation_id,
                room_id,
                ack_seq,
                ..
            } if room_id == self.room_id => ServerMessage::AckConfirmed {
                correlation_id,
                room_id,
                ack_seq,
                head_seq: head,
            },
            ClientMessage::Commit {
                correlation_id,
                room_id,
                mutation_id,
                last_ack_seq,
                op,
                ..
            } if room_id == self.room_id => {
                let assigned = match self.commits.get(&mutation_id) {
                    Some(assigned) => *assigned,
                    None => {
                        let assigned = self.head() + 1;
                        self.log.push(SequencedOperation::new(assigned, op));
                        self.commits.insert(mutation_id, assigned);
                        assigned
                    }
                };
                ServerMessage::CommitAck {
                    correlation_id,
                    room_id,
                    mutation_id,
                    assigned_seq: assigned.into(),
                    catchup_ops: self.after(last_ack_seq.get(), usize::MAX),
                    has_more: false,
                    snapshot_wanted: false,
                    schema_version,
                    schema_id: self.schema_id.clone(),
                }
            }
            ClientMessage::DeregisterClient {
                correlation_id,
                room_id,
                client_id,
            } if room_id == self.room_id => ServerMessage::DeregisterAck {
                correlation_id,
                room_id,
                client_id,
            },
            other => ServerMessage::Error {
                correlation_id: None,
                room_id: None,
                code: ErrorCode::BadRequest,
                message: format!(
                    "the transport of the harness does not serve {:?}",
                    other.kind()
                ),
            },
        }
    }
}

/// What a [`Frames`] serves, and what it saw.
#[derive(Default)]
struct Wire {
    room: Option<Served>,
    /// Each request, by its kind, with the instant it came (`performance.now()`).
    requests: Vec<(ClientMessageKind, f64)>,
    /// The cursor and the incarnation of each registration.
    registrations: Vec<(Option<u64>, Option<u128>)>,
    /// The kinds of the requests that get no response, at once.
    failing: HashSet<ClientMessageKind>,
    /// The kinds of the requests that wait without a response until they are dropped.
    holding: HashSet<ClientMessageKind>,
    /// How many requests wait without a response, and how many such were dropped.
    waiting: usize,
    dropped: usize,
}

/// The transport of the suite: it answers in the Worker, with the frames that a server with one
/// client would answer, made with `zemdb-core`. A request of a room it does not serve is a
/// `BadRequest`; without a room, no request gets a response, as without network.
#[derive(Clone, Default)]
pub(crate) struct Frames(Rc<RefCell<Wire>>);

impl fmt::Debug for Frames {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Frames")
    }
}

/// A request that waits without a response: dropping it counts it as dropped.
struct Waiting(Rc<RefCell<Wire>>);

impl Drop for Waiting {
    fn drop(&mut self) {
        let mut wire = self.0.borrow_mut();
        wire.waiting -= 1;
        wire.dropped += 1;
    }
}

impl Frames {
    /// A transport that serves `room_id` with the rows `1..=rows` in its log, each the insert of
    /// another client.
    pub(crate) fn serving(room_id: &RoomId, rows: i64) -> Result<Self, JsError> {
        let schema_id = SchemaId::new("users").map_err(|err| JsError::new(&err.to_string()))?;
        let log =
            (1..=rows).map(|key| SequencedOperation::new(key as u64, insert(key, &name(key))));
        let served = Served {
            room_id: room_id.clone(),
            incarnation: INCARNATION,
            schema_id,
            schema: schema(),
            log: log.collect(),
            commits: HashMap::new(),
        };
        let wire = Wire {
            room: Some(served),
            ..Wire::default()
        };
        Ok(Self(Rc::new(RefCell::new(wire))))
    }

    /// A transport without network: no request gets a response.
    pub(crate) fn offline() -> Self {
        Self::default()
    }

    /// Appends `op` to the log of the room, as a write of another client.
    fn push(&self, op: Operation) {
        let mut wire = self.0.borrow_mut();
        if let Some(room) = wire.room.as_mut() {
            let seq = room.head() + 1;
            room.log.push(SequencedOperation::new(seq, op));
        }
    }

    /// Makes the requests of `kind` fail, or not, from the next one on: how many requests came
    /// before, so that a step counts those after it ([`times`](Self::times)), which see the
    /// change: the transport reads it as it records each request.
    pub(crate) fn fail(&self, kind: ClientMessageKind, failing: bool) -> usize {
        let mut wire = self.0.borrow_mut();
        match failing {
            true => wire.failing.insert(kind),
            false => wire.failing.remove(&kind),
        };
        wire.requests.len()
    }

    /// How many requests came so far.
    fn sent(&self) -> usize {
        self.0.borrow().requests.len()
    }

    fn hold(&self, kind: ClientMessageKind, holding: bool) {
        let mut wire = self.0.borrow_mut();
        match holding {
            true => wire.holding.insert(kind),
            false => wire.holding.remove(&kind),
        };
    }

    /// The instants of the requests of `kind` after the first `after` requests.
    fn times(&self, kind: ClientMessageKind, after: usize) -> Vec<f64> {
        let wire = self.0.borrow();
        let of = wire
            .requests
            .iter()
            .skip(after)
            .filter(|(of, _)| *of == kind);
        of.map(|(_, at)| *at).collect()
    }

    fn count(&self, kind: ClientMessageKind) -> usize {
        self.times(kind, 0).len()
    }

    /// The cursor and the incarnation of each registration.
    fn registrations(&self) -> Vec<(Option<u64>, Option<u128>)> {
        self.0.borrow().registrations.clone()
    }

    /// How many requests wait without a response, and how many such were dropped.
    fn held(&self) -> (usize, usize) {
        let wire = self.0.borrow();
        (wire.waiting, wire.dropped)
    }
}

#[async_trait(?Send)]
impl TransportClient for Frames {
    async fn send(&self, message: &ClientMessage, _token: &str) -> Result<Vec<u8>, TransportError> {
        let kind = message.kind();
        let (failing, holding) = {
            let mut wire = self.0.borrow_mut();
            let at = now().unwrap_or(f64::NAN);
            wire.requests.push((kind, at));
            if let ClientMessage::RegisterClient {
                current_seq,
                known_incarnation,
                ..
            } = message
            {
                let cursor = current_seq.map(|seq| seq.get());
                wire.registrations.push((cursor, *known_incarnation));
            }
            let failing = wire.failing.contains(&kind) || wire.room.is_none();
            (failing, wire.holding.contains(&kind))
        };
        if failing {
            return Err(TransportError("no network in the harness".to_string()));
        }
        if holding {
            self.0.borrow_mut().waiting += 1;
            let _waiting = Waiting(Rc::clone(&self.0));
            std::future::pending::<()>().await;
        }
        let reply = match self.0.borrow_mut().room.as_mut() {
            Some(room) => room.answer(message),
            None => return Err(TransportError("no network in the harness".to_string())),
        };
        encode_message(&reply).map_err(|err| TransportError(err.to_string()))
    }
}

/// The tokens of the suite: one in the format in which the server issues them, of the client id
/// and the room it is asked for, which only a server would check.
#[derive(Debug)]
pub(crate) struct Tokens;

#[async_trait(?Send)]
impl TokenProvider for Tokens {
    async fn token(&self, client_id: &ClientId, room_id: &RoomId) -> Result<String, TokenError> {
        let id = |id: &str| URL_SAFE_NO_PAD.encode(id);
        let (client, room) = (id(client_id.as_str()), id(room_id.as_str()));
        Ok(format!("v1.{client}.{room}.4102444800.00ff"))
    }
}

/// The configuration of the clients of the suite: in `Manual`, so that their workers sync only
/// when a step asks, with the longest heartbeat interval, unless a step sets them.
pub(crate) fn config() -> ClientConfig {
    let mut config = ClientConfig::new("harness");
    config.freshness = Freshness::Manual;
    config.heartbeat_interval = Duration::from_secs(59);
    config
}

/// The engine of the OPFS in `dir`.
pub(crate) fn engine(dir: &Path) -> Result<DiskStorageEngine, JsError> {
    DiskStorageEngine::new(DiskStorageOptions::new(dir))
        .map_err(|err| JsError::new(&format!("DiskStorageEngine::new: {err}")))
}

/// Opens the facade over the engine and the metadata of the OPFS in `dir`, with `frames`: its
/// store waits for the lock of the directory, and then for the handles of a Worker that ended.
pub(crate) async fn facade(
    dir: &Path,
    frames: &Frames,
    config: ClientConfig,
) -> Result<ZemdbClient, JsError> {
    let metadata = FileMetadata::new(dir).wait(true);
    let opened = ZemdbClient::open(config, engine(dir)?, metadata, frames.clone(), Tokens, None);
    opened.await.map_err(client("ZemdbClient::open"))
}

/// Opens the core over the engine and the metadata of the OPFS in `dir`, with `frames`, in the
/// `Arc` that `Client::start_worker` takes. In wasm32 the client is not `Send`, and the `Arc` is
/// its API all the same.
#[allow(clippy::arc_with_non_send_sync)]
async fn core(dir: &Path, frames: &Frames, config: ClientConfig) -> Result<Arc<Client>, JsError> {
    let engine = engine(dir)?;
    let opened = Client::open(
        config,
        engine,
        FileMetadata::new(dir),
        frames.clone(),
        Tokens,
    );
    Ok(Arc::new(opened.await.map_err(client("Client::open"))?))
}

/// The token of `room_id` for `client`.
async fn token(client: &Client, room_id: &RoomId) -> Result<String, JsError> {
    let token = Tokens.token(&client.client_id(), room_id).await;
    token.map_err(|err| JsError::new(&err.to_string()))
}

/// Fails unless the table `users` of `room` has exactly the rows of `expected`, by key.
pub(crate) async fn expect_rows(
    room: &RoomHandle,
    expected: &[(i64, String)],
) -> Result<(), JsError> {
    let users = room.table("users").map_err(client("table"))?;
    let rows = users.scan(&Scan::new()).await.map_err(client("scan"))?;
    let found: Vec<(i64, String)> = rows
        .iter()
        .map(|row| match (row.get("id"), row.get("name")) {
            (Some(Value::Int(id)), Some(Value::String(name))) => Ok((*id, name.to_string())),
            _ => Err(JsError::new(&format!(
                "a row that is not of the suite: {row:?}"
            ))),
        })
        .collect::<Result<_, _>>()?;
    check(found == expected, || {
        format!("the room holds {found:?}, not {expected:?}")
    })?;
    for (id, name) in expected {
        let got = users.get(&key(*id)).await.map_err(client("get"))?;
        check(got == Some(row(*id, name)), || {
            format!("get of {id} gives {got:?}")
        })?;
    }
    Ok(())
}

/// The rows `1..=rows` of the suite, as they are first written.
pub(crate) fn first_rows(rows: i64) -> Vec<(i64, String)> {
    (1..=rows).map(|key| (key, name(key))).collect()
}

/// Fails unless the room is at `head`, registered or not as `registered` says.
async fn expect_head(room: &RoomHandle, head: u64, registered: bool) -> Result<(), JsError> {
    let status = room.status().await.map_err(client("status"))?;
    check(status.head_seq.get() == head, || {
        format!("the room is at {}, not {head}", status.head_seq)
    })?;
    check(status.registered == registered, || {
        format!(
            "the room is registered: {}, not {registered}",
            status.registered
        )
    })
}

/// The held client of the suite, with its transport and the handle of its room.
fn held() -> Result<(ZemdbClient, Frames, RoomHandle), JsError> {
    let held = HELD.with(|held| held.borrow().clone());
    held.ok_or_else(|| JsError::new("no client is open: client_open runs first"))
}

/// The room of the facade of the suite, with the rows it ends with.
const FACADE: &str = "facade";

/// A room that registers through the facade, over the engine and the metadata of the OPFS, and
/// applies the batch of a sync, 20 rows; then a write of the client. The client stays open, with
/// the worker of the room, for the steps after it and across the reload.
#[wasm_bindgen]
pub async fn client_open(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "client_open", open_facade(&run)).await
}

async fn open_facade(run: &str) -> Result<(), JsError> {
    let room_id = room_id(FACADE)?;
    let frames = Frames::serving(&room_id, 20)?;
    let zemdb = facade(&scenario(run, FACADE), &frames, config()).await?;
    let room = zemdb.room(room_id).await.map_err(client("room"))?;
    expect_head(&room, 0, true).await?;
    room.sync().await.map_err(client("sync"))?;
    expect_rows(&room, &first_rows(20)).await?;
    let users = room.table("users").map_err(client("table"))?;
    let written = users.insert(&row(21, &name(21))).await;
    check(written.as_ref().ok() == Some(&key(21)), || {
        format!("the insert of 21 gave {written:?}")
    })?;
    expect_rows(&room, &first_rows(21)).await?;
    expect_head(&room, 21, true).await?;
    HELD.with(|held| *held.borrow_mut() = Some((zemdb, frames, room)));
    Ok(())
}

/// A write dropped by its caller once the server answered it: the task of the applier that applies
/// its `CommitAck` goes on, and the row is in the replica with no sync after it.
#[wasm_bindgen]
pub async fn client_dropped_write(_run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "client_dropped_write", dropped_write()).await
}

async fn dropped_write() -> Result<(), JsError> {
    let (_zemdb, frames, room) = held()?;
    let users = room.table("users").map_err(client("table"))?;
    let (commits, syncs) = (
        frames.count(ClientMessageKind::Commit),
        frames.count(ClientMessageKind::Sync),
    );
    {
        let row = row(22, &name(22));
        let mut write = std::pin::pin!(users.insert(&row));
        let deadline = now()? + 5000.0;
        loop {
            check(futures::poll!(&mut write).is_pending(), || {
                "the write ended before it was dropped".to_string()
            })?;
            // Its commit was answered in that poll, which went on to spawn the task of the
            // applier and wait for it: the write is dropped before that task first runs.
            if frames.count(ClientMessageKind::Commit) > commits {
                break;
            }
            check(now()? < deadline, || "the write sent no commit".to_string())?;
            sleep(0).await?;
        }
    }
    let deadline = now()? + 5000.0;
    while users.get(&key(22)).await.map_err(client("get"))?.is_none() {
        check(now()? < deadline, || {
            "the row of the dropped write is not in the replica".to_string()
        })?;
        sleep(10).await?;
    }
    check(frames.count(ClientMessageKind::Sync) == syncs, || {
        "the replica synced: the row came from a sync, not from the dropped write".to_string()
    })?;
    expect_rows(&room, &first_rows(22)).await?;
    expect_head(&room, 22, true).await
}

/// `watch` in wasm32: its first value, the one that a sync brings, and the one of a write of the
/// client.
#[wasm_bindgen]
pub async fn client_watch(_run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "client_watch", watch()).await
}

async fn watch() -> Result<(), JsError> {
    let (_zemdb, frames, room) = held()?;
    let users = room.table("users").map_err(client("table"))?;
    let mut values = users.watch(&key(23));
    let first = next(&mut values, "the first value").await?;
    check(first.is_none(), || format!("the first value is {first:?}"))?;
    frames.push(insert(23, &name(23)));
    room.sync().await.map_err(client("sync"))?;
    let synced = next(&mut values, "the value of the sync").await?;
    check(synced == Some(row(23, &name(23))), || {
        format!("the value of the sync is {synced:?}")
    })?;
    let changes = Row::new().with("name", Value::from("user 23 again"));
    users
        .update(&key(23), &changes)
        .await
        .map_err(client("update"))?;
    let updated = next(&mut values, "the value of the update").await?;
    check(updated == Some(row(23, "user 23 again")), || {
        format!("the value of the update is {updated:?}")
    })?;
    let mut expected = first_rows(22);
    expected.push((23, "user 23 again".to_string()));
    expect_rows(&room, &expected).await?;
    expect_head(&room, 24, true).await
}

/// The next value of `values`, `what`.
async fn next<T: fmt::Debug>(values: &mut ChangeStream<T>, what: &str) -> Result<T, JsError> {
    match values.next().await {
        Some(Ok(value)) => Ok(value),
        other => Err(JsError::new(&format!("{what}: the watch gave {other:?}"))),
    }
}

/// After the reload, without network: the room opens from its metadata, unregistered, and reads
/// the rows it had.
#[wasm_bindgen]
pub async fn client_after_reload(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "client_after_reload", after_reload(&run)).await
}

async fn after_reload(run: &str) -> Result<(), JsError> {
    let frames = Frames::offline();
    let zemdb = facade(&scenario(run, FACADE), &frames, config()).await?;
    let room = zemdb.room(room_id(FACADE)?).await.map_err(client("room"))?;
    // The cursor that it presents is the head of its replica, with the incarnation of its
    // metadata.
    let registrations = frames.registrations();
    let expected = (Some(24), Some(INCARNATION));
    check(registrations.first() == Some(&expected), || {
        format!("the room registers with {registrations:?}, not {expected:?}")
    })?;
    let mut expected = first_rows(22);
    expected.push((23, "user 23 again".to_string()));
    expect_rows(&room, &expected).await?;
    expect_head(&room, 24, false).await?;
    zemdb.shutdown().await.map_err(client("shutdown"))
}

/// The gaps between consecutive instants of `times`.
pub(crate) fn gaps(times: &[f64]) -> Vec<f64> {
    times.windows(2).map(|pair| pair[1] - pair[0]).collect()
}

/// The first of the gaps between requests, `every`, that came before its interval by more than
/// [`SKEW_MS`], unless by [`LATE_REQUEST_MS`] at most and the gaps before it make up for it.
///
/// The worker counts its interval from the instant before it sends a request, which may reach the
/// transport late, with the machine loaded (by up to 10 ms, the third heartbeat of
/// `client_heartbeats`): then the gap before it is longer, and the one after it shorter, by as
/// much; if the requests before it came late too, the longer gap comes before the first of them.
/// So the gaps before it make up for it if, with up to [`MADE_UP_GAPS`] of them, it lacks at most
/// [`SKEW_MS`] of as many intervals; or at most [`LATE_REQUEST_MS`] from the first gap of
/// `every`, whose first request may have come late with nothing before it to say so (and so the
/// first gap alone).
///
/// What passes: a request that the worker sends early by [`LATE_REQUEST_MS`] at most, right after
/// one that it sent late by as much; among the second to the fifth request of `every`, those that
/// it sends early by [`LATE_REQUEST_MS`] at most in all; and anywhere, one that it sends early by
/// some 7 ms, [`SKEW_MS`] and the lateness of the timers of the gaps before it, which make up for
/// it (under a millisecond each, more with the machine loaded). From the transport, those are
/// requests that came late, with the same gaps. What fails: a request that the worker sends early
/// by more than [`LATE_REQUEST_MS`], and one that it sends early again and again, with nothing to
/// make up for it (every request at 9/10 of its interval, every other one 10 ms early, or the
/// second to the fourth 7 ms early each).
fn early(every: &[f64], interval: f64) -> Option<f64> {
    // How much the gaps from `first` to `last` lack of as many intervals.
    let lacks = |first: usize, last: usize| {
        (last + 1 - first) as f64 * interval - every[first..=last].iter().sum::<f64>()
    };
    let at = (0..every.len()).find(|&last| {
        let made_up = (last.saturating_sub(MADE_UP_GAPS)..=last).any(|first| {
            // From the first gap, its first request may have come late too.
            let may_lack = if first == 0 { LATE_REQUEST_MS } else { SKEW_MS };
            lacks(first, last) <= may_lack
        });
        lacks(last, last) > SKEW_MS && (lacks(last, last) > LATE_REQUEST_MS || !made_up)
    });
    at.map(|last| every[last])
}

/// The median of `values`, which are not empty.
pub(crate) fn median(values: &[f64]) -> f64 {
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    sorted[sorted.len() / 2]
}

/// Fails unless the gaps between `retries` follow their backoff, `ceilings`, the longest delays of
/// a full jitter, doubled from the first up to the last: each one within its longest delay, by at
/// most [`LATE_MS`], and their median within the last one, by at most [`SKEW_MS`]. A full jitter
/// waits at random up to its longest delay, so the median of its retries stays well below it, and
/// a moment in which the machine stalls does not move it.
fn expect_backoff(retries: &[f64], ceilings: &[f64]) -> Result<(), JsError> {
    for (retry, gap) in retries.iter().enumerate() {
        let longest = ceilings[retry.min(ceilings.len() - 1)];
        check(*gap <= longest + LATE_MS, || {
            format!(
                "the retry {retry} came {gap} ms after the one before, past {longest}: {retries:?}"
            )
        })?;
    }
    let (usual, longest) = (median(retries), ceilings[ceilings.len() - 1]);
    check(usual <= longest + SKEW_MS, || {
        format!("the retries come every {usual} ms, past the backoff of {longest}: {retries:?}")
    })
}

/// The heartbeats of the worker: at its interval, never before it, and their median soon after
/// it; after a heartbeat that fails, again after the backoff, within the delays it doubles, so
/// that their median is well below the interval; and once one succeeds, at its interval again.
#[wasm_bindgen]
pub async fn client_heartbeats(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "client_heartbeats", heartbeats(&run)).await
}

async fn heartbeats(run: &str) -> Result<(), JsError> {
    const INTERVAL: f64 = 250.0;
    const RETRY: [f64; 3] = [40.0, 80.0, 160.0];
    let mut config = config();
    config.heartbeat_interval = Duration::from_millis(INTERVAL as u64);
    config.retry_base = Duration::from_millis(RETRY[0] as u64);
    config.retry_max = Duration::from_millis(RETRY[2] as u64);
    let room_id = room_id("heartbeats")?;
    let frames = Frames::serving(&room_id, 0)?;
    let zemdb = facade(&scenario(run, "heartbeats"), &frames, config).await?;
    zemdb.room(room_id.clone()).await.map_err(client("room"))?;
    let beat = ClientMessageKind::Heartbeat;
    // Each phase counts the heartbeats after its change, which see it, by their order: a
    // heartbeat that the timer of the worker sends in the millisecond of the change may come
    // before it.
    let started = frames.sent();
    sleep(3000).await?;
    // From the first, which comes at a random moment of the first interval.
    let beats = frames.times(beat, started);
    let every = gaps(&beats);
    check(every.len() >= 6, || {
        format!("{} heartbeats in 3 s, every {INTERVAL} ms", beats.len())
    })?;
    let soon = early(&every, INTERVAL);
    check(soon.is_none(), || {
        format!("a heartbeat came {soon:?} ms after the one before, before its interval: {every:?}")
    })?;
    let usual = median(&every);
    check(usual <= INTERVAL + MEDIAN_LATE_MS, || {
        format!("the heartbeats come every {usual} ms, not every {INTERVAL}: {every:?}")
    })?;
    let late = every.iter().find(|gap| **gap > INTERVAL + LATE_MS);
    check(late.is_none(), || {
        format!("a heartbeat came {late:?} ms after the one before, past its interval: {every:?}")
    })?;

    let failing = frames.fail(beat, true);
    sleep(1500).await?;
    let retried = frames.times(beat, failing);
    let recovered = frames.fail(beat, false);
    let backoff = gaps(&retried);
    check(backoff.len() >= 5, || {
        format!(
            "{} heartbeats in 1.5 s without network: {backoff:?}",
            retried.len()
        )
    })?;
    // Their median, within the longest delay of the backoff, is well below the interval, which
    // a retry that waited for it would take.
    expect_backoff(&backoff, &RETRY)?;

    sleep(1500).await?;
    let back = frames.times(beat, recovered);
    let back = gaps(&back);
    check(back.len() >= 2 && early(&back, INTERVAL).is_none(), || {
        format!("after the backoff the heartbeats come every {back:?} ms, not every {INTERVAL}")
    })?;
    note(&format!(
        "the heartbeats came every {usual:.1} ms with an interval of {INTERVAL} ms (from {:.1} to \
         {:.1}), and without network, after {backoff:.1?} ms",
        every.iter().copied().fold(f64::INFINITY, f64::min),
        every.iter().copied().fold(0.0, f64::max),
    ));
    zemdb.shutdown().await.map_err(client("shutdown"))
}

/// The deadline of a write of the core: one whose commit gets no response is cut at its deadline,
/// never before and soon after it, and is uncertain; one whose commits fail at once retries them
/// with its backoff, within the delays it doubles, sends none after the deadline, and ends soon
/// after it; and a write after them goes.
#[wasm_bindgen]
pub async fn client_write_deadline(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "client_write_deadline", write_deadline(&run)).await
}

async fn write_deadline(run: &str) -> Result<(), JsError> {
    const DEADLINE: f64 = 400.0;
    const BACKOFF: [f64; 3] = [20.0, 40.0, 80.0];
    let mut config = config();
    config.write_timeout = Duration::from_millis(DEADLINE as u64);
    config.backoff_base = Duration::from_millis(BACKOFF[0] as u64);
    config.backoff_max = Duration::from_millis(BACKOFF[2] as u64);
    let room_id = room_id("deadline")?;
    let frames = Frames::serving(&room_id, 0)?;
    let core = core(&scenario(run, "deadline"), &frames, config).await?;
    let token = token(&core, &room_id).await?;
    core.open_room(room_id.clone(), token)
        .await
        .map_err(client("open_room"))?;
    let commit = ClientMessageKind::Commit;

    frames.hold(commit, true);
    let started = now()?;
    let written = core.write(room_id.clone(), insert(1, &name(1))).await;
    let unanswered = now()? - started;
    frames.hold(commit, false);
    check(matches!(written, Err(ClientError::OutcomeUnknown)), || {
        format!("a write without a response gave {written:?}")
    })?;
    check(
        (DEADLINE..DEADLINE + DEADLINE_LATE_MS).contains(&unanswered),
        || {
            format!(
                "a write without a response took {unanswered} ms, with a deadline of {DEADLINE} ms"
            )
        },
    )?;
    check(frames.held() == (0, 1), || {
        format!(
            "of the commits held, (waiting, dropped) is {:?}",
            frames.held()
        )
    })?;

    let before = frames.fail(commit, true);
    let started = now()?;
    let written = core.write(room_id.clone(), insert(2, &name(2))).await;
    let failing = now()? - started;
    frames.fail(commit, false);
    check(matches!(written, Err(ClientError::OutcomeUnknown)), || {
        format!("a write whose commits fail gave {written:?}")
    })?;
    check(
        (DEADLINE..DEADLINE + DEADLINE_LATE_MS).contains(&failing),
        || {
            format!(
                "a write whose commits fail took {failing} ms, with a deadline of {DEADLINE} ms"
            )
        },
    )?;
    let attempts = frames.times(commit, before);
    let late = attempts.iter().find(|at| **at - started >= DEADLINE);
    check(late.is_none(), || {
        format!("a commit went {late:?} ms after the start of its write, past its deadline")
    })?;
    let backoff = gaps(&attempts);
    check(backoff.len() >= 3, || {
        format!("{} commits in {DEADLINE} ms: {backoff:?}", attempts.len())
    })?;
    expect_backoff(&backoff, &BACKOFF)?;

    core.write(room_id.clone(), insert(3, &name(3)))
        .await
        .map_err(client("a write after them"))?;
    let status = core.status(room_id).await.map_err(client("status"))?;
    note(&format!(
        "with a deadline of {DEADLINE} ms, a write without a response took {unanswered:.1} ms, \
         and one whose commits failed {failing:.1} ms, retrying them after {backoff:.1?} ms; the \
         room is at {}",
        status.head_seq
    ));
    core.shutdown().await.map_err(client("shutdown"))
}

/// Stopping the worker cuts its tasks, which end: with its sync waiting for a response, the stop
/// drops it, the worker sends no more heartbeats, and the room goes on.
#[wasm_bindgen]
pub async fn client_stop(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "client_stop", stop(&run)).await
}

async fn stop(run: &str) -> Result<(), JsError> {
    const INTERVAL: f64 = 200.0;
    let mut config = config();
    config.freshness = Freshness::Periodic;
    config.heartbeat_interval = Duration::from_millis(INTERVAL as u64);
    let room_id = room_id("stop")?;
    let frames = Frames::serving(&room_id, 3)?;
    let core = core(&scenario(run, "stop"), &frames, config).await?;
    let token = token(&core, &room_id).await?;
    core.open_room(room_id.clone(), token)
        .await
        .map_err(client("open_room"))?;
    core.sync(room_id.clone()).await.map_err(client("sync"))?;
    frames.hold(ClientMessageKind::Sync, true);
    frames.push(insert(4, &name(4)));
    core.start_worker(room_id.clone())
        .await
        .map_err(client("start_worker"))?;
    // A heartbeat finds the head ahead, and the worker syncs, in a task of its own.
    let deadline = now()? + 5000.0;
    while frames.held().0 == 0 {
        check(now()? < deadline, || "the worker did not sync".to_string())?;
        sleep(10).await?;
    }
    let started = now()?;
    core.stop_worker(room_id.clone())
        .await
        .map_err(client("stop_worker"))?;
    let took = now()? - started;
    check(frames.held() == (0, 1), || {
        format!(
            "of the syncs held, (waiting, dropped) is {:?}",
            frames.held()
        )
    })?;
    let status = core
        .status(room_id.clone())
        .await
        .map_err(client("status"))?;
    check(status.worker.is_none(), || {
        format!("the room has a worker once stopped: {:?}", status.worker)
    })?;
    let beats = frames.count(ClientMessageKind::Heartbeat);
    sleep((3.0 * INTERVAL) as i32).await?;
    check(frames.count(ClientMessageKind::Heartbeat) == beats, || {
        "the worker sent a heartbeat once stopped".to_string()
    })?;
    frames.hold(ClientMessageKind::Sync, false);
    core.sync(room_id.clone()).await.map_err(client("sync"))?;
    let status = core.status(room_id).await.map_err(client("status"))?;
    check(status.head_seq.get() == 4, || {
        format!("the room is at {} after its sync", status.head_seq)
    })?;
    note(&format!(
        "the stop of the worker with its sync cut took {took:.1} ms"
    ));
    core.shutdown().await.map_err(client("shutdown"))
}

/// The metadata of the room of the suite, of `schema_id`.
pub(crate) fn metadata(schema_id: &str) -> Result<RoomMetadata, JsError> {
    Ok(RoomMetadata {
        room_incarnation: 7,
        schema_id: SchemaId::new(schema_id).map_err(|err| JsError::new(&err.to_string()))?,
        schema: schema(),
    })
}

/// The entries of `dir` with their generations, through the browser.
async fn entries_of(dir: &Path) -> Result<BTreeSet<String>, JsError> {
    entries(&browser_dir(dir).await?).await
}

/// The directory `dir`, relative to the root of the OPFS, through the browser.
async fn browser_dir(dir: &Path) -> Result<FileSystemDirectoryHandle, JsError> {
    let storage = crate::js::scope()?.navigator().storage();
    let root = JsFuture::from(storage.get_directory())
        .await
        .map_err(failed("navigator.storage.getDirectory"))?;
    let mut handle: FileSystemDirectoryHandle = root.unchecked_into();
    for name in dir.iter().filter_map(|name| name.to_str()) {
        let next = JsFuture::from(handle.get_directory_handle(name))
            .await
            .map_err(failed(&format!("getDirectoryHandle({name})")))?;
        handle = next.unchecked_into();
    }
    Ok(handle)
}

/// Fails unless the entries of `dir` are those of the store and `rooms`, after `what`.
async fn expect_entries(dir: &Path, rooms: &[&str], what: &str) -> Result<(), JsError> {
    let found = entries_of(dir).await?;
    let mut expected = BTreeSet::from(["client.lock".to_string(), "client.meta".to_string()]);
    expected.extend(rooms.iter().map(|entry| entry.to_string()));
    check(found == expected, || {
        format!("after {what}, the entries are {found:?}, not {expected:?}")
    })
}

/// The room of the metadata steps, and the name of its file.
const META: &str = "meta";
const META_FILE: &str = "room_meta.meta";

/// A save of the metadata of a room, which the store reads without saving it again: it saved
/// them since it opened. The store stays open across the reload, as a client keeps it.
#[wasm_bindgen]
pub async fn client_metadata_save(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "client_metadata_save", metadata_save(&run)).await
}

async fn metadata_save(run: &str) -> Result<(), JsError> {
    let dir = scenario(run, "metadata");
    let metadata_store = FileMetadata::new(&dir);
    metadata_store.open().await.map_err(store("open"))?;
    expect_entries(&dir, &[], "the open").await?;
    let room_id = room_id(META)?;
    let saved = metadata("first")?;
    let saving = metadata_store.save_room(&room_id, &saved).await;
    saving.map_err(store("save_room"))?;
    expect_entries(&dir, &[META_FILE], "the save").await?;
    let read = metadata_store.room(&room_id).await.map_err(store("room"))?;
    check(read.as_ref() == Some(&saved), || {
        format!("room gives {read:?}")
    })?;
    expect_entries(&dir, &[META_FILE], "a read of what the store saved").await?;
    STORE.with(|held| *held.borrow_mut() = Some(metadata_store));
    Ok(())
}

/// After the reload, another store over the same directory: its first read of the room saves it
/// again before it serves it (a generation more), and its second does not; once the wait of the
/// store for the files of the Worker that ended is over, a save whose temporary file a handle of
/// the browser holds fails at once, without trying it again; after it, the read saves again what
/// it reads first, and the next one does not; and a save that succeeds leaves what it saved.
#[wasm_bindgen]
pub async fn client_metadata_after_reload(run: String) -> Result<(), JsError> {
    within(
        LIMIT_MS,
        "client_metadata_after_reload",
        metadata_after_reload(&run),
    )
    .await
}

async fn metadata_after_reload(run: &str) -> Result<(), JsError> {
    let dir = scenario(run, "metadata");
    let metadata_store = FileMetadata::new(&dir).wait(true);
    metadata_store.open().await.map_err(store("open"))?;
    let room_id = room_id(META)?;
    let first = metadata("first")?;
    let read = |what: &'static str| {
        let (metadata_store, room_id, first) = (&metadata_store, &room_id, &first);
        async move {
            let read = metadata_store.room(room_id).await.map_err(store(what))?;
            check(read.as_ref() == Some(first), || {
                format!("{what} gives {read:?}")
            })
        }
    };
    expect_entries(&dir, &[META_FILE], "the reload").await?;
    read("the first read").await?;
    let again = format!("{META_FILE}~1");
    expect_entries(&dir, &[&again], "the first read, which saves again").await?;
    read("the second read").await?;
    expect_entries(&dir, &[&again], "the second read, which does not").await?;

    // Within the wait, a taken file is tried again: the steps of the suite `lock` and the unit
    // tests of the metadata see it.
    while !metadata_store.taken_wait().is_zero() {
        sleep(50).await?;
    }
    let tmp = format!("{META_FILE}.tmp");
    let browser = browser_dir(&dir).await?;
    let file = file_handle(&browser, &tmp, true)
        .await
        .map_err(failed("getFileHandle"))?;
    let taken = open(&file)
        .await
        .map_err(failed("createSyncAccessHandle"))?;
    let started = now()?;
    let failed_save = metadata_store
        .save_room(&room_id, &metadata("second")?)
        .await;
    let took = now()? - started;
    taken.close();
    check(failed_save.is_err(), || {
        "a save with its temporary file taken succeeded".to_string()
    })?;
    check(took <= LATE_MS, || {
        format!("the save that failed took {took:.1} ms: it was tried again")
    })?;
    expect_entries(&dir, &[&again, &tmp], "the save that failed").await?;
    read("the read after the save that failed").await?;
    let after = format!("{META_FILE}~2");
    expect_entries(
        &dir,
        &[&after],
        "the read after the save that failed, which saves again",
    )
    .await?;
    read("the next read").await?;
    expect_entries(&dir, &[&after], "the next read, which does not").await?;

    let second = metadata("second")?;
    let saving = metadata_store.save_room(&room_id, &second).await;
    saving.map_err(store("save_room"))?;
    let read = metadata_store.room(&room_id).await.map_err(store("room"))?;
    check(read.as_ref() == Some(&second), || {
        format!("room gives {read:?}")
    })?;
    expect_entries(&dir, &[&format!("{META_FILE}~3")], "a save that succeeds").await?;
    note(&format!(
        "the save that failed failed after {took:.1} ms with {:?}",
        failed_save.map_err(|err| err.to_string())
    ));
    metadata_store.close().await;
    Ok(())
}

/// The room of the steps of the quota, and the file of the harness that fills it.
const QUOTA: &str = "quota";
const FILLER: &str = "client-filler";

/// Writes `bytes` at `at` of `handle`: whether the browser wrote them all.
fn wrote(handle: &FileSystemSyncAccessHandle, bytes: &[u8], at: f64) -> bool {
    let options = FileSystemReadWriteOptions::new();
    options.set_at(at);
    let written = handle.write_with_u8_array_and_options(bytes, &options);
    written.is_ok_and(|written| written == bytes.len() as f64)
}

/// In a context whose quota the runner made small: a room of the client with 20 rows, the client
/// shut down, and then the quota of the origin filled, with a file of the harness written until the
/// browser takes no byte more.
#[wasm_bindgen]
pub async fn client_quota(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "client_quota", quota(&run)).await
}

async fn quota(run: &str) -> Result<(), JsError> {
    let room_id = room_id(QUOTA)?;
    let frames = Frames::serving(&room_id, 20)?;
    let zemdb = facade(&scenario(run, QUOTA), &frames, config()).await?;
    let room = zemdb.room(room_id).await.map_err(client("room"))?;
    room.sync().await.map_err(client("sync"))?;
    expect_rows(&room, &first_rows(20)).await?;
    zemdb.shutdown().await.map_err(client("shutdown"))?;
    let file = file_handle(&harness_dir().await?, FILLER, true)
        .await
        .map_err(failed("getFileHandle"))?;
    let filler = open(&file)
        .await
        .map_err(failed("createSyncAccessHandle"))?;
    let mut size = 0.0;
    for chunk in [64 << 10, 4 << 10, 256, 16, 1] {
        let bytes = vec![7; chunk];
        while wrote(&filler, &bytes, size) {
            size += chunk as f64;
        }
        // A write over the quota may leave part of its bytes: the file ends where the last whole
        // one did.
        filler.truncate_with_f64(size).map_err(failed("truncate"))?;
    }
    filler.flush().map_err(failed("flush"))?;
    filler.close();
    check(!wrote_one().await?, || {
        "a byte more fits in the origin once it is full".to_string()
    })?;
    note(&format!(
        "the quota of the origin was filled with {size} bytes more"
    ));
    Ok(())
}

/// Whether a file of one byte more fits in the origin: not if the browser does not create it.
async fn wrote_one() -> Result<bool, JsError> {
    let Ok(file) = file_handle(&harness_dir().await?, "client-one-more", true).await else {
        return Ok(false);
    };
    let handle = open(&file)
        .await
        .map_err(failed("createSyncAccessHandle"))?;
    let fits = wrote(&handle, &[1], 0.0);
    handle.truncate_with_u32(0).map_err(failed("truncate"))?;
    handle.close();
    Ok(fits)
}

/// After the reload, with the quota of the origin full: the client opens (its open writes
/// nothing), but the room does not, since its first read saves its metadata again, which needs
/// room, and the application sees the error of the open; `discard_room` goes on, and frees room,
/// so the room opens again, as new. Then the file that filled the quota goes.
#[wasm_bindgen]
pub async fn client_quota_full(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "client_quota_full", quota_full(&run)).await
}

async fn quota_full(run: &str) -> Result<(), JsError> {
    let room_id = room_id(QUOTA)?;
    let frames = Frames::serving(&room_id, 20)?;
    let dir = scenario(run, QUOTA);
    let zemdb = facade(&dir, &frames, config()).await?;
    let refused = match zemdb.room(room_id.clone()).await {
        Err(err) => err,
        Ok(_) => return Err(JsError::new("the room opened with the quota full")),
    };
    let full = |err: &str| err.contains("QuotaExceededError") || err.contains("more than asked");
    check(
        matches!(&refused, ClientError::Storage(err) if full(err)),
        || format!("with the quota full the room gave {refused:?}, not the quota"),
    )?;
    check(frames.count(ClientMessageKind::RegisterClient) == 0, || {
        "the room registered with its metadata not saved again".to_string()
    })?;
    note(&format!(
        "with the quota full, the open of the room gave {refused}"
    ));
    zemdb
        .discard_room(room_id.clone())
        .await
        .map_err(client("discard_room"))?;
    // The lock file of the room stays, as natively: removing it while locked would let another
    // engine lock a new file of the same name.
    let left = entries_of(&dir).await?;
    let lock = format!("room_{QUOTA}.lock");
    let of_room = left
        .iter()
        .find(|entry| entry.starts_with("room_") && **entry != lock);
    check(of_room.is_none(), || {
        format!("the discard left {left:?} of the room")
    })?;
    let room = zemdb
        .room(room_id)
        .await
        .map_err(client("room after the discard"))?;
    expect_head(&room, 0, true).await?;
    zemdb.shutdown().await.map_err(client("shutdown"))?;
    let harness = harness_dir().await?;
    for entry in [FILLER, "client-one-more"] {
        match JsFuture::from(harness.remove_entry(entry)).await {
            Err(err) if crate::js::dom_name(&err).as_deref() == Some("NotFoundError") => {}
            removed => drop(removed.map_err(failed("removeEntry"))?),
        }
    }
    Ok(())
}
