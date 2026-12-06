//! Fixtures shared by the integration tests: the server in process, with a transport to it that
//! logs what is sent and answers on demand, a file layer that logs what is done to the files and
//! fails on demand, a storage engine that fails on demand, a `CryptoEngine` that authenticates its
//! additional data, a client over a disk engine, and the channels and the locks of the Workers of
//! the tabs, in memory.

// Every file in `tests/` is a crate of its own that uses only part of this module.
#![allow(dead_code)]

pub mod tabs;

use async_trait::async_trait;
use axum::body::{to_bytes, Body};
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE};
use axum::http::{Request, StatusCode};
use axum::Router;
use bincode::Options;
use bytes::Bytes;
use futures::StreamExt;
use std::collections::VecDeque;
use std::fmt;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::{tempdir, TempDir};
use tokio::sync::oneshot;
use tower::ServiceExt;
use zemdb_client::{
    endpoint, Client, ClientConfig, ClientError, EventBlocks, EventStream, FileMetadata, Freshness,
    RoomStatus, TokenError, TokenProvider, TransportClient, TransportError, WorkerStatus,
};
use zemdb_core::*;
use zemdb_server::{
    build_router, generate_client_token, AppState, IoThreads, RoomManager, SchemaRegistry,
    ServerConfig, SnapshotRelay,
};
use zemdb_storage::files::{NativeFile, NativeFiles, RoomFile, RoomFiles};
use zemdb_storage::{
    ApplyReport, DiskStorageEngine, DiskStorageOptions, MemoryStorageEngine, RejectReason,
    RowStream, ScanOptions, StorageEngine, StorageError,
};

pub const AUTH_SECRET: &str = "test_cluster_secret_key_1234567890";
pub const ADMIN_SECRET: &str = "test_admin_secret_key_12345678901";

/// Table `tasks`: an int key `id` and a string `title`.
pub fn tasks_schema() -> Schema {
    let table = TableSchema::builder("tasks")
        .primary_key("id", DataType::Int)
        .column("title", DataType::String);
    Schema::builder().table(table).build()
}

/// An insert of row `id` into `tasks` of [`tasks_schema`].
pub fn insert_task(id: i64) -> Operation {
    let row = RowBuilder::new().set("id", id).set("title", "task").build();
    tasks_schema()
        .to_operation_insert("tasks", &row, 1000)
        .unwrap()
}

/// An update of the title of row `id` of `tasks` of [`tasks_schema`].
pub fn update_task(id: i64) -> Operation {
    let fields = std::collections::BTreeMap::from([("title".to_string(), Value::from("done"))]);
    tasks_schema()
        .to_operation_update("tasks", PrimaryKey::single(id), &fields, 1000)
        .unwrap()
}

/// A client token of `client_id` for `room_id`, valid for 300 s.
pub fn token(client_id: &ClientId, room_id: &RoomId) -> String {
    generate_client_token(client_id, room_id, Duration::from_secs(300), AUTH_SECRET)
}

/// The options of a disk engine over `dir` that compacts only when asked to.
pub fn options(dir: &Path) -> DiskStorageOptions {
    DiskStorageOptions::new(dir).auto_compact(false)
}

pub fn engine(dir: &Path) -> DiskStorageEngine {
    DiskStorageEngine::new(options(dir)).unwrap()
}

/// A client of ana over `storage`, with its metadata in `dir`.
pub async fn open_client(
    dir: &Path,
    storage: impl StorageEngine + 'static,
    transport: &TestTransport,
) -> Client {
    let metadata = FileMetadata::new(dir);
    let client = Client::open(
        ClientConfig::new("ana"),
        storage,
        metadata,
        transport.clone(),
        TestTokens::new(),
    );
    client.await.unwrap()
}

/// What a [`TestTokens`] gives when the client asks for a token.
#[derive(Debug, Clone)]
pub enum Issue {
    /// A token of the client for the room, valid for this long and a second more per call
    /// before, so that no two are the same: with zero, already expired.
    Valid(Duration),
    /// A token of the client for this other room, valid for 300 s.
    ForRoom(RoomId),
    /// A token of this other client for the room, valid for 300 s.
    ForClient(ClientId),
    /// This text.
    Text(String),
    /// A token of the client for the room, valid for an hour as with `Valid`, after this long.
    After(Duration),
    /// An error.
    Fail,
    /// Nothing, ever.
    Hang,
}

/// A token provider of the test, which issues tokens as the backend of an application does,
/// and gives what the test asks for.
#[derive(Debug, Clone)]
pub struct TestTokens {
    /// What the next calls give, in order, before `issue`.
    next: Arc<Mutex<VecDeque<Issue>>>,
    issue: Arc<Mutex<Issue>>,
    /// The client id and the room of each call, in order.
    calls: Arc<Mutex<Vec<(ClientId, RoomId)>>>,
    /// The tokens given, in order.
    given: Arc<Mutex<Vec<String>>>,
}

impl TestTokens {
    /// A provider that issues tokens valid for an hour.
    pub fn new() -> Self {
        Self::issuing(Issue::Valid(Duration::from_secs(3600)))
    }

    /// A provider that gives what `issue` says.
    pub fn issuing(issue: Issue) -> Self {
        Self {
            next: Arc::default(),
            issue: Arc::new(Mutex::new(issue)),
            calls: Arc::default(),
            given: Arc::default(),
        }
    }

    /// Gives what `issue` says from now on.
    pub fn set(&self, issue: Issue) {
        *self.issue.lock().unwrap() = issue;
    }

    /// Gives what `issue` says at the next call, before what the others say.
    pub fn then(&self, issue: Issue) {
        self.next.lock().unwrap().push_back(issue);
    }

    /// How many times the client asked for a token.
    pub fn calls(&self) -> usize {
        self.calls.lock().unwrap().len()
    }

    /// The client id and the room of each call, in order.
    pub fn asked(&self) -> Vec<(ClientId, RoomId)> {
        self.calls.lock().unwrap().clone()
    }

    /// The tokens given so far, in order.
    pub fn given(&self) -> Vec<String> {
        self.given.lock().unwrap().clone()
    }
}

#[async_trait]
impl TokenProvider for TestTokens {
    async fn token(&self, client_id: &ClientId, room_id: &RoomId) -> Result<String, TokenError> {
        let before = {
            let mut calls = self.calls.lock().unwrap();
            calls.push((client_id.clone(), room_id.clone()));
            Duration::from_secs(calls.len() as u64 - 1)
        };
        let next = self.next.lock().unwrap().pop_front();
        let issue = next.unwrap_or_else(|| self.issue.lock().unwrap().clone());
        let valid = Duration::from_secs(300);
        let unique = |ttl: Duration| if ttl.is_zero() { ttl } else { ttl + before };
        let token = match issue {
            Issue::Valid(ttl) => {
                generate_client_token(client_id, room_id, unique(ttl), AUTH_SECRET)
            }
            Issue::ForRoom(room) => generate_client_token(client_id, &room, valid, AUTH_SECRET),
            Issue::ForClient(client) => generate_client_token(&client, room_id, valid, AUTH_SECRET),
            Issue::Text(text) => text,
            Issue::After(delay) => {
                tokio::time::sleep(delay).await;
                let ttl = unique(Duration::from_secs(3600));
                generate_client_token(client_id, room_id, ttl, AUTH_SECRET)
            }
            Issue::Fail => return Err(TokenError("Refused".to_string())),
            Issue::Hang => std::future::pending().await,
        };
        self.given.lock().unwrap().push(token.clone());
        Ok(token)
    }
}

/// The configuration of a client of `person` in `Manual`, for the tests of the facade whose
/// worker is not what they test: neither its heartbeats nor its `watch` streams sync the
/// replica, and with [`TestTransport::hush`] its worker waits for its first heartbeat until it
/// is stopped.
pub fn manual(person: &str) -> ClientConfig {
    ClientConfig {
        freshness: Freshness::Manual,
        ..ClientConfig::new(person)
    }
}

/// Opens `room_id` in `client`, with a token of the client.
pub async fn open_room(client: &Client, room_id: &RoomId) -> Result<(), ClientError> {
    let token = token(&client.client_id(), room_id);
    client.open_room(room_id.clone(), token).await
}

/// `status` with the worker of the room, which runs in `Manual` without an error, with
/// `connected` for the room.
pub fn manual_worker(status: RoomStatus, connected: Option<bool>) -> RoomStatus {
    let worker = WorkerStatus {
        freshness: Freshness::Manual,
        effective: Freshness::Manual,
        stream_open: false,
        running: true,
        connected,
        last_error: None,
    };
    RoomStatus {
        worker: Some(worker),
        ..status
    }
}

pub fn status(head_seq: u64, epoch: u64, registered: bool) -> RoomStatus {
    RoomStatus {
        head_seq: SequenceNumber::new(head_seq),
        epoch,
        registered,
        failed_closed: false,
        writes_in_flight: 0,
        retained: 0,
        worker: None,
        watches: 0,
    }
}

/// Which of the tasks 1 to 9 `room_id` of `storage` holds.
pub async fn tasks(storage: &impl StorageEngine, room_id: &RoomId) -> Vec<i64> {
    let mut tasks = Vec::new();
    for id in 1..=9 {
        let row = storage.get(room_id, "tasks", &PrimaryKey::single(id)).await;
        if row.unwrap().is_some() {
            tasks.push(id);
        }
    }
    tasks
}

/// A server with `room-a`, and a client over `storage` with its metadata in `dir`, with the room
/// open.
pub async fn setup<S: StorageEngine + Clone + 'static>(
    dir: &Path,
    storage: S,
) -> (TestServer, RoomId, TestTransport, S, Client) {
    let server = TestServer::new();
    let room_id = server.create_room("room-a").await;
    let transport = server.transport();
    let client = open_client(dir, storage.clone(), &transport).await;
    open_room(&client, &room_id).await.unwrap();
    (server, room_id, transport, storage, client)
}

/// The correlation id and the room of `message`.
pub fn request(message: &ClientMessage) -> (CorrelationId, RoomId) {
    match message {
        ClientMessage::RegisterClient {
            correlation_id,
            room_id,
            ..
        }
        | ClientMessage::GetSchema {
            correlation_id,
            room_id,
            ..
        }
        | ClientMessage::DeregisterClient {
            correlation_id,
            room_id,
            ..
        }
        | ClientMessage::Sync {
            correlation_id,
            room_id,
            ..
        }
        | ClientMessage::Commit {
            correlation_id,
            room_id,
            ..
        }
        | ClientMessage::Ack {
            correlation_id,
            room_id,
            ..
        }
        | ClientMessage::Heartbeat {
            correlation_id,
            room_id,
            ..
        }
        | ClientMessage::RequestSnapshotChunk {
            correlation_id,
            room_id,
            ..
        }
        | ClientMessage::UploadSnapshotChunk {
            correlation_id,
            room_id,
            ..
        } => (*correlation_id, room_id.clone()),
    }
}

/// Answers the next message of `kind` with what `reply` gives for its correlation id and room.
pub fn answer_next(
    transport: &TestTransport,
    kind: ClientMessageKind,
    reply: impl FnOnce(CorrelationId, &RoomId) -> Vec<u8> + Send + 'static,
) {
    transport.answer_next(kind, move |message| {
        let (correlation_id, room_id) = request(message);
        reply(correlation_id, &room_id)
    });
}

/// The syncs sent through `transport`, with their `from_seq`, and the acks, with their
/// `ack_seq`, in order.
pub fn requests(transport: &TestTransport) -> Vec<(&'static str, u64)> {
    let request = |message: ClientMessage| match message {
        ClientMessage::Sync { from_seq, .. } => Some(("sync", from_seq.get())),
        ClientMessage::Ack { ack_seq, .. } => Some(("ack", ack_seq.get())),
        _ => None,
    };
    transport.sent().into_iter().filter_map(request).collect()
}

/// The commits sent through `transport`, with their mutation id and their `last_ack_seq`, in
/// order.
pub fn commits(transport: &TestTransport) -> Vec<(MutationId, u64)> {
    let commit = |message: ClientMessage| match message {
        ClientMessage::Commit {
            mutation_id,
            last_ack_seq,
            ..
        } => Some((mutation_id, last_ack_seq.get())),
        _ => None,
    };
    transport.sent().into_iter().filter_map(commit).collect()
}

/// How many deregistrations went through `transport`.
pub fn deregistrations(transport: &TestTransport) -> usize {
    let sent = transport.sent();
    let deregistration =
        |message: &&ClientMessage| matches!(message, ClientMessage::DeregisterClient { .. });
    sent.iter().filter(deregistration).count()
}

/// The pieces of a server keeping its data in a temporary directory, built as the server's tests
/// build them (without the lock of the data directory and the expiry sweeper of `main`), with the
/// test secrets.
pub struct TestServer {
    pub state: AppState,
    _dir: TempDir,
}

impl TestServer {
    pub fn new() -> Self {
        Self::with(|_| {})
    }

    /// A server whose rooms seal a segment of their log every 5 operations, and delete it at
    /// the disk maintenance that follows, every 30 s.
    pub fn pruning() -> Self {
        Self::with(|config| {
            config.ram_max_ops = 5;
            config.warm_disk_ttl_secs = 0;
            config.cold_disk_ttl_secs = 0;
        })
    }

    /// A server with the configuration that `change` makes of the test's.
    pub fn with(change: impl FnOnce(&mut ServerConfig)) -> Self {
        let dir = tempdir().unwrap();
        let mut config = ServerConfig {
            data_dir: dir.path().join("data"),
            auth_secret: AUTH_SECRET.to_string(),
            admin_secret: ADMIN_SECRET.to_string(),
            ..ServerConfig::default()
        };
        change(&mut config);
        Self {
            state: state(config),
            _dir: dir,
        }
    }

    /// Shuts every room down and builds the server again over the same directory, with the
    /// configuration that `change` makes of its own. A request still running holds the files of
    /// its room: wait for them first ([`TestTransport::settled`]).
    pub async fn restart(&mut self, change: impl FnOnce(&mut ServerConfig)) {
        self.state.room_manager.shutdown_all().await;
        let mut config = ServerConfig::clone(&self.state.config);
        change(&mut config);
        self.state = state(config);
    }

    /// Creates `room_id` with [`tasks_schema`], registered as `tasks` if it is not yet.
    pub async fn create_room(&self, room_id: &str) -> RoomId {
        self.create_room_with(room_id, "tasks", tasks_schema())
            .await
    }

    /// Creates `room_id` with `schema`, registered as `schema_id` if it is not yet.
    pub async fn create_room_with(&self, room_id: &str, schema_id: &str, schema: Schema) -> RoomId {
        let schema_id = SchemaId::new(schema_id).unwrap();
        if self.state.schema_registry.get_schema(&schema_id).is_none() {
            self.state
                .schema_registry
                .register_schema(schema_id.clone(), schema)
                .unwrap();
        }
        let room_id = RoomId::new(room_id).unwrap();
        self.state
            .room_manager
            .create_room(room_id.clone(), schema_id, None)
            .await
            .unwrap();
        room_id
    }

    /// Deletes `room_id` and creates it again, with another incarnation.
    pub async fn recreate_room(&self, room_id: &RoomId) {
        self.state.room_manager.delete_room(room_id).await.unwrap();
        self.create_room(room_id.as_str()).await;
    }

    /// The incarnation of `room_id`.
    pub async fn incarnation(&self, room_id: &RoomId) -> u128 {
        let metadata = self.state.room_manager.room_metadata(room_id).await;
        metadata.unwrap().room_incarnation
    }

    /// Waits until `room_id` no longer retains its log before `tail`: with a paused clock, the
    /// disk maintenance of [`pruning`](Self::pruning) comes at no cost.
    pub async fn prune(&self, room_id: &RoomId, tail: u64) {
        for _ in 0..120 {
            let bounds = self.state.room_manager.log_bounds(room_id).await.unwrap();
            if bounds.tail_seq.get() >= tail {
                return;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        panic!("The log of {room_id} was not pruned up to {tail}");
    }

    /// Uploads `snapshot`, at the sequence `seq`, to the relay as the active snapshot of
    /// `room_id`, as the snapshot worker.
    pub async fn upload(&self, room_id: &RoomId, seq: u64, snapshot: Vec<u8>) {
        let request = Request::post(format!("/rooms/{room_id}/snapshot/upload"))
            .header(AUTHORIZATION, format!("Bearer {ADMIN_SECRET}"))
            .header("x-snapshot-head-seq", seq.to_string())
            .body(Body::from(snapshot))
            .unwrap();
        let response = build_router(self.state.clone()).oneshot(request).await;
        assert_eq!(response.unwrap().status(), StatusCode::OK);
    }

    /// Commits an insert of each of `ids` into `room_id`, as a client of its own, and returns
    /// them with the sequences they got.
    pub async fn commit(
        &self,
        room_id: &RoomId,
        ids: impl IntoIterator<Item = i64>,
    ) -> Vec<SequencedOperation> {
        self.commit_ops(room_id, ids.into_iter().map(insert_task))
            .await
    }

    /// Commits each of `ops` to `room_id`, as a client of its own, and returns them with the
    /// sequences they got.
    pub async fn commit_ops(
        &self,
        room_id: &RoomId,
        ops: impl IntoIterator<Item = Operation>,
    ) -> Vec<SequencedOperation> {
        let transport = self.transport();
        let client_id = ClientId::new("bob#writer").unwrap();
        let token = token(&client_id, room_id);
        let correlation_id = CorrelationId::new(1);
        // A room that does not answer in time under load is asked again with the same request,
        // as the SDK does: the same `MutationId` is sequenced once.
        let send = |message: ClientMessage| {
            let (transport, token) = (transport.clone(), token.clone());
            async move {
                for _ in 0..20 {
                    let reply = transport.send(&message, &token).await.unwrap();
                    let reply = decode_message::<ServerMessage>(&reply).unwrap();
                    let ServerMessage::Error {
                        code: ErrorCode::Timeout | ErrorCode::Unavailable | ErrorCode::Internal,
                        ..
                    } = reply
                    else {
                        return reply;
                    };
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                panic!("The room did not answer {message:?}");
            }
        };
        let registered = send(ClientMessage::RegisterClient {
            correlation_id,
            room_id: room_id.clone(),
            client_id: client_id.clone(),
            auth_token: token.clone(),
            current_seq: None,
            known_incarnation: None,
        })
        .await;
        // It presents the head as its cursor, also in a room that prunes its log.
        let ServerMessage::Registered { mut head_seq, .. } = registered else {
            panic!("{registered:?}");
        };
        let mut sequenced = Vec::new();
        for op in ops {
            let reply = send(ClientMessage::Commit {
                correlation_id,
                room_id: room_id.clone(),
                client_id: client_id.clone(),
                mutation_id: MutationId::from(uuid::Uuid::new_v4().as_u128()),
                last_ack_seq: head_seq,
                op: op.clone(),
            })
            .await;
            let ServerMessage::CommitAck { assigned_seq, .. } = reply else {
                panic!("{reply:?}");
            };
            head_seq = assigned_seq;
            sequenced.push(SequencedOperation::new(assigned_seq, op));
        }
        sequenced
    }

    /// A transport to this server's router, called as a `tower` service.
    pub fn transport(&self) -> TestTransport {
        TestTransport {
            router: build_router(self.state.clone()),
            sent: Arc::default(),
            instants: Arc::default(),
            bearers: Arc::default(),
            answer: Arc::default(),
            delay: Arc::default(),
            delay_next: Arc::default(),
            hold: Arc::default(),
            lose: Arc::default(),
            sync_batch_size: Arc::default(),
            tasks: Arc::default(),
            opens: Arc::default(),
            events_answer: Arc::default(),
            events_hold: Arc::default(),
            streams: Arc::default(),
            hushed: Arc::default(),
            takes: Arc::default(),
        }
    }
}

/// The pieces of a server with `config`, over the data it finds in its directory.
fn state(config: ServerConfig) -> AppState {
    let config = Arc::new(config);
    let registry = Arc::new(SchemaRegistry::new(config.data_dir.join("schemas")).unwrap());
    let relay = Arc::new(
        SnapshotRelay::new(
            config.data_dir.join("snapshots"),
            Duration::from_secs(config.snapshot_ttl_secs),
            config.max_snapshot_bytes,
            Duration::from_secs(config.snapshot_upload_max_secs),
        )
        .unwrap(),
    );
    let manager = Arc::new(RoomManager::new(
        Arc::clone(&config),
        Arc::clone(&registry),
        Arc::clone(&relay),
        IoThreads::new(config.io_threads),
    ));
    AppState::new(config, registry, manager, relay)
}

/// The snapshot of a replica of `room_id` with `schema` that applied `ops`.
pub async fn snapshot(room_id: &RoomId, schema: Schema, ops: &[SequencedOperation]) -> Vec<u8> {
    let storage = MemoryStorageEngine::new();
    storage.open_room(room_id, schema).await.unwrap();
    storage.apply_batch(room_id, ops.to_vec()).await.unwrap();
    storage.create_snapshot(room_id).await.unwrap()
}

/// The encoding of an error with `code` for the request `correlation_id` of `room_id`.
pub fn error_reply(correlation_id: CorrelationId, room_id: &RoomId, code: ErrorCode) -> Vec<u8> {
    encode_message(&ServerMessage::Error {
        correlation_id: Some(correlation_id),
        room_id: Some(room_id.clone()),
        code,
        message: "Fabricated".to_string(),
    })
    .unwrap()
}

/// What a [`TestTransport`] answers a message with instead of the server, if anything.
type Answer = dyn FnMut(&ClientMessage) -> Option<Result<Vec<u8>, TransportError>> + Send;

/// What a [`TestTransport`] answers the opening of the event stream of a room with instead of
/// the server, if anything.
type EventsAnswer = dyn FnMut(&RoomId) -> Option<Result<EventStream, TransportError>> + Send;

/// The ends of an opening of an event stream that a [`TestTransport`] holds, as those of
/// [`Hold`].
type HoldEvents = (oneshot::Sender<()>, oneshot::Receiver<()>);

/// What a [`TestTransport`] writes into an event stream it opened: a block, between those of the
/// stream, or its end (`None`).
type Control = futures::channel::mpsc::UnboundedSender<Option<Bytes>>;

/// The kind of the messages whose reply a [`TestTransport`] holds, with the ends of a [`Held`].
type Hold = (
    ClientMessageKind,
    oneshot::Sender<()>,
    oneshot::Receiver<()>,
);

/// The reply to a message that a [`TestTransport`] holds, or the call that a [`TestEngine`] holds,
/// until it is released.
pub struct Held {
    replied: oneshot::Receiver<()>,
    release: oneshot::Sender<()>,
}

impl Held {
    /// Waits until the server replied to the message, or the call is held: within 60 s, longer
    /// than an interval of the heartbeats of a worker, so that its first heartbeat comes before.
    pub async fn replied(&mut self) {
        let replied = tokio::time::timeout(Duration::from_secs(60), &mut self.replied).await;
        replied.expect("no reply came").unwrap();
    }

    /// Lets the reply reach the client, or the call reach the engine.
    pub fn release(self) {
        self.release.send(()).unwrap();
    }
}

/// How many messages a [`TestTransport`] sends at most, and how many event streams it opens: a
/// client that sends more retries without waiting, and gets no reply to the rest, so that a test
/// with the paused clock fails instead of spinning, since such a client keeps the clock from going
/// on.
const MAX_SENT: usize = 20_000;

/// A transport to a [`TestServer`], which logs the messages it sends and can answer them itself.
/// Each request runs in a task of its own, as over a network, where the server goes on with a
/// request whose client stopped waiting.
#[derive(Clone)]
pub struct TestTransport {
    router: Router,
    sent: Arc<Mutex<Vec<ClientMessage>>>,
    /// When each message was sent, in order.
    instants: Arc<Mutex<Vec<tokio::time::Instant>>>,
    /// The token of each message sent, in order.
    bearers: Arc<Mutex<Vec<String>>>,
    answer: Arc<Mutex<Option<Box<Answer>>>>,
    delay: Arc<Mutex<Duration>>,
    delay_next: Arc<Mutex<Option<(ClientMessageKind, Duration)>>>,
    hold: Arc<Mutex<Vec<Hold>>>,
    lose: Arc<Mutex<Option<ClientMessageKind>>>,
    sync_batch_size: Arc<Mutex<Option<u32>>>,
    /// How many requests are running in their task.
    tasks: Arc<AtomicUsize>,
    /// The token of each opening of an event stream, refused or not, with when it came, in order.
    opens: Arc<Mutex<Vec<(String, tokio::time::Instant)>>>,
    events_answer: Arc<Mutex<Option<Box<EventsAnswer>>>>,
    /// The ends of the next opening of an event stream to hold.
    events_hold: Arc<Mutex<Option<HoldEvents>>>,
    /// What writes into each event stream opened, in order.
    streams: Arc<Mutex<Vec<Control>>>,
    /// The clients whose heartbeats get no reply, and are not logged.
    hushed: Arc<Mutex<Vec<ClientId>>>,
    /// The events to take out of the streams, by their name, with where each one goes.
    takes: Arc<Mutex<Vec<Take>>>,
}

/// The name of an event that a [`TestTransport`] takes out of the stream it comes in, with where
/// its text goes.
type Take = (String, oneshot::Sender<String>);

/// An event that a [`TestTransport`] took out of the stream it came in.
pub struct Taken(oneshot::Receiver<String>);

impl Taken {
    /// The text of the event, once it came: within 60 s.
    pub async fn text(self) -> String {
        let text = tokio::time::timeout(Duration::from_secs(60), self.0).await;
        text.expect("No event came").unwrap()
    }
}

/// Takes `block` out of its stream for the first of `takes` whose event it is, if any, and gives
/// it its text: the server writes each event in a block of its own.
fn taken(takes: &Mutex<Vec<Take>>, block: &Bytes) -> bool {
    let Ok(text) = std::str::from_utf8(block) else {
        return false;
    };
    let mut takes = takes.lock().unwrap();
    let of = |(name, _): &Take| text.starts_with(&format!("event: {name}\n"));
    let Some(index) = takes.iter().position(of) else {
        return false;
    };
    let (_, take) = takes.remove(index);
    let _ = take.send(text.to_string());
    true
}

/// A request running in its task, counted by its transport until it ends.
struct Task(Arc<AtomicUsize>);

impl Drop for Task {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl TestTransport {
    /// Leaves the heartbeats of `client_id` without a reply, ever, and out of the messages sent:
    /// the worker of a room of that client, in `Manual`, waits for its first heartbeat and sends
    /// nothing else until it is stopped, when it acknowledges the head of the replica if it
    /// moved. For the tests of the facade whose worker is not what they test.
    pub fn hush(&self, client_id: &ClientId) {
        self.hushed.lock().unwrap().push(client_id.clone());
    }

    /// The messages sent so far, in order.
    pub fn sent(&self) -> Vec<ClientMessage> {
        self.sent.lock().unwrap().clone()
    }

    /// Each message sent so far, with when it was sent, in order.
    pub fn sent_at(&self) -> Vec<(ClientMessage, tokio::time::Instant)> {
        let instants = self.instants.lock().unwrap().clone();
        self.sent().into_iter().zip(instants).collect()
    }

    /// The kind of each message sent so far, with the token it was sent with, in order: a
    /// registration's, the one inside it if it is not the same.
    pub fn bearers(&self) -> Vec<(ClientMessageKind, String)> {
        let kinds = self.sent().into_iter().map(|message| message.kind());
        kinds.zip(self.bearers.lock().unwrap().clone()).collect()
    }

    /// The registrations sent so far, as their cursor and incarnation.
    pub fn registrations(&self) -> Vec<(Option<u64>, Option<u128>)> {
        let registration = |message: ClientMessage| match message {
            ClientMessage::RegisterClient {
                current_seq,
                known_incarnation,
                ..
            } => Some((current_seq.map(|seq| seq.get()), known_incarnation)),
            _ => None,
        };
        self.sent().into_iter().filter_map(registration).collect()
    }

    /// Gets no response to any message, which does not reach the server.
    pub fn offline(&self) {
        self.answer(|_| Some(Err(TransportError("Offline".to_string()))));
    }

    /// Makes every message reach the server `delay` after it is sent.
    pub fn slow(&self, delay: Duration) {
        *self.delay.lock().unwrap() = delay;
    }

    /// Makes the next message of `kind` reach the server `delay` after it is sent.
    pub fn slow_next(&self, kind: ClientMessageKind, delay: Duration) {
        *self.delay_next.lock().unwrap() = Some((kind, delay));
    }

    /// Lets every message reach the server.
    pub fn online(&self) {
        *self.answer.lock().unwrap() = None;
    }

    /// Makes every sync ask for at most `size` operations.
    pub fn sync_batch_size(&self, size: u32) {
        *self.sync_batch_size.lock().unwrap() = Some(size);
    }

    /// Holds the reply to the next message of `kind`, from the server or answered: the message
    /// reaches the server at once, and its reply reaches the client once the [`Held`] is
    /// released.
    pub fn hold_next_reply(&self, kind: ClientMessageKind) -> Held {
        let (replied_tx, replied) = oneshot::channel();
        let (release, release_rx) = oneshot::channel();
        self.hold
            .lock()
            .unwrap()
            .push((kind, replied_tx, release_rx));
        Held { replied, release }
    }

    /// Loses the reply to the next message of `kind`: the message reaches the server, and the
    /// client gets no response. That message is neither held nor answered.
    pub fn lose_next_reply(&self, kind: ClientMessageKind) {
        *self.lose.lock().unwrap() = Some(kind);
    }

    /// Answers the next message of `kind` with the bytes `reply` gives for it, without reaching
    /// the server.
    pub fn answer_next(
        &self,
        kind: ClientMessageKind,
        reply: impl FnOnce(&ClientMessage) -> Vec<u8> + Send + 'static,
    ) {
        let mut reply = Some(reply);
        self.answer(move |message| match message.kind() == kind {
            true => reply.take().map(|reply| Ok(reply(message))),
            false => None,
        });
    }

    /// Answers every message of `kind` with the bytes `reply` gives for it, without reaching the
    /// server.
    pub fn answer_every(
        &self,
        kind: ClientMessageKind,
        mut reply: impl FnMut(&ClientMessage) -> Vec<u8> + Send + 'static,
    ) {
        self.answer(move |message| (message.kind() == kind).then(|| Ok(reply(message))));
    }

    /// Answers the next registration with the bytes `reply` gives for its correlation id and
    /// room, without reaching the server.
    pub fn answer_next_registration(
        &self,
        reply: impl FnOnce(CorrelationId, &RoomId) -> Vec<u8> + Send + 'static,
    ) {
        let mut reply = Some(reply);
        self.answer(move |message| match message {
            ClientMessage::RegisterClient {
                correlation_id,
                room_id,
                ..
            } => reply
                .take()
                .map(|reply| Ok(reply(*correlation_id, room_id))),
            _ => None,
        });
    }

    /// Waits until the task of every request sent ended: the server is done with them, also
    /// with those whose client stopped waiting.
    pub async fn settled(&self) {
        while self.tasks.load(Ordering::SeqCst) > 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Answers each message that `answer` gives a reply for with it, without reaching the
    /// server, until another answer replaces it.
    pub fn answer(
        &self,
        answer: impl FnMut(&ClientMessage) -> Option<Result<Vec<u8>, TransportError>> + Send + 'static,
    ) {
        *self.answer.lock().unwrap() = Some(Box::new(answer));
    }
}

impl fmt::Debug for TestTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TestTransport").finish_non_exhaustive()
    }
}

#[async_trait]
impl TransportClient for TestTransport {
    async fn send(&self, message: &ClientMessage, token: &str) -> Result<Vec<u8>, TransportError> {
        if let ClientMessage::Heartbeat { client_id, .. } = message {
            if self.hushed.lock().unwrap().contains(client_id) {
                std::future::pending::<()>().await;
            }
        }
        if self.sent.lock().unwrap().len() >= MAX_SENT {
            std::future::pending::<()>().await;
        }
        let bearer = match message {
            ClientMessage::RegisterClient { auth_token, .. } if auth_token != token => {
                format!("{token} (inside: {auth_token})")
            }
            _ => token.to_string(),
        };
        self.sent.lock().unwrap().push(message.clone());
        (self.instants.lock().unwrap()).push(tokio::time::Instant::now());
        self.bearers.lock().unwrap().push(bearer);
        let lost = (self.lose.lock().unwrap()).take_if(|kind| *kind == message.kind());
        if lost.is_some() {
            self.server_reply(message, token).await?;
            return Err(TransportError("Lost".to_string()));
        }
        let held = {
            let mut hold = self.hold.lock().unwrap();
            let index = hold.iter().position(|(kind, ..)| *kind == message.kind());
            index.map(|index| hold.remove(index))
        };
        let reply = self.reply(message, token).await;
        // A dropped hold releases the reply.
        if let Some((_, replied, release)) = held {
            let _ = replied.send(());
            let _ = release.await;
        }
        reply
    }

    async fn events(&self, room_id: &RoomId, token: &str) -> Result<EventStream, TransportError> {
        if self.opens.lock().unwrap().len() >= MAX_SENT {
            std::future::pending::<()>().await;
        }
        (self.opens.lock().unwrap()).push((token.to_string(), tokio::time::Instant::now()));
        let held = self.events_hold.lock().unwrap().take();
        if let Some((replied, release)) = held {
            let _ = replied.send(());
            let _ = release.await;
        }
        let answered = (self.events_answer.lock().unwrap())
            .as_mut()
            .and_then(|answer| answer(room_id));
        let opened = match answered {
            Some(answer) => answer?,
            None => self.server_events(room_id, token).await?,
        };
        let EventStream::Open(blocks) = opened else {
            return Ok(opened);
        };
        // The stream ends with its own end or once ended, and what is written into it comes
        // between its blocks; the events taken out of it are not among them.
        let (control, controlled) = futures::channel::mpsc::unbounded();
        self.streams.lock().unwrap().push(control);
        let takes = Arc::clone(&self.takes);
        let own = blocks
            .filter(move |block| {
                let taken = block.as_ref().is_ok_and(|block| taken(&takes, block));
                std::future::ready(!taken)
            })
            .map(Some)
            .chain(futures::stream::once(async { None }));
        let written = controlled.map(|block: Option<Bytes>| block.map(Ok));
        let blocks = futures::stream::select(own, written)
            .take_while(|block| std::future::ready(block.is_some()))
            .filter_map(std::future::ready);
        Ok(EventStream::Open(Box::pin(blocks)))
    }
}

impl TestTransport {
    /// The token of each opening of an event stream so far, refused or not, in order.
    pub fn stream_opens(&self) -> Vec<String> {
        let opens = self.opens.lock().unwrap();
        opens.iter().map(|(token, _)| token.clone()).collect()
    }

    /// When each opening of an event stream so far came, in order.
    pub fn stream_opens_at(&self) -> Vec<tokio::time::Instant> {
        self.opens
            .lock()
            .unwrap()
            .iter()
            .map(|(_, at)| *at)
            .collect()
    }

    /// How many event streams that it opened are still read by the client: it dropped the rest.
    pub fn streams_open(&self) -> usize {
        let streams = self.streams.lock().unwrap();
        streams
            .iter()
            .filter(|control| !control.is_closed())
            .count()
    }

    /// Writes `text` into each event stream open, between its blocks.
    pub fn inject(&self, text: &str) {
        let block = Bytes::copy_from_slice(text.as_bytes());
        let streams = self.streams.lock().unwrap();
        for control in streams.iter() {
            let _ = control.unbounded_send(Some(block.clone()));
        }
    }

    /// Ends each event stream open, as a server that ends it.
    pub fn end_streams(&self) {
        let streams = self.streams.lock().unwrap();
        for control in streams.iter() {
            let _ = control.unbounded_send(None);
        }
    }

    /// Takes the next event named `name` that a stream brings out of it, as a network that loses
    /// it: the client does not read it, and the test gets its text, to write it into the stream
    /// later ([`inject`](Self::inject)) or never.
    pub fn take_next_event(&self, name: &str) -> Taken {
        let (take, taken) = oneshot::channel();
        self.takes.lock().unwrap().push((name.to_string(), take));
        Taken(taken)
    }

    /// Answers each opening of an event stream that `answer` gives an answer for with it, without
    /// reaching the server, until another answer replaces it.
    pub fn answer_events(
        &self,
        answer: impl FnMut(&RoomId) -> Option<Result<EventStream, TransportError>> + Send + 'static,
    ) {
        *self.events_answer.lock().unwrap() = Some(Box::new(answer));
    }

    /// Answers the next opening of an event stream with what `answer` gives, without reaching the
    /// server.
    pub fn answer_next_events(
        &self,
        answer: impl FnOnce(&RoomId) -> Result<EventStream, TransportError> + Send + 'static,
    ) {
        let mut answer = Some(answer);
        self.answer_events(move |room_id| answer.take().map(|answer| answer(room_id)));
    }

    /// Holds the next opening of an event stream before it reaches the server or its answer:
    /// [`Held::replied`] waits until it came, and it goes on once released.
    pub fn hold_next_events(&self) -> Held {
        let (replied_tx, replied) = oneshot::channel();
        let (release, release_rx) = oneshot::channel();
        *self.events_hold.lock().unwrap() = Some((replied_tx, release_rx));
        Held { replied, release }
    }

    /// The server's answer to opening the event stream of `room_id` with `token`.
    async fn server_events(
        &self,
        room_id: &RoomId,
        token: &str,
    ) -> Result<EventStream, TransportError> {
        let request = Request::get(format!("/rooms/{room_id}/events"))
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        let response = self.router.clone().oneshot(request).await.unwrap();
        fn no_response(err: axum::Error) -> TransportError {
            TransportError(err.to_string())
        }
        if response.status() != StatusCode::OK {
            let refusal = to_bytes(response.into_body(), MAX_FRAME_SIZE).await;
            return Ok(EventStream::Refused(refusal.map_err(no_response)?.to_vec()));
        }
        let blocks = response.into_body().into_data_stream();
        Ok(EventStream::Open(Box::pin(
            blocks.map(|block| block.map_err(no_response)),
        )))
    }
}

/// The refusal of an event stream of `room_id` with `code`, as the server writes it.
pub fn refused(room_id: &RoomId, code: ErrorCode) -> EventStream {
    let refusal = ServerMessage::Error {
        correlation_id: None,
        room_id: Some(room_id.clone()),
        code,
        message: "Fabricated".to_string(),
    };
    EventStream::Refused(encode_message(&refusal).unwrap())
}

/// An open event stream that never sends anything.
pub fn silent() -> EventStream {
    EventStream::Open(Box::pin(futures::stream::pending()))
}

/// The data of the next event named `name` in `blocks`, skipping what comes before it, as the
/// server writes events (`event: {name}`, one `data` line and a blank line). Fails if it does
/// not come within 10 s or the stream ends.
pub async fn next_event(blocks: &mut EventBlocks, name: &str) -> String {
    let start = format!("event: {name}\ndata: ");
    let mut text = String::new();
    let next = async {
        loop {
            if let Some(at) = text.find(&start) {
                let data = &text[at + start.len()..];
                if let Some(end) = data.find("\n\n") {
                    return data[..end].to_string();
                }
            }
            let block = blocks.next().await.expect("The stream ended").unwrap();
            text.push_str(std::str::from_utf8(&block).unwrap());
        }
    };
    let next = tokio::time::timeout(Duration::from_secs(10), next);
    next.await.unwrap_or_else(|_| panic!("No {name} event"))
}

/// The operations of an `ops` event whose data is `data`.
pub fn ops_event(data: &str) -> ServerMessage {
    use base64::Engine;
    let frame = base64::engine::general_purpose::STANDARD
        .decode(data)
        .unwrap();
    decode_message(&frame).unwrap()
}

impl TestTransport {
    /// The reply to `message`: the answer to it, if any, or the server's.
    async fn reply(&self, message: &ClientMessage, token: &str) -> Result<Vec<u8>, TransportError> {
        let answered = self
            .answer
            .lock()
            .unwrap()
            .as_mut()
            .and_then(|answer| answer(message));
        if let Some(answer) = answered {
            return answer;
        }
        self.server_reply(message, token).await
    }

    /// The server's reply to `message`.
    async fn server_reply(
        &self,
        message: &ClientMessage,
        token: &str,
    ) -> Result<Vec<u8>, TransportError> {
        let mut message = message.clone();
        let size = *self.sync_batch_size.lock().unwrap();
        if let (ClientMessage::Sync { max_batch_size, .. }, Some(size)) = (&mut message, size) {
            *max_batch_size = size;
        }
        let request = Request::post(endpoint(&message))
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .header(CONTENT_TYPE, "application/octet-stream")
            .body(Body::from(encode_message(&message).unwrap()))
            .unwrap();
        let (router, mut delay) = (self.router.clone(), *self.delay.lock().unwrap());
        let next = (self.delay_next.lock().unwrap()).take_if(|(kind, _)| *kind == message.kind());
        delay += next.map_or(Duration::ZERO, |(_, next)| next);
        self.tasks.fetch_add(1, Ordering::SeqCst);
        let task = Task(Arc::clone(&self.tasks));
        let response = tokio::spawn(async move {
            let _task = task;
            tokio::time::sleep(delay).await;
            let response = router.oneshot(request).await.unwrap();
            to_bytes(response.into_body(), usize::MAX).await
        });
        let no_response = |err: &dyn std::fmt::Display| TransportError(err.to_string());
        let body = response.await.map_err(|err| no_response(&err))?;
        Ok(body.map_err(|err| no_response(&err))?.to_vec())
    }
}

/// The file system of the process through a layer that logs what is done to each file (by its
/// name, without its reads), and where one operation on one file can fail with an I/O error (not
/// a missing file) or panic, and a write can be slow.
#[derive(Debug, Clone, Default)]
pub struct TestFiles {
    failing: Option<(&'static str, &'static str)>,
    fail_next: Arc<Mutex<Option<(&'static str, &'static str)>>>,
    panic_next: Arc<Mutex<Option<(&'static str, &'static str)>>>,
    next_write_delay: Arc<Mutex<Option<Duration>>>,
    log: Arc<Mutex<Vec<String>>>,
    failures: Arc<Mutex<Vec<usize>>>,
    sync_dir_covers_only_its_own: bool,
}

impl TestFiles {
    /// A layer where `operation` (a method of `RoomFiles` or of `RoomFile`) fails on the file
    /// named `name`: for a rename by path, the file it would replace.
    pub fn failing(operation: &'static str, name: &'static str) -> Self {
        Self {
            failing: Some((operation, name)),
            ..Self::default()
        }
    }

    /// A layer whose `sync_dir` says, as on the Origin Private File System, that it does not
    /// make durable a change that already happened: only those of the operations that succeeded
    /// ([`RoomFiles::sync_dir_covers_earlier_changes`] is `false`).
    pub fn with_the_sync_dir_of_the_opfs() -> Self {
        Self {
            sync_dir_covers_only_its_own: true,
            ..Self::default()
        }
    }

    /// Makes the next `operation` on the file named `name` fail as in [`failing`](Self::failing).
    pub fn fail_next(&self, operation: &'static str, name: &'static str) {
        *self.fail_next.lock().unwrap() = Some((operation, name));
    }

    /// Makes the next `operation` on the file named `name` panic once it is logged, as one that
    /// fails does.
    pub fn panic_next(&self, operation: &'static str, name: &'static str) {
        *self.panic_next.lock().unwrap() = Some((operation, name));
    }

    /// Makes the next write land `delay` after it is called, even if its caller stopped
    /// waiting, as a write handed to a slow disk.
    pub fn slow(&self, delay: Duration) {
        *self.next_write_delay.lock().unwrap() = Some(delay);
    }

    /// What was done to the files so far, in order, as `operation name`. An operation that fails
    /// is logged before it fails.
    pub fn log(&self) -> Vec<String> {
        self.log.lock().unwrap().clone()
    }

    /// The indices in the [`log`](Self::log) of the operations that failed, in the order they
    /// failed (a read, which is not logged, is not among them).
    pub fn failures(&self) -> Vec<usize> {
        self.failures.lock().unwrap().clone()
    }

    /// Waits until an entry that starts with `entry` is in the log.
    pub async fn logged(&self, entry: &str) {
        while !self.log().iter().any(|logged| logged.starts_with(entry)) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Logs `operation` on the files `names` unless it is a read, and fails, or panics, if it is
    /// the failing one, or the one to panic, on the last of them.
    fn run(&self, operation: &'static str, names: &[&str]) -> io::Result<()> {
        let logged = (!matches!(operation, "size" | "read_at")).then(|| {
            let mut log = self.log.lock().unwrap();
            log.push(format!("{operation} {}", names.join(" ")));
            log.len() - 1
        });
        let this = names.last().map(|name| (operation, *name));
        // The lock is released before the panic, which would poison it.
        let panics = (self.panic_next.lock().unwrap()).take_if(|next| Some(*next) == this);
        if panics.is_some() {
            panic!("injected panic in {operation}");
        }
        let mut fail_next = self.fail_next.lock().unwrap();
        let once = fail_next.is_some() && *fail_next == this;
        if once {
            *fail_next = None;
        }
        if once || (self.failing.is_some() && self.failing == this) {
            if let Some(index) = logged {
                self.failures.lock().unwrap().push(index);
            }
            return Err(io::Error::new(io::ErrorKind::PermissionDenied, "injected"));
        }
        Ok(())
    }

    fn push(&self, entry: String) {
        self.log.lock().unwrap().push(entry);
    }

    fn file(&self, path: &Path, file: NativeFile) -> TestFile {
        TestFile {
            file: Arc::new(file),
            name: name(path).to_string(),
            files: self.clone(),
        }
    }
}

fn name(path: &Path) -> &str {
    path.file_name().and_then(|name| name.to_str()).unwrap()
}

/// The name of the directory `dir` as a [`TestFiles`] logs it, which [`TestFiles::fail_next`]
/// takes.
pub fn dir_name(dir: &Path) -> &'static str {
    Box::leak(name(dir).to_string().into_boxed_str())
}

#[async_trait]
impl RoomFiles for TestFiles {
    type File = TestFile;

    async fn open_locked(&self, path: &Path) -> io::Result<Option<TestFile>> {
        self.run("open_locked", &[name(path)])?;
        let file = NativeFiles.open_locked(path).await?;
        Ok(file.map(|file| self.file(path, file)))
    }

    async fn create_locked(&self, path: &Path) -> io::Result<Option<TestFile>> {
        self.run("create_locked", &[name(path)])?;
        let file = NativeFiles.create_locked(path).await?;
        Ok(file.map(|file| self.file(path, file)))
    }

    async fn create(&self, path: &Path) -> io::Result<TestFile> {
        self.run("create", &[name(path)])?;
        Ok(self.file(path, NativeFiles.create(path).await?))
    }

    async fn open_read(&self, path: &Path) -> io::Result<TestFile> {
        self.run("open_read", &[name(path)])?;
        Ok(self.file(path, NativeFiles.open_read(path).await?))
    }

    async fn exists(&self, path: &Path) -> io::Result<bool> {
        NativeFiles.exists(path).await
    }

    async fn list(&self, dir: &Path, prefix: &str) -> io::Result<Vec<PathBuf>> {
        NativeFiles.list(dir, prefix).await
    }

    async fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.run("rename", &[name(from), name(to)])?;
        NativeFiles.rename(from, to).await
    }

    async fn remove(&self, path: &Path) -> io::Result<()> {
        self.run("remove", &[name(path)])?;
        NativeFiles.remove(path).await
    }

    async fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        self.run("create_dir_all", &[name(path)])?;
        NativeFiles.create_dir_all(path).await
    }

    async fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        self.run("sync_dir", &[name(dir)])?;
        NativeFiles.sync_dir(dir).await
    }

    fn sync_dir_covers_earlier_changes(&self) -> bool {
        !self.sync_dir_covers_only_its_own && NativeFiles.sync_dir_covers_earlier_changes()
    }
}

/// A file opened by [`TestFiles`], which logs what is done to it, and when it is closed.
#[derive(Debug)]
pub struct TestFile {
    file: Arc<NativeFile>,
    name: String,
    files: TestFiles,
}

impl Drop for TestFile {
    fn drop(&mut self) {
        self.files.push(format!("close {}", self.name));
    }
}

#[async_trait]
impl RoomFile for TestFile {
    async fn read_at(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        self.files.run("read_at", &[&self.name])?;
        self.file.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, bytes: Vec<u8>) -> io::Result<()> {
        self.files.run("write_at", &[&self.name])?;
        let Some(delay) = self.files.next_write_delay.lock().unwrap().take() else {
            return self.file.write_at(offset, bytes).await;
        };
        let file = Arc::clone(&self.file);
        let write = tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            file.write_at(offset, bytes).await
        });
        write.await.unwrap()
    }

    async fn size(&self) -> io::Result<u64> {
        self.files.run("size", &[&self.name])?;
        self.file.size().await
    }

    async fn set_len(&self, len: u64) -> io::Result<()> {
        self.files.run("set_len", &[&self.name])?;
        self.file.set_len(len).await
    }

    async fn sync_data(&self) -> io::Result<()> {
        self.files.run("sync_data", &[&self.name])?;
        self.file.sync_data().await
    }

    async fn sync_all(&self) -> io::Result<()> {
        self.files.run("sync_all", &[&self.name])?;
        self.file.sync_all().await
    }

    async fn rename(&mut self, to: &Path) -> io::Result<()> {
        self.files.run("rename", &[&self.name])?;
        let file = Arc::get_mut(&mut self.file).expect("no write in flight");
        file.rename(to).await
    }
}

/// What a [`TestEngine`] runs before its next `reload_schema`.
type BeforeReload = Box<dyn FnOnce() + Send>;

/// A call of a method of a [`TestEngine`] to hold before it reaches the engine: the method, the
/// sender that tells it was reached, and the receiver of its release.
type EngineHold = (&'static str, oneshot::Sender<()>, oneshot::Receiver<()>);

/// A storage engine that wraps `E` and fails on demand: [`fail_next`](Self::fail_next) makes the
/// next call of a method return an error, and [`hold_next`](Self::hold_next) holds it. A close
/// that fails still closes the room, as a disk engine's does when its last sync fails.
#[derive(Clone)]
pub struct TestEngine<E> {
    inner: E,
    failing: Arc<Mutex<Vec<(&'static str, StorageError)>>>,
    slow_open: Arc<Mutex<Option<Duration>>>,
    slow_snapshot: Arc<Mutex<Option<Duration>>>,
    before_reload: Arc<Mutex<Option<BeforeReload>>>,
    holds: Arc<Mutex<Vec<EngineHold>>>,
}

impl<E> TestEngine<E> {
    pub fn new(inner: E) -> Self {
        Self {
            inner,
            failing: Arc::default(),
            slow_open: Arc::default(),
            slow_snapshot: Arc::default(),
            before_reload: Arc::default(),
            holds: Arc::default(),
        }
    }

    /// Holds the next call of `method` (`open_room`, `reload_schema`, `apply_batch`, `get_by_id`,
    /// `check_operation`, `close_room` or `delete_room`) before it reaches the engine, or the next
    /// `get_by_id` once the engine read its row (`get_by_id:read`): [`Held::replied`] waits until
    /// the call is held, and the call goes on once the [`Held`] is released or dropped. A
    /// [`Held`] dropped before a call reaches it holds none.
    pub fn hold_next(&self, method: &'static str) -> Held {
        let (replied_tx, replied) = oneshot::channel();
        let (release, release_rx) = oneshot::channel();
        let hold = (method, replied_tx, release_rx);
        self.holds.lock().unwrap().push(hold);
        Held { replied, release }
    }

    /// Waits for the release of the call of `method`, if it is held.
    async fn hold(&self, method: &str) {
        let held = {
            let mut holds = self.holds.lock().unwrap();
            // A hold whose `Held` was dropped before a call reached it holds nothing.
            holds.retain(|(_, reached, _)| !reached.is_closed());
            let index = holds.iter().position(|(held, ..)| *held == method);
            index.map(|index| holds.remove(index))
        };
        if let Some((_, reached, release)) = held {
            let _ = reached.send(());
            let _ = release.await;
        }
    }

    /// Runs `before` when `reload_schema` is called next, before anything else.
    pub fn before_next_reload(&self, before: impl FnOnce() + Send + 'static) {
        *self.before_reload.lock().unwrap() = Some(Box::new(before));
    }

    /// Makes the next call of `method` (a method of `StorageEngine`) return `error`, or the next
    /// `apply_batch` once the engine applied it (`apply_batch:applied`), or panic then
    /// (`apply_batch:panic`, whose error is not used), or the next `close_room` once the engine
    /// closed the room (`close_room:panic`).
    pub fn fail_next(&self, method: &'static str, error: StorageError) {
        self.failing.lock().unwrap().push((method, error));
    }

    /// Makes the next call of `open_room` start `delay` after it is called.
    pub fn slow_open(&self, delay: Duration) {
        *self.slow_open.lock().unwrap() = Some(delay);
    }

    /// Makes the next call of `create_snapshot` start `delay` after it is called.
    pub fn slow_snapshot(&self, delay: Duration) {
        *self.slow_snapshot.lock().unwrap() = Some(delay);
    }

    fn check(&self, method: &str) -> Result<(), StorageError> {
        let mut failing = self.failing.lock().unwrap();
        match failing.iter().position(|(failing, _)| *failing == method) {
            Some(index) => Err(failing.remove(index).1),
            None => Ok(()),
        }
    }
}

#[async_trait]
impl<E: StorageEngine> StorageEngine for TestEngine<E> {
    async fn open_room(&self, room_id: &RoomId, schema: Schema) -> Result<(), StorageError> {
        let delay = self.slow_open.lock().unwrap().take();
        tokio::time::sleep(delay.unwrap_or_default()).await;
        self.hold("open_room").await;
        self.check("open_room")?;
        self.inner.open_room(room_id, schema).await
    }

    async fn reload_schema(&self, room_id: &RoomId, schema: Schema) -> Result<(), StorageError> {
        let before = self.before_reload.lock().unwrap().take();
        if let Some(before) = before {
            before();
        }
        self.hold("reload_schema").await;
        self.check("reload_schema")?;
        self.inner.reload_schema(room_id, schema).await
    }

    async fn close_room(&self, room_id: &RoomId) -> Result<(), StorageError> {
        self.hold("close_room").await;
        let closed = self.inner.close_room(room_id).await;
        self.check("close_room")?;
        if self.check("close_room:panic").is_err() {
            panic!("The engine panics once it closed the room");
        }
        closed
    }

    async fn delete_room(&self, room_id: &RoomId) -> Result<(), StorageError> {
        self.hold("delete_room").await;
        self.check("delete_room")?;
        self.inner.delete_room(room_id).await
    }

    async fn apply_batch(
        &self,
        room_id: &RoomId,
        ops: Vec<SequencedOperation>,
    ) -> Result<ApplyReport, StorageError> {
        self.hold("apply_batch").await;
        self.check("apply_batch")?;
        let applied = self.inner.apply_batch(room_id, ops).await?;
        self.check("apply_batch:applied")?;
        if self.check("apply_batch:panic").is_err() {
            panic!("The engine panics once it applied the batch");
        }
        Ok(applied)
    }

    async fn check_operation(
        &self,
        room_id: &RoomId,
        op: &Operation,
    ) -> Result<Option<RejectReason>, StorageError> {
        self.hold("check_operation").await;
        self.check("check_operation")?;
        self.inner.check_operation(room_id, op).await
    }

    async fn get(
        &self,
        room_id: &RoomId,
        table: &str,
        pk: &PrimaryKey,
    ) -> Result<Option<CompactRow>, StorageError> {
        self.check("get")?;
        self.inner.get(room_id, table, pk).await
    }

    async fn get_by_id(
        &self,
        room_id: &RoomId,
        table_id: u16,
        pk: &PrimaryKey,
    ) -> Result<Option<CompactRow>, StorageError> {
        self.hold("get_by_id").await;
        self.check("get_by_id")?;
        let row = self.inner.get_by_id(room_id, table_id, pk).await;
        self.hold("get_by_id:read").await;
        row
    }

    async fn scan<'a>(
        &'a self,
        room_id: &RoomId,
        table: &str,
        options: ScanOptions,
    ) -> Result<RowStream<'a>, StorageError> {
        self.check("scan")?;
        self.inner.scan(room_id, table, options).await
    }

    async fn scan_by_id<'a>(
        &'a self,
        room_id: &RoomId,
        table_id: u16,
        options: ScanOptions,
    ) -> Result<RowStream<'a>, StorageError> {
        self.check("scan_by_id")?;
        self.inner.scan_by_id(room_id, table_id, options).await
    }

    async fn get_head_seq(&self, room_id: &RoomId) -> Result<SequenceNumber, StorageError> {
        self.check("get_head_seq")?;
        self.inner.get_head_seq(room_id).await
    }

    async fn create_snapshot(&self, room_id: &RoomId) -> Result<Vec<u8>, StorageError> {
        let delay = self.slow_snapshot.lock().unwrap().take();
        tokio::time::sleep(delay.unwrap_or_default()).await;
        self.check("create_snapshot")?;
        self.inner.create_snapshot(room_id).await
    }

    async fn apply_snapshot(
        &self,
        room_id: &RoomId,
        schema: Schema,
        snapshot: Bytes,
        expected_head_seq: SequenceNumber,
    ) -> Result<SequenceNumber, StorageError> {
        self.check("apply_snapshot")?;
        let applied = self
            .inner
            .apply_snapshot(room_id, schema, snapshot, expected_head_seq);
        applied.await
    }
}

/// The additional data of a cell, in the encoding that the facade fixes, as a member with the key
/// builds them: their version, and then the room id, the table id, the values of the primary key
/// and the position of the column, in the encoding of the protocol.
pub fn additional_data(room_id: &RoomId, table_id: u16, pk: &[Value], column_idx: u16) -> Vec<u8> {
    let mut data = vec![1];
    let fields = (room_id.as_str(), table_id, pk, column_idx);
    let encoding = bincode::DefaultOptions::new();
    encoding.serialize_into(&mut data, &fields).unwrap();
    data
}

/// `value` in the encoding of the protocol, as the facade encrypts the value of a cell, with its
/// type.
pub fn encoded(value: &Value) -> Vec<u8> {
    bincode::DefaultOptions::new().serialize(value).unwrap()
}

/// The length of the tag of a ciphertext of a [`TestCrypto`].
const TAG_LEN: usize = 16;

/// An encryption that a [`TestCrypto`] holds: the sender that tells it was reached, and the
/// receiver of its release.
type CryptoHold = (oneshot::Sender<()>, oneshot::Receiver<()>);

/// A `CryptoEngine` of the tests that authenticates the additional data as an AEAD does: a
/// ciphertext is a tag of the additional data and the masked plaintext, and then the plaintext
/// masked with a keystream, so that it never holds the plaintext; decrypting fails unless the tag
/// is that of the additional data it is given. Its key is the same for every room, so that only
/// the additional data tell the rooms apart. On demand, it fails to encrypt, with the plaintext in
/// its message, or holds an encryption.
#[derive(Clone, Default)]
pub struct TestCrypto {
    fail_encrypt: Arc<AtomicBool>,
    holds: Arc<Mutex<Vec<CryptoHold>>>,
    encryptions: Arc<AtomicUsize>,
    decryptions: Arc<AtomicUsize>,
}

impl TestCrypto {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Makes the encryptions fail, or not.
    pub fn fail_encrypt(&self, fail: bool) {
        self.fail_encrypt.store(fail, Ordering::SeqCst);
    }

    /// Holds the next encryption: [`Held::replied`] waits until it is held, and it goes on once
    /// the [`Held`] is released or dropped.
    pub fn hold_next_encrypt(&self) -> Held {
        let (replied_tx, replied) = oneshot::channel();
        let (release, release_rx) = oneshot::channel();
        self.holds.lock().unwrap().push((replied_tx, release_rx));
        Held { replied, release }
    }

    /// How many values it encrypted.
    pub fn encryptions(&self) -> usize {
        self.encryptions.load(Ordering::SeqCst)
    }

    /// How many ciphertexts it was asked to decrypt.
    pub fn decryptions(&self) -> usize {
        self.decryptions.load(Ordering::SeqCst)
    }

    /// The ciphertext of `plaintext` with `aad`, as a member with the key makes it.
    pub fn seal(aad: &[u8], plaintext: &[u8]) -> Vec<u8> {
        let masked = Self::masked(plaintext);
        let mut ciphertext = Self::tag(aad, &masked).to_vec();
        ciphertext.extend(masked);
        ciphertext
    }

    /// `bytes` masked with the keystream, which unmasks them too.
    fn masked(bytes: &[u8]) -> Vec<u8> {
        let block = |index: usize| {
            let mut hasher = DefaultHasher::new();
            ("keystream", index / 8).hash(&mut hasher);
            hasher.finish().to_le_bytes()[index % 8]
        };
        (bytes.iter().enumerate())
            .map(|(index, byte)| byte ^ block(index))
            .collect()
    }

    fn tag(aad: &[u8], masked: &[u8]) -> [u8; TAG_LEN] {
        let mut tag = [0; TAG_LEN];
        for (half, part) in tag.chunks_mut(8).enumerate() {
            let mut hasher = DefaultHasher::new();
            ("tag", half, aad, masked).hash(&mut hasher);
            part.copy_from_slice(&hasher.finish().to_le_bytes());
        }
        tag
    }
}

#[async_trait]
impl CryptoEngine for TestCrypto {
    async fn encrypt(
        &self,
        _room_id: &RoomId,
        aad: &[u8],
        plaintext: &[u8],
    ) -> Result<Vec<u8>, CryptoError> {
        let held = self.holds.lock().unwrap().pop();
        if let Some((reached, release)) = held {
            let _ = reached.send(());
            let _ = release.await;
        }
        if self.fail_encrypt.load(Ordering::SeqCst) {
            let shown = String::from_utf8_lossy(plaintext).into_owned();
            return Err(CryptoError::Encryption(format!("No key for {shown}")));
        }
        self.encryptions.fetch_add(1, Ordering::SeqCst);
        Ok(Self::seal(aad, plaintext))
    }

    async fn decrypt(
        &self,
        _room_id: &RoomId,
        aad: &[u8],
        ciphertext: &[u8],
    ) -> Result<Vec<u8>, CryptoError> {
        self.decryptions.fetch_add(1, Ordering::SeqCst);
        let tagged = (ciphertext.split_at_checked(TAG_LEN))
            .filter(|(tag, masked)| *tag == Self::tag(aad, masked));
        match tagged {
            Some((_, masked)) => Ok(Self::masked(masked)),
            None => Err(CryptoError::Decryption(
                "The tag does not match".to_string(),
            )),
        }
    }
}

/// The longest delay that fits in the clock from `now`: one more nanosecond does not.
pub fn longest_from(now: tokio::time::Instant) -> Duration {
    let fits = |delay: Duration| now.checked_add(delay).is_some();
    let (mut low, mut high) = (0u64, u64::MAX);
    while low < high {
        let mid = low + (high - low).div_ceil(2);
        if fits(Duration::from_secs(mid)) {
            low = mid;
        } else {
            high = mid - 1;
        }
    }
    let secs = Duration::from_secs(low);
    let (mut low, mut high) = (0u64, 999_999_999u64);
    while low < high {
        let mid = low + (high - low).div_ceil(2);
        if fits(secs + Duration::from_nanos(mid)) {
            low = mid;
        } else {
            high = mid - 1;
        }
    }
    secs + Duration::from_nanos(low)
}
