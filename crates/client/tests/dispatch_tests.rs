//! The dispatcher of the runtime of a browser Worker, in native, over the facade against the
//! server in process: each command gives what its call of the facade gives, in a task of its
//! own, with its reply to its tab; the client opens once, and after its shutdown every command on
//! a room is `RoomClosed`; a room is of the tabs that opened it, each with its close and its mode,
//! and a discard tells the others; a tab that left releases its rooms and ends its subscriptions;
//! a subscription, of a room of its tab, has one value in flight until its tab confirms it; the
//! tokens come from one tab of the room after another; the commands of a tab, or of every tab but
//! that of the `Open`, may be cut, and the open may stop waiting for its directory, which the
//! platform tells once it is of the tab; and every command, reply and notice goes through
//! `bincode` unchanged, with the bytes that the version of the protocol between the tabs names.
#![allow(clippy::disallowed_methods)]

mod common;

/// The generator of the storage's randomized tests.
#[path = "../../storage/tests/common/rng.rs"]
#[allow(dead_code)]
mod rng;

use async_trait::async_trait;
use common::*;
use rng::Rng;
use std::collections::{HashMap, VecDeque};
use std::ops::Bound;
use std::path::Path;
use std::pin::pin;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tempfile::tempdir;
use tokio::sync::mpsc;
use tokio::time::Instant;
use zemdb_client::dispatch::{
    decode_command, decode_message, encode_command, encode_message, Answer, Command, Cut,
    DispatchConfig, Dispatcher, Granted, Message, Notice, PageKey, PageRow, PageScan, PageTokens,
    PageValue, Platform, Reply, Request, RoomCall, Table, TableCall, Undecodable, Watch,
    MAX_COMMAND_BYTES, TABS_PROTOCOL_VERSION,
};
use zemdb_client::{
    ClientConfig, ClientError, Direction, FileMetadata, Freshness, Key, Rejection, RoomHandle,
    RoomStatus, Row, Scan, TransportError, Violation, WorkerStatus, ZemdbClient,
};
use zemdb_core::{
    ClientId, ClientMessage, ClientMessageKind, DataType, ErrorCode, OwnerIdentity, RoomId,
    RowBuilder, Schema, SequenceNumber, TableSchema, Value,
};
use zemdb_server::generate_client_token;
use zemdb_storage::{DiskStorageEngine, StorageError};

/// The tab of the commands of a test with one tab.
const TAB: u64 = 7;

// ---------------------------------------------------------------------------------------------
// The page and the platform

/// The platform of the tests: a client of the facade over a disk engine and its metadata in the
/// directory of the configuration, through the transport to the server in process, with a token
/// provider that issues valid tokens (or the one of the dispatcher, which asks the page), and
/// without a `CryptoEngine`. Its heartbeats get no reply, so that its worker sends nothing else
/// (`TestTransport::hush`).
#[derive(Clone)]
struct TestPlatform {
    transport: TestTransport,
    /// Whether the client takes its tokens from the page, through the dispatcher.
    asks_the_page: bool,
    /// The last client it opened, and its storage engine.
    opened: Arc<Mutex<Option<ZemdbClient>>>,
    engine: Arc<Mutex<Option<TestEngine<DiskStorageEngine>>>>,
    /// Held by the test while an open must wait.
    gate: Arc<tokio::sync::Mutex<()>>,
    /// Whether an open that waits stops waiting once its cut ends, as a store that waits for
    /// its directory in the queue of its lock: it then fails with `InUse`, and opens nothing.
    stops: bool,
    /// Whether an open tells that the directory is of the tab once it came, before it opens the
    /// client, as the store tells it once it has the lock of its directory.
    tells: bool,
    /// Held by the test while an open whose directory came must wait to open the client.
    opens: Arc<tokio::sync::Mutex<()>>,
}

impl TestPlatform {
    fn new(transport: &TestTransport) -> Self {
        Self {
            transport: transport.clone(),
            asks_the_page: false,
            opened: Arc::default(),
            engine: Arc::default(),
            gate: Arc::default(),
            stops: false,
            tells: true,
            opens: Arc::default(),
        }
    }

    /// A platform whose client takes its tokens from the page.
    fn asking_the_page(transport: &TestTransport) -> Self {
        Self {
            asks_the_page: true,
            ..Self::new(transport)
        }
    }

    /// The storage engine of the last client it opened.
    fn engine(&self) -> TestEngine<DiskStorageEngine> {
        self.engine.lock().unwrap().clone().expect("Not opened")
    }

    /// The last client it opened.
    fn opened(&self) -> ZemdbClient {
        self.opened.lock().unwrap().clone().expect("Not opened")
    }
}

#[async_trait]
impl Platform for TestPlatform {
    async fn open(
        &self,
        config: DispatchConfig,
        tokens: PageTokens,
        cut: Cut,
        granted: Granted,
    ) -> Result<ZemdbClient, ClientError> {
        // The directory, if it came, before the cut, as the store takes its lock.
        tokio::select! {
            biased;
            gate = self.gate.lock() => drop(gate),
            () = cut.ended(), if self.stops => {
                return Err(ClientError::InUse("the open stopped waiting".to_string()));
            }
        }
        if self.tells {
            granted.tell();
        }
        drop(self.opens.lock().await);
        let dir = Path::new(&config.directory);
        let storage = TestEngine::new(DiskStorageEngine::new(options(dir))?);
        *self.engine.lock().unwrap() = Some(storage.clone());
        let metadata = FileMetadata::new(dir);
        let transport = self.transport.clone();
        let client = if self.asks_the_page {
            ZemdbClient::open(config.client, storage, metadata, transport, tokens, None).await?
        } else {
            let tokens = TestTokens::new();
            ZemdbClient::open(config.client, storage, metadata, transport, tokens, None).await?
        };
        self.transport.hush(&client.client_id());
        *self.opened.lock().unwrap() = Some(client.clone());
        Ok(client)
    }
}

/// The page of a test: it sends the commands of its tabs to its dispatcher, and takes the replies
/// and the notices that the dispatcher publishes.
struct Page {
    dispatcher: Arc<OnceLock<Dispatcher>>,
    messages: mpsc::UnboundedReceiver<Message>,
    /// Every message that came, in the order it came.
    log: Vec<Message>,
    /// The replies that came before the test asked for them, in the order they came.
    early: Vec<Reply>,
    /// The notices that came and the test did not take yet, in the order they came.
    notices: VecDeque<Notice>,
    last: u64,
    /// The longest it waits for a reply or a notice.
    wait: Duration,
}

impl Page {
    fn new(platform: &TestPlatform) -> Self {
        Self::with(platform, |_, _| {})
    }

    /// A page whose dispatcher runs `hook` with each message as it publishes it, before the page
    /// takes it: `hook` may dispatch a command.
    fn with(
        platform: &TestPlatform,
        hook: impl Fn(&Dispatcher, &Message) + Send + Sync + 'static,
    ) -> Self {
        let (sender, messages) = mpsc::unbounded_channel();
        let dispatcher = Arc::new(OnceLock::new());
        let hooked = Arc::downgrade(&dispatcher);
        let publish = move |message: Message| {
            let dispatcher = hooked.upgrade();
            if let Some(dispatcher) = dispatcher.as_ref().and_then(|once| once.get()) {
                hook(dispatcher, &message);
            }
            // The page may be gone once the test ends, with commands still in flight.
            drop(sender.send(message));
        };
        let set = dispatcher.set(Dispatcher::new(platform.clone(), publish));
        assert!(set.is_ok());
        Self {
            dispatcher,
            messages,
            log: Vec::new(),
            early: Vec::new(),
            notices: VecDeque::new(),
            last: 0,
            wait: Duration::from_secs(30),
        }
    }

    /// Sends `request` from `tab`, and returns the id of its command.
    fn send(&mut self, tab: u64, request: Request) -> u64 {
        self.last += 1;
        let id = self.last;
        let dispatcher = self.dispatcher.get().unwrap();
        dispatcher.dispatch(Command { tab, id, request });
        id
    }

    /// Keeps `message`, as a reply or a notice.
    fn keep(&mut self, message: Message) {
        self.log.push(message.clone());
        match message {
            Message::Reply(reply) => self.early.push(reply),
            Message::Notice(notice) => self.notices.push_back(notice),
        }
    }

    /// Keeps the next message that comes, within the wait of the page.
    async fn take(&mut self) {
        let message = tokio::time::timeout(self.wait, self.messages.recv());
        let message = message.await.expect("Nothing came").unwrap();
        self.keep(message);
    }

    /// The next reply that comes, or the first that came early.
    async fn next(&mut self) -> Reply {
        while self.early.is_empty() {
            self.take().await;
        }
        self.early.remove(0)
    }

    /// The reply to the command `id`, keeping the others that come before it.
    async fn reply(&mut self, id: u64) -> Reply {
        loop {
            if let Some(index) = self.early.iter().position(|reply| reply.id == id) {
                return self.early.remove(index);
            }
            self.take().await;
        }
    }

    /// The next notice that comes, or the first that came and was not taken.
    async fn notice(&mut self) -> Notice {
        loop {
            if let Some(notice) = self.notices.pop_front() {
                return notice;
            }
            self.take().await;
        }
    }

    /// What `request` from `tab` gives, once its reply, to `tab`, comes.
    async fn call(&mut self, tab: u64, request: Request) -> Result<Answer, ClientError> {
        let id = self.send(tab, request);
        let reply = self.reply(id).await;
        assert_eq!(reply.tab, tab, "{reply:?}");
        reply.result
    }

    /// Keeps what came, or comes within `wait`.
    async fn settle(&mut self, wait: Duration) {
        tokio::time::sleep(wait).await;
        while let Ok(message) = self.messages.try_recv() {
            self.keep(message);
        }
    }

    /// Whether the reply to the command `id` came already, keeping what came.
    fn has_replied(&mut self, id: u64) -> bool {
        while let Ok(message) = self.messages.try_recv() {
            self.keep(message);
        }
        self.early.iter().any(|reply| reply.id == id)
    }

    /// Whether no reply nor notice came, nor comes within 100 ms.
    async fn quiet(&mut self) -> bool {
        self.settle(Duration::from_millis(100)).await;
        self.early.is_empty() && self.notices.is_empty()
    }

    /// Whether no notice came, nor comes within 100 ms, keeping the replies that come.
    async fn no_notice(&mut self) -> bool {
        self.settle(Duration::from_millis(100)).await;
        self.notices.is_empty()
    }

    /// Where in the log the reply to the command `id` is.
    fn logged_reply(&self, id: u64) -> usize {
        let reply = |message: &Message| matches!(message, Message::Reply(reply) if reply.id == id);
        self.log.iter().position(reply).expect("No reply")
    }

    /// Where in the log `notice` is.
    fn logged_notice(&self, notice: &Notice) -> usize {
        let wanted = Message::Notice(notice.clone());
        self.log
            .iter()
            .position(|message| *message == wanted)
            .expect("No notice")
    }
}

/// The configuration of a client of ana over `dir`, in `Manual`.
fn config(dir: &Path) -> DispatchConfig {
    let directory = dir.to_str().unwrap();
    DispatchConfig {
        client: manual("ana"),
        ..DispatchConfig::new("ana", "http://localhost:3000", directory)
    }
}

fn open(dir: &Path) -> Request {
    Request::Open(Box::new(config(dir)))
}

/// A page whose dispatcher opened the client of ana over `dir` with `platform`.
async fn opened_with(platform: &TestPlatform, dir: &Path) -> Page {
    let mut page = Page::new(platform);
    let client_id = page.call(TAB, open(dir)).await;
    assert_eq!(
        client_id,
        Ok(Answer::ClientId(platform.opened().client_id()))
    );
    page
}

/// A page whose dispatcher opened the client of ana over `dir`, through a transport to `server`,
/// with its platform and the transport.
async fn opened(server: &TestServer, dir: &Path) -> (Page, TestPlatform, TestTransport) {
    let transport = server.transport();
    let platform = TestPlatform::new(&transport);
    let page = opened_with(&platform, dir).await;
    (page, platform, transport)
}

// ---------------------------------------------------------------------------------------------
// The room of the notes

/// Table `notes`, keyed by an int `number` and its owner `author`, with a unique string `text`.
fn notes_schema() -> Schema {
    let notes = TableSchema::builder("notes")
        .primary_key("number", DataType::Int)
        .primary_key("author", DataType::String)
        .column("text", DataType::String)
        .owner("author", OwnerIdentity::ClientId)
        .unique("notes_text", ["text"]);
    Schema::builder().table(notes).build()
}

/// A server with `room_id` of [`notes_schema`], where bob wrote the note 1, `Hello`.
async fn notes_in(server: &TestServer, room_id: &str) -> RoomId {
    let room_id = server
        .create_room_with(room_id, "notes", notes_schema())
        .await;
    let note = RowBuilder::new()
        .set("number", 1)
        .set("author", "bob")
        .set("text", "Hello");
    let insert = notes_schema().to_operation_insert("notes", &note.build(), 1000);
    server.commit_ops(&room_id, [insert.unwrap()]).await;
    room_id
}

async fn notes() -> (TestServer, RoomId) {
    let server = TestServer::new();
    let room_id = notes_in(&server, "room-a").await;
    (server, room_id)
}

fn notes_of(room_id: &RoomId) -> Table {
    Table {
        room_id: room_id.clone(),
        name: "notes".to_string(),
    }
}

fn key(number: i64, author: &str) -> Key {
    Key::new().with("number", number).with("author", author)
}

/// The note `number` of `author` with `text`, as a read gives it.
fn note(number: i64, author: &str, text: &str) -> Row {
    Row::new()
        .with("number", number)
        .with("author", author)
        .with("text", text)
}

/// A note of ana to insert, without its owner, which the client fills.
fn new_note(number: i64, text: &str) -> Row {
    Row::new().with("number", number).with("text", text)
}

fn on_notes(room_id: &RoomId, call: TableCall) -> Request {
    Request::Table(notes_of(room_id), call)
}

fn on_room(room_id: &RoomId, call: RoomCall) -> Request {
    Request::Room(room_id.clone(), call)
}

/// Opens `room_id` from `tab`, and catches its replica up with a sync, as a room in `Manual`
/// does.
async fn open_room(page: &mut Page, tab: u64, room_id: &RoomId) {
    for call in [RoomCall::Open, RoomCall::Sync] {
        assert_eq!(
            page.call(tab, on_room(room_id, call)).await,
            Ok(Answer::Done)
        );
    }
}

/// The head of the log of `room_id` in `server`.
async fn head(server: &TestServer, room_id: &RoomId) -> u64 {
    let bounds = server.state.room_manager.log_bounds(room_id).await;
    bounds.unwrap().head_seq.get()
}

// ---------------------------------------------------------------------------------------------
// The commands, against the facade

/// The facade of the test, with the handles of the rooms it opened, as an application keeps them.
struct Facade {
    client: ZemdbClient,
    handles: HashMap<RoomId, RoomHandle>,
}

impl Facade {
    /// What the facade gives for the call of `request`, with the handle of its room.
    async fn call(&mut self, request: Request) -> Result<Answer, ClientError> {
        let done = |()| Answer::Done;
        match request {
            Request::Room(room_id, RoomCall::Open) => {
                let room = self.client.room(room_id.clone()).await?;
                self.handles.insert(room_id, room);
                Ok(Answer::Done)
            }
            Request::Room(room_id, call) => {
                let room = &self.handles[&room_id];
                match call {
                    RoomCall::Open => unreachable!(),
                    RoomCall::Close => room.close().await.map(done),
                    RoomCall::Discard => room.discard().await.map(done),
                    RoomCall::Status => room.status().await.map(Answer::Status),
                    RoomCall::Sync => room.sync().await.map(done),
                    RoomCall::SetFreshness(freshness) => {
                        room.set_freshness(freshness);
                        Ok(Answer::Done)
                    }
                }
            }
            Request::Table(table, call) => {
                let table = self.handles[&table.room_id].table(&table.name)?;
                match call {
                    TableCall::Get(key) => table.get(&typed(key)).await.map(Answer::Row),
                    TableCall::Scan(scan) => table.scan(&typed_scan(scan)).await.map(Answer::Rows),
                    TableCall::Insert(row) => table.insert(&typed(row)).await.map(Answer::Key),
                    TableCall::Update(key, changes) => {
                        let (key, changes): (Key, Row) = (typed(key), typed(changes));
                        table.update(&key, &changes).await.map(done)
                    }
                    TableCall::Delete(key) => table.delete(&typed(key)).await.map(done),
                }
            }
            Request::Shutdown => self.client.shutdown().await.map(done),
            request => unreachable!("{request:?}"),
        }
    }
}

/// The typed values of `page`, all of them already typed.
fn typed<T: FromIterator<(String, Value)>>(
    page: impl IntoIterator<Item = (String, PageValue)>,
) -> T {
    let typed = page.into_iter().map(|(column, value)| match value {
        PageValue::Typed(value) => (column, value),
        value => panic!("{value:?} is not typed"),
    });
    typed.collect()
}

/// The scan of `page`, with its keys already typed.
fn typed_scan(page: PageScan) -> Scan {
    Scan {
        start: page.start.map(typed),
        end: page.end.map(typed),
        direction: page.direction,
        limit: page.limit,
        columns: page.columns,
    }
}

#[tokio::test]
async fn every_command_gives_what_its_call_of_the_facade_gives() {
    // Two servers alike: one for the dispatcher, and one for the facade.
    let (server, room_id) = notes().await;
    let (twin, _) = notes().await;
    let absent = RoomId::new("room-z").unwrap();
    let dir = tempdir().unwrap();
    let (mut page, platform, dispatched_through) = opened(&server, dir.path()).await;
    let client_id = platform.opened().client_id();
    assert_eq!(
        page.call(TAB, Request::ClientId).await,
        Ok(Answer::ClientId(client_id))
    );

    let twin_dir = tempdir().unwrap();
    let metadata = FileMetadata::new(twin_dir.path());
    let (transport, tokens) = (twin.transport(), TestTokens::new());
    let storage = engine(twin_dir.path());
    let client = ZemdbClient::open(
        manual("ana"),
        storage,
        metadata,
        transport.clone(),
        tokens,
        None,
    );
    let client = client.await.unwrap();
    transport.hush(&client.client_id());
    let mut facade = Facade {
        client,
        handles: HashMap::new(),
    };

    let notes = |call| on_notes(&room_id, call);
    let room = |call| on_room(&room_id, call);
    let changes = |text: &str| Row::new().with("text", text);
    let script = [
        room(RoomCall::Open),
        // In `Manual`, the replica catches up with a sync.
        room(RoomCall::Sync),
        room(RoomCall::Status),
        notes(TableCall::Get(key(1, "bob").into())),
        notes(TableCall::Get(key(7, "bob").into())),
        notes(TableCall::Scan(Scan::new().into())),
        notes(TableCall::Insert(new_note(2, "World").into())),
        // The precheck, on by default: a text that another note has, and a note that is not there.
        notes(TableCall::Insert(new_note(3, "Hello").into())),
        notes(TableCall::Update(
            key(9, "ana").into(),
            changes("Nope").into(),
        )),
        notes(TableCall::Update(
            key(2, "ana").into(),
            changes("Bye").into(),
        )),
        notes(TableCall::Scan(
            Scan::new().backward().limit(1).columns(["text"]).into(),
        )),
        notes(TableCall::Delete(key(2, "ana").into())),
        notes(TableCall::Scan(Scan::new().into())),
        // What the schema does not take: a column, an update without changes, and a table.
        notes(TableCall::Insert(
            new_note(4, "Hi").with("mood", "glad").into(),
        )),
        notes(TableCall::Update(key(1, "bob").into(), Row::new().into())),
        Request::Table(
            Table {
                room_id: room_id.clone(),
                name: "nope".to_string(),
            },
            TableCall::Get(Key::new().into()),
        ),
        room(RoomCall::Sync),
        room(RoomCall::SetFreshness(Freshness::Manual)),
        room(RoomCall::Status),
        room(RoomCall::Close),
        notes(TableCall::Get(key(1, "bob").into())),
        room(RoomCall::Status),
        room(RoomCall::Sync),
        // The mode of a room that is closed is for its next open.
        room(RoomCall::SetFreshness(Freshness::Periodic)),
        room(RoomCall::Open),
        room(RoomCall::Status),
        notes(TableCall::Scan(Scan::new().into())),
        room(RoomCall::Discard),
        notes(TableCall::Get(key(1, "bob").into())),
        // Opened again, as new.
        room(RoomCall::Open),
        room(RoomCall::Sync),
        room(RoomCall::Status),
        notes(TableCall::Scan(Scan::new().into())),
        // A room that the server does not have.
        on_room(&absent, RoomCall::Open),
        Request::Shutdown,
        room(RoomCall::Open),
        notes(TableCall::Get(key(1, "bob").into())),
    ];
    // Each gives what the other gives, and sends what the other sends, in the same order (the
    // heartbeats get no reply, and are not logged).
    let kinds = |transport: &TestTransport| {
        let sent = transport.sent().into_iter();
        sent.map(|message| message.kind()).collect::<Vec<_>>()
    };
    let mut answers = Vec::new();
    for request in script {
        let dispatched = page.call(TAB, request.clone()).await;
        let called = facade.call(request.clone()).await;
        assert_eq!(dispatched, called, "{request:?}");
        let sent = kinds(&dispatched_through);
        assert_eq!(sent, kinds(&transport), "{request:?}");
        answers.push(dispatched);
    }
    assert!(kinds(&transport).contains(&ClientMessageKind::Ack));
    // What the script went through: rows, keys, statuses and errors of the facade.
    let error = |index: usize| answers[index].clone().unwrap_err();
    let status = |index: usize| match &answers[index] {
        Ok(Answer::Status(status)) => status.clone(),
        answer => panic!("{answer:?}"),
    };
    let freshness = |index: usize| status(index).worker.unwrap().freshness;
    assert_eq!(answers[3], Ok(Answer::Row(Some(note(1, "bob", "Hello")))));
    assert_eq!(answers[4], Ok(Answer::Row(None)));
    assert_eq!(answers[6], Ok(Answer::Key(key(2, "ana"))));
    let unique = Violation::Unique {
        constraint: "notes_text".to_string(),
    };
    let rejected = ClientError::PrecheckFailed(Rejection::Constraint(unique));
    assert_eq!(error(7), rejected);
    assert_eq!(error(8), ClientError::PrecheckFailed(Rejection::RowMissing));
    let last = Row::new().with("text", "Bye");
    assert_eq!(answers[10], Ok(Answer::Rows(vec![last])));
    let only_bob = Answer::Rows(vec![note(1, "bob", "Hello")]);
    assert_eq!(answers[12], Ok(only_bob.clone()));
    for index in 13..=15 {
        assert!(
            matches!(error(index), ClientError::InvalidOperation(_)),
            "{index}"
        );
    }
    assert_eq!(freshness(18), Freshness::Manual);
    assert_eq!(error(20), ClientError::RoomClosed(room_id.clone()));
    assert_eq!(error(21), ClientError::RoomClosed(room_id.clone()));
    assert_eq!(freshness(25), Freshness::Periodic);
    assert_eq!(error(28), ClientError::RoomClosed(room_id.clone()));
    assert!(status(31).epoch > status(2).epoch);
    assert_eq!(answers[32], Ok(only_bob));
    assert!(
        matches!(error(33), ClientError::Network(_)),
        "{:?}",
        answers[33]
    );
    assert_eq!(answers[34], Ok(Answer::Done));
    assert_eq!(error(35), ClientError::RoomClosed(room_id.clone()));
}

// ---------------------------------------------------------------------------------------------
// Concurrency, and the writes

#[tokio::test]
async fn a_write_that_waits_for_its_commit_ack_does_not_hold_back_a_read_of_its_room() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let (mut page, _, transport) = opened(&server, dir.path()).await;
    open_room(&mut page, TAB, &room_id).await;
    let mut held = transport.hold_next_reply(ClientMessageKind::Commit);
    let write = page.send(
        TAB,
        on_notes(&room_id, TableCall::Insert(new_note(2, "World").into())),
    );
    held.replied().await;
    // The read and the status, sent after the write, reply while the write waits, each with
    // the id of its command and to its tab.
    let read = page.send(
        TAB,
        on_notes(&room_id, TableCall::Get(key(1, "bob").into())),
    );
    let reply = page.next().await;
    assert_eq!((reply.tab, reply.id), (TAB, read), "{reply:?}");
    assert_eq!(reply.result, Ok(Answer::Row(Some(note(1, "bob", "Hello")))));
    let status = page.send(TAB, on_room(&room_id, RoomCall::Status));
    let reply = page.next().await;
    assert_eq!((reply.tab, reply.id), (TAB, status), "{reply:?}");
    let Ok(Answer::Status(status)) = reply.result else {
        panic!("{reply:?}");
    };
    assert_eq!(status.writes_in_flight, 1);
    assert!(page.quiet().await);
    // Then the write ends, with its reply.
    held.release();
    let reply = page.next().await;
    assert_eq!((reply.tab, reply.id), (TAB, write), "{reply:?}");
    assert_eq!(reply.result, Ok(Answer::Key(key(2, "ana"))));
}

/// Refuses every commit with `RoomNotFound`, without reaching the server.
fn refuse_commits(transport: &TestTransport) {
    transport.answer(move |message| {
        let ClientMessage::Commit { .. } = message else {
            return None;
        };
        let (correlation_id, room_id) = request(message);
        let code = ErrorCode::RoomNotFound;
        Some(Ok(error_reply(correlation_id, &room_id, code)))
    });
}

#[tokio::test]
async fn a_write_is_one_call_of_the_facade_with_one_mutation_id_also_with_retries() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let (mut page, _, transport) = opened(&server, dir.path()).await;
    open_room(&mut page, TAB, &room_id).await;
    let notes = |call| on_notes(&room_id, call);

    // The reply to its first attempt is lost: the client retries it with the same mutation id,
    // and the server sequences it once.
    transport.lose_next_reply(ClientMessageKind::Commit);
    let before = commits(&transport).len();
    let written = page
        .call(TAB, notes(TableCall::Insert(new_note(2, "World").into())))
        .await;
    assert_eq!(written, Ok(Answer::Key(key(2, "ana"))));
    let sent = &commits(&transport)[before..];
    assert_eq!(sent.len(), 2, "{sent:?}");
    assert_eq!(sent[0].0, sent[1].0);
    assert_eq!(head(&server, &room_id).await, 2);

    // The reply to its first attempt is lost, and the next attempt is refused for good: the
    // outcome is unknown, and nothing sends it again.
    transport.lose_next_reply(ClientMessageKind::Commit);
    refuse_commits(&transport);
    let before = commits(&transport).len();
    let written = page
        .call(TAB, notes(TableCall::Insert(new_note(3, "Again").into())))
        .await;
    assert_eq!(written, Err(ClientError::OutcomeUnknown));
    tokio::time::sleep(Duration::from_millis(200)).await;
    let sent = &commits(&transport)[before..];
    assert_eq!(sent.len(), 2, "{sent:?}");
    assert_eq!(sent[0].0, sent[1].0);
    assert_eq!(head(&server, &room_id).await, 3);
    // An update and a delete, too: one commit each.
    transport.online();
    let before = commits(&transport).len();
    let changes = Row::new().with("text", "Bye");
    let updated = page
        .call(
            TAB,
            notes(TableCall::Update(key(2, "ana").into(), changes.into())),
        )
        .await;
    assert_eq!(updated, Ok(Answer::Done));
    let deleted = page
        .call(TAB, notes(TableCall::Delete(key(2, "ana").into())))
        .await;
    assert_eq!(deleted, Ok(Answer::Done));
    assert_eq!(commits(&transport).len(), before + 2);
    assert_eq!(head(&server, &room_id).await, 5);
}

#[tokio::test]
async fn a_discard_ends_a_write_of_the_dispatcher_in_flight_as_the_facade_ends_it() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let (mut page, _, transport) = opened(&server, dir.path()).await;
    open_room(&mut page, TAB, &room_id).await;
    let mut held = transport.hold_next_reply(ClientMessageKind::Commit);
    let write = page.send(
        TAB,
        on_notes(&room_id, TableCall::Insert(new_note(2, "World").into())),
    );
    held.replied().await;
    let discarded = page.call(TAB, on_room(&room_id, RoomCall::Discard)).await;
    assert_eq!(discarded, Ok(Answer::Done));
    // Its `CommitAck` comes after the discard: its outcome is unknown, and it reached the log,
    // once.
    held.release();
    assert_eq!(
        page.reply(write).await.result,
        Err(ClientError::OutcomeUnknown)
    );
    let read = page
        .call(
            TAB,
            on_notes(&room_id, TableCall::Get(key(1, "bob").into())),
        )
        .await;
    assert_eq!(read, Err(ClientError::RoomClosed(room_id.clone())));
    // Opened again, as new, the replica has it from the server.
    open_room(&mut page, TAB, &room_id).await;
    let read = page
        .call(
            TAB,
            on_notes(&room_id, TableCall::Get(key(2, "ana").into())),
        )
        .await;
    assert_eq!(read, Ok(Answer::Row(Some(note(2, "ana", "World")))));
    assert_eq!(commits(&transport).len(), 1);
}

// ---------------------------------------------------------------------------------------------
// The life cycle

/// Every command on `room_id`, with what the facade takes.
fn on_room_commands(room_id: &RoomId) -> Vec<Request> {
    let notes = |call| on_notes(room_id, call);
    let room = |call| on_room(room_id, call);
    // First, the one that the facade takes after its shutdown too.
    vec![
        room(RoomCall::SetFreshness(Freshness::Live)),
        room(RoomCall::Open),
        room(RoomCall::Close),
        room(RoomCall::Discard),
        room(RoomCall::Status),
        room(RoomCall::Sync),
        notes(TableCall::Get(key(1, "bob").into())),
        notes(TableCall::Scan(Scan::new().into())),
        notes(TableCall::Insert(new_note(5, "Late").into())),
        notes(TableCall::Update(
            key(1, "ana").into(),
            Row::new().with("text", "Late").into(),
        )),
        notes(TableCall::Delete(key(1, "ana").into())),
    ]
}

#[tokio::test]
async fn after_shutdown_every_command_on_a_room_is_room_closed() {
    let (server, room_id) = notes().await;
    let other = notes_in(&server, "room-b").await;
    let dir = tempdir().unwrap();
    let (mut page, platform, transport) = opened(&server, dir.path()).await;
    open_room(&mut page, TAB, &room_id).await;
    // A write in flight, whose reply is held, when the shutdown comes.
    let mut held = transport.hold_next_reply(ClientMessageKind::Commit);
    let write = page.send(
        TAB,
        on_notes(&room_id, TableCall::Insert(new_note(2, "World").into())),
    );
    held.replied().await;
    let shutdown = page.send(TAB, Request::Shutdown);
    // Every command on a room that comes after it is `RoomClosed`, open or not, and nothing
    // reaches the client: nothing is sent.
    let sent = transport.sent().len();
    for room_id in [&room_id, &other] {
        for request in on_room_commands(room_id) {
            let closed = Err(ClientError::RoomClosed(room_id.clone()));
            assert_eq!(page.call(TAB, request.clone()).await, closed, "{request:?}");
        }
    }
    assert_eq!(transport.sent().len(), sent);
    // The shutdown ends, and the write in flight, whose `CommitAck` comes afterwards, ends as
    // the shutdown of the facade ends it.
    assert_eq!(page.reply(shutdown).await.result, Ok(Answer::Done));
    held.release();
    assert_eq!(
        page.reply(write).await.result,
        Err(ClientError::OutcomeUnknown)
    );
    let client = platform.opened();
    let room = client.room(room_id.clone()).await;
    assert_eq!(room.unwrap_err(), ClientError::RoomClosed(room_id.clone()));
    // The client does not open again, keeps its id, and shuts down again.
    let refused = ClientError::Config("the client opens once".to_string());
    assert_eq!(page.call(TAB, open(dir.path())).await, Err(refused));
    let client_id = Answer::ClientId(client.client_id());
    assert_eq!(page.call(TAB, Request::ClientId).await, Ok(client_id));
    assert_eq!(page.call(TAB, Request::Shutdown).await, Ok(Answer::Done));
    for request in on_room_commands(&room_id) {
        let closed = Err(ClientError::RoomClosed(room_id.clone()));
        assert_eq!(page.call(TAB, request.clone()).await, closed, "{request:?}");
    }
    assert_eq!(transport.sent().len(), sent);
}

#[tokio::test]
async fn the_client_opens_once_and_an_open_that_failed_may_be_tried_again() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let transport = server.transport();
    let platform = TestPlatform::new(&transport);
    let mut page = Page::new(&platform);
    // Before the open, a command on a room is `RoomClosed`, and the client has no id.
    for request in on_room_commands(&room_id) {
        let closed = Err(ClientError::RoomClosed(room_id.clone()));
        assert_eq!(page.call(TAB, request.clone()).await, closed, "{request:?}");
    }
    let not_open = ClientError::Config("the client is not open yet".to_string());
    assert_eq!(page.call(TAB, Request::ClientId).await, Err(not_open));
    assert_eq!(page.call(TAB, Request::Left).await, Ok(Answer::Done));
    // An open whose configuration does not work fails as the facade's, and the next one opens.
    let mut config = config(dir.path());
    config.client.person = String::new();
    let failed = page.call(TAB, Request::Open(Box::new(config))).await;
    assert!(matches!(failed, Err(ClientError::Config(_))), "{failed:?}");
    assert!(platform.opened.lock().unwrap().is_none());
    // Two opens at once: the second is refused while the first is in flight.
    let gate = platform.gate.lock().await;
    let first = page.send(TAB, open(dir.path()));
    let refused = ClientError::Config("the client opens once".to_string());
    assert_eq!(page.call(TAB, open(dir.path())).await, Err(refused.clone()));
    drop(gate);
    let opened = page.reply(first).await.result;
    let client_id = Answer::ClientId(platform.opened().client_id());
    assert_eq!(opened, Ok(client_id.clone()));
    assert_eq!(page.call(TAB, Request::ClientId).await, Ok(client_id));
    // And once it is open.
    assert_eq!(page.call(TAB, open(dir.path())).await, Err(refused));
    open_room(&mut page, TAB, &room_id).await;
}

#[tokio::test]
async fn a_shutdown_that_comes_while_the_client_opens_shuts_down_the_client_it_opens() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let transport = server.transport();
    let platform = TestPlatform::new(&transport);
    let mut page = Page::new(&platform);
    let gate = platform.gate.lock().await;
    let opening = page.send(TAB, open(dir.path()));
    let shutdown = page.send(TAB, Request::Shutdown);
    // The shutdown waits for the open.
    assert!(page.quiet().await);
    drop(gate);
    let opened = page.reply(opening).await.result;
    assert_eq!(opened, Ok(Answer::ClientId(platform.opened().client_id())));
    assert_eq!(page.reply(shutdown).await.result, Ok(Answer::Done));
    // The client it opened is shut down, and lets the directory go: another client opens it.
    let room = platform.opened().room(room_id.clone()).await;
    assert_eq!(room.unwrap_err(), ClientError::RoomClosed(room_id.clone()));
    let metadata = FileMetadata::new(dir.path());
    let other = ZemdbClient::open(
        ClientConfig::new("ana"),
        engine(dir.path()),
        metadata,
        transport.clone(),
        TestTokens::new(),
        None,
    );
    other.await.unwrap().shutdown().await.unwrap();
}

/// A shutdown that comes while the open waits for its directory in the queue of its lock cuts the
/// open: the shutdown replies without waiting for the tab that holds the directory, the open
/// fails with `InUse`, and nothing of it is left: no client opens, also once the other tab lets
/// the directory go, and every command is as after a shutdown.
#[tokio::test]
async fn a_shutdown_while_the_open_waits_in_the_queue_of_its_lock_replies_without_waiting() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let mut platform = TestPlatform::new(&server.transport());
    platform.stops = true;
    let mut page = Page::new(&platform);
    let gate = platform.gate.lock().await;
    let opening = page.send(TAB, open(dir.path()));
    assert!(page.quiet().await);
    let shutdown = page.send(TAB, Request::Shutdown);
    assert_eq!(page.reply(shutdown).await.result, Ok(Answer::Done));
    let opened = page.reply(opening).await.result;
    assert!(matches!(opened, Err(ClientError::InUse(_))), "{opened:?}");
    for request in on_room_commands(&room_id) {
        let closed = Err(ClientError::RoomClosed(room_id.clone()));
        assert_eq!(page.call(TAB, request.clone()).await, closed, "{request:?}");
    }
    let refused = ClientError::Config("the client opens once".to_string());
    assert_eq!(page.call(TAB, open(dir.path())).await, Err(refused));
    assert_eq!(page.call(TAB, Request::Shutdown).await, Ok(Answer::Done));
    drop(gate);
    assert!(page.quiet().await);
    assert!(platform.opened.lock().unwrap().is_none());
}

/// The dispatcher has no keys: the command of a key, which the entry point of the Worker
/// answers with the key next to its message, is `Config` here, before the open and after it.
#[tokio::test]
async fn the_dispatcher_refuses_the_commands_of_a_key() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let platform = TestPlatform::new(&server.transport());
    let mut page = Page::new(&platform);
    for open_first in [false, true] {
        if open_first {
            let opened = page.call(TAB, open(dir.path())).await;
            assert!(opened.is_ok(), "{opened:?}");
        }
        for request in [
            Request::Key(room_id.clone()),
            Request::RemoveKey(room_id.clone()),
        ] {
            let refused = page.call(TAB, request).await;
            assert!(
                matches!(refused, Err(ClientError::Config(_))),
                "{refused:?}"
            );
        }
    }
}

/// An open over a directory that another client holds replies `InUse`, and the client may be
/// opened again, once the other lets the directory go.
#[tokio::test]
async fn an_open_over_a_directory_that_another_client_holds_is_in_use_and_may_come_again() {
    let (server, _) = notes().await;
    let dir = tempdir().unwrap();
    let (mut first, _, _) = opened(&server, dir.path()).await;
    let platform = TestPlatform::new(&server.transport());
    let mut page = Page::new(&platform);
    let in_use = page.call(TAB, open(dir.path())).await;
    assert!(matches!(in_use, Err(ClientError::InUse(_))), "{in_use:?}");
    assert_eq!(first.call(TAB, Request::Shutdown).await, Ok(Answer::Done));
    let opened = page.call(TAB, open(dir.path())).await;
    assert_eq!(opened, Ok(Answer::ClientId(platform.opened().client_id())));
}

// ---------------------------------------------------------------------------------------------
// The tabs

/// Whether `room_id` is open, as a status that another tab asks for tells.
async fn is_open(page: &mut Page, room_id: &RoomId) -> bool {
    let status = page.call(99, on_room(room_id, RoomCall::Status)).await;
    status.is_ok()
}

#[tokio::test]
async fn each_reply_goes_to_its_tab_and_a_tab_that_left_closes_only_the_rooms_no_other_opened() {
    let server = TestServer::new();
    let [a, b, c] = [
        notes_in(&server, "room-a").await,
        notes_in(&server, "room-b").await,
        notes_in(&server, "room-c").await,
    ];
    let dir = tempdir().unwrap();
    let (mut page, _, _) = opened(&server, dir.path()).await;
    let (one, two, three) = (1, 2, 3);
    for (tab, room_id) in [(one, &a), (one, &b), (two, &b), (two, &c)] {
        open_room(&mut page, tab, room_id).await;
    }
    // A read of each tab, sent together: each reply goes to the tab of its command.
    let read = |room_id| on_notes(room_id, TableCall::Get(key(1, "bob").into()));
    let ids = [page.send(one, read(&b)), page.send(two, read(&b))];
    for _ in 0..2 {
        let reply = page.next().await;
        let tab = if reply.id == ids[0] { one } else { two };
        assert_eq!(reply.tab, tab, "{reply:?}");
        assert_eq!(reply.result, Ok(Answer::Row(Some(note(1, "bob", "Hello")))));
    }

    // The first tab leaves: the room only it opened closes, and the one the second opened too
    // stays open, as do the second tab's.
    assert_eq!(page.call(one, Request::Left).await, Ok(Answer::Done));
    assert!(!is_open(&mut page, &a).await);
    assert!(is_open(&mut page, &b).await);
    assert!(is_open(&mut page, &c).await);
    assert_eq!(
        page.call(two, read(&b)).await,
        Ok(Answer::Row(Some(note(1, "bob", "Hello"))))
    );
    // A tab that never opened a room leaves: nothing closes.
    assert_eq!(page.call(three, Request::Left).await, Ok(Answer::Done));
    assert!(is_open(&mut page, &b).await);
    // The second leaves: its rooms close.
    assert_eq!(page.call(two, Request::Left).await, Ok(Answer::Done));
    assert!(!is_open(&mut page, &b).await);
    assert!(!is_open(&mut page, &c).await);

    // A room of two tabs: the close of one leaves it open for the other, which reads it, and the
    // close of the other closes it; that of a tab that does not hold it is `RoomClosed`, and
    // closes nothing.
    for tab in [one, two] {
        assert_eq!(
            page.call(tab, on_room(&a, RoomCall::Open)).await,
            Ok(Answer::Done)
        );
    }
    let close = || on_room(&a, RoomCall::Close);
    assert_eq!(page.call(one, close()).await, Ok(Answer::Done));
    assert!(is_open(&mut page, &a).await);
    let read_a = page.call(two, read(&a)).await;
    assert_eq!(read_a, Ok(Answer::Row(Some(note(1, "bob", "Hello")))));
    for tab in [one, three] {
        let closed = page.call(tab, close()).await;
        assert_eq!(closed, Err(ClientError::RoomClosed(a.clone())));
        assert!(is_open(&mut page, &a).await);
    }
    assert_eq!(page.call(two, close()).await, Ok(Answer::Done));
    assert!(!is_open(&mut page, &a).await);

    // A room that its only tab closed, or that a tab discarded, and another opened again, is
    // only of the one that opened it again: it closes once that one leaves, whichever leaves
    // first.
    for ended in [RoomCall::Close, RoomCall::Discard] {
        for first in [one, two] {
            let calls = [(one, RoomCall::Open), (one, ended), (two, RoomCall::Open)];
            for (tab, call) in calls {
                assert_eq!(page.call(tab, on_room(&a, call)).await, Ok(Answer::Done));
            }
            assert_eq!(page.call(first, Request::Left).await, Ok(Answer::Done));
            let open = is_open(&mut page, &a).await;
            assert_eq!(open, first == one, "{ended:?}, {first} left first");
            let second = one + two - first;
            assert_eq!(page.call(second, Request::Left).await, Ok(Answer::Done));
            assert!(
                !is_open(&mut page, &a).await,
                "{ended:?}, {first} left first"
            );
        }
    }
}

#[tokio::test]
async fn a_shutdown_before_the_open_is_done_and_no_open_follows_it() {
    let server = TestServer::new();
    let dir = tempdir().unwrap();
    let platform = TestPlatform::new(&server.transport());
    let mut page = Page::new(&platform);
    assert_eq!(page.call(TAB, Request::Shutdown).await, Ok(Answer::Done));
    let refused = ClientError::Config("the client opens once".to_string());
    assert_eq!(page.call(TAB, open(dir.path())).await, Err(refused));
    assert!(platform.opened.lock().unwrap().is_none());
}

/// Opens `room_id` from `tab`, and moves the head of its replica past the cursor that the server
/// took with a write, so that closing the room sends the last acknowledgement of its worker.
async fn written(page: &mut Page, tab: u64, room_id: &RoomId) {
    open_room(page, tab, room_id).await;
    let note = TableCall::Insert(new_note(2, "World").into());
    let written = page.call(tab, on_notes(room_id, note)).await;
    assert_eq!(written, Ok(Answer::Key(key(2, "ana"))));
}

#[tokio::test]
async fn a_shutdown_replies_once_the_client_shut_down() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let (mut page, platform, transport) = opened(&server, dir.path()).await;
    written(&mut page, TAB, &room_id).await;
    // The last acknowledgement of the worker, which the shutdown waits for, is held.
    let mut held = transport.hold_next_reply(ClientMessageKind::Ack);
    let shutdown = page.send(TAB, Request::Shutdown);
    held.replied().await;
    assert!(page.quiet().await);
    held.release();
    assert_eq!(page.reply(shutdown).await.result, Ok(Answer::Done));
    let room = platform.opened().room(room_id.clone()).await;
    assert_eq!(room.unwrap_err(), ClientError::RoomClosed(room_id.clone()));
}

/// Tab 1, which opened `room_id`, leaves while tab 2 opens it: once the close of tab 1 ends, the
/// open of tab 2, dispatched after it, opens the room, which stays open.
async fn left_while_another_tab_opens(
    page: &mut Page,
    transport: &TestTransport,
    room_id: &RoomId,
) {
    written(page, 1, room_id).await;
    // The close of tab 1 waits for the last acknowledgement of the worker, which is held.
    let mut held = transport.hold_next_reply(ClientMessageKind::Ack);
    let left = page.send(1, Request::Left);
    held.replied().await;
    let opening = page.send(2, on_room(room_id, RoomCall::Open));
    // The open waits for the close.
    assert!(page.quiet().await);
    held.release();
    assert_eq!(page.reply(left).await.result, Ok(Answer::Done));
    assert_eq!(page.reply(opening).await.result, Ok(Answer::Done));
    let read = page
        .call(2, on_notes(room_id, TableCall::Get(key(2, "ana").into())))
        .await;
    assert_eq!(read, Ok(Answer::Row(Some(note(2, "ana", "World")))));
    assert!(is_open(page, room_id).await);
}

#[tokio::test]
async fn a_tab_that_left_does_not_close_a_room_that_another_tab_opens_after_it() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let (mut page, _, transport) = opened(&server, dir.path()).await;
    left_while_another_tab_opens(&mut page, &transport, &room_id).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tab_that_left_does_not_close_a_room_that_another_tab_opens_after_it_with_threads() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let (mut page, _, transport) = opened(&server, dir.path()).await;
    left_while_another_tab_opens(&mut page, &transport, &room_id).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_calls_that_open_close_or_discard_a_room_run_in_the_order_they_were_dispatched() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let (mut page, _, _) = opened(&server, dir.path()).await;
    for ended in [RoomCall::Close, RoomCall::Discard] {
        for _ in 0..10 {
            // An open and a close or a discard sent together: the room ends closed, and the
            // tab does not hold it, so the tab that opens it next holds it alone.
            let ids = [
                page.send(1, on_room(&room_id, RoomCall::Open)),
                page.send(1, on_room(&room_id, ended)),
            ];
            for id in ids {
                assert_eq!(page.reply(id).await.result, Ok(Answer::Done), "{ended:?}");
            }
            assert!(!is_open(&mut page, &room_id).await, "{ended:?}");
            let opened = page.call(2, on_room(&room_id, RoomCall::Open)).await;
            assert_eq!(opened, Ok(Answer::Done));
            assert_eq!(page.call(2, Request::Left).await, Ok(Answer::Done));
            assert!(!is_open(&mut page, &room_id).await, "{ended:?}");
            // An open of two tabs and a close or a discard of the first, sent together: a close
            // leaves the room open, of the second, which closes it, and a discard closes it for
            // both, and tells the second.
            let ids = [
                page.send(1, on_room(&room_id, RoomCall::Open)),
                page.send(2, on_room(&room_id, RoomCall::Open)),
                page.send(1, on_room(&room_id, ended)),
            ];
            for id in ids {
                assert_eq!(page.reply(id).await.result, Ok(Answer::Done), "{ended:?}");
            }
            let open = is_open(&mut page, &room_id).await;
            assert_eq!(open, ended == RoomCall::Close, "{ended:?}");
            if open {
                let closed = page.call(2, on_room(&room_id, RoomCall::Close)).await;
                assert_eq!(closed, Ok(Answer::Done));
                assert!(!is_open(&mut page, &room_id).await);
            } else {
                let released = Notice::Released {
                    tab: 2,
                    room_id: room_id.clone(),
                };
                assert_eq!(page.notice().await, released);
            }
            // An open and the notice that its tab left, sent together: the room opens, and
            // then closes.
            let ids = [
                page.send(1, on_room(&room_id, RoomCall::Open)),
                page.send(1, Request::Left),
            ];
            for id in ids {
                assert_eq!(page.reply(id).await.result, Ok(Answer::Done), "{ended:?}");
            }
            assert!(!is_open(&mut page, &room_id).await, "{ended:?}");
        }
    }
}

/// A discard tells each other tab that held the room, and not the tab that discarded it nor one
/// that did not hold it, before the replies to the calls of the room dispatched after it.
#[tokio::test]
async fn a_discard_tells_each_other_tab_of_the_room_before_the_replies_to_the_next_calls_of_it() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let (mut page, _, _) = opened(&server, dir.path()).await;
    for tab in [1, 2, 3, 4] {
        open_room(&mut page, tab, &room_id).await;
    }
    // Tab 4 closed it, and tab 5 never opened it.
    let closed = page.call(4, on_room(&room_id, RoomCall::Close)).await;
    assert_eq!(closed, Ok(Answer::Done));
    // Tab 1 discards it; right after, tab 4 closes it, and tab 5 opens it.
    let ids = [
        page.send(1, on_room(&room_id, RoomCall::Discard)),
        page.send(4, on_room(&room_id, RoomCall::Close)),
        page.send(5, on_room(&room_id, RoomCall::Open)),
    ];
    let not_held = Err(ClientError::RoomClosed(room_id.clone()));
    for (id, result) in ids
        .into_iter()
        .zip([Ok(Answer::Done), not_held, Ok(Answer::Done)])
    {
        assert_eq!(page.reply(id).await.result, result);
    }
    let released = |tab| Notice::Released {
        tab,
        room_id: room_id.clone(),
    };
    let mut notices = vec![page.notice().await, page.notice().await];
    notices.sort_by_key(|notice| match notice {
        Notice::Released { tab, .. } => *tab,
        notice => panic!("{notice:?}"),
    });
    assert_eq!(notices, [released(2), released(3)]);
    assert!(page.no_notice().await);
    for tab in [2, 3] {
        for id in ids {
            assert!(page.logged_notice(&released(tab)) < page.logged_reply(id));
        }
    }
    // The room is of tab 5 alone: the close of each other tab is `RoomClosed`, and its own closes
    // it.
    for tab in [1, 2, 3, 4] {
        let closed = page.call(tab, on_room(&room_id, RoomCall::Close)).await;
        assert_eq!(closed, Err(ClientError::RoomClosed(room_id.clone())));
    }
    assert!(is_open(&mut page, &room_id).await);
    let closed = page.call(5, on_room(&room_id, RoomCall::Close)).await;
    assert_eq!(closed, Ok(Answer::Done));
    assert!(!is_open(&mut page, &room_id).await);
}

/// A discard that fails tells each other tab before its reply, as one that does not, and leaves
/// the room out of the client, as the facade leaves it, and of no tab.
#[tokio::test]
async fn a_discard_that_fails_tells_each_other_tab_and_leaves_the_room_of_no_tab() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let (mut page, platform, _) = opened(&server, dir.path()).await;
    for tab in [1, 2, 3] {
        open_room(&mut page, tab, &room_id).await;
    }
    let error = std::io::Error::other("Injected");
    platform
        .engine()
        .fail_next("delete_room", StorageError::Io(error));
    let discarding = page.send(1, on_room(&room_id, RoomCall::Discard));
    let discarded = page.reply(discarding).await.result;
    let failed = matches!(discarded, Err(ClientError::Storage(_)));
    assert!(failed, "{discarded:?}");
    let released = |tab| Notice::Released {
        tab,
        room_id: room_id.clone(),
    };
    let mut notices = vec![page.notice().await, page.notice().await];
    notices.sort_by_key(|notice| match notice {
        Notice::Released { tab, .. } => *tab,
        notice => panic!("{notice:?}"),
    });
    assert_eq!(notices, [released(2), released(3)]);
    for tab in [2, 3] {
        assert!(page.logged_notice(&released(tab)) < page.logged_reply(discarding));
    }
    assert!(!is_open(&mut page, &room_id).await);
    let not_held = Err(ClientError::RoomClosed(room_id.clone()));
    for tab in [1, 2, 3] {
        let closed = page.call(tab, on_room(&room_id, RoomCall::Close)).await;
        assert_eq!(closed, not_held, "{tab}");
    }
    assert!(page.no_notice().await);
}

/// The status of `room_id`, as another tab asks for it.
async fn status_of(page: &mut Page, room_id: &RoomId) -> RoomStatus {
    match page.call(99, on_room(room_id, RoomCall::Status)).await {
        Ok(Answer::Status(status)) => status,
        result => panic!("{result:?}"),
    }
}

#[tokio::test]
async fn an_open_that_failed_does_not_count_its_tab() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let (mut page, _, transport) = opened(&server, dir.path()).await;
    // Without the network, a room without metadata does not open.
    transport.offline();
    let failed = page.call(1, on_room(&room_id, RoomCall::Open)).await;
    assert!(matches!(failed, Err(ClientError::Network(_))), "{failed:?}");
    transport.online();
    let opened = page.call(2, on_room(&room_id, RoomCall::Open)).await;
    assert_eq!(opened, Ok(Answer::Done));
    // The room is only of the tab whose open opened it.
    assert_eq!(page.call(2, Request::Left).await, Ok(Answer::Done));
    assert!(!is_open(&mut page, &room_id).await);
}

#[tokio::test]
async fn a_slow_open_does_not_hold_back_the_calls_of_other_rooms_through_a_tab_that_left() {
    let server = TestServer::new();
    let slow = notes_in(&server, "room-x").await;
    let mut others = Vec::new();
    for room in 0..8 {
        others.push(notes_in(&server, &format!("room-{room}")).await);
    }
    let dir = tempdir().unwrap();
    let (mut page, _, transport) = opened(&server, dir.path()).await;
    for room_id in &others {
        open_room(&mut page, 1, room_id).await;
    }
    // The open of a room by tab 3 waits for its registration, whose reply is held.
    let mut held = transport.hold_next_reply(ClientMessageKind::RegisterClient);
    let opening = page.send(3, on_room(&slow, RoomCall::Open));
    held.replied().await;
    // Tab 9, which opened nothing, leaves, and tab 4 opens and closes the other rooms: none of
    // them waits for the slow open.
    let left = page.send(9, Request::Left);
    let mut calls = Vec::new();
    for room_id in &others {
        calls.push(page.send(4, on_room(room_id, RoomCall::Open)));
        calls.push(page.send(4, on_room(room_id, RoomCall::Close)));
    }
    // Each replies while the slow open is still held, and the notice waits for it.
    for id in calls {
        assert_eq!(page.reply(id).await.result, Ok(Answer::Done), "{id}");
    }
    assert!(!page.has_replied(left));
    held.release();
    assert_eq!(page.reply(opening).await.result, Ok(Answer::Done));
    assert_eq!(page.reply(left).await.result, Ok(Answer::Done));
    assert!(is_open(&mut page, &slow).await);
}

#[tokio::test]
async fn a_tab_that_left_releases_each_of_its_rooms_without_waiting_for_a_slow_one() {
    let server = TestServer::new();
    let slow = notes_in(&server, "room-x").await;
    let mut others = Vec::new();
    for room in 0..8 {
        others.push(notes_in(&server, &format!("room-{room}")).await);
    }
    let dir = tempdir().unwrap();
    let (mut page, _, transport) = opened(&server, dir.path()).await;
    // In some order of the rooms, the slow one comes before the others: a few rounds reach one.
    for round in 0..5 {
        for room_id in &others {
            open_room(&mut page, 1, room_id).await;
        }
        // Tab 1 opens one more room, whose registration waits, and leaves.
        let mut held = transport.hold_next_reply(ClientMessageKind::RegisterClient);
        let opening = page.send(1, on_room(&slow, RoomCall::Open));
        held.replied().await;
        let left = page.send(1, Request::Left);
        // Its other rooms close without waiting for the slow one: tab 2 opens them again.
        let opens = Vec::from_iter(others.iter().map(|room_id| {
            let open = on_room(room_id, RoomCall::Open);
            page.send(2, open)
        }));
        // Each replies while the slow open is still held, and the notice waits for it.
        for id in opens {
            let reply = page.reply(id).await;
            assert_eq!(reply.result, Ok(Answer::Done), "round {round}: {id}");
        }
        assert!(!page.has_replied(left), "round {round}");
        held.release();
        assert_eq!(page.reply(opening).await.result, Ok(Answer::Done));
        assert_eq!(page.reply(left).await.result, Ok(Answer::Done));
        // The slow room closed with the notice, and the others are of tab 2.
        assert!(!is_open(&mut page, &slow).await, "round {round}");
        assert_eq!(page.call(2, Request::Left).await, Ok(Answer::Done));
        for room_id in &others {
            assert!(
                !is_open(&mut page, room_id).await,
                "round {round}: {room_id}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_tabs_that_leave_together_leave_their_rooms_to_the_tab_that_opens_them_next() {
    let server = TestServer::new();
    let mut rooms = Vec::new();
    for room in 0..40 {
        rooms.push(notes_in(&server, &format!("many-{room}")).await);
    }
    let dir = tempdir().unwrap();
    let (mut page, _, _) = opened(&server, dir.path()).await;
    for (index, room_id) in rooms.iter().enumerate() {
        let tab = 1 + index as u64 % 2;
        let opened = page.call(tab, on_room(room_id, RoomCall::Open)).await;
        assert_eq!(opened, Ok(Answer::Done));
    }
    // Both tabs leave, and a third tab opens and reads every room, all sent together.
    let mut ids = vec![page.send(1, Request::Left), page.send(2, Request::Left)];
    for room_id in &rooms {
        ids.push(page.send(3, on_room(room_id, RoomCall::Open)));
        ids.push(page.send(5, on_notes(room_id, TableCall::Get(key(1, "bob").into()))));
    }
    for id in ids {
        let reply = page.reply(id).await;
        let closed = matches!(reply.result, Err(ClientError::RoomClosed(_)));
        assert!(reply.result.is_ok() || closed, "{reply:?}");
    }
    // Every room is of the third tab, alone.
    for room_id in &rooms {
        assert!(is_open(&mut page, room_id).await, "{room_id}");
    }
    assert_eq!(page.call(3, Request::Left).await, Ok(Answer::Done));
    for room_id in &rooms {
        assert!(!is_open(&mut page, room_id).await, "{room_id}");
    }
}

#[tokio::test]
async fn a_tab_that_left_closes_its_room_before_an_open_sent_right_after_it() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let (mut page, _, transport) = opened(&server, dir.path()).await;
    written(&mut page, 1, &room_id).await;
    let registered = transport.registrations().len();
    // The close of tab 1 waits for the last acknowledgement of the worker, which is held. The
    // notice and the open of tab 2 are sent together, without an `.await` between them.
    let mut held = transport.hold_next_reply(ClientMessageKind::Ack);
    let left = page.send(1, Request::Left);
    let opening = page.send(2, on_room(&room_id, RoomCall::Open));
    let closing = tokio::time::timeout(Duration::from_secs(5), held.replied()).await;
    assert!(closing.is_ok(), "the notice did not close the room");
    assert!(page.quiet().await);
    held.release();
    assert_eq!(page.reply(left).await.result, Ok(Answer::Done));
    assert_eq!(page.reply(opening).await.result, Ok(Answer::Done));
    // The open came after the close: it opened the room again, which is of tab 2 alone.
    assert_eq!(transport.registrations().len(), registered + 1);
    assert!(is_open(&mut page, &room_id).await);
    assert_eq!(page.call(2, Request::Left).await, Ok(Answer::Done));
    assert!(!is_open(&mut page, &room_id).await);
}

#[tokio::test]
async fn a_tab_that_left_closes_a_room_that_an_open_of_its_own_still_in_flight_opens() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let (mut page, _, transport) = opened(&server, dir.path()).await;
    // A room that no tab opened yet, whose registration waits.
    let mut held = transport.hold_next_reply(ClientMessageKind::RegisterClient);
    let opening = page.send(1, on_room(&room_id, RoomCall::Open));
    held.replied().await;
    let left = page.send(1, Request::Left);
    assert!(page.quiet().await);
    held.release();
    assert_eq!(page.reply(opening).await.result, Ok(Answer::Done));
    assert_eq!(page.reply(left).await.result, Ok(Answer::Done));
    assert!(!is_open(&mut page, &room_id).await);
}

#[tokio::test]
async fn the_reads_writes_and_other_calls_of_a_room_do_not_wait_for_its_close() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let (mut page, _, transport) = opened(&server, dir.path()).await;
    written(&mut page, 1, &room_id).await;
    // The close waits for the last acknowledgement of the worker, which is held.
    let mut held = transport.hold_next_reply(ClientMessageKind::Ack);
    let close = page.send(1, on_room(&room_id, RoomCall::Close));
    held.replied().await;
    let notes = |call| on_notes(&room_id, call);
    let calls = [
        page.send(2, notes(TableCall::Get(key(1, "bob").into()))),
        page.send(2, notes(TableCall::Scan(Scan::new().into()))),
        page.send(2, notes(TableCall::Insert(new_note(3, "Again").into()))),
        page.send(2, on_room(&room_id, RoomCall::Status)),
        page.send(
            2,
            on_room(&room_id, RoomCall::SetFreshness(Freshness::Manual)),
        ),
    ];
    // Each replies while the close is still held.
    for id in calls {
        let reply = page.reply(id).await;
        assert!(reply.result.is_ok(), "{reply:?}");
    }
    assert!(!page.has_replied(close));
    held.release();
    assert_eq!(page.reply(close).await.result, Ok(Answer::Done));
}

#[tokio::test]
async fn a_tab_that_left_closes_its_rooms_and_does_not_discard_them() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let (mut page, _, transport) = opened(&server, dir.path()).await;
    written(&mut page, 1, &room_id).await;
    let before = status_of(&mut page, &room_id).await;
    assert_eq!(page.call(1, Request::Left).await, Ok(Answer::Done));
    assert!(!is_open(&mut page, &room_id).await);
    // Without the network, the room opens again from its metadata, with its rows and its
    // epoch: a discard would have lost them.
    transport.offline();
    let opened = page.call(2, on_room(&room_id, RoomCall::Open)).await;
    assert_eq!(opened, Ok(Answer::Done));
    let rows = page
        .call(2, on_notes(&room_id, TableCall::Scan(Scan::new().into())))
        .await;
    let notes = vec![note(1, "bob", "Hello"), note(2, "ana", "World")];
    assert_eq!(rows, Ok(Answer::Rows(notes)));
    assert_eq!(status_of(&mut page, &room_id).await.epoch, before.epoch);
}

#[tokio::test]
async fn a_tab_that_left_reports_a_close_that_failed_and_closes_the_others() {
    let server = TestServer::new();
    let [a, b, c] = [
        notes_in(&server, "room-a").await,
        notes_in(&server, "room-b").await,
        notes_in(&server, "room-c").await,
    ];
    let dir = tempdir().unwrap();
    let (mut page, platform, _) = opened(&server, dir.path()).await;
    for room_id in [&a, &b, &c] {
        open_room(&mut page, 1, room_id).await;
    }
    // A room that the client closed by another way does not fail the close.
    platform.opened().discard_room(c.clone()).await.unwrap();
    // A close fails: the tab reports it, and the others close all the same.
    let error = std::io::Error::other("Injected");
    platform
        .engine()
        .fail_next("close_room", StorageError::Io(error));
    let left = page.call(1, Request::Left).await;
    assert!(matches!(left, Err(ClientError::Storage(_))), "{left:?}");
    for room_id in [&a, &b, &c] {
        assert!(!is_open(&mut page, room_id).await, "{room_id}");
    }
    // Without a failed close, the tab that leaves gets `Done`, also with a room that the client
    // closed by another way.
    for room_id in [&a, &b] {
        open_room(&mut page, 1, room_id).await;
    }
    platform.opened().discard_room(b.clone()).await.unwrap();
    assert_eq!(page.call(1, Request::Left).await, Ok(Answer::Done));
    assert!(!is_open(&mut page, &a).await);
}

/// A platform whose first open panics.
#[derive(Clone)]
struct PanicsOnce {
    inner: TestPlatform,
    panicked: Arc<std::sync::atomic::AtomicBool>,
}

#[async_trait]
impl Platform for PanicsOnce {
    async fn open(
        &self,
        config: DispatchConfig,
        tokens: PageTokens,
        cut: Cut,
        granted: Granted,
    ) -> Result<ZemdbClient, ClientError> {
        if !self
            .panicked
            .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            panic!("The platform panics");
        }
        self.inner.open(config, tokens, cut, granted).await
    }
}

#[tokio::test]
async fn a_command_that_panics_has_no_reply_and_the_dispatcher_goes_on() {
    let server = TestServer::new();
    let dir = tempdir().unwrap();
    let inner = TestPlatform::new(&server.transport());
    let platform = PanicsOnce {
        inner: inner.clone(),
        panicked: Arc::default(),
    };
    let (sender, mut replies) = mpsc::unbounded_channel();
    let publish = move |message| {
        if let Message::Reply(reply) = message {
            drop(sender.send(reply));
        }
    };
    let dispatcher = Dispatcher::new(platform, publish);
    let command = |id| Command {
        tab: TAB,
        id,
        request: open(dir.path()),
    };
    dispatcher.dispatch(command(1));
    let reply = tokio::time::timeout(Duration::from_millis(300), replies.recv()).await;
    assert!(reply.is_err(), "{reply:?}");
    // The open that panicked let the client be opened again.
    dispatcher.dispatch(command(2));
    let reply = tokio::time::timeout(Duration::from_secs(30), replies.recv()).await;
    let reply = reply.unwrap().unwrap();
    assert_eq!(reply.id, 2);
    assert_eq!(
        reply.result,
        Ok(Answer::ClientId(inner.opened().client_id()))
    );
}

// ---------------------------------------------------------------------------------------------
// The subscriptions

fn watch(room_id: &RoomId, what: Watch) -> Request {
    Request::Watch(notes_of(room_id), what)
}

/// The id of the subscription that `result`, the reply to a `Watch`, gives.
fn subscription(result: Result<Answer, ClientError>) -> u64 {
    match result {
        Ok(Answer::Subscription(subscription)) => subscription,
        result => panic!("{result:?}"),
    }
}

/// Subscribes `tab` to `what` of the notes of `room_id`, and gives the id of the subscription.
async fn subscribe(page: &mut Page, tab: u64, room_id: &RoomId, what: Watch) -> u64 {
    subscription(page.call(tab, watch(room_id, what)).await)
}

/// The notice of `value`, of `subscription` of `tab`.
fn value_of(tab: u64, subscription: u64, value: Answer) -> Notice {
    Notice::Value {
        tab,
        subscription,
        value: Ok(value),
    }
}

fn ended(tab: u64, subscription: u64) -> Notice {
    Notice::Ended { tab, subscription }
}

async fn confirm(page: &mut Page, tab: u64, subscription: u64) {
    let confirmed = page.call(tab, Request::Confirm(subscription)).await;
    assert_eq!(confirmed, Ok(Answer::Done));
}

async fn unwatch(page: &mut Page, tab: u64, subscription: u64) {
    let unwatched = page.call(tab, Request::Unwatch(subscription)).await;
    assert_eq!(unwatched, Ok(Answer::Done));
}

/// Inserts the note `number` of ana, with `text`, from `tab`, and gives it as a read gives it.
async fn insert(page: &mut Page, tab: u64, room_id: &RoomId, number: i64, text: &str) -> Row {
    let row = TableCall::Insert(new_note(number, text).into());
    let written = page.call(tab, on_notes(room_id, row)).await;
    assert_eq!(written, Ok(Answer::Key(key(number, "ana"))));
    note(number, "ana", text)
}

/// How many subscriptions `room_id` has, as its status tells.
async fn watches(page: &mut Page, room_id: &RoomId) -> usize {
    status_of(page, room_id).await.watches
}

#[tokio::test]
async fn a_subscription_has_one_value_in_flight_until_its_tab_confirms_it_and_then_the_last() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let (mut page, _, _) = opened(&server, dir.path()).await;
    open_room(&mut page, TAB, &room_id).await;
    let bob = note(1, "bob", "Hello");
    // Its reply comes first, and then its first value: the current one.
    let id = page.send(TAB, watch(&room_id, Watch::Rows(Scan::new().into())));
    let all = subscription(page.reply(id).await.result);
    let first = value_of(TAB, all, Answer::Rows(vec![bob.clone()]));
    assert_eq!(page.notice().await, first);
    assert!(page.logged_reply(id) < page.logged_notice(&first));

    // Many changes without a confirmation: no value comes, and its stream keeps the last one,
    // which comes once the value in flight is confirmed.
    let mut rows = vec![bob.clone()];
    for number in 2..=6 {
        rows.push(insert(&mut page, TAB, &room_id, number, &format!("Note {number}")).await);
    }
    assert!(page.no_notice().await);
    assert_eq!(watches(&mut page, &room_id).await, 1);
    confirm(&mut page, TAB, all).await;
    let last = value_of(TAB, all, Answer::Rows(rows.clone()));
    assert_eq!(page.notice().await, last);
    // Confirmed with nothing changed, nothing comes; the next change comes once confirmed.
    confirm(&mut page, TAB, all).await;
    assert!(page.no_notice().await);
    rows.push(insert(&mut page, TAB, &room_id, 7, "Note 7").await);
    let last = value_of(TAB, all, Answer::Rows(rows.clone()));
    assert_eq!(page.notice().await, last);

    // `Unwatch` ends it, with its value in flight: nothing of it comes afterwards, and the room
    // has no subscription.
    unwatch(&mut page, TAB, all).await;
    assert_eq!(watches(&mut page, &room_id).await, 0);
    confirm(&mut page, TAB, all).await;
    insert(&mut page, TAB, &room_id, 8, "Note 8").await;
    assert!(page.no_notice().await);
    unwatch(&mut page, TAB, all).await;

    // The close of its room ends a subscription at once, and one with its value in flight once
    // it is confirmed; then it changes nothing.
    let watch_bob = Watch::Row(key(1, "bob").into());
    let one = subscribe(&mut page, TAB, &room_id, watch_bob).await;
    let value = value_of(TAB, one, Answer::Row(Some(bob.clone())));
    assert_eq!(page.notice().await, value);
    confirm(&mut page, TAB, one).await;
    let two = subscribe(
        &mut page,
        TAB,
        &room_id,
        Watch::Rows(Scan::new().limit(1).into()),
    )
    .await;
    let value = value_of(TAB, two, Answer::Rows(vec![bob.clone()]));
    assert_eq!(page.notice().await, value);
    let closed = page.call(TAB, on_room(&room_id, RoomCall::Close)).await;
    assert_eq!(closed, Ok(Answer::Done));
    assert_eq!(page.notice().await, ended(TAB, one));
    assert!(page.no_notice().await);
    confirm(&mut page, TAB, two).await;
    assert_eq!(page.notice().await, ended(TAB, two));
    confirm(&mut page, TAB, two).await;
    unwatch(&mut page, TAB, two).await;
    assert!(page.no_notice().await);
    // Opened again, the room has none.
    open_room(&mut page, TAB, &room_id).await;
    assert_eq!(watches(&mut page, &room_id).await, 0);
}

#[tokio::test]
async fn a_confirmation_without_a_value_in_flight_is_not_kept_for_the_next_value() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let (mut page, _, _) = opened(&server, dir.path()).await;
    open_room(&mut page, TAB, &room_id).await;
    let all = subscribe(&mut page, TAB, &room_id, Watch::Rows(Scan::new().into())).await;
    let bob = note(1, "bob", "Hello");
    let first = value_of(TAB, all, Answer::Rows(vec![bob.clone()]));
    assert_eq!(page.notice().await, first);
    // Two confirmations: the second finds no value in flight.
    confirm(&mut page, TAB, all).await;
    confirm(&mut page, TAB, all).await;
    let world = insert(&mut page, TAB, &room_id, 2, "World").await;
    let next = value_of(TAB, all, Answer::Rows(vec![bob, world]));
    assert_eq!(page.notice().await, next);
    // That value waits for its own confirmation.
    insert(&mut page, TAB, &room_id, 3, "Again").await;
    assert!(page.no_notice().await);
}

#[tokio::test]
async fn an_unwatch_or_a_left_ends_a_subscription_without_a_value_in_flight() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let (mut page, _, _) = opened(&server, dir.path()).await;
    open_room(&mut page, TAB, &room_id).await;
    // Subscriptions of tabs 1 and 2, whose first values were confirmed: they wait for a change.
    let bob = Answer::Rows(vec![note(1, "bob", "Hello")]);
    let mut subscriptions = Vec::new();
    for tab in [1, 2] {
        let opened = page.call(tab, on_room(&room_id, RoomCall::Open)).await;
        assert_eq!(opened, Ok(Answer::Done));
        let subscription =
            subscribe(&mut page, tab, &room_id, Watch::Rows(Scan::new().into())).await;
        let value = value_of(tab, subscription, bob.clone());
        assert_eq!(page.notice().await, value);
        confirm(&mut page, tab, subscription).await;
        subscriptions.push(subscription);
    }
    assert_eq!(watches(&mut page, &room_id).await, 2);
    // With no change in the room, the `Unwatch` of tab 1 and the notice that tab 2 left end them.
    unwatch(&mut page, 1, subscriptions[0]).await;
    assert_eq!(page.call(2, Request::Left).await, Ok(Answer::Done));
    assert_eq!(watches(&mut page, &room_id).await, 0);
    assert!(page.no_notice().await);
}

#[tokio::test]
async fn a_tab_that_leaves_during_the_shutdown_does_not_wait_for_its_close() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let (mut page, platform, _) = opened(&server, dir.path()).await;
    open_room(&mut page, 1, &room_id).await;
    let all = subscribe(&mut page, 1, &room_id, Watch::Rows(Scan::new().into())).await;
    let bob = Answer::Rows(vec![note(1, "bob", "Hello")]);
    assert_eq!(page.notice().await, value_of(1, all, bob));
    // The shutdown closes the room, and its close in the storage engine is held.
    let mut closing = platform.engine().hold_next("close_room");
    let shutdown = page.send(TAB, Request::Shutdown);
    closing.replied().await;
    // The tab that holds the room leaves: the notice ends its subscription, and closes nothing,
    // so it does not wait for the close of the shutdown.
    assert_eq!(page.call(1, Request::Left).await, Ok(Answer::Done));
    assert!(!page.has_replied(shutdown));
    // Its subscription ended: confirmed now, its value in flight brings no end of its stream.
    confirm(&mut page, 1, all).await;
    closing.release();
    assert_eq!(page.reply(shutdown).await.result, Ok(Answer::Done));
    assert!(page.no_notice().await);
}

#[tokio::test]
async fn a_tab_that_left_during_the_shutdown_gets_no_request_of_a_token_of_it() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let transport = server.transport();
    let platform = TestPlatform::asking_the_page(&transport);
    let mut page = opened_with(&platform, dir.path()).await;
    let client_id = platform.opened().client_id();
    // Tab 1 opens the room, and tab 2 opens it too, with a token that expired, which becomes the
    // token of the room.
    for (tab, given) in [
        (1, token(&client_id, &room_id)),
        (2, expired(&client_id, &room_id)),
    ] {
        let opening = page.send(tab, on_room(&room_id, RoomCall::Open));
        let (asked_tab, request, _) = asked(&mut page, &client_id).await;
        assert_eq!(asked_tab, tab);
        answer(&mut page, tab, request, &given).await;
        assert_eq!(page.reply(opening).await.result, Ok(Answer::Done));
    }
    // Tab 2 writes, and the refusal of its commit for its token is held; the shutdown comes, with
    // its close of the room in the storage engine held; and tab 1 leaves.
    let mut refused = transport.hold_next_reply(ClientMessageKind::Commit);
    let late = TableCall::Insert(new_note(3, "Late").into());
    let writing = page.send(2, on_notes(&room_id, late));
    refused.replied().await;
    let mut closing = platform.engine().hold_next("close_room");
    let shutdown = page.send(TAB, Request::Shutdown);
    closing.replied().await;
    assert_eq!(page.call(1, Request::Left).await, Ok(Answer::Done));
    // The refusal comes: the renewal of the write goes to tab 2, which still holds the room, and
    // not to tab 1, which left.
    refused.release();
    let (asked_tab, request, _) = asked(&mut page, &client_id).await;
    assert_eq!(asked_tab, 2);
    let unanswered = page.call(2, Request::Token(request, None)).await;
    assert_eq!(unanswered, Ok(Answer::Done));
    closing.release();
    assert_eq!(page.reply(shutdown).await.result, Ok(Answer::Done));
    let written = page.reply(writing).await.result;
    assert!(written.is_err(), "{written:?}");
}

#[tokio::test]
async fn a_watch_gives_what_the_facade_gives_for_a_room_or_a_table_it_cannot_read() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let platform = TestPlatform::new(&server.transport());
    let mut page = Page::new(&platform);
    let all = || watch(&room_id, Watch::Rows(Scan::new().into()));
    let closed = Err(ClientError::RoomClosed(room_id.clone()));
    // Before the open, and in a room that is not open, `RoomClosed`.
    assert_eq!(page.call(TAB, all()).await, closed);
    let opened = page.call(TAB, open(dir.path())).await;
    assert!(matches!(opened, Ok(Answer::ClientId(_))), "{opened:?}");
    assert_eq!(page.call(TAB, all()).await, closed);
    open_room(&mut page, TAB, &room_id).await;
    // From a tab that does not hold the room, also open, `RoomClosed`.
    assert_eq!(page.call(2, all()).await, closed);
    // A table that the schema does not have is `InvalidOperation`, and a key that the schema
    // does not take is a read that fails: a value of the subscription.
    let nope = Table {
        room_id: room_id.clone(),
        name: "nope".to_string(),
    };
    let watched = page.call(TAB, Request::Watch(nope, Watch::Rows(Scan::new().into())));
    let watched = watched.await;
    assert!(
        matches!(watched, Err(ClientError::InvalidOperation(_))),
        "{watched:?}"
    );
    let mood = Key::new().with("mood", "glad");
    let wrong = subscribe(&mut page, TAB, &room_id, Watch::Row(mood.into())).await;
    let notice = page.notice().await;
    let Notice::Value {
        tab: TAB,
        subscription,
        value: Err(ClientError::InvalidOperation(_)),
    } = notice
    else {
        panic!("{notice:?}");
    };
    assert_eq!(subscription, wrong);
    assert_eq!(watches(&mut page, &room_id).await, 1);
}

/// A room of two tabs: the close of one leaves it open for the other, which goes on reading and
/// writing in it, and ends only the subscriptions of the first in that room, each with its end,
/// the one with its value in flight once it is confirmed; the close of a tab that does not hold it
/// is `RoomClosed`, and closes nothing; and the `Left` of its last tab closes it.
#[tokio::test]
async fn the_close_of_a_tab_ends_its_subscriptions_of_the_room_which_stays_open_for_the_others() {
    let server = TestServer::new();
    let [a, b] = [
        notes_in(&server, "room-a").await,
        notes_in(&server, "room-b").await,
    ];
    let dir = tempdir().unwrap();
    let (mut page, _, _) = opened(&server, dir.path()).await;
    for (tab, room_id) in [(1, &a), (2, &a), (1, &b)] {
        open_room(&mut page, tab, room_id).await;
    }
    let bob = note(1, "bob", "Hello");
    // Tab 1 watches A twice, once with its value confirmed and once with it in flight, and B
    // once; tab 2 watches A.
    let confirmed = subscribe(&mut page, 1, &a, Watch::Row(key(1, "bob").into())).await;
    let value = value_of(1, confirmed, Answer::Row(Some(bob.clone())));
    assert_eq!(page.notice().await, value);
    confirm(&mut page, 1, confirmed).await;
    let in_flight = subscribe(&mut page, 1, &a, Watch::Rows(Scan::new().into())).await;
    let value = value_of(1, in_flight, Answer::Rows(vec![bob.clone()]));
    assert_eq!(page.notice().await, value);
    let of_b = subscribe(&mut page, 1, &b, Watch::Rows(Scan::new().into())).await;
    let value = value_of(1, of_b, Answer::Rows(vec![bob.clone()]));
    assert_eq!(page.notice().await, value);
    confirm(&mut page, 1, of_b).await;
    let of_two = subscribe(&mut page, 2, &a, Watch::Rows(Scan::new().into())).await;
    let value = value_of(2, of_two, Answer::Rows(vec![bob.clone()]));
    assert_eq!(page.notice().await, value);
    confirm(&mut page, 2, of_two).await;
    assert_eq!(watches(&mut page, &a).await, 3);

    // Tab 1 closes A: its subscriptions of A end, the one with its value in flight once it is
    // confirmed, and A stays open, of tab 2.
    let closed = page.call(1, on_room(&a, RoomCall::Close)).await;
    assert_eq!(closed, Ok(Answer::Done));
    assert_eq!(page.notice().await, ended(1, confirmed));
    assert!(page.no_notice().await);
    confirm(&mut page, 1, in_flight).await;
    assert_eq!(page.notice().await, ended(1, in_flight));
    assert!(is_open(&mut page, &a).await);
    assert_eq!(watches(&mut page, &a).await, 1);
    // Tab 2 reads A and writes in it, and its subscription takes the change; that of tab 1 in B
    // goes on.
    let read = page.call(2, on_notes(&a, TableCall::Get(key(1, "bob").into())));
    assert_eq!(read.await, Ok(Answer::Row(Some(bob.clone()))));
    let world = insert(&mut page, 2, &a, 2, "World").await;
    let value = value_of(2, of_two, Answer::Rows(vec![bob.clone(), world]));
    assert_eq!(page.notice().await, value);
    let again = insert(&mut page, 1, &b, 3, "Again").await;
    let value = value_of(1, of_b, Answer::Rows(vec![bob.clone(), again]));
    assert_eq!(page.notice().await, value);
    assert!(page.no_notice().await);
    // Its close again, and that of a tab that never held A, are `RoomClosed`, and close nothing.
    for tab in [1, 3] {
        let closed = page.call(tab, on_room(&a, RoomCall::Close)).await;
        assert_eq!(closed, Err(ClientError::RoomClosed(a.clone())));
    }
    assert!(is_open(&mut page, &a).await);
    // The `Left` of tab 2, the last tab of A, closes it; B stays open, of tab 1.
    assert_eq!(page.call(2, Request::Left).await, Ok(Answer::Done));
    assert!(!is_open(&mut page, &a).await);
    assert!(is_open(&mut page, &b).await);
    assert!(page.no_notice().await);
}

/// A `Watch` of a tab that does not hold its room, because it never opened it, it closed it, or it
/// left, is `RoomClosed`, with no subscription: the status of the room counts none, and no value
/// comes.
#[tokio::test]
async fn a_watch_of_a_tab_that_does_not_hold_its_room_is_room_closed_without_a_subscription() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let (mut page, _, _) = opened(&server, dir.path()).await;
    for tab in [TAB, 1, 2] {
        open_room(&mut page, tab, &room_id).await;
    }
    let closed = page.call(1, on_room(&room_id, RoomCall::Close)).await;
    assert_eq!(closed, Ok(Answer::Done));
    assert_eq!(page.call(2, Request::Left).await, Ok(Answer::Done));
    // Tab 3 never opened it, tab 1 closed it, and tab 2 left.
    for tab in [3, 1, 2] {
        for what in [
            Watch::Rows(Scan::new().into()),
            Watch::Row(key(1, "bob").into()),
        ] {
            let watched = page.call(tab, watch(&room_id, what)).await;
            let closed = Err(ClientError::RoomClosed(room_id.clone()));
            assert_eq!(watched, closed, "{tab}");
        }
    }
    assert_eq!(watches(&mut page, &room_id).await, 0);
    assert!(page.no_notice().await);
    // The tab that holds it subscribes.
    let all = subscribe(&mut page, TAB, &room_id, Watch::Rows(Scan::new().into())).await;
    assert_eq!(subscription_of(&page.notice().await), all);
    assert_eq!(watches(&mut page, &room_id).await, 1);
}

/// A tab whose `Left` waits for the turn of its room, which it still holds meanwhile, neither
/// subscribes nor opens a room: its `Watch` and its open are `RoomClosed`, and once the `Left`
/// replied, nothing of the tab is left.
#[tokio::test(start_paused = true)]
async fn a_tab_whose_left_is_in_flight_neither_subscribes_nor_opens_a_room() {
    let server = TestServer::new();
    let [a, b] = [
        notes_in(&server, "room-a").await,
        notes_in(&server, "room-b").await,
    ];
    let dir = tempdir().unwrap();
    let (mut page, _, client_id) = asking(&server, dir.path()).await;
    for tab in [1, 2] {
        open_asking(&mut page, &client_id, tab, &a).await;
    }
    // Tab 2 opens A again, and holds the answer to its request: the turn of A stays taken. Tab 1
    // leaves meanwhile, and then subscribes to A and opens B.
    let opening = page.send(2, on_room(&a, RoomCall::Open));
    let (asked_tab, request, _) = asked(&mut page, &client_id).await;
    assert_eq!(asked_tab, 2);
    let left = page.send(1, Request::Left);
    let closed = |room_id: &RoomId| Err(ClientError::RoomClosed(room_id.clone()));
    let watched = page
        .call(1, watch(&a, Watch::Rows(Scan::new().into())))
        .await;
    assert_eq!(watched, closed(&a));
    assert_eq!(page.call(1, on_room(&b, RoomCall::Open)).await, closed(&b));
    assert!(!page.has_replied(left));
    answer(&mut page, 2, request, &token(&client_id, &a)).await;
    assert_eq!(page.reply(opening).await.result, Ok(Answer::Done));
    assert_eq!(page.reply(left).await.result, Ok(Answer::Done));
    assert_eq!(watches(&mut page, &a).await, 0);
    assert!(!is_open(&mut page, &b).await);
    assert!(page.no_notice().await);
}

#[tokio::test]
async fn a_shutdown_ends_the_subscriptions_with_their_streams() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let (mut page, _, _) = opened(&server, dir.path()).await;
    open_room(&mut page, TAB, &room_id).await;
    let bob = note(1, "bob", "Hello");
    let confirmed = subscribe(&mut page, TAB, &room_id, Watch::Row(key(1, "bob").into())).await;
    let value = value_of(TAB, confirmed, Answer::Row(Some(bob.clone())));
    assert_eq!(page.notice().await, value);
    confirm(&mut page, TAB, confirmed).await;
    let in_flight = subscribe(&mut page, TAB, &room_id, Watch::Rows(Scan::new().into())).await;
    let value = value_of(TAB, in_flight, Answer::Rows(vec![bob]));
    assert_eq!(page.notice().await, value);
    assert_eq!(page.call(TAB, Request::Shutdown).await, Ok(Answer::Done));
    assert_eq!(page.notice().await, ended(TAB, confirmed));
    assert!(page.no_notice().await);
    confirm(&mut page, TAB, in_flight).await;
    assert_eq!(page.notice().await, ended(TAB, in_flight));
    // Afterwards, a watch is `RoomClosed`.
    let watched = page
        .call(TAB, watch(&room_id, Watch::Rows(Scan::new().into())))
        .await;
    assert_eq!(watched, Err(ClientError::RoomClosed(room_id.clone())));
}

#[tokio::test]
async fn a_discard_on_request_ends_the_subscriptions_of_its_room() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let (mut page, _, _) = opened(&server, dir.path()).await;
    open_room(&mut page, TAB, &room_id).await;
    let bob = note(1, "bob", "Hello");
    let world = insert(&mut page, TAB, &room_id, 2, "World").await;
    let one = subscribe(&mut page, TAB, &room_id, Watch::Row(key(2, "ana").into())).await;
    let value = value_of(TAB, one, Answer::Row(Some(world.clone())));
    assert_eq!(page.notice().await, value);
    confirm(&mut page, TAB, one).await;
    let opened = page.call(2, on_room(&room_id, RoomCall::Open)).await;
    assert_eq!(opened, Ok(Answer::Done));
    let two = subscribe(&mut page, 2, &room_id, Watch::Rows(Scan::new().into())).await;
    let value = value_of(2, two, Answer::Rows(vec![bob.clone(), world]));
    assert_eq!(page.notice().await, value);
    // Another tab discards the room: each subscription ends, the one with its value in flight
    // once it is confirmed, and each tab that held the room is told.
    let discarded = page.call(3, on_room(&room_id, RoomCall::Discard)).await;
    assert_eq!(discarded, Ok(Answer::Done));
    let released = |tab| Notice::Released {
        tab,
        room_id: room_id.clone(),
    };
    let mut notices = Vec::new();
    while notices.len() < 3 {
        notices.push(page.notice().await);
    }
    for notice in [ended(TAB, one), released(TAB), released(2)] {
        assert!(notices.contains(&notice), "{notices:?}");
    }
    assert!(page.no_notice().await);
    confirm(&mut page, 2, two).await;
    assert_eq!(page.notice().await, ended(2, two));
    // Opened again, as new, the room has none, and a new one reads the replica of the server.
    open_room(&mut page, TAB, &room_id).await;
    assert_eq!(watches(&mut page, &room_id).await, 0);
    let three = subscribe(&mut page, TAB, &room_id, Watch::Rows(Scan::new().into())).await;
    let rows = vec![bob, note(2, "ana", "World")];
    assert_eq!(
        page.notice().await,
        value_of(TAB, three, Answer::Rows(rows))
    );
}

/// The subscription of `notice`, a value.
fn subscription_of(notice: &Notice) -> u64 {
    match notice {
        Notice::Value { subscription, .. } => *subscription,
        notice => panic!("{notice:?}"),
    }
}

#[tokio::test]
async fn each_value_goes_to_the_tab_of_its_subscription_and_a_tab_that_left_ends_only_its_own() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let (mut page, _, _) = opened(&server, dir.path()).await;
    let (one, two, three) = (1, 2, 3);
    for tab in [one, two, three] {
        open_room(&mut page, tab, &room_id).await;
    }
    // Tabs 1 and 2 watch the same row, and tab 3 every row.
    let ana = Watch::Row(key(2, "ana").into());
    let first = subscribe(&mut page, one, &room_id, ana.clone()).await;
    assert_eq!(page.notice().await, value_of(one, first, Answer::Row(None)));
    let second = subscribe(&mut page, two, &room_id, ana).await;
    assert_eq!(
        page.notice().await,
        value_of(two, second, Answer::Row(None))
    );
    let third = subscribe(&mut page, three, &room_id, Watch::Rows(Scan::new().into())).await;
    let bob = note(1, "bob", "Hello");
    let value = value_of(three, third, Answer::Rows(vec![bob.clone()]));
    assert_eq!(page.notice().await, value);
    assert!(first != second && second != third && first != third);
    for (tab, subscription) in [(one, first), (two, second), (three, third)] {
        confirm(&mut page, tab, subscription).await;
    }
    // A change: each subscription gets its value, at its own tab.
    let world = insert(&mut page, two, &room_id, 2, "World").await;
    let mut values = Vec::new();
    for _ in 0..3 {
        values.push(page.notice().await);
    }
    values.sort_by_key(subscription_of);
    let row = Answer::Row(Some(world.clone()));
    let mut expected = vec![
        value_of(one, first, row.clone()),
        value_of(two, second, row),
        value_of(three, third, Answer::Rows(vec![bob.clone(), world])),
    ];
    expected.sort_by_key(subscription_of);
    assert_eq!(values, expected);
    // The confirmation and the `Unwatch` of a subscription of another tab change nothing.
    confirm(&mut page, two, first).await;
    unwatch(&mut page, two, first).await;
    let bye = Row::new().with("text", "Bye");
    let updated = page
        .call(
            two,
            on_notes(
                &room_id,
                TableCall::Update(key(2, "ana").into(), bye.into()),
            ),
        )
        .await;
    assert_eq!(updated, Ok(Answer::Done));
    assert!(page.no_notice().await);
    assert_eq!(watches(&mut page, &room_id).await, 3);

    // Tab 1 leaves: its subscription ends, and those of the others do not. The room stays open:
    // tabs 2 and 3 opened it too.
    assert_eq!(page.call(one, Request::Left).await, Ok(Answer::Done));
    assert_eq!(watches(&mut page, &room_id).await, 2);
    confirm(&mut page, one, first).await;
    confirm(&mut page, two, second).await;
    let bye = note(2, "ana", "Bye");
    let value = value_of(two, second, Answer::Row(Some(bye.clone())));
    assert_eq!(page.notice().await, value);
    // Tab 3 leaves, with its value in flight: its subscription ends too, and the room stays open,
    // of tab 2.
    assert_eq!(page.call(three, Request::Left).await, Ok(Answer::Done));
    assert_eq!(watches(&mut page, &room_id).await, 1);
    confirm(&mut page, three, third).await;
    assert!(page.no_notice().await);
    // Tab 2 leaves: the room closes, and its subscription ends with nothing to tab 2.
    assert_eq!(page.call(two, Request::Left).await, Ok(Answer::Done));
    assert!(!is_open(&mut page, &room_id).await);
    assert!(page.no_notice().await);
}

#[tokio::test]
async fn in_periodic_the_worker_is_live_while_the_room_has_a_subscription_of_the_dispatcher() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let (mut page, _, _) = opened(&server, dir.path()).await;
    let periodic = RoomCall::SetFreshness(Freshness::Periodic);
    assert_eq!(
        page.call(TAB, on_room(&room_id, periodic)).await,
        Ok(Answer::Done)
    );
    open_room(&mut page, TAB, &room_id).await;
    async fn mode(page: &mut Page, room_id: &RoomId) -> Freshness {
        status_of(page, room_id).await.worker.unwrap().freshness
    }
    assert_eq!(mode(&mut page, &room_id).await, Freshness::Periodic);
    // Tabs 1 and 2 open the room too, without asking for a mode: with that of the configuration,
    // `Manual`, it stays in `Periodic`, the freshest.
    for tab in [1, 2] {
        let opened = page.call(tab, on_room(&room_id, RoomCall::Open)).await;
        assert_eq!(opened, Ok(Answer::Done));
    }
    assert_eq!(mode(&mut page, &room_id).await, Freshness::Periodic);
    // The first subscription asks the worker for `Live`; ending one of two leaves it in `Live`,
    // and ending the last, with the tab that left, asks for `Periodic`.
    let first = subscribe(&mut page, 1, &room_id, Watch::Rows(Scan::new().into())).await;
    assert_eq!(subscription_of(&page.notice().await), first);
    assert_eq!(mode(&mut page, &room_id).await, Freshness::Live);
    let second = subscribe(&mut page, 2, &room_id, Watch::Row(key(1, "bob").into())).await;
    assert_eq!(subscription_of(&page.notice().await), second);
    unwatch(&mut page, 1, first).await;
    assert_eq!(mode(&mut page, &room_id).await, Freshness::Live);
    assert_eq!(page.call(2, Request::Left).await, Ok(Answer::Done));
    assert_eq!(mode(&mut page, &room_id).await, Freshness::Periodic);
    // One that ends once its tab closes the room, which stays open, of the tab that opened it
    // first, and which, closed by it, opens again in `Periodic`.
    let third = subscribe(&mut page, 1, &room_id, Watch::Rows(Scan::new().into())).await;
    assert_eq!(subscription_of(&page.notice().await), third);
    assert_eq!(mode(&mut page, &room_id).await, Freshness::Live);
    confirm(&mut page, 1, third).await;
    let closed = page.call(1, on_room(&room_id, RoomCall::Close)).await;
    assert_eq!(closed, Ok(Answer::Done));
    assert_eq!(page.notice().await, ended(1, third));
    assert_eq!(mode(&mut page, &room_id).await, Freshness::Periodic);
    let closed = page.call(TAB, on_room(&room_id, RoomCall::Close)).await;
    assert_eq!(closed, Ok(Answer::Done));
    open_room(&mut page, TAB, &room_id).await;
    assert_eq!(mode(&mut page, &room_id).await, Freshness::Periodic);
}

/// The mode of the worker of `room_id`, as its status tells.
async fn mode_of(page: &mut Page, room_id: &RoomId) -> Freshness {
    status_of(page, room_id).await.worker.unwrap().freshness
}

/// Asks from `tab` for `freshness` for `room_id`.
async fn ask_for(page: &mut Page, tab: u64, room_id: &RoomId, freshness: Freshness) {
    let asked = page.call(tab, on_room(room_id, RoomCall::SetFreshness(freshness)));
    assert_eq!(asked.await, Ok(Answer::Done));
}

/// A page whose dispatcher opened the client of ana over `dir` in `freshness`, through a transport
/// to `server`.
async fn opened_in(server: &TestServer, dir: &Path, freshness: Freshness) -> Page {
    let platform = TestPlatform::new(&server.transport());
    let mut page = Page::new(&platform);
    let mut config = config(dir);
    config.client.freshness = freshness;
    let opened = page.call(TAB, Request::Open(Box::new(config))).await;
    assert!(matches!(opened, Ok(Answer::ClientId(_))), "{opened:?}");
    page
}

/// A room runs in the freshest of the modes of the tabs that hold it, each the one it asked for,
/// or else that of the configuration: with a watch, a tab in `periodic` makes it `live`; a request
/// of a tab that does not hold the room counts once it opens it, also as its first tab, and the
/// room opens in it; and a tab that closes the room, or leaves, counts no more.
#[tokio::test]
async fn a_room_runs_in_the_freshest_mode_of_its_tabs_each_the_one_it_asked_for_or_the_default() {
    use Freshness::{Live, Manual, Periodic};
    let server = TestServer::new();
    let [a, b] = [
        notes_in(&server, "room-a").await,
        notes_in(&server, "room-b").await,
    ];
    let dir = tempdir().unwrap();
    let mut page = opened_in(&server, dir.path(), Periodic).await;
    // Two tabs ask for `manual` and for `live`, in either order: `live`, and once the tab of
    // `live` closes the room, or leaves, the `manual` of the other. Without a request, each counts
    // with the `periodic` of the configuration.
    for first in [Manual, Live] {
        for leaves in [false, true] {
            for tab in [1, 2] {
                open_room(&mut page, tab, &a).await;
            }
            assert_eq!(mode_of(&mut page, &a).await, Periodic);
            let second = if first == Manual { Live } else { Manual };
            ask_for(&mut page, 1, &a, first).await;
            let with_the_other = if first == Live { Live } else { Periodic };
            assert_eq!(mode_of(&mut page, &a).await, with_the_other);
            ask_for(&mut page, 2, &a, second).await;
            assert_eq!(mode_of(&mut page, &a).await, Live);
            let live = if first == Live { 1 } else { 2 };
            let ends = match leaves {
                true => Request::Left,
                false => on_room(&a, RoomCall::Close),
            };
            assert_eq!(page.call(live, ends).await, Ok(Answer::Done));
            assert_eq!(mode_of(&mut page, &a).await, Manual, "{first:?}, {leaves}");
            for tab in [1, 2] {
                assert_eq!(page.call(tab, Request::Left).await, Ok(Answer::Done));
            }
            assert!(!is_open(&mut page, &a).await);
        }
    }
    // The request of a tab that does not hold the room does not count, until it opens it.
    open_room(&mut page, 1, &a).await;
    ask_for(&mut page, 1, &a, Manual).await;
    ask_for(&mut page, 2, &a, Live).await;
    assert_eq!(mode_of(&mut page, &a).await, Manual);
    open_room(&mut page, 2, &a).await;
    assert_eq!(mode_of(&mut page, &a).await, Live);
    // The request for a room that is closed counts once its tab opens it: the room opens in it.
    ask_for(&mut page, 3, &b, Manual).await;
    open_room(&mut page, 3, &b).await;
    assert_eq!(mode_of(&mut page, &b).await, Manual);
    // Of a tab without a request, with a watch, and of one that asks for `manual`: `live`, while
    // the watch lasts, and then `periodic`.
    open_room(&mut page, 4, &b).await;
    assert_eq!(mode_of(&mut page, &b).await, Periodic);
    let watching = subscribe(&mut page, 4, &b, Watch::Rows(Scan::new().into())).await;
    assert_eq!(subscription_of(&page.notice().await), watching);
    assert_eq!(mode_of(&mut page, &b).await, Live);
    unwatch(&mut page, 4, watching).await;
    assert_eq!(mode_of(&mut page, &b).await, Periodic);
    // Once tab 4 closes it, the `manual` of tab 3.
    let closed = page.call(4, on_room(&b, RoomCall::Close)).await;
    assert_eq!(closed, Ok(Answer::Done));
    assert_eq!(mode_of(&mut page, &b).await, Manual);
}

/// With many tabs that ask for modes at once, from several threads, the room ends in the freshest
/// of the last modes they asked for, also once the tab of that one closes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn with_many_tabs_that_ask_at_once_a_room_ends_in_the_freshest_of_their_last_modes() {
    use Freshness::{Live, Manual, Periodic};
    const TABS: u64 = 12;
    let modes = [Manual, Periodic, Live];
    let rank = |mode: &Freshness| modes.iter().position(|of| of == mode);
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let (mut page, _, _) = opened(&server, dir.path()).await;
    let mut rng = Rng::new(0x6d0d_e5ee);
    for round in 0..6_usize {
        for tab in 1..=TABS {
            open_room(&mut page, tab, &room_id).await;
        }
        // One tab asks for the freshest of its round, at once; the others, many modes at random,
        // and last, one below it, while the first may be done.
        let top = round % modes.len();
        let of = 1 + rng.below(TABS);
        let asks = Vec::from_iter((1..=TABS).map(|tab| match tab == of {
            true => (tab, vec![modes[top]]),
            false => {
                let mut asks = Vec::from_iter((0..40).map(|_| modes[rng.below(3) as usize]));
                let below = match top {
                    0 => 0,
                    top => rng.below(top as u64) as usize,
                };
                asks.push(modes[below]);
                (tab, asks)
            }
        }));
        let tasks = asks.iter().map(|(tab, asks)| {
            let (tab, asks) = (*tab, asks.clone());
            let (dispatcher, room_id) = (Arc::clone(&page.dispatcher), room_id.clone());
            tokio::spawn(async move {
                for (at, freshness) in asks.into_iter().enumerate() {
                    // Ids of their own, apart from those of the page.
                    let id = 1_000_000 * (round as u64 + 1) + 1_000 * tab + at as u64;
                    let request = on_room(&room_id, RoomCall::SetFreshness(freshness));
                    dispatcher
                        .get()
                        .unwrap()
                        .dispatch(Command { tab, id, request });
                    tokio::task::yield_now().await;
                }
            })
        });
        for task in Vec::from_iter(tasks) {
            task.await.unwrap();
        }
        assert_eq!(mode_of(&mut page, &room_id).await, modes[top], "{round}");
        // Once the tab of the freshest closes the room, the freshest of the others.
        let closed = page.call(of, on_room(&room_id, RoomCall::Close)).await;
        assert_eq!(closed, Ok(Answer::Done));
        let others = asks.iter().filter(|(tab, _)| *tab != of);
        let lasts = others.map(|(_, asks)| *asks.last().unwrap());
        let expected = lasts.max_by_key(rank).unwrap();
        assert_eq!(mode_of(&mut page, &room_id).await, expected, "{round}");
        // Each leaves, so that the next round starts without requests.
        for tab in 1..=TABS {
            assert_eq!(page.call(tab, Request::Left).await, Ok(Answer::Done));
        }
        assert!(!is_open(&mut page, &room_id).await);
    }
}

#[tokio::test]
async fn dropping_the_dispatcher_ends_its_subscriptions() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let (mut page, platform, _) = opened(&server, dir.path()).await;
    open_room(&mut page, TAB, &room_id).await;
    let confirmed = subscribe(&mut page, TAB, &room_id, Watch::Row(key(1, "bob").into())).await;
    page.notice().await;
    confirm(&mut page, TAB, confirmed).await;
    subscribe(&mut page, TAB, &room_id, Watch::Rows(Scan::new().into())).await;
    page.notice().await;
    assert_eq!(watches(&mut page, &room_id).await, 2);
    drop(page);
    let room = platform.opened().room(room_id.clone()).await.unwrap();
    let start = Instant::now();
    while room.status().await.unwrap().watches > 0 {
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "The subscriptions stay"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_that_answers_from_inside_what_publishes_gets_its_tokens_and_the_last_value() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let platform = TestPlatform::asking_the_page(&server.transport());
    // The page confirms each value, and answers each request of a token, from inside the function
    // that publishes it.
    let hook = |dispatcher: &Dispatcher, message: &Message| {
        let (tab, request) = match message {
            Message::Notice(Notice::Value {
                tab, subscription, ..
            }) => (*tab, Request::Confirm(*subscription)),
            Message::Notice(Notice::Token {
                tab,
                request,
                client_id,
                room_id,
            }) => (
                *tab,
                Request::Token(*request, Some(token(client_id, room_id))),
            ),
            _ => return,
        };
        let id = 0;
        dispatcher.dispatch(Command { tab, id, request });
    };
    let mut page = Page::with(&platform, hook);
    let opened = page.call(TAB, open(dir.path())).await;
    assert!(matches!(opened, Ok(Answer::ClientId(_))), "{opened:?}");
    open_room(&mut page, TAB, &room_id).await;
    let all = subscribe(&mut page, TAB, &room_id, Watch::Rows(Scan::new().into())).await;
    // Writes one after another, while the values come and are confirmed.
    let mut rows = vec![note(1, "bob", "Hello")];
    for number in 2..=40 {
        rows.push(insert(&mut page, TAB, &room_id, number, &format!("Note {number}")).await);
    }
    // Once the replica is still, the last value is the last state, and each value is a state
    // after the one before.
    let last = value_of(TAB, all, Answer::Rows(rows));
    while page.notices.back() != Some(&last) {
        page.take().await;
    }
    let counts = page.notices.iter().map(|notice| match notice {
        Notice::Value {
            tab: TAB,
            subscription,
            value: Ok(Answer::Rows(rows)),
        } if *subscription == all => rows.len(),
        Notice::Token { .. } => 0,
        notice => panic!("{notice:?}"),
    });
    let counts = Vec::from_iter(counts.filter(|count| *count > 0));
    assert!(
        counts.windows(2).all(|pair| pair[0] < pair[1]),
        "{counts:?}"
    );
    assert_eq!(counts.last(), Some(&40));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_page_gets_the_reply_to_a_watch_first_and_nothing_after_its_unwatch_or_its_left() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let platform = TestPlatform::new(&server.transport());
    // The page takes a while with the reply to a watch, longer than with a value, which it tells.
    let (publishing, mut published) = mpsc::unbounded_channel();
    let hook = move |_: &Dispatcher, message: &Message| match message {
        Message::Reply(Reply {
            result: Ok(Answer::Subscription(_)),
            ..
        }) => std::thread::sleep(Duration::from_millis(300)),
        Message::Notice(Notice::Value { subscription, .. }) => {
            let _ = publishing.send(*subscription);
            std::thread::sleep(Duration::from_millis(100));
        }
        _ => {}
    };
    let mut page = Page::with(&platform, hook);
    let opened = page.call(TAB, open(dir.path())).await;
    assert!(matches!(opened, Ok(Answer::ClientId(_))), "{opened:?}");
    open_room(&mut page, TAB, &room_id).await;
    // How the tab ends the subscription: with `Unwatch` (`None`), with the notice that it left, or
    // with two of those at once.
    let rounds = [
        (TAB, vec![None]),
        (2, vec![Some(Request::Left)]),
        (3, vec![Some(Request::Left)]),
        (4, vec![None, Some(Request::Left)]),
        (5, vec![None, None]),
        (6, vec![Some(Request::Left), Some(Request::Left)]),
        (8, vec![Some(Request::Left), None]),
    ];
    for (tab, endings) in rounds {
        let opened = page.call(tab, on_room(&room_id, RoomCall::Open)).await;
        assert_eq!(opened, Ok(Answer::Done));
        // The first value comes once the page took the reply.
        let id = page.send(tab, watch(&room_id, Watch::Rows(Scan::new().into())));
        let subscription = subscription(page.reply(id).await.result);
        // The tab ends it while the page takes its value: the value comes before each reply.
        let publishing = tokio::time::timeout(Duration::from_secs(30), published.recv());
        assert_eq!(publishing.await.unwrap(), Some(subscription));
        let ended = Vec::from_iter(endings.into_iter().map(|ending| {
            let ending = ending.unwrap_or(Request::Unwatch(subscription));
            page.send(tab, ending)
        }));
        for id in &ended {
            assert_eq!(page.reply(*id).await.result, Ok(Answer::Done), "{tab}");
        }
        // Once they replied, the subscription and its stream are out of the room.
        assert_eq!(watches(&mut page, &room_id).await, 0, "{tab}");
        page.settle(Duration::from_millis(200)).await;
        let rows = Answer::Rows(vec![note(1, "bob", "Hello")]);
        let value = page.logged_notice(&value_of(tab, subscription, rows));
        assert!(page.logged_reply(id) < value, "{tab}");
        for id in ended {
            assert!(value < page.logged_reply(id), "{tab}: {id}");
        }
        page.notices.clear();
    }
    assert_eq!(watches(&mut page, &room_id).await, 0);
}

#[tokio::test]
async fn a_page_that_unwatches_from_inside_the_reply_to_its_watch_ends_the_subscription() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let platform = TestPlatform::new(&server.transport());
    // Tab 2 ends each of its subscriptions as soon as it takes the reply that gives its id.
    let hook = |dispatcher: &Dispatcher, message: &Message| {
        if let Message::Reply(Reply {
            tab: 2,
            result: Ok(Answer::Subscription(subscription)),
            ..
        }) = message
        {
            let request = Request::Unwatch(*subscription);
            let id = 1000;
            dispatcher.dispatch(Command {
                tab: 2,
                id,
                request,
            });
        }
    };
    let mut page = Page::with(&platform, hook);
    let opened = page.call(TAB, open(dir.path())).await;
    assert!(matches!(opened, Ok(Answer::ClientId(_))), "{opened:?}");
    open_room(&mut page, TAB, &room_id).await;
    let opened = page.call(2, on_room(&room_id, RoomCall::Open)).await;
    assert_eq!(opened, Ok(Answer::Done));
    subscribe(&mut page, 2, &room_id, Watch::Rows(Scan::new().into())).await;
    assert_eq!(page.reply(1000).await.result, Ok(Answer::Done));
    insert(&mut page, TAB, &room_id, 2, "World").await;
    assert!(page.no_notice().await);
    assert_eq!(watches(&mut page, &room_id).await, 0);
}

// ---------------------------------------------------------------------------------------------
// The tokens

/// The tab of the next request of a token that comes, and its id and its room, which is of the
/// client.
async fn asked(page: &mut Page, client: &ClientId) -> (u64, u64, RoomId) {
    match page.notice().await {
        Notice::Token {
            tab,
            request,
            client_id,
            room_id,
        } if client_id == *client => (tab, request, room_id),
        notice => panic!("{notice:?}"),
    }
}

/// Answers the request `request` from `tab` with `token`.
async fn answer(page: &mut Page, tab: u64, request: u64, token: &str) {
    let answered = page.call(tab, Request::Token(request, Some(token.to_string())));
    assert_eq!(answered.await, Ok(Answer::Done));
}

/// A page whose dispatcher opened over `dir` the client of ana, which takes its tokens from the
/// page, through a transport to `server`, with its transport and its client id.
async fn asking(server: &TestServer, dir: &Path) -> (Page, TestTransport, ClientId) {
    let transport = server.transport();
    let platform = TestPlatform::asking_the_page(&transport);
    let mut page = opened_with(&platform, dir).await;
    // The waits of the client, on the paused clock.
    page.wait = Duration::from_secs(3600);
    (page, transport, platform.opened().client_id())
}

/// A token of `client_id` for `room_id` that already expired, in the format of the server.
fn expired(client_id: &ClientId, room_id: &RoomId) -> String {
    generate_client_token(client_id, room_id, Duration::ZERO, AUTH_SECRET)
}

#[tokio::test(start_paused = true)]
async fn with_the_token_of_its_tab_a_room_opens_and_without_one_in_time_it_opens_as_without_one() {
    let (server, room_id) = notes().await;
    let other = notes_in(&server, "room-b").await;
    let dir = tempdir().unwrap();
    let (mut page, transport, client_id) = asking(&server, dir.path()).await;
    // The open asks its tab, and the room opens with the token that the tab gives, which its
    // registration carries.
    let opening = page.send(1, on_room(&room_id, RoomCall::Open));
    let (tab, request, asked_for) = asked(&mut page, &client_id).await;
    assert_eq!((tab, &asked_for), (1, &room_id));
    let given = token(&client_id, &room_id);
    answer(&mut page, 1, request, &given).await;
    assert_eq!(page.reply(opening).await.result, Ok(Answer::Done));
    assert!(status_of(&mut page, &room_id).await.registered);
    let registered = (ClientMessageKind::RegisterClient, given);
    assert_eq!(transport.bearers(), [registered]);

    // Without an answer within the 60 s of the client, the open goes on as without a token: its
    // registration goes without one, and is refused for it, which asks the tab once more.
    let start = Instant::now();
    let opening = page.send(1, on_room(&other, RoomCall::Open));
    let (tab, first, asked_for) = asked(&mut page, &client_id).await;
    assert_eq!((tab, &asked_for), (1, &other));
    let (tab, second, asked_for) = asked(&mut page, &client_id).await;
    assert_eq!((tab, &asked_for), (1, &other));
    assert_eq!(start.elapsed(), Duration::from_secs(60));
    assert_ne!(first, second);
    // An answer that comes late changes nothing, and a room without metadata does not open.
    answer(&mut page, 1, first, &token(&client_id, &other)).await;
    let opened = page.reply(opening).await.result;
    let waited = start.elapsed();
    let sent = transport.bearers()[1..].to_vec();
    assert_eq!(sent, [(ClientMessageKind::RegisterClient, String::new())]);
    // As with a token provider that does not answer, in the facade.
    let twin_dir = tempdir().unwrap();
    let (twin, tokens) = (server.transport(), TestTokens::issuing(Issue::Hang));
    let metadata = FileMetadata::new(twin_dir.path());
    let storage = engine(twin_dir.path());
    let facade = ZemdbClient::open(manual("ana"), storage, metadata, twin.clone(), tokens, None);
    let facade = facade.await.unwrap();
    twin.hush(&facade.client_id());
    let start = Instant::now();
    let room = facade.room(other.clone()).await;
    assert_eq!(opened, room.map(|_| Answer::Done));
    assert!(matches!(opened, Err(ClientError::Network(_))), "{opened:?}");
    assert_eq!(start.elapsed(), waited);
    assert_eq!(twin.bearers(), sent);
}

#[tokio::test(start_paused = true)]
async fn a_request_of_a_token_goes_to_the_tab_that_opens_its_room_or_else_to_one_that_holds_it() {
    let server = TestServer::new();
    let [a, b, c, d] = [
        notes_in(&server, "room-a").await,
        notes_in(&server, "room-b").await,
        notes_in(&server, "room-c").await,
        notes_in(&server, "room-d").await,
    ];
    let dir = tempdir().unwrap();
    let (mut page, transport, client_id) = asking(&server, dir.path()).await;
    // Each open asks its own tab, and the answer of another tab changes nothing: tab 1 opens A,
    // and tab 2 opens B, and A too.
    for (tab, room_id) in [(1, &a), (2, &b), (2, &a)] {
        let opening = page.send(tab, on_room(room_id, RoomCall::Open));
        let (asked_tab, request, asked_for) = asked(&mut page, &client_id).await;
        assert_eq!((asked_tab, asked_for), (tab, room_id.clone()));
        let given = token(&client_id, room_id);
        answer(&mut page, 3 - tab, request, &given).await;
        assert!(page.quiet().await, "{room_id}");
        answer(&mut page, tab, request, &given).await;
        assert_eq!(page.reply(opening).await.result, Ok(Answer::Done));
    }
    // A renewal out of an open goes to the tab of the room whose last command came last: tab 2
    // opens A again with a token that expired, which becomes its token, and a write of tab 1 is
    // refused for it; tab 2 reads A meanwhile.
    let opening = page.send(2, on_room(&a, RoomCall::Open));
    let (asked_tab, request, _) = asked(&mut page, &client_id).await;
    assert_eq!(asked_tab, 2);
    answer(&mut page, 2, request, &expired(&client_id, &a)).await;
    assert_eq!(page.reply(opening).await.result, Ok(Answer::Done));
    let mut refused = transport.hold_next_reply(ClientMessageKind::Commit);
    let row = TableCall::Insert(new_note(2, "World").into());
    let writing = page.send(1, on_notes(&a, row));
    refused.replied().await;
    let read = page
        .call(2, on_notes(&a, TableCall::Get(key(2, "ana").into())))
        .await;
    assert_eq!(read, Ok(Answer::Row(None)));
    refused.release();
    let (asked_tab, request, asked_for) = asked(&mut page, &client_id).await;
    assert_eq!((asked_tab, asked_for), (2, a.clone()));
    answer(&mut page, 2, request, &expired(&client_id, &a)).await;
    let written = page.reply(writing).await.result;
    assert!(written.is_err(), "{written:?}");
    // Before it, the tab of the open of the client, once it holds the room, also with the last
    // command of another tab after its own.
    let opening = page.send(TAB, on_room(&a, RoomCall::Open));
    let (asked_tab, request, _) = asked(&mut page, &client_id).await;
    assert_eq!(asked_tab, TAB);
    answer(&mut page, TAB, request, &expired(&client_id, &a)).await;
    assert_eq!(page.reply(opening).await.result, Ok(Answer::Done));
    let row = TableCall::Insert(new_note(2, "World").into());
    let writing = page.send(1, on_notes(&a, row));
    let (asked_tab, request, asked_for) = asked(&mut page, &client_id).await;
    assert_eq!((asked_tab, asked_for), (TAB, a.clone()));
    answer(&mut page, TAB, request, &token(&client_id, &a)).await;
    let written = page.reply(writing).await.result;
    assert_eq!(written, Ok(Answer::Key(key(2, "ana"))));

    // Two requests to the same tab at once, answered in the other order: each answer goes to its
    // request, and each room registers with its own token.
    let opening = [
        page.send(1, on_room(&c, RoomCall::Open)),
        page.send(1, on_room(&d, RoomCall::Open)),
    ];
    let mut requests = HashMap::new();
    for _ in 0..2 {
        let (asked_tab, request, asked_for) = asked(&mut page, &client_id).await;
        assert_eq!(asked_tab, 1);
        requests.insert(asked_for, request);
    }
    let (for_c, for_d) = (token(&client_id, &c), token(&client_id, &d));
    answer(&mut page, 1, requests[&d], &for_d).await;
    answer(&mut page, 1, requests[&c], &for_c).await;
    for id in opening {
        assert_eq!(page.reply(id).await.result, Ok(Answer::Done));
    }
    let bearers = transport.bearers();
    for given in [for_c, for_d] {
        let registered = (ClientMessageKind::RegisterClient, given);
        assert!(bearers.contains(&registered), "{bearers:?}");
    }
    assert!(page.no_notice().await);
}

#[tokio::test(start_paused = true)]
async fn a_tab_that_left_passes_the_requests_of_a_token_to_it_to_another_tab_and_gets_no_more() {
    let server = TestServer::new();
    let [a, e] = [
        notes_in(&server, "room-a").await,
        notes_in(&server, "room-e").await,
    ];
    let dir = tempdir().unwrap();
    let (mut page, _, client_id) = asking(&server, dir.path()).await;
    for tab in [1, 2] {
        let opening = page.send(tab, on_room(&a, RoomCall::Open));
        let (_, request, _) = asked(&mut page, &client_id).await;
        answer(&mut page, tab, request, &token(&client_id, &a)).await;
        assert_eq!(page.reply(opening).await.result, Ok(Answer::Done));
    }
    // Tab 1 opens E, whose request waits, and leaves: with no other tab of E to ask, the request
    // ends at once, and the open goes on without a token; its registration, refused for it, has
    // no tab left to ask, and E, without metadata, does not open.
    let start = Instant::now();
    let opening = page.send(1, on_room(&e, RoomCall::Open));
    let (asked_tab, _, asked_for) = asked(&mut page, &client_id).await;
    assert_eq!((asked_tab, &asked_for), (1, &e));
    let left = page.send(1, Request::Left);
    let opened = page.reply(opening).await.result;
    assert!(matches!(opened, Err(ClientError::Network(_))), "{opened:?}");
    assert_eq!(page.reply(left).await.result, Ok(Answer::Done));
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "{:?}",
        start.elapsed()
    );
    assert!(page.no_notice().await);
    // A stays open, of tab 2, and a renewal of its token goes to tab 2.
    let opening = page.send(2, on_room(&a, RoomCall::Open));
    let (asked_tab, request, _) = asked(&mut page, &client_id).await;
    assert_eq!(asked_tab, 2);
    answer(&mut page, 2, request, &expired(&client_id, &a)).await;
    assert_eq!(page.reply(opening).await.result, Ok(Answer::Done));
    let row = TableCall::Insert(new_note(2, "World").into());
    let writing = page.send(2, on_notes(&a, row));
    let (asked_tab, request, _) = asked(&mut page, &client_id).await;
    assert_eq!(asked_tab, 2);
    answer(&mut page, 2, request, &token(&client_id, &a)).await;
    let written = page.reply(writing).await.result;
    assert_eq!(written, Ok(Answer::Key(key(2, "ana"))));
    // Once its notice replied, tab 1 gets requests again: it opens A again, which tab 2 holds, and
    // the request of its open goes to it.
    let opening = page.send(1, on_room(&a, RoomCall::Open));
    let (asked_tab, request, _) = asked(&mut page, &client_id).await;
    assert_eq!(asked_tab, 1);
    answer(&mut page, 1, request, &expired(&client_id, &a)).await;
    assert_eq!(page.reply(opening).await.result, Ok(Answer::Done));
    // A request of A to tab 1, which leaves, goes at once to tab 2, which still holds A: the
    // renewal of a write of tab 1, refused for the token that expired.
    let start = Instant::now();
    let row = TableCall::Insert(new_note(3, "Again").into());
    let writing = page.send(1, on_notes(&a, row));
    let (asked_tab, _, _) = asked(&mut page, &client_id).await;
    assert_eq!(asked_tab, 1);
    let left = page.send(1, Request::Left);
    let (asked_tab, request, asked_for) = asked(&mut page, &client_id).await;
    assert_eq!((asked_tab, asked_for), (2, a.clone()));
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "{:?}",
        start.elapsed()
    );
    answer(&mut page, 2, request, &token(&client_id, &a)).await;
    assert_eq!(page.reply(left).await.result, Ok(Answer::Done));
    let written = page.reply(writing).await.result;
    assert_eq!(written, Ok(Answer::Key(key(3, "ana"))));
}

#[tokio::test(start_paused = true)]
async fn the_renewal_of_an_open_goes_to_its_tab_while_an_open_of_another_tab_waits_for_its_turn() {
    let server = TestServer::new();
    let b = notes_in(&server, "room-b").await;
    let dir = tempdir().unwrap();
    let (mut page, _, client_id) = asking(&server, dir.path()).await;
    // Tab 1 opens B, and does not answer its request; tab 2 opens B meanwhile, after it.
    let start = Instant::now();
    let first = page.send(1, on_room(&b, RoomCall::Open));
    let (asked_tab, _, _) = asked(&mut page, &client_id).await;
    assert_eq!(asked_tab, 1);
    let second = page.send(2, on_room(&b, RoomCall::Open));
    // At 60 s, the registration of the first goes without a token, and its renewal asks tab 1,
    // whose open is still the one in the turn of the room.
    let (asked_tab, request, _) = asked(&mut page, &client_id).await;
    assert_eq!(asked_tab, 1);
    assert_eq!(start.elapsed(), Duration::from_secs(60));
    answer(&mut page, 1, request, &token(&client_id, &b)).await;
    assert_eq!(page.reply(first).await.result, Ok(Answer::Done));
    // Then the open of tab 2 takes its turn, and asks tab 2.
    let (asked_tab, request, _) = asked(&mut page, &client_id).await;
    assert_eq!(asked_tab, 2);
    answer(&mut page, 2, request, &token(&client_id, &b)).await;
    assert_eq!(page.reply(second).await.result, Ok(Answer::Done));
}

#[tokio::test]
async fn a_request_of_a_token_during_the_shutdown_goes_to_a_tab_of_its_room() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let transport = server.transport();
    let platform = TestPlatform::asking_the_page(&transport);
    let mut page = opened_with(&platform, dir.path()).await;
    let client_id = platform.opened().client_id();
    // Tab 1 opens the room, and opens it again with a token that expired, which becomes its
    // token.
    for given in [token(&client_id, &room_id), expired(&client_id, &room_id)] {
        let opening = page.send(1, on_room(&room_id, RoomCall::Open));
        let (asked_tab, request, _) = asked(&mut page, &client_id).await;
        assert_eq!(asked_tab, 1);
        answer(&mut page, 1, request, &given).await;
        assert_eq!(page.reply(opening).await.result, Ok(Answer::Done));
    }
    // A write, whose commit is refused for its token, with the refusal held; and the shutdown,
    // whose close of the room in the storage engine is held.
    let mut refused = transport.hold_next_reply(ClientMessageKind::Commit);
    let late = TableCall::Insert(new_note(3, "Late").into());
    let writing = page.send(1, on_notes(&room_id, late));
    refused.replied().await;
    let mut closing = platform.engine().hold_next("close_room");
    let shutdown = page.send(1, Request::Shutdown);
    closing.replied().await;
    // The refusal comes during the shutdown: the renewal of the write asks tab 1, which held the
    // room when the shutdown came.
    refused.release();
    let (asked_tab, request, asked_for) = asked(&mut page, &client_id).await;
    assert_eq!((asked_tab, asked_for), (1, room_id.clone()));
    let unanswered = page.call(1, Request::Token(request, None)).await;
    assert_eq!(unanswered, Ok(Answer::Done));
    closing.release();
    assert_eq!(page.reply(shutdown).await.result, Ok(Answer::Done));
    let written = page.reply(writing).await.result;
    assert!(written.is_err(), "{written:?}");
}

// ---------------------------------------------------------------------------------------------
// The cuts

/// What came to `tab` of what the page took, in order: the replies to it and the notices to it.
fn to_tab(page: &Page, tab: u64) -> Vec<Message> {
    let to = |message: &&Message| match message {
        Message::Reply(reply) => reply.tab == tab,
        Message::Notice(
            Notice::Value { tab: to, .. }
            | Notice::Ended { tab: to, .. }
            | Notice::Token { tab: to, .. }
            | Notice::Released { tab: to, .. },
        ) => *to == tab,
    };
    page.log.iter().filter(to).cloned().collect()
}

/// How many of `messages` are notices, and whether one is the reply to any of `ids`.
fn notices_and_replies(messages: &[Message], ids: &[u64]) -> (usize, bool) {
    let notices = messages.iter().filter(|m| matches!(m, Message::Notice(_)));
    let replied = |m: &Message| matches!(m, Message::Reply(reply) if ids.contains(&reply.id));
    (notices.count(), messages.iter().any(replied))
}

/// Opens `room_id` from `tab`, which answers the request of a token of its open.
async fn open_asking(page: &mut Page, client_id: &ClientId, tab: u64, room_id: &RoomId) {
    let opening = page.send(tab, on_room(room_id, RoomCall::Open));
    let (asked_tab, request, asked_for) = asked(page, client_id).await;
    assert_eq!((asked_tab, &asked_for), (tab, room_id));
    answer(page, tab, request, &token(client_id, room_id)).await;
    assert_eq!(page.reply(opening).await.result, Ok(Answer::Done));
}

/// The cut of a tab, with commands of it in flight (an open that waits for its turn, a write whose
/// commit has no reply yet, a subscription with its value in flight, and a request of a token): it
/// ends once their tasks ended, and none replies; afterwards the transport sees no attempt of its
/// write, its open does not run, and no request of a token goes to the tab, whose request goes to
/// another tab at once; the commands of the other tabs go on; and no command of the tab runs
/// until its `Left`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_of_a_tab_ends_its_commands_without_replies_and_leaves_those_of_the_others() {
    let server = TestServer::new();
    let [a, b] = [
        notes_in(&server, "room-a").await,
        notes_in(&server, "room-b").await,
    ];
    let dir = tempdir().unwrap();
    let (mut page, transport, client_id) = asking(&server, dir.path()).await;
    page.wait = Duration::from_secs(30);
    for tab in [1, 2] {
        open_asking(&mut page, &client_id, tab, &a).await;
    }
    // Of tab 1, a subscription with its value in flight; of tab 2, one whose value it confirmed.
    let watching = subscribe(&mut page, 1, &a, Watch::Rows(Scan::new().into())).await;
    assert_eq!(subscription_of(&page.notice().await), watching);
    let of_two = subscribe(&mut page, 2, &a, Watch::Row(key(9, "ana").into())).await;
    assert_eq!(page.notice().await, value_of(2, of_two, Answer::Row(None)));
    confirm(&mut page, 2, of_two).await;
    // A write of tab 1, whose commit reached the server, without its reply.
    let mut held = transport.hold_next_reply(ClientMessageKind::Commit);
    let writing = page.send(
        1,
        on_notes(&a, TableCall::Insert(new_note(2, "World").into())),
    );
    held.replied().await;
    let (cut_write, _) = *commits(&transport).last().unwrap();
    // Tab 2 opens A again with a token that expired, and writes: its commit is refused for it,
    // with the refusal held.
    let opening = page.send(2, on_room(&a, RoomCall::Open));
    let (asked_tab, request, _) = asked(&mut page, &client_id).await;
    assert_eq!(asked_tab, 2);
    answer(&mut page, 2, request, &expired(&client_id, &a)).await;
    assert_eq!(page.reply(opening).await.result, Ok(Answer::Done));
    let mut refused = transport.hold_next_reply(ClientMessageKind::Commit);
    let renewed = page.send(
        2,
        on_notes(&a, TableCall::Insert(new_note(3, "Again").into())),
    );
    refused.replied().await;
    // Tab 2 opens B, and does not answer its request yet; tab 1 opens B after it, and waits for
    // its turn.
    let opening_b = page.send(2, on_room(&b, RoomCall::Open));
    let (asked_tab, request_b, asked_for) = asked(&mut page, &client_id).await;
    assert_eq!((asked_tab, asked_for), (2, b.clone()));
    let waiting = page.send(1, on_room(&b, RoomCall::Open));
    // The renewal of the write of tab 2 asks tab 1, whose command came last.
    refused.release();
    let (asked_tab, _, asked_for) = asked(&mut page, &client_id).await;
    assert_eq!((asked_tab, asked_for), (1, a.clone()));
    let asked_at = Instant::now();

    // The cut ends once the tasks of tab 1 ended: its subscription is gone.
    let cut = page.dispatcher.get().unwrap().cut(1);
    let cut = tokio::time::timeout(Duration::from_secs(10), cut).await;
    cut.expect("the cut did not end");
    assert_eq!(watches(&mut page, &a).await, 1);
    // Its request goes at once to tab 2, which holds A, and the write of tab 2 goes on.
    let (asked_tab, request, asked_for) = asked(&mut page, &client_id).await;
    assert_eq!((asked_tab, asked_for), (2, a.clone()));
    let waited = asked_at.elapsed();
    assert!(waited < Duration::from_secs(4), "{waited:?}");
    answer(&mut page, 2, request, &token(&client_id, &a)).await;
    let written = page.reply(renewed).await.result;
    assert_eq!(written, Ok(Answer::Key(key(3, "ana"))));
    // The open of B of tab 2 goes on, and that of tab 1, cut while it waited for its turn, does
    // not run: B is of tab 2 alone.
    answer(&mut page, 2, request_b, &token(&client_id, &b)).await;
    assert_eq!(page.reply(opening_b).await.result, Ok(Answer::Done));
    let closed = page.call(2, on_room(&b, RoomCall::Close)).await;
    assert_eq!(closed, Ok(Answer::Done));
    assert!(!is_open(&mut page, &b).await);
    // The write of tab 1 was cut with its commit in flight: nothing more of it goes out.
    drop(held);
    // The subscription of tab 2 goes on.
    let nine = insert(&mut page, 2, &a, 9, "Nine").await;
    let value = value_of(2, of_two, Answer::Row(Some(nine)));
    assert_eq!(page.notice().await, value);
    let attempts = commits(&transport)
        .into_iter()
        .filter(|(id, _)| *id == cut_write);
    assert_eq!(attempts.count(), 1);

    // No command of tab 1 runs until its `Left`; nothing came to it after the cut: of the
    // notices, its request of a token for A, the first value of its subscription and the request
    // of the renewal.
    let confirming = page.send(1, Request::Confirm(watching));
    let reading = page.send(1, on_notes(&a, TableCall::Get(key(1, "bob").into())));
    page.settle(Duration::from_millis(300)).await;
    let ids = [writing, waiting, confirming, reading];
    let to_one = to_tab(&page, 1);
    assert_eq!(notices_and_replies(&to_one, &ids), (3, false), "{to_one:?}");
    // Its `Left` replies, and leaves A to tab 2; then its commands run again.
    assert_eq!(page.call(1, Request::Left).await, Ok(Answer::Done));
    assert!(is_open(&mut page, &a).await);
    let read = page
        .call(1, on_notes(&a, TableCall::Get(key(1, "bob").into())))
        .await;
    assert!(read.is_ok(), "{read:?}");
}

/// The cut of every tab but that of the `Open`, as the shutdown of the tab that leads does first:
/// it cuts also what began (an open that waits for its token), and ends once their tasks ended;
/// the tab of the `Open` goes on, no request of a token goes to the other tabs, and its `Shutdown`
/// replies.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_of_the_other_tabs_ends_also_what_began_and_leaves_the_tab_of_the_open_going_on() {
    let server = TestServer::new();
    let [a, c, d] = [
        notes_in(&server, "room-a").await,
        notes_in(&server, "room-c").await,
        notes_in(&server, "room-d").await,
    ];
    let dir = tempdir().unwrap();
    let (mut page, transport, client_id) = asking(&server, dir.path()).await;
    page.wait = Duration::from_secs(30);
    for (tab, room_id) in [(1, &a), (2, &a), (TAB, &c)] {
        open_asking(&mut page, &client_id, tab, room_id).await;
    }
    // Of tab 1, a subscription of A with its value in flight; of the tab of the `Open`, one of C
    // whose value it confirmed.
    let watching = subscribe(&mut page, 1, &a, Watch::Rows(Scan::new().into())).await;
    assert_eq!(subscription_of(&page.notice().await), watching);
    let of_open = subscribe(&mut page, TAB, &c, Watch::Row(key(9, "ana").into())).await;
    assert_eq!(
        page.notice().await,
        value_of(TAB, of_open, Answer::Row(None))
    );
    confirm(&mut page, TAB, of_open).await;
    // A write of the tab of the `Open` in C, and one of tab 2 in A, whose commits reached the
    // server, without their replies.
    let mut held_open = transport.hold_next_reply(ClientMessageKind::Commit);
    let writing_open = page.send(
        TAB,
        on_notes(&c, TableCall::Insert(new_note(2, "World").into())),
    );
    held_open.replied().await;
    let mut held_two = transport.hold_next_reply(ClientMessageKind::Commit);
    let writing_two = page.send(
        2,
        on_notes(&a, TableCall::Insert(new_note(2, "World").into())),
    );
    held_two.replied().await;
    let (cut_write, _) = *commits(&transport).last().unwrap();
    // Tab 2 opens A again with a token that expired.
    let opening = page.send(2, on_room(&a, RoomCall::Open));
    let (asked_tab, request, _) = asked(&mut page, &client_id).await;
    assert_eq!(asked_tab, 2);
    answer(&mut page, 2, request, &expired(&client_id, &a)).await;
    assert_eq!(page.reply(opening).await.result, Ok(Answer::Done));
    // Tab 1 opens D, which began: it waits for the token it asked tab 1 for; tab 2 opens D after
    // it, and waits for its turn.
    let opening_d = page.send(1, on_room(&d, RoomCall::Open));
    let (asked_tab, _, asked_for) = asked(&mut page, &client_id).await;
    assert_eq!((asked_tab, asked_for), (1, d.clone()));
    let waiting = page.send(2, on_room(&d, RoomCall::Open));

    // The cut ends once their tasks ended, the open that began too.
    let cut = page.dispatcher.get().unwrap().cut_others();
    let cut = tokio::time::timeout(Duration::from_secs(10), cut).await;
    cut.expect("the cut did not end");
    // As the status that the tab of the `Open` asks for tells, since the commands of the others
    // do not run.
    let status = page.call(TAB, on_room(&a, RoomCall::Status)).await;
    assert!(matches!(
        status,
        Ok(Answer::Status(RoomStatus { watches: 0, .. }))
    ));
    // The tab of the `Open` goes on: its write ends, and it opens D, which no other tab holds.
    held_open.release();
    let written = page.reply(writing_open).await.result;
    assert_eq!(written, Ok(Answer::Key(key(2, "ana"))));
    drop(held_two);
    open_asking(&mut page, &client_id, TAB, &d).await;
    let closed = page.call(TAB, on_room(&d, RoomCall::Close)).await;
    assert_eq!(closed, Ok(Answer::Done));
    let status = page.call(TAB, on_room(&d, RoomCall::Status)).await;
    assert_eq!(status, Err(ClientError::RoomClosed(d.clone())));
    // A request of a token for A, which only the other tabs hold, goes to no tab: a write of the
    // tab of the `Open` in A, refused for the token that expired, fails.
    let row = TableCall::Insert(new_note(3, "Again").into());
    let written = page.call(TAB, on_notes(&a, row)).await;
    assert!(written.is_err(), "{written:?}");
    // Its subscription goes on.
    let nine = insert(&mut page, TAB, &c, 9, "Nine").await;
    let value = value_of(TAB, of_open, Answer::Row(Some(nine)));
    assert_eq!(page.notice().await, value);

    // Nothing more of the write of tab 2 went out, no command of the other tabs runs, and nothing
    // came to them after the cut: of the notices, their requests of a token from before it, and
    // the first value of the subscription of tab 1.
    let status = page.send(2, on_room(&a, RoomCall::Status));
    page.settle(Duration::from_millis(300)).await;
    let attempts = commits(&transport)
        .into_iter()
        .filter(|(id, _)| *id == cut_write);
    assert_eq!(attempts.count(), 1);
    for (tab, ids, notices) in [
        (1, vec![opening_d], 3),
        (2, vec![writing_two, waiting, status], 2),
    ] {
        let to = to_tab(&page, tab);
        assert_eq!(notices_and_replies(&to, &ids), (notices, false), "{to:?}");
    }
    // Their `Left` replies, and the `Shutdown` of the tab of the `Open`.
    assert_eq!(page.call(1, Request::Left).await, Ok(Answer::Done));
    assert_eq!(page.call(TAB, Request::Shutdown).await, Ok(Answer::Done));
}

/// The cut of a tab waits for its discard, or its open of a room, that began, which ends and
/// replies: a discard that waits for the last acknowledgement of the worker of the room, of
/// another tab too, which leaves the room discarded for both, and not open without its worker; and
/// an open whose registration has no reply yet, of a room that no other tab holds, which the
/// `Left` of the tab closes.
#[tokio::test]
async fn a_cut_of_a_tab_waits_for_its_discard_or_its_open_that_began_which_end_and_reply() {
    let server = TestServer::new();
    let [a, b] = [
        notes_in(&server, "room-a").await,
        notes_in(&server, "room-b").await,
    ];
    let dir = tempdir().unwrap();
    let (mut page, _, transport) = opened(&server, dir.path()).await;
    open_room(&mut page, 2, &a).await;
    written(&mut page, 1, &a).await;
    let mut held = transport.hold_next_reply(ClientMessageKind::Ack);
    let discard = page.send(1, on_room(&a, RoomCall::Discard));
    held.replied().await;
    let cut = tokio::spawn(page.dispatcher.get().unwrap().cut(1));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!cut.is_finished(), "the cut did not wait for the discard");
    held.release();
    let cut = tokio::time::timeout(Duration::from_secs(10), cut).await;
    cut.expect("the cut did not end").unwrap();
    assert_eq!(page.reply(discard).await.result, Ok(Answer::Done));
    let released = Notice::Released {
        tab: 2,
        room_id: a.clone(),
    };
    assert_eq!(page.notice().await, released);
    // Neither holds A, which is closed; opened again by tab 2, it runs with its worker.
    let closed = page.call(2, on_room(&a, RoomCall::Close)).await;
    assert_eq!(closed, Err(ClientError::RoomClosed(a.clone())));
    assert!(!is_open(&mut page, &a).await);
    open_room(&mut page, 2, &a).await;
    let worker = status_of(&mut page, &a).await.worker;
    assert!(
        worker.as_ref().is_some_and(|worker| worker.running),
        "{worker:?}"
    );

    let mut held = transport.hold_next_reply(ClientMessageKind::RegisterClient);
    let opening = page.send(3, on_room(&b, RoomCall::Open));
    held.replied().await;
    let cut = tokio::spawn(page.dispatcher.get().unwrap().cut(3));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!cut.is_finished(), "the cut did not wait for the open");
    held.release();
    let cut = tokio::time::timeout(Duration::from_secs(10), cut).await;
    cut.expect("the cut did not end").unwrap();
    assert_eq!(page.reply(opening).await.result, Ok(Answer::Done));
    assert!(is_open(&mut page, &b).await);
    assert_eq!(page.call(3, Request::Left).await, Ok(Answer::Done));
    assert!(!is_open(&mut page, &b).await);
    assert_eq!(page.call(1, Request::Left).await, Ok(Answer::Done));
}

/// The cut of the wait of the `Open` in the queue of its lock, without a shutdown: the open fails
/// with `InUse`, and leaves nothing, and another open opens afterwards; and with the lock that
/// comes in the poll of the cut, the open opens.
#[tokio::test]
async fn an_open_that_stops_waiting_for_its_lock_is_in_use_and_another_open_opens_after_it() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let mut platform = TestPlatform::new(&server.transport());
    platform.stops = true;
    let mut page = Page::new(&platform);
    let gate = platform.gate.lock().await;
    let opening = page.send(TAB, open(dir.path()));
    assert!(page.quiet().await);
    page.dispatcher.get().unwrap().stop_waiting();
    let opened = page.reply(opening).await.result;
    assert!(matches!(opened, Err(ClientError::InUse(_))), "{opened:?}");
    // Nothing of it is left: no client, and every command is as before an open.
    assert!(platform.opened.lock().unwrap().is_none());
    let not_open = ClientError::Config("the client is not open yet".to_string());
    assert_eq!(page.call(TAB, Request::ClientId).await, Err(not_open));
    for request in on_room_commands(&room_id) {
        let closed = Err(ClientError::RoomClosed(room_id.clone()));
        assert_eq!(page.call(TAB, request.clone()).await, closed, "{request:?}");
    }
    // Another open, once the directory is free, opens.
    drop(gate);
    let opened = page.call(TAB, open(dir.path())).await;
    assert_eq!(opened, Ok(Answer::ClientId(platform.opened().client_id())));
    open_room(&mut page, TAB, &room_id).await;

    // The lock comes in the poll of the cut: the open opens.
    let other = tempdir().unwrap();
    let mut page = Page::new(&platform);
    let gate = platform.gate.lock().await;
    let opening = page.send(TAB, open(other.path()));
    assert!(page.quiet().await);
    drop(gate);
    page.dispatcher.get().unwrap().stop_waiting();
    let opened = page.reply(opening).await.result;
    assert_eq!(opened, Ok(Answer::ClientId(platform.opened().client_id())));
    open_room(&mut page, TAB, &room_id).await;
}

/// The platform tells that the directory is of the tab once it came, before it opens the client,
/// and the dispatcher gives it: not before an open, nor while the open waits, nor once an open
/// ended without it (one that stopped waiting, or that of a platform that does not tell it).
#[tokio::test]
async fn the_dispatcher_tells_that_the_directory_is_of_its_tab_once_its_platform_tells_it() {
    let (server, _) = notes().await;
    let dir = tempdir().unwrap();
    let mut platform = TestPlatform::new(&server.transport());
    platform.stops = true;
    let mut page = Page::new(&platform);
    let dispatcher = Arc::clone(&page.dispatcher);
    let granted = || dispatcher.get().unwrap().granted();
    let a_while = Duration::from_millis(100);
    assert!(!granted().await);
    // An open that stops waiting for its directory fails without it.
    let gate = platform.gate.lock().await;
    let opening = page.send(TAB, open(dir.path()));
    let mut told = pin!(granted());
    assert!(tokio::time::timeout(a_while, told.as_mut()).await.is_err());
    dispatcher.get().unwrap().stop_waiting();
    assert!(!told.await);
    let opened = page.reply(opening).await.result;
    assert!(matches!(opened, Err(ClientError::InUse(_))), "{opened:?}");
    assert!(!granted().await);
    // The next one, once its directory came, before it opens the client.
    let opening = page.send(TAB, open(dir.path()));
    let mut told = pin!(granted());
    assert!(tokio::time::timeout(a_while, told.as_mut()).await.is_err());
    let opens = platform.opens.lock().await;
    drop(gate);
    let told = tokio::time::timeout(Duration::from_secs(5), told).await;
    assert!(told.expect("Not told before the client opened"));
    assert!(!page.has_replied(opening));
    drop(opens);
    let opened = page.reply(opening).await.result;
    assert_eq!(opened, Ok(Answer::ClientId(platform.opened().client_id())));
    assert!(granted().await);
    // A platform that does not tell it, as the store in native.
    let other = tempdir().unwrap();
    let mut silent = TestPlatform::new(&server.transport());
    silent.tells = false;
    let page = opened_with(&silent, other.path()).await;
    assert!(!page.dispatcher.get().unwrap().granted().await);
}

// ---------------------------------------------------------------------------------------------
// The encoding

/// A value of each type, at random, with the edges of each.
fn value(rng: &mut Rng) -> Value {
    let int = |rng: &mut Rng| match rng.below(4) {
        0 => i64::MIN,
        1 => i64::MAX,
        2 => 0,
        _ => rng.next_u64() as i64,
    };
    match rng.below(8) {
        0 => Value::Null,
        1 => Value::Int(int(rng)),
        2 => Value::Float(match rng.below(6) {
            // A NaN with a payload, quiet or signaling, and of either sign.
            0 => f64::from_bits(0x7ff8_0000_dead_beef | (rng.next_u64() & (1 << 63))),
            1 => f64::from_bits(0x7ff0_0000_0000_0001 + rng.below(1 << 51)),
            2 => -0.0,
            3 => [
                f64::INFINITY,
                f64::NEG_INFINITY,
                f64::MIN_POSITIVE,
                f64::MAX,
            ][rng.below(4) as usize],
            _ => f64::from_bits(rng.next_u64()),
        }),
        3 => Value::Timestamp(int(rng)),
        4 => Value::String(text(rng).into()),
        5 => Value::Bool(rng.chance(50)),
        6 => Value::Bytes((0..rng.below(40)).map(|_| rng.next_u64() as u8).collect()),
        _ => Value::Uuid(rng.next_u64().to_le_bytes().repeat(2).try_into().unwrap()),
    }
}

/// A value of a page of each kind, at random, with the edges of each: a `number` and a `Date`
/// with any bits, a NaN with a payload too.
fn page_value(rng: &mut Rng) -> PageValue {
    match rng.below(8) {
        0 => PageValue::Null,
        1 => PageValue::Bool(rng.chance(50)),
        2 => PageValue::Number(f64::from_bits(rng.next_u64())),
        3 => PageValue::BigInt([i64::MIN, i64::MAX, rng.next_u64() as i64][rng.below(3) as usize]),
        4 => PageValue::String(text(rng)),
        5 => PageValue::Bytes((0..rng.below(40)).map(|_| rng.next_u64() as u8).collect()),
        6 => PageValue::Date(
            [f64::NAN, -8.64e15, f64::from_bits(rng.next_u64())][rng.below(3) as usize],
        ),
        _ => PageValue::Typed(value(rng)),
    }
}

/// The values of the page of up to 4 columns, at random.
fn page_columns<T: FromIterator<(String, PageValue)>>(rng: &mut Rng) -> T {
    (0..rng.below(5))
        .map(|column| (format!("{}{column}", text(rng)), page_value(rng)))
        .collect()
}

/// A text of up to 12 characters, ASCII or not.
fn text(rng: &mut Rng) -> String {
    let chars = [
        'a', 'Z', '0', ' ', '#', 'ñ', 'é', '€', '中', '🦀', '\u{7f}', '"',
    ];
    (0..rng.below(13))
        .map(|_| chars[rng.below(chars.len() as u64) as usize])
        .collect()
}

fn columns<T: FromIterator<(String, Value)>>(rng: &mut Rng) -> T {
    (0..rng.below(5))
        .map(|column| (format!("{}{column}", text(rng)), value(rng)))
        .collect()
}

fn room_id(rng: &mut Rng) -> RoomId {
    let chars = b"abcxyz0189-_";
    let id: String = (0..1 + rng.below(64))
        .map(|_| chars[rng.below(chars.len() as u64) as usize] as char)
        .collect();
    RoomId::new(id).unwrap()
}

fn bound(rng: &mut Rng) -> Bound<Key> {
    match rng.below(3) {
        0 => Bound::Unbounded,
        1 => Bound::Included(columns(rng)),
        _ => Bound::Excluded(columns(rng)),
    }
}

fn scan(rng: &mut Rng) -> Scan {
    Scan {
        start: bound(rng),
        end: bound(rng),
        direction: [Direction::Forward, Direction::Backward][rng.below(2) as usize],
        limit: rng.chance(50).then(|| rng.next_u64() as usize),
        columns: rng
            .chance(50)
            .then(|| (0..rng.below(4)).map(|_| text(rng)).collect()),
    }
}

fn page_scan(rng: &mut Rng) -> PageScan {
    let bound = |rng: &mut Rng| match rng.below(3) {
        0 => Bound::Unbounded,
        1 => Bound::Included(page_columns(rng)),
        _ => Bound::Excluded(page_columns(rng)),
    };
    PageScan {
        start: bound(rng),
        end: bound(rng),
        ..scan(rng).into()
    }
}

fn freshness(rng: &mut Rng) -> Freshness {
    [Freshness::Live, Freshness::Periodic, Freshness::Manual][rng.below(3) as usize]
}

fn duration(rng: &mut Rng) -> Duration {
    Duration::new(rng.next_u64(), rng.below(1_000_000_000) as u32)
}

fn dispatch_config(rng: &mut Rng) -> DispatchConfig {
    let client = ClientConfig {
        person: text(rng),
        write_timeout: duration(rng),
        backoff_base: duration(rng),
        backoff_max: duration(rng),
        max_snapshot_bytes: rng.next_u64(),
        precheck: rng.chance(50),
        freshness: freshness(rng),
        heartbeat_interval: duration(rng),
        retry_base: duration(rng),
        retry_max: duration(rng),
        events_retry: duration(rng),
    };
    DispatchConfig {
        client,
        server: text(rng),
        directory: text(rng),
        idle_timeout: duration(rng),
        max_streams: rng.next_u64() as u32,
        share: rng.chance(50),
    }
}

fn table(rng: &mut Rng) -> Table {
    Table {
        room_id: room_id(rng),
        name: text(rng),
    }
}

/// Each request, with values at random.
fn requests(rng: &mut Rng) -> Vec<Request> {
    let mut requests = vec![
        Request::Open(Box::new(dispatch_config(rng))),
        Request::ClientId,
        Request::Shutdown,
        Request::Left,
    ];
    let calls = [
        RoomCall::Open,
        RoomCall::Close,
        RoomCall::Discard,
        RoomCall::Status,
        RoomCall::Sync,
        RoomCall::SetFreshness(freshness(rng)),
    ];
    requests.extend(calls.map(|call| Request::Room(room_id(rng), call)));
    let calls = [
        TableCall::Get(page_columns(rng)),
        TableCall::Scan(page_scan(rng)),
        TableCall::Insert(page_columns(rng)),
        TableCall::Update(page_columns(rng), page_columns(rng)),
        TableCall::Delete(page_columns(rng)),
    ];
    requests.extend(calls.map(|call| Request::Table(table(rng), call)));
    requests.extend([
        Request::Watch(table(rng), Watch::Row(page_columns(rng))),
        Request::Watch(table(rng), Watch::Rows(scan(rng).into())),
        Request::Unwatch(rng.next_u64()),
        Request::Confirm(rng.next_u64()),
        Request::Token(rng.next_u64(), rng.chance(50).then(|| text(rng))),
        Request::Key(room_id(rng)),
        Request::RemoveKey(room_id(rng)),
    ]);
    requests
}

/// Each error of the client, with values at random.
fn errors(rng: &mut Rng) -> Vec<ClientError> {
    let violations = [
        Violation::Unique {
            constraint: text(rng),
        },
        Violation::ForeignKey {
            constraint: text(rng),
        },
        Violation::Restrict {
            constraint: text(rng),
        },
        Violation::Duplicate,
        Violation::NotOwner,
    ];
    let mut errors = vec![
        ClientError::Config(text(rng)),
        ClientError::Storage(text(rng)),
        ClientError::RoomClosed(room_id(rng)),
        ClientError::Network(text(rng)),
        ClientError::FailedClosed(room_id(rng)),
        ClientError::RowMissing,
        ClientError::OutcomeUnknown,
        ClientError::Validation(text(rng)),
        ClientError::InvalidOperation(text(rng)),
        ClientError::Crypto(text(rng)),
        ClientError::Decryption(text(rng)),
        ClientError::PrecheckFailed(Rejection::RowMissing),
        ClientError::Offline(room_id(rng)),
        ClientError::InUse(text(rng)),
    ];
    for violation in violations {
        errors.push(ClientError::ConstraintViolation(violation.clone()));
        errors.push(ClientError::PrecheckFailed(Rejection::Constraint(
            violation,
        )));
    }
    errors
}

/// Each answer, with values at random.
fn answers(rng: &mut Rng) -> Vec<Answer> {
    let worker = WorkerStatus {
        freshness: freshness(rng),
        effective: freshness(rng),
        stream_open: rng.chance(50),
        running: rng.chance(50),
        connected: [None, Some(false), Some(true)][rng.below(3) as usize],
        last_error: rng.chance(50).then(|| ClientError::Network(text(rng))),
    };
    let status = RoomStatus {
        head_seq: SequenceNumber::new(rng.next_u64()),
        epoch: rng.next_u64(),
        registered: rng.chance(50),
        failed_closed: rng.chance(50),
        writes_in_flight: rng.next_u64() as usize,
        retained: rng.next_u64() as usize,
        worker: rng.chance(50).then_some(worker),
        watches: rng.next_u64() as usize,
    };
    vec![
        Answer::Done,
        Answer::ClientId(client_id(rng)),
        Answer::Status(status),
        Answer::Row(rng.chance(50).then(|| columns(rng))),
        Answer::Rows((0..rng.below(4)).map(|_| columns(rng)).collect()),
        Answer::Key(columns(rng)),
        Answer::Subscription(rng.next_u64()),
    ]
}

fn client_id(rng: &mut Rng) -> ClientId {
    let person = text(rng).replace('\u{7f}', "");
    ClientId::new(format!("p{person}#{}", rng.next_u64())).unwrap()
}

/// Each notice, with values at random: a value of each answer and each error.
fn notices(rng: &mut Rng) -> Vec<Notice> {
    let results = (answers(rng).into_iter().map(Ok)).chain(errors(rng).into_iter().map(Err));
    let mut notices = Vec::from_iter(results.map(|value| Notice::Value {
        tab: rng.next_u64(),
        subscription: rng.next_u64(),
        value,
    }));
    notices.push(Notice::Ended {
        tab: rng.next_u64(),
        subscription: rng.next_u64(),
    });
    notices.push(Notice::Token {
        tab: rng.next_u64(),
        request: rng.next_u64(),
        client_id: client_id(rng),
        room_id: room_id(rng),
    });
    notices.push(Notice::Released {
        tab: rng.next_u64(),
        room_id: room_id(rng),
    });
    notices
}

/// `value` decoded from its encoding with `options`, which encodes it again to the same bytes: a
/// float keeps its bits, also a NaN with a payload and `-0.0`.
fn round_trip<T, O>(value: &T, options: O)
where
    T: serde::Serialize + serde::de::DeserializeOwned + PartialEq + std::fmt::Debug,
    O: bincode::Options + Copy,
{
    let bytes = options.serialize(value).unwrap();
    let decoded: T = options.deserialize(&bytes).unwrap();
    assert_eq!(&decoded, value);
    assert_eq!(options.serialize(&decoded).unwrap(), bytes, "{value:?}");
}

#[test]
fn every_command_reply_and_notice_goes_through_bincode_unchanged() {
    use bincode::Options;
    let mut rng = Rng::new(0x5eed_d15c);
    let fixint = bincode::DefaultOptions::new().with_fixint_encoding();
    let varint = bincode::DefaultOptions::new().with_varint_encoding();
    for _ in 0..200 {
        for request in requests(&mut rng) {
            let command = Command {
                tab: rng.next_u64(),
                id: rng.next_u64(),
                request,
            };
            round_trip(&command, fixint);
            round_trip(&command, varint);
        }
        let results =
            (answers(&mut rng).into_iter().map(Ok)).chain(errors(&mut rng).into_iter().map(Err));
        for result in results {
            let reply = Message::Reply(Reply {
                tab: rng.next_u64(),
                id: rng.next_u64(),
                result,
            });
            round_trip(&reply, fixint);
            round_trip(&reply, varint);
        }
        for notice in notices(&mut rng) {
            let notice = Message::Notice(notice);
            round_trip(&notice, fixint);
            round_trip(&notice, varint);
        }
    }
}

/// Each message of the dispatcher, with values at random: a reply with each answer and each
/// error, and each notice.
fn messages(rng: &mut Rng) -> Vec<Message> {
    let results = (answers(rng).into_iter().map(Ok)).chain(errors(rng).into_iter().map(Err));
    let mut messages = Vec::from_iter(results.map(|result| {
        Message::Reply(Reply {
            tab: rng.next_u64(),
            id: rng.next_u64(),
            result,
        })
    }));
    messages.extend(notices(rng).into_iter().map(Message::Notice));
    messages
}

/// The tab and the id that the codec gives a command whose request does not decode.
fn undecodable(bytes: &[u8], length: usize) -> Option<(u64, u64)> {
    let decoded = decode_command(bytes, length as u64);
    let undecodable = decoded.expect_err("it decodes");
    assert!(!undecodable.why.is_empty());
    undecodable.to
}

#[test]
fn every_command_and_message_goes_through_the_codec_of_the_entry_point_unchanged() {
    let mut rng = Rng::new(0xc0de_c0de);
    for _ in 0..200 {
        for request in requests(&mut rng) {
            let command = Command {
                tab: rng.next_u64(),
                id: rng.next_u64(),
                request,
            };
            let bytes = encode_command(&command);
            // Its tab and its id first, each in 8 bytes, little-endian.
            assert_eq!(bytes[..8], command.tab.to_le_bytes());
            assert_eq!(bytes[8..16], command.id.to_le_bytes());
            let decoded = decode_command(&bytes, bytes.len() as u64).unwrap();
            assert_eq!(decoded, command);
            assert_eq!(encode_command(&decoded), bytes, "{command:?}");
        }
        for message in messages(&mut rng) {
            let bytes = encode_message(&message);
            let decoded = decode_message(&bytes).unwrap();
            assert_eq!(decoded, message);
            assert_eq!(encode_message(&decoded), bytes, "{message:?}");
        }
    }
}

/// A command cut anywhere, or with bytes left over, does not decode: its error goes to its tab
/// and its id once it has them, and one shorter than them has none. A message too.
#[test]
fn a_command_cut_short_or_with_bytes_left_over_does_not_decode_and_keeps_its_tab_and_its_id() {
    let mut rng = Rng::new(0x5eed_c0de);
    for request in requests(&mut rng) {
        let command = Command {
            tab: 7,
            id: 42,
            request,
        };
        let bytes = encode_command(&command);
        for cut in 0..bytes.len() {
            let to = undecodable(&bytes[..cut], cut);
            assert_eq!(
                to,
                (cut >= 16).then_some((7, 42)),
                "{command:?} cut at {cut}"
            );
        }
        for extra in [&[0][..], &[1, 2, 3], &bytes[16..]] {
            let longer = [&bytes[..], extra].concat();
            assert_eq!(undecodable(&longer, longer.len()), Some((7, 42)));
        }
    }
    for message in messages(&mut rng) {
        let bytes = encode_message(&message);
        for cut in 0..bytes.len() {
            assert!(
                decode_message(&bytes[..cut]).is_err(),
                "{message:?} cut at {cut}"
            );
        }
        assert!(decode_message(&[&bytes[..], &[0]].concat()).is_err());
    }
}

/// A command longer than its limit does not decode, from its first 16 bytes; one of the limit
/// decodes as any other.
#[test]
fn a_command_longer_than_its_limit_does_not_decode_and_keeps_its_tab_and_its_id() {
    let command = Command {
        tab: 3,
        id: 9,
        request: Request::ClientId,
    };
    let bytes = encode_command(&command);
    // The limit is 32 MiB, written as a number: changing it changes what a page may send.
    assert_eq!(MAX_COMMAND_BYTES, 33_554_432);
    for too_long in [33_554_433, 1 << 32, u64::MAX] {
        let refused = decode_command(&bytes[..16], too_long).unwrap_err();
        assert_eq!(refused.to, Some((3, 9)));
        assert!(refused.why.contains(&too_long.to_string()), "{refused:?}");
    }
    assert_eq!(decode_command(&bytes, 33_554_432), Ok(command));
}

/// `count` columns of their own, with the value `Null`.
fn null_columns<T: FromIterator<(String, Value)>>(count: usize) -> T {
    (0..count)
        .map(|at| (format!("{at:x}"), Value::Null))
        .collect()
}

/// A row, a key and the names of the columns of a scan decode with as many elements as a table
/// has columns, and not with one more: also a key in the bound of a scan, and the changes of an
/// update.
#[test]
fn a_command_decodes_with_as_many_columns_as_a_table_has_and_not_with_one_more() {
    use zemdb_core::schema::MAX_COLUMNS;
    let table = Table {
        room_id: RoomId::new("room-a").unwrap(),
        name: "notes".to_string(),
    };
    let names = |count: usize| (0..count).map(|at| format!("{at:x}")).collect();
    let requests = |count: usize| {
        let on_table = |call| Request::Table(table.clone(), call);
        [
            on_table(TableCall::Insert(null_columns(count))),
            on_table(TableCall::Get(null_columns(count))),
            on_table(TableCall::Update(Key::new().into(), null_columns(count))),
            on_table(TableCall::Scan(
                Scan {
                    start: Bound::Included(null_columns(count)),
                    ..Scan::new()
                }
                .into(),
            )),
            on_table(TableCall::Scan(
                Scan {
                    columns: Some(names(count)),
                    ..Scan::new()
                }
                .into(),
            )),
            Request::Watch(table.clone(), Watch::Row(null_columns(count))),
        ]
    };
    for (full, more) in requests(MAX_COLUMNS)
        .into_iter()
        .zip(requests(MAX_COLUMNS + 1))
    {
        let command = Command {
            tab: 4,
            id: 5,
            request: full,
        };
        let bytes = encode_command(&command);
        assert_eq!(decode_command(&bytes, bytes.len() as u64), Ok(command));
        let bytes = encode_command(&Command {
            tab: 4,
            id: 5,
            request: more,
        });
        let refused = decode_command(&bytes, bytes.len() as u64).unwrap_err();
        assert_eq!(refused.to, Some((4, 5)), "{refused:?}");
        assert!(refused.why.contains("65535"), "{refused:?}");
    }
}

/// A row, a key or the names of a scan that declare more elements than a table has columns, and
/// bring fewer, do not decode by the limit, before they read any: not by the end of the bytes.
#[test]
fn a_command_that_declares_more_columns_than_a_table_has_does_not_decode_by_the_limit() {
    let table = Table {
        room_id: RoomId::new("room-a").unwrap(),
        name: "notes".to_string(),
    };
    let row = Row::new().with("q", Value::Null);
    let key = Key::new().with("q", Value::Null);
    let names = Scan {
        columns: Some(vec!["q".to_string()]),
        ..Scan::new()
    };
    for call in [
        TableCall::Insert(row.into()),
        TableCall::Get(key.into()),
        TableCall::Scan(names.into()),
    ] {
        let bytes = encode_command(&Command {
            tab: 4,
            id: 5,
            request: Request::Table(table.clone(), call),
        });
        // The collection of one element, `q`, declares 65536.
        let at = bytes.windows(3).position(|w| w == [1, 1, b'q']).unwrap();
        let declared = [
            &bytes[..at],
            &[252],
            &65_536u32.to_le_bytes(),
            &bytes[at + 1..],
        ]
        .concat();
        let refused = decode_command(&declared, declared.len() as u64).unwrap_err();
        assert_eq!(refused.to, Some((4, 5)), "{refused:?}");
        assert!(refused.why.contains("65535"), "{refused:?}");
    }
}

/// In a format that does not say how many elements a collection has, as JSON, a row, a key and
/// the names of a scan deserialize with as many elements as a table has columns, and not with one
/// more: they are counted as they are read.
#[test]
fn a_collection_without_its_length_deserializes_with_as_many_columns_as_a_table_has() {
    use zemdb_core::schema::MAX_COLUMNS;
    for count in [MAX_COLUMNS, MAX_COLUMNS + 1] {
        let row: Row = null_columns(count);
        let key: Key = null_columns(count);
        let names = Scan {
            columns: Some((0..count).map(|at| format!("{at:x}")).collect()),
            ..Scan::new()
        };
        let row_again = serde_json::from_str::<Row>(&serde_json::to_string(&row).unwrap());
        let key_again = serde_json::from_str::<Key>(&serde_json::to_string(&key).unwrap());
        let names_again = serde_json::from_str::<Scan>(&serde_json::to_string(&names).unwrap());
        if count == MAX_COLUMNS {
            assert_eq!(row_again.unwrap(), row);
            assert_eq!(key_again.unwrap(), key);
            assert_eq!(names_again.unwrap(), names);
        } else {
            for refused in [
                row_again.map(drop),
                key_again.map(drop),
                names_again.map(drop),
            ] {
                let refused = refused.unwrap_err().to_string();
                assert!(refused.contains("65535"), "{refused}");
            }
        }
    }
}

/// The bytes of some commands and messages, written out: a change of the codec, of the order of
/// the variants or of the fields of what it carries, changes them, and with it what a page of
/// another build would read. The page and its Worker are of one build.
#[test]
fn the_bytes_of_the_codec_are_these() {
    let room_id = RoomId::new("room-a").unwrap();
    let table = Table {
        room_id: room_id.clone(),
        name: "t".to_string(),
    };
    let open = Command {
        tab: 1,
        id: 2,
        request: Request::Open(Box::new(DispatchConfig::new("ana", "/", "d"))),
    };
    let row = Row::new()
        .with("a", Value::Int(-1))
        .with("b", Value::Float(-0.0))
        .with("c", Value::from("ñ"))
        .with("d", Value::Bytes(vec![0, 255].into()))
        .with("e", Value::Bool(true))
        .with("f", Value::Null)
        .with("g", Value::Timestamp(i64::MIN))
        .with("h", Value::Uuid([7; 16]));
    let insert = Command {
        tab: 3,
        id: 300,
        request: Request::Table(table.clone(), TableCall::Insert(row.into())),
    };
    let page_row = PageRow::new()
        .with("a", PageValue::Null)
        .with("b", PageValue::Bool(true))
        .with("c", PageValue::Number(-0.0))
        .with("d", PageValue::BigInt(i64::MIN))
        .with("e", PageValue::String("ñ".to_string()))
        .with("f", PageValue::Bytes(vec![0, 255]))
        .with("g", PageValue::Date(f64::NAN));
    let page_insert = Command {
        tab: 3,
        id: 301,
        request: Request::Table(table, TableCall::Insert(page_row)),
    };
    let reply = Message::Reply(Reply {
        tab: 1,
        id: 2,
        result: Err(ClientError::RoomClosed(room_id.clone())),
    });
    let notice = Message::Notice(Notice::Token {
        tab: 1,
        request: 9,
        client_id: ClientId::new("ana#7").unwrap(),
        room_id,
    });
    let hex = |bytes: Vec<u8>| {
        bytes
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    };
    assert_eq!(hex(encode_command(&open)), OPEN_BYTES);
    assert_eq!(hex(encode_command(&insert)), INSERT_BYTES);
    assert_eq!(hex(encode_command(&page_insert)), PAGE_INSERT_BYTES);
    assert_eq!(hex(encode_message(&reply)), REPLY_BYTES);
    assert_eq!(hex(encode_message(&notice)), NOTICE_BYTES);
}

const OPEN_BYTES: &str = "010000000000000002000000000000000003616e611e0000fc00e1f5050500fc0000002001011e0001001e00fb580200012f01643c000200";
const INSERT_BYTES: &str = "03000000000000002c010000000000000406726f6f6d2d610174020801610701010162070200000000000000800163070402c3b1016407060200ff01650705010166070001670703fdffffffffffffffff0168070707070707070707070707070707070707";
const PAGE_INSERT_BYTES: &str = "03000000000000002d010000000000000406726f6f6d2d6101740207016100016201010163020000000000000080016403fdffffffffffffffff01650402c3b10166050200ff016706000000000000f87f";
const REPLY_BYTES: &str = "000102010206726f6f6d2d61";
const NOTICE_BYTES: &str = "0102010905616e61233706726f6f6d2d61";

/// `bytes` with the first `[len, ..marked]` in them, the length of a string, of bytes or of a
/// sequence followed by its elements, declaring `declared` instead, as a varint of `bincode`.
fn declaring(bytes: &[u8], len: u8, marked: &[u8], declared: u64) -> Vec<u8> {
    let window = [&[len][..], marked].concat();
    let at = (0..bytes.len())
        .find(|at| bytes[*at..].starts_with(&window))
        .expect("the length is not there");
    let varint = [&[253][..], &declared.to_le_bytes()].concat();
    [&bytes[..at], &varint[..], &bytes[at + 1..]].concat()
}

/// A length that a command or a message declares beyond what it holds (that of a string, of the
/// bytes of a value, of the columns of a scan, of a row, of the rows of a reply) does not decode,
/// without a panic: the codec never reserves what it declares, which the largest of them could
/// not get.
#[test]
fn a_length_beyond_what_a_command_holds_does_not_decode_and_reserves_nothing_of_it() {
    let table = Table {
        room_id: RoomId::new("room-a").unwrap(),
        name: "notes".to_string(),
    };
    let row = Row::new().with("blob", Value::Bytes(vec![0xab; 3].into()));
    let text = Row::new().with("text", Value::from("\u{1f980}xyz"));
    let columns = Scan {
        columns: Some(vec!["qqq".to_string()]),
        ..Scan::new()
    };
    let crab = "\u{1f980}xyz".as_bytes();
    let cases: [(Request, u8, &[u8]); 4] = [
        (
            Request::Table(table.clone(), TableCall::Insert(row.clone().into())),
            3,
            &[0xab; 3],
        ),
        (
            Request::Table(table.clone(), TableCall::Insert(text.into())),
            7,
            crab,
        ),
        (
            Request::Table(table.clone(), TableCall::Scan(columns.into())),
            1,
            &[3, b'q'],
        ),
        (
            Request::Table(table, TableCall::Insert(row.into())),
            1,
            &[4, b'b'],
        ),
    ];
    for (request, len, marked) in cases {
        let command = Command {
            tab: 5,
            id: 6,
            request,
        };
        let bytes = encode_command(&command);
        for declared in [
            u64::MAX,
            1 << 62,
            1 << 40,
            u64::from(u32::MAX),
            1 << 20,
            251,
        ] {
            let huge = declaring(&bytes, len, marked, declared);
            assert_eq!(undecodable(&huge, huge.len()), Some((5, 6)), "{command:?}");
        }
    }
    let rows = Answer::Rows(vec![
        Row::new().with("blob", Value::Bytes(vec![0xcd; 2].into()))
    ]);
    let message = Message::Reply(Reply {
        tab: 1,
        id: 2,
        result: Ok(rows),
    });
    let bytes = encode_message(&message);
    for (len, marked) in [(2, &[0xcd, 0xcd][..]), (1, &[1, 4, b'b'][..])] {
        for declared in [u64::MAX, 1 << 62, 1 << 40, 1 << 20] {
            assert!(decode_message(&declaring(&bytes, len, marked, declared)).is_err());
        }
    }
}

/// Bytes at random, and commands and messages with bytes changed at random, decode or not, never
/// with a panic, and a command of 16 bytes or more keeps its tab and its id.
#[test]
fn bytes_at_random_never_make_the_codec_panic() {
    let mut rng = Rng::new(0xbad_c0de);
    let random =
        |rng: &mut Rng, len: u64| -> Vec<u8> { (0..len).map(|_| rng.next_u64() as u8).collect() };
    for _ in 0..20_000 {
        let len = rng.below(200);
        let bytes = random(&mut rng, len);
        match decode_command(&bytes, bytes.len() as u64) {
            Ok(command) => {
                let again = encode_command(&command);
                assert_eq!(decode_command(&again, again.len() as u64), Ok(command));
            }
            Err(Undecodable { to, .. }) => assert_eq!(to.is_some(), bytes.len() >= 16),
        }
        drop(decode_message(&bytes));
    }
    for _ in 0..50 {
        let (requests, messages) = (requests(&mut rng), messages(&mut rng));
        let commands = (requests.into_iter()).map(|request| Command {
            tab: 1,
            id: 2,
            request,
        });
        let encoded = (commands.map(|command| encode_command(&command)))
            .chain(messages.iter().map(encode_message));
        for bytes in encoded.collect::<Vec<_>>() {
            for _ in 0..20 {
                let mut changed = bytes.clone();
                for _ in 0..1 + rng.below(4) {
                    let at = rng.below(changed.len() as u64) as usize;
                    changed[at] = rng.next_u64() as u8;
                }
                drop(decode_command(&changed, changed.len() as u64));
                drop(decode_message(&changed));
            }
        }
    }
}

#[test]
fn the_values_at_random_hold_the_edges_of_each_type() {
    // The generator of the round trips reaches a NaN with a payload, `-0.0` and the edges of
    // `i64`, so the round trip goes through each.
    let mut rng = Rng::new(0x5eed_d15c);
    let values: Vec<Value> = (0..2000).map(|_| value(&mut rng)).collect();
    let float = |test: fn(f64) -> bool| {
        (values.iter()).any(|value| matches!(value, Value::Float(float) if test(*float)))
    };
    assert!(float(
        |float| float.is_nan() && float.to_bits() & 0xffff_ffff == 0xdead_beef
    ));
    assert!(float(|float| float == 0.0 && float.is_sign_negative()));
    for int in [i64::MIN, i64::MAX] {
        assert!(values.contains(&Value::Int(int)));
        assert!(values.contains(&Value::Timestamp(int)));
    }
}

// ---------------------------------------------------------------------------------------------
// The version of the protocol between the tabs

/// `examples`, one of each variant of their type, in the order of `variant`, which names each
/// variant in a `match` without a wildcard: a new variant does not compile without its number, nor
/// passes without its example.
fn each<T>(examples: Vec<T>, variant: fn(&T) -> usize) -> Vec<T> {
    let numbers = Vec::from_iter(examples.iter().map(variant));
    assert_eq!(numbers, Vec::from_iter(0..examples.len()));
    examples
}

fn every_value() -> Vec<Value> {
    let examples = vec![
        Value::Null,
        Value::Int(-1),
        Value::Float(-0.5),
        Value::Timestamp(i64::MIN),
        Value::from("ñ"),
        Value::Bool(true),
        Value::Bytes(vec![0, 255].into()),
        Value::Uuid([7; 16]),
    ];
    each(examples, |value| match value {
        Value::Null => 0,
        Value::Int(_) => 1,
        Value::Float(_) => 2,
        Value::Timestamp(_) => 3,
        Value::String(_) => 4,
        Value::Bool(_) => 5,
        Value::Bytes(_) => 6,
        Value::Uuid(_) => 7,
    })
}

/// A row with a column of each value.
fn every_column() -> Row {
    let values = every_value().into_iter().enumerate();
    values
        .map(|(column, value)| (format!("c{column}"), value))
        .collect()
}

/// A value of the page of each case, with one of each typed value among the typed ones.
fn every_page_value() -> Vec<PageValue> {
    let examples = vec![
        PageValue::Null,
        PageValue::Bool(true),
        PageValue::Number(-0.5),
        PageValue::BigInt(i64::MIN),
        PageValue::String("ñ".to_string()),
        PageValue::Bytes(vec![0, 255]),
        PageValue::Date(-8.64e15),
        PageValue::Typed(Value::Null),
    ];
    let mut examples = each(examples, |value| match value {
        PageValue::Null => 0,
        PageValue::Bool(_) => 1,
        PageValue::Number(_) => 2,
        PageValue::BigInt(_) => 3,
        PageValue::String(_) => 4,
        PageValue::Bytes(_) => 5,
        PageValue::Date(_) => 6,
        PageValue::Typed(_) => 7,
    });
    examples.extend(every_value().into_iter().skip(1).map(PageValue::Typed));
    examples
}

/// A row of the page with a column of each value of the page.
fn every_page_column() -> PageRow {
    let values = every_page_value().into_iter().enumerate();
    values
        .map(|(column, value)| (format!("c{column}"), value))
        .collect()
}

fn every_freshness() -> Vec<Freshness> {
    let examples = vec![Freshness::Live, Freshness::Periodic, Freshness::Manual];
    each(examples, |freshness| match freshness {
        Freshness::Live => 0,
        Freshness::Periodic => 1,
        Freshness::Manual => 2,
    })
}

/// Two scans, between them with each bound, each direction, and each field with and without a
/// value.
fn every_scan() -> Vec<Scan> {
    let directions = each(
        vec![Direction::Forward, Direction::Backward],
        |direction| match direction {
            Direction::Forward => 0,
            Direction::Backward => 1,
        },
    );
    let bounds = each(
        vec![
            Bound::Included(key(1, "ana")),
            Bound::Excluded(key(2, "bob")),
            Bound::Unbounded,
        ],
        |bound| match bound {
            Bound::Included(_) => 0,
            Bound::Excluded(_) => 1,
            Bound::Unbounded => 2,
        },
    );
    vec![
        Scan {
            start: bounds[0].clone(),
            end: bounds[1].clone(),
            direction: directions[0],
            limit: Some(3),
            columns: Some(vec!["text".to_string()]),
        },
        Scan {
            start: bounds[2].clone(),
            end: bounds[2].clone(),
            direction: directions[1],
            limit: None,
            columns: None,
        },
    ]
}

/// A configuration with a value of its own in each field.
fn every_config() -> DispatchConfig {
    let second = |seconds| Duration::new(seconds, 7);
    let client = ClientConfig {
        person: "ana".to_string(),
        write_timeout: second(1),
        backoff_base: second(2),
        backoff_max: second(3),
        max_snapshot_bytes: 4,
        precheck: false,
        freshness: Freshness::Live,
        heartbeat_interval: second(5),
        retry_base: second(6),
        retry_max: second(7),
        events_retry: second(8),
    };
    DispatchConfig {
        client,
        server: "/zemdb".to_string(),
        directory: "d".to_string(),
        idle_timeout: second(9),
        max_streams: 10,
        share: true,
    }
}

fn every_request() -> Vec<Request> {
    let room_id = RoomId::new("room-a").unwrap();
    let table = notes_of(&room_id);
    let scans = every_scan();
    let room_calls = vec![
        RoomCall::Open,
        RoomCall::Close,
        RoomCall::Discard,
        RoomCall::Status,
        RoomCall::Sync,
        RoomCall::SetFreshness(Freshness::Live),
    ];
    let mut room_calls = each(room_calls, |call| match call {
        RoomCall::Open => 0,
        RoomCall::Close => 1,
        RoomCall::Discard => 2,
        RoomCall::Status => 3,
        RoomCall::Sync => 4,
        RoomCall::SetFreshness(_) => 5,
    });
    room_calls.extend(every_freshness().into_iter().map(RoomCall::SetFreshness));
    let table_calls = vec![
        TableCall::Get(key(1, "ana").into()),
        TableCall::Scan(scans[0].clone().into()),
        TableCall::Insert(every_page_column()),
        TableCall::Update(key(1, "ana").into(), every_page_column()),
        TableCall::Delete(key(1, "ana").into()),
    ];
    let table_calls = each(table_calls, |call| match call {
        TableCall::Get(_) => 0,
        TableCall::Scan(_) => 1,
        TableCall::Insert(_) => 2,
        TableCall::Update(..) => 3,
        TableCall::Delete(_) => 4,
    });
    let watches = vec![
        Watch::Row(key(1, "ana").into()),
        Watch::Rows(scans[1].clone().into()),
    ];
    let watches = each(watches, |watch| match watch {
        Watch::Row(_) => 0,
        Watch::Rows(_) => 1,
    });
    let requests = vec![
        Request::Open(Box::new(every_config())),
        Request::ClientId,
        Request::Shutdown,
        Request::Room(room_id.clone(), RoomCall::Open),
        Request::Table(table.clone(), TableCall::Get(key(1, "ana").into())),
        Request::Watch(table.clone(), Watch::Row(key(1, "ana").into())),
        Request::Unwatch(11),
        Request::Confirm(12),
        Request::Token(13, Some("v1.token".to_string())),
        Request::Left,
        Request::Key(room_id.clone()),
        Request::RemoveKey(room_id.clone()),
    ];
    let mut requests = each(requests, |request| match request {
        Request::Open(_) => 0,
        Request::ClientId => 1,
        Request::Shutdown => 2,
        Request::Room(..) => 3,
        Request::Table(..) => 4,
        Request::Watch(..) => 5,
        Request::Unwatch(_) => 6,
        Request::Confirm(_) => 7,
        Request::Token(..) => 8,
        Request::Left => 9,
        Request::Key(_) => 10,
        Request::RemoveKey(_) => 11,
    });
    requests.push(Request::Token(14, None));
    requests.extend(room_calls.into_iter().map(|call| on_room(&room_id, call)));
    requests.extend(table_calls.into_iter().map(|call| on_notes(&room_id, call)));
    requests.extend(
        watches
            .into_iter()
            .map(|watch| Request::Watch(table.clone(), watch)),
    );
    requests
}

fn every_violation() -> Vec<Violation> {
    let constraint = || "notes_text".to_string();
    let violations = vec![
        Violation::Unique {
            constraint: constraint(),
        },
        Violation::ForeignKey {
            constraint: constraint(),
        },
        Violation::Restrict {
            constraint: constraint(),
        },
        Violation::Duplicate,
        Violation::NotOwner,
    ];
    each(violations, |violation| match violation {
        Violation::Unique { .. } => 0,
        Violation::ForeignKey { .. } => 1,
        Violation::Restrict { .. } => 2,
        Violation::Duplicate => 3,
        Violation::NotOwner => 4,
    })
}

fn every_error() -> Vec<ClientError> {
    let room_id = RoomId::new("room-a").unwrap();
    let text = || "why".to_string();
    let rejections = vec![
        Rejection::Constraint(Violation::Duplicate),
        Rejection::RowMissing,
    ];
    let rejections = each(rejections, |rejection| match rejection {
        Rejection::Constraint(_) => 0,
        Rejection::RowMissing => 1,
    });
    let errors = vec![
        ClientError::Config(text()),
        ClientError::Storage(text()),
        ClientError::RoomClosed(room_id.clone()),
        ClientError::Network(text()),
        ClientError::FailedClosed(room_id.clone()),
        ClientError::RowMissing,
        ClientError::OutcomeUnknown,
        ClientError::Validation(text()),
        ClientError::ConstraintViolation(Violation::NotOwner),
        ClientError::InvalidOperation(text()),
        ClientError::Crypto(text()),
        ClientError::Decryption(text()),
        ClientError::PrecheckFailed(Rejection::RowMissing),
        ClientError::Offline(room_id.clone()),
        ClientError::InUse(text()),
    ];
    let mut errors = each(errors, |error| match error {
        ClientError::Config(_) => 0,
        ClientError::Storage(_) => 1,
        ClientError::RoomClosed(_) => 2,
        ClientError::Network(_) => 3,
        ClientError::FailedClosed(_) => 4,
        ClientError::RowMissing => 5,
        ClientError::OutcomeUnknown => 6,
        ClientError::Validation(_) => 7,
        ClientError::ConstraintViolation(_) => 8,
        ClientError::InvalidOperation(_) => 9,
        ClientError::Crypto(_) => 10,
        ClientError::Decryption(_) => 11,
        ClientError::PrecheckFailed(_) => 12,
        ClientError::Offline(_) => 13,
        ClientError::InUse(_) => 14,
    });
    errors.extend(
        every_violation()
            .into_iter()
            .map(ClientError::ConstraintViolation),
    );
    errors.extend(rejections.into_iter().map(ClientError::PrecheckFailed));
    errors
}

fn every_answer() -> Vec<Answer> {
    let worker = WorkerStatus {
        freshness: Freshness::Live,
        effective: Freshness::Periodic,
        stream_open: true,
        running: false,
        connected: Some(true),
        last_error: Some(ClientError::Network("down".to_string())),
    };
    let status = RoomStatus {
        head_seq: SequenceNumber::new(1),
        epoch: 2,
        registered: true,
        failed_closed: false,
        writes_in_flight: 3,
        retained: 4,
        worker: Some(worker),
        watches: 5,
    };
    let answers = vec![
        Answer::Done,
        Answer::ClientId(ClientId::new("ana#7").unwrap()),
        Answer::Status(status),
        Answer::Row(Some(every_column())),
        Answer::Rows(vec![every_column(), note(1, "bob", "Hello")]),
        Answer::Key(key(1, "ana")),
        Answer::Subscription(6),
    ];
    let mut answers = each(answers, |answer| match answer {
        Answer::Done => 0,
        Answer::ClientId(_) => 1,
        Answer::Status(_) => 2,
        Answer::Row(_) => 3,
        Answer::Rows(_) => 4,
        Answer::Key(_) => 5,
        Answer::Subscription(_) => 6,
    });
    answers.push(Answer::Row(None));
    answers
}

fn every_message() -> Vec<Message> {
    let room_id = RoomId::new("room-a").unwrap();
    let notices = vec![
        Notice::Value {
            tab: 1,
            subscription: 2,
            value: Ok(Answer::Done),
        },
        Notice::Ended {
            tab: 1,
            subscription: 2,
        },
        Notice::Token {
            tab: 1,
            request: 3,
            client_id: ClientId::new("ana#7").unwrap(),
            room_id: room_id.clone(),
        },
        Notice::Released { tab: 1, room_id },
    ];
    let notices = each(notices, |notice| match notice {
        Notice::Value { .. } => 0,
        Notice::Ended { .. } => 1,
        Notice::Token { .. } => 2,
        Notice::Released { .. } => 3,
    });
    let results = (every_answer().into_iter().map(Ok)).chain(every_error().into_iter().map(Err));
    let reply = |result| Reply {
        tab: 4,
        id: 5,
        result,
    };
    let messages = vec![
        Message::Reply(reply(Ok(Answer::Done))),
        Message::Notice(notices[0].clone()),
    ];
    let mut messages = each(messages, |message| match message {
        Message::Reply(_) => 0,
        Message::Notice(_) => 1,
    });
    messages.extend(results.map(|result| Message::Reply(reply(result))));
    messages.extend(notices.into_iter().map(Message::Notice));
    messages
}

/// The hash (BLAKE3) of the bytes of the examples of the codec, for each version of the protocol
/// between the tabs, from the first: a change of the bytes is a version of its own.
const VERSIONS: &[(u32, &str)] = &[
    (
        1,
        "20e7db188e97382ef927a23fba37142341232b07158b5c7e6310934b1ecac093",
    ),
    (
        2,
        "edf69b84c2a0eb6d5be1ebcce9724537b79c116d6980222fc8418a5ac4fb72b3",
    ),
];

#[test]
fn the_version_of_the_protocol_between_the_tabs_names_the_bytes_of_the_codec() {
    let mut bytes = Vec::new();
    for (id, request) in (1..).zip(every_request()) {
        bytes.extend(encode_command(&Command {
            tab: 7,
            id,
            request,
        }));
    }
    for message in every_message() {
        bytes.extend(encode_message(&message));
    }
    let hash = blake3::hash(&bytes).to_hex().to_string();
    let versions = Vec::from_iter(VERSIONS.iter().map(|(version, _)| *version));
    assert_eq!(versions, Vec::from_iter(1..=TABS_PROTOCOL_VERSION));
    let (_, named) = VERSIONS[VERSIONS.len() - 1];
    let changed = "the bytes of the codec changed: a new version, with its hash";
    assert_eq!(hash, named, "{changed}");
}

// ---------------------------------------------------------------------------------------------
// The values of a page

/// Table `measures`, keyed by an int `id`, with a float `x` and a nullable timestamp `at`.
fn measures_schema() -> Schema {
    let measures = TableSchema::builder("measures")
        .primary_key("id", DataType::Int)
        .column("x", DataType::Float)
        .nullable_column("at", DataType::Timestamp);
    Schema::builder().table(measures).build()
}

/// A page with the room `room-m` of [`measures_schema`] open in [`TAB`].
async fn measured(server: &TestServer, dir: &Path) -> (Page, RoomId) {
    let room_id = server
        .create_room_with("room-m", "measures", measures_schema())
        .await;
    let (mut page, _, _) = opened(server, dir).await;
    open_room(&mut page, TAB, &room_id).await;
    (page, room_id)
}

fn on_measures(room_id: &RoomId, call: TableCall) -> Request {
    let table = Table {
        room_id: room_id.clone(),
        name: "measures".to_string(),
    };
    Request::Table(table, call)
}

/// The key of the page of the measure `id`, as a `number`.
fn measure_key(id: f64) -> PageKey {
    PageKey::new().with("id", PageValue::Number(id))
}

#[tokio::test]
async fn the_values_of_a_page_are_resolved_against_the_schema_and_a_minus_zero_is_written_as_zero()
{
    let server = TestServer::new();
    let dir = tempdir().unwrap();
    let (mut page, room_id) = measured(&server, dir.path()).await;
    let row = PageRow::new()
        .with("id", PageValue::Number(1.0))
        .with("x", PageValue::Number(-0.0))
        .with("at", PageValue::Date(-8.64e15));
    let written = page.call(TAB, on_measures(&room_id, TableCall::Insert(row)));
    assert_eq!(written.await, Ok(Answer::Key(Key::new().with("id", 1))));
    let read = page.call(TAB, on_measures(&room_id, TableCall::Get(measure_key(1.0))));
    let Ok(Answer::Row(Some(read))) = read.await else {
        panic!("no row");
    };
    let Some(Value::Float(x)) = read.get("x") else {
        panic!("{read:?}");
    };
    assert_eq!(x.to_bits(), 0.0_f64.to_bits(), "-0 is written as 0");
    assert_eq!(
        read.get("at"),
        Some(&Value::Timestamp(-8_640_000_000_000_000))
    );
    // The rows of a scan whose bounds are of the page, and an update and a delete of its keys.
    let scan = PageScan {
        start: Bound::Included(measure_key(1.0)),
        end: Bound::Included(PageKey::new().with("id", PageValue::BigInt(1))),
        ..Scan::new().into()
    };
    let scanned = page
        .call(TAB, on_measures(&room_id, TableCall::Scan(scan)))
        .await;
    assert_eq!(scanned, Ok(Answer::Rows(vec![read])));
    let changes = PageRow::new().with("x", PageValue::Number(2.5));
    let update = TableCall::Update(measure_key(1.0), changes);
    assert_eq!(
        page.call(TAB, on_measures(&room_id, update)).await,
        Ok(Answer::Done)
    );
    let delete = TableCall::Delete(PageKey::new().with("id", PageValue::BigInt(1)));
    assert_eq!(
        page.call(TAB, on_measures(&room_id, delete)).await,
        Ok(Answer::Done)
    );
    // A value that its column does not take is `InvalidOperation`, which names the table and the
    // column, and sends nothing.
    for (column, value) in [
        ("id", PageValue::Number(1.5)),
        ("x", PageValue::BigInt(2)),
        ("at", PageValue::Date(f64::NAN)),
        ("x", PageValue::String("2".to_string())),
    ] {
        let row = PageRow::new()
            .with("id", PageValue::Number(2.0))
            .with("x", PageValue::Number(1.0))
            .with(column, value);
        let written = page
            .call(TAB, on_measures(&room_id, TableCall::Insert(row)))
            .await;
        let Err(ClientError::InvalidOperation(message)) = written else {
            panic!("{written:?}");
        };
        assert!(message.contains("'measures'"), "{message}");
        assert!(message.contains(&format!("'{column}'")), "{message}");
    }
    let read = page.call(TAB, on_measures(&room_id, TableCall::Get(measure_key(2.0))));
    assert_eq!(read.await, Ok(Answer::Row(None)));
}

/// The server adds the nullable string column `note` to `measures`, and writes the measure 9
/// with it, which the replica takes with its next sync.
async fn noted(server: &TestServer, room_id: &RoomId) {
    let note = zemdb_core::ColumnDef::new("note", DataType::String).nullable(true);
    let schema_id = zemdb_core::SchemaId::new("measures").unwrap();
    let registry = &server.state.schema_registry;
    registry
        .add_column(&schema_id, "measures", note.clone())
        .unwrap();
    server
        .state
        .room_manager
        .reload_schema_for_rooms(&schema_id)
        .await;
    let mut schema = measures_schema();
    schema.add_column("measures", note).unwrap();
    let row = RowBuilder::new()
        .set("id", 9)
        .set("x", 9.5)
        .set("note", "n");
    let insert = schema.to_operation_insert("measures", &row.build(), 1000);
    server.commit_ops(room_id, [insert.unwrap()]).await;
}

#[tokio::test]
async fn a_column_added_between_two_writes_resolves_the_second_with_the_schema_then() {
    let server = TestServer::new();
    let dir = tempdir().unwrap();
    let (mut page, room_id) = measured(&server, dir.path()).await;
    let row = || {
        PageRow::new()
            .with("id", PageValue::Number(3.0))
            .with("x", PageValue::Number(3.5))
            .with("note", PageValue::String("three".to_string()))
    };
    let written = page
        .call(TAB, on_measures(&room_id, TableCall::Insert(row())))
        .await;
    let Err(ClientError::InvalidOperation(message)) = written else {
        panic!("{written:?}");
    };
    assert!(
        message.contains("'note'") && !message.contains("three"),
        "{message}"
    );
    noted(&server, &room_id).await;
    let synced = page.call(TAB, on_room(&room_id, RoomCall::Sync)).await;
    assert_eq!(synced, Ok(Answer::Done));
    let written = page
        .call(TAB, on_measures(&room_id, TableCall::Insert(row())))
        .await;
    assert_eq!(written, Ok(Answer::Key(Key::new().with("id", 3))));
    let read = page.call(TAB, on_measures(&room_id, TableCall::Get(measure_key(3.0))));
    let Ok(Answer::Row(Some(read))) = read.await else {
        panic!("no row");
    };
    assert_eq!(read.get("note"), Some(&Value::from("three")));
}

#[tokio::test]
async fn a_watch_resolves_its_values_of_the_page_as_it_subscribes_and_goes_on_with_them() {
    let server = TestServer::new();
    let dir = tempdir().unwrap();
    let (mut page, room_id) = measured(&server, dir.path()).await;
    let table = Table {
        room_id: room_id.clone(),
        name: "measures".to_string(),
    };
    let watch = |what| Request::Watch(table.clone(), what);
    // A value that its column does not take, or a column that the table lacks, is
    // `InvalidOperation`, with no subscription.
    let wrong = [
        measure_key(0.5),
        PageKey::new().with("nope", PageValue::Number(1.0)),
    ];
    for key in wrong {
        let watched = page.call(TAB, watch(Watch::Row(key))).await;
        assert!(
            matches!(watched, Err(ClientError::InvalidOperation(_))),
            "{watched:?}"
        );
    }
    assert_eq!(status_of(&mut page, &room_id).await.watches, 0);
    let scan = PageScan {
        start: Bound::Excluded(PageKey::new().with("id", PageValue::BigInt(4))),
        ..Scan::new().into()
    };
    let one = subscription(page.call(TAB, watch(Watch::Row(measure_key(5.0)))).await);
    assert_eq!(page.notice().await, value_of(TAB, one, Answer::Row(None)));
    let many = subscription(page.call(TAB, watch(Watch::Rows(scan))).await);
    assert_eq!(
        page.notice().await,
        value_of(TAB, many, Answer::Rows(vec![]))
    );
    for subscription in [one, many] {
        confirm(&mut page, TAB, subscription).await;
    }
    let row = PageRow::new()
        .with("id", PageValue::Number(5.0))
        .with("x", PageValue::Number(0.25));
    let written = page
        .call(TAB, on_measures(&room_id, TableCall::Insert(row)))
        .await;
    assert!(written.is_ok(), "{written:?}");
    let five = Row::new()
        .with("id", 5)
        .with("x", 0.25)
        .with("at", Value::Null);
    let mut values = vec![page.notice().await, page.notice().await];
    values.sort_by_key(|notice| format!("{notice:?}"));
    let mut expected = vec![
        value_of(TAB, one, Answer::Row(Some(five.clone()))),
        value_of(TAB, many, Answer::Rows(vec![five.clone()])),
    ];
    expected.sort_by_key(|notice| format!("{notice:?}"));
    assert_eq!(values, expected);
    for subscription in [one, many] {
        confirm(&mut page, TAB, subscription).await;
    }
    // A column added: the subscriptions read again with the values they resolved to.
    noted(&server, &room_id).await;
    let synced = page.call(TAB, on_room(&room_id, RoomCall::Sync)).await;
    assert_eq!(synced, Ok(Answer::Done));
    let five = five.with("note", Value::Null);
    let nine = Row::new()
        .with("id", 9)
        .with("x", 9.5)
        .with("at", Value::Null)
        .with("note", "n");
    // Each value, confirmed, until the last ones: the column, and then the measure 9.
    let (mut last_one, mut last_many) = (None, None);
    while last_one.is_none() || last_many != Some(Answer::Rows(vec![five.clone(), nine.clone()])) {
        let Notice::Value {
            tab: TAB,
            subscription,
            value: Ok(value),
        } = page.notice().await
        else {
            panic!("not a value");
        };
        match subscription == one {
            true => last_one = Some(value),
            false => last_many = Some(value),
        }
        confirm(&mut page, TAB, subscription).await;
    }
    assert_eq!(last_one, Some(Answer::Row(Some(five))));
}

/// While the replica is empty, after the SDK discarded it until the room registers again, a
/// `Watch` is `RoomClosed`, with no subscription, as the handle of its table is: with values of
/// the page or typed.
#[tokio::test]
async fn a_watch_while_the_replica_is_empty_is_room_closed_with_no_subscription() {
    let server = TestServer::new();
    let dir = tempdir().unwrap();
    let room_id = server
        .create_room_with("room-m", "measures", measures_schema())
        .await;
    let (mut page, _, transport) = opened(&server, dir.path()).await;
    open_room(&mut page, TAB, &room_id).await;
    // The room is created again: the replica is discarded for it (`RoomReset`), and its
    // registration again gets no reply.
    server
        .state
        .room_manager
        .delete_room(&room_id)
        .await
        .unwrap();
    server
        .create_room_with("room-m", "measures", measures_schema())
        .await;
    let mut registrations = 0;
    transport.answer(move |message| {
        let ClientMessage::RegisterClient { .. } = message else {
            return None;
        };
        registrations += 1;
        (registrations > 1).then(|| Err(TransportError("Offline".to_string())))
    });
    let synced = page.call(TAB, on_room(&room_id, RoomCall::Sync)).await;
    assert!(matches!(synced, Err(ClientError::Network(_))), "{synced:?}");
    let table = Table {
        room_id: room_id.clone(),
        name: "measures".to_string(),
    };
    let closed = Err(ClientError::RoomClosed(room_id.clone()));
    for what in [
        Watch::Row(measure_key(1.0)),
        Watch::Row(Key::new().with("id", 1).into()),
    ] {
        let watched = page.call(TAB, Request::Watch(table.clone(), what)).await;
        assert_eq!(watched, closed);
    }
    // No value comes of a subscription: the room registers, and a read gives the row.
    transport.answer(|_| None);
    let synced = page.call(TAB, on_room(&room_id, RoomCall::Sync)).await;
    assert_eq!(synced, Ok(Answer::Done));
    assert_eq!(status_of(&mut page, &room_id).await.watches, 0);
    assert!(page.notices.is_empty(), "{:?}", page.notices);
}

/// An insert of the page whose key is an `Int` past ±(2⁵³−1), as a `bigint` (which a page takes
/// in both of its modes), is applied, and its reply is `Ok`, with the key that the codec of
/// objects posts, in the mode `number`, as `OutOfRange`
/// (`a_value_past_the_range_of_the_page_is_out_of_range_in_a_reply_and_in_a_subscription`, in
/// `src/dispatch/tests/posted.rs`): so the `OutOfRange` of an insert says that it was written.
#[tokio::test]
async fn an_insert_whose_key_is_past_2_53_is_applied_and_its_reply_is_its_key() {
    let server = TestServer::new();
    let dir = tempdir().unwrap();
    let (mut page, room_id) = measured(&server, dir.path()).await;
    let big = (1_i64 << 60) + 1;
    let before = head(&server, &room_id).await;
    let row = PageRow::new()
        .with("id", PageValue::BigInt(big))
        .with("x", PageValue::Number(1.0));
    let written = page.call(TAB, on_measures(&room_id, TableCall::Insert(row)));
    assert_eq!(written.await, Ok(Answer::Key(Key::new().with("id", big))));
    assert_eq!(
        head(&server, &room_id).await,
        before + 1,
        "it was sequenced"
    );
    let key = PageKey::new().with("id", PageValue::BigInt(big));
    let read = page.call(TAB, on_measures(&room_id, TableCall::Get(key)));
    let Ok(Answer::Row(Some(read))) = read.await else {
        panic!("no row");
    };
    assert_eq!(read.get("id"), Some(&Value::Int(big)));
    // The same insert again replaces the row (an insert of a key in the table replaces it), on a
    // second sequence: what an application that took the `OutOfRange` for a failure, and wrote
    // again, does, without knowing that the first had been applied.
    let row = PageRow::new()
        .with("id", PageValue::BigInt(big))
        .with("x", PageValue::Number(1.0));
    let again = page
        .call(TAB, on_measures(&room_id, TableCall::Insert(row)))
        .await;
    assert_eq!(again, Ok(Answer::Key(Key::new().with("id", big))));
    assert_eq!(head(&server, &room_id).await, before + 2, "a second write");
}
