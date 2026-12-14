//! The suite `worker`: the entry point of the Worker of the SDK
//! (`zemdb_client::dispatch::start_worker`), the boundary between a page and its Worker. The
//! Worker of the harness plays the page: each step starts Workers of the SDK (`www/sdk-worker.js`,
//! which loads the module of the steps, and [`sdk_worker`] in it), nested in its own; it talks to
//! them only by `postMessage`, each command and each message in the binary codec of the client
//! (`zemdb_client::dispatch::encode_command` and `decode_message`), correlates each reply with
//! its command by its id, and terminates a Worker on its `error` event, as a page does. Each
//! Worker opens its client over the engine and the metadata of the OPFS, under
//! `harness/worker-{run}/`, each scenario in a directory of its own, with the transport over
//! `fetch` to the real router of the test server, or to a via that records the marks of the
//! bodies, and the engine over WebCrypto, whose keys the page gives next to their commands; the
//! page answers each request of a token with one of the test server.
//!
//! Each command goes this way, several in flight at once, also before the module of the Worker is
//! ready; one that does not decode gets an error to its id, if it has one, and the Worker goes
//! on; a subscription gives its values one at a time, each once the page confirms the one before;
//! a key that is not extractable, generated in the page, encrypts and decrypts in the Worker, and
//! no request carries the plaintext; the client waits for the token of the page; a panic closes
//! the Worker, and an allocation that fails reaches the page, which terminates it: the other
//! Worker, which followed it, sees it go, holds the directory and opens the room with what was
//! applied; and a Worker that follows another, or whose open waits for a directory that no tab
//! serves, shuts down without waiting for the other.
//!
//! Each interval that a step bounds has the wide margin of the suite `client` ([`LATE_MS`]), and
//! each step fails if it does not end within [`LIMIT_MS`].
// The client takes an `Arc` of its `CryptoEngine`, which in WebAssembly holds objects of
// JavaScript.
#![allow(clippy::arc_with_non_send_sync)]

use crate::client::LATE_MS;
use crate::crypto::{
    declare, generated, key, marked_via, new_key, row, same, sealed, sent, CLEAR, TABLE,
};
use crate::fetch::fail;
use crate::files::{check, layer};
use crate::js::{failed, now, sleep, within};
use crate::leader::Listener;
use crate::lock::take_lock;
use crate::server::harness;
use js_sys::{Array, ArrayBuffer, Function, Promise, Reflect, Uint8Array};
use serde_json::json;
use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::path::Path;
use std::rc::Rc;
use std::time::Duration;
use wasm_bindgen::prelude::*;
use wasm_bindgen::JsCast;
use wasm_bindgen_futures::JsFuture;
use web_sys::{
    ErrorEvent, EventTarget, MessageEvent, MessageEventInit, Worker, WorkerOptions, WorkerType,
};
use zemdb_client::dispatch::{
    decode_message, encode_command, Answer, Command, DispatchConfig, Message, Notice, Request,
    RoomCall, Table, TableCall, Watch, MAX_COMMAND_BYTES,
};
use zemdb_client::{ClientConfig, ClientError, Freshness, Key, Row, Scan};
use zemdb_core::{RoomId, Value};
use zemdb_storage::files::{OpfsFile, OpfsFiles, RoomFile, RoomFiles};

/// The longest a step of the suite may take.
const LIMIT_MS: i32 = 20_000;

/// The longest a step waits for a reply, a notice or an error of a Worker, in milliseconds.
pub(crate) const WAIT_MS: f64 = 10_000.0;

/// How long a step waits for what must not come, in milliseconds.
pub(crate) const QUIET_MS: i32 = 300;

/// The tab of the page.
pub(crate) const TAB: u64 = 1;

/// The entry point of the Worker of the SDK, in the Worker that `www/sdk-worker.js` starts: it
/// takes the messages that came before, `early`, and then each message of its page.
#[wasm_bindgen]
pub fn sdk_worker(early: Array) -> Result<(), JsError> {
    let started = zemdb_client::dispatch::start_worker(&early);
    started.map_err(|err| JsError::new(&format!("start_worker: {err:?}")))
}

thread_local! {
    /// The file that a task ready when the Worker panics writes to ([`sdk_worker_hold`]).
    static HELD: RefCell<Option<OpfsFile>> = const { RefCell::new(None) };
}

/// What that task writes to the file it holds.
const WRITTEN: &[u8] = b"written once the Worker panicked";

/// A command of the steps, which the SDK does not bring: opens the file `path` through the layer
/// over the OPFS, emptied, in a directory of its own, and holds it for a task ready when the
/// Worker panics ([`sdk_worker_panic`]).
#[wasm_bindgen]
pub async fn sdk_worker_hold(path: String) -> Result<(), JsError> {
    let path = Path::new(&path);
    if let Some(dir) = path.parent() {
        OpfsFiles
            .create_dir_all(dir)
            .await
            .map_err(layer("create_dir_all"))?;
    }
    let file = OpfsFiles.create(path).await.map_err(layer("create"))?;
    HELD.with(|held| held.replace(Some(file)));
    Ok(())
}

/// A command of the steps, which the SDK does not bring: a panic in a task of the Worker, with
/// three tasks ready when it panics, which still run before the Worker closes: one that waits for
/// a promise that resolves at once, and two after the panic. The first two give the entry point a
/// command each (a `ClientId`, as a message of the page, with the id `u64::MAX` and the one
/// before), which the entry point would answer; the third writes to the file that the Worker
/// holds, if it holds one, which the layer over the OPFS would write.
#[wasm_bindgen]
pub fn sdk_worker_panic() {
    wasm_bindgen_futures::spawn_local(async {
        drop(JsFuture::from(Promise::resolve(&JsValue::NULL)).await);
        to_the_entry_point(u64::MAX);
    });
    wasm_bindgen_futures::spawn_local(async {
        panic!("a panic of the Worker of the SDK, on purpose");
    });
    wasm_bindgen_futures::spawn_local(async {
        to_the_entry_point(u64::MAX - 1);
    });
    wasm_bindgen_futures::spawn_local(async {
        if let Some(file) = HELD.with(|held| held.take()) {
            drop(file.write_at(0, WRITTEN.to_vec()).await);
        }
    });
}

/// Gives the entry point of this Worker a `ClientId` with the id `id`, as a message of its page.
fn to_the_entry_point(id: u64) {
    let bytes = encode_command(&Command {
        tab: TAB,
        id,
        request: Request::ClientId,
    });
    let init = MessageEventInit::new();
    init.set_data(&Uint8Array::from(bytes.as_slice()).buffer());
    if let Ok(event) = MessageEvent::new_with_event_init_dict("message", &init) {
        let scope: EventTarget = js_sys::global().unchecked_into();
        drop(scope.dispatch_event(&event));
    }
}

/// A command of the steps, which the SDK does not bring: an allocation that fails in a task of the
/// Worker, which aborts without the panic hook.
#[wasm_bindgen]
pub fn sdk_worker_alloc() {
    wasm_bindgen_futures::spawn_local(async {
        std::alloc::handle_alloc_error(std::alloc::Layout::new::<[u8; 1 << 30]>());
    });
}

/// What came from a Worker of the SDK, each with the order in which it came and when.
#[derive(Default)]
struct Inbox {
    /// The id of the first command of the page: a reply to an id before it is not of the page.
    first: u64,
    /// How many things came.
    came: u64,
    /// The replies, by the id of their command.
    replies: HashMap<u64, (u64, f64, Result<Answer, ClientError>)>,
    /// The notices that the step did not take yet.
    notices: VecDeque<(u64, f64, Notice)>,
    /// What came that is not a reply to a command of the page nor a notice to its tab: a message
    /// that does not decode, a reply to another tab, to no command, or to one that had its reply.
    strays: Vec<String>,
    /// The messages of the `error` events of the Worker, with when they came.
    errors: Vec<(f64, String)>,
    /// The strings that the script of the Worker posts: the message of a panic, from the hook that
    /// the entry point runs after its own, and the outcome of a second start. The message of a
    /// panic may come before the `error` event of the Worker or after it: nothing orders the two.
    strings: Vec<String>,
    /// The messages of the codec that came once the Worker had its `error` event, which the page
    /// ignores, as a page has to: nothing of the entry point counts after it.
    after_error: Vec<String>,
}

impl Inbox {
    fn take(&mut self, message: Result<Message, String>, sent: u64) {
        self.came += 1;
        let at = now().unwrap_or_default();
        if !self.errors.is_empty() {
            return self.after_error.push(format!("{message:?}"));
        }
        match message {
            Ok(Message::Reply(reply))
                if reply.tab == TAB && (self.first.max(1)..=sent).contains(&reply.id) =>
            {
                let entry = (self.came, at, reply.result);
                if let Some(again) = self.replies.insert(reply.id, entry) {
                    self.strays
                        .push(format!("a second reply to {}: {again:?}", reply.id));
                }
            }
            Ok(Message::Notice(notice)) if tab_of(&notice) == TAB => {
                self.notices.push_back((self.came, at, notice));
            }
            Ok(other) => self.strays.push(format!("{other:?}")),
            Err(why) => self
                .strays
                .push(format!("a message that does not decode: {why}")),
        }
    }
}

fn tab_of(notice: &Notice) -> u64 {
    match notice {
        Notice::Value { tab, .. }
        | Notice::Ended { tab, .. }
        | Notice::Token { tab, .. }
        | Notice::Released { tab, .. } => *tab,
    }
}

/// A Worker of the SDK, which the step starts as a page does, and talks to only by `postMessage`.
/// Dropping it terminates it.
pub(crate) struct Sdk {
    worker: Worker,
    /// The id of the last command it was sent.
    last: Rc<Cell<u64>>,
    inbox: Rc<RefCell<Inbox>>,
    _on_message: Closure<dyn FnMut(MessageEvent)>,
    _on_error: Closure<dyn FnMut(ErrorEvent)>,
}

/// Posts `request` with the id `id` to `worker`, in an `ArrayBuffer` that it transfers, with
/// `beside` next to it if it is not `undefined`.
fn post(worker: &Worker, id: u64, request: Request, beside: &JsValue) -> Result<(), JsError> {
    let bytes = encode_command(&Command {
        tab: TAB,
        id,
        request,
    });
    let buffer = Uint8Array::from(bytes.as_slice()).buffer();
    let message: JsValue = match beside.is_undefined() {
        true => buffer.clone().into(),
        false => Array::of2(&buffer, beside).into(),
    };
    let posted = worker.post_message_with_transfer(&message, &Array::of1(&buffer));
    posted.map_err(failed("postMessage"))
}

impl Sdk {
    /// Starts a Worker of the SDK. The page terminates it on its `error` event if `terminates`,
    /// and answers each request of a token of the Worker with a token of the test server if
    /// `tokens`; a request that it does not answer stays with the notices.
    pub(crate) fn start(terminates: bool, tokens: bool) -> Result<Self, JsError> {
        let options = WorkerOptions::new();
        options.set_type(WorkerType::Module);
        let worker = Worker::new_with_options("sdk-worker.js", &options);
        let worker = worker.map_err(failed("new Worker"))?;
        let (inbox, last) = (Rc::<RefCell<Inbox>>::default(), Rc::new(Cell::new(0)));
        let (into, posting, ids) = (Rc::clone(&inbox), worker.clone(), Rc::clone(&last));
        let on_message = Closure::<dyn FnMut(MessageEvent)>::new(move |event: MessageEvent| {
            let data = event.data();
            if let Some(string) = data.as_string() {
                return into.borrow_mut().strings.push(string);
            }
            let bytes = data.dyn_into::<ArrayBuffer>();
            let bytes = bytes.map(|buffer| Uint8Array::new(&buffer).to_vec());
            let message = match bytes {
                Ok(bytes) => decode_message(&bytes),
                Err(data) => Err(format!("not an ArrayBuffer: {data:?}")),
            };
            let answers = tokens && into.borrow().errors.is_empty();
            if let (true, Ok(Message::Notice(Notice::Token { tab: TAB, .. }))) = (answers, &message)
            {
                answer_token(&posting, &ids, message.as_ref().ok());
                return;
            }
            into.borrow_mut().take(message, ids.get());
        });
        let (into, terminating) = (Rc::clone(&inbox), worker.clone());
        let on_error = Closure::<dyn FnMut(ErrorEvent)>::new(move |event: ErrorEvent| {
            // Otherwise it would reach the Worker of the harness, as its own error.
            event.prevent_default();
            let at = now().unwrap_or_default();
            into.borrow_mut().errors.push((at, event.message()));
            if terminates {
                terminating.terminate();
            }
        });
        worker.set_onmessage(Some(on_message.as_ref().unchecked_ref()));
        worker.set_onerror(Some(on_error.as_ref().unchecked_ref()));
        Ok(Self {
            worker,
            last,
            inbox,
            _on_message: on_message,
            _on_error: on_error,
        })
    }

    /// The Worker, whose page gives its commands the ids from `first` on: a reply to an id of
    /// another page is not of this one.
    pub(crate) fn ids_from(self, first: u64) -> Self {
        self.inbox.borrow_mut().first = first;
        self.last.set(first - 1);
        self
    }

    /// How many calls to the API of the OPFS the Worker made so far, by their names, as the layer
    /// of its script that counts them says (`www/sdk-worker.js`).
    pub(crate) async fn touched(&self) -> Result<HashMap<String, u64>, JsError> {
        self.inbox
            .borrow_mut()
            .strings
            .retain(|string| !string.starts_with("touched: "));
        self.post_raw(&"touched".into(), &Array::new())?;
        let touched = self.string("touched: ").await?;
        let counts = serde_json::from_str(&touched["touched: ".len()..]);
        counts.map_err(|err| fail(format!("{touched}: {err}")))
    }

    /// Makes the Worker busy for `ms` milliseconds, as a long work of the CPU, during which it
    /// takes no message (a command of the steps, `www/sdk-worker.js`): once it is.
    pub(crate) async fn busy(&self, ms: u32) -> Result<(), JsError> {
        self.inbox
            .borrow_mut()
            .strings
            .retain(|string| string != "busy");
        self.post_raw(&Array::of2(&"busy".into(), &ms.into()), &Array::new())?;
        self.string("busy").await.map(drop)
    }

    /// A new id of a command.
    fn next(&self) -> u64 {
        self.last.set(self.last.get() + 1);
        self.last.get()
    }

    /// Sends `request`: the id of its command.
    pub(crate) fn send(&self, request: Request) -> Result<u64, JsError> {
        self.send_with(request, &JsValue::UNDEFINED)
    }

    /// Sends `request` with `beside` next to it: the id of its command.
    pub(crate) fn send_with(&self, request: Request, beside: &JsValue) -> Result<u64, JsError> {
        let id = self.next();
        post(&self.worker, id, request, beside)?;
        Ok(id)
    }

    /// Posts `data`, which is not a command, transferring `transfer`.
    pub(crate) fn post_raw(&self, data: &JsValue, transfer: &Array) -> Result<(), JsError> {
        let posted = self.worker.post_message_with_transfer(data, transfer);
        posted.map_err(failed("postMessage"))
    }

    /// The reply to the command `id`, with the order in which it came and when, within
    /// [`WAIT_MS`].
    pub(crate) async fn reply(
        &self,
        id: u64,
    ) -> Result<(u64, f64, Result<Answer, ClientError>), JsError> {
        let deadline = now()? + WAIT_MS;
        loop {
            if let Some(reply) = self.inbox.borrow_mut().replies.remove(&id) {
                return Ok(reply);
            }
            let errors = self.errors();
            check(errors.is_empty() && now()? < deadline, || {
                format!("no reply to the command {id}; the errors of the Worker: {errors:?}")
            })?;
            sleep(5).await?;
        }
    }

    /// What `request` gives.
    pub(crate) async fn call(
        &self,
        request: Request,
    ) -> Result<Result<Answer, ClientError>, JsError> {
        let id = self.send(request)?;
        Ok(self.reply(id).await?.2)
    }

    /// What `request` gives, which has to be `Ok`.
    pub(crate) async fn ok(&self, request: Request) -> Result<Answer, JsError> {
        let what = format!("{request:?}");
        let answer = self.call(request).await?;
        answer.map_err(|err| fail(format!("{what} gave {err:?}")))
    }

    /// Whether the reply to the command `id` came.
    pub(crate) fn replied(&self, id: u64) -> bool {
        self.inbox.borrow().replies.contains_key(&id)
    }

    /// The next notice, with the order in which it came and when, within [`WAIT_MS`].
    pub(crate) async fn notice(&self) -> Result<(u64, f64, Notice), JsError> {
        let deadline = now()? + WAIT_MS;
        loop {
            if let Some(notice) = self.inbox.borrow_mut().notices.pop_front() {
                return Ok(notice);
            }
            check(now()? < deadline, || "no notice came".to_string())?;
            sleep(5).await?;
        }
    }

    /// Whether no notice comes within [`QUIET_MS`].
    pub(crate) async fn no_notice(&self) -> Result<bool, JsError> {
        sleep(QUIET_MS).await?;
        Ok(self.inbox.borrow().notices.is_empty())
    }

    /// The first `error` event of the Worker, within [`WAIT_MS`]: when it came, and its message.
    async fn error(&self) -> Result<(f64, String), JsError> {
        let deadline = now()? + WAIT_MS;
        loop {
            if let Some(error) = self.errors().first() {
                return Ok(error.clone());
            }
            check(now()? < deadline, || "no error event came".to_string())?;
            sleep(5).await?;
        }
    }

    pub(crate) fn errors(&self) -> Vec<(f64, String)> {
        self.inbox.borrow().errors.clone()
    }

    /// The first string that the script of the Worker posted that starts with `start`, within
    /// [`WAIT_MS`].
    pub(crate) async fn string(&self, start: &str) -> Result<String, JsError> {
        let deadline = now()? + WAIT_MS;
        loop {
            let strings = self.inbox.borrow().strings.clone();
            if let Some(found) = strings.into_iter().find(|string| string.starts_with(start)) {
                return Ok(found);
            }
            check(now()? < deadline, || format!("no {start} came"))?;
            sleep(5).await?;
        }
    }

    /// The messages of the codec that came once the Worker had its `error` event: none, or it
    /// fails. The strings of the script of the Worker do not count.
    fn nothing_after_the_error(&self) -> Result<(), JsError> {
        let after = self.inbox.borrow().after_error.clone();
        check(after.is_empty(), || {
            format!("after its error, the Worker posted {after:?}")
        })
    }

    /// What came that is not a reply to a command nor a notice of the page: none, or it fails.
    pub(crate) fn no_strays(&self) -> Result<(), JsError> {
        let strays = self.inbox.borrow().strays.clone();
        check(strays.is_empty(), || {
            format!("the Worker posted {strays:?}")
        })
    }
}

impl Drop for Sdk {
    fn drop(&mut self) {
        self.worker.terminate();
    }
}

/// Answers the request of a token of `notice` with a token of the test server, in a task: a
/// failure to get one is an answer without a token.
fn answer_token(worker: &Worker, ids: &Rc<Cell<u64>>, notice: Option<&Message>) {
    let Some(Message::Notice(Notice::Token {
        request,
        client_id,
        room_id,
        ..
    })) = notice.cloned()
    else {
        return;
    };
    let (worker, ids) = (worker.clone(), Rc::clone(ids));
    wasm_bindgen_futures::spawn_local(async move {
        let token = token_of(client_id.as_str(), room_id.as_str()).await.ok();
        ids.set(ids.get() + 1);
        drop(post(
            &worker,
            ids.get(),
            Request::Token(request, token),
            &JsValue::UNDEFINED,
        ));
    });
}

/// A token of the test server for `client_id` in `room_id`.
async fn token_of(client_id: &str, room_id: &str) -> Result<String, JsError> {
    let asked = json!({ "client_id": client_id, "room_id": room_id, "ttl_secs": 300 });
    harness("/harness/token", asked, 200).await
}

/// The directory of the scenario `name` of the run, relative to the root of the OPFS.
pub(crate) fn directory(run: &str, name: &str) -> String {
    format!("harness/worker-{run}/{name}")
}

/// The room `name` of the run, with the schema of the suite `crypto`.
pub(crate) async fn create_room(run: &str, name: &str) -> Result<RoomId, JsError> {
    declare(&format!("w-{run}-{name}"), json!({}), &[201]).await
}

/// The configuration of the client of the scenario `name` of the run, over `server`, in `Manual`
/// with its heartbeat every 59 s, so that nothing of it competes with what the steps look at;
/// whether its open waits for the directory, `share`.
pub(crate) fn config(run: &str, name: &str, server: &str, share: bool) -> DispatchConfig {
    let mut client = ClientConfig::new("harness");
    client.freshness = Freshness::Manual;
    client.heartbeat_interval = Duration::from_secs(59);
    DispatchConfig {
        client,
        share,
        ..DispatchConfig::new("harness", server, &directory(run, name))
    }
}

pub(crate) fn open(config: DispatchConfig) -> Request {
    Request::Open(Box::new(config))
}

pub(crate) fn users(room_id: &RoomId) -> Table {
    Table {
        room_id: room_id.clone(),
        name: "users".to_string(),
    }
}

pub(crate) fn on_users(room_id: &RoomId, call: TableCall) -> Request {
    Request::Table(users(room_id), call)
}

pub(crate) fn secrets(room_id: &RoomId) -> Table {
    Table {
        room_id: room_id.clone(),
        name: TABLE.to_string(),
    }
}

pub(crate) fn on_room(room_id: &RoomId, call: RoomCall) -> Request {
    Request::Room(room_id.clone(), call)
}

pub(crate) fn user(id: i64) -> Row {
    Row::new()
        .with("id", Value::Int(id))
        .with("name", Value::from(format!("user {id}").as_str()))
}

pub(crate) fn user_key(id: i64) -> Key {
    Key::new().with("id", Value::Int(id))
}

/// The ids of the rows of the table `users` that a `scan` gives.
pub(crate) fn ids(answer: &Answer) -> Result<Vec<i64>, JsError> {
    let Answer::Rows(rows) = answer else {
        return Err(fail(format!("{answer:?} is not rows")));
    };
    let id = |row: &Row| match row.get("id") {
        Some(Value::Int(id)) => Ok(*id),
        other => Err(fail(format!("a row with the id {other:?}"))),
    };
    rows.iter().map(id).collect()
}

/// Opens the client of `config` in `sdk`, and its room `room_id`.
async fn opened(sdk: &Sdk, config: DispatchConfig, room_id: &RoomId) -> Result<(), JsError> {
    let client_id = sdk.ok(open(config)).await?;
    check(matches!(client_id, Answer::ClientId(_)), || {
        format!("the open gave {client_id:?}")
    })?;
    sdk.ok(on_room(room_id, RoomCall::Open)).await?;
    Ok(())
}

/// How many requests of the lock `name` the browser holds, and how many wait in its queue, as
/// `navigator.locks.query()` says: of every Worker of the origin.
pub(crate) async fn locks(name: &str) -> Result<(usize, usize), JsError> {
    locks_of(|of| of == name).await
}

/// As [`locks`], of the locks whose names `of` takes.
pub(crate) async fn locks_of(of: impl Fn(&str) -> bool) -> Result<(usize, usize), JsError> {
    let navigator = Reflect::get(&js_sys::global(), &"navigator".into());
    let locks = navigator.and_then(|navigator| Reflect::get(&navigator, &"locks".into()));
    let locks = locks.map_err(failed("navigator.locks"))?;
    let query = Reflect::get(&locks, &"query".into()).map_err(failed("query"))?;
    let query: Function = query.unchecked_into();
    let snapshot = query.call0(&locks).map_err(failed("query"))?;
    let snapshot = JsFuture::from(snapshot.unchecked_into::<Promise>()).await;
    let snapshot = snapshot.map_err(failed("query"))?;
    let count = |which: &str| -> Result<usize, JsError> {
        let requests: Array = Reflect::get(&snapshot, &which.into())
            .map_err(failed(which))?
            .unchecked_into();
        let named = |request: &JsValue| {
            let named = Reflect::get(request, &"name".into()).ok();
            named
                .and_then(|named| named.as_string())
                .is_some_and(|named| of(&named))
        };
        Ok(requests.iter().filter(named).count())
    };
    Ok((count("held")?, count("pending")?))
}

/// The name of the lock of the directory of the scenario `name` of the run.
pub(crate) fn lock_name(run: &str, name: &str) -> String {
    format!("zemdb:{}", directory(run, name))
}

/// Each command of the page goes by `postMessage`, and its reply comes with its id: the open and
/// the client id posted at once with the Worker, before its module is ready, which waits for the
/// open and gives its id; the calls of a room and of a table, several in flight at once; `Left`,
/// which is `Config` from a page; and `Shutdown`, after which every command of a room is
/// `RoomClosed`. Nothing else comes, and no error.
#[wasm_bindgen]
pub async fn worker_commands(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "worker_commands", commands(&run)).await
}

async fn commands(run: &str) -> Result<(), JsError> {
    let room_id = create_room(run, "commands").await?;
    let sdk = Sdk::start(true, true)?;
    // Posted with the Worker, so before its module is ready, and taken in their order: the first
    // open opens the client, the second, while the first is in flight, is `Config`, and the client
    // id waits for the first, and gives its id.
    let opening = sdk.send(open(config(run, "commands", "/", false)))?;
    let again = sdk.send(open(config(run, "commands", "/", false)))?;
    let early = sdk.send(Request::ClientId)?;
    let (_, _, opened) = sdk.reply(opening).await?;
    let Ok(Answer::ClientId(client_id)) = opened else {
        return Err(fail(format!("the first open gave {opened:?}")));
    };
    let (_, _, again) = sdk.reply(again).await?;
    let once = ClientError::Config("the client opens once".to_string());
    check(again == Err(once), || {
        format!("the second open gave {again:?}")
    })?;
    let (_, _, early) = sdk.reply(early).await?;
    check(early == Ok(Answer::ClientId(client_id.clone())), || {
        format!("the client id while the client opens gave {early:?}")
    })?;
    // The entry point starts once: a second start, in the script of the Worker, is `Config`.
    sdk.post_raw(&"start-again".into(), &Array::new())?;
    let restarted = sdk.string("start-again: ").await?;
    check(restarted.contains("The entry point started"), || {
        format!("a second start gave {restarted}")
    })?;
    let again = sdk.ok(Request::ClientId).await?;
    check(again == Answer::ClientId(client_id.clone()), || {
        format!("the client id gave {again:?}")
    })?;
    for call in [
        RoomCall::Open,
        RoomCall::SetFreshness(Freshness::Manual),
        RoomCall::Sync,
    ] {
        let done = sdk.ok(on_room(&room_id, call)).await?;
        check(done == Answer::Done, || format!("{call:?} gave {done:?}"))?;
    }
    let status = sdk.ok(on_room(&room_id, RoomCall::Status)).await?;
    check(
        matches!(&status, Answer::Status(status) if status.registered),
        || format!("the status gave {status:?}"),
    )?;

    // Twelve inserts in flight at once, and then twelve reads and a scan: each reply to its own.
    let inserts: Vec<(i64, u64)> = (1..=12)
        .map(|id| {
            Ok((
                id,
                sdk.send(on_users(&room_id, TableCall::Insert(user(id).into())))?,
            ))
        })
        .collect::<Result<_, JsError>>()?;
    for (id, command) in inserts {
        let (_, _, inserted) = sdk.reply(command).await?;
        check(inserted == Ok(Answer::Key(user_key(id))), || {
            format!("the insert of {id} gave {inserted:?}")
        })?;
    }
    let gets: Vec<(i64, u64)> = (1..=12)
        .map(|id| {
            Ok((
                id,
                sdk.send(on_users(&room_id, TableCall::Get(user_key(id).into())))?,
            ))
        })
        .collect::<Result<_, JsError>>()?;
    let scan = sdk.send(on_users(&room_id, TableCall::Scan(Scan::new().into())))?;
    for (id, command) in gets.into_iter().rev() {
        let (_, _, got) = sdk.reply(command).await?;
        check(got == Ok(Answer::Row(Some(user(id)))), || {
            format!("the read of {id} gave {got:?}")
        })?;
    }
    let (_, _, scanned) = sdk.reply(scan).await?;
    let scanned = scanned.map_err(|err| fail(format!("the scan gave {err:?}")))?;
    check(ids(&scanned)? == (1..=12).collect::<Vec<_>>(), || {
        format!("the scan gave {scanned:?}")
    })?;
    let changes = Row::new().with("name", Value::from("changed"));
    sdk.ok(on_users(
        &room_id,
        TableCall::Update(user_key(1).into(), changes.clone().into()),
    ))
    .await?;
    sdk.ok(on_users(&room_id, TableCall::Delete(user_key(2).into())))
        .await?;
    let changed = sdk
        .ok(on_users(&room_id, TableCall::Get(user_key(1).into())))
        .await?;
    let expected = user(1).with("name", Value::from("changed"));
    check(changed == Answer::Row(Some(expected)), || {
        format!("the updated row reads {changed:?}")
    })?;
    let deleted = sdk
        .ok(on_users(&room_id, TableCall::Get(user_key(2).into())))
        .await?;
    check(deleted == Answer::Row(None), || {
        format!("the deleted row reads {deleted:?}")
    })?;

    // Closed, the room reads `RoomClosed`; opened again, it reads its rows; and it is discarded.
    sdk.ok(on_room(&room_id, RoomCall::Close)).await?;
    let closed = sdk
        .call(on_users(&room_id, TableCall::Get(user_key(3).into())))
        .await?;
    check(
        closed == Err(ClientError::RoomClosed(room_id.clone())),
        || format!("a read of the closed room gave {closed:?}"),
    )?;
    sdk.ok(on_room(&room_id, RoomCall::Open)).await?;
    let reopened = sdk
        .ok(on_users(&room_id, TableCall::Get(user_key(3).into())))
        .await?;
    check(reopened == Answer::Row(Some(user(3))), || {
        format!("the room opened again reads {reopened:?}")
    })?;
    sdk.ok(on_room(&room_id, RoomCall::Discard)).await?;
    let left = sdk.call(Request::Left).await?;
    check(matches!(left, Err(ClientError::Config(_))), || {
        format!("a `Left` of the page gave {left:?}")
    })?;
    sdk.ok(Request::Shutdown).await?;
    let after = sdk.call(on_room(&room_id, RoomCall::Open)).await?;
    check(
        after == Err(ClientError::RoomClosed(room_id.clone())),
        || format!("a room after the shutdown gave {after:?}"),
    )?;
    let reopen = sdk.call(open(config(run, "commands", "/", false))).await?;
    check(matches!(reopen, Err(ClientError::Config(_))), || {
        format!("an open after the shutdown gave {reopen:?}")
    })?;
    sdk.no_strays()?;
    let errors = sdk.errors();
    check(errors.is_empty(), || {
        format!("the Worker failed: {errors:?}")
    })
}

/// A command that does not decode gets `Config` to its id: one whose request is not one, one cut
/// short, one with a byte left over and one longer than a command may be. What is not a command
/// (a string, a number, an object, `null`, an array without a buffer, a `Uint8Array`, an empty
/// buffer, one shorter than a tab and an id) gets nothing. And the Worker goes on. Before, opens
/// whose transport cannot work (a URL that is not of HTTP, an idle timeout or a limit of the
/// streams at zero), which the platform builds from the configuration, and opens of a directory
/// that the layer over the OPFS refuses (one that leaves its root), are `Config`, and leave the
/// client to be opened.
#[wasm_bindgen]
pub async fn worker_undecodable(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "worker_undecodable", undecodable(&run)).await
}

/// `bytes` in an `ArrayBuffer`, and the array that transfers it.
fn buffer(bytes: &[u8]) -> (ArrayBuffer, Array) {
    let buffer = Uint8Array::from(bytes).buffer();
    let transfer = Array::of1(&buffer);
    (buffer, transfer)
}

/// The tab and the id of a command, as the codec opens it.
fn header(id: u64) -> Vec<u8> {
    [TAB.to_le_bytes(), id.to_le_bytes()].concat()
}

async fn undecodable(run: &str) -> Result<(), JsError> {
    let sdk = Sdk::start(true, true)?;
    let working = config(run, "undecodable", "/", false);
    let not_http = DispatchConfig {
        server: "ftp://127.0.0.1/".to_string(),
        ..working.clone()
    };
    let no_timeout = DispatchConfig {
        idle_timeout: Duration::ZERO,
        ..working.clone()
    };
    let no_streams = DispatchConfig {
        max_streams: 0,
        ..working.clone()
    };
    let refused_directories =
        ["/harness/outside", "harness/../above"].map(|directory| DispatchConfig {
            directory: directory.to_string(),
            ..working.clone()
        });
    for config in [not_http, no_timeout, no_streams]
        .into_iter()
        .chain(refused_directories)
    {
        let what = format!("{config:?}");
        let refused = sdk.call(open(config)).await?;
        check(matches!(refused, Err(ClientError::Config(_))), || {
            format!("the open of {what} gave {refused:?}")
        })?;
    }
    sdk.ok(open(working)).await?;
    let command = |request| {
        encode_command(&Command {
            tab: TAB,
            id: 0,
            request,
        })
    };
    let get = command(Request::ClientId);
    let row = command(Request::Table(
        Table {
            room_id: RoomId::new("room-a").map_err(|err| fail(err.to_string()))?,
            name: "users".to_string(),
        },
        TableCall::Get(user_key(1).into()),
    ));
    // A request that is not one, one cut short and one with a byte left over.
    let broken: [Vec<u8>; 3] = [
        [header(0), vec![0xff, 0xff, 0xff]].concat(),
        row[..row.len() - 1].to_vec(),
        [&get[..], &[0][..]].concat(),
    ];
    let mut refused = Vec::new();
    for bytes in broken {
        let id = sdk.next();
        let bytes = [&header(id)[..], &bytes[16..]].concat();
        let (buffer, transfer) = buffer(&bytes);
        sdk.post_raw(&buffer, &transfer)?;
        refused.push(id);
    }
    let long = sdk.next();
    let too_long = ArrayBuffer::new((MAX_COMMAND_BYTES + 1) as u32);
    Uint8Array::new_with_byte_offset_and_length(&too_long, 0, 16).copy_from(&header(long));
    sdk.post_raw(&too_long, &Array::of1(&too_long))?;
    refused.push(long);

    let short = buffer(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).0;
    let not_commands: [JsValue; 8] = [
        "a string".into(),
        7.into(),
        js_sys::Object::new().into(),
        JsValue::NULL,
        Array::of2(&"x".into(), &short).into(),
        Uint8Array::from(&get[..]).into(),
        buffer(&[]).0.into(),
        short.clone().into(),
    ];
    for data in not_commands {
        sdk.post_raw(&data, &Array::new())?;
    }
    for id in refused {
        let (_, _, got) = sdk.reply(id).await?;
        check(
            matches!(&got, Err(ClientError::Config(why)) if why.contains("does not decode")),
            || format!("the command {id}, which does not decode, gave {got:?}"),
        )?;
    }
    // The Worker goes on.
    let client_id = sdk.ok(Request::ClientId).await?;
    check(matches!(client_id, Answer::ClientId(_)), || {
        format!("the client id gave {client_id:?}")
    })?;
    sleep(QUIET_MS).await?;
    sdk.no_strays()?;
    let errors = sdk.errors();
    check(errors.is_empty(), || {
        format!("the Worker failed: {errors:?}")
    })?;
    sdk.ok(Request::Shutdown).await?;
    Ok(())
}

/// A subscription over the boundary: its reply comes before its first value; the values come one
/// at a time, each once the page confirms the one before, and then the last; confirmed without
/// changes, nothing; and after `Unwatch`, nothing.
#[wasm_bindgen]
pub async fn worker_watch(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "worker_watch", watch(&run)).await
}

async fn watch(run: &str) -> Result<(), JsError> {
    let room_id = create_room(run, "watch").await?;
    let sdk = Sdk::start(true, true)?;
    opened(&sdk, config(run, "watch", "/", false), &room_id).await?;
    let watching = sdk.send(Request::Watch(
        users(&room_id),
        Watch::Rows(Scan::new().into()),
    ))?;
    let (replied, _, subscription) = sdk.reply(watching).await?;
    let Ok(Answer::Subscription(subscription)) = subscription else {
        return Err(fail(format!("the watch gave {subscription:?}")));
    };
    let value = |answer: Result<Answer, ClientError>| Notice::Value {
        tab: TAB,
        subscription,
        value: answer,
    };
    let (came, _, first) = sdk.notice().await?;
    check(
        came > replied && first == value(Ok(Answer::Rows(Vec::new()))),
        || format!("the first value, {came} after the reply {replied}, is {first:?}"),
    )?;
    for id in 1..=3 {
        sdk.ok(on_users(&room_id, TableCall::Insert(user(id).into())))
            .await?;
    }
    check(sdk.no_notice().await?, || {
        "a value came before the page confirmed the one before".to_string()
    })?;
    sdk.ok(Request::Confirm(subscription)).await?;
    let (_, _, last) = sdk.notice().await?;
    let three = Answer::Rows((1..=3).map(user).collect());
    check(last == value(Ok(three)), || {
        format!("the next value is {last:?}")
    })?;
    check(sdk.no_notice().await?, || "a value came twice".to_string())?;
    sdk.ok(Request::Confirm(subscription)).await?;
    check(sdk.no_notice().await?, || {
        "a value came without a change".to_string()
    })?;
    sdk.ok(Request::Unwatch(subscription)).await?;
    sdk.ok(on_users(&room_id, TableCall::Insert(user(4).into())))
        .await?;
    check(sdk.no_notice().await?, || {
        "a value came after the unwatch".to_string()
    })?;
    sdk.ok(Request::Shutdown).await?;
    sdk.no_strays()
}

/// The key of a room over the boundary: a key of AES-GCM generated in the page, not extractable,
/// goes next to its command (before the open: the key is of the engine of the Worker); a value of
/// an encrypted column is written, taken by the server, and read back in the clear, also by a
/// `watch`, while the via sees the plaintext in no request; a key that is not of the engine, or no
/// key, is `Config`, and the room keeps the one it had; removed, the room reads `Decryption` and
/// writes `Crypto`; and given again, it reads.
#[wasm_bindgen]
pub async fn worker_key(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "worker_key", worker_keys(&run)).await
}

async fn worker_keys(run: &str) -> Result<(), JsError> {
    let room_id = create_room(run, "key").await?;
    let id = format!("worker-key-{run}");
    let path = marked_via(&id).await?;
    let key_of_room = new_key().await?;
    let sdk = Sdk::start(true, true)?;
    let given = sdk.send_with(Request::Key(room_id.clone()), &key_of_room)?;
    let (_, _, given) = sdk.reply(given).await?;
    check(given == Ok(Answer::Done), || {
        format!("the key gave {given:?}")
    })?;
    opened(&sdk, config(run, "key", &path, false), &room_id).await?;
    let table = secrets(&room_id);
    let secret = row(
        1,
        "a secret",
        &[("text", Value::from(sealed("one").as_str()))],
    );
    let control = row(4, CLEAR, &[]);
    for written in [&secret, &control] {
        let insert = Request::Table(table.clone(), TableCall::Insert(written.clone().into()));
        sdk.ok(insert).await?;
    }
    reads(&sdk, &table, &secret).await?;
    let watching = sdk
        .ok(Request::Watch(table.clone(), Watch::Row(key(1).into())))
        .await?;
    let Answer::Subscription(subscription) = watching else {
        return Err(fail(format!("the watch gave {watching:?}")));
    };
    let (_, _, watched) = sdk.notice().await?;
    check(
        matches!(&watched, Notice::Value { value: Ok(Answer::Row(Some(got))), .. } if same(got, &secret)),
        || format!("the watch of the secret gave {watched:?}"),
    )?;
    sdk.ok(Request::Unwatch(subscription)).await?;
    sent(&id, 2).await?;

    // A key that is not of the engine, a string and no key: `Config`, and the room keeps its key.
    let algorithm = [("name", "AES-CBC".into()), ("length", 256.into())];
    let other = generated(&algorithm, &["encrypt", "decrypt"]).await?;
    for beside in [JsValue::from(other), "a key".into(), JsValue::UNDEFINED] {
        let refused = sdk.send_with(Request::Key(room_id.clone()), &beside)?;
        let (_, _, refused) = sdk.reply(refused).await?;
        check(matches!(refused, Err(ClientError::Config(_))), || {
            format!("the key {beside:?} gave {refused:?}")
        })?;
    }
    reads(&sdk, &table, &secret).await?;
    sdk.ok(Request::RemoveKey(room_id.clone())).await?;
    let get = Request::Table(table.clone(), TableCall::Get(key(1).into()));
    let without = sdk.call(get).await?;
    check(matches!(without, Err(ClientError::Decryption(_))), || {
        format!("the secret without a key reads {without:?}")
    })?;
    let more = row(
        2,
        "another",
        &[("text", Value::from(sealed("two").as_str()))],
    );
    let unsealed = sdk
        .call(Request::Table(
            table.clone(),
            TableCall::Insert(more.into()),
        ))
        .await?;
    check(matches!(unsealed, Err(ClientError::Crypto(_))), || {
        format!("a write without a key gave {unsealed:?}")
    })?;
    let again = sdk.send_with(Request::Key(room_id.clone()), &key_of_room)?;
    check(sdk.reply(again).await?.2 == Ok(Answer::Done), || {
        "the key given again was refused".to_string()
    })?;
    reads(&sdk, &table, &secret).await?;
    sent(&id, 2).await?;
    sdk.ok(Request::Shutdown).await?;
    // Once the client shut down, the key is still of the engine of the Worker.
    let late = sdk.send_with(Request::Key(room_id.clone()), &key_of_room)?;
    check(sdk.reply(late).await?.2 == Ok(Answer::Done), || {
        "the key after the shutdown was refused".to_string()
    })?;
    sdk.no_strays()
}

/// Reads the row 1 of `table` through `sdk`, which has to be `expected`.
async fn reads(sdk: &Sdk, table: &Table, expected: &Row) -> Result<(), JsError> {
    let got = sdk
        .ok(Request::Table(table.clone(), TableCall::Get(key(1).into())))
        .await?;
    check(
        matches!(&got, Answer::Row(Some(got)) if same(got, expected)),
        || format!("the secret reads {got:?}"),
    )
}

/// The token that the Worker asks the page for: the open of a room waits for the answer of the
/// page to its `Notice::Token`, and opens with it.
#[wasm_bindgen]
pub async fn worker_token(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "worker_token", token(&run)).await
}

async fn token(run: &str) -> Result<(), JsError> {
    let room_id = create_room(run, "token").await?;
    let sdk = Sdk::start(true, false)?;
    let opened = sdk.ok(open(config(run, "token", "/", false))).await?;
    let Answer::ClientId(client_id) = opened else {
        return Err(fail(format!("the open gave {opened:?}")));
    };
    let opening = sdk.send(on_room(&room_id, RoomCall::Open))?;
    let (_, _, asked) = sdk.notice().await?;
    let Notice::Token {
        request,
        client_id: asked_for,
        room_id: asked_in,
        ..
    } = asked
    else {
        return Err(fail(format!(
            "the Worker posted {asked:?}, not a request of a token"
        )));
    };
    check(asked_for == client_id && asked_in == room_id, || {
        format!("the Worker asked for a token of {asked_for} in {asked_in}")
    })?;
    sleep(QUIET_MS).await?;
    check(!sdk.replied(opening), || {
        "the room opened before the page answered".to_string()
    })?;
    let token = token_of(client_id.as_str(), room_id.as_str()).await?;
    let answered = sdk.send(Request::Token(request, Some(token)))?;
    let (answered, _, _) = sdk.reply(answered).await?;
    let (came, _, room) = sdk.reply(opening).await?;
    check(room == Ok(Answer::Done) && came > answered, || {
        format!("the open of the room gave {room:?}, {came} after the answer {answered}")
    })?;
    let status = sdk.ok(on_room(&room_id, RoomCall::Status)).await?;
    check(
        matches!(&status, Answer::Status(status) if status.registered),
        || format!("the room is {status:?}"),
    )?;
    sdk.ok(Request::Shutdown).await?;
    sdk.no_strays()
}

/// Writes the rows `1..=5` of `users` through `sdk`, each taken by the server, and sends one more,
/// the 6th, without waiting for it.
async fn written(sdk: &Sdk, room_id: &RoomId) -> Result<(), JsError> {
    for id in 1..=5 {
        sdk.ok(on_users(room_id, TableCall::Insert(user(id).into())))
            .await?;
    }
    sdk.send(on_users(room_id, TableCall::Insert(user(6).into())))?;
    Ok(())
}

/// The rows of `room_id` that `sdk` reads once it opened it: the five that were taken, and the
/// one in flight at most.
async fn applied(sdk: &Sdk, room_id: &RoomId) -> Result<(), JsError> {
    sdk.ok(on_room(room_id, RoomCall::Open)).await?;
    let rows = sdk
        .ok(on_users(room_id, TableCall::Scan(Scan::new().into())))
        .await?;
    let ids = ids(&rows)?;
    let taken: Vec<i64> = (1..=5).collect();
    check(ids == taken || ids == [&taken[..], &[6]].concat(), || {
        format!("the room reopens with {ids:?}")
    })
}

/// Opens the client of the scenario `name` in `first`, with its room written, and in `second` an
/// open with `share`, which follows the first: it gives the client id of the first, while the
/// second waits in the queue of the lock of the directory.
async fn followed(run: &str, name: &str, first: &Sdk, second: &Sdk) -> Result<RoomId, JsError> {
    let room_id = create_room(run, name).await?;
    let client_id = first.ok(open(config(run, name, "/", false))).await?;
    first.ok(on_room(&room_id, RoomCall::Open)).await?;
    written(first, &room_id).await?;
    let following = second.ok(open(config(run, name, "/", true))).await?;
    check(
        matches!(client_id, Answer::ClientId(_)) && following == client_id,
        || format!("the second open gave {following:?}, and the first {client_id:?}"),
    )?;
    queued(&lock_name(run, name)).await?;
    Ok(room_id)
}

/// Waits until the lock `name` is held, and one request waits in its queue, within [`WAIT_MS`]:
/// the Worker that waits for it may still be loading its module.
async fn queued(name: &str) -> Result<(), JsError> {
    let deadline = now()? + WAIT_MS;
    loop {
        let locks = locks(name).await?;
        if locks == (1, 1) {
            return Ok(());
        }
        check(now()? < deadline, || {
            format!("the lock {name} is held and waited for as {locks:?}, not (1, 1)")
        })?;
        sleep(5).await?;
    }
}

/// A panic in the Worker (a command of the steps): its `error` event reaches the page, and the
/// Worker closes by itself, which this page does not terminate: the other Worker, which followed
/// it, sees it go, holds the directory and announces itself, and the room reopens with what was
/// applied. The hook that the module had before the entry point runs too, and nothing of the
/// Worker comes after its error, also from two tasks that were ready when it panicked, and gave the
/// entry point commands.
#[wasm_bindgen]
pub async fn worker_panic(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "worker_panic", panic(&run)).await
}

async fn panic(run: &str) -> Result<(), JsError> {
    let (first, second) = (Sdk::start(false, true)?, Sdk::start(true, true)?);
    let room_id = followed(run, "panic", &first, &second).await?;
    let announcements = Listener::new(&lock_name(run, "panic"))?;
    // A file of the layer over the OPFS that the first holds, out of its directory, which a task
    // ready when it panics writes to.
    let held = format!("{}/held", directory(run, "panic-held"));
    first.post_raw(
        &Array::of2(&"hold".into(), &held.as_str().into()),
        &Array::new(),
    )?;
    let holds = first.string("held").await?;
    check(holds == "held", || format!("holding a file gave {holds}"))?;
    let panicked = now()?;
    first.post_raw(&"panic".into(), &Array::new())?;
    let (errored, message) = first.error().await?;
    // The hook that the module had runs after the one of the entry point, and posts the message
    // of the panic, before the error or after it; and no message of the codec comes after the
    // error, also from the tasks that were ready when it panicked, and gave the entry point
    // commands.
    let hook = first.string("panicked: ").await?;
    check(hook.contains("on purpose"), || {
        format!("the hook posted {hook}")
    })?;
    let (led, _, _) = announcements.announced().await?;
    let note = format!(
        "the error of the panic {:.1} ms after it ({message}); the other tab led {:.1} ms after it",
        errored - panicked,
        led - panicked,
    );
    crate::client::note(&note);
    applied(&second, &room_id).await?;
    second.ok(Request::Shutdown).await?;
    first.nothing_after_the_error()?;
    // The layer over the OPFS refused the write of the task that was ready: the file is empty.
    let held = read_whole(Path::new(&held)).await?;
    check(held.is_empty(), || {
        let held = String::from_utf8_lossy(&held);
        format!("once the Worker panicked, its file was written: {held:?}")
    })?;
    first.no_strays()?;
    second.no_strays()
}

/// What the file `path` holds, through the layer over the OPFS, once the Worker that held it let
/// it go, within [`WAIT_MS`].
async fn read_whole(path: &Path) -> Result<Vec<u8>, JsError> {
    let deadline = now()? + WAIT_MS;
    let file = loop {
        match OpfsFiles.open_read(path).await {
            Ok(file) => break file,
            Err(err) => check(now()? < deadline, || {
                format!("{} did not open: {err}", path.display())
            })?,
        }
        sleep(5).await?;
    };
    let size = file.size().await.map_err(layer("size"))?;
    file.read_at(0, size as usize).await.map_err(layer("read"))
}

/// An allocation that fails in the Worker (a command of the steps): no hook sees it, and it
/// reaches the page as the `error` event of the Worker, which the page terminates then: the other
/// Worker, which followed it, holds the directory and announces itself, and opens the room with
/// what was applied. A Worker whose page does not terminate it keeps the directory, and the other
/// follows it until it terminates.
#[wasm_bindgen]
pub async fn worker_alloc(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "worker_alloc", alloc(&run)).await
}

async fn alloc(run: &str) -> Result<(), JsError> {
    let (first, second) = (Sdk::start(true, true)?, Sdk::start(true, true)?);
    let room_id = followed(run, "alloc", &first, &second).await?;
    let directory = Listener::new(&lock_name(run, "alloc"))?;
    first.post_raw(&"allocate".into(), &Array::new())?;
    first.error().await?;
    directory.announced().await?;
    applied(&second, &room_id).await?;
    second.ok(Request::Shutdown).await?;
    second.no_strays()?;

    // Without the page, the Worker keeps the directory: the other follows it until it terminates.
    let (first, second) = (Sdk::start(false, true)?, Sdk::start(true, true)?);
    let room_id = followed(run, "alloc-kept", &first, &second).await?;
    let directory = Listener::new(&lock_name(run, "alloc-kept"))?;
    first.post_raw(&"allocate".into(), &Array::new())?;
    first.error().await?;
    sleep(1000).await?;
    let queue = locks(&lock_name(run, "alloc-kept")).await?;
    check(directory.announcements() == 0 && queue == (1, 1), || {
        format!("without the page, the lock of the directory is held and waited for as {queue:?}")
    })?;
    first.worker.terminate();
    directory.announced().await?;
    applied(&second, &room_id).await?;
    second.ok(Request::Shutdown).await?;
    second.no_strays()
}

/// A shutdown of a Worker that follows another, and of one whose open waits for a directory that
/// no tab serves (the harness holds its lock): each replies without waiting for the other, and
/// then a command of a room is `RoomClosed`; the open that waited gives `InUse`; the request of
/// each leaves the queue of the lock; and once the other lets the directory go, nothing of them
/// takes the lock, and another Worker opens the directory without waiting.
#[wasm_bindgen]
pub async fn worker_shutdown_waiting(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "worker_shutdown_waiting", shutdown_waiting(&run)).await
}

/// Shuts `sdk` down, whose client is not open: `Done`, within [`LATE_MS`], and then a command of
/// `room_id` is `RoomClosed`. How long its reply took.
async fn shut_down(sdk: &Sdk, room_id: &RoomId) -> Result<f64, JsError> {
    let sent_at = now()?;
    let shutdown = sdk.send(Request::Shutdown)?;
    let (_, replied, done) = sdk.reply(shutdown).await?;
    let took = replied - sent_at;
    check(done == Ok(Answer::Done) && took <= LATE_MS, || {
        format!("the shutdown gave {done:?} {took:.1} ms after it")
    })?;
    let after = sdk.call(on_room(room_id, RoomCall::Open)).await?;
    check(
        after == Err(ClientError::RoomClosed(room_id.clone())),
        || format!("a room after the shutdown gave {after:?}"),
    )?;
    Ok(took)
}

async fn shutdown_waiting(run: &str) -> Result<(), JsError> {
    let name = lock_name(run, "waiting");
    let (first, second) = (Sdk::start(true, true)?, Sdk::start(true, true)?);
    let room_id = followed(run, "waiting", &first, &second).await?;
    let following = shut_down(&second, &room_id).await?;
    check(locks(&name).await? == (1, 0), || {
        "the request of the follower is still in the queue".to_string()
    })?;
    first.ok(Request::Shutdown).await?;
    check(locks(&name).await? == (0, 0), || {
        "the lock is held once the first shut down".to_string()
    })?;
    let third = Sdk::start(true, true)?;
    opened(&third, config(run, "waiting", "/", false), &room_id).await?;
    third.ok(Request::Shutdown).await?;

    // An open that waits for a directory whose lock the harness holds, without a leader.
    let name = lock_name(run, "waiting-held");
    let held = take_lock(&name).await?;
    let held = held.ok_or_else(|| fail("the lock of the directory is taken"))?;
    let waiter = Sdk::start(true, true)?;
    let waiting = waiter.send(open(config(run, "waiting-held", "/", true)))?;
    queued(&name).await?;
    let waited = shut_down(&waiter, &room_id).await?;
    let (_, _, refused) = waiter.reply(waiting).await?;
    check(matches!(refused, Err(ClientError::InUse(_))), || {
        format!("the open cut gave {refused:?}")
    })?;
    check(locks(&name).await? == (1, 0), || {
        "the request of the open cut is still in the queue".to_string()
    })?;
    held.release().await?;
    check(locks(&name).await? == (0, 0), || {
        "the lock is held once the harness let it go".to_string()
    })?;
    let fourth = Sdk::start(true, true)?;
    let opened = fourth
        .ok(open(config(run, "waiting-held", "/", false)))
        .await?;
    check(matches!(opened, Answer::ClientId(_)), || {
        format!("the open once the harness let the directory go gave {opened:?}")
    })?;
    fourth.ok(Request::Shutdown).await?;
    for sdk in [&first, &second, &third, &waiter, &fourth] {
        sdk.no_strays()?;
    }
    crate::client::note(&format!(
        "the shutdown of a follower replied {following:.1} ms after it, and that of an open that \
         waited {waited:.1} ms after it"
    ));
    Ok(())
}
