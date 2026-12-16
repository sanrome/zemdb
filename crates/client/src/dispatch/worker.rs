//! The entry points of a browser Worker, in WebAssembly: each takes the messages of its page,
//! reads each command with its codec and gives it to the tab of the Worker ([`Tab`]), with the key
//! next to a command of a key, and posts to the page what the front of the tab publishes, with the
//! same codec: [`start_worker`] with the binary codec, each message in an `ArrayBuffer` of its own,
//! which it transfers, and [`start_js_worker`] with the codec of objects of JavaScript, each
//! message an object, by structured clone. The tab follows the tab that holds its directory, or
//! holds it and serves the other tabs, through the `BroadcastChannel`s and the Web Locks of the
//! Worker ([`BrowserTabs`]); its platform opens the client over the engine and the metadata of the
//! Origin Private File System, with the transport over `fetch` and the engine over WebCrypto, whose
//! keys its front gives.
//!
//! Only the codecs ([`Codec`]) know how a message reads and posts.

use async_trait::async_trait;
use js_sys::{Array, ArrayBuffer, Reflect, Uint8Array};
use std::cell::Cell;
use std::path::Path;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use wasm_bindgen::prelude::*;
use wasm_bindgen::JsCast;
use web_sys::{DedicatedWorkerGlobalScope, MessageEvent};
use zemdb_core::CryptoEngine;
use zemdb_storage::files::OpfsFiles;
use zemdb_storage::{DiskStorageEngine, DiskStorageOptions};

use super::posted::Objects;
use super::tabs::BrowserTabs;
use super::{
    codec, Command, Cut, DispatchConfig, Granted, Keys, Message, PageTokens, Platform, Reply, Tab,
    Undecodable,
};
use crate::directory_lock;
use crate::{
    ClientError, FetchTransport, FetchTransportConfig, FileMetadata, WebCryptoEngine, ZemdbClient,
};

#[wasm_bindgen]
extern "C" {
    /// `close()` of the global scope, that of the Worker: the tasks that it has queued are
    /// discarded, and it queues no other, but the microtasks of the checkpoint in progress, the
    /// tasks of the event loop of the module that are ready, still run.
    #[wasm_bindgen(js_name = close)]
    fn close_worker();
}

thread_local! {
    /// Whether the entry point started in this Worker.
    static STARTED: Cell<bool> = const { Cell::new(false) };
}

/// Whether the module panicked: from then on the entry point takes no message, and posts nothing.
static PANICKED: AtomicBool = AtomicBool::new(false);

/// Starts the entry point of the dedicated Worker that it is called in, once: its messages, from
/// here on, are the commands of its page, and `early` holds those that came before, in their
/// order, which it takes first. A Worker whose module waits for its instantiation keeps them from
/// its first line, since a message without a listener is lost.
///
/// A message is the `ArrayBuffer` of a command, or an array whose first element is one and whose
/// second is the key of a command of a key (a `CryptoKey`, by structured clone); anything else
/// is not a message, and gets no reply. A command that does not decode gets `Config` if it has a
/// tab and an id. Every other goes to the tab of the Worker, which enters the directory of its
/// `Open`, with `share` or without it, with the server as the transport normalizes it against the
/// location of the Worker: its front gives the key of a command of a key to the engine of the
/// Worker, in a later turn than the commands before it, and answers it as `set_key` and
/// `remove_key` answer, and then the subscriptions of the room subscribe again.
///
/// From here on a panic, which leaves the instance unusable, marks it: the entry point takes no
/// other message and posts nothing more, the file layer over the Origin Private File System does
/// nothing more (`OpfsFiles::refuse`), and the Worker closes, as a crash, which releases its
/// files, the lock of its directory and that of its tab, and its channels, so the tabs that
/// follow it see that it went away; then the panic hook it had runs. The tasks of the module
/// that are ready when it panics may still run, but they reach neither the page nor the files.
/// Its page learns it by the `error` event of the Worker, as for an allocation that fails, which
/// no hook sees, terminates it then, and takes nothing more from it. A panic hook of the module of
/// its own goes before `start_worker`; one set afterwards replaces this one, so it has to run it
/// (`std::panic::take_hook`), or a panic leaves the Worker alive.
pub fn start_worker(early: &Array) -> Result<(), ClientError> {
    start(early, Binary)
}

/// Starts the entry point of the dedicated Worker that it is called in, once, as
/// [`start_worker`] does, with the codec of objects of JavaScript in place of the binary one: a
/// message of the page is an object with its `id`, its `type` and the fields of its command
/// (`read_object`), with the key of a `setKey` in its `key`, and a message for the page is an
/// object, which it posts by structured clone (`posted`). Anything that is not an object with an
/// `id` is not a message, and gets no reply; a message whose command does not read gets its error.
/// The mode of the page, of its `open`, holds once its open opened.
pub fn start_js_worker(early: &Array) -> Result<(), ClientError> {
    start(early, Objects::default())
}

/// Starts the entry point with `codec`.
fn start<C: Codec>(early: &Array, codec: C) -> Result<(), ClientError> {
    let scope = dedicated(js_sys::global().into())?;
    started()?;
    let panicked = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        PANICKED.store(true, Ordering::SeqCst);
        OpfsFiles::refuse();
        close_worker();
        panicked(info);
    }));
    let entry = Entry::new(scope.clone(), codec, &Arc::new(WebCryptoEngine::new()));
    for data in early.iter() {
        entry.take(&data);
    }
    let take = Closure::<dyn FnMut(MessageEvent)>::new(move |event: MessageEvent| {
        entry.take(&event.data());
    });
    scope.set_onmessage(Some(take.as_ref().unchecked_ref()));
    // It lives as long as the Worker.
    take.forget();
    Ok(())
}

/// `global` as the scope of a dedicated Worker, the only one where the entry point runs.
fn dedicated(global: JsValue) -> Result<DedicatedWorkerGlobalScope, ClientError> {
    let not_dedicated = || ClientError::Config("The entry point runs in a dedicated Worker".into());
    global.dyn_into().map_err(|_| not_dedicated())
}

/// Marks the entry point started in this Worker: once only.
fn started() -> Result<(), ClientError> {
    match STARTED.with(|started| started.replace(true)) {
        true => Err(ClientError::Config("The entry point started".to_string())),
        false => Ok(()),
    }
}

/// How an entry point reads a message of its page and posts one to it.
trait Codec: 'static {
    /// Reads `data`, a message of the page: `None` if it is not one; else its command and what
    /// goes next to it, or the reply that its error gets.
    fn read(&self, data: &JsValue) -> Option<Result<(Command, JsValue), Reply>>;

    /// Posts `message` to the page, through `scope`.
    fn post(&self, scope: &DedicatedWorkerGlobalScope, message: Message);
}

/// The binary codec: each message in an `ArrayBuffer`.
struct Binary;

impl Codec for Binary {
    fn read(&self, data: &JsValue) -> Option<Result<(Command, JsValue), Reply>> {
        let (bytes, length, beside) = read(data)?;
        match codec::decode_command(&bytes, length) {
            Ok(command) => Some(Ok((command, beside))),
            Err(Undecodable {
                to: Some((tab, id)),
                why,
            }) => {
                let undecodable = format!("The command does not decode: {why}");
                let result = Err(ClientError::Config(undecodable));
                Some(Err(Reply { tab, id, result }))
            }
            Err(_) => None,
        }
    }

    /// Posts `message` in an `ArrayBuffer` that it transfers: a copy, out of the memory of the
    /// module, so nothing of it points there once it is posted.
    fn post(&self, scope: &DedicatedWorkerGlobalScope, message: Message) {
        let buffer = transferable(&codec::encode_message(&message));
        // An `ArrayBuffer` of its own, neither detached nor shared, always posts.
        drop(scope.post_message_with_transfer(&buffer, &Array::of1(&buffer)));
    }
}

impl Codec for Objects {
    fn read(&self, data: &JsValue) -> Option<Result<(Command, JsValue), Reply>> {
        Objects::read(self, data)
    }

    /// Posts `message` as an object, by structured clone: its strings and its `Uint8Array`s are
    /// already copies, out of the memory of the module.
    fn post(&self, scope: &DedicatedWorkerGlobalScope, message: Message) {
        // An object of strings, numbers, `bigint`s, `Date`s and `Uint8Array`s always clones.
        drop(scope.post_message(&self.message(message)));
    }
}

/// What the entry point keeps: the tab of the Worker, the scope it posts to, and its codec.
struct Entry<C> {
    tab: Tab<JsValue>,
    scope: DedicatedWorkerGlobalScope,
    codec: Rc<C>,
}

impl<C: Codec> Entry<C> {
    /// The entry point over `scope` with `codec`, whose tab gives the keys of the pages to
    /// `crypto`, the engine of its client.
    fn new(scope: DedicatedWorkerGlobalScope, codec: C, crypto: &Arc<WebCryptoEngine>) -> Self {
        let codec = Rc::new(codec);
        let platform = Browser {
            crypto: Arc::clone(crypto),
        };
        let keys = Arc::clone(crypto) as Arc<dyn Keys<JsValue>>;
        let (posting, poster) = (scope.clone(), Rc::clone(&codec));
        let publish = move |message| post(&posting, &*poster, message);
        Self {
            tab: Tab::new(BrowserTabs, keys, platform, names, publish),
            scope,
            codec,
        }
    }

    /// Takes a message of the page, unless the module panicked.
    fn take(&self, data: &JsValue) {
        if PANICKED.load(Ordering::SeqCst) {
            return;
        }
        match self.codec.read(data) {
            Some(Ok((command, beside))) => self.tab.take(command, beside),
            Some(Err(reply)) => post(&self.scope, &*self.codec, Message::Reply(reply)),
            None => {}
        }
    }
}

/// Posts `message` to the page with `codec`: nothing, once the module panicked.
fn post<C: Codec>(scope: &DedicatedWorkerGlobalScope, codec: &C, message: Message) {
    if PANICKED.load(Ordering::SeqCst) {
        return;
    }
    codec.post(scope, message);
}

/// The server of `config` as its transport normalizes it, against the location of the Worker, and
/// the name of the channel of the tabs of its directory, that of the lock of the directory:
/// `Config` for a transport that cannot work, or for a directory that the layer over the Origin
/// Private File System refuses.
fn names(config: &DispatchConfig) -> Result<(String, String), ClientError> {
    let server = transport(config).server()?;
    let directory = directory_lock::name(Path::new(&config.directory));
    let refused = |err| ClientError::Config(format!("The directory {}: {err}", config.directory));
    Ok((server, directory.map_err(refused)?))
}

/// The configuration of the transport of `config`.
fn transport(config: &DispatchConfig) -> FetchTransportConfig {
    let mut transport = FetchTransportConfig::new(config.server.clone());
    transport.idle_timeout = config.idle_timeout;
    transport.max_streams = config.max_streams;
    transport
}

/// The bytes of a message of the page, its length, and what comes next to them: of one that is
/// longer than a command may be, only its tab and its id are copied. `None` for one that is not a
/// message of the codec.
fn read(data: &JsValue) -> Option<(Vec<u8>, u64, JsValue)> {
    let (buffer, length, beside) = parts(data)?;
    let copied = match length <= codec::MAX_COMMAND_BYTES as u64 {
        true => length,
        false => 16,
    };
    Some((copy(&buffer, copied), length, beside))
}

/// The buffer of a message, an `ArrayBuffer` or the first element of an array whose second is what
/// comes next to it, with its length and what comes next to it: `None` for anything else.
pub(super) fn parts(data: &JsValue) -> Option<(ArrayBuffer, u64, JsValue)> {
    let (buffer, beside) = match data.dyn_ref::<Array>() {
        Some(parts) => (parts.get(0), parts.get(1)),
        None => (data.clone(), JsValue::UNDEFINED),
    };
    let buffer: ArrayBuffer = buffer.dyn_into().ok()?;
    let length = byte_length(&buffer);
    Some((buffer, length, beside))
}

/// The first `bytes` bytes of `buffer`, which holds them: none past 4 GiB.
pub(super) fn copy(buffer: &ArrayBuffer, bytes: u64) -> Vec<u8> {
    match u32::try_from(bytes) {
        // A view of a detached buffer, whose length is 0, would throw.
        Ok(0) | Err(_) => Vec::new(),
        Ok(bytes) => Uint8Array::new_with_byte_offset_and_length(buffer, 0, bytes).to_vec(),
    }
}

/// The length of `buffer`, also past 4 GiB, which a `u32` does not hold: `byteLength`, a number,
/// which a browser keeps below 2^53.
fn byte_length(buffer: &ArrayBuffer) -> u64 {
    let length = Reflect::get(buffer, &"byteLength".into()).ok();
    length.and_then(|length| length.as_f64()).unwrap_or(0.0) as u64
}

/// A copy of `bytes` in an `ArrayBuffer` of its own.
pub(super) fn transferable(bytes: &[u8]) -> ArrayBuffer {
    Uint8Array::from(bytes).buffer()
}

/// The platform of the Worker: the disk engine and the metadata over the Origin Private File
/// System in the directory of the configuration, the metadata waiting for the lock of their
/// directory if the configuration shares it, and telling once they have it, the transport over
/// `fetch` with its URL and its options, the tokens of the pages and the engine whose keys the
/// pages give.
struct Browser {
    crypto: Arc<WebCryptoEngine>,
}

#[async_trait(?Send)]
impl Platform for Browser {
    async fn open(
        &self,
        config: DispatchConfig,
        tokens: PageTokens,
        cut: Cut,
        granted: Granted,
    ) -> Result<ZemdbClient, ClientError> {
        let dir = Path::new(&config.directory);
        let transport = FetchTransport::new(transport(&config))?;
        let storage = DiskStorageEngine::new(DiskStorageOptions::new(dir))?;
        let metadata = FileMetadata::new(dir).wait(config.share).stop_waiting(cut);
        let metadata = metadata.on_locked(granted);
        let crypto = Some(Arc::clone(&self.crypto) as Arc<dyn CryptoEngine>);
        ZemdbClient::open(config.client, storage, metadata, transport, tokens, crypto).await
    }
}

#[cfg(test)]
#[path = "tests/worker.rs"]
mod tests;
