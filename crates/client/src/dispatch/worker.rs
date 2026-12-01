//! The entry point of a browser Worker, in WebAssembly: it takes each message of its page,
//! decodes its command with the binary codec, gives the key next to a command of a key to the
//! engine of the Worker and dispatches the others, and posts to the page what the dispatcher
//! publishes, each message in an `ArrayBuffer` of its own, which it transfers. Its platform opens
//! the client over the engine and the metadata of the Origin Private File System, with the
//! transport over `fetch` and the engine over WebCrypto.
//!
//! Only [`read`] and [`post`] know the codec, which another one may replace.

use async_trait::async_trait;
use js_sys::{Array, ArrayBuffer, Uint8Array};
use std::cell::Cell;
use std::path::Path;
use std::sync::Arc;
use wasm_bindgen::prelude::*;
use wasm_bindgen::JsCast;
use web_sys::{DedicatedWorkerGlobalScope, MessageEvent};
use zemdb_core::CryptoEngine;
use zemdb_storage::{DiskStorageEngine, DiskStorageOptions};

use super::{
    codec, Answer, Cut, DispatchConfig, Dispatcher, Message, PageTokens, Platform, Reply, Request,
    Undecodable,
};
use crate::{
    ClientError, FetchTransport, FetchTransportConfig, FileMetadata, WebCryptoEngine, ZemdbClient,
};

#[wasm_bindgen]
extern "C" {
    /// `close()` of the global scope, that of the Worker: it runs no other task.
    #[wasm_bindgen(js_name = close)]
    fn close_worker();
}

thread_local! {
    /// Whether the entry point started in this Worker.
    static STARTED: Cell<bool> = const { Cell::new(false) };
}

/// Starts the entry point of the dedicated Worker that it is called in, once: its messages, from
/// here on, are the commands of its page, and `early` holds those that came before, in their
/// order, which it takes first. A Worker whose module waits for its instantiation keeps them from
/// its first line, since a message without a listener is lost.
///
/// A message is the `ArrayBuffer` of a command, or an array whose first element is one and whose
/// second is the key of a command of a key (a `CryptoKey`, by structured clone); anything else
/// is not a message, and gets no reply. A command that does not decode gets `Config` if it has a
/// tab and an id. A command of a key is answered here, by the engine of the Worker, as
/// `set_key` and `remove_key` answer, and any other goes to the dispatcher.
///
/// From here on a panic closes the Worker, after the panic hook it had: the instance is unusable
/// after it, and closing ends the Worker as a crash does, which releases its files and the lock
/// of its directory. Its page learns it by the `error` event of the Worker, as for an allocation
/// that fails, which no hook sees, and terminates it then.
pub fn start_worker(early: &Array) -> Result<(), ClientError> {
    let scope: DedicatedWorkerGlobalScope = js_sys::global().dyn_into().map_err(|_| {
        ClientError::Config("The entry point runs in a dedicated Worker".to_string())
    })?;
    if STARTED.with(|started| started.replace(true)) {
        return Err(ClientError::Config("The entry point started".to_string()));
    }
    let panicked = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        close_worker();
        panicked(info);
    }));
    let crypto = Arc::new(WebCryptoEngine::new());
    let platform = Browser {
        crypto: Arc::clone(&crypto),
    };
    let posting = scope.clone();
    let entry = Entry {
        dispatcher: Dispatcher::new(platform, move |message| post(&posting, &message)),
        crypto,
        scope: scope.clone(),
    };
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

/// What the entry point keeps: the dispatcher, and the engine whose keys the page gives.
struct Entry {
    dispatcher: Dispatcher,
    crypto: Arc<WebCryptoEngine>,
    scope: DedicatedWorkerGlobalScope,
}

impl Entry {
    /// Takes a message of the page.
    fn take(&self, data: &JsValue) {
        let Some((bytes, length, beside)) = read(data) else {
            return;
        };
        let command = match codec::decode_command(&bytes, length) {
            Ok(command) => command,
            Err(Undecodable {
                to: Some((tab, id)),
                why,
            }) => {
                let undecodable = format!("The command does not decode: {why}");
                return self.reply(tab, id, Err(ClientError::Config(undecodable)));
            }
            Err(_) => return,
        };
        let (tab, id) = (command.tab, command.id);
        match command.request {
            Request::Key(room_id) => {
                let set = self.crypto.set_key(room_id, beside.unchecked_into());
                self.reply(tab, id, set.map(|()| Answer::Done));
            }
            Request::RemoveKey(room_id) => {
                self.crypto.remove_key(&room_id);
                self.reply(tab, id, Ok(Answer::Done));
            }
            _ => self.dispatcher.dispatch(command),
        }
    }

    fn reply(&self, tab: u64, id: u64, result: Result<Answer, ClientError>) {
        post(&self.scope, &Message::Reply(Reply { tab, id, result }));
    }
}

/// The bytes of a message of the page, its length, and what comes next to them: of one that is
/// longer than a command may be, only its tab and its id are copied. `None` for one that is not a
/// message of the codec.
fn read(data: &JsValue) -> Option<(Vec<u8>, usize, JsValue)> {
    let (buffer, beside) = match data.dyn_ref::<Array>() {
        Some(parts) => (parts.get(0), parts.get(1)),
        None => (data.clone(), JsValue::UNDEFINED),
    };
    let buffer: ArrayBuffer = buffer.dyn_into().ok()?;
    let length = buffer.byte_length() as usize;
    let copied = match length > codec::MAX_COMMAND_BYTES {
        true => 16,
        false => length,
    };
    // A view of a detached buffer, whose length is 0, would throw.
    let bytes = match copied {
        0 => Vec::new(),
        copied => Uint8Array::new_with_byte_offset_and_length(&buffer, 0, copied as u32).to_vec(),
    };
    Some((bytes, length, beside))
}

/// Posts `message` to the page in an `ArrayBuffer` that it transfers: a copy, out of the memory
/// of the module, so nothing of it points there once it is posted.
fn post(scope: &DedicatedWorkerGlobalScope, message: &Message) {
    let buffer = transferable(&codec::encode_message(message));
    // An `ArrayBuffer` of its own, neither detached nor shared, always posts.
    drop(scope.post_message_with_transfer(&buffer, &Array::of1(&buffer)));
}

/// A copy of `bytes` in an `ArrayBuffer` of its own.
fn transferable(bytes: &[u8]) -> ArrayBuffer {
    Uint8Array::from(bytes).buffer()
}

/// The platform of the Worker: the disk engine and the metadata over the Origin Private File
/// System in the directory of the configuration, the metadata waiting for the lock of their
/// directory if the configuration says so, the transport over `fetch` with its URL and its
/// options, the tokens of the pages and the engine whose keys the pages give.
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
    ) -> Result<ZemdbClient, ClientError> {
        let dir = Path::new(&config.directory);
        let mut transport = FetchTransportConfig::new(config.server);
        transport.idle_timeout = config.idle_timeout;
        transport.max_streams = config.max_streams;
        let transport = FetchTransport::new(transport)?;
        let storage = DiskStorageEngine::new(DiskStorageOptions::new(dir))?;
        let metadata = FileMetadata::new(dir).wait(config.wait).stop_waiting(cut);
        let crypto = Some(Arc::clone(&self.crypto) as Arc<dyn CryptoEngine>);
        ZemdbClient::open(config.client, storage, metadata, transport, tokens, crypto).await
    }
}

#[cfg(test)]
#[path = "tests/worker.rs"]
mod tests;
