//! The tabs of a directory of the client, which use one client through the tab that holds the
//! directory: the messages between their Workers ([`encode_tab_message`], [`decode_tab_message`]),
//! the channels and the locks they go through ([`Channels`], [`Locks`]), the keys of the engine of
//! a Worker ([`Keys`]), the front of a tab ([`Front`]), which speaks with its page, the leader,
//! whose hub serves the other tabs ([`Hub`]), and the search of a tab for it ([`Search`]).
//!
//! None of it depends on the browser: in the browser the channels are `BroadcastChannel`s and the
//! locks are Web Locks (`browser`), and natively the tests run them in memory, so the protocol
//! runs and is tested natively too. What goes next to a message, in the browser the `CryptoKey`
//! of a command of a key, is a parameter of the traits (`B`): a `JsValue` there.

#[cfg(target_arch = "wasm32")]
mod browser;
mod front;
mod hub;
mod message;
mod search;

use async_trait::async_trait;
use zemdb_core::RoomId;

pub use front::Front;
pub use hub::{tab_name, Entered, Hub, Tab};
pub use message::{
    decode_tab_message, encode_tab_message, tab_message_reads, Body, Discovery, NotRead,
    TabMessage, TAB_HEADER_BYTES,
};
pub use search::{Found, Search};

#[cfg(target_arch = "wasm32")]
pub(crate) use browser::BrowserTabs;

use crate::{ClientConcurrencyBounds, ClientError};

/// What opens the channels of a Worker by their names, as `new BroadcastChannel(name)` does in
/// the browser. `Send + Sync`, except in WebAssembly ([`ClientConcurrencyBounds`]).
pub trait Channels<B>: ClientConcurrencyBounds {
    /// A channel of the Worker: dropping it closes it.
    type Channel: Channel<B>;

    /// Opens a channel of `name`: from now on it receives what any other channel of the name,
    /// of any Worker of the origin, sends.
    fn open(&self, name: &str) -> Result<Self::Channel, ClientError>;

    /// Opens a channel of `name` only to send: nothing comes to it, so it keeps nothing, and its
    /// `receive` never ends (in the browser, a `BroadcastChannel` that nothing listens to).
    fn sender(&self, name: &str) -> Result<Self::Channel, ClientError>;
}

/// A channel open by its name, as a `BroadcastChannel` of the browser: what it sends goes to every
/// other channel of its name open at that moment, but not to itself, and those of one sender come
/// in the order it sent them, with no order with those of another channel nor with the grant of a
/// lock, and without telling the sender if one does not come.
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
pub trait Channel<B>: ClientConcurrencyBounds {
    /// Sends `message`, with `beside` next to it (in the browser, posted as an array with the
    /// message and what goes next to it, which crosses by structured clone).
    fn send(&self, message: &[u8], beside: B) -> Result<(), ClientError>;

    /// The next message that comes, once it comes. Dropped before, it takes nothing: the message
    /// comes to the next call.
    async fn receive(&self) -> Received<B>;
}

/// A message that a channel received.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Received<B> {
    /// Its first bytes: all of them, but for one too long to be read whole
    /// ([`tab_message_reads`] says how many to read).
    pub bytes: Vec<u8>,
    /// Its length.
    pub length: u64,
    /// What came next to it.
    pub beside: B,
}

/// The locks of a Worker by their names, as the Web Locks of the browser: an exclusive lock is
/// held by one agent of the origin at a time, the queue of a lock is granted in its order, a
/// request in shared mode is not granted while another agent holds the lock in exclusive mode, and
/// the locks of a Worker that ends are all released, and its requests leave their queues.
/// `Send + Sync`, except in WebAssembly ([`ClientConcurrencyBounds`]).
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
pub trait Locks: ClientConcurrencyBounds {
    /// What holds an exclusive lock: dropping it releases the lock.
    type Held: ClientConcurrencyBounds;

    /// The exclusive lock of `name`, once it is granted, which the Worker holds until it drops
    /// what this gives, or ends. Dropped before, its request leaves the queue (in the browser,
    /// with its `AbortSignal`).
    async fn exclusive(&self, name: &str) -> Result<Self::Held, ClientError>;

    /// Ends once the lock of `name` is granted in shared mode, so once no other agent holds it in
    /// exclusive mode, and lets it go at once: the agent that held it, and never takes it again,
    /// went away. Dropped before, its request leaves the queue (in the browser, with its
    /// `AbortSignal`).
    async fn shared(&self, name: &str) -> Result<(), ClientError>;
}

/// The keys of the engine of a Worker, which its front gives the commands of a key of its page:
/// in the browser, the `WebCryptoEngine` of the Worker, with the `CryptoKey` that comes next to
/// the message of the command. `Send + Sync`, except in WebAssembly ([`ClientConcurrencyBounds`]).
pub trait Keys<B>: ClientConcurrencyBounds {
    /// Gives `room_id` the key that came next to its command, in place of the one it had:
    /// `Config` for what is not a key of the engine, and the room keeps the key it had.
    fn set_key(&self, room_id: RoomId, key: B) -> Result<(), ClientError>;

    /// Takes the key of `room_id` away: whether it had one.
    fn remove_key(&self, room_id: &RoomId) -> bool;
}

#[cfg(target_arch = "wasm32")]
impl Keys<wasm_bindgen::JsValue> for crate::WebCryptoEngine {
    fn set_key(&self, room_id: RoomId, key: wasm_bindgen::JsValue) -> Result<(), ClientError> {
        use wasm_bindgen::JsCast;
        // The engine checks that it is a `CryptoKey` before it takes it.
        crate::WebCryptoEngine::set_key(self, room_id, key.unchecked_into())
    }

    fn remove_key(&self, room_id: &RoomId) -> bool {
        crate::WebCryptoEngine::remove_key(self, room_id)
    }
}
