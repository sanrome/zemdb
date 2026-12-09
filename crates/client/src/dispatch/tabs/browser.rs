//! The channels and the locks of the tabs in the browser: a `BroadcastChannel` of the global scope
//! of the Worker for each channel, and its Web Locks (`navigator.locks`), in shared mode and in
//! exclusive mode, each request waiting in the queue of its lock until it comes or is dropped.

use async_trait::async_trait;
use js_sys::Array;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::Rc;
use std::task::{Poll, Waker};
use tokio::sync::oneshot;
use wasm_bindgen::prelude::*;
use wasm_bindgen::JsCast;
use web_sys::{BroadcastChannel, MessageEvent};

use super::super::worker::{copy, parts, transferable};
use super::{tab_message_reads, Channel, Channels, Locks, Received, TAB_HEADER_BYTES};
use crate::directory_lock::{request, DirectoryLock};
use crate::fetch_transport::describe;
use crate::ClientError;

/// The channels and the locks of the Worker that it runs in, in the browser.
pub(crate) struct BrowserTabs;

impl Channels<JsValue> for BrowserTabs {
    type Channel = BrowserChannel;

    fn open(&self, name: &str) -> Result<BrowserChannel, ClientError> {
        BrowserChannel::new(name, true)
    }

    fn sender(&self, name: &str) -> Result<BrowserChannel, ClientError> {
        BrowserChannel::new(name, false)
    }
}

#[async_trait(?Send)]
impl Locks for BrowserTabs {
    type Held = DirectoryLock;

    async fn exclusive(&self, name: &str) -> Result<DirectoryLock, ClientError> {
        let (held, granted) = request(name, false, true).map_err(not_asked)?;
        came(granted.await)?;
        Ok(held)
    }

    async fn shared(&self, name: &str) -> Result<(), ClientError> {
        let (held, granted) = request(name, true, true).map_err(not_asked)?;
        came(granted.await)?;
        // Granted in shared mode: let go of it at once.
        drop(held);
        Ok(())
    }
}

fn not_asked(err: std::io::Error) -> ClientError {
    ClientError::Config(format!("The lock was not asked for: {err}"))
}

/// Whether a request that waits got its lock: `Config` for one that failed, as once its Worker
/// ends.
fn came(
    granted: Result<std::io::Result<bool>, oneshot::error::RecvError>,
) -> Result<(), ClientError> {
    match granted {
        Ok(Ok(true)) => Ok(()),
        Ok(Err(err)) => Err(ClientError::Config(format!("The lock did not come: {err}"))),
        // A request that waits is never refused, nor ends unanswered but with its Worker.
        _ => Err(ClientError::Config("The lock did not come".to_string())),
    }
}

/// A `BroadcastChannel`, open until it is dropped. One that receives keeps what comes to it until
/// `receive` takes it, each message in an event of its own of the event loop; one only to send has
/// no listener, and keeps nothing. Dropped, it closes, and its listener goes with it.
pub(crate) struct BrowserChannel {
    channel: BroadcastChannel,
    inbox: Option<Listening>,
}

/// What a channel that receives keeps, and its listener, which keeps what comes.
struct Listening {
    inbox: Rc<Inbox>,
    _listener: Closure<dyn FnMut(MessageEvent)>,
}

/// What came to a channel and was not taken yet, in its order, and what wakes the task that waits
/// for it.
#[derive(Default)]
struct Inbox {
    queue: RefCell<VecDeque<Received<JsValue>>>,
    waiting: RefCell<Option<Waker>>,
}

impl BrowserChannel {
    /// Opens the channel `name`, which receives if it `listens`.
    fn new(name: &str, listens: bool) -> Result<Self, ClientError> {
        let channel = BroadcastChannel::new(name).map_err(|err| {
            ClientError::Config(format!(
                "The channel {name} did not open: {}",
                describe(&err)
            ))
        })?;
        let inbox = listens.then(|| {
            let inbox = Rc::new(Inbox::default());
            let into = Rc::clone(&inbox);
            let listener = Closure::<dyn FnMut(MessageEvent)>::new(move |event: MessageEvent| {
                if let Some(received) = read(&event.data()) {
                    into.queue.borrow_mut().push_back(received);
                    // It wakes the task with nothing borrowed.
                    let waiting = into.waiting.borrow_mut().take();
                    if let Some(waiting) = waiting {
                        waiting.wake();
                    }
                }
            });
            channel.set_onmessage(Some(listener.as_ref().unchecked_ref()));
            Listening {
                inbox,
                _listener: listener,
            }
        });
        Ok(Self { channel, inbox })
    }
}

impl Drop for BrowserChannel {
    fn drop(&mut self) {
        self.channel.set_onmessage(None);
        // A message in flight to a closed channel does not come.
        self.channel.close();
    }
}

#[async_trait(?Send)]
impl Channel<JsValue> for BrowserChannel {
    fn send(&self, message: &[u8], beside: JsValue) -> Result<(), ClientError> {
        let buffer = transferable(message);
        let data: JsValue = match beside.is_undefined() {
            true => buffer.into(),
            false => Array::of2(&buffer, &beside).into(),
        };
        self.channel.post_message(&data).map_err(|err| {
            ClientError::Config(format!("The channel did not send: {}", describe(&err)))
        })
    }

    async fn receive(&self) -> Received<JsValue> {
        let Some(Listening { inbox, .. }) = &self.inbox else {
            return std::future::pending().await;
        };
        std::future::poll_fn(|context| match inbox.queue.borrow_mut().pop_front() {
            Some(received) => Poll::Ready(received),
            None => {
                *inbox.waiting.borrow_mut() = Some(context.waker().clone());
                Poll::Pending
            }
        })
        .await
    }
}

/// What came to a channel: of an `ArrayBuffer`, or of an array whose first element is one and
/// whose second is what came next to it, the bytes that [`tab_message_reads`] says, read from its
/// first ones. `None` for anything else, which is not a message of the tabs.
fn read(data: &JsValue) -> Option<Received<JsValue>> {
    let (buffer, length, beside) = parts(data)?;
    let head = copy(&buffer, length.min(TAB_HEADER_BYTES as u64));
    let reads = tab_message_reads(&head, length);
    let bytes = match reads > head.len() as u64 {
        true => copy(&buffer, reads),
        false => head,
    };
    Some(Received {
        bytes,
        length,
        beside,
    })
}

#[cfg(test)]
#[path = "tests/browser.rs"]
mod tests;
