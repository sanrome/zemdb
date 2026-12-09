//! The unit tests of the channels and the locks of the tabs in the browser, in a dedicated Worker
//! with `wasm-bindgen-test`: what the protocol between the tabs asks of the `BroadcastChannel`s
//! and of the Web Locks of the browser, and the steps of the browser harness do not reach. A
//! channel delivers what one sends in its order, with what goes next to it, to the channels of its
//! name open when it sends it, but not to itself, nor to one opened afterwards, also once the
//! sender closed at once; one only to send receives nothing; of a message too long, only the bytes
//! that are read; and what is not a message of the tabs does not come. A request of a lock in
//! shared mode waits while another holds it in exclusive mode, and comes once it is released,
//! letting it go at once; one in exclusive mode waits for the other; and a request dropped while
//! it waits leaves the queue of its lock.

use super::*;
use crate::dispatch::{encode_tab_message, Body, Command, Request, TabMessage};
use crate::rt;
use js_sys::{Function, Promise, Reflect};
use std::time::Duration;
use wasm_bindgen_futures::JsFuture;
use wasm_bindgen_test::{wasm_bindgen_test, wasm_bindgen_test_configure};

wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A margin for a moment in which a slow machine stalls.
const LATE: Duration = Duration::from_millis(400);

/// How long a test waits for what does not come: what was sent before came by then, and the
/// runner gives the unit tests of the crate 20 s in all.
const QUIET: Duration = Duration::from_millis(100);

/// A name of its own for a channel or a lock of a test.
fn named(what: &str) -> String {
    format!("tests/{what}-{:032x}", rt::random_uuid())
}

/// What comes next to `channel`, within [`LATE`].
async fn next(channel: &BrowserChannel) -> Option<Received<JsValue>> {
    rt::timeout(LATE, channel.receive()).await.ok()
}

/// Whether nothing comes to `channel` within [`QUIET`].
async fn nothing(channel: &BrowserChannel) -> bool {
    rt::timeout(QUIET, channel.receive()).await.is_err()
}

#[wasm_bindgen_test]
async fn a_channel_delivers_in_its_order_to_those_open_and_not_to_itself_nor_to_one_opened_afterwards(
) {
    let name = named("order");
    let (sender, open) = (
        BrowserTabs.open(&name).unwrap(),
        BrowserTabs.open(&name).unwrap(),
    );
    for byte in 0..50u8 {
        sender.send(&[byte], JsValue::UNDEFINED).unwrap();
    }
    let afterwards = BrowserTabs.open(&name).unwrap();
    for byte in 0..50u8 {
        let came = next(&open).await.expect("a message did not come");
        assert_eq!((came.bytes, came.length), (vec![byte], 1));
        assert!(came.beside.is_undefined());
    }
    assert!(nothing(&afterwards).await);
    assert!(nothing(&sender).await);
    // Open, it takes what is sent from then on.
    sender.send(&[7], JsValue::UNDEFINED).unwrap();
    assert_eq!(next(&afterwards).await.unwrap().bytes, [7]);
    assert_eq!(next(&open).await.unwrap().bytes, [7]);
}

#[wasm_bindgen_test]
async fn a_message_comes_also_once_its_sender_closed_at_once() {
    let name = named("closed");
    let open = BrowserTabs.open(&name).unwrap();
    for byte in 0..5u8 {
        let sender = BrowserTabs.sender(&name).unwrap();
        sender.send(&[byte], JsValue::UNDEFINED).unwrap();
        drop(sender);
    }
    for byte in 0..5u8 {
        assert_eq!(next(&open).await.expect("it did not come").bytes, [byte]);
    }
    // Closed, a channel sends nothing, and nothing comes to it.
    let closed = BrowserTabs.open(&name).unwrap();
    let channel = closed.channel.clone();
    drop(closed);
    assert!(channel.post_message(&JsValue::from(1)).is_err());
}

#[wasm_bindgen_test]
async fn a_channel_only_to_send_receives_nothing_and_what_it_sends_comes() {
    let name = named("sender");
    let (only, open) = (
        BrowserTabs.sender(&name).unwrap(),
        BrowserTabs.open(&name).unwrap(),
    );
    assert!(only.inbox.is_none());
    open.send(&[1, 2], JsValue::from(3)).unwrap();
    assert!(nothing(&only).await);
    only.send(&[4], JsValue::from(5)).unwrap();
    let came = next(&open).await.expect("it did not come");
    assert_eq!((came.bytes, came.beside.as_f64()), (vec![4], Some(5.0)));
}

#[wasm_bindgen_test]
async fn a_channel_gives_what_came_next_to_a_message_and_of_one_too_long_the_bytes_that_are_read() {
    let name = named("read");
    let (sender, open) = (
        BrowserTabs.open(&name).unwrap(),
        BrowserTabs.open(&name).unwrap(),
    );
    let command = TabMessage {
        from: [9; 16],
        body: Body::Command(Command {
            tab: 0,
            id: 3,
            request: Request::ClientId,
        }),
    };
    let encoded = encode_tab_message(&command).unwrap();
    let beside = js_sys::Object::new();
    Reflect::set(&beside, &"a".into(), &"b".into()).unwrap();
    sender.send(&encoded, beside.into()).unwrap();
    let came = next(&open).await.expect("it did not come");
    assert_eq!(
        (came.bytes, came.length),
        (encoded.clone(), encoded.len() as u64)
    );
    let a = Reflect::get(&came.beside, &"a".into()).unwrap();
    assert_eq!(a.as_string().as_deref(), Some("b"));

    // Longer than a command may be: its prefix, its version, and the tab and the id of the command.
    let mut long = encoded.clone();
    long.resize(2 * crate::dispatch::MAX_COMMAND_BYTES, 0);
    let length = long.len() as u64;
    let reads = tab_message_reads(&long[..TAB_HEADER_BYTES], length) as usize;
    assert!(reads < encoded.len());
    sender.send(&long, JsValue::UNDEFINED).unwrap();
    let came = next(&open).await.expect("it did not come");
    assert_eq!((&came.bytes[..], came.length), (&long[..reads], length));

    // What is not a message of the tabs, posted by a channel of the browser, does not come; a
    // message after it does.
    let raw = web_sys::BroadcastChannel::new(&name).unwrap();
    for data in [JsValue::from("a string"), JsValue::from(7), JsValue::NULL] {
        raw.post_message(&data).unwrap();
    }
    raw.post_message(&Array::of1(&JsValue::from(1))).unwrap();
    sender.send(&[1], JsValue::UNDEFINED).unwrap();
    assert_eq!(next(&open).await.unwrap().bytes, [1]);
    raw.close();
}

/// How many requests of the lock `name` are held, and how many wait in its queue, as
/// `navigator.locks.query()` says.
async fn locks(name: &str) -> (usize, usize) {
    let navigator = Reflect::get(&js_sys::global(), &"navigator".into()).unwrap();
    let locks = Reflect::get(&navigator, &"locks".into()).unwrap();
    let query: Function = Reflect::get(&locks, &"query".into())
        .unwrap()
        .unchecked_into();
    let snapshot: Promise = query.call0(&locks).unwrap().unchecked_into();
    let snapshot = JsFuture::from(snapshot).await.unwrap();
    let count = |which: &str| {
        let requests: Array = Reflect::get(&snapshot, &which.into())
            .unwrap()
            .unchecked_into();
        let of = |request: &JsValue| {
            let named = Reflect::get(request, &"name".into()).unwrap();
            named.as_string().as_deref() == Some(name)
        };
        requests.iter().filter(of).count()
    };
    (count("held"), count("pending"))
}

#[wasm_bindgen_test]
async fn a_shared_request_waits_while_another_holds_the_lock_and_comes_once_released_letting_go() {
    let name = named("shared");
    let held = BrowserTabs.exclusive(&name).await.unwrap();
    let mut shared = Box::pin(BrowserTabs.shared(&name));
    let waited = rt::timeout(QUIET, shared.as_mut()).await;
    assert!(waited.is_err(), "it did not wait");
    assert_eq!(locks(&name).await, (1, 1));
    drop(held);
    let came = rt::timeout(LATE, shared).await.expect("it did not come");
    came.unwrap();
    // It let go of the lock at once.
    rt::sleep(Duration::from_millis(50)).await;
    assert_eq!(locks(&name).await, (0, 0));
    let again = rt::timeout(LATE, BrowserTabs.exclusive(&name)).await;
    drop(again.expect("the lock is held").unwrap());
    // Free, it comes at once.
    let free = rt::timeout(LATE, BrowserTabs.shared(&name)).await;
    free.expect("it waited").unwrap();
}

#[wasm_bindgen_test]
async fn an_exclusive_request_waits_for_the_one_that_holds_the_lock() {
    let name = named("exclusive");
    let held = BrowserTabs.exclusive(&name).await.unwrap();
    let mut waiting = Box::pin(BrowserTabs.exclusive(&name));
    let waited = rt::timeout(QUIET, waiting.as_mut()).await;
    assert!(waited.is_err(), "it did not wait");
    drop(held);
    let came = rt::timeout(LATE, waiting).await.expect("it did not come");
    let came = came.unwrap();
    assert_eq!(locks(&name).await, (1, 0));
    drop(came);
    rt::sleep(Duration::from_millis(50)).await;
    assert_eq!(locks(&name).await, (0, 0));
}

#[wasm_bindgen_test]
async fn a_request_dropped_while_it_waits_leaves_the_queue_and_never_takes_the_lock() {
    let name = named("dropped");
    let held = BrowserTabs.exclusive(&name).await.unwrap();
    let shared = rt::timeout(QUIET, BrowserTabs.shared(&name)).await;
    assert!(shared.is_err(), "it did not wait");
    let exclusive = rt::timeout(QUIET, BrowserTabs.exclusive(&name)).await;
    assert!(exclusive.is_err(), "it did not wait");
    rt::sleep(Duration::from_millis(50)).await;
    assert_eq!(locks(&name).await, (1, 0));
    drop(held);
    rt::sleep(Duration::from_millis(50)).await;
    assert_eq!(locks(&name).await, (0, 0));
}
