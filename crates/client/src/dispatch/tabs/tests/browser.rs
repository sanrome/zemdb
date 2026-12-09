//! The unit tests of the channels and the locks of the tabs in the browser, in a dedicated Worker
//! with `wasm-bindgen-test`: what the protocol between the tabs asks of the `BroadcastChannel`s
//! and of the Web Locks of the browser, and the steps of the browser harness do not reach. A
//! channel delivers what one sends in its order, with what goes next to it, to the channels of its
//! name open when it sends it, but not to itself, nor to one opened afterwards, also once the
//! sender closed at once; one only to send receives nothing; of a message too long, only the bytes
//! that are read; and what is not a message of the tabs does not come. A request of a lock in
//! shared mode waits while another holds it in exclusive mode, and comes once it is released,
//! letting it go at once, as two of them do, together; one in exclusive mode waits for the other;
//! and a request dropped while it waits leaves the queue of its lock. A follower answers a command
//! of its page that the channel of its leader does not send, for what came next to it, with the
//! error of the channel, and sends the others.

use super::*;
use crate::dispatch::{decode_tab_message, encode_tab_message, tab_name, Answer, Body, Command};
use crate::dispatch::{Cut, DispatchConfig, Granted, Keys, Message, PageTokens, Platform, Reply};
use crate::dispatch::{Request, Tab, TabMessage};
use crate::rt;
use crate::{WebCryptoEngine, ZemdbClient};
use futures::future::join;
use js_sys::{Function, Promise, Reflect};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use wasm_bindgen_futures::JsFuture;
use wasm_bindgen_test::{wasm_bindgen_test, wasm_bindgen_test_configure};
use zemdb_core::ClientId;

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
    // Every message comes before the first is read.
    rt::sleep(QUIET).await;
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
    // Closed, a channel sends nothing.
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

/// The requests of the lock `name` that are held, and those that wait in its queue, as
/// `navigator.locks.query()` says.
async fn requests(name: &str) -> (Vec<JsValue>, Vec<JsValue>) {
    let navigator = Reflect::get(&js_sys::global(), &"navigator".into()).unwrap();
    let locks = Reflect::get(&navigator, &"locks".into()).unwrap();
    let query: Function = Reflect::get(&locks, &"query".into())
        .unwrap()
        .unchecked_into();
    let snapshot: Promise = query.call0(&locks).unwrap().unchecked_into();
    let snapshot = JsFuture::from(snapshot).await.unwrap();
    let of = |which: &str| {
        let requests: Array = Reflect::get(&snapshot, &which.into())
            .unwrap()
            .unchecked_into();
        let named = |request: &JsValue| {
            let named = Reflect::get(request, &"name".into()).unwrap();
            named.as_string().as_deref() == Some(name)
        };
        requests.iter().filter(named).collect()
    };
    (of("held"), of("pending"))
}

/// How many requests of the lock `name` are held, and how many wait in its queue.
async fn locks(name: &str) -> (usize, usize) {
    let (held, pending) = requests(name).await;
    (held.len(), pending.len())
}

/// How many requests of the lock `name` are held, and how many wait in its queue, once that is
/// `want`, asking every 5 ms, or once [`LATE`] passed: releasing a lock, and taking a request out
/// of the queue, take a while.
async fn until_locks(name: &str, want: (usize, usize)) -> (usize, usize) {
    let deadline = rt::now() + LATE;
    loop {
        let got = locks(name).await;
        if got == want || rt::now() >= deadline {
            return got;
        }
        rt::sleep(Duration::from_millis(5)).await;
    }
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
    assert_eq!(until_locks(&name, (0, 0)).await, (0, 0));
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
    assert_eq!(until_locks(&name, (0, 0)).await, (0, 0));
}

#[wasm_bindgen_test]
async fn a_request_dropped_while_it_waits_leaves_the_queue_and_never_takes_the_lock() {
    let name = named("dropped");
    let held = BrowserTabs.exclusive(&name).await.unwrap();
    let shared = rt::timeout(QUIET, BrowserTabs.shared(&name)).await;
    assert!(shared.is_err(), "it did not wait");
    let exclusive = rt::timeout(QUIET, BrowserTabs.exclusive(&name)).await;
    assert!(exclusive.is_err(), "it did not wait");
    assert_eq!(until_locks(&name, (1, 0)).await, (1, 0));
    drop(held);
    assert_eq!(until_locks(&name, (0, 0)).await, (0, 0));
}

#[wasm_bindgen_test]
async fn two_shared_requests_wait_in_shared_mode_while_another_holds_the_lock_and_come_together() {
    let name = named("shared-two");
    let held = BrowserTabs.exclusive(&name).await.unwrap();
    let (mut first, mut second) = (
        Box::pin(BrowserTabs.shared(&name)),
        Box::pin(BrowserTabs.shared(&name)),
    );
    let waited = rt::timeout(QUIET, join(first.as_mut(), second.as_mut())).await;
    assert!(waited.is_err(), "they did not wait");
    let (_, pending) = requests(&name).await;
    let modes = pending.iter().map(|request| {
        let mode = Reflect::get(request, &"mode".into()).unwrap();
        mode.as_string().unwrap_or_default()
    });
    assert_eq!(modes.collect::<Vec<_>>(), ["shared", "shared"]);
    drop(held);
    let came = rt::timeout(LATE, join(first, second)).await;
    let (first, second) = came.expect("they did not come");
    first.unwrap();
    second.unwrap();
    assert_eq!(until_locks(&name, (0, 0)).await, (0, 0));
}

/// The platform of a tab whose open waits in the queue of the lock of its directory, which another
/// tab holds, until it is cut: then it fails with `InUse`, as the store does.
struct Queued;

#[async_trait(?Send)]
impl Platform for Queued {
    async fn open(
        &self,
        _: DispatchConfig,
        _: PageTokens,
        cut: Cut,
        _: Granted,
    ) -> Result<ZemdbClient, ClientError> {
        cut.ended().await;
        Err(ClientError::InUse("It stopped waiting".to_string()))
    }
}

/// A port of a `MessageChannel`: a page transfers one to its Worker, and a `BroadcastChannel` does
/// not clone it.
fn port() -> JsValue {
    let channel: Function = Reflect::get(&js_sys::global(), &"MessageChannel".into())
        .unwrap()
        .unchecked_into();
    let ports = Reflect::construct(&channel, &Array::new()).unwrap();
    Reflect::get(&ports, &"port1".into()).unwrap()
}

/// The message of the tabs that comes next to `channel`, within [`LATE`].
async fn message(channel: &BrowserChannel) -> TabMessage {
    let came = next(channel).await.expect("nothing came");
    decode_tab_message(&came.bytes, came.length).unwrap()
}

/// Sends `body` through `channel`, from the tab `from`.
fn say(channel: &BrowserChannel, from: [u8; 16], body: Body) {
    let message = encode_tab_message(&TabMessage { from, body }).unwrap();
    channel.send(&message, JsValue::UNDEFINED).unwrap();
}

/// The replies that come next to `page`, `count` of them, each within [`LATE`], by their ids.
async fn replies(
    page: &mut mpsc::UnboundedReceiver<Message>,
    count: usize,
) -> Vec<(u64, Result<Answer, ClientError>)> {
    let mut replies = Vec::new();
    while replies.len() < count {
        let came = rt::timeout(LATE, page.recv()).await.ok().flatten();
        if let Message::Reply(Reply { id, result, .. }) = came.expect("no reply came") {
            replies.push((id, result));
        }
    }
    replies.sort_by_key(|(id, _)| *id);
    replies
}

#[wasm_bindgen_test]
async fn a_follower_gives_a_command_that_its_channel_does_not_send_its_error_and_sends_the_rest() {
    let directory = named("follower");
    // The test is the leader: it holds the lock of its tab, and answers the follower itself.
    let leader = rt::random_uuid().to_le_bytes();
    let held = BrowserTabs.exclusive(&tab_name(&leader)).await.unwrap();
    let (asked, own) = (
        BrowserTabs.open(&directory).unwrap(),
        BrowserTabs.open(&tab_name(&leader)).unwrap(),
    );
    let names = move |config: &DispatchConfig| {
        Ok::<_, ClientError>((config.server.clone(), directory.clone()))
    };
    let keys = Arc::new(WebCryptoEngine::new()) as Arc<dyn Keys<JsValue>>;
    let (published, mut page) = mpsc::unbounded_channel();
    let publish = move |message: Message| drop(published.send(message));
    let tab = Tab::new(BrowserTabs, keys, Queued, names, publish);
    let take = |id, request, beside| {
        tab.take(
            Command {
                tab: 1,
                id,
                request,
            },
            beside,
        )
    };
    let mut config = DispatchConfig::new("ana", "http://z", "follower");
    config.share = true;
    take(1, Request::Open(Box::new(config)), JsValue::UNDEFINED);
    // While the `Open` flies, a command with a port next to it, and then one without.
    take(2, Request::ClientId, port());
    take(3, Request::ClientId, JsValue::UNDEFINED);
    let TabMessage {
        from: follower,
        body: Body::Question(question),
    } = message(&asked).await
    else {
        panic!("no question came");
    };
    let to = BrowserTabs.sender(&tab_name(&follower)).unwrap();
    say(&to, leader, Body::Answer(question));
    // The leader answers each command that comes, with its client id.
    let client_id = Ok(Answer::ClientId(ClientId::new("ana#1").unwrap()));
    let answer = || async {
        let TabMessage {
            body: Body::Command(command),
            ..
        } = message(&own).await
        else {
            panic!("no command came");
        };
        assert!(matches!(command.request, Request::ClientId));
        let reply = Reply {
            tab: 0,
            id: command.id,
            result: client_id.clone(),
        };
        say(&to, leader, Body::Message(Message::Reply(reply)));
    };
    let unsent = |replied: &(u64, Result<Answer, ClientError>)| match &replied.1 {
        Err(ClientError::Config(why)) => why.starts_with("The channel did not send"),
        _ => false,
    };
    // The `ClientId` of the `Open`: then what waited goes, but the command with the port, which
    // gets the error of the channel.
    answer().await;
    let got = replies(&mut page, 2).await;
    assert_eq!(got[0], (1, client_id.clone()));
    assert!(got[1].0 == 2 && unsent(&got[1]), "{got:?}");
    answer().await;
    assert_eq!(replies(&mut page, 1).await, [(3, client_id.clone())]);
    // Once it follows the leader, the same.
    take(4, Request::ClientId, port());
    take(5, Request::ClientId, JsValue::UNDEFINED);
    answer().await;
    let got = replies(&mut page, 2).await;
    assert!(got[0].0 == 4 && unsent(&got[0]), "{got:?}");
    assert_eq!(got[1], (5, client_id));
    // Nothing else came to the leader.
    assert!(nothing(&own).await);
    drop(tab);
    drop(held);
}
