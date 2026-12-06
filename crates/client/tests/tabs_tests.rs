//! The tabs of a directory, natively: the messages between their Workers, with their fixed header
//! and their limits, which none reads with a panic nor reserves what it declares; the front of a
//! tab, which answers its confirmations, its tokens, its keys and its `Left` itself, holds no lock
//! while its page or its leader may call it back, and through which the page of the leader gives
//! what the dispatcher gives, with the ids of the page; and the channels and the locks in memory,
//! which deliver and grant as those of the browser, with no order between senders nor with the
//! grants.
#![allow(clippy::disallowed_methods)]

mod common;

/// The generator of the storage's randomized tests.
#[path = "../../storage/tests/common/rng.rs"]
#[allow(dead_code)]
mod rng;

use async_trait::async_trait;
use common::tabs::{Pick, TestBrowser, TestChannel};
use common::*;
use futures::FutureExt;
use rng::Rng;
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::RecvTimeoutError;
use std::sync::{Arc, Mutex, Weak};
use std::task::Poll;
use std::time::Duration;
use tempfile::tempdir;
use tokio::sync::mpsc;
use zemdb_client::dispatch::{
    decode_tab_message, encode_command, encode_message, encode_tab_message, tab_message_reads,
    Answer, Body, Channel, Channels, Command, Cut, Discovery, DispatchConfig, Dispatcher, Front,
    Granted, Keys, Locks, Message, NotRead, Notice, PageTokens, Platform, Reply, Request, RoomCall,
    TabMessage, Table, TableCall, Undecodable, Watch, MAX_COMMAND_BYTES, TABS_PROTOCOL_VERSION,
    TAB_HEADER_BYTES,
};
use zemdb_client::{ClientError, FileMetadata, Freshness, Key, Row, Scan, ZemdbClient};
use zemdb_core::{
    ClientId, ClientMessageKind, DataType, OwnerIdentity, RoomId, RowBuilder, Schema, TableSchema,
};

// ---------------------------------------------------------------------------------------------
// The messages

/// The tab of the messages of the tests.
const FROM: [u8; 16] = [
    0xa0, 0xa1, 0xa2, 0xa3, 0xa4, 0xa5, 0xa6, 0xa7, 0xa8, 0xa9, 0xaa, 0xab, 0xac, 0xad, 0xae, 0xaf,
];

const NONCE: [u8; 16] = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];

/// The most bytes of a message of discovery: its prefix, its nonce, its version, and a person and
/// a server of 65535 bytes, each with its length.
const MAX_DISCOVERY_BYTES: usize = 22 + 16 + 4 + 2 * (2 + 65_535);

fn discovery(nonce: [u8; 16]) -> Discovery {
    Discovery {
        nonce,
        version: 7,
        person: "ana".to_string(),
        server: "http://z".to_string(),
    }
}

/// The command of the examples, of the id 5 (its tab is not used).
fn client_id_command() -> Command {
    Command {
        tab: 0,
        id: 5,
        request: Request::ClientId,
    }
}

/// A message of each kind, with its bytes.
fn examples() -> Vec<(TabMessage, Vec<u8>)> {
    let prefix = |kind: u8| [&b"zmtb"[..], &[1, kind], &FROM].concat();
    let fixed = |nonce: [u8; 16]| {
        [
            &nonce[..],
            &[7, 0, 0, 0],
            &[3, 0],
            b"ana",
            &[8, 0],
            b"http://z",
        ]
        .concat()
    };
    let reply = Message::Reply(Reply {
        tab: 1,
        id: 2,
        result: Ok(Answer::Done),
    });
    let version = [1, 0, 0, 0];
    let command = [&[0; 8][..], &[5, 0, 0, 0, 0, 0, 0, 0], &[1]].concat();
    let cases = [
        (Body::Question(discovery(NONCE)), [prefix(1), fixed(NONCE)]),
        (Body::Answer(discovery(NONCE)), [prefix(2), fixed(NONCE)]),
        (
            Body::Announce(discovery([0; 16])),
            [prefix(3), fixed([0; 16])],
        ),
        (
            Body::Command(client_id_command()),
            [prefix(4), [&version[..], &command].concat()],
        ),
        (
            Body::Message(reply),
            [prefix(5), [&version[..], &[0, 1, 2, 0, 0]].concat()],
        ),
    ];
    let message = |body| TabMessage { from: FROM, body };
    let cases = cases.into_iter();
    cases
        .map(|(body, bytes)| (message(body), bytes.concat()))
        .collect()
}

fn decode(bytes: &[u8]) -> Result<TabMessage, NotRead> {
    decode_tab_message(bytes, bytes.len() as u64)
}

fn is_ignored(read: &Result<TabMessage, NotRead>) -> bool {
    matches!(read, Err(NotRead::Ignored(_)))
}

/// The tab and the id of a command of the tab of the tests that does not decode.
fn undecodable(read: Result<TabMessage, NotRead>) -> Option<(u64, u64)> {
    match read {
        Err(NotRead::Command {
            from,
            undecodable: Undecodable { to, .. },
        }) if from == FROM => to,
        read => panic!("{read:?}"),
    }
}

#[test]
fn each_message_between_the_tabs_has_these_bytes() {
    // The prefix and the most of a message of discovery, written as numbers: they never change.
    assert_eq!(TAB_HEADER_BYTES, 22);
    assert_eq!(MAX_DISCOVERY_BYTES, 131_116);
    assert_eq!(TABS_PROTOCOL_VERSION, 1);
    for (message, bytes) in examples() {
        assert_eq!(
            encode_tab_message(&message),
            Ok(bytes.clone()),
            "{message:?}"
        );
        assert_eq!(decode(&bytes), Ok(message));
        assert_eq!(
            tab_message_reads(&bytes, bytes.len() as u64),
            bytes.len() as u64
        );
    }
    // The bytes of a message of data are those of the codec, after the version.
    let reply = Message::Notice(Notice::Ended {
        tab: 3,
        subscription: 4,
    });
    let data = [
        (
            Body::Command(client_id_command()),
            encode_command(&client_id_command()),
        ),
        (Body::Message(reply.clone()), encode_message(&reply)),
    ];
    for (body, codec) in data {
        let bytes = encode_tab_message(&TabMessage { from: FROM, body }).unwrap();
        assert_eq!(bytes[26..], codec);
    }
}

#[test]
fn a_message_of_discovery_takes_a_person_and_a_server_of_at_most_65535_bytes() {
    let longest = Discovery {
        person: "p".repeat(65_535),
        server: "\u{e9}".repeat(65_535 / 2) + "s",
        ..discovery(NONCE)
    };
    for body in [Body::Question, Body::Answer, Body::Announce] {
        let message = TabMessage {
            from: FROM,
            body: body(longest.clone()),
        };
        let bytes = encode_tab_message(&message).unwrap();
        assert_eq!(bytes.len(), MAX_DISCOVERY_BYTES);
        assert_eq!(
            tab_message_reads(&bytes, bytes.len() as u64),
            bytes.len() as u64
        );
        assert_eq!(decode(&bytes), Ok(message));
    }
    let too_long = [
        Discovery {
            person: "p".repeat(65_536),
            ..discovery(NONCE)
        },
        Discovery {
            server: "\u{e9}".repeat(32_768),
            ..discovery(NONCE)
        },
    ];
    for discovery in too_long {
        let message = TabMessage {
            from: FROM,
            body: Body::Question(discovery),
        };
        let refused = encode_tab_message(&message);
        assert!(
            matches!(refused, Err(ClientError::Config(_))),
            "{refused:?}"
        );
    }
}

#[test]
fn a_message_cut_at_any_byte_or_with_bytes_left_over_is_not_read() {
    for (message, bytes) in examples() {
        let command = matches!(message.body, Body::Command(_));
        for cut in 0..bytes.len() {
            let read = decode(&bytes[..cut]);
            match command && cut >= 26 {
                true => assert_eq!(
                    undecodable(read),
                    (cut >= 42).then_some((0, 5)),
                    "cut at {cut}"
                ),
                false => assert!(is_ignored(&read), "{message:?} cut at {cut}: {read:?}"),
            }
            // Without all the bytes it says to read.
            let read = decode_tab_message(&bytes[..cut], bytes.len() as u64);
            assert!(is_ignored(&read), "{message:?} cut at {cut}: {read:?}");
        }
        for extra in [&[0][..], &[1, 2, 3], &bytes[TAB_HEADER_BYTES..]] {
            let longer = [&bytes[..], extra].concat();
            let read = decode(&longer);
            match command {
                true => assert_eq!(undecodable(read), Some((0, 5))),
                false => assert!(is_ignored(&read), "{message:?} with {extra:?}: {read:?}"),
            }
        }
    }
}

#[test]
fn a_message_of_another_mark_format_kind_or_version_is_ignored() {
    for (message, bytes) in examples() {
        let changed = |at: usize, to: &[u8]| {
            let mut changed = bytes.clone();
            changed[at..at + to.len()].copy_from_slice(to);
            changed
        };
        let mut others = vec![changed(0, b"Zmtb"), changed(3, b"B"), changed(0, &[0; 4])];
        others.extend([0, 2, 255].map(|format| changed(4, &[format])));
        others.extend([0, 6, 255].map(|kind| changed(5, &[kind])));
        for other in others {
            assert!(is_ignored(&decode(&other)), "{other:?}");
            // Of one that is not of the protocol, its prefix suffices.
            assert_eq!(tab_message_reads(&other, other.len() as u64), 22);
            assert_eq!(tab_message_reads(&other[..3], 3), 3);
        }
        match message.body {
            // Of another version, a message of data is ignored, also a command, which gets no
            // reply.
            Body::Command(_) | Body::Message(_) => {
                for version in [0, 2, u32::MAX] {
                    let other = changed(22, &version.to_le_bytes());
                    assert!(is_ignored(&decode(&other)), "{other:?}");
                }
            }
            // And a message of discovery is read with its version, whatever it is.
            Body::Question(ref discovery) => {
                for version in [0, 2, u32::MAX] {
                    let other = changed(38, &version.to_le_bytes());
                    let read = decode(&other).unwrap();
                    let with = Discovery {
                        version,
                        ..discovery.clone()
                    };
                    assert_eq!(read.body, Body::Question(with));
                }
            }
            _ => {}
        }
    }
}

#[test]
fn a_length_beyond_what_a_message_holds_is_not_read_and_reserves_nothing_of_it() {
    let room_id = RoomId::new("room-a").unwrap();
    for (message, bytes) in examples() {
        let head = &bytes[..TAB_HEADER_BYTES];
        let (kind, most) = match message.body {
            Body::Command(_) => ("command", Some(26 + MAX_COMMAND_BYTES as u64)),
            Body::Message(_) => ("message", None),
            _ => ("discovery", Some(MAX_DISCOVERY_BYTES as u64)),
        };
        let len = bytes.len() as u64;
        // One of the most of its kind is read whole.
        if let Some(most) = most {
            assert_eq!(tab_message_reads(head, most), most, "{kind}");
        }
        let longer = [len + 1, most.unwrap_or(len) + 1, 1 << 32, u64::MAX];
        for length in longer {
            // It reads at most its length, and of one longer than the most of its kind, the
            // prefix that tells it apart: a message of the dispatcher has no most.
            let reads = tab_message_reads(head, length);
            let wanted = match (kind, most) {
                ("command", Some(most)) if length > most => 42,
                ("discovery", Some(most)) if length > most => 22,
                _ => length,
            };
            assert_eq!(reads, wanted, "{kind} of {length}");
            let read = &bytes[..reads.min(len) as usize];
            let read = decode_tab_message(read, length);
            match reads {
                // A command too long for its limit still has its id.
                42 => assert_eq!(undecodable(read), Some((0, 5))),
                _ => assert!(is_ignored(&read), "{kind} of {length}: {read:?}"),
            }
        }
        // With more bytes than it says to read, it is not read either: of one longer than the
        // most of its kind, all of its bytes, and of any, a length short of its bytes.
        for length in [len - 1, most.unwrap_or(len) + 1] {
            if tab_message_reads(head, length) < len {
                let read = decode_tab_message(&bytes, length);
                assert!(is_ignored(&read), "{kind} of {length} in {len}: {read:?}");
            }
        }
    }
    // The lengths that a message of discovery declares, beyond what it holds or short of it.
    let (question, bytes) = examples().remove(0);
    let declaring = |at: usize, declared: u16| {
        let mut changed = bytes.clone();
        changed[at..at + 2].copy_from_slice(&declared.to_le_bytes());
        changed
    };
    // The person, at 42, and the server, at 47.
    for (at, holds) in [(42, 3), (47, 8)] {
        for declared in [u16::MAX, holds + 1, holds - 1, 0] {
            let changed = declaring(at, declared);
            assert!(
                is_ignored(&decode(&changed)),
                "{question:?} with {declared} at {at}"
            );
        }
    }
    // A person or a server that is not UTF-8.
    for at in [44, 49] {
        let mut changed = bytes.clone();
        changed[at] = 0xff;
        assert!(
            is_ignored(&decode(&changed)),
            "{question:?} with 0xff at {at}"
        );
    }
    // The length of a string of a command and of a message, beyond what they hold, as the codec
    // reads it.
    let declaring = |bytes: Vec<u8>, at: usize| {
        let varint = [&[253][..], &u64::MAX.to_le_bytes()].concat();
        [&bytes[..at], &varint[..], &bytes[at + 1..]].concat()
    };
    let command = Command {
        tab: 0,
        id: 5,
        request: Request::Room(room_id.clone(), RoomCall::Status),
    };
    let command = TabMessage {
        from: FROM,
        body: Body::Command(command),
    };
    let command = encode_tab_message(&command).unwrap();
    // The prefix, the version, the tab, the id, the request, and the length of the room.
    assert_eq!(command[43..50], [6, b'r', b'o', b'o', b'm', b'-', b'a']);
    assert_eq!(undecodable(decode(&declaring(command, 43))), Some((0, 5)));
    let notice = Message::Notice(Notice::Released { tab: 1, room_id });
    let notice = TabMessage {
        from: FROM,
        body: Body::Message(notice),
    };
    let notice = encode_tab_message(&notice).unwrap();
    assert_eq!(notice[29..36], [6, b'r', b'o', b'o', b'm', b'-', b'a']);
    assert!(is_ignored(&decode(&declaring(notice, 29))));
}

#[test]
fn a_command_of_the_most_bytes_is_read_whole_and_one_of_a_byte_more_gives_its_tab_and_its_id() {
    let command = |len: usize| Command {
        tab: 3,
        id: 9,
        request: Request::Token(1, Some("t".repeat(len))),
    };
    let message = |command| TabMessage {
        from: FROM,
        body: Body::Command(command),
    };
    // The token that fills the most bytes of the codec: the length of one of more than 65535
    // bytes takes 5.
    let len = MAX_COMMAND_BYTES - (encode_command(&command(65_536)).len() - 65_536);
    let most = encode_tab_message(&message(command(len))).unwrap();
    assert_eq!(most.len(), 26 + MAX_COMMAND_BYTES);
    assert_eq!(
        tab_message_reads(&most, most.len() as u64),
        most.len() as u64
    );
    // Compared without printing its 32 MiB.
    assert!(decode(&most) == Ok(message(command(len))));
    drop(most);
    let longer = encode_tab_message(&message(command(len + 1))).unwrap();
    assert_eq!(tab_message_reads(&longer, longer.len() as u64), 42);
    let read = decode_tab_message(&longer[..42], longer.len() as u64);
    assert_eq!(undecodable(read), Some((3, 9)));
}

#[test]
fn bytes_at_random_never_make_a_message_panic() {
    let mut rng = Rng::new(0x7ab5_0b17);
    let random = |rng: &mut Rng, len: u64| (0..len).map(|_| rng.next_u64() as u8).collect();
    let examples = examples();
    for _ in 0..30_000 {
        let len = rng.below(120);
        let body: Vec<u8> = random(&mut rng, len);
        // Bytes at random, or after a prefix of the protocol, with a version or not.
        let kind = 1 + rng.below(5) as u8;
        let prefix = [&b"zmtb"[..], &[1, kind], &FROM].concat();
        let bytes = match rng.below(3) {
            0 => body,
            1 => [prefix, body].concat(),
            _ => [prefix, vec![1, 0, 0, 0], body].concat(),
        };
        let length = match rng.chance(10) {
            true => rng.next_u64(),
            false => bytes.len() as u64,
        };
        let reads = tab_message_reads(&bytes, length);
        assert!(reads <= length);
        let read = &bytes[..reads.min(bytes.len() as u64) as usize];
        if let Ok(message) = decode_tab_message(read, length) {
            let again = encode_tab_message(&message).unwrap();
            assert_eq!(decode(&again), Ok(message));
        }
    }
    // The examples, with bytes changed at random.
    for _ in 0..3_000 {
        for (_, bytes) in &examples {
            let mut changed = bytes.clone();
            for _ in 0..1 + rng.below(4) {
                let at = rng.below(changed.len() as u64) as usize;
                changed[at] = rng.next_u64() as u8;
            }
            drop(decode(&changed));
        }
    }
}

// ---------------------------------------------------------------------------------------------
// The front

/// The tab of the page of the tests, and that of the page of the leader in its dispatcher.
const TAB: u64 = 7;
const LEADER: u64 = 1;

/// The keys of a Worker of the tests, a number for each room: 0 is not a key.
#[derive(Default)]
struct TestKeys {
    keys: Mutex<HashMap<RoomId, u32>>,
}

impl TestKeys {
    fn of(&self, room_id: &RoomId) -> Option<u32> {
        self.keys.lock().unwrap().get(room_id).copied()
    }
}

impl Keys<u32> for TestKeys {
    fn set_key(&self, room_id: RoomId, key: u32) -> Result<(), ClientError> {
        if key == 0 {
            return Err(ClientError::Config("Not a key".to_string()));
        }
        self.keys.lock().unwrap().insert(room_id, key);
        Ok(())
    }

    fn remove_key(&self, room_id: &RoomId) -> bool {
        self.keys.lock().unwrap().remove(room_id).is_some()
    }
}

/// The page of a test: it sends its commands, from [`TAB`] and with ids from 100 on, and takes
/// the replies and the notices that come to it.
struct TestPage {
    send: Box<dyn Fn(Command, u32) + Send + Sync>,
    messages: mpsc::UnboundedReceiver<Message>,
    /// The replies that came before the test asked for them, and the notices it did not take.
    early: Vec<Reply>,
    notices: VecDeque<Notice>,
    last: u64,
    /// The longest it waits for a reply or a notice.
    wait: Duration,
}

impl TestPage {
    fn new(send: impl Fn(Command, u32) + Send + Sync + 'static) -> (Self, Publisher) {
        let (sender, messages) = mpsc::unbounded_channel();
        let page = Self {
            send: Box::new(send),
            messages,
            early: Vec::new(),
            notices: VecDeque::new(),
            last: 99,
            wait: Duration::from_secs(30),
        };
        // The page may be gone once the test ends, with commands still in flight.
        let publish = move |message| drop(sender.send(message));
        (page, Box::new(publish))
    }

    /// Sends `request`, with `beside` next to it, and returns the id of its command.
    fn send_with(&mut self, request: Request, beside: u32) -> u64 {
        self.last += 1;
        let id = self.last;
        (self.send)(
            Command {
                tab: TAB,
                id,
                request,
            },
            beside,
        );
        id
    }

    fn send(&mut self, request: Request) -> u64 {
        self.send_with(request, 0)
    }

    fn keep(&mut self, message: Message) {
        match message {
            Message::Reply(reply) => self.early.push(reply),
            Message::Notice(notice) => self.notices.push_back(notice),
        }
    }

    /// Keeps what came already.
    fn came(&mut self) {
        while let Ok(message) = self.messages.try_recv() {
            self.keep(message);
        }
    }

    /// Keeps the next message that comes, within `wait`.
    async fn take(&mut self) {
        let message = tokio::time::timeout(self.wait, self.messages.recv());
        let message = message.await.expect("Nothing came").unwrap();
        self.keep(message);
    }

    /// The reply to the command `id`, to the tab of the page.
    async fn reply(&mut self, id: u64) -> Result<Answer, ClientError> {
        loop {
            if let Some(index) = self.early.iter().position(|reply| reply.id == id) {
                let reply = self.early.remove(index);
                assert_eq!(reply.tab, TAB, "{reply:?}");
                return reply.result;
            }
            self.take().await;
        }
    }

    /// The reply to the command `id` that came already, if it came.
    fn replied(&mut self, id: u64) -> Option<Result<Answer, ClientError>> {
        self.came();
        let index = self.early.iter().position(|reply| reply.id == id)?;
        Some(self.early.remove(index).result)
    }

    async fn notice(&mut self) -> Notice {
        loop {
            if let Some(notice) = self.notices.pop_front() {
                return notice;
            }
            self.take().await;
        }
    }

    async fn call(&mut self, request: Request) -> Result<Answer, ClientError> {
        let id = self.send(request);
        self.reply(id).await
    }
}

/// What publishes to a page.
type Publisher = Box<dyn Fn(Message) + Send + Sync>;

/// What a front sent on, each command with its id.
type Sent = Arc<Mutex<Vec<(u64, Request)>>>;

/// The page of a front whose leader is the test, which publishes to it with
/// [`Front::publish`]: what the front sends on goes to the vector it gives.
fn page_of_a_front() -> (TestPage, Arc<Front<u32>>, Arc<TestKeys>, Sent) {
    let (keys, sent) = (Arc::new(TestKeys::default()), Sent::default());
    let front: Arc<Mutex<Weak<Front<u32>>>> = Arc::default();
    let sending = Arc::clone(&front);
    let (page, publish) = TestPage::new(move |command, beside| {
        let front = sending.lock().unwrap().upgrade();
        front.unwrap().take(command, beside);
    });
    let upstream = Arc::clone(&sent);
    let upstream = move |id, request| upstream.lock().unwrap().push((id, request));
    let built = Arc::new(Front::new(Arc::clone(&keys) as _, publish, upstream));
    *front.lock().unwrap() = Arc::downgrade(&built);
    (page, built, keys, sent)
}

/// The last command that `sent` holds.
fn last_sent(sent: &Sent) -> (u64, Request) {
    sent.lock()
        .unwrap()
        .last()
        .cloned()
        .expect("Nothing went on")
}

/// The reply of the leader to the command `id` of the front.
fn reply_to(id: u64, result: Result<Answer, ClientError>) -> Message {
    Message::Reply(Reply {
        tab: LEADER,
        id,
        result,
    })
}

#[tokio::test]
async fn the_page_of_a_front_sees_its_own_ids_and_gets_its_confirms_and_tokens_answered_at_once() {
    let (mut page, front, _, sent) = page_of_a_front();
    let room_id = RoomId::new("room-a").unwrap();
    // Each command goes on with an id of the front, and its reply comes with that of the page.
    let ids = [page.send(Request::ClientId), page.send(Request::ClientId)];
    let own = sent
        .lock()
        .unwrap()
        .iter()
        .map(|(id, _)| *id)
        .collect::<Vec<_>>();
    assert_eq!(own.len(), 2);
    assert!(own.iter().all(|own| !ids.contains(own)), "{own:?}");
    let client_id = ClientId::new("ana#7").unwrap();
    for own in own.iter().rev() {
        front.publish(reply_to(*own, Ok(Answer::ClientId(client_id.clone()))));
    }
    for id in ids {
        assert_eq!(
            page.replied(id),
            Some(Ok(Answer::ClientId(client_id.clone())))
        );
    }
    // A subscription, with an id of the front, which its values and its confirmations carry.
    let table = Table {
        room_id: room_id.clone(),
        name: "notes".to_string(),
    };
    let watching = page.send(Request::Watch(table, Watch::Rows(Scan::new())));
    let (own, _) = last_sent(&sent);
    front.publish(reply_to(own, Ok(Answer::Subscription(55))));
    let Some(Ok(Answer::Subscription(subscription))) = page.replied(watching) else {
        panic!("No subscription");
    };
    assert_ne!(subscription, 55);
    front.publish(Message::Notice(Notice::Value {
        tab: LEADER,
        subscription: 55,
        value: Ok(Answer::Rows(Vec::new())),
    }));
    let value = Notice::Value {
        tab: TAB,
        subscription,
        value: Ok(Answer::Rows(Vec::new())),
    };
    assert_eq!(page.notice().await, value);
    // Its confirmation is answered at once, and goes on with the id of the leader; its reply
    // goes nowhere.
    let confirming = page.send(Request::Confirm(subscription));
    assert_eq!(page.replied(confirming), Some(Ok(Answer::Done)));
    let (own, confirm) = last_sent(&sent);
    assert_eq!(confirm, Request::Confirm(55));
    front.publish(reply_to(own, Ok(Answer::Done)));
    // A request of a token, with an id of the front, to the tab of the page, whose answer is
    // answered at once, and goes on with the id of the leader.
    front.publish(Message::Notice(Notice::Token {
        tab: LEADER,
        request: 66,
        client_id: client_id.clone(),
        room_id: room_id.clone(),
    }));
    let Notice::Token {
        tab,
        request,
        client_id: asked,
        room_id: asked_for,
    } = page.notice().await
    else {
        panic!("No request of a token");
    };
    assert_eq!((tab, &asked, &asked_for), (TAB, &client_id, &room_id));
    assert_ne!(request, 66);
    let answering = page.send(Request::Token(request, Some("token".to_string())));
    assert_eq!(page.replied(answering), Some(Ok(Answer::Done)));
    let (own, answer) = last_sent(&sent);
    assert_eq!(answer, Request::Token(66, Some("token".to_string())));
    front.publish(reply_to(own, Ok(Answer::Done)));
    page.came();
    assert!(page.early.is_empty() && page.notices.is_empty());
    // What the leader publishes for no command nor subscription of the front goes nowhere.
    front.publish(reply_to(own + 100, Ok(Answer::Done)));
    front.publish(Message::Notice(Notice::Ended {
        tab: LEADER,
        subscription: 56,
    }));
    page.came();
    assert!(page.early.is_empty() && page.notices.is_empty());
}

#[tokio::test]
async fn a_front_answers_its_keys_with_the_engine_of_its_worker_and_its_left_with_config() {
    let (mut page, _front, keys, sent) = page_of_a_front();
    let room_id = RoomId::new("room-a").unwrap();
    // A key, which the engine takes, and one that is not a key, which keeps the one it had.
    let setting = page.send_with(Request::Key(room_id.clone()), 7);
    assert_eq!(page.replied(setting), Some(Ok(Answer::Done)));
    assert_eq!(keys.of(&room_id), Some(7));
    let refused = page.send_with(Request::Key(room_id.clone()), 0);
    let refused = page.replied(refused);
    assert!(
        matches!(refused, Some(Err(ClientError::Config(_)))),
        "{refused:?}"
    );
    assert_eq!(keys.of(&room_id), Some(7));
    for _ in 0..2 {
        let removing = page.send(Request::RemoveKey(room_id.clone()));
        assert_eq!(page.replied(removing), Some(Ok(Answer::Done)));
        assert_eq!(keys.of(&room_id), None);
    }
    // A `Left` of the page: a tab leaves with its shutdown.
    let leaving = page.send(Request::Left);
    let left = page.replied(leaving);
    assert!(
        matches!(left, Some(Err(ClientError::Config(_)))),
        "{left:?}"
    );
    // None of them went on.
    assert!(sent.lock().unwrap().is_empty());
}

// ---------------------------------------------------------------------------------------------
// The page of the leader, through its front

/// The platform of the tests: a client of the facade over a disk engine and its metadata in the
/// directory of the configuration, through the transport to the server in process, with a token
/// provider that issues valid tokens, or the one of the dispatcher, which asks the page.
#[derive(Clone)]
struct TestPlatform {
    transport: TestTransport,
    asks_the_page: bool,
    opened: Arc<Mutex<Option<ZemdbClient>>>,
}

impl TestPlatform {
    fn new(transport: &TestTransport, asks_the_page: bool) -> Self {
        Self {
            transport: transport.clone(),
            asks_the_page,
            opened: Arc::default(),
        }
    }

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
        _: Cut,
        granted: Granted,
    ) -> Result<ZemdbClient, ClientError> {
        granted.tell();
        let dir = Path::new(&config.directory);
        let (storage, metadata) = (engine(dir), FileMetadata::new(dir));
        let transport = self.transport.clone();
        let client = match self.asks_the_page {
            true => {
                ZemdbClient::open(config.client, storage, metadata, transport, tokens, None).await
            }
            false => {
                let tokens = TestTokens::new();
                ZemdbClient::open(config.client, storage, metadata, transport, tokens, None).await
            }
        };
        let client = client?;
        self.transport.hush(&client.client_id());
        *self.opened.lock().unwrap() = Some(client.clone());
        Ok(client)
    }
}

/// The page of a dispatcher of `platform`, which sends it its commands directly.
fn page_of_a_dispatcher(platform: &TestPlatform) -> TestPage {
    let dispatcher: Arc<Mutex<Option<Dispatcher>>> = Arc::default();
    let sending = Arc::clone(&dispatcher);
    let (page, publish) = TestPage::new(move |command, _| {
        let dispatcher = sending.lock().unwrap();
        dispatcher.as_ref().unwrap().dispatch(command);
    });
    *dispatcher.lock().unwrap() = Some(Dispatcher::new(platform.clone(), publish));
    page
}

/// The page of the leader, whose front, with the keys of `keys`, sends its commands to the
/// dispatcher of `platform` directly, from the tab [`LEADER`], and takes what the dispatcher
/// publishes; and what the dispatcher published, in its order.
fn page_of_the_leader(platform: &TestPlatform) -> (TestPage, Arc<Mutex<Vec<Message>>>) {
    let published: Arc<Mutex<Vec<Message>>> = Arc::default();
    let front: Arc<Mutex<Option<Arc<Front<u32>>>>> = Arc::default();
    let sending = Arc::clone(&front);
    let (page, publish) = TestPage::new(move |command, beside| {
        let front = sending.lock().unwrap().clone();
        front.unwrap().take(command, beside);
    });
    let built = Arc::new_cyclic(|of_leader: &Weak<Front<u32>>| {
        let (of_leader, logged) = (Weak::clone(of_leader), Arc::clone(&published));
        let dispatcher = Dispatcher::new(platform.clone(), move |message: Message| {
            logged.lock().unwrap().push(message.clone());
            if let Some(front) = of_leader.upgrade() {
                front.publish(message);
            }
        });
        let upstream = move |id, request| {
            dispatcher.dispatch(Command {
                tab: LEADER,
                id,
                request,
            });
        };
        Front::new(Arc::new(TestKeys::default()), publish, upstream)
    });
    *front.lock().unwrap() = Some(built);
    (page, published)
}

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

/// A server with the room `room-a` of [`notes_schema`], where bob wrote the note 1, `Hello`.
async fn notes() -> (TestServer, RoomId) {
    let server = TestServer::new();
    let room_id = server.create_room_with("room-a", "notes", notes_schema());
    let room_id = room_id.await;
    let note = RowBuilder::new()
        .set("number", 1)
        .set("author", "bob")
        .set("text", "Hello");
    let insert = notes_schema().to_operation_insert("notes", &note.build(), 1000);
    server.commit_ops(&room_id, [insert.unwrap()]).await;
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

fn note(number: i64, author: &str, text: &str) -> Row {
    Row::new()
        .with("number", number)
        .with("author", author)
        .with("text", text)
}

fn new_note(number: i64, text: &str) -> Row {
    Row::new().with("number", number).with("text", text)
}

/// The opening of the client of ana over `dir`, in `Manual`.
fn open(dir: &Path) -> Request {
    let directory = dir.to_str().unwrap();
    Request::Open(Box::new(DispatchConfig {
        client: manual("ana"),
        ..DispatchConfig::new("ana", "http://localhost:3000", directory)
    }))
}

/// The kinds of the messages that `transport` sent, in their order.
fn kinds(transport: &TestTransport) -> Vec<ClientMessageKind> {
    let sent = transport.sent().into_iter();
    sent.map(|message| message.kind()).collect()
}

/// The longest a test whose page or leader calls a front back takes.
const LIMIT: Duration = Duration::from_secs(60);

/// What `test` gives, run on a runtime of its own (with its clock paused if `paused`) in a thread
/// of its own, or `None` if it does not end within `limit` of the real clock: a lock taken twice
/// in one thread blocks the thread, a task that only yields never lets a paused clock advance, and
/// neither lets a timer of its runtime fire. A panic of `test` goes on in the caller; a thread
/// that did not end is left behind.
fn within<F>(
    limit: Duration,
    paused: bool,
    test: impl FnOnce() -> F + Send + 'static,
) -> Option<F::Output>
where
    F: Future,
    F::Output: Send + 'static,
{
    let (ended, end) = std::sync::mpsc::channel();
    let thread = std::thread::spawn(move || {
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        let runtime = runtime.enable_all().start_paused(paused).build().unwrap();
        let output = runtime.block_on(test());
        // Once it failed for its time, nothing waits for it.
        ended.send(output).unwrap_or_default();
    });
    match end.recv_timeout(limit) {
        Ok(output) => {
            thread.join().unwrap();
            Some(output)
        }
        Err(RecvTimeoutError::Disconnected) => match thread.join() {
            Err(panicked) => std::panic::resume_unwind(panicked),
            Ok(()) => panic!("The test ended without telling it"),
        },
        Err(RecvTimeoutError::Timeout) => None,
    }
}

/// Runs `test` as [`within`] does, and fails if it does not end within [`LIMIT`].
fn bounded<F: Future<Output = ()>>(paused: bool, test: impl FnOnce() -> F + Send + 'static) {
    if within(LIMIT, paused, test).is_none() {
        panic!("The test did not end within {LIMIT:?}");
    }
}

#[test]
fn a_front_holds_no_lock_while_it_publishes_or_sends_on_so_either_may_call_it_back() {
    bounded(false, || async {
        let (client_id, room_id) = (
            ClientId::new("ana#7").unwrap(),
            RoomId::new("room-a").unwrap(),
        );
        let (published, sent) = (Arc::<Mutex<Vec<Message>>>::default(), Sent::default());
        let front = Arc::new_cyclic(|front: &Weak<Front<u32>>| {
            // The page answers a request of a token, and sends a command once that answer is
            // answered, from inside what it receives.
            let (of_page, logged) = (Weak::clone(front), Arc::clone(&published));
            let room = room_id.clone();
            let publish = move |message: Message| {
                logged.lock().unwrap().push(message.clone());
                let (id, request) = match message {
                    Message::Notice(Notice::Token { request, .. }) => {
                        (101, Request::Token(request, Some("t".to_string())))
                    }
                    Message::Reply(Reply { id: 101, .. }) => {
                        (102, Request::RemoveKey(room.clone()))
                    }
                    _ => return,
                };
                let command = Command {
                    tab: TAB,
                    id,
                    request,
                };
                of_page.upgrade().unwrap().take(command, 0);
            };
            // The leader answers each command from inside it, and asks for a token first.
            let (of_leader, recorded) = (Weak::clone(front), Arc::clone(&sent));
            let upstream = move |own, request: Request| {
                recorded.lock().unwrap().push((own, request.clone()));
                let front = of_leader.upgrade().unwrap();
                if request == Request::ClientId {
                    front.publish(Message::Notice(Notice::Token {
                        tab: LEADER,
                        request: 9,
                        client_id: client_id.clone(),
                        room_id: room_id.clone(),
                    }));
                }
                let answer = match request {
                    Request::ClientId => Answer::ClientId(client_id.clone()),
                    _ => Answer::Done,
                };
                front.publish(reply_to(own, Ok(answer)));
            };
            Front::new(Arc::new(TestKeys::default()), publish, upstream)
        });
        let command = Command {
            tab: TAB,
            id: 100,
            request: Request::ClientId,
        };
        front.take(command, 0);
        let published = published.lock().unwrap();
        let replies = published.iter().map(|message| match message {
            Message::Reply(reply) => Some((reply.tab, reply.id, reply.result.is_ok())),
            Message::Notice(_) => None,
        });
        let replied = |id| Some((TAB, id, true));
        let wanted = [None, replied(101), replied(102), replied(100)];
        assert_eq!(replies.collect::<Vec<_>>(), wanted);
        let sent = sent.lock().unwrap();
        let sent = sent.iter().map(|(_, request)| request.clone());
        let token = Request::Token(9, Some("t".to_string()));
        assert_eq!(sent.collect::<Vec<_>>(), [Request::ClientId, token]);
    });
}

#[test]
fn through_its_front_the_page_of_the_leader_gives_what_the_dispatcher_gives() {
    bounded(
        false,
        the_page_of_the_leader_gives_what_the_dispatcher_gives,
    );
}

async fn the_page_of_the_leader_gives_what_the_dispatcher_gives() {
    // Two servers alike: one for the dispatcher, and one for the leader.
    let (server, room_id) = notes().await;
    let (twin, _) = notes().await;
    let absent = RoomId::new("room-z").unwrap();
    let (dir, twin_dir) = (tempdir().unwrap(), tempdir().unwrap());
    let (transport, twin_transport) = (server.transport(), twin.transport());
    let (platform, of_leader) = (
        TestPlatform::new(&transport, false),
        TestPlatform::new(&twin_transport, false),
    );
    let mut dispatched = page_of_a_dispatcher(&platform);
    let (mut leading, published) = page_of_the_leader(&of_leader);
    let opened = dispatched.call(open(dir.path())).await;
    assert_eq!(opened, Ok(Answer::ClientId(platform.opened().client_id())));
    let opened = leading.call(open(twin_dir.path())).await;
    assert_eq!(opened, Ok(Answer::ClientId(of_leader.opened().client_id())));

    let notes = |call| Request::Table(notes_of(&room_id), call);
    let room = |call| Request::Room(room_id.clone(), call);
    let changes = |text: &str| Row::new().with("text", text);
    let script = [
        Request::ClientId,
        room(RoomCall::Open),
        // In `Manual`, the replica catches up with a sync.
        room(RoomCall::Sync),
        room(RoomCall::Status),
        notes(TableCall::Get(key(1, "bob"))),
        notes(TableCall::Get(key(7, "bob"))),
        notes(TableCall::Scan(Scan::new())),
        notes(TableCall::Insert(new_note(2, "World"))),
        // The precheck, on by default: a text that another note has, and a note that is not there.
        notes(TableCall::Insert(new_note(3, "Hello"))),
        notes(TableCall::Update(key(9, "ana"), changes("Nope"))),
        notes(TableCall::Update(key(2, "ana"), changes("Bye"))),
        notes(TableCall::Scan(
            Scan::new().backward().limit(1).columns(["text"]),
        )),
        notes(TableCall::Delete(key(2, "ana"))),
        notes(TableCall::Scan(Scan::new())),
        // What the schema does not take: a column, an update without changes, and a table.
        notes(TableCall::Insert(new_note(4, "Hi").with("mood", "glad"))),
        notes(TableCall::Update(key(1, "bob"), Row::new())),
        Request::Table(
            Table {
                room_id: room_id.clone(),
                name: "nope".to_string(),
            },
            TableCall::Get(Key::new()),
        ),
        room(RoomCall::Sync),
        room(RoomCall::SetFreshness(Freshness::Manual)),
        room(RoomCall::Status),
        room(RoomCall::Close),
        notes(TableCall::Get(key(1, "bob"))),
        room(RoomCall::Status),
        room(RoomCall::Sync),
        // The mode of a room that is closed is for its next open.
        room(RoomCall::SetFreshness(Freshness::Periodic)),
        room(RoomCall::Open),
        room(RoomCall::Status),
        notes(TableCall::Scan(Scan::new())),
        room(RoomCall::Discard),
        notes(TableCall::Get(key(1, "bob"))),
        // Opened again, as new.
        room(RoomCall::Open),
        room(RoomCall::Sync),
        room(RoomCall::Status),
        notes(TableCall::Scan(Scan::new())),
        // A room that the server does not have.
        Request::Room(absent, RoomCall::Open),
        Request::Shutdown,
        room(RoomCall::Open),
        notes(TableCall::Get(key(1, "bob"))),
    ];
    // Each gives what the other gives, but the client id, and sends what the other sends, in the
    // same order (the heartbeats get no reply, and are not logged).
    let mut answers = Vec::new();
    for request in script {
        let from_dispatcher = dispatched.call(request.clone()).await;
        let from_leader = leading.call(request.clone()).await;
        match (&from_dispatcher, &from_leader) {
            (Ok(Answer::ClientId(_)), Ok(Answer::ClientId(client_id))) => {
                assert_eq!(*client_id, of_leader.opened().client_id());
            }
            _ => assert_eq!(from_dispatcher, from_leader, "{request:?}"),
        }
        assert_eq!(kinds(&transport), kinds(&twin_transport), "{request:?}");
        answers.push(from_leader);
    }
    assert!(kinds(&twin_transport).contains(&ClientMessageKind::Ack));
    // What the script went through: rows, keys and errors of the facade.
    assert_eq!(answers[4], Ok(Answer::Row(Some(note(1, "bob", "Hello")))));
    assert_eq!(answers[7], Ok(Answer::Key(key(2, "ana"))));
    assert!(matches!(answers[8], Err(ClientError::PrecheckFailed(_))));
    assert_eq!(answers[21], Err(ClientError::RoomClosed(room_id.clone())));
    assert!(matches!(answers[34], Err(ClientError::Network(_))));
    assert_eq!(answers[35], Ok(Answer::Done));
    assert_eq!(answers[37], Err(ClientError::RoomClosed(room_id)));
    // The dispatcher replied to the ids of the front, which the page did not see: its own came.
    let published = published.lock().unwrap();
    let replies = published.iter().filter_map(|message| match message {
        Message::Reply(reply) => Some((reply.tab, reply.id)),
        Message::Notice(_) => None,
    });
    let replies = replies.collect::<Vec<_>>();
    assert_eq!(replies.len(), 39);
    assert!(
        replies.iter().all(|(tab, id)| *tab == LEADER && *id < 100),
        "{replies:?}"
    );
}

#[test]
fn through_its_front_the_page_of_the_leader_has_its_own_ids_of_subscriptions_and_tokens() {
    bounded(
        true,
        the_page_of_the_leader_has_its_own_ids_of_subscriptions_and_tokens,
    );
}

/// With the clock paused.
async fn the_page_of_the_leader_has_its_own_ids_of_subscriptions_and_tokens() {
    let (server, room_id) = notes().await;
    let dir = tempdir().unwrap();
    let transport = server.transport();
    let platform = TestPlatform::new(&transport, true);
    let (mut page, published) = page_of_the_leader(&platform);
    // The waits of the client, on the paused clock.
    page.wait = Duration::from_secs(3600);
    // The ids of the front go on with the commands of the page, and those of the dispatcher only
    // with those in flight, so that they part.
    for _ in 0..5 {
        page.call(Request::ClientId).await.unwrap_err();
    }
    page.call(open(dir.path())).await.unwrap();
    let client_id = platform.opened().client_id();
    // The request of a token of the open of the room, with an id of the front, to the page, whose
    // answer is answered at once, and reaches the client.
    let opening = page.send(Request::Room(room_id.clone(), RoomCall::Open));
    let Notice::Token {
        tab,
        request,
        client_id: asked,
        room_id: asked_for,
    } = page.notice().await
    else {
        panic!("No request of a token");
    };
    assert_eq!((tab, &asked, &asked_for), (TAB, &client_id, &room_id));
    let of_dispatcher = published
        .lock()
        .unwrap()
        .iter()
        .find_map(|message| match message {
            Message::Notice(Notice::Token { tab, request, .. }) => Some((*tab, *request)),
            _ => None,
        });
    let (to, of_dispatcher) = of_dispatcher.unwrap();
    assert_eq!(to, LEADER);
    assert_ne!(request, of_dispatcher);
    // The token carries when it expires, in seconds of the real clock: the one given, not another.
    let given_token = token(&client_id, &room_id);
    let given = Request::Token(request, Some(given_token.clone()));
    let answering = page.send(given);
    assert_eq!(page.replied(answering), Some(Ok(Answer::Done)));
    assert_eq!(page.reply(opening).await, Ok(Answer::Done));
    assert!(page
        .call(Request::Room(room_id.clone(), RoomCall::Sync))
        .await
        .is_ok());
    let registered = transport.bearers()[0].clone();
    assert_eq!(registered, (ClientMessageKind::RegisterClient, given_token));

    // A subscription, with an id of the front, which its values carry and its confirmations and
    // its `Unwatch` take.
    let watch = Request::Watch(notes_of(&room_id), Watch::Row(key(2, "ana")));
    let Ok(Answer::Subscription(subscription)) = page.call(watch).await else {
        panic!("No subscription");
    };
    let of_dispatcher = published
        .lock()
        .unwrap()
        .iter()
        .find_map(|message| match message {
            Message::Reply(Reply {
                result: Ok(Answer::Subscription(subscription)),
                ..
            }) => Some(*subscription),
            _ => None,
        });
    assert_ne!(Some(subscription), of_dispatcher);
    let value = |row| Notice::Value {
        tab: TAB,
        subscription,
        value: Ok(Answer::Row(row)),
    };
    assert_eq!(page.notice().await, value(None));
    assert_eq!(
        page.call(Request::Confirm(subscription)).await,
        Ok(Answer::Done)
    );
    let insert = Request::Table(notes_of(&room_id), TableCall::Insert(new_note(2, "World")));
    assert_eq!(page.call(insert).await, Ok(Answer::Key(key(2, "ana"))));
    assert_eq!(page.notice().await, value(Some(note(2, "ana", "World"))));
    assert_eq!(
        page.call(Request::Unwatch(subscription)).await,
        Ok(Answer::Done)
    );
    let update = TableCall::Update(key(2, "ana"), Row::new().with("text", "Bye"));
    let update = Request::Table(notes_of(&room_id), update);
    assert_eq!(page.call(update).await, Ok(Answer::Done));
    tokio::time::sleep(Duration::from_secs(1)).await;
    page.came();
    assert!(page.notices.is_empty(), "{:?}", page.notices);
    // A `Left` of the page does not reach the dispatcher: the tab still holds its room, and
    // subscribes to it.
    let leaving = page.send(Request::Left);
    let left = page.replied(leaving);
    assert!(
        matches!(left, Some(Err(ClientError::Config(_)))),
        "{left:?}"
    );
    let watch = Request::Watch(notes_of(&room_id), Watch::Row(key(2, "ana")));
    let watched = page.call(watch).await;
    assert!(
        matches!(watched, Ok(Answer::Subscription(_))),
        "{watched:?}"
    );
}

// ---------------------------------------------------------------------------------------------
// The channels and the locks in memory

/// The seeds of the channels and the locks in memory that their tests go through.
const SEEDS: std::ops::Range<u64> = 0..64;

/// The longest a test of the channels and the locks in memory takes with one seed, on the real
/// clock.
const PER_SEED: Duration = Duration::from_secs(30);

/// Runs `test` with each seed of [`SEEDS`], each in a task of a runtime of one thread of its own
/// (with its clock paused if `paused`), and gives what each gave: it fails with the seed that
/// makes it fail, or that does not end within [`PER_SEED`] of the real clock, to run it again with
/// it.
fn with_each_seed<F>(paused: bool, test: impl Fn(u64) -> F) -> Vec<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    with_each_seed_within(PER_SEED, paused, test)
}

/// Runs `test` as [`with_each_seed`] does, for at most `limit` of the real clock each seed.
fn with_each_seed_within<F>(
    limit: Duration,
    paused: bool,
    test: impl Fn(u64) -> F,
) -> Vec<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let mut gave = Vec::new();
    for seed in SEEDS {
        // A task of its runtime, next to the task of its origin.
        let seeded = test(seed);
        let run = move || async move { tokio::spawn(seeded).await };
        match within(limit, paused, run) {
            Some(Ok(output)) => gave.push(output),
            Some(Err(failed)) => panic!("With the seed {seed}: {failed}"),
            None => panic!("With the seed {seed}: it did not end within {limit:?}"),
        }
    }
    gave
}

/// What orders the deliveries and the grants of an origin, from `seed`.
fn seeded(seed: u64) -> Pick {
    let mut rng = Rng::new(seed);
    Box::new(move |below| rng.below(below))
}

/// What `future` gives, if it is ready.
fn ready<F: Future + Unpin>(future: &mut F) -> Option<F::Output> {
    future.now_or_never()
}

/// What `future` gives once all that was sent came and all that was granted was told, if it is
/// ready then.
async fn settled<F: Future + Unpin>(
    browser: &TestBrowser<u32>,
    future: &mut F,
) -> Option<F::Output> {
    if let Some(output) = ready(future) {
        return Some(output);
    }
    browser.flush().await;
    ready(future)
}

/// What `channel` received and the test did not take yet, once all that was sent came, each
/// with what came next to it: of each, the bytes that the reader of the browser copies of it.
async fn received(browser: &TestBrowser<u32>, channel: &TestChannel<u32>) -> Vec<(Vec<u8>, u32)> {
    browser.flush().await;
    let mut received = Vec::new();
    while let Some(message) = channel.receive().now_or_never() {
        let reads = tab_message_reads(&message.bytes, message.length).min(message.length);
        assert_eq!(message.bytes.len() as u64, reads);
        received.push((message.bytes, message.beside));
    }
    received
}

#[test]
fn the_channels_in_memory_deliver_in_the_order_of_each_sender_and_only_to_those_open() {
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::<u32>::new(seeded(seed));
        let (a, b, c) = (browser.tab(), browser.tab(), browser.tab());
        let (a_x, a_other_x, b_x) = (
            a.open("x").unwrap(),
            a.open("x").unwrap(),
            b.open("x").unwrap(),
        );
        let c_y = c.open("y").unwrap();
        let late;
        {
            let closed = c.open("x").unwrap();
            a_x.send(b"one", 1).unwrap();
            b_x.send(b"two", 2).unwrap();
            a_x.send(b"three", 3).unwrap();
            assert_eq!(browser.channels("x"), 4);
            drop(closed);
            assert_eq!(browser.channels("x"), 3);
            late = c.open("x").unwrap();
            b_x.send(b"four", 4).unwrap();
        }
        // To every other channel of its name, also of its agent, but not to itself, in the order
        // of each sender; to a channel open after it, or closed before it came, it does not come.
        let of_a = vec![(b"one".to_vec(), 1), (b"three".to_vec(), 3)];
        let of_b = vec![(b"two".to_vec(), 2), (b"four".to_vec(), 4)];
        assert_eq!(received(&browser, &a_x).await, of_b);
        let other = received(&browser, &a_other_x).await;
        assert_eq!(other.len(), 4);
        let of = |key: u32| {
            let of = other
                .iter()
                .filter(move |(_, beside)| beside % 2 == key % 2);
            of.cloned().collect::<Vec<_>>()
        };
        assert_eq!((of(1), of(2)), (of_a.clone(), of_b));
        assert_eq!(received(&browser, &b_x).await, of_a);
        assert!(received(&browser, &c_y).await.is_empty());
        assert_eq!(received(&browser, &late).await, [(b"four".to_vec(), 4)]);
        // Many of each sender, in their order.
        for at in 0..200u32 {
            let sender = if at % 3 == 0 { &a_x } else { &b_x };
            sender.send(&at.to_le_bytes(), at).unwrap();
        }
        let by_late = received(&browser, &late).await;
        assert_eq!(by_late.len(), 200);
        for key in [0, 1] {
            let of = by_late
                .iter()
                .filter(|(_, at)| u32::from(at % 3 != 0) == key);
            let order = of.map(|(_, at)| *at).collect::<Vec<_>>();
            let mut sorted = order.clone();
            sorted.sort();
            assert_eq!(order, sorted);
        }
        for channel in [&a_x, &a_other_x, &b_x] {
            received(&browser, channel).await;
        }
        // A tab that ends closes its channels, of every name: they receive nothing more, and
        // send nothing. What it sent before still comes.
        let (a_z, b_z) = (a.open("z").unwrap(), b.open("z").unwrap());
        a_z.send(b"five", 5).unwrap();
        a.end();
        b_x.send(b"six", 6).unwrap();
        b_z.send(b"seven", 7).unwrap();
        for channel in [&a_x, &a_other_x, &a_z] {
            assert!(received(&browser, channel).await.is_empty());
        }
        assert_eq!(received(&browser, &late).await, [(b"six".to_vec(), 6)]);
        assert_eq!(received(&browser, &b_z).await, [(b"five".to_vec(), 5)]);
        assert!(a_x.send(b"eight", 8).is_err() && a_z.send(b"eight", 8).is_err());
        assert!(a.open("x").is_err());
        assert_eq!((browser.channels("x"), browser.channels("z")), (2, 1));
        assert!(received(&browser, &b_x).await.is_empty());
    });
}

#[test]
fn the_channels_in_memory_reorder_the_messages_of_two_senders_but_never_those_of_one() {
    let orders = with_each_seed(false, |seed| async move {
        let browser = TestBrowser::<u32>::new(seeded(seed));
        let (a, b, c) = (browser.tab(), browser.tab(), browser.tab());
        let (a_x, b_x) = (a.open("x").unwrap(), b.open("x").unwrap());
        let c_x = c.open("x").unwrap();
        a_x.send(b"a1", 1).unwrap();
        b_x.send(b"b1", 2).unwrap();
        a_x.send(b"a2", 3).unwrap();
        let order = received(&browser, &c_x).await;
        let order = order.into_iter().map(|(_, beside)| beside);
        let order = order.collect::<Vec<_>>();
        let of_a = order.iter().filter(|beside| *beside % 2 == 1);
        assert_eq!(of_a.collect::<Vec<_>>(), [&1, &3]);
        order
    });
    // The message of `b` before those of `a`, between them, and after them.
    let orders = orders.into_iter().collect::<HashSet<_>>();
    assert_eq!(orders.len(), 3, "{orders:?}");
}

#[test]
fn a_message_in_memory_comes_before_or_after_the_grant_of_a_lock_released_once_it_was_sent() {
    let seen = with_each_seed(false, |seed| async move {
        let browser = TestBrowser::<u32>::new(seeded(seed));
        let (a, b) = (browser.tab(), browser.tab());
        let (a_x, b_x) = (a.open("x").unwrap(), b.open("x").unwrap());
        let held = settled(&browser, &mut a.exclusive("l")).await;
        let held = held.unwrap().unwrap();
        // `b` waits for the lock and for the message, and sees which comes first, or both.
        let waits = tokio::spawn(async move {
            let first = {
                let (mut granted, mut came) = (b.exclusive("l"), b_x.receive());
                std::future::poll_fn(|context| {
                    let granted = granted.as_mut().poll(context).is_ready();
                    let came = came.as_mut().poll(context).is_ready();
                    match granted || came {
                        true => Poll::Ready((granted, came)),
                        false => Poll::Pending,
                    }
                })
                .await
            };
            (first, b_x)
        });
        while browser.queued("l") == 0 {
            tokio::task::yield_now().await;
        }
        a_x.send(b"sent", 1).unwrap();
        drop(held);
        let ((granted, came), b_x) = waits.await.unwrap();
        // It comes once, before the grant, with it or after it.
        let after = received(&browser, &b_x).await;
        let wanted = [(b"sent".to_vec(), 1)].into_iter().filter(|_| !came);
        assert_eq!(after, wanted.collect::<Vec<_>>());
        (granted, came)
    });
    // The message first, and the grant first.
    let (message, grant) = (seen.contains(&(false, true)), seen.contains(&(true, false)));
    assert!(message && grant, "{seen:?}");
}

#[test]
fn the_shared_grants_in_memory_given_together_come_in_any_order_before_the_exclusive_one() {
    let orders = with_each_seed(false, |seed| async move {
        let browser = TestBrowser::<u32>::new(seeded(seed));
        let (a, b, c, d) = (browser.tab(), browser.tab(), browser.tab(), browser.tab());
        let held = settled(&browser, &mut a.exclusive("l")).await;
        let held = held.unwrap().unwrap();
        // `b` and `c` wait in shared mode, and `d` in exclusive mode behind them.
        let mut waiting: Vec<Pin<Box<dyn Future<Output = bool> + Send + '_>>> = vec![
            Box::pin(b.shared("l").map(|granted| granted.is_ok())),
            Box::pin(c.shared("l").map(|granted| granted.is_ok())),
            Box::pin(d.exclusive("l").map(|granted| granted.is_ok())),
        ];
        for asked in &mut waiting {
            assert!(settled(&browser, asked).await.is_none());
        }
        assert_eq!(browser.queued("l"), 3);
        // Once it is released, which are told first: polled together each time, those told
        // between two polls come together.
        drop(held);
        let (mut left, mut order) = (vec![0, 1, 2], Vec::new());
        std::future::poll_fn(|context| {
            let mut told = Vec::new();
            for at in left.iter().copied() {
                if let Poll::Ready(granted) = waiting[at].as_mut().poll(context) {
                    assert!(granted);
                    told.push(at);
                }
            }
            left.retain(|at| !told.contains(at));
            if !told.is_empty() {
                order.push(told);
            }
            match left.is_empty() {
                true => Poll::Ready(()),
                false => Poll::Pending,
            }
        })
        .await;
        // When each was told: the exclusive one, never before the shared ones.
        let when = |at: usize| order.iter().position(|told| told.contains(&at)).unwrap();
        assert!(when(2) >= when(0).max(when(1)), "{order:?}");
        (when(0), when(1))
    });
    // `b` first, and `c` first.
    let b_first = orders.iter().any(|(b, c)| b < c);
    let c_first = orders.iter().any(|(b, c)| c < b);
    assert!(b_first && c_first, "{orders:?}");
}

#[test]
fn a_tab_in_memory_that_ends_before_its_grant_is_told_never_gets_it_and_the_origin_goes_on() {
    let untold = with_each_seed(false, |seed| async move {
        let browser = TestBrowser::<u32>::new(seeded(seed));
        let (a, b, c) = (browser.tab(), browser.tab(), browser.tab());
        let (b_x, c_x) = (b.open("x").unwrap(), c.open("x").unwrap());
        // The lock is granted at once and told later: `a` ends while the origin waits to tell
        // it, or once it was told.
        let mut asked = a.exclusive("l");
        assert!(ready(&mut asked).is_none());
        tokio::task::yield_now().await;
        let told = ready(&mut asked);
        a.end();
        // More yields than the origin waits for the next: it steps with nothing left to tell.
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        if told.is_none() {
            let ended = settled(&browser, &mut asked).await;
            assert!(matches!(ended, Some(Err(ClientError::Config(_)))));
        }
        // What is sent afterwards comes, and the lock is free for another.
        b_x.send(b"after", 1).unwrap();
        assert_eq!(received(&browser, &c_x).await, [(b"after".to_vec(), 1)]);
        let held = settled(&browser, &mut b.exclusive("l")).await;
        assert!(held.is_some_and(|held| held.is_ok()));
        told.is_none()
    });
    // It ended before its grant was told with some seeds, and after it with others.
    assert!(
        untold.contains(&true) && untold.contains(&false),
        "{untold:?}"
    );
}

#[test]
fn each_seed_in_memory_is_bounded_on_the_real_clock_also_with_the_clock_paused() {
    let failure = |test: &dyn Fn()| {
        let failed = std::panic::catch_unwind(AssertUnwindSafe(test)).unwrap_err();
        *failed.downcast::<String>().unwrap()
    };
    // A seed that fails makes the test fail with the seed, and with why.
    let fails = failure(&|| {
        with_each_seed(false, |seed| async move {
            assert!(seed != 5, "on purpose");
        });
    });
    let said = fails.starts_with("With the seed 5: ") && fails.contains("on purpose");
    assert!(said, "{fails}");
    // A wait longer than the bound on the paused clock takes no time, and does not fail.
    let waited = with_each_seed(true, |seed| async move {
        tokio::time::sleep(2 * PER_SEED).await;
        seed
    });
    assert_eq!(waited, SEEDS.collect::<Vec<_>>());
    // A seed that only yields, which never lets the paused clock advance, and one that blocks its
    // thread, fail with the seed once the bound passed; each, until the test lets it go.
    let bound = Duration::from_millis(200);
    let (stop, release) = (Arc::<AtomicBool>::default(), Arc::<AtomicBool>::default());
    let started = std::time::Instant::now();
    let spins = failure(&|| {
        with_each_seed_within(bound, true, |_| {
            let stop = Arc::clone(&stop);
            async move {
                while !stop.load(Ordering::Relaxed) {
                    tokio::task::yield_now().await;
                }
            }
        });
    });
    stop.store(true, Ordering::Relaxed);
    let blocks = failure(&|| {
        with_each_seed_within(bound, false, |_| {
            let release = Arc::clone(&release);
            async move {
                while !release.load(Ordering::Relaxed) {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        });
    });
    release.store(true, Ordering::Relaxed);
    let failed = format!("With the seed 0: it did not end within {bound:?}");
    assert_eq!((spins, blocks), (failed.clone(), failed));
    // Each, within its own bound: far from that of the tests.
    let took = started.elapsed();
    assert!(took < PER_SEED, "{took:?}");
}

#[tokio::test]
async fn a_channel_in_memory_gives_of_each_message_the_bytes_that_the_browser_reads_of_it() {
    let browser = TestBrowser::<u32>::new(seeded(0));
    let (a, b) = (browser.tab(), browser.tab());
    let (a_x, b_x) = (a.open("x").unwrap(), b.open("x").unwrap());
    // A command longer than its most, a message of the dispatcher of that length, a message of
    // discovery longer than its most, and bytes of another protocol.
    let command = Command {
        tab: 3,
        id: 9,
        request: Request::Token(1, Some("t".repeat(MAX_COMMAND_BYTES))),
    };
    let command = TabMessage {
        from: FROM,
        body: Body::Command(command),
    };
    let command = encode_tab_message(&command).unwrap();
    let mut message = command.clone();
    message[5] = 5;
    let mut discovery = vec![0; MAX_DISCOVERY_BYTES + 1];
    discovery[..TAB_HEADER_BYTES].copy_from_slice(&examples()[0].1[..TAB_HEADER_BYTES]);
    let other = [7; 30];
    for (sent, beside) in [(&command, 1), (&message, 2), (&discovery, 3)] {
        a_x.send(sent, beside).unwrap();
    }
    a_x.send(&other, 4).unwrap();
    browser.flush().await;
    let mut came = Vec::new();
    while let Some(received) = b_x.receive().now_or_never() {
        came.push(received);
    }
    let lengths = came
        .iter()
        .map(|came| (came.bytes.len(), came.length, came.beside));
    let length = command.len() as u64;
    let wanted = [
        (42, length, 1),
        (command.len(), length, 2),
        (22, discovery.len() as u64, 3),
        (22, 30, 4),
    ];
    assert_eq!(lengths.collect::<Vec<_>>(), wanted);
    assert_eq!(came[0].bytes, command[..42]);
    // What it gives of a command too long is enough for its `Config`.
    let read = decode_tab_message(&came[0].bytes, came[0].length);
    assert_eq!(undecodable(read), Some((3, 9)));
}

#[test]
fn a_shared_request_in_memory_waits_for_the_exclusive_lock_and_for_the_queue_before_it() {
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::<u32>::new(seeded(seed));
        let (a, b, c, d) = (browser.tab(), browser.tab(), browser.tab(), browser.tab());
        // Without an exclusive one, a shared one comes, and is let go: an exclusive one comes.
        assert_eq!(settled(&browser, &mut b.shared("t")).await, Some(Ok(())));
        let held = settled(&browser, &mut a.exclusive("t")).await;
        let held = held.unwrap().unwrap();
        // While it is held, a shared one waits, and an exclusive one behind it waits too.
        let mut shared = b.shared("t");
        assert_eq!(settled(&browser, &mut shared).await, None);
        let mut exclusive = c.exclusive("t");
        assert!(settled(&browser, &mut exclusive).await.is_none());
        let mut behind = d.shared("t");
        assert_eq!(settled(&browser, &mut behind).await, None);
        // Once it is released, the queue in its order: the shared one, the exclusive one, and the
        // shared one behind it, once that is released.
        drop(held);
        assert_eq!(settled(&browser, &mut shared).await, Some(Ok(())));
        let held = settled(&browser, &mut exclusive).await.unwrap().unwrap();
        assert_eq!(settled(&browser, &mut behind).await, None);
        drop(held);
        assert_eq!(settled(&browser, &mut behind).await, Some(Ok(())));
        // A request dropped before it came leaves the queue: it never holds the lock.
        let held = settled(&browser, &mut a.exclusive("t")).await;
        let held = held.unwrap().unwrap();
        let mut dropped = c.exclusive("t");
        assert!(settled(&browser, &mut dropped).await.is_none());
        let mut shared = b.shared("t");
        drop(dropped);
        assert_eq!(settled(&browser, &mut shared).await, None);
        drop(held);
        assert_eq!(settled(&browser, &mut shared).await, Some(Ok(())));
        assert!(settled(&browser, &mut d.exclusive("t")).await.is_some());
        // The locks of other names are others.
        let held = settled(&browser, &mut a.exclusive("t")).await;
        let held = held.unwrap().unwrap();
        assert_eq!(settled(&browser, &mut b.shared("u")).await, Some(Ok(())));
        drop(held);
    });
}

#[test]
fn the_locks_in_memory_of_a_tab_that_ends_are_released_and_its_requests_leave_their_queues() {
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::<u32>::new(seeded(seed));
        let (a, b, c) = (browser.tab(), browser.tab(), browser.tab());
        let first = settled(&browser, &mut a.exclusive("t1")).await;
        let second = settled(&browser, &mut a.exclusive("t2")).await;
        let of_b = settled(&browser, &mut b.exclusive("t3")).await;
        let (first, second) = (first.unwrap().unwrap(), second.unwrap().unwrap());
        let of_b = of_b.unwrap().unwrap();
        let mut waiting = a.exclusive("t3");
        assert!(settled(&browser, &mut waiting).await.is_none());
        let (mut on_first, mut on_second) = (c.shared("t1"), c.shared("t2"));
        let mut on_third = c.exclusive("t3");
        assert!(settled(&browser, &mut on_first).await.is_none());
        assert!(settled(&browser, &mut on_second).await.is_none());
        assert!(settled(&browser, &mut on_third).await.is_none());
        // Once it ends, its locks come to those that wait, and its request leaves the queue,
        // without coming.
        a.end();
        assert_eq!(settled(&browser, &mut on_first).await, Some(Ok(())));
        assert_eq!(settled(&browser, &mut on_second).await, Some(Ok(())));
        assert!(matches!(
            settled(&browser, &mut waiting).await,
            Some(Err(ClientError::Config(_)))
        ));
        assert!(settled(&browser, &mut on_third).await.is_none());
        drop(of_b);
        let of_c = settled(&browser, &mut on_third).await.unwrap().unwrap();
        // What it held, dropped once it ended, releases nothing of another.
        drop((first, second));
        assert!(settled(&browser, &mut b.exclusive("t3")).await.is_none());
        drop(of_c);
        // An agent that ended asks for nothing more.
        assert!(matches!(ready(&mut a.shared("t1")), Some(Err(_))));
    });
}
