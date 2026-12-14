//! The tabs of a directory, natively: the messages between their Workers, with their fixed header
//! and their limits, which none reads with a panic nor reserves what it declares; the front of a
//! tab, which answers its confirmations, its tokens, its keys and its `Left` itself, holds no lock
//! while its page or its leader may call it back, and through which the page of the leader gives
//! what the dispatcher gives, with the ids of the page; the channels and the locks in memory,
//! which deliver and grant as those of the browser, with no order between senders nor with the
//! grants; the hub of the leader, with followers of the tests that speak the messages themselves:
//! its answers, once its client is open, the tabs it registers and those whose commands it
//! ignores, the channel of each tab, the farewell of a follower, the shutdown of the leader, in
//! its order, and a hub dropped without one; the search of a tab for its leader, with its
//! backoff, the announcement of a leader that opens meanwhile, and its compatibility; and the tab
//! of a directory, from its `Open`: the leader it follows, with the server as the transport
//! normalizes it, or the directory, what waits for either, in its order, at most 10 s without a
//! leader and with its limits, and a follower, which keeps nothing unread, opens no file, and
//! lets go of the directory.
#![allow(clippy::disallowed_methods)]

mod common;

/// The generator of the storage's randomized tests.
#[path = "../../storage/tests/common/rng.rs"]
#[allow(dead_code)]
mod rng;

use async_trait::async_trait;
use common::tabs::{Pick, TestBrowser, TestChannel, TestHeld, TestTab};
use common::*;
use futures::FutureExt;
use rng::Rng;
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::RecvTimeoutError;
use std::sync::{Arc, Mutex, Weak};
use std::task::Poll;
use std::time::Duration;
use tempfile::tempdir;
use tokio::sync::mpsc;
use zemdb_client::dispatch::{
    decode_tab_message, encode_command, encode_message, encode_tab_message, tab_message_reads,
    tab_name, Answer, Body, Channel, Channels, Command, Cut, Discovery, DispatchConfig, Dispatcher,
    Entered, Found, Front, Granted, Hub, Keys, Locks, Message, NotRead, Notice, PageKey, PageRow,
    PageTokens, PageValue, Platform, Reply, Request, RoomCall, Search, Tab, TabMessage, Table,
    TableCall, Undecodable, Watch, MAX_COMMAND_BYTES, TABS_PROTOCOL_VERSION, TAB_HEADER_BYTES,
};
use zemdb_client::{
    ClientConfig, ClientError, FileMetadata, Freshness, Key, Row, Scan, TransportError, ZemdbClient,
};
use zemdb_core::{
    ClientId, ClientMessageKind, CryptoEngine, CryptoError, DataType, OwnerIdentity, RoomId,
    RowBuilder, Schema, TableSchema,
};
use zemdb_server::generate_client_token;
use zemdb_storage::MemoryStorageEngine;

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
    let version = [2, 0, 0, 0];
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
    assert_eq!(TABS_PROTOCOL_VERSION, 2);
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
                for version in [0, 1, 3, u32::MAX] {
                    let other = changed(22, &version.to_le_bytes());
                    assert!(is_ignored(&decode(&other)), "{other:?}");
                }
            }
            // And a message of discovery is read with its version, whatever it is.
            Body::Question(ref discovery) => {
                for version in [0, 1, 3, u32::MAX] {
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
            _ => [prefix, vec![2, 0, 0, 0], body].concat(),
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
    /// How long it takes each key, busy on the thread that gives it, as an engine that derives it.
    taking: Duration,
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
        let taken = std::time::Instant::now() + self.taking;
        while std::time::Instant::now() < taken {
            std::hint::spin_loop();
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

/// What a front sent on, each command with its id and what went next to it.
type Sent = Arc<Mutex<Vec<(u64, Request, u32)>>>;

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
    let upstream = move |id, request, beside| upstream.lock().unwrap().push((id, request, beside));
    let built = Arc::new(Front::new(Arc::clone(&keys) as _, publish, upstream));
    *front.lock().unwrap() = Arc::downgrade(&built);
    (page, built, keys, sent)
}

/// The last command that `sent` holds.
fn last_sent(sent: &Sent) -> (u64, Request) {
    let sent = sent.lock().unwrap();
    let (id, request, _) = sent.last().cloned().expect("Nothing went on");
    (id, request)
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
        .map(|(id, ..)| *id)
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
    let watching = page.send(Request::Watch(table, Watch::Rows(Scan::new().into())));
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
async fn a_front_sends_its_keys_on_with_what_came_next_to_them_and_answers_them_only_once_given() {
    let (mut page, front, keys, sent) = page_of_a_front();
    let room_id = RoomId::new("room-a").unwrap();
    // Each goes on, with the key next to a `Key`; the tab gives it back once it sent it.
    page.send_with(Request::Key(room_id.clone()), 7);
    page.send(Request::RemoveKey(room_id.clone()));
    // A `Left` of the page: a tab leaves with its shutdown, and it does not go on.
    let leaving = page.send(Request::Left);
    let left = page.replied(leaving);
    assert!(
        matches!(left, Some(Err(ClientError::Config(_)))),
        "{left:?}"
    );
    let gone = sent.lock().unwrap().clone();
    let (key, removed) = (
        Request::Key(room_id.clone()),
        Request::RemoveKey(room_id.clone()),
    );
    let requests = gone
        .iter()
        .map(|(_, request, beside)| (request.clone(), *beside));
    assert_eq!(requests.collect::<Vec<_>>(), [(key, 7), (removed, 0)]);
    assert_eq!(keys.of(&room_id), None);
    // The page gets no reply of them until the tab answers one that does not go.
    page.came();
    assert!(page.early.is_empty() && page.notices.is_empty());
    let full = Err(ClientError::InUse("full".to_string()));
    front.publish(reply_to(gone[0].0, full.clone()));
    assert_eq!(page.replied(page.last - 2), Some(full));
    assert_eq!(keys.of(&room_id), None);
}

#[test]
fn the_keys_of_the_page_of_the_leader_go_to_the_engine_of_its_worker_which_answers_them() {
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, room_id) = notes().await;
        let platform = TestPlatform::new(&server.transport(), false);
        let (mut page, _hub, keys) = lead(&browser, platform).await;
        // A key, which the engine takes; and one that is not a key, which keeps the one it had.
        let setting = page.send_with(Request::Key(room_id.clone()), 7);
        assert_eq!(page.reply(setting).await, Ok(Answer::Done));
        assert_eq!(keys.of(&room_id), Some(7));
        let refused = page.send_with(Request::Key(room_id.clone()), 0);
        let refused = page.reply(refused).await;
        assert!(
            matches!(refused, Err(ClientError::Config(_))),
            "{refused:?}"
        );
        assert_eq!(keys.of(&room_id), Some(7));
        for _ in 0..2 {
            let removing = page.call(Request::RemoveKey(room_id.clone()));
            assert_eq!(removing.await, Ok(Answer::Done));
            assert_eq!(keys.of(&room_id), None);
        }
        page.came();
        assert!(page.early.is_empty() && page.notices.is_empty());
    });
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
    crypto: Option<Arc<dyn CryptoEngine>>,
    /// The room that it opens in its client before it gives it, if any.
    room: Option<RoomId>,
    /// Whether its client syncs that room too.
    syncs: bool,
    /// Whether the heartbeats of its client get their replies (`TestTransport::hush`).
    heard: bool,
}

impl TestPlatform {
    fn new(transport: &TestTransport, asks_the_page: bool) -> Self {
        Self {
            transport: transport.clone(),
            asks_the_page,
            opened: Arc::default(),
            crypto: None,
            room: None,
            syncs: false,
            heard: false,
        }
    }

    /// The platform, whose client encrypts with `crypto`.
    fn encrypting(self, crypto: impl CryptoEngine + 'static) -> Self {
        let crypto = Some(Arc::new(crypto) as Arc<dyn CryptoEngine>);
        Self { crypto, ..self }
    }

    /// The platform, which opens `room_id` in its client before it gives it: what comes to the
    /// dispatcher once the client opened finds the room open.
    fn opening(self, room_id: &RoomId) -> Self {
        let room = Some(room_id.clone());
        Self { room, ..self }
    }

    /// As [`TestPlatform::opening`], whose client also syncs the room before it gives it: its
    /// replica has what the server has, as the one in the directory of the tabs of a browser has
    /// what the leader before it wrote.
    fn syncing(self, room_id: &RoomId) -> Self {
        Self {
            syncs: true,
            ..self.opening(room_id)
        }
    }

    /// The platform, whose client gets the replies to its heartbeats: the worker of a room, whose
    /// heartbeat in flight answers, takes a change of its mode.
    fn heard(self) -> Self {
        Self {
            heard: true,
            ..self
        }
    }

    fn opened(&self) -> ZemdbClient {
        self.opened.lock().unwrap().clone().expect("Not opened")
    }

    /// Opens the client of `config`, once its directory is of its tab.
    async fn client(
        &self,
        config: DispatchConfig,
        tokens: PageTokens,
    ) -> Result<ZemdbClient, ClientError> {
        let dir = Path::new(&config.directory);
        let (storage, metadata) = (engine(dir), FileMetadata::new(dir));
        let (transport, crypto) = (self.transport.clone(), self.crypto.clone());
        let client = match self.asks_the_page {
            true => {
                ZemdbClient::open(config.client, storage, metadata, transport, tokens, crypto).await
            }
            false => {
                let tokens = TestTokens::new();
                ZemdbClient::open(config.client, storage, metadata, transport, tokens, crypto).await
            }
        };
        let client = client?;
        if !self.heard {
            self.transport.hush(&client.client_id());
        }
        if let Some(room_id) = &self.room {
            let room = client.room(room_id.clone()).await?;
            if self.syncs {
                room.sync().await?;
            }
        }
        *self.opened.lock().unwrap() = Some(client.clone());
        Ok(client)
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
        self.client(config, tokens).await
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
        let upstream = move |id, request, _| {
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
    open_over(dir, "http://localhost:3000", false)
}

/// The opening of the client of ana over `server` and `dir`, in `Manual`, which enters the
/// directory with the other tabs with `share`.
fn open_over(dir: &Path, server: &str, share: bool) -> Request {
    let directory = dir.to_str().unwrap();
    Request::Open(Box::new(DispatchConfig {
        client: manual("ana"),
        share,
        ..DispatchConfig::new("ana", server, directory)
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
    within_on(limit, Runtime::One { paused }, test)
}

/// The runtime of a test: of one thread, with its clock paused or not, or of several threads.
#[derive(Clone, Copy)]
enum Runtime {
    One { paused: bool },
    Threads(usize),
}

/// What `test` gives, run as [`within`] does, on a runtime of its own of the kind of `runtime`.
fn within_on<F>(
    limit: Duration,
    runtime: Runtime,
    test: impl FnOnce() -> F + Send + 'static,
) -> Option<F::Output>
where
    F: Future,
    F::Output: Send + 'static,
{
    let (ended, end) = std::sync::mpsc::channel();
    let thread = std::thread::spawn(move || {
        let runtime = match runtime {
            Runtime::One { paused } => {
                let mut runtime = tokio::runtime::Builder::new_current_thread();
                runtime.enable_all().start_paused(paused).build()
            }
            Runtime::Threads(threads) => {
                let mut runtime = tokio::runtime::Builder::new_multi_thread();
                runtime.worker_threads(threads).enable_all().build()
            }
        };
        let output = runtime.unwrap().block_on(test());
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
            let upstream = move |own, request: Request, beside| {
                recorded
                    .lock()
                    .unwrap()
                    .push((own, request.clone(), beside));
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
        let sent = sent.iter().map(|(_, request, _)| request.clone());
        let token = Request::Token(9, Some("t".to_string()));
        // The answer to the token goes on once it is answered, after what the page sent then.
        let removed = Request::RemoveKey(RoomId::new("room-a").unwrap());
        assert_eq!(
            sent.collect::<Vec<_>>(),
            [Request::ClientId, removed, token]
        );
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
        Request::Room(absent, RoomCall::Open),
        Request::Shutdown,
        room(RoomCall::Open),
        notes(TableCall::Get(key(1, "bob").into())),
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
    let watch = Request::Watch(notes_of(&room_id), Watch::Row(key(2, "ana").into()));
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
    let insert = Request::Table(
        notes_of(&room_id),
        TableCall::Insert(new_note(2, "World").into()),
    );
    assert_eq!(page.call(insert).await, Ok(Answer::Key(key(2, "ana"))));
    assert_eq!(page.notice().await, value(Some(note(2, "ana", "World"))));
    assert_eq!(
        page.call(Request::Unwatch(subscription)).await,
        Ok(Answer::Done)
    );
    let update = TableCall::Update(key(2, "ana").into(), Row::new().with("text", "Bye").into());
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
    let watch = Request::Watch(notes_of(&room_id), Watch::Row(key(2, "ana").into()));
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
    with_each_seed_on(limit, Runtime::One { paused }, test)
}

/// Runs `test` as [`with_each_seed`] does, on a runtime of the kind of `runtime`: with several
/// threads, a seed does not repeat its order, since the threads interleave its tasks.
fn with_each_seed_on<F>(
    limit: Duration,
    runtime: Runtime,
    test: impl Fn(u64) -> F,
) -> Vec<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    with_seeds_on(SEEDS, limit, runtime, test)
}

/// Runs `test` as [`with_each_seed_on`] does, with the seeds of `seeds`.
fn with_seeds_on<F>(
    seeds: std::ops::Range<u64>,
    limit: Duration,
    runtime: Runtime,
    test: impl Fn(u64) -> F,
) -> Vec<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let mut gave = Vec::new();
    for seed in seeds {
        // A task of its runtime, next to the task of its origin.
        let seeded = test(seed);
        let run = move || async move { tokio::spawn(seeded).await };
        match within_on(limit, runtime, run) {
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

// ---------------------------------------------------------------------------------------------
// The hub of the leader, and the search

/// The channel of the directory of the tests, and the person and the server of their clients.
const DIRECTORY: &str = "zemdb:tests";
const PERSON: &str = "ana";
const SERVER: &str = "http://localhost:3000";

/// The tab of the leader of the tests.
const LEADING: [u8; 16] = [1; 16];

/// A tab that entered the directory of the tests.
type In = Entered<TestTab<u32>, TestChannel<u32>>;

/// The tab `n`, as it enters the directory: with the lock of its tab, and with its channel and
/// that of the directory open.
async fn enter(browser: &TestBrowser<u32>, n: u8) -> In {
    let (tab, worker) = ([n; 16], browser.tab());
    let held = worker.exclusive(&tab_name(&tab)).await.unwrap();
    let own = worker.open(&tab_name(&tab)).unwrap();
    let directory = worker.open(DIRECTORY).unwrap();
    Entered {
        tab,
        worker,
        held,
        own,
        directory,
    }
}

/// The hub of the leader of a test, until the test drops it.
type Hubbed = Arc<Mutex<Option<Hub<u32>>>>;

/// The leader of a test, of the tab [`LEADING`], whose dispatcher opens its client with
/// `platform`: its page, which sends its commands to its hub, the hub, and the keys of its
/// Worker.
async fn lead(
    browser: &TestBrowser<u32>,
    platform: impl Platform + 'static,
) -> (TestPage, Hubbed, Arc<TestKeys>) {
    let keys = Arc::new(TestKeys::default());
    let (page, hub) = lead_with(browser, &keys, platform).await;
    (page, hub, keys)
}

/// As [`lead`], with `keys` as the keys of its Worker.
async fn lead_with(
    browser: &TestBrowser<u32>,
    keys: &Arc<TestKeys>,
    platform: impl Platform + 'static,
) -> (TestPage, Hubbed) {
    let hub = Hubbed::default();
    let sending = Arc::clone(&hub);
    let (page, publish) = TestPage::new(move |command, beside| {
        if let Some(hub) = sending.lock().unwrap().as_ref() {
            hub.take(command, beside);
        }
    });
    let entered = enter(browser, LEADING[0]).await;
    let built = Hub::new(entered, Arc::clone(keys) as _, platform, publish);
    *hub.lock().unwrap() = Some(built);
    (page, hub)
}

/// The bytes of the command `request`, of the id `id`, of the tab `from`.
fn command_from(from: [u8; 16], id: u64, request: Request) -> Vec<u8> {
    let command = Command {
        tab: 0,
        id,
        request,
    };
    let message = TabMessage {
        from,
        body: Body::Command(command),
    };
    encode_tab_message(&message).unwrap()
}

/// What the leader of the tests says, with `nonce`.
fn said(nonce: [u8; 16]) -> Discovery {
    Discovery {
        nonce,
        version: TABS_PROTOCOL_VERSION,
        person: PERSON.to_string(),
        server: SERVER.to_string(),
    }
}

/// The answer of the leader of the tests to the question with `nonce`.
fn answer_with(nonce: [u8; 16]) -> TabMessage {
    TabMessage {
        from: LEADING,
        body: Body::Answer(said(nonce)),
    }
}

/// The message of the leader of the tests with the reply to the command `id` of a follower, of
/// whatever id in its dispatcher.
fn is_reply(message: &TabMessage, id: u64, result: &Result<Answer, ClientError>) -> bool {
    matches!(
        message,
        TabMessage {
            from: LEADING,
            body: Body::Message(Message::Reply(reply)),
        } if reply.id == id && reply.result == *result
    )
}

/// A follower of a test, which speaks the messages itself: the tab `id`, with the lock of its tab
/// unless it asks without it, its channel and that of the directory, and that of the leader of the
/// tests, through which it sends its commands, with ids from 100 on.
struct TestFollower {
    id: [u8; 16],
    worker: TestTab<u32>,
    held: Option<TestHeld<u32>>,
    own: TestChannel<u32>,
    directory: TestChannel<u32>,
    leader: TestChannel<u32>,
    last: u64,
    /// The replies that came before the test asked for them, and the notices it did not take.
    replies: Vec<Reply>,
    notices: VecDeque<Notice>,
}

impl TestFollower {
    /// The tab `n`, with the lock of its tab.
    async fn new(browser: &TestBrowser<u32>, n: u8) -> Self {
        let mut follower = Self::unlocked(browser, n);
        let name = tab_name(&follower.id);
        follower.held = Some(follower.worker.exclusive(&name).await.unwrap());
        follower
    }

    /// The tab `n`, which does not take the lock of its tab.
    fn unlocked(browser: &TestBrowser<u32>, n: u8) -> Self {
        let (id, worker) = ([n; 16], browser.tab());
        let own = worker.open(&tab_name(&id)).unwrap();
        let directory = worker.open(DIRECTORY).unwrap();
        let leader = worker.open(&tab_name(&LEADING)).unwrap();
        Self {
            id,
            worker,
            held: None,
            own,
            directory,
            leader,
            last: 99,
            replies: Vec::new(),
            notices: VecDeque::new(),
        }
    }

    /// Asks for the leader with `nonce`, of the version `version` of the protocol.
    fn ask(&self, nonce: [u8; 16], version: u32) {
        let asked = Discovery {
            version,
            ..said(nonce)
        };
        let question = TabMessage {
            from: self.id,
            body: Body::Question(asked),
        };
        let question = encode_tab_message(&question).unwrap();
        self.directory.send(&question, 0).unwrap();
    }

    /// Asks for the leader with `nonce`, and waits for its answer: once it comes, the hub
    /// registered the tab.
    async fn join(&self, nonce: [u8; 16]) {
        self.ask(nonce, TABS_PROTOCOL_VERSION);
        assert_eq!(self.next().await, answer_with(nonce));
    }

    /// The next message that comes through its channel.
    async fn next(&self) -> TabMessage {
        let received = self.own.receive().await;
        decode_tab_message(&received.bytes, received.length).unwrap()
    }

    fn send_with(&mut self, request: Request, beside: u32) -> u64 {
        self.last += 1;
        let command = command_from(self.id, self.last, request);
        self.leader.send(&command, beside).unwrap();
        self.last
    }

    fn send(&mut self, request: Request) -> u64 {
        self.send_with(request, 0)
    }

    /// Keeps the next message of the leader.
    async fn take(&mut self) {
        match self.next().await {
            TabMessage {
                from: LEADING,
                body: Body::Message(Message::Reply(reply)),
            } => self.replies.push(reply),
            TabMessage {
                from: LEADING,
                body: Body::Message(Message::Notice(notice)),
            } => self.notices.push_back(notice),
            message => panic!("{message:?}"),
        }
    }

    async fn reply(&mut self, id: u64) -> Result<Answer, ClientError> {
        loop {
            if let Some(index) = self.replies.iter().position(|reply| reply.id == id) {
                return self.replies.remove(index).result;
            }
            self.take().await;
        }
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

    /// Answers its next request of a token, for `room_id`, with a token of `client_id`.
    async fn give(&mut self, room_id: &RoomId, client_id: &ClientId) {
        let Notice::Token {
            request,
            room_id: asked_for,
            ..
        } = self.notice().await
        else {
            panic!("No request of a token");
        };
        assert_eq!(asked_for, *room_id);
        let given = self.call(Request::Token(request, Some(token(client_id, room_id))));
        assert_eq!(given.await, Ok(Answer::Done));
    }

    /// Calls `request` with what came next to it, `beside`.
    async fn call_with(&mut self, request: Request, beside: u32) -> Result<Answer, ClientError> {
        let id = self.send_with(request, beside);
        self.reply(id).await
    }
}

/// A tab of a test that records what goes through the channels of some names.
struct Recorder {
    _worker: TestTab<u32>,
    channels: Vec<(String, TestChannel<u32>)>,
    /// What came so far, each with the name of its channel, in the order of each sender.
    log: Vec<(String, Vec<u8>)>,
}

impl Recorder {
    fn new(browser: &TestBrowser<u32>, names: &[String]) -> Self {
        let worker = browser.tab();
        let open = |name: &String| (name.clone(), worker.open(name).unwrap());
        let channels = names.iter().map(open).collect();
        Self {
            _worker: worker,
            channels,
            log: Vec::new(),
        }
    }

    /// Takes what came, once all that was sent came.
    async fn take(&mut self, browser: &TestBrowser<u32>) {
        for (name, channel) in &self.channels {
            for (bytes, _) in received(browser, channel).await {
                self.log.push((name.clone(), bytes));
            }
        }
    }

    /// What came through the channel of `name`, read.
    fn of(&self, name: &str) -> Vec<TabMessage> {
        let of = self.log.iter().filter(|(came, _)| came == name);
        let read = |(_, bytes): &(String, Vec<u8>)| decode(bytes).unwrap();
        of.map(read).collect()
    }
}

/// Once all that was sent came, and the tasks that it woke ran a few times: a task of a runtime
/// of one thread that a delivery woke runs before the one that yields. Only to assert that
/// something does not come: a task may still have something to send.
async fn quiet(browser: &TestBrowser<u32>) {
    for _ in 0..3 {
        browser.flush().await;
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
    }
}

/// Whether `room_id` is open in the client of the leader, as a status that its page asks for
/// tells.
async fn is_open(page: &mut TestPage, room_id: &RoomId) -> bool {
    let status = page.call(Request::Room(room_id.clone(), RoomCall::Status));
    status.await.is_ok()
}

/// Once `room_id` has `count` subscriptions in the client of the leader, as the status that its
/// page asks for tells: a subscription that is restored subscribes once its room answered, and
/// after what waited for the room.
async fn watches_in(
    browser: &TestBrowser<u32>,
    page: &mut TestPage,
    room_id: &RoomId,
    count: usize,
) {
    loop {
        let status = page.call(Request::Room(room_id.clone(), RoomCall::Status));
        match status.await {
            Ok(Answer::Status(status)) if status.watches == count => return,
            Ok(Answer::Status(_)) => quiet(browser).await,
            other => panic!("{other:?}"),
        }
    }
}

/// A platform that opens each client once the test lets it, and fails its first `failing` opens.
#[derive(Clone)]
struct Gated {
    platform: TestPlatform,
    gate: Arc<tokio::sync::Semaphore>,
    failing: Arc<Mutex<usize>>,
}

#[async_trait]
impl Platform for Gated {
    async fn open(
        &self,
        config: DispatchConfig,
        tokens: PageTokens,
        cut: Cut,
        granted: Granted,
    ) -> Result<ZemdbClient, ClientError> {
        self.gate.acquire().await.unwrap().forget();
        let fails = {
            let mut failing = self.failing.lock().unwrap();
            let fails = *failing > 0;
            *failing = failing.saturating_sub(1);
            fails
        };
        if fails {
            return Err(ClientError::Config("The open failed".to_string()));
        }
        self.platform.open(config, tokens, cut, granted).await
    }
}

#[test]
fn the_leader_answers_only_with_its_client_open_with_the_nonce_through_the_channel_of_who_asked() {
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, a) = notes().await;
        let dir = tempdir().unwrap();
        let gated = Gated {
            platform: TestPlatform::new(&server.transport(), false),
            gate: Arc::new(tokio::sync::Semaphore::new(0)),
            failing: Arc::new(Mutex::new(1)),
        };
        let names = [
            DIRECTORY.to_string(),
            tab_name(&[2; 16]),
            tab_name(&[3; 16]),
        ];
        let mut recorder = Recorder::new(&browser, &names);
        let (mut page, _hub, _) = lead(&browser, gated.clone()).await;
        let mut asking = TestFollower::new(&browser, 2).await;
        let other = TestFollower::new(&browser, 3).await;
        let version = TABS_PROTOCOL_VERSION;
        // Neither while its client opens nor once its open failed does the leader answer.
        let failing = page.send(open(dir.path()));
        asking.ask([11; 16], version);
        quiet(&browser).await;
        gated.gate.add_permits(1);
        let failed = page.reply(failing).await;
        assert!(matches!(failed, Err(ClientError::Config(_))), "{failed:?}");
        asking.ask([12; 16], version);
        quiet(&browser).await;
        assert_eq!(received(&browser, &asking.own).await, []);

        // Another open while one is in flight, of another person, is refused, and does not change
        // what the leader says.
        let opening = page.send(open(dir.path()));
        let directory = dir.path().to_str().unwrap();
        let of_bob = Request::Open(Box::new(DispatchConfig {
            client: manual("bob"),
            ..DispatchConfig::new("bob", SERVER, directory)
        }));
        let once = Err(ClientError::Config("the client opens once".to_string()));
        assert_eq!(page.call(of_bob).await, once);
        // It announces that its client opened, and answers from then on, with the nonce of each
        // question, through the channel of the tab that asked.
        gated.gate.add_permits(1);
        let opened = page.reply(opening).await;
        assert!(matches!(opened, Ok(Answer::ClientId(_))), "{opened:?}");
        recorder.take(&browser).await;
        let announced = TabMessage {
            from: LEADING,
            body: Body::Announce(said([0; 16])),
        };
        assert_eq!(recorder.of(DIRECTORY).last(), Some(&announced));
        asking.ask([13; 16], version);
        assert_eq!(asking.next().await, answer_with([13; 16]));
        let room = |call| Request::Room(a.clone(), call);
        assert_eq!(asking.call(room(RoomCall::Open)).await, Ok(Answer::Done));
        // Asked again, it answers each, and registers the tab once: with one request of its lock,
        // and with its id in the dispatcher, whose room it closes.
        asking.ask([14; 16], version);
        asking.ask([15; 16], version);
        let mut again = [asking.next().await, asking.next().await];
        again.sort_by_key(|answer| format!("{answer:?}"));
        assert_eq!(again, [answer_with([14; 16]), answer_with([15; 16])]);
        assert_eq!(browser.queued(&tab_name(&asking.id)), 1);
        assert_eq!(asking.call(room(RoomCall::Close)).await, Ok(Answer::Done));
        // A tab of another version gets its answer, of the version of the leader, and is not
        // registered.
        other.ask([16; 16], version + 1);
        assert_eq!(other.next().await, answer_with([16; 16]));
        assert_eq!(browser.queued(&tab_name(&other.id)), 0);

        // Through the channel of the directory, the questions and one announcement; through that
        // of each tab, its answers, and the replies to its commands.
        recorder.take(&browser).await;
        let directory = recorder.of(DIRECTORY);
        let questions = directory.iter().filter(|message| {
            let asked = matches!(&message.body, Body::Question(asked) if asked.nonce[0] > 10);
            asked && [asking.id, other.id].contains(&message.from)
        });
        assert_eq!(questions.count(), 6);
        let announcements = directory.iter().filter(|message| **message == announced);
        assert_eq!((directory.len(), announcements.count()), (7, 1));
        let (mut answers, replies): (Vec<_>, Vec<_>) = recorder
            .of(&tab_name(&asking.id))
            .into_iter()
            .partition(|message| matches!(message.body, Body::Answer(_)));
        answers.sort_by_key(|answer| format!("{answer:?}"));
        let nonces = [[13; 16], [14; 16], [15; 16]];
        assert_eq!(answers, nonces.map(answer_with));
        assert_eq!(replies.len(), 2);
        assert_eq!(recorder.of(&tab_name(&other.id)), [answer_with([16; 16])]);
        // A question of its own tab, it neither answers nor registers.
        let itself = TestFollower::unlocked(&browser, LEADING[0]);
        itself.ask([17; 16], version);
        quiet(&browser).await;
        assert_eq!(received(&browser, &itself.own).await, []);
        assert_eq!(browser.queued(&tab_name(&LEADING)), 0);
    });
}

#[test]
fn a_tab_registered_that_asks_again_gets_each_answer_through_its_channel_and_the_leader_keeps_none()
{
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, _) = notes().await;
        let dir = tempdir().unwrap();
        let platform = TestPlatform::new(&server.transport(), false);
        let (mut page, _hub, _) = lead(&browser, platform).await;
        page.call(open(dir.path())).await.unwrap();
        let asking = TestFollower::new(&browser, 2).await;
        asking.join([2; 16]).await;
        // Registered, it asks 20 times more, as a search does every 2 s with a leader that it
        // cannot follow: each answer comes through its channel, and none is left waiting in
        // another channel of its name, which the leader keeps for it.
        for n in 0..20 {
            asking.ask([n + 30; 16], TABS_PROTOCOL_VERSION);
            assert_eq!(asking.next().await, answer_with([n + 30; 16]));
        }
        quiet(&browser).await;
        let name = tab_name(&asking.id);
        assert_eq!(browser.waiting(&name), 0);
        assert_eq!((browser.channels(&name), browser.queued(&name)), (2, 1));
    });
}

/// The search of `tab`, whose client is of `person` over `server`, in a task of its own: what it
/// found, the search, and the tab.
fn searching(
    tab: In,
    person: &'static str,
    server: &'static str,
) -> tokio::task::JoinHandle<(Result<Found, ClientError>, Search, In)> {
    tokio::spawn(async move {
        let mut search = Search::new(tab.tab, person, server).unwrap();
        let found = search.next(&tab.own, &tab.directory).await;
        (found, search, tab)
    })
}

/// The next question of the tab `from` that comes through `directory`, with when it came since
/// `start`: what comes before it of other tabs, it skips.
async fn question(
    directory: &TestChannel<u32>,
    from: [u8; 16],
    start: tokio::time::Instant,
) -> (Discovery, Duration) {
    loop {
        let received = directory.receive().await;
        let at = start.elapsed();
        match decode_tab_message(&received.bytes, received.length) {
            Ok(TabMessage {
                from: asking,
                body: Body::Question(asked),
            }) if asking == from => return (asked, at),
            Ok(TabMessage { from: other, .. }) if other != from => continue,
            read => panic!("{read:?}"),
        }
    }
}

/// Sends `body` from `from` through `channel`.
fn say(channel: &TestChannel<u32>, from: [u8; 16], body: Body) {
    let message = encode_tab_message(&TabMessage { from, body }).unwrap();
    channel.send(&message, 0).unwrap();
}

#[test]
fn a_search_asks_with_its_backoff_or_at_once_with_an_announcement_and_follows_only_its_nonce() {
    with_each_seed(true, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        // The test is the leader.
        let leader = enter(&browser, LEADING[0]).await;
        let start = tokio::time::Instant::now();
        let search = searching(enter(&browser, 2).await, PERSON, SERVER);
        // At once, and then after 100 ms, twice as long each time, up to 2 s, with one nonce.
        let mut asked = Vec::new();
        for _ in 0..8 {
            asked.push(question(&leader.directory, [2; 16], start).await);
        }
        let nonce = asked[0].0.nonce;
        let at = asked.iter().map(|(asked, at)| {
            assert_eq!(*asked, said(nonce));
            at.as_millis()
        });
        let at = at.collect::<Vec<_>>();
        assert_eq!(at, [0, 100, 300, 700, 1500, 3100, 5100, 7100]);
        // An answer with another nonce, or through the channel of the directory, and an
        // announcement, are not followed; the announcement makes it ask at once.
        let to_tab = leader.worker.open(&tab_name(&[2; 16])).unwrap();
        say(&to_tab, [7; 16], Body::Answer(said([9; 16])));
        say(&leader.directory, [8; 16], Body::Answer(said(nonce)));
        tokio::time::sleep(Duration::from_millis(500)).await;
        say(&leader.directory, [6; 16], Body::Announce(said([0; 16])));
        let (again, at) = question(&leader.directory, [2; 16], start).await;
        assert_eq!((again.nonce, at.as_millis()), (nonce, 7600));
        let (_, at) = question(&leader.directory, [2; 16], start).await;
        assert_eq!(at.as_millis(), 9600);
        assert!(!search.is_finished());
        // The answer with its nonce, through the channel of the tab, is followed.
        say(&to_tab, LEADING, Body::Answer(said(nonce)));
        let (found, _, tab) = search.await.unwrap();
        assert_eq!(found, Ok(Found::Leader(LEADING)));
        // Another search of the tab asks with a nonce of its own, and does not follow an answer
        // to the first one.
        let start = tokio::time::Instant::now();
        let search = searching(tab, PERSON, SERVER);
        let (asked, _) = question(&leader.directory, [2; 16], start).await;
        assert_ne!(asked.nonce, nonce);
        say(&to_tab, LEADING, Body::Answer(said(nonce)));
        let (again, at) = question(&leader.directory, [2; 16], start).await;
        assert_eq!((again.nonce, at.as_millis()), (asked.nonce, 100));
        assert!(!search.is_finished());
        search.abort();
    });
}

#[test]
fn a_tab_that_enters_after_the_announcement_finds_the_leader_also_with_another_asking_at_once() {
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, _) = notes().await;
        let dir = tempdir().unwrap();
        let platform = TestPlatform::new(&server.transport(), false);
        let (mut page, _hub, _) = lead(&browser, platform).await;
        page.call(open(dir.path())).await.unwrap();
        let searches = [
            searching(enter(&browser, 2).await, PERSON, SERVER),
            searching(enter(&browser, 3).await, PERSON, SERVER),
        ];
        for search in searches {
            let (found, _, tab) = search.await.unwrap();
            assert_eq!(found, Ok(Found::Leader(LEADING)));
            // It registered each, once.
            assert_eq!(browser.queued(&tab_name(&tab.tab)), 1);
        }
    });
}

#[test]
fn a_search_finds_a_leader_that_opens_meanwhile_at_once_by_its_announcement() {
    with_each_seed(true, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, _) = notes().await;
        let dir = tempdir().unwrap();
        let gated = Gated {
            platform: TestPlatform::new(&server.transport(), false),
            gate: Arc::new(tokio::sync::Semaphore::new(0)),
            failing: Arc::new(Mutex::new(0)),
        };
        let (mut page, _hub, _) = lead(&browser, gated.clone()).await;
        let opening = page.send(open(dir.path()));
        // A tab searches while the client of the leader opens: it asks at once, and after 100,
        // 300 and 700 ms, with no answer.
        let watching = browser.tab().open(DIRECTORY).unwrap();
        let tab = enter(&browser, 2).await;
        let start = tokio::time::Instant::now();
        let search = searching(tab, PERSON, SERVER);
        for _ in 0..4 {
            question(&watching, [2; 16], start).await;
        }
        // The client opens: the leader announces it, and the search asks at once and follows its
        // answer, before its next question, at 1500 ms.
        gated.gate.add_permits(1);
        let opened = page.reply(opening).await;
        assert!(matches!(opened, Ok(Answer::ClientId(_))), "{opened:?}");
        let (found, _, _) = search.await.unwrap();
        assert_eq!(found, Ok(Found::Leader(LEADING)));
        assert!(
            start.elapsed() < Duration::from_millis(1500),
            "{:?}",
            start.elapsed()
        );
    });
}

#[test]
fn a_tab_sends_nothing_but_its_question_to_a_leader_of_another_version_person_or_server() {
    with_each_seed(true, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let leader = enter(&browser, LEADING[0]).await;
        let other = |version, person: &str, server: &str| Discovery {
            version,
            person: person.to_string(),
            server: server.to_string(),
            ..said([0; 16])
        };
        let cases = [
            (2, other(1, PERSON, SERVER), "version 1"),
            (3, other(2, "bob", SERVER), "person bob"),
            (4, other(2, PERSON, "http://z"), "server http://z"),
        ];
        let names = cases.iter().map(|(n, ..)| tab_name(&[*n; 16]));
        let names = names.chain([DIRECTORY.to_string(), tab_name(&LEADING)]);
        let mut recorder = Recorder::new(&browser, &names.collect::<Vec<_>>());
        for (n, answered, why) in cases.clone() {
            let start = tokio::time::Instant::now();
            let search = searching(enter(&browser, n).await, PERSON, SERVER);
            let (asked, _) = question(&leader.directory, [n; 16], start).await;
            let to_tab = leader.worker.open(&tab_name(&[n; 16])).unwrap();
            let answered = Discovery {
                nonce: asked.nonce,
                ..answered
            };
            say(&to_tab, LEADING, Body::Answer(answered.clone()));
            let (found, mut search, tab) = search.await.unwrap();
            let Ok(Found::Incompatible {
                leader: from,
                why: told,
            }) = found
            else {
                panic!("{found:?}");
            };
            assert_eq!(from, LEADING);
            assert!(told.contains(why), "{told}");
            // It goes on asking, with its backoff, and finds it incompatible again.
            say(&to_tab, LEADING, Body::Answer(answered));
            let found = search.next(&tab.own, &tab.directory).await;
            assert!(matches!(found, Ok(Found::Incompatible { .. })), "{found:?}");
            let next = search.next(&tab.own, &tab.directory);
            let asking = tokio::time::timeout(Duration::from_secs(5), next).await;
            assert!(asking.is_err(), "{asking:?}");
        }
        // What each tab sent: its questions, through the channel of the directory.
        recorder.take(&browser).await;
        for (name, bytes) in &recorder.log {
            let message = decode(bytes).unwrap();
            if message.from != LEADING {
                assert_eq!(name, DIRECTORY);
                assert!(matches!(message.body, Body::Question(_)), "{message:?}");
            }
        }
        let questions = recorder.of(DIRECTORY);
        for (n, ..) in cases {
            let of = questions.iter().filter(|message| message.from == [n; 16]);
            assert!(of.count() >= 4);
        }
    });
}

/// A server with the rooms `room-a` and `room-c` of [`notes_schema`].
async fn two_rooms() -> (TestServer, RoomId, RoomId) {
    let server = TestServer::new();
    let a = server.create_room_with("room-a", "notes", notes_schema());
    let c = server.create_room_with("room-c", "notes", notes_schema());
    let (a, c) = (a.await, c.await);
    (server, a, c)
}

#[test]
fn the_hub_ignores_the_commands_of_a_tab_not_registered_or_gone_and_its_left_comes_with_its_lock() {
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, a, c) = two_rooms().await;
        let dir = tempdir().unwrap();
        let platform = TestPlatform::new(&server.transport(), true);
        let (mut page, _hub, _) = lead(&browser, platform.clone()).await;
        page.call(open(dir.path())).await.unwrap();
        let client_id = platform.opened().client_id();
        let mut gone = TestFollower::new(&browser, 2).await;
        let mut staying = TestFollower::new(&browser, 3).await;
        gone.join([2; 16]).await;
        staying.join([3; 16]).await;
        // The tab that goes holds A alone, with a subscription, and opens C, whose request of a
        // token it does not answer.
        let room = |room_id: &RoomId, call| Request::Room(room_id.clone(), call);
        let opening = gone.send(room(&a, RoomCall::Open));
        gone.give(&a, &client_id).await;
        assert_eq!(gone.reply(opening).await, Ok(Answer::Done));
        let watch = Request::Watch(notes_of(&a), Watch::Row(key(1, "bob").into()));
        let watched = gone.call(watch).await;
        assert!(
            matches!(watched, Ok(Answer::Subscription(_))),
            "{watched:?}"
        );
        assert!(matches!(gone.notice().await, Notice::Value { .. }));
        gone.send(room(&c, RoomCall::Open));
        assert!(matches!(gone.notice().await, Notice::Token { .. }));
        assert!(is_open(&mut page, &a).await);
        // Its Worker ends: once its lock comes, its `Left` closes A, and lets its request of a
        // token go, so that C does not wait for it.
        gone.worker.end();
        while is_open(&mut page, &a).await {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // A tab that asks without the lock of its tab: once its lock comes, it is gone too.
        let unlocked = TestFollower::unlocked(&browser, 4);
        unlocked.join([4; 16]).await;
        browser.flush().await;

        // Through one channel, in this order: commands of a tab never registered, of the one
        // that went, and of the one without its lock, which open C; and then of the tab that
        // stays, which opens C and closes it. Only these run: C closes.
        for from in [[5; 16], gone.id, unlocked.id] {
            let command = command_from(from, 1, room(&c, RoomCall::Open));
            staying.leader.send(&command, 0).unwrap();
        }
        let opening = staying.send(room(&c, RoomCall::Open));
        staying.give(&c, &client_id).await;
        assert_eq!(staying.reply(opening).await, Ok(Answer::Done));
        assert_eq!(
            staying.call(room(&c, RoomCall::Close)).await,
            Ok(Answer::Done)
        );
        assert!(!is_open(&mut page, &c).await);
        quiet(&browser).await;
        assert_eq!(received(&browser, &unlocked.own).await, []);
    });
}

/// A `CryptoEngine` whose ciphertext is each byte of the plaintext plus one, in every room.
struct Shifted;

#[async_trait]
impl CryptoEngine for Shifted {
    async fn encrypt(
        &self,
        _: &RoomId,
        _: &[u8],
        plaintext: &[u8],
    ) -> Result<Vec<u8>, CryptoError> {
        Ok(plaintext.iter().map(|byte| byte.wrapping_add(1)).collect())
    }

    async fn decrypt(&self, _: &RoomId, _: &[u8], sealed: &[u8]) -> Result<Vec<u8>, CryptoError> {
        Ok(sealed.iter().map(|byte| byte.wrapping_sub(1)).collect())
    }
}

/// Table `secrets`, keyed by an int `number`, with an encrypted string `text`.
fn secrets_schema() -> Schema {
    let secrets = TableSchema::builder("secrets")
        .primary_key("number", DataType::Int)
        .encrypted_column("text", DataType::String);
    Schema::builder().table(secrets).build()
}

fn secrets_of(room_id: &RoomId) -> Table {
    Table {
        room_id: room_id.clone(),
        name: "secrets".to_string(),
    }
}

/// A `CryptoEngine` with the keys of the engine of a Worker of the tests: its ciphertext is the
/// key of the room as it is when it encrypts, and then the plaintext, and it decrypts only with
/// that key. It keeps the key of each encryption, in their order.
#[derive(Clone, Default)]
struct Keyed {
    keys: Arc<TestKeys>,
    used: Arc<Mutex<Vec<u32>>>,
}

#[async_trait]
impl CryptoEngine for Keyed {
    async fn encrypt(
        &self,
        room_id: &RoomId,
        _: &[u8],
        plaintext: &[u8],
    ) -> Result<Vec<u8>, CryptoError> {
        let no_key = || CryptoError::Encryption("No key".to_string());
        let key = self.keys.of(room_id).ok_or_else(no_key)?;
        self.used.lock().unwrap().push(key);
        Ok([&key.to_le_bytes()[..], plaintext].concat())
    }

    async fn decrypt(
        &self,
        room_id: &RoomId,
        _: &[u8],
        sealed: &[u8],
    ) -> Result<Vec<u8>, CryptoError> {
        let key = self.keys.of(room_id).map(u32::to_le_bytes);
        match (key, sealed.split_at_checked(4)) {
            (Some(key), Some((of, plaintext))) if of == key => Ok(plaintext.to_vec()),
            _ => Err(CryptoError::Decryption("Not of its key".to_string())),
        }
    }
}

#[test]
fn each_reply_and_notice_goes_through_the_channel_of_its_tab_in_its_order_and_none_through_that_of_the_directory(
) {
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let server = TestServer::new();
        let s = server.create_room_with("room-s", "secrets", secrets_schema());
        let s = s.await;
        let dir = tempdir().unwrap();
        let platform = TestPlatform::new(&server.transport(), false).encrypting(Shifted);
        let (reading, other) = ([2; 16], [3; 16]);
        let names = [
            DIRECTORY.to_string(),
            tab_name(&LEADING),
            tab_name(&reading),
            tab_name(&other),
        ];
        let mut recorder = Recorder::new(&browser, &names);
        let (mut page, _hub, _) = lead(&browser, platform).await;
        page.call(open(dir.path())).await.unwrap();
        let mut reading = TestFollower::new(&browser, reading[0]).await;
        let mut other = TestFollower::new(&browser, other[0]).await;
        reading.join([2; 16]).await;
        other.join([3; 16]).await;
        // The page of the leader writes a secret in S, which both tabs open.
        let room = |call| Request::Room(s.clone(), call);
        let secrets = || Table {
            room_id: s.clone(),
            name: "secrets".to_string(),
        };
        const SECRET: &str = "the plaintext of an encrypted column";
        let row = Row::new().with("number", 1).with("text", SECRET);
        assert_eq!(page.call(room(RoomCall::Open)).await, Ok(Answer::Done));
        let written = page.call(Request::Table(
            secrets(),
            TableCall::Insert(row.clone().into()),
        ));
        assert!(written.await.is_ok());
        for tab in [&mut reading, &mut other] {
            assert_eq!(tab.call(room(RoomCall::Open)).await, Ok(Answer::Done));
        }
        // Commands that the dispatcher answers as it takes them, from both tabs at once: each
        // tab gets its replies in their order.
        let mode = || room(RoomCall::SetFreshness(Freshness::Manual));
        let ids = (0..20).map(|_| [reading.send(mode()), other.send(mode())]);
        let ids = ids.collect::<Vec<_>>();
        for (index, tab) in [&reading, &other].into_iter().enumerate() {
            for id in ids.iter().map(|ids| ids[index]) {
                assert!(is_reply(&tab.next().await, id, &Ok(Answer::Done)));
            }
        }
        // One tab reads the secret, and watches it.
        let key = Key::new().with("number", 1);
        let read = reading.call(Request::Table(
            secrets(),
            TableCall::Get(key.clone().into()),
        ));
        assert_eq!(read.await, Ok(Answer::Row(Some(row.clone()))));
        let watch = Request::Watch(secrets(), Watch::Row(key.into()));
        let Ok(Answer::Subscription(subscription)) = reading.call(watch).await else {
            panic!("No subscription");
        };
        let Notice::Value {
            subscription: of,
            value,
            ..
        } = reading.notice().await
        else {
            panic!("No value");
        };
        assert_eq!((of, value), (subscription, Ok(Answer::Row(Some(row)))));
        let client_id = other.call(Request::ClientId).await;
        assert!(
            matches!(client_id, Ok(Answer::ClientId(_))),
            "{client_id:?}"
        );

        // The plaintext went only through the channel of the tab that read it, and nothing of
        // the dispatcher through that of the directory.
        recorder.take(&browser).await;
        let with_secret =
            |bytes: &Vec<u8>| bytes.windows(SECRET.len()).any(|w| w == SECRET.as_bytes());
        let secret = recorder.log.iter().filter(|(_, bytes)| with_secret(bytes));
        let through = secret.map(|(name, _)| name.as_str()).collect::<Vec<_>>();
        let of_reading = tab_name(&reading.id);
        assert_eq!(through, [of_reading.as_str(); 2]);
        for message in recorder.of(DIRECTORY) {
            let discovery = matches!(message.body, Body::Question(_) | Body::Announce(_));
            assert!(discovery, "{message:?}");
        }
        let replies = recorder.of(&tab_name(&other.id));
        assert_eq!(replies.len(), 1 + 1 + 20 + 1);
    });
}

/// A transport whose commits fail, once the server took them: a write that runs retries.
fn failing_commits(transport: &TestTransport) {
    transport.answer(|message| {
        let commit = message.kind() == ClientMessageKind::Commit;
        commit.then(|| Err(TransportError("The network is down".to_string())))
    });
}

#[test]
fn a_farewell_to_a_busy_leader_cuts_its_write_and_its_reply_comes_after_those_of_what_ended() {
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, a) = notes().await;
        let dir = tempdir().unwrap();
        let transport = server.transport();
        let platform = TestPlatform::new(&transport, false);
        let (mut page, _hub, _) = lead(&browser, platform).await;
        page.call(open(dir.path())).await.unwrap();
        let mut leaving = TestFollower::new(&browser, 2).await;
        leaving.join([2; 16]).await;
        let room = |call| Request::Room(a.clone(), call);
        assert_eq!(leaving.call(room(RoomCall::Open)).await, Ok(Answer::Done));
        // A change of mode, which the dispatcher answers as it takes it; a write, whose commit
        // has no reply yet, and fails, so that a write that still ran would send it again; and
        // the farewell.
        failing_commits(&transport);
        let mut held = transport.hold_next_reply(ClientMessageKind::Commit);
        let mode = leaving.send(room(RoomCall::SetFreshness(Freshness::Manual)));
        let insert = TableCall::Insert(new_note(2, "World").into());
        let writing = leaving.send(Request::Table(notes_of(&a), insert));
        held.replied().await;
        let farewell = leaving.send(Request::Left);
        // Its reply comes after that of the mode, and the write, cut, gets none.
        assert!(is_reply(&leaving.next().await, mode, &Ok(Answer::Done)));
        assert!(is_reply(&leaving.next().await, farewell, &Ok(Answer::Done)));
        // And the hub took its request of the lock of the tab out of the queue: no second
        // `Left` comes once the tab lets go of it.
        assert_eq!(browser.queued(&tab_name(&leaving.id)), 0);
        // The reply of its commit comes now, to nothing: what waited for it was cut.
        drop(held);
        transport.settled().await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        transport.settled().await;
        assert_eq!(commits(&transport).len(), 1);
        drop(leaving.held.take());
        quiet(&browser).await;
        assert_eq!(received(&browser, &leaving.own).await, []);
        // Its `Left` closed A.
        assert!(!is_open(&mut page, &a).await);
        let _ = writing;
    });
}

#[test]
fn a_farewell_after_a_discard_that_began_waits_for_it_and_the_hub_serves_another_tab_meanwhile() {
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, a) = notes().await;
        let dir = tempdir().unwrap();
        let transport = server.transport();
        let platform = TestPlatform::new(&transport, false);
        let (mut page, _hub, keys) = lead(&browser, platform.clone()).await;
        page.call(open(dir.path())).await.unwrap();
        let mut leaving = TestFollower::new(&browser, 2).await;
        let mut holding = TestFollower::new(&browser, 3).await;
        let mut third = TestFollower::new(&browser, 4).await;
        for tab in [&leaving, &holding, &third] {
            tab.join(tab.id).await;
        }
        let room = |call| Request::Room(a.clone(), call);
        for tab in [&mut leaving, &mut holding] {
            assert_eq!(tab.call(room(RoomCall::Open)).await, Ok(Answer::Done));
        }
        // A write, so that the worker of A acknowledges its head as it stops; then the discard,
        // which waits in the stop of the worker for its last acknowledgement, held, and the
        // farewell.
        let insert = Request::Table(notes_of(&a), TableCall::Insert(new_note(2, "World").into()));
        assert_eq!(leaving.call(insert).await, Ok(Answer::Key(key(2, "ana"))));
        let mut held = transport.hold_next_reply(ClientMessageKind::Ack);
        let discarding = leaving.send(room(RoomCall::Discard));
        held.replied().await;
        let farewell = leaving.send(Request::Left);
        // What it sends after its farewell, the hub ignores: its key does not reach the engine,
        // and neither the key nor an open gets a reply.
        leaving.send_with(Request::Key(a.clone()), 5);
        leaving.send(open(dir.path()));
        // Meanwhile the hub serves another tab, and the farewell waits for the discard.
        let client_id = Ok(Answer::ClientId(platform.opened().client_id()));
        assert_eq!(third.call(Request::ClientId).await, client_id);
        quiet(&browser).await;
        assert_eq!(received(&browser, &leaving.own).await, []);
        held.release();
        assert!(is_reply(
            &leaving.next().await,
            discarding,
            &Ok(Answer::Done)
        ));
        assert!(is_reply(&leaving.next().await, farewell, &Ok(Answer::Done)));
        // The other tab gets `Released`, and A is not left open without its worker.
        let released = holding.notice().await;
        let is_released = matches!(&released, Notice::Released { room_id, .. } if *room_id == a);
        assert!(is_released, "{released:?}");
        assert!(!is_open(&mut page, &a).await);
        let closed = holding.call(room(RoomCall::Close)).await;
        assert_eq!(closed, Err(ClientError::RoomClosed(a.clone())));
        assert_eq!(keys.of(&a), None);
    });
}

#[test]
fn a_hub_dropped_without_a_shutdown_cuts_the_commands_of_the_others_before_it_lets_go_of_its_tab() {
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, a) = notes().await;
        let dir = tempdir().unwrap();
        let transport = server.transport();
        let platform = TestPlatform::new(&transport, false);
        let (mut page, hub, _) = lead(&browser, platform).await;
        page.call(open(dir.path())).await.unwrap();
        let mut following = TestFollower::new(&browser, 2).await;
        following.join([2; 16]).await;
        let opening = Request::Room(a.clone(), RoomCall::Open);
        assert_eq!(following.call(opening).await, Ok(Answer::Done));
        // A write of the follower, whose commit has no reply yet, and fails, so that a write that
        // still ran would send it again.
        failing_commits(&transport);
        let mut held = transport.hold_next_reply(ClientMessageKind::Commit);
        let insert = TableCall::Insert(new_note(2, "World").into());
        following.send(Request::Table(notes_of(&a), insert));
        held.replied().await;
        // The hub goes, as the Worker that holds it ends: once the lock of the tab of the leader
        // comes, the write was cut, and the reply of its commit comes to nothing.
        let leading = tab_name(&LEADING);
        let gone = following.worker.shared(&leading);
        drop(hub.lock().unwrap().take());
        gone.await.unwrap();
        drop(held);
        transport.settled().await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        transport.settled().await;
        assert_eq!(commits(&transport).len(), 1);
    });
}

/// Whether the directory `dir` is held by a client: another one does not open over it.
async fn is_held(dir: &Path) -> bool {
    let opened = ZemdbClient::open(
        manual(PERSON),
        MemoryStorageEngine::default(),
        FileMetadata::new(dir),
        TestServer::new().transport(),
        TestTokens::new(),
        None,
    );
    match opened.await {
        Err(ClientError::InUse(_)) => true,
        Ok(client) => {
            client.shutdown().await.unwrap();
            false
        }
        Err(err) => panic!("{err:?}"),
    }
}

/// Answers the next request of a token of `page`, for `room_id`, with `token`.
async fn give(page: &mut TestPage, room_id: &RoomId, token: String) {
    let Notice::Token {
        request,
        room_id: asked_for,
        ..
    } = page.notice().await
    else {
        panic!("No request of a token");
    };
    assert_eq!(asked_for, *room_id);
    let given = page.call(Request::Token(request, Some(token))).await;
    assert_eq!(given, Ok(Answer::Done));
}

#[test]
fn the_shutdown_of_the_leader_cuts_the_others_lets_go_of_its_tab_and_then_closes_with_threads() {
    let threads = Runtime::Threads(4);
    with_each_seed_on(PER_SEED, threads, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, a, c) = two_rooms().await;
        let dir = tempdir().unwrap();
        let transport = server.transport();
        let platform = TestPlatform::new(&transport, true);
        let (mut page, _hub, _) = lead(&browser, platform.clone()).await;
        page.call(open(dir.path())).await.unwrap();
        let client_id = platform.opened().client_id();
        let room = |call| Request::Room(a.clone(), call);
        // The page opens A, writes in it, so that its worker acknowledges its head as it stops,
        // and watches a row.
        let opening = page.send(room(RoomCall::Open));
        give(&mut page, &a, token(&client_id, &a)).await;
        assert_eq!(page.reply(opening).await, Ok(Answer::Done));
        let insert = Request::Table(notes_of(&a), TableCall::Insert(new_note(2, "World").into()));
        assert_eq!(page.call(insert).await, Ok(Answer::Key(key(2, "ana"))));
        let watch = Request::Watch(notes_of(&a), Watch::Row(key(2, "ana").into()));
        let Ok(Answer::Subscription(watching)) = page.call(watch).await else {
            panic!("No subscription");
        };
        assert!(matches!(page.notice().await, Notice::Value { .. }));
        assert_eq!(
            page.call(Request::Confirm(watching)).await,
            Ok(Answer::Done)
        );

        // A follower opens A with a token that expired, which becomes the token of A, and
        // watches a row.
        let mut following = TestFollower::new(&browser, 2).await;
        following.join([2; 16]).await;
        let opening = following.send(room(RoomCall::Open));
        let Notice::Token { request, .. } = following.notice().await else {
            panic!("No request of a token");
        };
        let expired = generate_client_token(&client_id, &a, Duration::ZERO, AUTH_SECRET);
        let given = following.call(Request::Token(request, Some(expired)));
        assert_eq!(given.await, Ok(Answer::Done));
        assert_eq!(following.reply(opening).await, Ok(Answer::Done));
        let watch = Request::Watch(notes_of(&a), Watch::Row(key(9, "ana").into()));
        let Ok(Answer::Subscription(of_following)) = following.call(watch).await else {
            panic!("No subscription");
        };
        assert!(matches!(following.notice().await, Notice::Value { .. }));
        let confirm = Request::Confirm(of_following);
        assert_eq!(following.call(confirm).await, Ok(Answer::Done));
        // Its write: its commit is refused for that token, with the refusal held, so that a
        // write that still ran would ask for another token.
        let mut refused = transport.hold_next_reply(ClientMessageKind::Commit);
        let insert = TableCall::Insert(new_note(3, "Late").into());
        following.send(Request::Table(notes_of(&a), insert));
        refused.replied().await;
        let (late, _) = *commits(&transport).last().unwrap();
        // The page opens A again with a token that did not expire, so that the client closes it
        // without asking for one.
        let opening = page.send(room(RoomCall::Open));
        give(&mut page, &a, token(&client_id, &a)).await;
        assert_eq!(page.reply(opening).await, Ok(Answer::Done));
        quiet(&browser).await;
        assert_eq!(received(&browser, &following.own).await, []);
        // The page opens C, and the test holds its request of a token, so that an open of C of
        // the follower waits for its turn: once the reply to the command after it comes, the hub
        // dispatched it.
        let opening_c = page.send(Request::Room(c.clone(), RoomCall::Open));
        let Notice::Token {
            request: of_c,
            room_id: asked_for,
            ..
        } = page.notice().await
        else {
            panic!("No request of a token");
        };
        assert_eq!(asked_for, c);
        following.send(Request::Room(c.clone(), RoomCall::Open));
        let asked = following.call(Request::ClientId).await;
        assert!(matches!(asked, Ok(Answer::ClientId(_))), "{asked:?}");

        // The shutdown, with the last acknowledgement of A held, so that the client closes once
        // the test lets it; and the follower asks for the lock of the tab of the leader.
        let mut acknowledged = transport.hold_next_reply(ClientMessageKind::Ack);
        let leading = tab_name(&LEADING);
        let mut gone = Box::pin(following.worker.shared(&leading));
        assert!(ready(&mut gone).is_none());
        let shutdown = page.send(Request::Shutdown);
        // Once it comes, the leader still holds the directory, and the write of the follower
        // was cut: the refusal that comes now asks for no token.
        gone.await.unwrap();
        assert!(is_held(dir.path()).await);
        // The page gives no token for C, so its open fails: the open of the follower, cut, does
        // not run after it, which would ask for a token again, for which the shutdown would wait.
        let given = page.call(Request::Token(of_c, None)).await;
        assert_eq!(given, Ok(Answer::Done));
        let failed = page.reply(opening_c).await;
        assert!(failed.is_err(), "{failed:?}");
        drop(refused);
        acknowledged.replied().await;
        transport.settled().await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        acknowledged.release();
        assert_eq!(page.reply(shutdown).await, Ok(Answer::Done));
        let ended = Notice::Ended {
            tab: TAB,
            subscription: watching,
        };
        assert_eq!(page.notice().await, ended);
        page.came();
        assert!(page.notices.is_empty(), "{:?}", page.notices);
        assert!(!is_held(dir.path()).await);
        // Nothing came to the follower since the shutdown, nor did its write go out again.
        quiet(&browser).await;
        assert_eq!(received(&browser, &following.own).await, []);
        let attempts = commits(&transport)
            .into_iter()
            .filter(|(id, _)| *id == late);
        assert_eq!(attempts.count(), 1);
    });
}

/// What [`Blocking`] blocks: once its next encryption blocks, it tells the test, which lets it go.
type Blocked = (
    tokio::sync::oneshot::Sender<()>,
    std::sync::mpsc::Receiver<()>,
);

/// A `CryptoEngine` as [`Shifted`], whose next encryption, once the test arms it, blocks its thread
/// until the test lets it go, as a long computation does: a cut does not end a task while it is
/// polled. On a runtime of several threads, the others go on.
#[derive(Clone, Default)]
struct Blocking {
    armed: Arc<Mutex<Option<Blocked>>>,
}

impl Blocking {
    /// Blocks the next encryption: what tells once it blocks, and what lets it go.
    fn arm(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        let (reached, blocked) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        *self.armed.lock().unwrap() = Some((reached, released));
        (blocked, release)
    }
}

#[async_trait]
impl CryptoEngine for Blocking {
    async fn encrypt(
        &self,
        room_id: &RoomId,
        aad: &[u8],
        plaintext: &[u8],
    ) -> Result<Vec<u8>, CryptoError> {
        let armed = self.armed.lock().unwrap().take();
        if let Some((reached, released)) = armed {
            tokio::task::block_in_place(|| {
                let _ = reached.send(());
                let _ = released.recv();
            });
        }
        Shifted.encrypt(room_id, aad, plaintext).await
    }

    async fn decrypt(
        &self,
        room_id: &RoomId,
        aad: &[u8],
        sealed: &[u8],
    ) -> Result<Vec<u8>, CryptoError> {
        Shifted.decrypt(room_id, aad, sealed).await
    }
}

#[test]
fn the_shutdown_of_the_leader_closes_its_client_only_once_the_commands_of_the_others_ended() {
    let threads = Runtime::Threads(4);
    with_each_seed_on(PER_SEED, threads, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let server = TestServer::new();
        let s = server.create_room_with("room-s", "secrets", secrets_schema());
        let s = s.await;
        let dir = tempdir().unwrap();
        let transport = server.transport();
        let blocking = Blocking::default();
        let platform = TestPlatform::new(&transport, false).encrypting(blocking.clone());
        let (mut page, _hub, _) = lead(&browser, platform).await;
        page.call(open(dir.path())).await.unwrap();
        let mut following = TestFollower::new(&browser, 2).await;
        following.join([2; 16]).await;
        // The page opens S and writes in it, so that its worker acknowledges its head as it
        // stops; and the follower opens it too.
        let room = |call| Request::Room(s.clone(), call);
        let secrets = Table {
            room_id: s.clone(),
            name: "secrets".to_string(),
        };
        let row = |number: i64| Row::new().with("number", number).with("text", "a secret");
        let insert =
            |number| Request::Table(secrets.clone(), TableCall::Insert(row(number).into()));
        assert_eq!(page.call(room(RoomCall::Open)).await, Ok(Answer::Done));
        assert!(page.call(insert(1)).await.is_ok());
        assert_eq!(following.call(room(RoomCall::Open)).await, Ok(Answer::Done));
        // A write of the follower, whose encryption blocks its thread; and the shutdown, with the
        // last acknowledgement of S held, while the follower asks for the lock of the tab of the
        // leader.
        let (blocked, release) = blocking.arm();
        following.send(insert(2));
        blocked.await.unwrap();
        let mut acknowledged = transport.hold_next_reply(ClientMessageKind::Ack);
        let leading = tab_name(&LEADING);
        let mut gone = Box::pin(following.worker.shared(&leading));
        assert!(ready(&mut gone).is_none());
        let shutdown = page.send(Request::Shutdown);
        // While the write is polled, its cut does not end: the leader lets go of its tab no
        // sooner, nor starts to close its client.
        let closing = tokio::time::timeout(Duration::from_millis(100), acknowledged.replied());
        assert!(closing.await.is_err());
        assert!(ready(&mut gone).is_none());
        // Once the write goes on, the tab of the leader goes, and then the client closes, which
        // lets go of the directory last.
        release.send(()).unwrap();
        gone.await.unwrap();
        acknowledged.replied().await;
        assert!(is_held(dir.path()).await);
        acknowledged.release();
        assert_eq!(page.reply(shutdown).await, Ok(Answer::Done));
        assert!(!is_held(dir.path()).await);
        // And it keeps nothing of the other tab: neither its channel nor a request of its lock;
        // nor its own channels, which nothing reads any more.
        let of_following = tab_name(&following.id);
        assert_eq!(browser.channels(&of_following), 1);
        assert_eq!(browser.queued(&of_following), 0);
        let open = (browser.channels(&leading), browser.channels(DIRECTORY));
        assert_eq!(open, (1, 1));
    });
}

#[test]
fn a_hub_dropped_lets_go_of_its_tab_only_once_the_commands_of_the_others_ended_with_threads() {
    let threads = Runtime::Threads(4);
    with_each_seed_on(PER_SEED, threads, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let server = TestServer::new();
        let s = server.create_room_with("room-s", "secrets", secrets_schema());
        let s = s.await;
        let dir = tempdir().unwrap();
        let transport = server.transport();
        let blocking = Blocking::default();
        let platform = TestPlatform::new(&transport, false).encrypting(blocking.clone());
        let (mut page, hub, _) = lead(&browser, platform).await;
        page.call(open(dir.path())).await.unwrap();
        let mut following = TestFollower::new(&browser, 2).await;
        following.join([2; 16]).await;
        let opening = Request::Room(s.clone(), RoomCall::Open);
        assert_eq!(following.call(opening).await, Ok(Answer::Done));
        // A write of the follower, whose encryption blocks its thread; and the hub goes, as the
        // Worker that holds it ends, while the follower asks for the lock of the tab of the leader.
        let (blocked, release) = blocking.arm();
        let secrets = Table {
            room_id: s.clone(),
            name: "secrets".to_string(),
        };
        let row = Row::new().with("number", 2).with("text", "a secret");
        following.send(Request::Table(secrets, TableCall::Insert(row.into())));
        blocked.await.unwrap();
        let leading = tab_name(&LEADING);
        let mut gone = Box::pin(following.worker.shared(&leading));
        assert!(ready(&mut gone).is_none());
        drop(hub.lock().unwrap().take());
        // While the write is polled, its cut does not end: the lock of the tab of the leader does
        // not come; once the write goes on, it comes.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let early = ready(&mut gone).is_some();
        release.send(()).unwrap();
        assert!(
            !early,
            "the lock came while the write of the other tab was polled"
        );
        gone.await.unwrap();
    });
}

#[test]
fn a_command_of_a_follower_that_does_not_decode_gets_config_with_its_id_and_its_keys_go_to_the_engine(
) {
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, a) = notes().await;
        let dir = tempdir().unwrap();
        let platform = TestPlatform::new(&server.transport(), false);
        let (mut page, _hub, keys) = lead(&browser, platform).await;
        page.call(open(dir.path())).await.unwrap();
        let mut following = TestFollower::new(&browser, 2).await;
        following.join([2; 16]).await;
        // A write cut short by a byte: `Config`, with its id, as the entry point of a Worker
        // gives it; one cut in its id is ignored; and then a command that runs.
        let insert = Request::Table(notes_of(&a), TableCall::Insert(new_note(2, "World").into()));
        let insert = command_from(following.id, 7, insert);
        following
            .leader
            .send(&insert[..insert.len() - 1], 0)
            .unwrap();
        following.leader.send(&insert[..38], 0).unwrap();
        let asking = following.send(Request::ClientId);
        let TabMessage {
            body: Body::Message(Message::Reply(reply)),
            ..
        } = following.next().await
        else {
            panic!("No reply");
        };
        let Err(ClientError::Config(why)) = reply.result else {
            panic!("{reply:?}");
        };
        assert_eq!(reply.id, 7);
        assert!(why.starts_with("The command does not decode: "), "{why}");
        let replied = following.next().await;
        let client_id = Ok(Answer::ClientId(client_id_of(&mut page).await));
        assert!(is_reply(&replied, asking, &client_id), "{replied:?}");
        // Its keys go to the engine of the Worker of the leader, with what came next to them.
        let key_of = || Request::Key(a.clone());
        assert_eq!(following.call_with(key_of(), 5).await, Ok(Answer::Done));
        assert_eq!(keys.of(&a), Some(5));
        let refused = following.call_with(key_of(), 0).await;
        assert!(
            matches!(refused, Err(ClientError::Config(_))),
            "{refused:?}"
        );
        assert_eq!(keys.of(&a), Some(5));
        let removing = following.call(Request::RemoveKey(a.clone()));
        assert_eq!(removing.await, Ok(Answer::Done));
        assert_eq!(keys.of(&a), None);
        // Its `Open` and its `Shutdown` are `Config`, which the hub gives, and the client goes on:
        // the page opens a room.
        let own = Err(ClientError::Config(
            "A tab opens and shuts down its own Worker".to_string(),
        ));
        for request in [open(dir.path()), Request::Shutdown] {
            assert_eq!(following.call(request).await, own);
        }
        let opening = page.call(Request::Room(a.clone(), RoomCall::Open));
        assert_eq!(opening.await, Ok(Answer::Done));
    });
}

/// The client id of the client of the leader, as its page asks for it.
async fn client_id_of(page: &mut TestPage) -> ClientId {
    match page.call(Request::ClientId).await {
        Ok(Answer::ClientId(client_id)) => client_id,
        asked => panic!("{asked:?}"),
    }
}

// ---------------------------------------------------------------------------------------------
// The tab of a directory: its `Open`, and a follower

/// What gives the server of the tests as the transport normalizes it, with its scheme and its
/// host in lowercase, its path as it is, and without the `/` at its end, and the channel of their
/// directory: `Config` without a scheme or a host.
fn names(config: &DispatchConfig) -> Result<(String, String), ClientError> {
    let no = || ClientError::Config("No server".to_string());
    let (scheme, rest) = config.server.split_once("://").ok_or_else(no)?;
    let (host, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    if host.is_empty() {
        return Err(no());
    }
    let server = format!("{}://{}{path}", scheme.to_lowercase(), host.to_lowercase());
    Ok((
        server.trim_end_matches('/').to_string(),
        DIRECTORY.to_string(),
    ))
}

/// The tab of a test, until the test drops it.
type Tabbed = Arc<Mutex<Option<Tab<u32>>>>;

/// The tab of a test, of `worker`, whose dispatcher opens its client with `platform`: its page,
/// which sends its commands to it, and the tab.
fn page_of_a_tab(worker: &TestTab<u32>, platform: impl Platform + 'static) -> (TestPage, Tabbed) {
    let (page, tab, _) = keyed_page_of_a_tab(worker, platform);
    (page, tab)
}

/// As [`page_of_a_tab`], with the keys of the engine of its Worker.
fn keyed_page_of_a_tab(
    worker: &TestTab<u32>,
    platform: impl Platform + 'static,
) -> (TestPage, Tabbed, Arc<TestKeys>) {
    let keys = Arc::new(TestKeys::default());
    let (page, tab) = page_of_a_tab_with(worker, &keys, platform);
    (page, tab, keys)
}

/// As [`page_of_a_tab`], with `keys` as the keys of the engine of its Worker.
fn page_of_a_tab_with(
    worker: &TestTab<u32>,
    keys: &Arc<TestKeys>,
    platform: impl Platform + 'static,
) -> (TestPage, Tabbed) {
    let tab = Tabbed::default();
    let sending = Arc::clone(&tab);
    let (page, publish) = TestPage::new(move |command, beside| {
        if let Some(tab) = sending.lock().unwrap().as_ref() {
            tab.take(command, beside);
        }
    });
    let engine = Arc::clone(keys) as Arc<dyn Keys<u32>>;
    let built = Tab::new(worker.clone(), engine, platform, names, publish);
    *tab.lock().unwrap() = Some(built);
    (page, tab)
}

/// A platform whose open waits in the queue of the lock of its directory, which another tab
/// holds, until the test lets the lock come, or until the open is cut: then it fails with `InUse`,
/// as the store does, or, `late`, the lock comes in the poll of the cut. Once the lock came, it
/// opens its client with `platform`, or, `fails`, fails, as the store whose open fails once it has
/// the lock.
#[derive(Clone)]
struct Queued {
    platform: TestPlatform,
    lock: Arc<tokio::sync::Semaphore>,
    late: bool,
    /// Whether an open of it was cut.
    cut: Arc<AtomicBool>,
    /// What an open waits for once it told that the lock came, before it opens its client.
    held: Option<Arc<tokio::sync::Semaphore>>,
    /// Whether it tells that the lock came only once it opened its client, so that the reply of
    /// the open follows at once, in the same turn.
    tells_once_open: bool,
    fails: bool,
    /// How many opens it took.
    opens: Arc<AtomicUsize>,
}

impl Queued {
    fn new(transport: &TestTransport, late: bool) -> Self {
        Self {
            platform: TestPlatform::new(transport, false),
            lock: Arc::new(tokio::sync::Semaphore::new(0)),
            late,
            cut: Arc::default(),
            held: None,
            tells_once_open: false,
            fails: false,
            opens: Arc::default(),
        }
    }

    /// As [`Queued::new`], not `late`, with each open that got the lock held until `held` lets it
    /// go on.
    fn held(transport: &TestTransport, held: &Arc<tokio::sync::Semaphore>) -> Self {
        let held = Some(Arc::clone(held));
        Self {
            held,
            ..Self::new(transport, false)
        }
    }

    /// Whether it opened a client.
    fn opened_one(&self) -> bool {
        self.platform.opened.lock().unwrap().is_some()
    }

    fn was_cut(&self) -> bool {
        self.cut.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Platform for Queued {
    async fn open(
        &self,
        config: DispatchConfig,
        tokens: PageTokens,
        cut: Cut,
        granted: Granted,
    ) -> Result<ZemdbClient, ClientError> {
        self.opens.fetch_add(1, Ordering::SeqCst);
        tokio::select! {
            biased;
            came = self.lock.acquire() => came.unwrap().forget(),
            () = cut.ended() => {
                self.cut.store(true, Ordering::SeqCst);
                if !self.late {
                    return Err(ClientError::InUse("It stopped waiting".to_string()));
                }
            }
        }
        if self.tells_once_open {
            let opened = self.platform.client(config, tokens).await;
            granted.tell();
            return opened;
        }
        granted.tell();
        if self.fails {
            return Err(ClientError::Storage("The open failed".to_string()));
        }
        if let Some(held) = &self.held {
            held.acquire().await.unwrap().forget();
        }
        self.platform.client(config, tokens).await
    }
}

/// A leader of a test that speaks the messages itself, from the tab that `entered`: it answers
/// each question through the channel of the tab that asked, with `answered` and the nonce of the
/// question, and each command through the channel of its tab, `delay` after it came (never,
/// without one), with the client id `answer`; but a `Watch`, with a subscription of the id of its
/// command, and then its value, `Row(None)`. What it gives keeps the requests of the commands that
/// came, in their order.
fn fake_leader(
    entered: In,
    answered: Discovery,
    delay: Option<Duration>,
    answer: &str,
) -> Arc<Mutex<Vec<Request>>> {
    let answer = ClientId::new(answer).unwrap();
    let answers = move |request: &Request, id| match (request, delay) {
        (_, None) => None,
        (Request::Watch(..), _) => Some(Ok(Answer::Subscription(id))),
        _ => Some(Ok(Answer::ClientId(answer.clone()))),
    };
    fake_leader_with(entered, answered, delay.unwrap_or_default(), answers)
}

/// As [`fake_leader`], whose reply to each command, `delay` after it came, is what `answers` gives
/// for it and its id, if anything: then a subscription gets its value, `Row(None)`.
fn fake_leader_with(
    entered: In,
    answered: Discovery,
    delay: Duration,
    mut answers: impl FnMut(&Request, u64) -> Option<Result<Answer, ClientError>> + Send + 'static,
) -> Arc<Mutex<Vec<Request>>> {
    let got = Arc::<Mutex<Vec<Request>>>::default();
    let kept = Arc::clone(&got);
    tokio::spawn(async move {
        // The whole tab, with the lock of its tab, until the runtime ends.
        let entered = entered;
        let mut channels = HashMap::new();
        loop {
            let received = tokio::select! {
                received = entered.directory.receive() => received,
                received = entered.own.receive() => received,
            };
            let (from, bodies) = match decode_tab_message(&received.bytes, received.length) {
                Ok(TabMessage {
                    from,
                    body: Body::Question(asked),
                }) => {
                    let nonce = asked.nonce;
                    let said = Discovery {
                        nonce,
                        ..answered.clone()
                    };
                    (from, vec![Body::Answer(said)])
                }
                Ok(TabMessage {
                    from,
                    body: Body::Command(command),
                }) => {
                    let (id, mut bodies) = (command.id, Vec::new());
                    let result = answers(&command.request, id);
                    kept.lock().unwrap().push(command.request);
                    let Some(result) = result else { continue };
                    tokio::time::sleep(delay).await;
                    let watch = result == Ok(Answer::Subscription(id));
                    let reply = Reply { tab: 0, id, result };
                    bodies.push(Body::Message(Message::Reply(reply)));
                    if watch {
                        let value = Notice::Value {
                            tab: 0,
                            subscription: id,
                            value: Ok(Answer::Row(None)),
                        };
                        bodies.push(Body::Message(Message::Notice(value)));
                    }
                    (from, bodies)
                }
                _ => continue,
            };
            let to = channels.entry(from);
            let to = to.or_insert_with(|| entered.worker.open(&tab_name(&from)).unwrap());
            for body in bodies {
                say(to, entered.tab, body);
            }
        }
    });
    got
}

/// Once `worker` has no channel open, and neither holds nor waits for a lock: once its tab let go
/// of the directory.
async fn let_go(browser: &TestBrowser<u32>, worker: &TestTab<u32>) {
    while worker.kept() != (0, 0) {
        quiet(browser).await;
    }
}

/// The head of the log of `room_id` in `server`.
async fn head(server: &TestServer, room_id: &RoomId) -> u64 {
    let bounds = server.state.room_manager.log_bounds(room_id).await;
    bounds.unwrap().head_seq.get()
}

/// Three tabs of a directory, on the order of `seed`: a leader, and two that follow it, each with
/// its page and a directory of its own.
async fn three_tabs(seed: u64) {
    let browser = TestBrowser::new(seeded(seed));
    let (server, room_id) = notes().await;
    let transport = server.transport();
    let dir = tempdir().unwrap();
    let platform = TestPlatform::new(&transport, false);
    // The leader: its `ClientId` while its open is in flight waits, and gives its own id.
    let (mut leading, _leader) = page_of_a_tab(&browser.tab(), platform.clone());
    let opening = leading.send(open_over(dir.path(), SERVER, false));
    let asking = leading.send(Request::ClientId);
    let opened = leading.reply(opening).await;
    assert_eq!(opened, Ok(Answer::ClientId(platform.opened().client_id())));
    assert_eq!(leading.reply(asking).await, opened);
    // Two tabs that follow it, whose platforms wait in the queue of the lock: their `ClientId`
    // while their open is in flight waits, and gives the id of the leader. Their questions say
    // their ids.
    let mut questions = Recorder::new(&browser, &[DIRECTORY.to_string()]);
    let (mut pages, mut followers) = (vec![leading], Vec::new());
    for _ in 0..2 {
        let (dir, queued) = (tempdir().unwrap(), Queued::new(&transport, false));
        let (mut page, tab) = page_of_a_tab(&browser.tab(), queued.clone());
        let opening = page.send(open_over(dir.path(), SERVER, true));
        let asking = page.send(Request::ClientId);
        assert_eq!(page.reply(opening).await, opened);
        assert_eq!(page.reply(asking).await, opened);
        pages.push(page);
        followers.push((tab, dir, queued));
    }
    // Each page opens the room, and watches the note of its number, with an id that it sees: the
    // values of its key are of the page, which the leader resolves, also those of a follower.
    let page_key = |number: i64| {
        PageKey::new()
            .with("number", PageValue::Number(number as f64))
            .with("author", PageValue::String(PERSON.to_string()))
    };
    let mut watching = Vec::new();
    for (number, page) in (10..).zip(&mut pages) {
        let room = page.call(Request::Room(room_id.clone(), RoomCall::Open));
        assert_eq!(room.await, Ok(Answer::Done));
        let watch = Request::Watch(notes_of(&room_id), Watch::Row(page_key(number)));
        let Ok(Answer::Subscription(subscription)) = page.call(watch).await else {
            panic!("No subscription");
        };
        let value = Notice::Value {
            tab: TAB,
            subscription,
            value: Ok(Answer::Row(None)),
        };
        assert_eq!(page.notice().await, value);
        let confirm = page.call(Request::Confirm(subscription));
        assert_eq!(confirm.await, Ok(Answer::Done));
        watching.push(subscription);
    }
    // A write of a follower whose first reply is lost: one mutation id, which the server
    // sequences once.
    let text = |number| format!("Hi from {number}");
    let insert = |number: i64| {
        let row = PageRow::new()
            .with("number", PageValue::Number(number as f64))
            .with("text", PageValue::String(text(number)));
        Request::Table(notes_of(&room_id), TableCall::Insert(row))
    };
    // One that its column does not take, from a follower: the leader refuses it, and sends
    // nothing.
    let before = commits(&transport).len();
    let half = PageRow::new()
        .with("number", PageValue::Number(10.5))
        .with("text", PageValue::String("half".to_string()));
    let refused = pages[2].call(Request::Table(notes_of(&room_id), TableCall::Insert(half)));
    let Err(ClientError::InvalidOperation(message)) = refused.await else {
        panic!("not refused");
    };
    assert!(
        message.contains("'notes'") && message.contains("'number'"),
        "{message}"
    );
    assert_eq!(commits(&transport).len(), before);
    let (before, at) = (commits(&transport).len(), head(&server, &room_id).await);
    transport.lose_next_reply(ClientMessageKind::Commit);
    let written = pages[1].call(insert(11)).await;
    assert_eq!(written, Ok(Answer::Key(key(11, PERSON))));
    let sent = &commits(&transport)[before..];
    assert_eq!(sent.len(), 2, "{sent:?}");
    assert_eq!(sent[0].0, sent[1].0);
    assert_eq!(head(&server, &room_id).await, at + 1);
    for number in [10, 12] {
        let written = pages[number as usize - 10].call(insert(number)).await;
        assert_eq!(written, Ok(Answer::Key(key(number, PERSON))));
    }
    // Each page gets the value of its note, with the id of its subscription, and nothing of
    // another.
    for ((number, page), subscription) in (10..).zip(&mut pages).zip(watching) {
        let value = Notice::Value {
            tab: TAB,
            subscription,
            value: Ok(Answer::Row(Some(note(number, PERSON, &text(number))))),
        };
        assert_eq!(page.notice().await, value);
    }
    quiet(&browser).await;
    // Nothing waits unread in a channel: a tab that follows reads that of the directory too, and
    // opens that of its leader only to send, so what the other tabs that follow send the leader
    // does not come to it.
    questions.take(&browser).await;
    assert_eq!(browser.unread(), []);
    // What another tab sends through the channel of a tab that follows, as another leader would,
    // waits in no channel either: the leader opened those of the tabs it serves only to send.
    let other = browser.tab();
    for asked in questions.of(DIRECTORY) {
        let sender = other.sender(&tab_name(&asked.from)).unwrap();
        sender.send(b"zmtb", 0).unwrap();
    }
    // With threads, the task of a tab that follows may take a few rounds to read its channel.
    for _ in 0..100 {
        quiet(&browser).await;
        if browser.unread().is_empty() {
            break;
        }
    }
    assert_eq!(browser.unread(), []);
    for page in &mut pages {
        page.came();
        let (early, notices) = (&page.early, &page.notices);
        assert!(
            early.is_empty() && notices.is_empty(),
            "{early:?} {notices:?}"
        );
    }
    // The tabs that follow opened no file: their platforms opened nothing, and their directories
    // are empty.
    for (_, dir, queued) in &followers {
        assert!(!queued.opened_one());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }
}

#[test]
fn with_three_tabs_each_reply_and_value_goes_to_its_page_and_a_write_of_a_follower_is_one_mutation_id(
) {
    with_each_seed(false, three_tabs);
}

#[test]
fn with_three_tabs_each_reply_and_value_goes_to_its_page_also_with_threads() {
    with_each_seed_on(PER_SEED, Runtime::Threads(4), three_tabs);
}

#[test]
fn a_tab_follows_a_leader_of_its_server_as_the_transport_normalizes_it_however_each_writes_it() {
    with_each_seed(false, |seed| async move {
        let (server, _) = notes().await;
        let written = ["HTTP://LOCALHOST:3000/", SERVER];
        for (leading, following) in [(written[0], written[1]), (written[1], written[0])] {
            let browser = TestBrowser::new(seeded(seed));
            let (dir, other) = (tempdir().unwrap(), tempdir().unwrap());
            let platform = TestPlatform::new(&server.transport(), false);
            let (mut leader, _leader) = page_of_a_tab(&browser.tab(), platform.clone());
            let opened = leader.call(open_over(dir.path(), leading, false)).await;
            assert_eq!(opened, Ok(Answer::ClientId(platform.opened().client_id())));
            let queued = Queued::new(&server.transport(), false);
            let (mut page, _tab) = page_of_a_tab(&browser.tab(), queued);
            let followed = page.call(open_over(other.path(), following, true)).await;
            assert_eq!(followed, opened);
        }
    });
}

#[test]
fn an_open_with_a_leader_of_another_version_person_or_server_is_in_use_at_once_and_sends_it_nothing(
) {
    with_each_seed(true, |seed| async move {
        let other = |version, person: &str, server: &str| Discovery {
            version,
            person: person.to_string(),
            server: server.to_string(),
            ..said([0; 16])
        };
        let (now, next) = (TABS_PROTOCOL_VERSION, TABS_PROTOCOL_VERSION + 1);
        let cases = [
            (other(next, PERSON, SERVER), format!("version {next}")),
            (other(now, "bob", SERVER), "person bob".to_string()),
            (
                other(now, PERSON, "http://z"),
                "server http://z".to_string(),
            ),
        ];
        for (answered, why) in cases {
            let browser = TestBrowser::new(seeded(seed));
            let leader = enter(&browser, LEADING[0]).await;
            let got = fake_leader(leader, answered, Some(Duration::ZERO), "bob#1");
            let mut to_leader = Recorder::new(&browser, &[tab_name(&LEADING)]);
            let (worker, dir) = (browser.tab(), tempdir().unwrap());
            let queued = Queued::new(&TestServer::new().transport(), false);
            let (mut page, _tab) = page_of_a_tab(&worker, queued.clone());
            let start = tokio::time::Instant::now();
            let opening = page.send(open_over(dir.path(), SERVER, true));
            let asking = page.send(Request::ClientId);
            let opened = page.reply(opening).await;
            let Err(ClientError::InUse(told)) = &opened else {
                panic!("{opened:?}");
            };
            assert!(told.contains(&why), "{told}");
            assert!(
                start.elapsed() < Duration::from_secs(1),
                "{:?}",
                start.elapsed()
            );
            assert_eq!(page.reply(asking).await, opened);
            // It sent the leader nothing but its question, through the channel of the directory:
            // nothing through that of the leader, a command or not. And it left the directory and
            // the queue of the lock.
            let_go(&browser, &worker).await;
            assert_eq!(*got.lock().unwrap(), []);
            to_leader.take(&browser).await;
            assert_eq!(to_leader.log, []);
            assert!(queued.was_cut() && !queued.opened_one());
        }
    });
}

#[test]
fn an_open_whose_configuration_does_not_serve_is_config_and_the_tab_does_not_enter_the_directory() {
    with_each_seed(true, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (worker, dir) = (browser.tab(), tempdir().unwrap());
        let queued = Queued::new(&TestServer::new().transport(), false);
        let (mut page, _tab) = page_of_a_tab(&worker, queued.clone());
        let directory = dir.path().to_str().unwrap();
        let open_with = |client: ClientConfig, server: &str| {
            Request::Open(Box::new(DispatchConfig {
                client,
                share: true,
                ..DispatchConfig::new(PERSON, server, directory)
            }))
        };
        let beating = ClientConfig {
            heartbeat_interval: Duration::from_secs(60),
            ..manual(PERSON)
        };
        // Also a server that a message of discovery does not hold, with which the leader would not
        // announce itself: before it asks for any lock or opens any channel.
        let long = format!("{SERVER}/{}", "a".repeat(65536));
        let refusing = [
            open_with(beating, SERVER),
            open_with(manual(PERSON), "/"),
            open_with(manual(PERSON), &long),
        ];
        for request in refusing {
            let refused = page.call(request).await;
            assert!(
                matches!(refused, Err(ClientError::Config(_))),
                "{refused:?}"
            );
            assert_eq!((worker.kept(), worker.asked()), ((0, 0), (0, 0)));
        }
        // Nor did it reach the dispatcher: its client is not open, and it may open, which waits
        // for a leader until 10 s pass.
        let asked = page.call(Request::ClientId).await;
        assert!(matches!(asked, Err(ClientError::Config(_))), "{asked:?}");
        let late = Err(ClientError::InUse(
            "no tab served it within 10 s".to_string(),
        ));
        assert_eq!(page.call(open_over(dir.path(), SERVER, true)).await, late);
        assert!(queued.was_cut());
    });
}

#[test]
fn without_a_leader_the_commands_of_a_tab_wait_and_go_to_the_first_that_answers() {
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, room_id) = notes().await;
        let dir = tempdir().unwrap();
        let gated = Gated {
            platform: TestPlatform::new(&server.transport(), false),
            gate: Arc::new(tokio::sync::Semaphore::new(0)),
            failing: Arc::default(),
        };
        let (mut leading, _leader) = page_of_a_tab(&browser.tab(), gated.clone());
        let opening = leading.send(open_over(dir.path(), SERVER, false));
        // A tab that enters while the client of the leader opens, and the leader does not answer
        // yet: its commands wait.
        let (other, queued) = (tempdir().unwrap(), Queued::new(&server.transport(), false));
        let (mut page, _tab) = page_of_a_tab(&browser.tab(), queued.clone());
        let following = page.send(open_over(other.path(), SERVER, true));
        let asking = page.send(Request::ClientId);
        let room = page.send(Request::Room(room_id.clone(), RoomCall::Open));
        quiet(&browser).await;
        page.came();
        assert!(page.early.is_empty(), "{:?}", page.early);
        // Once the client of the leader opened, the tab follows it, and they go to it.
        gated.gate.add_permits(1);
        let opened = leading.reply(opening).await;
        assert!(matches!(opened, Ok(Answer::ClientId(_))), "{opened:?}");
        assert_eq!(page.reply(following).await, opened);
        assert_eq!(page.reply(asking).await, opened);
        assert_eq!(page.reply(room).await, Ok(Answer::Done));
        let write = Request::Table(
            notes_of(&room_id),
            TableCall::Insert(new_note(2, "World").into()),
        );
        assert_eq!(page.call(write).await, Ok(Answer::Key(key(2, PERSON))));
        assert!(!queued.was_cut());
    });
}

#[test]
fn without_a_leader_an_open_is_in_use_at_10_s_with_what_waited_unsent_and_the_tab_leaves_the_directory(
) {
    with_each_seed(true, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (worker, dir) = (browser.tab(), tempdir().unwrap());
        let queued = Queued::new(&TestServer::new().transport(), false);
        let (mut page, _tab) = page_of_a_tab(&worker, queued.clone());
        let start = tokio::time::Instant::now();
        let opening = page.send(open_over(dir.path(), SERVER, true));
        // At most 1024 commands wait: one more is `InUse` at once.
        let waiting = (0..1024).map(|_| page.send(Request::ClientId));
        let waiting = waiting.collect::<Vec<_>>();
        let full = "too many commands wait for a tab that serves them".to_string();
        let more = page.call(Request::ClientId).await;
        assert_eq!(more, Err(ClientError::InUse(full)));
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "{:?}",
            start.elapsed()
        );
        // At 10 s, the open, and what waited, which went nowhere: `InUse`, which says why.
        let late = Err(ClientError::InUse(
            "no tab served it within 10 s".to_string(),
        ));
        assert_eq!(page.reply(opening).await, late);
        let at = start.elapsed();
        assert!(
            at >= Duration::from_secs(10) && at < Duration::from_secs(11),
            "{at:?}"
        );
        for id in waiting {
            assert_eq!(page.replied(id), Some(late.clone()));
        }
        // It left the directory, and the queue of the lock.
        let_go(&browser, &worker).await;
        assert!(queued.was_cut() && !queued.opened_one());
        queued.cut.store(false, Ordering::SeqCst);
        // Its front answers nothing more itself: a mode goes to its dispatcher, with no client.
        let a = RoomId::new("room-a").unwrap();
        let mode = Request::Room(a.clone(), RoomCall::SetFreshness(Freshness::Live));
        assert_eq!(page.call(mode).await, Err(ClientError::RoomClosed(a)));

        // The page opens again, with a leader that answers in 15 s: the 10 s do not run while the
        // tab has a leader, and the leader gets only the `ClientId` of the open.
        let leader = enter(&browser, LEADING[0]).await;
        let slow = Some(Duration::from_secs(15));
        let got = fake_leader(leader, said([0; 16]), slow, "ana#9");
        let start = tokio::time::Instant::now();
        let opened = page.call(open_over(dir.path(), SERVER, true)).await;
        assert_eq!(
            opened,
            Ok(Answer::ClientId(ClientId::new("ana#9").unwrap()))
        );
        assert!(
            start.elapsed() >= Duration::from_secs(15),
            "{:?}",
            start.elapsed()
        );
        assert_eq!(*got.lock().unwrap(), [Request::ClientId]);
        assert!(!queued.was_cut() && !queued.opened_one());
    });
}

#[test]
fn the_commands_that_wait_for_a_tab_that_serves_them_take_at_most_64_mib_of_their_messages() {
    // Without a leader, nothing goes between the tabs: one order suffices.
    bounded(true, || async {
        let browser = TestBrowser::new(seeded(0));
        let (worker, dir) = (browser.tab(), tempdir().unwrap());
        let queued = Queued::new(&TestServer::new().transport(), false);
        let (mut page, _tab) = page_of_a_tab(&worker, queued);
        let opening = page.send(open_over(dir.path(), SERVER, true));
        // Two writes whose messages take 64 MiB between them wait; one more command does not.
        let room_id = RoomId::new("room-a").unwrap();
        let insert = |length| {
            let row = new_note(1, &"a".repeat(length));
            Request::Table(notes_of(&room_id), TableCall::Insert(row.into()))
        };
        let mut length = MAX_COMMAND_BYTES;
        loop {
            let bytes = command_from(FROM, 1, insert(length)).len();
            if bytes == MAX_COMMAND_BYTES {
                break;
            }
            length = length + MAX_COMMAND_BYTES - bytes;
        }
        let writes = [page.send(insert(length)), page.send(insert(length))];
        let full = "too many commands wait for a tab that serves them".to_string();
        let more = page.call(Request::ClientId).await;
        assert_eq!(more, Err(ClientError::InUse(full)));
        // They waited: at 10 s, they get the `InUse` of the open.
        let late = Err(ClientError::InUse(
            "no tab served it within 10 s".to_string(),
        ));
        assert_eq!(page.reply(opening).await, late);
        for id in writes {
            assert_eq!(page.replied(id), Some(late.clone()));
        }
    });
}

#[test]
fn with_the_lock_of_the_directory_in_the_poll_of_the_cut_at_10_s_the_open_gives_its_own_id_and_the_tab_leads(
) {
    with_each_seed(true, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, room_id) = notes().await;
        let dir = tempdir().unwrap();
        let late = Queued::new(&server.transport(), true);
        let (mut page, _tab) = page_of_a_tab(&browser.tab(), late.clone());
        let start = tokio::time::Instant::now();
        let opening = page.send(open_over(dir.path(), SERVER, true));
        let asking = page.send(Request::ClientId);
        let opened = page.reply(opening).await;
        assert!(
            start.elapsed() >= Duration::from_secs(10),
            "{:?}",
            start.elapsed()
        );
        assert_eq!(
            opened,
            Ok(Answer::ClientId(late.platform.opened().client_id()))
        );
        assert_eq!(page.reply(asking).await, opened);
        // It leads: a tab that enters follows it, and opens a room of its client.
        let (other, queued) = (tempdir().unwrap(), Queued::new(&server.transport(), false));
        let (mut following, _following) = page_of_a_tab(&browser.tab(), queued);
        let followed = following.call(open_over(other.path(), SERVER, true)).await;
        assert_eq!(followed, opened);
        let room = following.call(Request::Room(room_id.clone(), RoomCall::Open));
        assert_eq!(room.await, Ok(Answer::Done));
        assert!(is_open(&mut page, &room_id).await);
    });
}

#[test]
fn a_tab_whose_leader_goes_away_before_it_answers_searches_on_and_one_whose_directory_comes_meanwhile_leads(
) {
    with_each_seed(true, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, _) = notes().await;
        let (worker, dir) = (browser.tab(), tempdir().unwrap());
        let queued = Queued::new(&server.transport(), false);
        let (mut page, _tab) = page_of_a_tab(&worker, queued.clone());
        // A leader that never answers its `ClientId`, and goes away: the tab searches again, and
        // follows the next one.
        let leader = enter(&browser, LEADING[0]).await;
        let leaving = leader.worker.clone();
        let got = fake_leader(leader, said([0; 16]), None, "ana#8");
        let opening = page.send(open_over(dir.path(), SERVER, true));
        while got.lock().unwrap().is_empty() {
            quiet(&browser).await;
        }
        leaving.end();
        let next = enter(&browser, 2).await;
        let got = fake_leader(next, said([0; 16]), Some(Duration::ZERO), "ana#9");
        let opened = page.reply(opening).await;
        assert_eq!(
            opened,
            Ok(Answer::ClientId(ClientId::new("ana#9").unwrap()))
        );
        assert_eq!(*got.lock().unwrap(), [Request::ClientId]);
        assert!(!queued.was_cut());

        // A leader that answers late, and the directory comes before: the tab stops following it,
        // also when the leader answers while the dispatcher still opens the client; its open gives
        // its own id, and it announces that it leads.
        let browser = TestBrowser::new(seeded(seed));
        let mut recorder = Recorder::new(&browser, &[DIRECTORY.to_string()]);
        let (worker, dir) = (browser.tab(), tempdir().unwrap());
        let held = Arc::new(tokio::sync::Semaphore::new(0));
        let queued = Queued::held(&server.transport(), &held);
        let (mut page, _tab) = page_of_a_tab(&worker, queued.clone());
        let leader = enter(&browser, LEADING[0]).await;
        let late = Some(Duration::from_secs(5));
        let got = fake_leader(leader, said([0; 16]), late, "ana#8");
        let opening = page.send(open_over(dir.path(), SERVER, true));
        while got.lock().unwrap().is_empty() {
            quiet(&browser).await;
        }
        queued.lock.add_permits(1);
        tokio::time::sleep(Duration::from_secs(6)).await;
        held.add_permits(1);
        let opened = page.reply(opening).await;
        assert_eq!(
            opened,
            Ok(Answer::ClientId(queued.platform.opened().client_id()))
        );
        recorder.take(&browser).await;
        let announced = recorder.of(DIRECTORY).into_iter().filter(|message| {
            matches!(&message.body, Body::Announce(_)) && message.from != LEADING
        });
        assert_eq!(announced.count(), 1);
    });
}

#[test]
fn a_follower_lets_go_of_the_directory_with_its_shutdown_or_dropped_and_leads_or_follows_on_without_its_leader(
) {
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, room_id) = notes().await;
        let (dir, transport) = (tempdir().unwrap(), server.transport());
        let (leading, platform) = (browser.tab(), TestPlatform::new(&transport, false));
        let (mut leader, _leader) = page_of_a_tab(&leading, platform);
        let opened = leader.call(open_over(dir.path(), SERVER, false)).await;
        // Each open that got the lock waits for `held` before it opens the client.
        let (mut tabs, held) = (Vec::new(), Arc::new(tokio::sync::Semaphore::new(0)));
        for _ in 0..4 {
            let (worker, dir) = (browser.tab(), tempdir().unwrap());
            let queued = Queued::held(&server.transport(), &held);
            let (mut page, tab) = page_of_a_tab(&worker, queued.clone());
            assert_eq!(page.call(open_over(dir.path(), SERVER, true)).await, opened);
            let room = page.call(Request::Room(room_id.clone(), RoomCall::Open));
            assert_eq!(room.await, Ok(Answer::Done));
            tabs.push((page, tab, worker, dir, queued));
        }
        let status = || Request::Room(room_id.clone(), RoomCall::Status);
        let closed = Err(ClientError::RoomClosed(room_id.clone()));
        // With the `Shutdown` of its page, once its farewell was answered: from then on, the page
        // uses its dispatcher, as after a shutdown.
        let (page, _, worker, ..) = &mut tabs[0];
        assert_eq!(page.call(Request::Shutdown).await, Ok(Answer::Done));
        let_go(&browser, worker).await;
        assert_eq!(page.call(status()).await, closed);
        // Dropped, as a Worker that ends: its open stops waiting in the queue of the lock.
        let (_, tab, worker, _, queued) = &tabs[1];
        drop(tab.lock().unwrap().take());
        let_go(&browser, worker).await;
        while !queued.was_cut() {
            quiet(&browser).await;
        }
        // Once the directory came, at once: it stops following its leader, and its write in flight
        // with it, whose commit has no reply yet, may have run; what its page sends waits while
        // its dispatcher opens the client; then it leads, and restores what its page had: its
        // room.
        let (page, _, worker, _, queued) = &mut tabs[2];
        let mut commit = transport.hold_next_reply(ClientMessageKind::Commit);
        let insert = TableCall::Insert(new_note(2, "Hi").into());
        let writing = page.send(Request::Table(notes_of(&room_id), insert));
        commit.replied().await;
        queued.lock.add_permits(1);
        let unknown = Err(ClientError::OutcomeUnknown);
        assert_eq!(page.reply(writing).await, unknown);
        drop(commit);
        while worker.kept() != (2, 1) {
            quiet(&browser).await;
        }
        let asking = page.send(Request::ClientId);
        quiet(&browser).await;
        assert_eq!(page.replied(asking), None);
        held.add_permits(1);
        let led = page.reply(asking).await;
        assert_eq!(
            led,
            Ok(Answer::ClientId(queued.platform.opened().client_id()))
        );
        assert!(is_open(page, &room_id).await);
        // Once its leader went away: it searches on, and follows the tab that leads now, with its
        // open still in the queue of the lock, and without opening; its room is restored there.
        leading.end();
        let (page, _, worker, dir, queued) = &mut tabs[3];
        while worker.asked() != (4, 3) {
            quiet(&browser).await;
        }
        assert_eq!(page.call(Request::ClientId).await, led);
        assert!(is_open(page, &room_id).await);
        let once = Err(ClientError::Config("the client opens once".to_string()));
        assert_eq!(page.call(open_over(dir.path(), SERVER, true)).await, once);
        assert!(!queued.was_cut() && !queued.opened_one());
    });
}

#[test]
fn a_follower_takes_through_its_channel_only_what_its_leader_sends() {
    with_each_seed(true, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let mut recorder = Recorder::new(&browser, &[DIRECTORY.to_string()]);
        let (worker, dir) = (browser.tab(), tempdir().unwrap());
        let queued = Queued::new(&TestServer::new().transport(), false);
        let (mut page, _tab) = page_of_a_tab(&worker, queued);
        let leader = enter(&browser, LEADING[0]).await;
        let slow = Some(Duration::from_secs(1));
        let got = fake_leader(leader, said([0; 16]), slow, "ana#9");
        let opening = page.send(open_over(dir.path(), SERVER, true));
        while got.lock().unwrap().is_empty() {
            quiet(&browser).await;
        }
        // Before the leader answers, another tab sends the follower a reply to each id that its
        // `Open` may have, through the channel of the follower.
        recorder.take(&browser).await;
        let asked = recorder.of(DIRECTORY);
        let asked = asked
            .iter()
            .find(|message| matches!(message.body, Body::Question(_)));
        let follower = asked.expect("No question").from;
        let other = enter(&browser, 3).await;
        let to = other.worker.open(&tab_name(&follower)).unwrap();
        let eve = ClientId::new("eve#1").unwrap();
        for id in 0..100 {
            let result = Ok(Answer::ClientId(eve.clone()));
            let reply = Message::Reply(Reply { tab: 0, id, result });
            say(&to, other.tab, Body::Message(reply));
        }
        let ana = Ok(Answer::ClientId(ClientId::new("ana#9").unwrap()));
        assert_eq!(page.reply(opening).await, ana);
        quiet(&browser).await;
        page.came();
        let (early, notices) = (&page.early, &page.notices);
        assert!(
            early.is_empty() && notices.is_empty(),
            "{early:?} {notices:?}"
        );
    });
}

#[test]
fn a_tab_without_share_neither_follows_a_leader_nor_gives_up_and_leads_once_the_directory_comes() {
    with_each_seed(true, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, room_id) = notes().await;
        let leader = enter(&browser, LEADING[0]).await;
        let got = fake_leader(leader, said([0; 16]), Some(Duration::ZERO), "ana#9");
        let (dir, queued) = (tempdir().unwrap(), Queued::new(&server.transport(), false));
        let (mut page, _tab) = page_of_a_tab(&browser.tab(), queued.clone());
        let opening = page.send(open_over(dir.path(), SERVER, false));
        // A minute passes: its open waits in the queue of the lock, and the leader got nothing.
        tokio::time::sleep(Duration::from_secs(60)).await;
        quiet(&browser).await;
        page.came();
        assert!(page.early.is_empty(), "{:?}", page.early);
        assert_eq!(*got.lock().unwrap(), []);
        assert!(!queued.was_cut());
        // Without a leader, its front answers a mode itself, also while the tab does not search.
        let mode = RoomCall::SetFreshness(Freshness::Live);
        let moded = page.send(Request::Room(room_id, mode));
        quiet(&browser).await;
        assert_eq!(page.replied(moded), Some(Ok(Answer::Done)));
        queued.lock.add_permits(1);
        let opened = page.reply(opening).await;
        let own = queued.platform.opened().client_id();
        assert_eq!(opened, Ok(Answer::ClientId(own)));
    });
}

#[test]
fn a_shutdown_while_the_open_flies_answers_it_and_what_waited_as_after_one_and_the_tab_lets_go() {
    with_each_seed(true, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (worker, dir) = (browser.tab(), tempdir().unwrap());
        let queued = Queued::new(&TestServer::new().transport(), false);
        let (mut page, _tab) = page_of_a_tab(&worker, queued.clone());
        let opening = page.send(open_over(dir.path(), SERVER, true));
        // Another `Open` while one flies.
        let once = Err(ClientError::Config("the client opens once".to_string()));
        assert_eq!(page.call(open_over(dir.path(), SERVER, true)).await, once);
        let room_id = RoomId::new("room-a").unwrap();
        let room = page.send(Request::Room(room_id.clone(), RoomCall::Open));
        assert_eq!(page.call(Request::Shutdown).await, Ok(Answer::Done));
        // The open stopped waiting in the queue, and what waited went to the dispatcher, after
        // its shutdown.
        let stopped = Err(ClientError::InUse("It stopped waiting".to_string()));
        assert_eq!(page.reply(opening).await, stopped);
        assert_eq!(
            page.reply(room).await,
            Err(ClientError::RoomClosed(room_id))
        );
        let_go(&browser, &worker).await;
        assert!(queued.was_cut() && !queued.opened_one());
    });
}

#[test]
fn an_open_whose_open_failed_while_it_followed_a_leader_that_went_away_is_in_use_at_10_s() {
    with_each_seed(true, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, _) = notes().await;
        let (worker, dir) = (browser.tab(), tempdir().unwrap());
        let gated = Gated {
            platform: TestPlatform::new(&server.transport(), false),
            gate: Arc::new(tokio::sync::Semaphore::new(0)),
            failing: Arc::new(Mutex::new(1)),
        };
        let (mut page, _tab) = page_of_a_tab(&worker, gated.clone());
        let leader = enter(&browser, LEADING[0]).await;
        let leaving = leader.worker.clone();
        let got = fake_leader(leader, said([0; 16]), None, "ana#8");
        let start = tokio::time::Instant::now();
        let opening = page.send(open_over(dir.path(), SERVER, true));
        // Its open fails while it follows a leader that does not answer, which then goes away.
        while got.lock().unwrap().is_empty() {
            quiet(&browser).await;
        }
        gated.gate.add_permits(1);
        while *gated.failing.lock().unwrap() > 0 {
            quiet(&browser).await;
        }
        quiet(&browser).await;
        leaving.end();
        // Without a leader, it gives up at 10 s, and at once: its open no longer waits.
        let late = Err(ClientError::InUse(
            "no tab served it within 10 s".to_string(),
        ));
        assert_eq!(page.reply(opening).await, late);
        let at = start.elapsed();
        assert!(
            at >= Duration::from_secs(10) && at < Duration::from_secs(11),
            "{at:?}"
        );
        let_go(&browser, &worker).await;
    });
}

#[test]
fn a_shutdown_once_the_open_failed_while_a_leader_that_does_not_answer_serves_the_tab_gives_the_open_its_error(
) {
    with_each_seed(true, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, _) = notes().await;
        let (worker, dir) = (browser.tab(), tempdir().unwrap());
        let gated = Gated {
            platform: TestPlatform::new(&server.transport(), false),
            gate: Arc::new(tokio::sync::Semaphore::new(0)),
            failing: Arc::new(Mutex::new(1)),
        };
        let (mut page, _tab) = page_of_a_tab(&worker, gated.clone());
        let leader = enter(&browser, LEADING[0]).await;
        let got = fake_leader(leader, said([0; 16]), None, "ana#8");
        let opening = page.send(open_over(dir.path(), SERVER, true));
        // Its open fails while it follows a leader that does not answer, and then the page shuts
        // down.
        while got.lock().unwrap().is_empty() {
            quiet(&browser).await;
        }
        gated.gate.add_permits(1);
        while *gated.failing.lock().unwrap() > 0 {
            quiet(&browser).await;
        }
        quiet(&browser).await;
        assert_eq!(page.call(Request::Shutdown).await, Ok(Answer::Done));
        let failed = Err(ClientError::Config("The open failed".to_string()));
        assert_eq!(page.reply(opening).await, failed);
        let_go(&browser, &worker).await;
    });
}

#[test]
fn the_10_s_of_an_open_run_only_while_the_tab_has_no_leader_and_go_on_once_its_leader_went_away() {
    with_each_seed(true, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, _) = notes().await;
        let (worker, dir) = (browser.tab(), tempdir().unwrap());
        let queued = Queued::new(&server.transport(), false);
        let (mut page, _tab) = page_of_a_tab(&worker, queued.clone());
        // A leader that does not answer, until another one enters at 12 s, which answers at once,
        // and the first goes away: the tab follows the other one.
        let leader = enter(&browser, LEADING[0]).await;
        let leaving = leader.worker.clone();
        let got = fake_leader(leader, said([0; 16]), None, "ana#8");
        let start = tokio::time::Instant::now();
        let opening = page.send(open_over(dir.path(), SERVER, true));
        while got.lock().unwrap().is_empty() {
            quiet(&browser).await;
        }
        tokio::time::sleep_until(start + Duration::from_secs(12)).await;
        let next = enter(&browser, 2).await;
        let other = fake_leader(next, said([0; 16]), Some(Duration::ZERO), "ana#9");
        leaving.end();
        let ana = Ok(Answer::ClientId(ClientId::new("ana#9").unwrap()));
        assert_eq!(page.reply(opening).await, ana);
        assert!(
            start.elapsed() >= Duration::from_secs(12),
            "{:?}",
            start.elapsed()
        );
        assert_eq!(*other.lock().unwrap(), [Request::ClientId]);
        assert!(!queued.was_cut());

        // Some 4 s without a leader, and then one that does not answer, which goes away at 20 s:
        // the open is `InUse` once the time without a leader, before and after, adds up to 10 s.
        let browser = TestBrowser::new(seeded(seed));
        let (worker, dir) = (browser.tab(), tempdir().unwrap());
        let queued = Queued::new(&server.transport(), false);
        let (mut page, _tab) = page_of_a_tab(&worker, queued.clone());
        let start = tokio::time::Instant::now();
        let opening = page.send(open_over(dir.path(), SERVER, true));
        tokio::time::sleep(Duration::from_secs(4)).await;
        let leader = enter(&browser, LEADING[0]).await;
        let leaving = leader.worker.clone();
        let got = fake_leader(leader, said([0; 16]), None, "ana#8");
        while got.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let found = start.elapsed();
        tokio::time::sleep_until(start + Duration::from_secs(20)).await;
        leaving.end();
        let late = Err(ClientError::InUse(
            "no tab served it within 10 s".to_string(),
        ));
        assert_eq!(page.reply(opening).await, late);
        let (at, due) = (start.elapsed(), Duration::from_secs(30) - found);
        assert!(
            at >= due && at < due + Duration::from_secs(1),
            "{at:?} {found:?}"
        );
        let_go(&browser, &worker).await;
        assert!(queued.was_cut() && !queued.opened_one());
    });
}

#[test]
fn the_10_s_without_a_leader_add_up_over_two_leaders_that_go_away() {
    with_each_seed(true, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, _) = notes().await;
        let (worker, dir) = (browser.tab(), tempdir().unwrap());
        let queued = Queued::new(&server.transport(), false);
        let (mut page, _tab) = page_of_a_tab(&worker, queued.clone());
        let start = tokio::time::Instant::now();
        let opening = page.send(open_over(dir.path(), SERVER, true));
        // A leader enters at 2 s, and another at 7 s; neither answers, and each goes away, at 5 s
        // and at 30 s. The test measures when the tab found each, and so how long it had one.
        let mut followed = Duration::ZERO;
        for (n, enters, leaves) in [(LEADING[0], 2, 5), (2, 7, 30)] {
            tokio::time::sleep_until(start + Duration::from_secs(enters)).await;
            let leader = enter(&browser, n).await;
            let leaving = leader.worker.clone();
            let got = fake_leader(leader, said([0; 16]), None, "ana#8");
            while got.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let found = start.elapsed();
            tokio::time::sleep_until(start + Duration::from_secs(leaves)).await;
            leaving.end();
            followed += Duration::from_secs(leaves) - found;
        }
        // Without a leader: until it found the first, between them, and after the second; 10 s in
        // all.
        let late = Err(ClientError::InUse(
            "no tab served it within 10 s".to_string(),
        ));
        assert_eq!(page.reply(opening).await, late);
        let (at, due) = (start.elapsed(), Duration::from_secs(10) + followed);
        assert!(
            at >= due && at < due + Duration::from_secs(1),
            "{at:?} {due:?}"
        );
        let_go(&browser, &worker).await;
        assert!(queued.was_cut() && !queued.opened_one());
    });
}

/// Once its page got the replies of the `open` and the `close` of `room_id`, which it sent while
/// its `Open` flew, in that order: both done, and the room ends closed, so a write on it is
/// `RoomClosed`.
async fn ends_closed(page: &mut TestPage, room_id: &RoomId, (open, close): (u64, u64)) {
    assert_eq!(page.reply(open).await, Ok(Answer::Done));
    assert_eq!(page.reply(close).await, Ok(Answer::Done));
    let write = Request::Table(
        notes_of(room_id),
        TableCall::Insert(new_note(2, "World").into()),
    );
    let closed = Err(ClientError::RoomClosed(room_id.clone()));
    assert_eq!(page.call(write).await, closed);
}

#[test]
fn the_commands_that_wait_while_the_open_flies_keep_their_order_to_a_leader_and_once_the_tab_leads()
{
    with_each_seed(false, |seed| async move {
        // To a leader whose client opens meanwhile.
        let browser = TestBrowser::new(seeded(seed));
        let (server, room_id) = notes().await;
        let dir = tempdir().unwrap();
        let gated = Gated {
            platform: TestPlatform::new(&server.transport(), false),
            gate: Arc::new(tokio::sync::Semaphore::new(0)),
            failing: Arc::default(),
        };
        let (mut leading, _leader) = page_of_a_tab(&browser.tab(), gated.clone());
        let leader = leading.send(open_over(dir.path(), SERVER, false));
        let (other, queued) = (tempdir().unwrap(), Queued::new(&server.transport(), false));
        let (mut page, _tab) = page_of_a_tab(&browser.tab(), queued.clone());
        let opening = page.send(open_over(other.path(), SERVER, true));
        let room = |call| Request::Room(room_id.clone(), call);
        let sent = (
            page.send(room(RoomCall::Open)),
            page.send(room(RoomCall::Close)),
        );
        quiet(&browser).await;
        gated.gate.add_permits(1);
        let opened = leading.reply(leader).await;
        assert_eq!(page.reply(opening).await, opened);
        ends_closed(&mut page, &room_id, sent).await;
        // To its own dispatcher, once the directory came.
        let browser = TestBrowser::new(seeded(seed));
        let (dir, queued) = (tempdir().unwrap(), Queued::new(&server.transport(), false));
        let (mut page, _tab) = page_of_a_tab(&browser.tab(), queued.clone());
        let opening = page.send(open_over(dir.path(), SERVER, true));
        let sent = (
            page.send(room(RoomCall::Open)),
            page.send(room(RoomCall::Close)),
        );
        quiet(&browser).await;
        queued.lock.add_permits(1);
        assert!(page.reply(opening).await.is_ok());
        ends_closed(&mut page, &room_id, sent).await;
    });
}

#[test]
fn the_keys_of_a_follower_go_to_the_engine_of_its_leader_with_what_came_next_to_them() {
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, _) = notes().await;
        let dir = tempdir().unwrap();
        let gated = Gated {
            platform: TestPlatform::new(&server.transport(), false),
            gate: Arc::new(tokio::sync::Semaphore::new(0)),
            failing: Arc::default(),
        };
        let (mut leading, _leader, keys) = keyed_page_of_a_tab(&browser.tab(), gated.clone());
        let leader = leading.send(open_over(dir.path(), SERVER, false));
        let (other, queued) = (tempdir().unwrap(), Queued::new(&server.transport(), false));
        let (mut page, _tab) = page_of_a_tab(&browser.tab(), queued.clone());
        let opening = page.send(open_over(other.path(), SERVER, true));
        let (a, b) = (
            RoomId::new("room-a").unwrap(),
            RoomId::new("room-b").unwrap(),
        );
        // A key while the `Open` flies without a leader, which goes to the engine of the tab at
        // once, and to the leader with its registry; and one once the tab follows the leader.
        let given = page.send_with(Request::Key(a.clone()), 7);
        quiet(&browser).await;
        assert_eq!(page.replied(given), Some(Ok(Answer::Done)));
        gated.gate.add_permits(1);
        let opened = leading.reply(leader).await;
        assert_eq!(page.reply(opening).await, opened);
        let keyed = page.send_with(Request::Key(b.clone()), 9);
        assert_eq!(page.reply(keyed).await, Ok(Answer::Done));
        // One that is not a key: its engine refuses it, and so does that of the leader, which
        // keeps the key it had.
        let refused = page.send_with(Request::Key(b.clone()), 0);
        let refused = page.reply(refused).await;
        assert!(
            matches!(refused, Err(ClientError::Config(_))),
            "{refused:?}"
        );
        assert_eq!(page.call(Request::ClientId).await, opened);
        assert_eq!((keys.of(&a), keys.of(&b)), (Some(7), Some(9)));
        // And the removal of one.
        let removing = page.call(Request::RemoveKey(a.clone()));
        assert_eq!(removing.await, Ok(Answer::Done));
        assert_eq!(page.call(Request::ClientId).await, opened);
        assert_eq!((keys.of(&a), keys.of(&b)), (None, Some(9)));
    });
}

#[test]
fn a_follower_whose_directory_comes_in_the_turn_of_the_reply_of_its_open_leads() {
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, room_id) = notes().await;
        let (dir, transport) = (tempdir().unwrap(), server.transport());
        let platform = TestPlatform::new(&transport, false);
        let (mut leader, _leader) = page_of_a_tab(&browser.tab(), platform);
        let opened = leader.call(open_over(dir.path(), SERVER, false)).await;
        let (worker, other) = (browser.tab(), tempdir().unwrap());
        let queued = Queued {
            tells_once_open: true,
            ..Queued::new(&server.transport(), false)
        };
        let (mut page, _tab) = page_of_a_tab(&worker, queued.clone());
        assert_eq!(
            page.call(open_over(other.path(), SERVER, true)).await,
            opened
        );
        let room = page.call(Request::Room(room_id.clone(), RoomCall::Open));
        assert_eq!(room.await, Ok(Answer::Done));
        // A write in flight with the leader, whose commit has no reply.
        let mut commit = transport.hold_next_reply(ClientMessageKind::Commit);
        let insert = TableCall::Insert(new_note(2, "Hi").into());
        let writing = page.send(Request::Table(notes_of(&room_id), insert));
        commit.replied().await;
        // The platform tells that the directory came once it opened the client: the reply of the
        // open is there in the same turn. The tab stops following its leader, whose write ends
        // `OutcomeUnknown`, and leads, and restores its room.
        queued.lock.add_permits(1);
        let unknown = Err(ClientError::OutcomeUnknown);
        assert_eq!(page.reply(writing).await, unknown);
        while worker.kept() != (2, 1) {
            quiet(&browser).await;
        }
        let own = Ok(Answer::ClientId(queued.platform.opened().client_id()));
        assert_eq!(page.call(Request::ClientId).await, own);
        assert_ne!(own, opened);
        assert!(is_open(&mut page, &room_id).await);
    });
}

#[test]
fn a_command_that_waited_and_does_not_decode_is_config_with_its_id_once_the_tab_leads() {
    // Without a leader, nothing goes between the tabs: one order suffices.
    bounded(true, || async {
        let browser = TestBrowser::new(seeded(0));
        let (server, room_id) = notes().await;
        let dir = tempdir().unwrap();
        let queued = Queued::new(&server.transport(), false);
        let (mut page, _tab) = page_of_a_tab(&browser.tab(), queued.clone());
        let opening = page.send(open_over(dir.path(), SERVER, true));
        // A write longer than the most of a command waits, as it would go to a leader, and then
        // a command that decodes.
        let row = new_note(2, &"a".repeat(MAX_COMMAND_BYTES));
        let long = page.send(Request::Table(
            notes_of(&room_id),
            TableCall::Insert(row.into()),
        ));
        let asking = page.send(Request::ClientId);
        queued.lock.add_permits(1);
        let opened = page.reply(opening).await;
        assert!(matches!(opened, Ok(Answer::ClientId(_))), "{opened:?}");
        let Err(ClientError::Config(why)) = page.reply(long).await else {
            panic!("No `Config`");
        };
        assert!(why.starts_with("The command does not decode: "), "{why}");
        assert_eq!(page.reply(asking).await, opened);
    });
}

// ---------------------------------------------------------------------------------------------
// A follower that says goodbye, and the leader that goes away

/// A follower whose page shuts down while its leader is busy: with a write on B whose commit has
/// no reply, and fails, so that a write that still ran would send it again, and the discard of A,
/// which waits in the stop of the worker of A for its last acknowledgement, held, and which its
/// farewell waits for; then the leader answers the farewell, or, with `goes`, goes away first,
/// as a Worker that ends. Another follower stays.
async fn a_farewell_to_a_busy_leader(seed: u64, goes: bool) {
    let browser = TestBrowser::new(seeded(seed));
    let (server, a, b) = two_rooms().await;
    let transport = server.transport();
    let (leading, dir) = (browser.tab(), tempdir().unwrap());
    let platform = TestPlatform::new(&transport, false);
    let (mut leader, _leader) = page_of_a_tab(&leading, platform);
    let opened = leader.call(open_over(dir.path(), SERVER, false)).await;
    let alone = leading.kept();
    let mut followers = Vec::new();
    for _ in 0..2 {
        let (worker, dir) = (browser.tab(), tempdir().unwrap());
        let queued = Queued::new(&transport, false);
        let (mut page, tab) = page_of_a_tab(&worker, queued.clone());
        assert_eq!(page.call(open_over(dir.path(), SERVER, true)).await, opened);
        followers.push((page, tab, worker, dir, queued));
    }
    let (page, _, worker, _, queued) = &mut followers[0];
    let room = |room_id: &RoomId, call| Request::Room(room_id.clone(), call);
    let insert = |room_id: &RoomId, number| {
        let row = new_note(number, "Hi");
        Request::Table(notes_of(room_id), TableCall::Insert(row.into()))
    };
    for room_id in [&a, &b] {
        let opening = page.call(room(room_id, RoomCall::Open));
        assert_eq!(opening.await, Ok(Answer::Done));
    }
    assert!(is_open(&mut leader, &b).await);
    // Two subscriptions: the page confirms the first value of one, and not that of the other.
    let mut subscriptions = Vec::new();
    for number in [1, 2] {
        let watch = Request::Watch(notes_of(&b), Watch::Row(key(number, PERSON).into()));
        let Ok(Answer::Subscription(subscription)) = page.call(watch).await else {
            panic!("No subscription");
        };
        let value = Notice::Value {
            tab: TAB,
            subscription,
            value: Ok(Answer::Row(None)),
        };
        assert_eq!(page.notice().await, value);
        subscriptions.push(subscription);
    }
    let [confirmed, unconfirmed] = subscriptions[..] else {
        unreachable!()
    };
    let confirm = page.call(Request::Confirm(confirmed));
    assert_eq!(confirm.await, Ok(Answer::Done));
    // A write on A, so that its worker acknowledges its head as it stops; the write on B; the
    // discard of A; and the shutdown.
    let written = page.call(insert(&a, 3)).await;
    assert_eq!(written, Ok(Answer::Key(key(3, PERSON))));
    failing_commits(&transport);
    let before = commits(&transport).len();
    let mut commit = transport.hold_next_reply(ClientMessageKind::Commit);
    let writing = page.send(insert(&b, 4));
    commit.replied().await;
    let mut ack = transport.hold_next_reply(ClientMessageKind::Ack);
    let discarding = page.send(room(&a, RoomCall::Discard));
    ack.replied().await;
    let shutdown = page.send(Request::Shutdown);
    // What the page sends meanwhile, another shutdown too, waits for the farewell, and nothing
    // ends before its reply.
    let waited = [
        page.send(room(&b, RoomCall::Status)),
        page.send(insert(&b, 5)),
    ];
    let again = page.send(Request::Shutdown);
    quiet(&browser).await;
    page.came();
    let (early, notices) = (&page.early, &page.notices);
    assert!(
        early.is_empty() && notices.is_empty(),
        "{early:?} {notices:?}"
    );
    let ack = if goes {
        leading.end();
        Some(ack)
    } else {
        ack.release();
        None
    };
    // The discard answers before the farewell, and with the leader gone, it may have run, as
    // the write may have: then the shutdown answers, and what waited is `RoomClosed`, unsent.
    let replied = [discarding, writing, shutdown, waited[0], waited[1], again];
    while replied
        .iter()
        .any(|id| !page.early.iter().any(|reply| reply.id == *id))
    {
        page.take().await;
    }
    let at = |id| page.early.iter().position(|reply| reply.id == id).unwrap();
    assert!(goes || at(discarding) < at(writing), "{:?}", page.early);
    assert!(at(writing) < at(shutdown), "{:?}", page.early);
    assert!(replied[3..].iter().all(|id| at(writing) < at(*id)));
    let unknown = Err(ClientError::OutcomeUnknown);
    let discarded = if goes {
        unknown.clone()
    } else {
        Ok(Answer::Done)
    };
    assert_eq!(page.reply(discarding).await, discarded);
    assert_eq!(page.reply(writing).await, unknown);
    assert_eq!(page.reply(shutdown).await, Ok(Answer::Done));
    for id in waited {
        assert_eq!(
            page.reply(id).await,
            Err(ClientError::RoomClosed(b.clone()))
        );
    }
    assert_eq!(page.reply(again).await, Ok(Answer::Done));
    // Its subscriptions end: one at once, the other once its value is confirmed.
    let ended = |subscription| Notice::Ended {
        tab: TAB,
        subscription,
    };
    assert_eq!(page.notice().await, ended(confirmed));
    let confirm = page.call(Request::Confirm(unconfirmed));
    assert_eq!(confirm.await, Ok(Answer::Done));
    assert_eq!(page.notice().await, ended(unconfirmed));
    // The tab let go of the directory, and opened nothing; its write sent no other attempt.
    let_go(&browser, worker).await;
    assert!(!queued.opened_one());
    drop((commit, ack));
    transport.settled().await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    transport.settled().await;
    assert_eq!(commits(&transport).len(), before + 1);
    if goes {
        return;
    }
    // The leader let go of what was of the tab, its registration and its room B, and serves the
    // other one.
    while leading.kept() != (alone.0 + 1, alone.1 + 1) {
        quiet(&browser).await;
    }
    assert!(!is_open(&mut leader, &b).await);
    let (other, ..) = &mut followers[1];
    assert_eq!(other.call(Request::ClientId).await, opened);
}

#[test]
fn the_shutdown_of_a_follower_with_a_busy_leader_ends_its_write_unknown_only_with_the_reply_to_its_farewell(
) {
    with_each_seed(false, |seed| a_farewell_to_a_busy_leader(seed, false));
}

#[test]
fn the_shutdown_of_a_follower_with_a_busy_leader_ends_its_write_unknown_also_with_threads() {
    with_each_seed_on(PER_SEED, Runtime::Threads(4), |seed| {
        a_farewell_to_a_busy_leader(seed, false)
    });
}

#[test]
fn the_shutdown_of_a_follower_whose_busy_leader_goes_away_before_its_farewell_ends_its_write_unknown_with_its_lock(
) {
    with_each_seed(false, |seed| a_farewell_to_a_busy_leader(seed, true));
}

/// A leader that goes away, as a Worker that ends, with a write of a follower whose commit has no
/// reply, and fails, so that a write that still ran would send it again, an open of a room whose
/// registration has none, and a subscription; and the first of the queue of the lock, which leads
/// then, and another follower, which follows it.
async fn a_leader_that_goes_away(seed: u64) {
    let browser = TestBrowser::new(seeded(seed));
    let (server, a, b) = two_rooms().await;
    let transport = server.transport();
    let dir = tempdir().unwrap();
    let platform = TestPlatform::new(&transport, false);
    let (mut leading, leader) = page_of_a_tab(&browser.tab(), platform);
    let opened = leading.call(open_over(dir.path(), SERVER, false)).await;
    let mut tabs = Vec::new();
    for _ in 0..2 {
        let (worker, dir) = (browser.tab(), tempdir().unwrap());
        let queued = Queued::new(&transport, false);
        let (mut page, tab) = page_of_a_tab(&worker, queued.clone());
        assert_eq!(page.call(open_over(dir.path(), SERVER, true)).await, opened);
        let room = page.call(Request::Room(a.clone(), RoomCall::Open));
        assert_eq!(room.await, Ok(Answer::Done));
        tabs.push((page, tab, worker, dir, queued));
    }
    let (page, _, _, _, queued) = &mut tabs[0];
    // Its key is of values of the page, which the leader resolves, and the next leader again.
    let key = PageKey::new()
        .with("number", PageValue::Number(1.0))
        .with("author", PageValue::String(PERSON.to_string()));
    let watch = Request::Watch(notes_of(&a), Watch::Row(key));
    let Ok(Answer::Subscription(subscription)) = page.call(watch).await else {
        panic!("No subscription");
    };
    let value = |value| Notice::Value {
        tab: TAB,
        subscription,
        value,
    };
    assert_eq!(page.notice().await, value(Ok(Answer::Row(None))));
    let confirm = page.call(Request::Confirm(subscription));
    assert_eq!(confirm.await, Ok(Answer::Done));
    failing_commits(&transport);
    let before = commits(&transport).len();
    let mut commit = transport.hold_next_reply(ClientMessageKind::Commit);
    let insert = Request::Table(notes_of(&a), TableCall::Insert(new_note(2, "Hi").into()));
    let writing = page.send(insert);
    commit.replied().await;
    let mut registering = transport.hold_next_reply(ClientMessageKind::RegisterClient);
    let opening = page.send(Request::Room(b.clone(), RoomCall::Open));
    registering.replied().await;
    // The leader goes away: the write may have run, and the open goes again to the next leader;
    // the subscription lives on, without a leader.
    drop(leader.lock().unwrap().take());
    assert_eq!(page.reply(writing).await, Err(ClientError::OutcomeUnknown));
    quiet(&browser).await;
    page.came();
    assert!(page.notices.is_empty());
    assert_eq!(page.replied(opening), None);
    // The first of the queue gets the directory: it opens its client and leads, and restores
    // there what its page had: A, and then its subscription, with its id, whose value is the
    // one that the page has, and does not come again; the open of B goes again, and what its
    // page sends meanwhile waits for it.
    queued.lock.add_permits(1);
    let led = page.call(Request::ClientId).await;
    let own = queued.platform.opened().client_id();
    assert_eq!(led, Ok(Answer::ClientId(own)));
    assert_eq!(page.reply(opening).await, Ok(Answer::Done));
    watches_in(&browser, page, &a, 1).await;
    assert!(is_open(page, &b).await);
    quiet(&browser).await;
    page.came();
    assert!(page.notices.is_empty());
    let unwatch = page.call(Request::Unwatch(subscription));
    assert_eq!(unwatch.await, Ok(Answer::Done));
    watches_in(&browser, page, &a, 0).await;
    // The other follows it, once it searched on, and opens nothing: its room is restored there.
    let (page, _, worker, _, queued) = &mut tabs[1];
    while worker.asked() != (4, 3) {
        quiet(&browser).await;
    }
    assert_eq!(page.call(Request::ClientId).await, led);
    assert!(is_open(page, &a).await);
    assert!(!queued.opened_one());
    // The write sent no attempt after it ended: those it sent are of one mutation id.
    drop((commit, registering));
    transport.settled().await;
    let sent = commits(&transport)[before..].to_vec();
    let ids = sent.iter().map(|(id, _)| *id).collect::<HashSet<_>>();
    assert!(ids.len() <= 1, "{sent:?}");
}

#[test]
fn once_its_leader_went_away_a_follower_ends_its_write_unknown_and_the_next_in_the_queue_leads_and_restores_its_room_its_watch_and_its_open(
) {
    with_each_seed(false, a_leader_that_goes_away);
}

#[test]
fn once_its_leader_went_away_a_follower_ends_its_write_unknown_and_the_next_in_the_queue_leads_and_restores_also_with_threads(
) {
    with_each_seed_on(PER_SEED, Runtime::Threads(4), a_leader_that_goes_away);
}

#[test]
fn what_the_front_ended_once_its_leader_went_away_before_the_tab_took_it_goes_to_no_leader() {
    with_each_seed_on(PER_SEED, Runtime::Threads(4), |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, room_id) = notes().await;
        let transport = server.transport();
        let dir = tempdir().unwrap();
        let leading = browser.tab();
        let platform = TestPlatform::new(&transport, false);
        let (mut leader, _leader) = page_of_a_tab(&leading, platform);
        let opened = leader.call(open_over(dir.path(), SERVER, false)).await;
        // A follower whose page, once `holding`, takes the reply of a command that the front
        // answers itself, and then, before the front sends the command on, has the leader go away
        // and waits until the front ended what it sent the leader: until its write in flight is
        // `OutcomeUnknown`.
        let (worker, other) = (browser.tab(), tempdir().unwrap());
        let tab = Tabbed::default();
        let sending = Arc::clone(&tab);
        let (mut page, publish) = TestPage::new(move |command, beside| {
            if let Some(tab) = sending.lock().unwrap().as_ref() {
                tab.take(command, beside);
            }
        });
        let holding = Arc::new(AtomicBool::new(false));
        let (held, going) = (Arc::clone(&holding), leading.clone());
        let (ended, ending) = std::sync::mpsc::channel();
        let ending = Mutex::new(ending);
        let hooked = move |message: Message| {
            let (last, done) = match &message {
                Message::Reply(reply) => (
                    reply.result == Err(ClientError::OutcomeUnknown),
                    reply.result == Ok(Answer::Done),
                ),
                Message::Notice(_) => (false, false),
            };
            publish(message);
            if last {
                ended.send(()).unwrap_or_default();
            }
            if done && held.swap(false, Ordering::SeqCst) {
                going.end();
                let end = || ending.lock().unwrap().recv_timeout(PER_SEED);
                tokio::task::block_in_place(end).expect("The front did not end what it sent");
            }
        };
        let engine = Arc::new(TestKeys::default()) as Arc<dyn Keys<u32>>;
        let queued = Queued::new(&transport, false);
        let built = Tab::new(worker.clone(), engine, queued.clone(), names, hooked);
        *tab.lock().unwrap() = Some(built);
        let opening = page.call(open_over(other.path(), SERVER, true));
        assert_eq!(opening.await, opened);
        let room = page.call(Request::Room(room_id.clone(), RoomCall::Open));
        assert_eq!(room.await, Ok(Answer::Done));
        let watch = Request::Watch(notes_of(&room_id), Watch::Row(key(1, PERSON).into()));
        let Ok(Answer::Subscription(subscription)) = page.call(watch).await else {
            panic!("No subscription");
        };
        let value = |value| Notice::Value {
            tab: TAB,
            subscription,
            value,
        };
        assert_eq!(page.notice().await, value(Ok(Answer::Row(None))));
        // A write whose commit has no reply, in flight.
        let mut commit = transport.hold_next_reply(ClientMessageKind::Commit);
        let insert = Request::Table(
            notes_of(&room_id),
            TableCall::Insert(new_note(2, "Hi").into()),
        );
        let writing = page.send(insert);
        commit.replied().await;
        // Its confirmation, which the front answers and then sends on: the leader went away in
        // between, and the front ended what it sent the leader, but not the confirmation, which
        // the tab drops.
        holding.store(true, Ordering::SeqCst);
        let confirming = page.send(Request::Confirm(subscription));
        assert_eq!(page.reply(confirming).await, Ok(Answer::Done));
        assert_eq!(page.reply(writing).await, Err(ClientError::OutcomeUnknown));
        // The next leader gets the restoration (the room, and once it answered, the subscription)
        // and what the page sends afterwards, but neither the write nor the confirmation; the
        // value of the subscription, the one that the page has, does not come again, and the
        // front confirms it there at once.
        let next = enter(&browser, 2).await;
        let next_got = fake_leader(next, said([0; 16]), Some(Duration::ZERO), "ana#9");
        let ana = Ok(Answer::ClientId(ClientId::new("ana#9").unwrap()));
        assert_eq!(page.call(Request::ClientId).await, ana);
        while next_got.lock().unwrap().len() < 4 {
            quiet(&browser).await;
        }
        quiet(&browser).await;
        let got = next_got.lock().unwrap().clone();
        let restored = [
            Request::Room(room_id.clone(), RoomCall::Open),
            Request::ClientId,
            Request::Watch(notes_of(&room_id), Watch::Row(key(1, PERSON).into())),
        ];
        assert_eq!(got[..3], restored, "{got:?}");
        assert!(matches!(got[3..], [Request::Confirm(_)]), "{got:?}");
        page.came();
        assert!(page.notices.is_empty());
        assert!(!queued.opened_one());
        drop(commit);
    });
}

#[test]
fn a_command_that_the_page_sends_as_its_tab_learns_that_the_leader_went_away_goes_once_to_the_next_leader(
) {
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, _) = notes().await;
        let transport = server.transport();
        let dir = tempdir().unwrap();
        let leading = browser.tab();
        let platform = TestPlatform::new(&transport, false);
        let (mut leader, _leader) = page_of_a_tab(&leading, platform);
        let opened = leader.call(open_over(dir.path(), SERVER, false)).await;
        let (worker, other) = (browser.tab(), tempdir().unwrap());
        let queued = Queued::new(&transport, false);
        let (mut page, tab) = page_of_a_tab(&worker, queued.clone());
        assert_eq!(
            page.call(open_over(other.path(), SERVER, true)).await,
            opened
        );
        // Its page sends a command as the tab learns that the leader went away, in the same turn,
        // before the tab ends what it sent the leader: the front has it, and goes to send it
        // again, and the tab has it in its queue, not yet taken, which it drops.
        let late = 1000;
        worker.when_shared_comes(move || {
            let request = Request::ClientId;
            let command = Command {
                tab: TAB,
                id: late,
                request,
            };
            tab.lock().unwrap().as_ref().unwrap().take(command, 0);
        });
        leading.end();
        let next = enter(&browser, 2).await;
        let next_got = fake_leader(next, said([0; 16]), Some(Duration::ZERO), "ana#9");
        let ana = Ok(Answer::ClientId(ClientId::new("ana#9").unwrap()));
        assert_eq!(page.reply(late).await, ana);
        quiet(&browser).await;
        assert_eq!(*next_got.lock().unwrap(), [Request::ClientId]);
        page.came();
        assert!(page.early.is_empty() && page.notices.is_empty());
        assert!(!queued.opened_one());
    });
}

#[test]
fn what_goes_again_to_the_next_leader_goes_first_also_past_the_most_commands_that_wait() {
    // Some 1.5 s a seed on Linux, some 10 s on the Windows runner of the CI: a limit of its own.
    let one = Runtime::One { paused: false };
    with_seeds_on(
        0..8,
        Duration::from_secs(60),
        one,
        goes_again_first_past_the_most_that_wait,
    );
}

/// A follower whose two leaders go away, with 1020 commands in flight with the second, and 10 that
/// wait for the restoration of their room: those go again, before the 10 and past the 1024
/// commands that wait at most, and the third leader answers each.
async fn goes_again_first_past_the_most_that_wait(seed: u64) {
    let browser = TestBrowser::new(seeded(seed));
    let (server, room_id) = notes().await;
    let transport = server.transport();
    let ana = |n| Ok(Answer::ClientId(ClientId::new(format!("ana#{n}")).unwrap()));
    // A leader that answers the `ClientId` of the `Open` and the `room` of A.
    let first = enter(&browser, 1).await;
    let worker = first.worker.clone();
    let mut asked = false;
    let answers = move |request: &Request, _| match request {
        Request::ClientId if !std::mem::replace(&mut asked, true) => Some(ana(1)),
        Request::Room(..) => Some(Ok(Answer::Done)),
        _ => None,
    };
    fake_leader_with(first, said([0; 16]), Duration::ZERO, answers);
    let mut tab = Queuing::new(&browser, Queued::new(&transport, false));
    assert_eq!(tab.open(Freshness::Manual).await, ana(1));
    let page = &mut tab.page;
    let opening = page.call(Request::Room(room_id.clone(), RoomCall::Open));
    assert_eq!(opening.await, Ok(Answer::Done));
    // It goes away, and the next one answers nothing: once it has the restoration of A, 10 reads
    // of A wait for it, and 1020 `ClientId` go to it.
    worker.end();
    let second = enter(&browser, 2).await;
    let worker = second.worker.clone();
    let got = fake_leader_with(second, said([0; 16]), Duration::ZERO, |_, _| None);
    while got.lock().unwrap().is_empty() {
        quiet(&browser).await;
    }
    let get = Request::Table(notes_of(&room_id), TableCall::Get(key(1, PERSON).into()));
    let reads = Vec::from_iter((0..10).map(|_| page.send(get.clone())));
    let asks = Vec::from_iter((0..1020).map(|_| page.send(Request::ClientId)));
    while got.lock().unwrap().len() < 1 + asks.len() {
        quiet(&browser).await;
    }
    // That one goes away too: the 1020 go again, with the reads, past the 1024 commands that wait
    // at most; one more is `InUse` at once.
    worker.end();
    quiet(&browser).await;
    let full = "too many commands wait for a tab that serves them".to_string();
    let more = page.call(Request::ClientId).await;
    assert_eq!(more, Err(ClientError::InUse(full)));
    // The page closes A, which the front answers without a leader: the reads wait for no
    // restoration, and the next one gets them behind what goes again, and answers each.
    let closing = page.call(Request::Room(room_id.clone(), RoomCall::Close));
    assert_eq!(closing.await, Ok(Answer::Done));
    let third = enter(&browser, 3).await;
    let answers = move |request: &Request, _| match request {
        Request::Table(..) => Some(Ok(Answer::Row(None))),
        _ => Some(ana(3)),
    };
    let got = fake_leader_with(third, said([0; 16]), Duration::ZERO, answers);
    for id in &asks {
        assert_eq!(page.reply(*id).await, ana(3));
    }
    for id in &reads {
        assert_eq!(page.reply(*id).await, Ok(Answer::Row(None)));
    }
    let asked = asks.iter().map(|_| Request::ClientId);
    let order = Vec::from_iter(asked.chain(reads.iter().map(|_| get.clone())));
    assert_eq!(*got.lock().unwrap(), order);
}

#[test]
fn once_its_leader_went_away_each_command_of_a_follower_waits_10_s_and_one_of_another_person_is_in_use_once_found(
) {
    with_each_seed(true, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, room_id) = notes().await;
        let (worker, dir) = (browser.tab(), tempdir().unwrap());
        let queued = Queued::new(&server.transport(), false);
        let (mut page, _tab) = page_of_a_tab(&worker, queued.clone());
        let ana = |id| Ok(Answer::ClientId(ClientId::new(id).unwrap()));
        let leader = enter(&browser, LEADING[0]).await;
        let leaving = leader.worker.clone();
        let first_got = fake_leader(leader, said([0; 16]), Some(Duration::ZERO), "ana#8");
        let opening = page.call(open_over(dir.path(), SERVER, true));
        assert_eq!(opening.await, ana("ana#8"));
        // The leader goes away; once the tab knows it, it searches on, and what its page sends
        // waits 10 s since it came, and then is `InUse`, unsent.
        leaving.end();
        while worker.kept() != (2, 1) {
            quiet(&browser).await;
        }
        let start = tokio::time::Instant::now();
        let first = page.send(Request::ClientId);
        tokio::time::sleep(Duration::from_secs(4)).await;
        let write = |number| {
            let row = new_note(number, "Hi");
            Request::Table(notes_of(&room_id), TableCall::Insert(row.into()))
        };
        let second = page.send(write(2));
        let late = Err(ClientError::InUse(
            "no tab served it within 10 s".to_string(),
        ));
        for (id, due) in [(first, 10), (second, 14)] {
            assert_eq!(page.reply(id).await, late);
            let at = start.elapsed();
            let (due, then) = (Duration::from_secs(due), Duration::from_secs(due + 1));
            assert!(at >= due && at < then, "{at:?}");
        }
        // With a leader of another person, what waits is `InUse` once the tab finds it, unsent.
        let other = enter(&browser, 3).await;
        let refusing = other.worker.clone();
        let eve = Discovery {
            person: "eve".to_string(),
            ..said([0; 16])
        };
        let eve_got = fake_leader(other, eve, Some(Duration::ZERO), "eve#1");
        let third = page.send(Request::ClientId);
        let why = "The tab that holds the directory is not compatible: it is of the person eve";
        assert_eq!(
            page.reply(third).await,
            Err(ClientError::InUse(why.to_string()))
        );
        refusing.end();
        tokio::time::sleep(Duration::from_secs(3)).await;
        quiet(&browser).await;
        assert!(!queued.was_cut());
        // With a leader of its person again, what comes goes to it.
        let next = enter(&browser, 2).await;
        let ending = next.worker.clone();
        let next_got = fake_leader(next, said([0; 16]), Some(Duration::ZERO), "ana#9");
        assert_eq!(page.call(Request::ClientId).await, ana("ana#9"));
        assert_eq!(*first_got.lock().unwrap(), [Request::ClientId]);
        assert!(eve_got.lock().unwrap().is_empty());
        // Without a leader, the shutdown answers at once, and what waits is `RoomClosed`, unsent.
        ending.end();
        while worker.kept() != (2, 1) {
            quiet(&browser).await;
        }
        let waited = page.send(write(3));
        assert_eq!(page.call(Request::Shutdown).await, Ok(Answer::Done));
        let closed = Err(ClientError::RoomClosed(room_id.clone()));
        assert_eq!(page.reply(waited).await, closed);
        assert_eq!(*next_got.lock().unwrap(), [Request::ClientId]);
        let_go(&browser, &worker).await;
        assert!(queued.was_cut() && !queued.opened_one());
    });
}

#[test]
fn once_its_leader_went_away_a_follower_stays_in_the_queue_past_one_of_another_person_and_what_waits_for_its_open_has_no_10_s(
) {
    with_each_seed(true, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, _) = notes().await;
        let (worker, dir) = (browser.tab(), tempdir().unwrap());
        // Its open, once it got the lock, waits for `held` before it opens the client.
        let held = Arc::new(tokio::sync::Semaphore::new(0));
        let queued = Queued::held(&server.transport(), &held);
        let (mut page, _tab) = page_of_a_tab(&worker, queued.clone());
        page.wait = Duration::from_secs(3600);
        let leader = enter(&browser, LEADING[0]).await;
        let leaving = leader.worker.clone();
        let _got = fake_leader(leader, said([0; 16]), Some(Duration::ZERO), "ana#8");
        let opening = page.call(open_over(dir.path(), SERVER, true));
        let ana = Ok(Answer::ClientId(ClientId::new("ana#8").unwrap()));
        assert_eq!(opening.await, ana);
        leaving.end();
        while worker.kept() != (2, 1) {
            quiet(&browser).await;
        }
        // A leader of another person: what waits is `InUse`, and the tab stays in the queue.
        let other = enter(&browser, 3).await;
        let refusing = other.worker.clone();
        let eve = Discovery {
            person: "eve".to_string(),
            ..said([0; 16])
        };
        let eve_got = fake_leader(other, eve, Some(Duration::ZERO), "eve#1");
        let asked = page.send(Request::ClientId);
        let why = "The tab that holds the directory is not compatible: it is of the person eve";
        assert_eq!(
            page.reply(asked).await,
            Err(ClientError::InUse(why.to_string()))
        );
        refusing.end();
        tokio::time::sleep(Duration::from_secs(3)).await;
        quiet(&browser).await;
        assert!(!queued.was_cut());
        // The directory comes: what the page sends waits for the open, past 10 s, and then goes
        // to the dispatcher of the tab, which leads.
        queued.lock.add_permits(1);
        quiet(&browser).await;
        let asking = page.send(Request::ClientId);
        tokio::time::sleep(Duration::from_secs(30)).await;
        quiet(&browser).await;
        assert_eq!(page.replied(asking), None);
        held.add_permits(1);
        let led = page.reply(asking).await;
        let own = queued.platform.opened().client_id();
        assert_eq!(led, Ok(Answer::ClientId(own)));
        assert!(eve_got.lock().unwrap().is_empty());
        assert!(!queued.was_cut());
    });
}

#[test]
fn once_its_leader_went_away_a_key_goes_to_the_registry_at_once_and_to_the_engine_of_the_next_leader(
) {
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, room_id) = notes().await;
        let transport = server.transport();
        let dir = tempdir().unwrap();
        let platform = TestPlatform::new(&transport, false);
        let (mut leading, leader) = page_of_a_tab(&browser.tab(), platform);
        let opened = leading.call(open_over(dir.path(), SERVER, false)).await;
        // The first of the queue of the lock, with the keys of the engine of its Worker, and
        // another tab, each following the leader.
        let (first, first_dir) = (browser.tab(), tempdir().unwrap());
        let queued = Queued::new(&transport, false);
        let (mut next, _next, keys) = keyed_page_of_a_tab(&first, queued.clone());
        let opening = next.call(open_over(first_dir.path(), SERVER, true));
        assert_eq!(opening.await, opened);
        let (worker, other) = (browser.tab(), tempdir().unwrap());
        let (mut page, _tab) = page_of_a_tab(&worker, Queued::new(&transport, false));
        let opening = page.call(open_over(other.path(), SERVER, true));
        assert_eq!(opening.await, opened);
        // The leader goes away; once the other tab knows it, the key that its page gives goes to
        // its registry at once, with what came next to it.
        drop(leader.lock().unwrap().take());
        while worker.kept() != (2, 1) {
            quiet(&browser).await;
        }
        let keyed = page.send_with(Request::Key(room_id.clone()), 7);
        assert_eq!(page.reply(keyed).await, Ok(Answer::Done));
        // The first of the queue gets the lock, and leads: the key goes to its engine, before
        // what waited.
        queued.lock.add_permits(1);
        let led = next.call(Request::ClientId).await;
        let own = queued.platform.opened().client_id();
        assert_eq!(led, Ok(Answer::ClientId(own)));
        assert_eq!(page.call(Request::ClientId).await, led);
        assert_eq!(keys.of(&room_id), Some(7));
    });
}

/// The leader, and the first of the queue of the lock, with the keys of the engine of its Worker,
/// which gives the key 7 of the room while it follows the leader; unless `leads`, another tab
/// follows the leader too. The leader goes away; once the tab of the test (the first of the queue,
/// with `leads`, or else the other tab) knows it, its page removes the key of the room, which its
/// front answers at once. The first of the queue gets the lock, and leads, and the other tab
/// follows it: its engine has the key of the room no more.
async fn a_removal_without_a_leader(seed: u64, leads: bool) {
    let browser = TestBrowser::new(seeded(seed));
    let (server, room_id) = notes().await;
    let transport = server.transport();
    let dir = tempdir().unwrap();
    let platform = TestPlatform::new(&transport, false);
    let (mut leading, leader) = page_of_a_tab(&browser.tab(), platform);
    let opened = leading.call(open_over(dir.path(), SERVER, false)).await;
    let (first, first_dir) = (browser.tab(), tempdir().unwrap());
    let queued = Queued::new(&transport, false);
    let (mut next, _next, keys) = keyed_page_of_a_tab(&first, queued.clone());
    let opening = next.call(open_over(first_dir.path(), SERVER, true));
    assert_eq!(opening.await, opened);
    let mut other = None;
    if !leads {
        let (worker, dir) = (browser.tab(), tempdir().unwrap());
        let (mut page, tab) = page_of_a_tab(&worker, Queued::new(&transport, false));
        assert_eq!(page.call(open_over(dir.path(), SERVER, true)).await, opened);
        other = Some((page, tab, worker, dir));
    }
    let keyed = next.send_with(Request::Key(room_id.clone()), 7);
    assert_eq!(next.reply(keyed).await, Ok(Answer::Done));
    assert_eq!(keys.of(&room_id), Some(7));
    drop(leader.lock().unwrap().take());
    {
        let (page, worker) = match &mut other {
            Some((page, _, worker, _)) => (page, &*worker),
            None => (&mut next, &first),
        };
        while worker.kept() != (2, 1) {
            quiet(&browser).await;
        }
        let removing = page.send(Request::RemoveKey(room_id.clone()));
        assert_eq!(page.reply(removing).await, Ok(Answer::Done));
    }
    queued.lock.add_permits(1);
    let led = next.call(Request::ClientId).await;
    let own = queued.platform.opened().client_id();
    assert_eq!(led, Ok(Answer::ClientId(own)));
    if let Some((page, ..)) = &mut other {
        assert_eq!(page.call(Request::ClientId).await, led);
    }
    quiet(&browser).await;
    assert_eq!(keys.of(&room_id), None);
}

#[test]
fn once_its_leader_went_away_a_removal_of_a_key_goes_to_the_registry_at_once_and_to_the_engine_of_the_next_leader(
) {
    with_each_seed(false, |seed| a_removal_without_a_leader(seed, false));
}

#[test]
fn once_its_leader_went_away_a_removal_of_a_key_goes_to_the_engine_of_the_tab_which_leads_without_it(
) {
    with_each_seed(false, |seed| a_removal_without_a_leader(seed, true));
}

#[test]
fn once_its_leader_went_away_a_removal_of_a_key_goes_to_the_next_leader_before_a_write_of_its_room_that_waited(
) {
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let server = TestServer::new();
        let s = server.create_room_with("room-s", "secrets", secrets_schema());
        let s = s.await;
        let transport = server.transport();
        let dir = tempdir().unwrap();
        let platform = TestPlatform::new(&transport, false);
        let (mut leading, leader) = page_of_a_tab(&browser.tab(), platform);
        let opened = leading.call(open_over(dir.path(), SERVER, false)).await;
        // The first of the queue of the lock, whose client, once it leads, has S open and
        // encrypts with the keys of the engine of its Worker; it gives the key 7 of S while it
        // follows the leader.
        let keyed = Keyed::default();
        let mut queued = Queued::new(&transport, false);
        queued.platform = queued.platform.encrypting(keyed.clone()).opening(&s);
        let (first, first_dir) = (browser.tab(), tempdir().unwrap());
        let (mut next, _next) = page_of_a_tab_with(&first, &keyed.keys, queued.clone());
        let opening = next.call(open_over(first_dir.path(), SERVER, true));
        assert_eq!(opening.await, opened);
        let given = next.send_with(Request::Key(s.clone()), 7);
        assert_eq!(next.reply(given).await, Ok(Answer::Done));
        assert_eq!(keyed.keys.of(&s), Some(7));
        // Another tab, which follows the leader too.
        let (worker, other) = (browser.tab(), tempdir().unwrap());
        let (mut page, _tab) = page_of_a_tab(&worker, Queued::new(&transport, false));
        assert_eq!(
            page.call(open_over(other.path(), SERVER, true)).await,
            opened
        );
        // The leader goes away; once the other tab knows it, its page removes the key of S, which
        // its front answers at once and marks in its registry, and then writes in S: the write
        // waits for the next leader.
        drop(leader.lock().unwrap().take());
        while worker.kept() != (2, 1) {
            quiet(&browser).await;
        }
        let removing = page.send(Request::RemoveKey(s.clone()));
        assert_eq!(page.reply(removing).await, Ok(Answer::Done));
        let row = Row::new().with("number", 1).with("text", "a secret");
        let writing = page.send(Request::Table(
            secrets_of(&s),
            TableCall::Insert(row.into()),
        ));
        quiet(&browser).await;
        assert_eq!(page.replied(writing), None);
        // The first of the queue gets the lock, and leads, and the other tab follows it: the
        // removal goes first, with the registry, so the write does not encrypt with 7, and fails.
        queued.lock.add_permits(1);
        let written = page.reply(writing).await;
        assert!(written.is_err(), "{written:?}");
        assert!(keyed.used.lock().unwrap().is_empty());
        assert_eq!(keyed.keys.of(&s), None);
    });
}

#[test]
fn a_farewell_ends_once_the_directory_comes_and_what_came_meanwhile_does_not_run_on_the_client_it_opens(
) {
    with_each_seed(true, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, room_id) = notes().await;
        let (worker, dir) = (browser.tab(), tempdir().unwrap());
        let held = Arc::new(tokio::sync::Semaphore::new(0));
        let queued = Queued::held(&server.transport(), &held);
        let (mut page, _tab) = page_of_a_tab(&worker, queued.clone());
        page.wait = Duration::from_secs(3600);
        // A leader that answers each command 100 s after it took the one before.
        let leader = enter(&browser, LEADING[0]).await;
        let slow = Some(Duration::from_secs(100));
        let got = fake_leader(leader, said([0; 16]), slow, "ana#8");
        let opening = page.call(open_over(dir.path(), SERVER, true));
        let ana = Ok(Answer::ClientId(ClientId::new("ana#8").unwrap()));
        assert_eq!(opening.await, ana);
        let start = tokio::time::Instant::now();
        let shutdown = page.send(Request::Shutdown);
        let room = page.send(Request::Room(room_id.clone(), RoomCall::Open));
        tokio::time::sleep(Duration::from_secs(50)).await;
        // The directory comes before the leader answers the farewell: the leader went away, and
        // the farewell ends there, without its reply; the tab lets go of the directory while its
        // open still runs. Its dispatcher shuts down the client it opens, and the open of the
        // room, which came meanwhile, is `RoomClosed`, unsent.
        queued.lock.add_permits(1);
        let_go(&browser, &worker).await;
        assert!(start.elapsed() < Duration::from_secs(51));
        held.add_permits(1);
        assert_eq!(page.reply(shutdown).await, Ok(Answer::Done));
        let closed = Err(ClientError::RoomClosed(room_id.clone()));
        assert_eq!(page.reply(room).await, closed);
        assert_eq!(*got.lock().unwrap(), [Request::ClientId, Request::Left]);
        assert!(queued.opened_one());
    });
}

#[test]
fn a_follower_dropped_while_its_farewell_waits_for_its_write_is_let_go_once_and_runs_nothing_more()
{
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, a) = notes().await;
        let transport = server.transport();
        let (leading, dir) = (browser.tab(), tempdir().unwrap());
        let platform = TestPlatform::new(&transport, false);
        let (mut leader, _leader) = page_of_a_tab(&leading, platform);
        let opened = leader.call(open_over(dir.path(), SERVER, false)).await;
        let alone = leading.kept();
        let mut followers = Vec::new();
        for _ in 0..2 {
            let (worker, dir) = (browser.tab(), tempdir().unwrap());
            let (mut page, tab) = page_of_a_tab(&worker, Queued::new(&transport, false));
            assert_eq!(page.call(open_over(dir.path(), SERVER, true)).await, opened);
            followers.push((page, tab, worker, dir));
        }
        let (page, tab, worker, _) = &mut followers[0];
        let opening = page.call(Request::Room(a.clone(), RoomCall::Open));
        assert_eq!(opening.await, Ok(Answer::Done));
        // A write whose commit has no reply, and fails, so that a write that still ran would send
        // it again; and the shutdown, whose farewell waits for the write.
        failing_commits(&transport);
        let before = commits(&transport).len();
        let mut commit = transport.hold_next_reply(ClientMessageKind::Commit);
        let insert = TableCall::Insert(new_note(2, "Hi").into());
        page.send(Request::Table(notes_of(&a), insert));
        commit.replied().await;
        page.send(Request::Shutdown);
        quiet(&browser).await;
        // Dropped meanwhile, as a Worker that ends: the lock of its tab comes to the leader before
        // or after its farewell, and either way the leader lets go of what was of it once.
        drop(tab.lock().unwrap().take());
        let_go(&browser, worker).await;
        drop(commit);
        transport.settled().await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        transport.settled().await;
        assert_eq!(commits(&transport).len(), before + 1);
        while leading.kept() != (alone.0 + 1, alone.1 + 1) {
            quiet(&browser).await;
        }
        assert!(!is_open(&mut leader, &a).await);
        let (other, ..) = &mut followers[1];
        assert_eq!(other.call(Request::ClientId).await, opened);
    });
}

// ---------------------------------------------------------------------------------------------
// Without a leader, and the key that comes late

#[test]
fn without_a_leader_a_follower_answers_its_modes_closes_unwatches_and_keys_and_the_next_leader_takes_its_keys_and_modes_first(
) {
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, a, b) = two_rooms().await;
        let transport = server.transport();
        let dir = tempdir().unwrap();
        let platform = TestPlatform::new(&transport, false);
        let (mut leading, leader) = page_of_a_tab(&browser.tab(), platform);
        let opened = leading.call(open_over(dir.path(), SERVER, false)).await;
        // The first of the queue of the lock, which leads next, and the tab of the test, each
        // following the leader, with the keys of the engines of their Workers.
        let (first, first_dir) = (browser.tab(), tempdir().unwrap());
        let queued = Queued::new(&transport, false);
        let (mut next, _next, next_keys) = keyed_page_of_a_tab(&first, queued.clone());
        let opening = next.call(open_over(first_dir.path(), SERVER, true));
        assert_eq!(opening.await, opened);
        let (worker, other) = (browser.tab(), tempdir().unwrap());
        let platform = Queued::new(&transport, false);
        let (mut page, _tab, keys) = keyed_page_of_a_tab(&worker, platform);
        assert_eq!(
            page.call(open_over(other.path(), SERVER, true)).await,
            opened
        );
        let room = |room_id: &RoomId, call| Request::Room(room_id.clone(), call);
        for room_id in [&a, &b] {
            let opening = page.call(room(room_id, RoomCall::Open));
            assert_eq!(opening.await, Ok(Answer::Done));
        }
        let watch = Request::Watch(notes_of(&a), Watch::Row(key(1, PERSON).into()));
        let Ok(Answer::Subscription(subscription)) = page.call(watch).await else {
            panic!("No subscription");
        };
        assert!(matches!(page.notice().await, Notice::Value { .. }));
        confirmed(&mut page, subscription).await;
        // The leader goes away; once the tab knows it, its front answers a mode, an `Unwatch`, a
        // `close` of a room of its registry and of one that is not, and a key, which goes to its
        // engine, each at once.
        drop(leader.lock().unwrap().take());
        while worker.kept() != (2, 1) {
            quiet(&browser).await;
        }
        let live = RoomCall::SetFreshness(Freshness::Live);
        assert_eq!(page.call(room(&a, live)).await, Ok(Answer::Done));
        let unwatch = page.call(Request::Unwatch(subscription));
        assert_eq!(unwatch.await, Ok(Answer::Done));
        assert_eq!(page.call(room(&b, RoomCall::Close)).await, Ok(Answer::Done));
        let closed = |room_id: &RoomId| Err(ClientError::RoomClosed(room_id.clone()));
        assert_eq!(page.call(room(&b, RoomCall::Close)).await, closed(&b));
        let keyed = page.send_with(Request::Key(a.clone()), 7);
        assert_eq!(page.reply(keyed).await, Ok(Answer::Done));
        assert_eq!(keys.of(&a), Some(7));
        // What waits for the next leader, in its order: a `room` of B after its `close`, a `close`
        // of B, which waits for it, and a `room` of A.
        let calls = [
            room(&b, RoomCall::Open),
            room(&b, RoomCall::Close),
            room(&a, RoomCall::Open),
        ];
        let ids = calls.map(|call| page.send(call));
        quiet(&browser).await;
        for id in ids {
            assert_eq!(page.replied(id), None);
        }
        // The first of the queue gets the lock, and leads; the tab follows it, which takes its key
        // and its mode first. B opens and then closes, and A opens in `Live`.
        queued.lock.add_permits(1);
        let led = next.call(Request::ClientId).await;
        let own = queued.platform.opened().client_id();
        assert_eq!(led, Ok(Answer::ClientId(own)));
        for id in ids {
            assert_eq!(page.reply(id).await, Ok(Answer::Done));
        }
        assert_eq!(page.call(room(&b, RoomCall::Status)).await, closed(&b));
        let Ok(Answer::Status(status)) = page.call(room(&a, RoomCall::Status)).await else {
            panic!("No status");
        };
        let mode = status.worker.map(|worker| worker.freshness);
        assert_eq!(mode, Some(Freshness::Live));
        assert_eq!(next_keys.of(&a), Some(7));
        // The subscription that the page unwatched gives nothing more.
        quiet(&browser).await;
        page.came();
        assert!(page.notices.is_empty());
    });
}

/// The confirmation of the value of `subscription` that the page has.
async fn confirmed(page: &mut TestPage, subscription: u64) {
    let confirm = page.call(Request::Confirm(subscription));
    assert_eq!(confirm.await, Ok(Answer::Done));
}

/// A tab without a leader, with the key 7 of S in its registry, sends a write of S, and then the
/// key 9 of S, which waits for it; then a leader serves the tab, or, with `leads`, the tab leads.
/// On a runtime of one thread, as that of the browser, the write takes the key before, 7, and the
/// key answers once the write went; and so does a write with the removal of the key behind it.
async fn a_key_behind_a_write(seed: u64, leads: bool) {
    let browser = TestBrowser::new(seeded(seed));
    let server = TestServer::new();
    let s = server.create_room_with("room-s", "secrets", secrets_schema());
    let s = s.await;
    let transport = server.transport();
    let dir = tempdir().unwrap();
    let platform = TestPlatform::new(&transport, false);
    let (mut leading, leader) = page_of_a_tab(&browser.tab(), platform);
    let opened = leading.call(open_over(dir.path(), SERVER, false)).await;
    // The first of the queue of the lock, whose client, once it leads, has S open and encrypts
    // with the keys of the engine of its Worker.
    let keyed = Keyed::default();
    let mut queued = Queued::new(&transport, false);
    queued.platform = queued.platform.encrypting(keyed.clone()).opening(&s);
    let (first, first_dir) = (browser.tab(), tempdir().unwrap());
    let (mut next, next_tab) = page_of_a_tab_with(&first, &keyed.keys, queued.clone());
    let opening = next.call(open_over(first_dir.path(), SERVER, true));
    assert_eq!(opening.await, opened);
    // The tab of the test: the first of the queue itself, or another, which follows it; each
    // with the keys of the engine of its Worker.
    let mut tabs = vec![(next, next_tab, first, first_dir, Arc::clone(&keyed.keys))];
    if !leads {
        let (worker, other) = (browser.tab(), tempdir().unwrap());
        let platform = Queued::new(&transport, false);
        let (mut page, tab, keys) = keyed_page_of_a_tab(&worker, platform);
        assert_eq!(
            page.call(open_over(other.path(), SERVER, true)).await,
            opened
        );
        tabs.push((page, tab, worker, other, keys));
    }
    let (page, _, worker, _, keys) = tabs.last_mut().unwrap();
    // The leader goes away; once the tab knows it, the key 7 of S goes to its engine and its
    // registry at once.
    drop(leader.lock().unwrap().take());
    while worker.kept() != (2, 1) {
        quiet(&browser).await;
    }
    let given = page.send_with(Request::Key(s.clone()), 7);
    assert_eq!(page.reply(given).await, Ok(Answer::Done));
    assert_eq!(keys.of(&s), Some(7));
    // And a mode of S, which goes to its registry at once.
    let live = Request::Room(s.clone(), RoomCall::SetFreshness(Freshness::Live));
    assert_eq!(page.call(live).await, Ok(Answer::Done));
    // A write of S, which waits for a leader, and the key 9 of S, which waits for the write.
    let row = Row::new().with("number", 1).with("text", "a secret");
    let writing = page.send(Request::Table(
        secrets_of(&s),
        TableCall::Insert(row.into()),
    ));
    let keying = page.send_with(Request::Key(s.clone()), 9);
    quiet(&browser).await;
    assert_eq!(page.replied(keying), None);
    // The first of the queue gets the lock, and leads.
    queued.lock.add_permits(1);
    let written = page.reply(writing).await;
    assert!(matches!(written, Ok(Answer::Key(_))), "{written:?}");
    assert_eq!(page.reply(keying).await, Ok(Answer::Done));
    assert_eq!(*keyed.used.lock().unwrap(), [7]);
    assert_eq!((keyed.keys.of(&s), keys.of(&s)), (Some(9), Some(9)));
    // The mode went first, to the leader or to the dispatcher of the tab: S opens in `Live`.
    let room = |call| Request::Room(s.clone(), call);
    assert_eq!(page.call(room(RoomCall::Open)).await, Ok(Answer::Done));
    let Ok(Answer::Status(status)) = page.call(room(RoomCall::Status)).await else {
        panic!("No status");
    };
    let mode = status.worker.map(|worker| worker.freshness);
    assert_eq!(mode, Some(Freshness::Live));
    // With the leader, or as the leader, a write of S and the removal of the key of S: the write
    // takes the key before, 9.
    let row = Row::new().with("number", 2).with("text", "another");
    let writing = page.send(Request::Table(
        secrets_of(&s),
        TableCall::Insert(row.into()),
    ));
    let removing = page.send(Request::RemoveKey(s.clone()));
    let written = page.reply(writing).await;
    assert!(matches!(written, Ok(Answer::Key(_))), "{written:?}");
    assert_eq!(page.reply(removing).await, Ok(Answer::Done));
    assert_eq!(*keyed.used.lock().unwrap(), [7, 9]);
    assert_eq!((keyed.keys.of(&s), keys.of(&s)), (None, None));
}

#[test]
fn without_a_leader_a_key_behind_a_write_of_its_room_waits_for_it_and_the_write_takes_the_key_before_once_a_leader_serves_the_tab(
) {
    with_each_seed(false, |seed| a_key_behind_a_write(seed, false));
}

#[test]
fn without_a_leader_a_key_behind_a_write_of_its_room_waits_for_it_and_the_write_takes_the_key_before_once_the_tab_leads(
) {
    with_each_seed(false, |seed| a_key_behind_a_write(seed, true));
}

#[test]
fn without_a_leader_a_key_behind_a_write_that_waited_10_s_unsent_goes_to_the_engine_and_then_to_the_next_leader(
) {
    with_each_seed(true, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, room_id) = notes().await;
        let (worker, dir) = (browser.tab(), tempdir().unwrap());
        let queued = Queued::new(&server.transport(), false);
        let (mut page, _tab, keys) = keyed_page_of_a_tab(&worker, queued.clone());
        let ana = |id| Ok(Answer::ClientId(ClientId::new(id).unwrap()));
        let leader = enter(&browser, LEADING[0]).await;
        let leaving = leader.worker.clone();
        let _got = fake_leader(leader, said([0; 16]), Some(Duration::ZERO), "ana#8");
        let opening = page.call(open_over(dir.path(), SERVER, true));
        assert_eq!(opening.await, ana("ana#8"));
        // The leader goes away; once the tab knows it, a write waits for a leader, and 4 s later
        // a key of its room waits for the write.
        leaving.end();
        while worker.kept() != (2, 1) {
            quiet(&browser).await;
        }
        let start = tokio::time::Instant::now();
        let write = Request::Table(
            notes_of(&room_id),
            TableCall::Insert(new_note(2, "Hi").into()),
        );
        let writing = page.send(write);
        tokio::time::sleep(Duration::from_secs(4)).await;
        let keying = page.send_with(Request::Key(room_id.clone()), 9);
        quiet(&browser).await;
        assert_eq!(page.replied(keying), None);
        assert_eq!(keys.of(&room_id), None);
        // At 10 s, the write is `InUse`, unsent, and the key goes to the engine and answers.
        let late = Err(ClientError::InUse(
            "no tab served it within 10 s".to_string(),
        ));
        assert_eq!(page.reply(writing).await, late);
        assert!(start.elapsed() >= Duration::from_secs(10));
        assert_eq!(page.reply(keying).await, Ok(Answer::Done));
        assert_eq!(keys.of(&room_id), Some(9));
        // The next leader gets it from the registry, first, and not again among what waits, where
        // it still is until its own 10 s.
        let next = enter(&browser, 2).await;
        let next_got = fake_leader(next, said([0; 16]), Some(Duration::ZERO), "ana#9");
        assert_eq!(page.call(Request::ClientId).await, ana("ana#9"));
        assert!(start.elapsed() < Duration::from_secs(14));
        let got = [Request::Key(room_id.clone()), Request::ClientId];
        assert_eq!(*next_got.lock().unwrap(), got);
    });
}

#[test]
fn without_a_leader_its_modes_go_before_what_waited_once_the_tab_leads_and_a_room_with_1023_keys_behind_it_opens_in_its_mode(
) {
    // Half of the seeds: with each, the open of the room takes some 10 to 20 ms, and what waited
    // over 30 ms, in which its keys give way 1023 times: a mode sent after what waited would come
    // once the room opened.
    let runtime = Runtime::One { paused: false };
    with_seeds_on(0..32, PER_SEED, runtime, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, room_id) = notes().await;
        let transport = server.transport();
        let leader = enter(&browser, LEADING[0]).await;
        let _got = fake_leader(leader, said([0; 16]), Some(Duration::ZERO), "ana#9");
        // A tab without `share`, whose open waits in the queue of the lock, with `Live` in its
        // configuration, and whose engine takes 30 us for each key, busy on its thread.
        let (dir, queued) = (tempdir().unwrap(), Queued::new(&transport, false));
        let keys = Arc::new(TestKeys {
            taking: Duration::from_micros(30),
            ..TestKeys::default()
        });
        let (mut page, _tab) = page_of_a_tab_with(&browser.tab(), &keys, queued.clone());
        let config = DispatchConfig {
            client: ClientConfig {
                freshness: Freshness::Live,
                ..ClientConfig::new(PERSON)
            },
            share: false,
            ..DispatchConfig::new(PERSON, SERVER, dir.path().to_str().unwrap())
        };
        let opening = page.send(Request::Open(Box::new(config)));
        quiet(&browser).await;
        // Its front answers `Manual` for the room itself; then a `room` of the room waits, and
        // behind it 1023 keys of the room, as many as wait with it, each of which gives way once
        // as it goes to the engine.
        let manual = RoomCall::SetFreshness(Freshness::Manual);
        let moded = page.call(Request::Room(room_id.clone(), manual));
        assert_eq!(moded.await, Ok(Answer::Done));
        let room = page.send(Request::Room(room_id.clone(), RoomCall::Open));
        let keys = (1..=1023)
            .map(|key| page.send_with(Request::Key(room_id.clone()), key))
            .collect::<Vec<_>>();
        quiet(&browser).await;
        assert_eq!(page.replied(room), None);
        // The lock comes, and the tab leads: its mode goes to its dispatcher before what waited,
        // so the room opens in `Manual`, and opens no stream, however long the keys behind the
        // `room` took, and however many times they gave way to its open.
        queued.lock.add_permits(1);
        let opened = page.reply(opening).await;
        let own = queued.platform.opened().client_id();
        assert_eq!(opened, Ok(Answer::ClientId(own)));
        assert_eq!(page.reply(room).await, Ok(Answer::Done));
        for id in keys {
            assert_eq!(page.reply(id).await, Ok(Answer::Done));
        }
        quiet(&browser).await;
        let status = page.call(Request::Room(room_id.clone(), RoomCall::Status));
        let Ok(Answer::Status(status)) = status.await else {
            panic!("No status");
        };
        let mode = status.worker.map(|worker| worker.freshness);
        assert_eq!(mode, Some(Freshness::Manual));
        let opens = transport.stream_opens();
        assert!(opens.is_empty(), "{opens:?}");
    });
}

/// Subscribes the page to the row 1 of ana in `room_id`, through a leader of [`fake_leader`]: the
/// id of its subscription, once its value came.
async fn watched(page: &mut TestPage, room_id: &RoomId) -> u64 {
    let watch = Request::Watch(notes_of(room_id), Watch::Row(key(1, PERSON).into()));
    let Ok(Answer::Subscription(subscription)) = page.call(watch).await else {
        panic!("No subscription");
    };
    let value = Notice::Value {
        tab: TAB,
        subscription,
        value: Ok(Answer::Row(None)),
    };
    assert_eq!(page.notice().await, value);
    subscription
}

/// The value `InUse` of the subscription `subscription` of a tab whose leader went away.
fn in_use_of(subscription: u64) -> Notice {
    let gone = "the tab that served it went away".to_string();
    Notice::Value {
        tab: TAB,
        subscription,
        value: Err(ClientError::InUse(gone)),
    }
}

#[test]
fn without_a_leader_each_watch_gets_in_use_once_at_10_s_or_once_the_tab_finds_a_leader_that_does_not_serve_it_and_is_restored_with_the_next(
) {
    with_each_seed(true, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, room_id) = notes().await;
        let (worker, dir) = (browser.tab(), tempdir().unwrap());
        // Its open, once it got the lock, waits for `held` before it opens the client.
        let held = Arc::new(tokio::sync::Semaphore::new(0));
        let queued = Queued::held(&server.transport(), &held);
        let (mut page, _tab) = page_of_a_tab(&worker, queued.clone());
        let ana = |id| Ok(Answer::ClientId(ClientId::new(id).unwrap()));
        let ten = Duration::from_secs(10);
        let leader = enter(&browser, LEADING[0]).await;
        let mut leaving = leader.worker.clone();
        let _got = fake_leader(leader, said([0; 16]), Some(Duration::ZERO), "ana#8");
        let opening = page.call(open_over(dir.path(), SERVER, true));
        assert_eq!(opening.await, ana("ana#8"));
        // Two subscriptions of a room that the page opened, each with its value: the page
        // confirms that of the first.
        let room = Request::Room(room_id.clone(), RoomCall::Open);
        assert!(page.call(room).await.is_ok());
        let idle = watched(&mut page, &room_id).await;
        let busy = watched(&mut page, &room_id).await;
        confirmed(&mut page, idle).await;
        // The leader goes away: 10 s later, the first gets `InUse`, and the second once the page
        // confirms the value it has.
        let start = tokio::time::Instant::now();
        leaving.end();
        assert_eq!(page.notice().await, in_use_of(idle));
        let at = start.elapsed();
        assert!(at >= ten && at < ten + Duration::from_secs(1), "{at:?}");
        quiet(&browser).await;
        page.came();
        assert!(page.notices.is_empty());
        confirmed(&mut page, busy).await;
        assert_eq!(page.notice().await, in_use_of(busy));
        // Once each: they live on, and nothing more comes of them.
        for subscription in [idle, busy] {
            confirmed(&mut page, subscription).await;
        }
        tokio::time::sleep(Duration::from_secs(30)).await;
        quiet(&browser).await;
        page.came();
        assert!(page.notices.is_empty());
        // A leader of its person serves the tab: their room is restored, and then they are, with
        // their ids, each with the value of the leader, which is not the `InUse` the page has.
        let next = enter(&browser, 2).await;
        leaving = next.worker.clone();
        let _next = fake_leader(next, said([0; 16]), Some(Duration::ZERO), "ana#9");
        assert_eq!(page.call(Request::ClientId).await, ana("ana#9"));
        let row_of = |subscription| Notice::Value {
            tab: TAB,
            subscription,
            value: Ok(Answer::Row(None)),
        };
        for subscription in [idle, busy] {
            assert_eq!(page.notice().await, row_of(subscription));
            confirmed(&mut page, subscription).await;
        }
        // Another, and their leader goes away too: once the tab finds one of another person, 3 s
        // later, each gets `InUse`, before its own 10 s, and not before the tab found it.
        let room = Request::Room(room_id.clone(), RoomCall::Open);
        assert!(page.call(room).await.is_ok());
        let third = watched(&mut page, &room_id).await;
        confirmed(&mut page, third).await;
        let start = tokio::time::Instant::now();
        leaving.end();
        tokio::time::sleep(Duration::from_secs(3)).await;
        quiet(&browser).await;
        page.came();
        assert!(page.notices.is_empty());
        let other = enter(&browser, 3).await;
        let refusing = other.worker.clone();
        let eve = Discovery {
            person: "eve".to_string(),
            ..said([0; 16])
        };
        let _eve = fake_leader(other, eve, Some(Duration::ZERO), "eve#1");
        let all = [idle, busy, third];
        for subscription in all {
            assert_eq!(page.notice().await, in_use_of(subscription));
        }
        let at = start.elapsed();
        assert!(at >= Duration::from_secs(3) && at < ten, "{at:?}");
        for subscription in all {
            confirmed(&mut page, subscription).await;
        }
        tokio::time::sleep(Duration::from_secs(30)).await;
        quiet(&browser).await;
        page.came();
        assert!(page.notices.is_empty());
        // With a leader of its person again, they are restored.
        refusing.end();
        let last = enter(&browser, 4).await;
        leaving = last.worker.clone();
        let _last = fake_leader(last, said([0; 16]), Some(Duration::ZERO), "ana#10");
        assert_eq!(page.call(Request::ClientId).await, ana("ana#10"));
        for subscription in all {
            assert_eq!(page.notice().await, row_of(subscription));
            confirmed(&mut page, subscription).await;
        }
        assert!(!queued.opened_one());
        // Their leader goes away too, and then the directory comes: their 10 s do not run while
        // the open waits, past them, and once the tab leads, they are restored in its client,
        // whose value is the one that the page has, and does not come again.
        leaving.end();
        while worker.kept() != (2, 1) {
            quiet(&browser).await;
        }
        queued.lock.add_permits(1);
        tokio::time::sleep(Duration::from_secs(30)).await;
        quiet(&browser).await;
        page.came();
        assert!(page.notices.is_empty());
        held.add_permits(1);
        watches_in(&browser, &mut page, &room_id, all.len()).await;
        quiet(&browser).await;
        page.came();
        assert!(page.notices.is_empty());
        assert!(queued.opened_one());
    });
}

#[test]
fn without_a_leader_the_in_use_of_a_watch_comes_10_s_after_its_last_leader_went_away() {
    with_each_seed(true, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, room_id) = notes().await;
        let (worker, dir) = (browser.tab(), tempdir().unwrap());
        let queued = Queued::new(&server.transport(), false);
        let (mut page, _tab) = page_of_a_tab(&worker, queued.clone());
        let ana = |id| Ok(Answer::ClientId(ClientId::new(id).unwrap()));
        let ten = Duration::from_secs(10);
        let leader = enter(&browser, LEADING[0]).await;
        let leaving = leader.worker.clone();
        let _got = fake_leader(leader, said([0; 16]), Some(Duration::ZERO), "ana#8");
        let opening = page.call(open_over(dir.path(), SERVER, true));
        assert_eq!(opening.await, ana("ana#8"));
        let room = Request::Room(room_id.clone(), RoomCall::Open);
        assert!(page.call(room.clone()).await.is_ok());
        let first = watched(&mut page, &room_id).await;
        confirmed(&mut page, first).await;
        // The leader goes away, and 5 s later another serves the tab: the subscription is
        // restored there, and its value, the one that the page has, does not come again.
        leaving.end();
        tokio::time::sleep(Duration::from_secs(5)).await;
        quiet(&browser).await;
        page.came();
        assert!(page.notices.is_empty());
        let next = enter(&browser, 2).await;
        let leaving = next.worker.clone();
        let _next = fake_leader(next, said([0; 16]), Some(Duration::ZERO), "ana#9");
        assert_eq!(page.call(Request::ClientId).await, ana("ana#9"));
        // A subscription with the second, which goes away 1 s later: the `InUse` of each comes
        // 10 s after the second went away, not 10 s after the first did.
        assert!(page.call(room).await.is_ok());
        let second = watched(&mut page, &room_id).await;
        confirmed(&mut page, second).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        let start = tokio::time::Instant::now();
        leaving.end();
        assert_eq!(page.notice().await, in_use_of(first));
        assert_eq!(page.notice().await, in_use_of(second));
        let at = start.elapsed();
        assert!(at >= ten && at < ten + Duration::from_secs(1), "{at:?}");
    });
}

/// How many confirmations of a subscription came through the channel of the leader.
fn confirmations(recorder: &Recorder) -> usize {
    let came = recorder.of(&tab_name(&LEADING));
    let confirm = |message: &&TabMessage| {
        matches!(
            message.body,
            Body::Command(Command {
                request: Request::Confirm(_),
                ..
            })
        )
    };
    came.iter().filter(confirm).count()
}

/// Waits until `count` confirmations of a subscription came through the channel of the leader.
async fn confirmations_came(browser: &TestBrowser<u32>, recorder: &mut Recorder, count: usize) {
    while confirmations(recorder) < count {
        recorder.take(browser).await;
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// Whether the worker of `room_id`, which has one subscription, is in `Live` with its stream
/// open, as a status that the page asks for tells; it fails out of `Live`.
async fn live(page: &mut TestPage, room_id: &RoomId) -> bool {
    let status = page.call(Request::Room(room_id.clone(), RoomCall::Status));
    let status = status.await;
    let Ok(Answer::Status(status)) = status else {
        panic!("{status:?}");
    };
    assert_eq!(status.watches, 1);
    let worker = status.worker.unwrap();
    assert_eq!(worker.freshness, Freshness::Live);
    worker.stream_open
}

#[test]
fn a_watch_in_decryption_gives_its_value_once_another_tab_gives_the_key_of_its_room_and_the_same_value_does_not_come_twice(
) {
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let server = TestServer::new();
        let s = server.create_room_with("room-s", "secrets", secrets_schema());
        let s = s.await;
        let t = server.create_room_with("room-t", "secrets", secrets_schema());
        let t = t.await;
        let transport = server.transport();
        let mut recorder = Recorder::new(&browser, &[tab_name(&LEADING)]);
        // The leader, whose client encrypts with the keys of its engine: its page asks for
        // `Periodic` in S, and writes a secret with the key 7 of S, which it then removes.
        let keyed = Keyed::default();
        // Its heartbeats answer: its worker of S goes to `Live` once the page watches in S.
        let platform = TestPlatform::new(&transport, false);
        let platform = platform.encrypting(keyed.clone()).heard();
        let (mut leader, _hub) = lead_with(&browser, &keyed.keys, platform).await;
        let dir = tempdir().unwrap();
        leader.call(open(dir.path())).await.unwrap();
        let room = |call| Request::Room(s.clone(), call);
        assert_eq!(leader.call(room(RoomCall::Open)).await, Ok(Answer::Done));
        let periodic = room(RoomCall::SetFreshness(Freshness::Periodic));
        assert_eq!(leader.call(periodic).await, Ok(Answer::Done));
        let given = leader.send_with(Request::Key(s.clone()), 7);
        assert_eq!(leader.reply(given).await, Ok(Answer::Done));
        let row = Row::new().with("number", 1).with("text", "a secret");
        let insert = TableCall::Insert(row.clone().into());
        let written = leader.call(Request::Table(secrets_of(&s), insert)).await;
        assert!(matches!(written, Ok(Answer::Key(_))), "{written:?}");
        let removed = leader.call(Request::RemoveKey(s.clone()));
        assert_eq!(removed.await, Ok(Answer::Done));
        // A follower, whose page watches the secret: `Decryption`, a value in flight.
        let (worker, other) = (browser.tab(), tempdir().unwrap());
        let (mut page, _tab) = page_of_a_tab(&worker, Queued::new(&transport, false));
        let opened = page.call(open_over(other.path(), SERVER, true)).await;
        assert!(matches!(opened, Ok(Answer::ClientId(_))), "{opened:?}");
        assert_eq!(page.call(room(RoomCall::Open)).await, Ok(Answer::Done));
        let row_of = |room_id: &RoomId| {
            let watch = Watch::Row(Key::new().with("number", 1).into());
            Request::Watch(secrets_of(room_id), watch)
        };
        let Ok(Answer::Subscription(subscription)) = page.call(row_of(&s)).await else {
            panic!("No subscription");
        };
        let decryption = |notice: Notice| match notice {
            Notice::Value {
                subscription: of,
                value: Err(ClientError::Decryption(_)),
                ..
            } => of == subscription,
            _ => false,
        };
        assert!(decryption(page.notice().await));
        // And a row of T, which no key of S changes: its value, confirmed.
        let room_t = |call| Request::Room(t.clone(), call);
        assert_eq!(page.call(room_t(RoomCall::Open)).await, Ok(Answer::Done));
        let Ok(Answer::Subscription(other)) = page.call(row_of(&t)).await else {
            panic!("No subscription");
        };
        let none = Notice::Value {
            tab: TAB,
            subscription: other,
            value: Ok(Answer::Row(None)),
        };
        assert_eq!(page.notice().await, none);
        confirmed(&mut page, other).await;
        // With it, S is in `Live`, once the worker opened its stream.
        while !live(&mut page, &s).await {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let opens = transport.stream_opens().len();
        // Another tab gives the key 7 of S: the subscription subscribes again, and its value
        // comes once the page confirmed the one it has, with the same id.
        let mut giver = TestFollower::new(&browser, 2).await;
        giver.join([2; 16]).await;
        let keying = giver.call_with(Request::Key(s.clone()), 7);
        assert_eq!(keying.await, Ok(Answer::Done));
        quiet(&browser).await;
        page.came();
        assert!(page.notices.is_empty());
        confirmed(&mut page, subscription).await;
        let value = Notice::Value {
            tab: TAB,
            subscription,
            value: Ok(Answer::Row(Some(row))),
        };
        assert_eq!(page.notice().await, value);
        // S stayed in `Live`: its worker did not open its stream again.
        assert!(live(&mut page, &s).await);
        assert_eq!(transport.stream_opens().len(), opens);
        // The same key again: the same value, which the page does not get, and which its front
        // confirms at once. Then, without the key, `Decryption`.
        confirmed(&mut page, subscription).await;
        let keying = giver.call_with(Request::Key(s.clone()), 7);
        assert_eq!(keying.await, Ok(Answer::Done));
        confirmations_came(&browser, &mut recorder, 4).await;
        let removing = giver.call(Request::RemoveKey(s.clone()));
        assert_eq!(removing.await, Ok(Answer::Done));
        assert!(decryption(page.notice().await));
        // A key that does not decrypt it: the same error, which the page does not get.
        confirmed(&mut page, subscription).await;
        let keying = giver.call_with(Request::Key(s.clone()), 9);
        assert_eq!(keying.await, Ok(Answer::Done));
        confirmations_came(&browser, &mut recorder, 6).await;
        quiet(&browser).await;
        page.came();
        assert!(page.notices.is_empty());
        // Its removal subscribes again; a key that the engine refuses, from the other tab or from
        // the page of the leader, and the removal of a key that is not there, do not.
        let removing = giver.call(Request::RemoveKey(s.clone()));
        assert_eq!(removing.await, Ok(Answer::Done));
        confirmations_came(&browser, &mut recorder, 7).await;
        let refused = giver.call_with(Request::Key(s.clone()), 0).await;
        assert!(
            matches!(refused, Err(ClientError::Config(_))),
            "{refused:?}"
        );
        let refused = leader.send_with(Request::Key(s.clone()), 0);
        let refused = leader.reply(refused).await;
        assert!(
            matches!(refused, Err(ClientError::Config(_))),
            "{refused:?}"
        );
        let removing = giver.call(Request::RemoveKey(s.clone()));
        assert_eq!(removing.await, Ok(Answer::Done));
        let removing = leader.call(Request::RemoveKey(s.clone()));
        assert_eq!(removing.await, Ok(Answer::Done));
        // The key 7 from the page of the leader: the value comes again. No other confirmation
        // came: neither of T, which subscribed only once, nor of what did not subscribe again.
        let given = leader.send_with(Request::Key(s.clone()), 7);
        assert_eq!(leader.reply(given).await, Ok(Answer::Done));
        assert_eq!(page.notice().await, value);
        recorder.take(&browser).await;
        assert_eq!(confirmations(&recorder), 7);
    });
}

// ---------------------------------------------------------------------------------------------
// The next leader: what was in flight, and the restoration

/// How a tab of a test goes away.
#[derive(Clone, Copy, Debug)]
enum Goes {
    /// Its page and its front are gone: the tab is dropped.
    Dropped,
    /// Its Worker terminates: its locks are released and its channels close at once; and the tab
    /// is dropped.
    Ends,
    /// Its page shuts down.
    ShutsDown,
}

/// A tab of a test over a directory of its own, whose platform waits in the queue of the lock of
/// the directory until the test lets it come: its page, the tab, its Worker, its directory, its
/// platform, and the `Shutdown` that its page sent as it went away, if it did.
struct Queuing {
    page: TestPage,
    tab: Tabbed,
    worker: TestTab<u32>,
    dir: tempfile::TempDir,
    queued: Queued,
    shutdown: Option<u64>,
}

impl Queuing {
    /// A tab of `browser`, of the platform `queued`, whose page did not open yet.
    fn new(browser: &TestBrowser<u32>, queued: Queued) -> Self {
        let (worker, dir) = (browser.tab(), tempdir().unwrap());
        let (page, tab) = page_of_a_tab(&worker, queued.clone());
        Self {
            page,
            tab,
            worker,
            dir,
            queued,
            shutdown: None,
        }
    }

    /// A tab of `browser` that leads: its open, in `freshness`, takes the lock at once.
    async fn leader(browser: &TestBrowser<u32>, queued: Queued, freshness: Freshness) -> Self {
        queued.lock.add_permits(1);
        let mut tab = Self::new(browser, queued);
        let opened = tab.open(freshness).await;
        assert_eq!(opened, tab.own());
        tab
    }

    /// `count` tabs of `browser` over `transport` that follow the leader whose client id is
    /// `opened`, in the order of the queue of the lock of the directory.
    async fn following(
        browser: &TestBrowser<u32>,
        transport: &TestTransport,
        opened: &Result<Answer, ClientError>,
        count: usize,
    ) -> Vec<Self> {
        let queued = || Queued::new(transport, false);
        Self::following_over(browser, queued, opened, count).await
    }

    /// As [`Queuing::following`], each of the platform that `queued` gives.
    async fn following_over(
        browser: &TestBrowser<u32>,
        queued: impl Fn() -> Queued,
        opened: &Result<Answer, ClientError>,
        count: usize,
    ) -> Vec<Self> {
        let mut tabs = Vec::new();
        for _ in 0..count {
            let mut tab = Self::new(browser, queued());
            assert_eq!(tab.open(Freshness::Manual).await, *opened);
            tabs.push(tab);
        }
        tabs
    }

    /// The `Open` of its page, with `share`, in `freshness`: its reply.
    async fn open(&mut self, freshness: Freshness) -> Result<Answer, ClientError> {
        let directory = self.dir.path().to_str().unwrap();
        let config = DispatchConfig {
            client: ClientConfig {
                freshness,
                ..ClientConfig::new(PERSON)
            },
            share: true,
            ..DispatchConfig::new(PERSON, SERVER, directory)
        };
        self.page.call(Request::Open(Box::new(config))).await
    }

    /// The client id of the client it opened.
    fn own(&self) -> Result<Answer, ClientError> {
        Ok(Answer::ClientId(self.queued.platform.opened().client_id()))
    }

    /// Lets the lock of the directory come to it: once its page gets its own client id, it
    /// leads. With threads, a leader that the test dropped serves on until its task sees that
    /// its page and its front are gone, which what its dispatcher publishes on another thread
    /// can put off: a `ClientId` that comes to it meanwhile gets its client id, and the page asks
    /// again.
    async fn leads(&mut self) {
        self.queued.lock.add_permits(1);
        loop {
            let led = self.page.call(Request::ClientId).await;
            let opened = self.queued.platform.opened.lock().unwrap().clone();
            let own = opened.map(|client| Ok(Answer::ClientId(client.client_id())));
            if own.as_ref() == Some(&led) {
                return;
            }
            assert!(matches!(led, Ok(Answer::ClientId(_))), "{led:?} {own:?}");
        }
    }

    /// Goes away as `goes` says.
    fn go(&mut self, goes: Goes) {
        match goes {
            Goes::Dropped => drop(self.tab.lock().unwrap().take()),
            Goes::Ends => {
                self.worker.end();
                drop(self.tab.lock().unwrap().take());
            }
            Goes::ShutsDown => self.shutdown = Some(self.page.send(Request::Shutdown)),
        }
    }

    /// Once it asked for the lock of `count` leaders: once it found the last of them, and sent it
    /// the restoration of its registry.
    async fn found(&self, browser: &TestBrowser<u32>, count: usize) {
        while self.worker.asked().1 < 1 + count {
            quiet(browser).await;
        }
    }

    /// Once the `Shutdown` that its page sent as it went away, if it did, was answered.
    async fn gone(&mut self) {
        if let Some(id) = self.shutdown.take() {
            assert_eq!(self.page.reply(id).await, Ok(Answer::Done));
        }
    }
}

/// The value `row` of the subscription `subscription` of the page.
fn row_of(subscription: u64, row: Option<Row>) -> Notice {
    Notice::Value {
        tab: TAB,
        subscription,
        value: Ok(Answer::Row(row)),
    }
}

/// Subscribes the page to the note `number` of ana in `room_id`, whose first value is `None`, and
/// confirms it if `confirms`: the id of the subscription.
async fn watch_note(page: &mut TestPage, room_id: &RoomId, number: i64, confirms: bool) -> u64 {
    let watch = Request::Watch(notes_of(room_id), Watch::Row(key(number, PERSON).into()));
    let Ok(Answer::Subscription(subscription)) = page.call(watch).await else {
        panic!("No subscription");
    };
    assert_eq!(page.notice().await, row_of(subscription, None));
    if confirms {
        confirmed(page, subscription).await;
    }
    subscription
}

/// The page writes its note `number` of `room_id` with `text` (inserts it, if `new`), gets it once
/// as the value of its subscription `subscription`, which it confirms, and reads it back.
async fn writes_and_sees(
    page: &mut TestPage,
    room_id: &RoomId,
    (number, subscription): (i64, u64),
    text: &str,
    new: bool,
) {
    let (call, answer) = match new {
        true => (
            TableCall::Insert(new_note(number, text).into()),
            Answer::Key(key(number, PERSON)),
        ),
        false => {
            let changes = Row::new().with("text", text);
            (
                TableCall::Update(key(number, PERSON).into(), changes.into()),
                Answer::Done,
            )
        }
    };
    let written = page.call(Request::Table(notes_of(room_id), call));
    assert_eq!(written.await, Ok(answer));
    let row = Some(note(number, PERSON, text));
    assert_eq!(page.notice().await, row_of(subscription, row.clone()));
    confirmed(page, subscription).await;
    let get = TableCall::Get(key(number, PERSON).into());
    let read = page.call(Request::Table(notes_of(room_id), get));
    assert_eq!(read.await, Ok(Answer::Row(row)));
}

/// Once nothing more comes to the pages of `tabs`: no reply nor notice that they did not take.
async fn nothing_more(browser: &TestBrowser<u32>, tabs: &mut [Queuing]) {
    quiet(browser).await;
    for tab in tabs {
        tab.page.came();
        let (early, notices) = (&tab.page.early, &tab.page.notices);
        assert!(
            early.is_empty() && notices.is_empty(),
            "{early:?} {notices:?}"
        );
    }
}

/// A leader and three tabs that follow it, each with its note of room A, which it watches and
/// writes, whose clients, once they open, open A and sync it, as the replica in the directory of
/// the tabs of a browser has what the leader before wrote. The leader goes away as `goes` says:
/// the first of the queue leads, and the others follow it, and go on reading, writing and getting
/// the values of their subscriptions, once each; and that one goes away too, and the next one
/// leads.
async fn the_leaders_go_away(seed: u64, goes: Goes) {
    let browser = TestBrowser::new(seeded(seed));
    let (server, room_id) = notes().await;
    let transport = server.transport();
    let queued = Queued::new(&transport, false);
    let leader = Queuing::leader(&browser, queued, Freshness::Manual).await;
    let opened = leader.own();
    let syncing = || Queued {
        platform: TestPlatform::new(&transport, false).syncing(&room_id),
        ..Queued::new(&transport, false)
    };
    let mut tabs = Queuing::following_over(&browser, syncing, &opened, 3).await;
    let mut watching = Vec::new();
    for (number, tab) in (10..).zip(&mut tabs) {
        let room = tab
            .page
            .call(Request::Room(room_id.clone(), RoomCall::Open));
        assert_eq!(room.await, Ok(Answer::Done));
        let subscription = watch_note(&mut tab.page, &room_id, number, true).await;
        let text = format!("{number} first");
        writes_and_sees(&mut tab.page, &room_id, (number, subscription), &text, true).await;
        watching.push((number, subscription));
    }
    let mut gone = vec![leader];
    for round in ["second", "third"] {
        // The leader goes away, and the first of the queue leads, and restores A and the
        // subscription of its page; the others follow it, and restore theirs there, once the
        // leader that went away serves them no more ([`Queuing::leads`]).
        gone.last_mut().unwrap().go(goes);
        tabs[0].leads().await;
        let_go(&browser, &gone.last().unwrap().worker).await;
        let led = tabs[0].own();
        for (tab, &(number, subscription)) in tabs.iter_mut().zip(&watching) {
            assert_eq!(tab.page.call(Request::ClientId).await, led);
            let text = format!("{number} {round}");
            writes_and_sees(
                &mut tab.page,
                &room_id,
                (number, subscription),
                &text,
                false,
            )
            .await;
        }
        let count = tabs.len();
        watches_in(&browser, &mut tabs[0].page, &room_id, count).await;
        nothing_more(&browser, &mut tabs).await;
        gone.push(tabs.remove(0));
        watching.remove(0);
    }
    for tab in &mut gone {
        tab.gone().await;
    }
}

/// Runs `test` with each way that a leader goes away, each with `count` seeds of its own (the
/// first `count` with the first way, the next `count` with the second, and so on), on a runtime of
/// the kind of `runtime`.
fn with_seeds_of_each_goes<F>(count: u64, runtime: Runtime, test: impl Fn(u64, Goes) -> F + Copy)
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let ways = [Goes::Dropped, Goes::Ends, Goes::ShutsDown];
    for (at, goes) in (0..).zip(ways) {
        let seeds = at * count..(at + 1) * count;
        with_seeds_on(seeds, PER_SEED, runtime, move |seed| test(seed, goes));
    }
}

#[test]
fn once_its_leader_went_away_the_first_of_the_queue_leads_and_the_others_read_write_and_watch_on_also_twice(
) {
    let one = Runtime::One { paused: false };
    with_seeds_of_each_goes(9, one, the_leaders_go_away);
}

#[test]
fn once_its_leader_went_away_the_first_of_the_queue_leads_and_the_others_go_on_also_with_threads() {
    for goes in [Goes::Dropped, Goes::Ends, Goes::ShutsDown] {
        let threads = Runtime::Threads(4);
        with_seeds_on(0..16, PER_SEED, threads, move |seed| {
            the_leaders_go_away(seed, goes)
        });
    }
}

/// A leader, the next two of the queue, the second of which opens A and syncs it as its client
/// opens, and a tab that watches and writes its note of A. The leader goes away, and the next
/// leads, whose client has no reply yet to the registration of A, which the restoration of the
/// tab opens there, and what the page of the tab writes of A waits for it; it goes away as `goes`
/// says, in the middle of the restoration, which gets no reply, and the next one leads: the tab
/// restores A there, and its write goes once, and its value comes once.
async fn a_leader_goes_away_in_a_restoration(seed: u64, goes: Goes) {
    let browser = TestBrowser::new(seeded(seed));
    let (server, room_id) = notes().await;
    let transport = server.transport();
    let queued = Queued::new(&transport, false);
    let mut leader = Queuing::leader(&browser, queued, Freshness::Manual).await;
    let opened = leader.own();
    let mut first = Queuing::new(&browser, Queued::new(&transport, false));
    assert_eq!(first.open(Freshness::Manual).await, opened);
    let syncing = Queued {
        platform: TestPlatform::new(&transport, false).syncing(&room_id),
        ..Queued::new(&transport, false)
    };
    let mut second = Queuing::new(&browser, syncing);
    assert_eq!(second.open(Freshness::Manual).await, opened);
    let mut tabs = Queuing::following(&browser, &transport, &opened, 1).await;
    let page = &mut tabs[0].page;
    let room = page.call(Request::Room(room_id.clone(), RoomCall::Open));
    assert_eq!(room.await, Ok(Answer::Done));
    let subscription = watch_note(page, &room_id, 1, true).await;
    writes_and_sees(page, &room_id, (1, subscription), "first", true).await;
    // The leader goes away, and the next leads; the tab finds it, whose `room` of A for it, the
    // first in its client, has no reply yet, and what its page writes of A waits.
    let mut registering = transport.hold_next_reply(ClientMessageKind::RegisterClient);
    leader.go(Goes::Dropped);
    first.leads().await;
    tabs[0].found(&browser, 2).await;
    registering.replied().await;
    let changes = Row::new().with("text", "second");
    let update = TableCall::Update(key(1, PERSON).into(), changes.into());
    let page = &mut tabs[0].page;
    let writing = page.send(Request::Table(notes_of(&room_id), update));
    quiet(&browser).await;
    assert_eq!(page.replied(writing), None);
    // It goes away; the `room` in flight ends there (a leader that goes away lets go of its tab
    // once what began ended), with no reply to the tab, which restores A with the next.
    first.go(goes);
    drop(registering);
    second.leads().await;
    let page = &mut tabs[0].page;
    assert_eq!(page.reply(writing).await, Ok(Answer::Done));
    let row = Some(note(1, PERSON, "second"));
    assert_eq!(page.notice().await, row_of(subscription, row));
    confirmed(page, subscription).await;
    assert_eq!(page.call(Request::ClientId).await, second.own());
    writes_and_sees(page, &room_id, (1, subscription), "third", false).await;
    watches_in(&browser, &mut second.page, &room_id, 1).await;
    nothing_more(&browser, &mut tabs).await;
    first.gone().await;
}

#[test]
fn a_tab_whose_next_leader_goes_away_in_the_middle_of_its_restoration_restores_its_page_with_the_one_after(
) {
    let one = Runtime::One { paused: false };
    with_seeds_of_each_goes(24, one, a_leader_goes_away_in_a_restoration);
}

#[test]
fn a_tab_whose_next_leader_goes_away_in_the_middle_of_its_restoration_restores_it_also_with_threads(
) {
    let threads = Runtime::Threads(4);
    with_seeds_of_each_goes(12, threads, a_leader_goes_away_in_a_restoration);
}

#[test]
fn once_its_leader_went_away_each_command_in_flight_ends_as_its_kind_says_or_goes_once_to_the_next_leader(
) {
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, _) = notes().await;
        let transport = server.transport();
        let room = |name: &str| RoomId::new(name).unwrap();
        let (a, b, c, d) = (
            room("room-a"),
            room("room-b"),
            room("room-c"),
            room("room-d"),
        );
        // A leader that answers the `ClientId` of the `Open`, the `room` of A, B and C, and the
        // first four subscriptions, and nothing more.
        let first = enter(&browser, 1).await;
        let worker = first.worker.clone();
        let (mut asked, mut watches) = (false, 0);
        let opens = [a.clone(), b.clone(), c.clone()];
        let ana = |n| Ok(Answer::ClientId(ClientId::new(format!("ana#{n}")).unwrap()));
        let answers = move |request: &Request, id| match request {
            Request::ClientId if !std::mem::replace(&mut asked, true) => Some(ana(1)),
            Request::Room(of, RoomCall::Open) if opens.contains(of) => Some(Ok(Answer::Done)),
            Request::Watch(..) if watches < 4 => {
                watches += 1;
                Some(Ok(Answer::Subscription(id)))
            }
            _ => None,
        };
        let first_got = fake_leader_with(first, said([0; 16]), Duration::ZERO, answers);
        let mut tab = Queuing::new(&browser, Queued::new(&transport, false));
        assert_eq!(tab.open(Freshness::Manual).await, ana(1));
        let page = &mut tab.page;
        for room_id in [&a, &b, &c] {
            let opening = page.call(Request::Room(room_id.clone(), RoomCall::Open));
            assert_eq!(opening.await, Ok(Answer::Done));
        }
        // Two subscriptions of A, one of B and one of C, whose first values the page confirms.
        let mut subscriptions = Vec::new();
        for (room_id, number) in [(&a, 1), (&a, 2), (&b, 3), (&c, 4)] {
            subscriptions.push(watch_note(page, room_id, number, true).await);
        }
        let [kept, unwatched, of_b, of_c] = subscriptions[..] else {
            unreachable!()
        };
        // In flight, without a reply: a write of each kind and a discard of B; a close of C and
        // an unwatch; and each of the rest.
        let table = |room_id: &RoomId, call| Request::Table(notes_of(room_id), call);
        let changes = Row::new().with("text", "Bye");
        let unknown = [
            table(&a, TableCall::Insert(new_note(5, "Hi").into())),
            table(&a, TableCall::Update(key(1, PERSON).into(), changes.into())),
            table(&a, TableCall::Delete(key(1, PERSON).into())),
            Request::Room(b.clone(), RoomCall::Discard),
        ];
        let unknown = unknown.map(|request| page.send(request));
        let done = [
            page.send(Request::Room(c.clone(), RoomCall::Close)),
            page.send(Request::Unwatch(unwatched)),
        ];
        let again = [
            Request::Room(a.clone(), RoomCall::Status),
            Request::Room(a.clone(), RoomCall::Sync),
            Request::Room(a.clone(), RoomCall::SetFreshness(Freshness::Periodic)),
            table(&a, TableCall::Get(key(1, PERSON).into())),
            table(&a, TableCall::Scan(Scan::new().into())),
            Request::ClientId,
            Request::Watch(notes_of(&a), Watch::Row(key(6, PERSON).into())),
            Request::Room(d.clone(), RoomCall::Open),
        ];
        let sent = again.clone().map(|request| page.send(request));
        let last = again[again.len() - 1].clone();
        while !first_got.lock().unwrap().contains(&last) {
            quiet(&browser).await;
        }
        // The leader goes away: the writes and the discard may have run, and the close and the
        // unwatch are done, as the subscriptions of B and C end, and the rest waits.
        worker.end();
        for id in unknown {
            assert_eq!(page.reply(id).await, Err(ClientError::OutcomeUnknown));
        }
        for id in done {
            assert_eq!(page.reply(id).await, Ok(Answer::Done));
        }
        let ended = [page.notice().await, page.notice().await];
        let ended_of = |subscription| Notice::Ended {
            tab: TAB,
            subscription,
        };
        assert!(ended.contains(&ended_of(of_b)), "{ended:?}");
        assert!(ended.contains(&ended_of(of_c)), "{ended:?}");
        quiet(&browser).await;
        for id in sent {
            assert_eq!(page.replied(id), None);
        }
        // What the page sends meanwhile waits behind them.
        let behind = table(&a, TableCall::Get(key(3, PERSON).into()));
        let late = page.send(behind.clone());
        // The next leader gets the restoration, A and its subscription that lives on, and the
        // rest, once each: nothing of B, C and the subscription that the page let go of.
        let second = enter(&browser, 2).await;
        let answers = move |request: &Request, id| match request {
            Request::Watch(..) => Some(Ok(Answer::Subscription(id))),
            Request::Room(_, RoomCall::Open) => Some(Ok(Answer::Done)),
            _ => Some(ana(2)),
        };
        let got = fake_leader_with(second, said([0; 16]), Duration::ZERO, answers);
        for (id, request) in sent.into_iter().zip(&again) {
            let reply = page.reply(id).await;
            match request {
                Request::Watch(..) => {
                    assert!(matches!(reply, Ok(Answer::Subscription(_))), "{reply:?}")
                }
                Request::Room(_, RoomCall::Open) => assert_eq!(reply, Ok(Answer::Done)),
                _ => assert_eq!(reply, ana(2)),
            }
        }
        assert_eq!(page.reply(late).await, ana(2));
        // The value of the new subscription comes; that of the one restored, the one that the
        // page has, does not come again.
        let Notice::Value { subscription, .. } = page.notice().await else {
            panic!("No value");
        };
        assert!(!subscriptions.contains(&subscription));
        let restored = [
            Request::Room(a.clone(), RoomCall::Open),
            Request::Watch(notes_of(&a), Watch::Row(key(1, PERSON).into())),
        ];
        let mut expected = Vec::from_iter(restored.iter().chain(&again));
        expected.push(&behind);
        expected.sort_by_key(|request| format!("{request:?}"));
        quiet(&browser).await;
        let got = got.lock().unwrap().clone();
        let mut sent_on = got
            .iter()
            .filter(|request| !matches!(request, Request::Confirm(_)))
            .collect::<Vec<_>>();
        sent_on.sort_by_key(|request| format!("{request:?}"));
        assert_eq!(sent_on, expected);
        assert_eq!(got[0], restored[0]);
        // In the order of the page: what is of no room that is restored goes at once, and what is
        // of A once its room answered, and before what the page sent once the leader went away.
        let [status, sync, mode, get, scan, client_id, watch, open] = &again;
        let ours = |request: &&Request| again.contains(request) || **request == behind;
        let order = got.iter().filter(ours).collect::<Vec<_>>();
        let of_a = [status, sync, mode, get, scan, watch, &behind];
        assert_eq!(order, [&[client_id, open][..], &of_a[..]].concat());
        page.came();
        let (early, notices) = (&page.early, &page.notices);
        assert!(
            early.is_empty() && notices.is_empty(),
            "{early:?} {notices:?}"
        );
        let _ = kept;
    });
}

/// A write of a follower in flight with a leader busy with it, whose commit has no reply and
/// fails, and whose Worker ends while its tab runs on: the write is `OutcomeUnknown`, and does not
/// go to the next leader. A leader that went away and runs again is of this double only, whose
/// `TestTab::end` lets go of the locks while the task of the tab goes on: here the write goes on
/// in the one that went away, after its `OutcomeUnknown`, and the test holds the weaker promise,
/// one mutation id and one outcome. In the browser, a tab lets go of its lock once its Worker
/// ended, or once its `shutdown` cut what the others sent, so that nothing runs after the
/// follower ended it; the third part of `leader_handover_write`, in the harness, holds that.
async fn a_write_in_flight_with_a_busy_leader(seed: u64) {
    let browser = TestBrowser::new(seeded(seed));
    let (server, room_id) = notes().await;
    let transport = server.transport();
    let queued = Queued::new(&transport, false);
    let leader = Queuing::leader(&browser, queued, Freshness::Manual).await;
    let opened = leader.own();
    let mut tabs = Queuing::following(&browser, &transport, &opened, 2).await;
    let page = &mut tabs[1].page;
    let room = page.call(Request::Room(room_id.clone(), RoomCall::Open));
    assert_eq!(room.await, Ok(Answer::Done));
    failing_commits(&transport);
    let (before, at) = (commits(&transport).len(), head(&server, &room_id).await);
    let mut commit = transport.hold_next_reply(ClientMessageKind::Commit);
    let insert = TableCall::Insert(new_note(2, "Hi").into());
    let writing = page.send(Request::Table(notes_of(&room_id), insert));
    commit.replied().await;
    leader.worker.end();
    assert_eq!(page.reply(writing).await, Err(ClientError::OutcomeUnknown));
    tabs[0].leads().await;
    let led = tabs[0].own();
    let page = &mut tabs[1].page;
    assert_eq!(page.call(Request::ClientId).await, led);
    assert!(is_open(page, &room_id).await);
    // The busy leader runs again, and its commits go through.
    transport.answer(|_| None);
    drop(commit);
    while head(&server, &room_id).await == at {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    transport.settled().await;
    quiet(&browser).await;
    let sent = commits(&transport)[before..].to_vec();
    let ids = sent.iter().map(|(id, _)| *id).collect::<HashSet<_>>();
    assert_eq!(ids.len(), 1, "{sent:?}");
    assert_eq!(head(&server, &room_id).await, at + 1);
    drop(leader.tab.lock().unwrap().take());
}

#[test]
fn a_write_in_flight_with_a_busy_leader_that_went_away_and_runs_again_is_unknown_and_of_one_mutation_id(
) {
    with_each_seed(false, a_write_in_flight_with_a_busy_leader);
}

#[test]
fn a_write_in_flight_with_a_busy_leader_that_went_away_is_of_one_mutation_id_also_with_threads() {
    with_each_seed_on(
        PER_SEED,
        Runtime::Threads(4),
        a_write_in_flight_with_a_busy_leader,
    );
}

/// A write of a follower that the leader began, whose commit has no reply yet, when the page of the
/// leader shuts it down. However it ends in the leader (cut by the cut of the others, which the
/// tests of the shutdown of the leader and of a hub dropped check; without that cut, ended by the
/// shutdown of its client, or done once the reply to its commit comes), and with what the
/// dispatcher publishes for another tab after the `Shutdown` dropped, the follower ends it once the
/// lock of the leader comes, once, with `OutcomeUnknown`, before the reply to the commit; and once
/// that reply comes, neither the leader that goes away nor the next of the queue, which leads,
/// tries it again: one mutation id, the head goes up once, and nothing more comes to the page.
async fn a_write_cut_by_the_shutdown_of_the_leader(seed: u64) {
    let browser = TestBrowser::new(seeded(seed));
    let (server, room_id) = notes().await;
    let transport = server.transport();
    let queued = Queued::new(&transport, false);
    let mut leader = Queuing::leader(&browser, queued, Freshness::Manual).await;
    let opened = leader.own();
    let mut tabs = Queuing::following(&browser, &transport, &opened, 2).await;
    let page = &mut tabs[1].page;
    let room = page.call(Request::Room(room_id.clone(), RoomCall::Open));
    assert_eq!(room.await, Ok(Answer::Done));
    let (before, at) = (commits(&transport).len(), head(&server, &room_id).await);
    let mut commit = transport.hold_next_reply(ClientMessageKind::Commit);
    let insert = TableCall::Insert(new_note(2, "Hi").into());
    let writing = page.send(Request::Table(notes_of(&room_id), insert));
    commit.replied().await;
    // The leader shuts down with the write of the follower in flight: it cuts it, lets go of the
    // lock of its tab, and the follower ends the write unknown, without the reply.
    leader.go(Goes::ShutsDown);
    let page = &mut tabs[1].page;
    let written = page.reply(writing).await;
    assert_eq!(written, Err(ClientError::OutcomeUnknown));
    // The reply to the commit, held, has nobody to wait for it: the call ended.
    drop(commit);
    leader.gone().await;
    tabs[0].leads().await;
    let led = tabs[0].own();
    let page = &mut tabs[1].page;
    assert_eq!(page.call(Request::ClientId).await, led);
    assert!(is_open(page, &room_id).await);
    transport.settled().await;
    quiet(&browser).await;
    let sent = commits(&transport)[before..].to_vec();
    let ids = sent.iter().map(|(id, _)| *id).collect::<HashSet<_>>();
    assert_eq!(ids.len(), 1, "{sent:?}");
    assert_eq!(head(&server, &room_id).await, at + 1);
    // Nothing more comes to the page of the follower: no other reply to the write.
    nothing_more(&browser, &mut tabs).await;
}

#[test]
fn a_write_of_a_follower_cut_by_the_shutdown_of_the_leader_ends_once_unknown_of_one_mutation_id() {
    with_each_seed(false, a_write_cut_by_the_shutdown_of_the_leader);
}

#[test]
fn a_write_of_a_follower_cut_by_the_shutdown_of_the_leader_ends_once_also_with_threads() {
    with_each_seed_on(
        PER_SEED,
        Runtime::Threads(4),
        a_write_cut_by_the_shutdown_of_the_leader,
    );
}

/// The mode that `room_id` runs in, in the client of the leader, as the status that the page asks
/// for tells.
async fn mode_of(page: &mut TestPage, room_id: &RoomId) -> Option<Freshness> {
    let status = page.call(Request::Room(room_id.clone(), RoomCall::Status));
    let Ok(Answer::Status(status)) = status.await else {
        panic!("No status");
    };
    status.worker.map(|worker| worker.freshness)
}

/// The orders of three tabs.
const ORDERS: [[usize; 3]; 6] = [
    [0, 1, 2],
    [0, 2, 1],
    [1, 0, 2],
    [1, 2, 0],
    [2, 0, 1],
    [2, 1, 0],
];

#[test]
fn the_mode_of_a_room_once_its_leader_went_away_is_that_of_its_tabs_in_any_order_of_their_restorations_with_none_on_the_way(
) {
    with_each_seed(false, |seed| async move {
        let order = ORDERS[seed as usize % ORDERS.len()];
        let browser = TestBrowser::new(seeded(seed));
        let (server, room_id) = notes().await;
        let transport = server.transport();
        // A leader in `Live`, and the next of the queue, in `Live` too.
        let queued = Queued::new(&transport, false);
        let mut leader = Queuing::leader(&browser, queued, Freshness::Live).await;
        let opened = leader.own();
        let mut next = Queuing::new(&browser, Queued::new(&transport, false));
        assert_eq!(next.open(Freshness::Live).await, opened);
        // Three tabs open A, each in its mode: the room runs in the freshest, and opens no stream.
        let mut tabs = Queuing::following(&browser, &transport, &opened, 3).await;
        let modes = [Freshness::Manual, Freshness::Periodic, Freshness::Manual];
        for (tab, mode) in tabs.iter_mut().zip(modes) {
            let room = |call| Request::Room(room_id.clone(), call);
            let moded = tab.page.call(room(RoomCall::SetFreshness(mode)));
            assert_eq!(moded.await, Ok(Answer::Done));
            let opening = tab.page.call(room(RoomCall::Open));
            assert_eq!(opening.await, Ok(Answer::Done));
        }
        let freshest = Some(Freshness::Periodic);
        assert_eq!(mode_of(&mut leader.page, &room_id).await, freshest);
        // The leader goes away, and the next one leads; the tabs learn it one by one, in the
        // order of the seed, and each restores A there with its mode, which the room runs in
        // once it opened, without the mode of the client on the way.
        let held = browser.hold_grants();
        leader.go(Goes::Dropped);
        next.leads().await;
        let mut restored = Vec::new();
        for at in order {
            held.let_through(&tabs[at].worker);
            restored.push(modes[at]);
            let fresh = match restored.contains(&Freshness::Periodic) {
                true => Freshness::Periodic,
                false => Freshness::Manual,
            };
            assert_eq!(mode_of(&mut tabs[at].page, &room_id).await, Some(fresh));
        }
        drop(held);
        assert_eq!(mode_of(&mut next.page, &room_id).await, freshest);
        let opens = transport.stream_opens();
        assert!(opens.is_empty(), "{opens:?}");
    });
}

#[test]
fn a_room_whose_restoration_waits_for_its_token_holds_back_no_command_of_another_and_its_own_get_no_in_use_at_10_s(
) {
    with_each_seed(true, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, a, b) = two_rooms().await;
        let transport = server.transport();
        let queued = Queued::new(&transport, false);
        let mut leader = Queuing::leader(&browser, queued, Freshness::Manual).await;
        let opened = leader.own();
        // The next of the queue, whose client asks the pages for the tokens of the rooms; and a
        // tab that opens A and B.
        let asks = Queued {
            platform: TestPlatform::new(&transport, true),
            ..Queued::new(&transport, false)
        };
        let mut next = Queuing::new(&browser, asks);
        assert_eq!(next.open(Freshness::Manual).await, opened);
        let mut tab = Queuing::following(&browser, &transport, &opened, 1).await;
        let page = &mut tab[0].page;
        for room_id in [&a, &b] {
            let opening = page.call(Request::Room(room_id.clone(), RoomCall::Open));
            assert_eq!(opening.await, Ok(Answer::Done));
        }
        // The leader goes away, and the next one leads: the tab restores A and B there, whose
        // opens ask its page for their tokens; what its page sends of each room waits for its
        // `room`, and the rest goes.
        leader.go(Goes::Dropped);
        next.leads().await;
        let client_id = next.queued.platform.opened().client_id();
        let read = |room_id: &RoomId| {
            let get = TableCall::Get(key(1, PERSON).into());
            Request::Table(notes_of(room_id), get)
        };
        let page = &mut tab[0].page;
        let (of_a, of_b) = (page.send(read(&a)), page.send(read(&b)));
        let mut asked = HashMap::new();
        while asked.len() < 2 {
            let Notice::Token {
                request, room_id, ..
            } = page.notice().await
            else {
                panic!("No request of a token");
            };
            asked.entry(room_id).or_insert(request);
        }
        assert_eq!(page.call(Request::ClientId).await, next.own());
        let given = Request::Token(asked[&b], Some(token(&client_id, &b)));
        assert_eq!(page.call(given).await, Ok(Answer::Done));
        assert_eq!(page.reply(of_b).await, Ok(Answer::Row(None)));
        // The clock goes past 10 s, and the read of A waits on, until its token comes.
        tokio::time::sleep(WAIT_PAST).await;
        assert_eq!(page.replied(of_a), None);
        page.came();
        let asked_again = page.notices.iter().rev().find_map(|notice| match notice {
            Notice::Token {
                request, room_id, ..
            } if *room_id == a => Some(*request),
            _ => None,
        });
        let request = asked_again.unwrap_or(asked[&a]);
        let given = Request::Token(request, Some(token(&client_id, &a)));
        assert_eq!(page.call(given).await, Ok(Answer::Done));
        assert_eq!(page.reply(of_a).await, Ok(Answer::Row(None)));
    });
}

#[test]
fn a_command_that_waited_10_s_for_the_restoration_of_its_room_waits_its_10_s_again_once_that_leader_goes_away_too(
) {
    with_each_seed(true, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, room_id) = notes().await;
        let transport = server.transport();
        let queued = Queued::new(&transport, false);
        let mut leader = Queuing::leader(&browser, queued, Freshness::Manual).await;
        let opened = leader.own();
        // The next of the queue, whose client asks the pages for the tokens of the rooms; a tab
        // that opens A; and the one after them.
        let asks = Queued {
            platform: TestPlatform::new(&transport, true),
            ..Queued::new(&transport, false)
        };
        let mut next = Queuing::new(&browser, asks);
        assert_eq!(next.open(Freshness::Manual).await, opened);
        let mut tabs = Queuing::following(&browser, &transport, &opened, 2).await;
        let opening = tabs[0]
            .page
            .call(Request::Room(room_id.clone(), RoomCall::Open));
        assert_eq!(opening.await, Ok(Answer::Done));
        // The leader goes away, and the next one leads, whose open of A asks the page for its
        // token, which does not come: a read of A waits past 10 s for that restoration.
        leader.go(Goes::Dropped);
        next.leads().await;
        let page = &mut tabs[0].page;
        let get = TableCall::Get(key(1, PERSON).into());
        let read = page.send(Request::Table(notes_of(&room_id), get));
        assert!(matches!(page.notice().await, Notice::Token { .. }));
        tokio::time::sleep(WAIT_PAST).await;
        // That one goes away too: the read waits 10 s from then, not from when it came, and goes
        // to the one after them, once it leads.
        next.go(Goes::Dropped);
        quiet(&browser).await;
        assert_eq!(tabs[0].page.replied(read), None);
        tabs[1].leads().await;
        assert_eq!(tabs[0].page.reply(read).await, Ok(Answer::Row(None)));
    });
}

/// A tab whose page opened S, of `secrets`, and B, of `notes`, as it followed the leader, with
/// the key 7 of S; the leader goes away, and the tab leads. Its client asks its page for the
/// tokens of the rooms and encrypts with the keys of the engine of its Worker, so that its
/// dispatcher restores S and B, and their opens wait for their tokens. The leader that went away,
/// the tab, its keys, S and B, and the request of the token of each.
async fn leads_restoring(
    browser: &TestBrowser<u32>,
    server: &TestServer,
) -> (Queuing, Queuing, Keyed, [RoomId; 2], HashMap<RoomId, u64>) {
    let s = server.create_room_with("room-s", "secrets", secrets_schema());
    let b = server.create_room_with("room-b", "notes", notes_schema());
    let (s, b, transport) = (s.await, b.await, server.transport());
    let leader = Queuing::leader(browser, Queued::new(&transport, false), Freshness::Manual);
    let mut leader = leader.await;
    let (keyed, mut queued) = (Keyed::default(), Queued::new(&transport, false));
    queued.platform = TestPlatform::new(&transport, true).encrypting(keyed.clone());
    let (worker, dir) = (browser.tab(), tempdir().unwrap());
    let (page, tab) = page_of_a_tab_with(&worker, &keyed.keys, queued.clone());
    let shutdown = None;
    let mut next = Queuing {
        page,
        tab,
        worker,
        dir,
        queued,
        shutdown,
    };
    assert_eq!(next.open(Freshness::Manual).await, leader.own());
    let given = next.page.send_with(Request::Key(s.clone()), 7);
    assert_eq!(next.page.reply(given).await, Ok(Answer::Done));
    for room_id in [&s, &b] {
        let open = Request::Room(room_id.clone(), RoomCall::Open);
        assert_eq!(next.page.call(open).await, Ok(Answer::Done));
    }
    leader.go(Goes::Dropped);
    next.leads().await;
    let mut asked = HashMap::new();
    while asked.len() < 2 {
        if let Notice::Token {
            request, room_id, ..
        } = next.page.notice().await
        {
            asked.entry(room_id).or_insert(request);
        }
    }
    (leader, next, keyed, [s, b], asked)
}

#[test]
fn the_tab_that_leads_holds_what_its_page_sends_of_a_room_that_it_restores_a_key_too_in_its_order_and_not_what_it_sends_of_another(
) {
    with_each_seed(true, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let server = TestServer::new();
        let (_leader, mut next, keyed, [s, b], asked) = leads_restoring(&browser, &server).await;
        let client_id = next.queued.platform.opened().client_id();
        let given = |room_id: &RoomId| {
            let token = Some(token(&client_id, room_id));
            Request::Token(asked[room_id], token)
        };
        let page = &mut next.page;
        assert_eq!(page.call(given(&b)).await, Ok(Answer::Done));
        // While S waits for its token, the page writes in S, gives the key 9 of S, writes in S
        // again, and reads in B: the read answers, and the rest waits.
        let write = |number: i64, text: &str| {
            let row = Row::new().with("number", number).with("text", text);
            Request::Table(secrets_of(&s), TableCall::Insert(row.into()))
        };
        let first = page.send(write(1, "first"));
        let keying = page.send_with(Request::Key(s.clone()), 9);
        let second = page.send(write(2, "second"));
        let read = Request::Table(notes_of(&b), TableCall::Get(key(1, PERSON).into()));
        assert_eq!(page.call(read).await, Ok(Answer::Row(None)));
        for id in [first, keying, second] {
            assert_eq!(page.replied(id), None);
        }
        // Once S opens, they go in their order: the first write takes the key before, 7.
        assert_eq!(page.call(given(&s)).await, Ok(Answer::Done));
        for id in [first, second] {
            let written = page.reply(id).await;
            assert!(matches!(written, Ok(Answer::Key(_))), "{written:?}");
        }
        assert_eq!(page.reply(keying).await, Ok(Answer::Done));
        assert_eq!(*keyed.used.lock().unwrap(), [7, 9]);
        let read = |number: i64| {
            let get = TableCall::Get(Key::new().with("number", number).into());
            Request::Table(secrets_of(&s), get)
        };
        let (first, second) = (page.call(read(1)).await, page.call(read(2)).await);
        assert!(
            matches!(first, Err(ClientError::Decryption(_))),
            "{first:?}"
        );
        assert!(matches!(second, Ok(Answer::Row(Some(_)))), "{second:?}");
    });
}

#[test]
fn what_the_tab_that_leads_holds_for_the_rooms_that_it_restores_gets_its_answer_once_its_page_shuts_down(
) {
    with_each_seed(true, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let server = TestServer::new();
        let (_leader, mut next, _, [s, b], _) = leads_restoring(&browser, &server).await;
        // A write and a key of S, and a read of B, wait for their tokens; then the page shuts
        // down, and each gets its answer.
        let page = &mut next.page;
        let row = Row::new().with("number", 1).with("text", "a secret");
        let writing = page.send(Request::Table(
            secrets_of(&s),
            TableCall::Insert(row.into()),
        ));
        let keying = page.send_with(Request::Key(s.clone()), 9);
        let get = TableCall::Get(key(1, PERSON).into());
        let reading = page.send(Request::Table(notes_of(&b), get));
        quiet(&browser).await;
        for id in [writing, keying, reading] {
            assert_eq!(page.replied(id), None);
        }
        let shutdown = page.send(Request::Shutdown);
        let closed = |room_id: &RoomId| Err(ClientError::RoomClosed(room_id.clone()));
        assert_eq!(page.reply(writing).await, closed(&s));
        assert_eq!(page.reply(keying).await, Ok(Answer::Done));
        assert_eq!(page.reply(reading).await, closed(&b));
        assert_eq!(page.reply(shutdown).await, Ok(Answer::Done));
    });
}

/// Past the 10 s that a command waits without a leader.
const WAIT_PAST: Duration = Duration::from_secs(11);

#[test]
fn a_watch_with_its_value_in_flight_once_its_leader_went_away_gets_the_value_of_the_next_only_once_confirmed_and_the_same_value_does_not_come_again(
) {
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, room_id) = notes().await;
        let transport = server.transport();
        let queued = Queued::new(&transport, false);
        let mut leader = Queuing::leader(&browser, queued, Freshness::Manual).await;
        let opened = leader.own();
        let mut tabs = Queuing::following(&browser, &transport, &opened, 2).await;
        let page = &mut tabs[1].page;
        let room = page.call(Request::Room(room_id.clone(), RoomCall::Open));
        assert_eq!(room.await, Ok(Answer::Done));
        // Three subscriptions: the page does not confirm the value of the first, whose note
        // changes, nor that of the third, whose note does not; it confirms that of the second.
        let changes = watch_note(page, &room_id, 5, false).await;
        let confirmed_one = watch_note(page, &room_id, 6, true).await;
        let unchanged = watch_note(page, &room_id, 7, false).await;
        // The leader goes away, and the next leads, whose page writes the note 5: the tab
        // restores A, and subscribes again the second only.
        leader.go(Goes::Dropped);
        tabs[0].leads().await;
        let next = &mut tabs[0].page;
        let opening = next.call(Request::Room(room_id.clone(), RoomCall::Open));
        assert_eq!(opening.await, Ok(Answer::Done));
        let insert = TableCall::Insert(new_note(5, "Hi").into());
        let inserted = next.call(Request::Table(notes_of(&room_id), insert));
        assert_eq!(inserted.await, Ok(Answer::Key(key(5, PERSON))));
        watches_in(&browser, next, &room_id, 1).await;
        let page = &mut tabs[1].page;
        assert!(is_open(page, &room_id).await);
        quiet(&browser).await;
        page.came();
        assert!(page.notices.is_empty(), "{:?}", page.notices);
        // Once the page confirms the value it has of the first, it subscribes again, and its new
        // value comes, once; once it confirms that of the third, the same comes not again.
        confirmed(page, changes).await;
        let row = Some(note(5, PERSON, "Hi"));
        assert_eq!(page.notice().await, row_of(changes, row));
        confirmed(page, unchanged).await;
        watches_in(&browser, &mut tabs[0].page, &room_id, 3).await;
        let page = &mut tabs[1].page;
        confirmed(page, changes).await;
        nothing_more(&browser, &mut tabs).await;
        let _ = confirmed_one;
    });
}

#[test]
fn a_room_that_does_not_open_again_with_the_next_leader_ends_its_watches_with_its_error_and_leaves_the_registry(
) {
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, _) = notes().await;
        let transport = server.transport();
        let room = |name: &str| RoomId::new(name).unwrap();
        let (a, b) = (room("room-a"), room("room-b"));
        let ana = |n| Ok(Answer::ClientId(ClientId::new(format!("ana#{n}")).unwrap()));
        // A leader that serves the tab; the tab opens A and B, and watches two notes of A, the
        // first of whose values its page confirms, and one of B.
        let first = enter(&browser, 1).await;
        let worker = first.worker.clone();
        let answers = move |request: &Request, id| match request {
            Request::Room(_, RoomCall::Open) => Some(Ok(Answer::Done)),
            Request::Watch(..) => Some(Ok(Answer::Subscription(id))),
            _ => Some(ana(1)),
        };
        let _first = fake_leader_with(first, said([0; 16]), Duration::ZERO, answers);
        let mut tab = Queuing::new(&browser, Queued::new(&transport, false));
        assert_eq!(tab.open(Freshness::Manual).await, ana(1));
        let page = &mut tab.page;
        for room_id in [&a, &b] {
            let opening = page.call(Request::Room(room_id.clone(), RoomCall::Open));
            assert_eq!(opening.await, Ok(Answer::Done));
        }
        let confirmed_one = watch_note(page, &a, 1, true).await;
        let unconfirmed = watch_note(page, &a, 2, false).await;
        let of_b = watch_note(page, &b, 3, true).await;
        // The leader goes away; the next one refuses to open A again.
        worker.end();
        let refused = ClientError::Storage("The room does not open".to_string());
        let second = enter(&browser, 2).await;
        let (refusing, of) = (refused.clone(), a.clone());
        let answers = move |request: &Request, id| match request {
            Request::Room(room_id, RoomCall::Open) if *room_id == of => Some(Err(refusing.clone())),
            Request::Room(_, RoomCall::Open) => Some(Ok(Answer::Done)),
            Request::Watch(..) => Some(Ok(Answer::Subscription(id))),
            _ => Some(ana(2)),
        };
        let second_worker = second.worker.clone();
        let got = fake_leader_with(second, said([0; 16]), Duration::ZERO, answers);
        assert_eq!(page.call(Request::ClientId).await, ana(2));
        // The subscriptions of A get its error as their value, and end, the second once its
        // page confirmed the value it has; that of B lives on, subscribed again.
        let value = |subscription| Notice::Value {
            tab: TAB,
            subscription,
            value: Err(refused.clone()),
        };
        let ended = |subscription| Notice::Ended {
            tab: TAB,
            subscription,
        };
        assert_eq!(page.notice().await, value(confirmed_one));
        confirmed(page, confirmed_one).await;
        assert_eq!(page.notice().await, ended(confirmed_one));
        quiet(&browser).await;
        page.came();
        assert!(page.notices.is_empty(), "{:?}", page.notices);
        confirmed(page, unconfirmed).await;
        assert_eq!(page.notice().await, value(unconfirmed));
        confirmed(page, unconfirmed).await;
        assert_eq!(page.notice().await, ended(unconfirmed));
        let rewatched = Request::Watch(notes_of(&b), Watch::Row(key(3, PERSON).into()));
        while !got.lock().unwrap().contains(&rewatched) {
            quiet(&browser).await;
        }
        // A left the registry: without a leader, its front answers its close as of a room that is
        // closed, and that of B as of one that is open.
        second_worker.end();
        while second_worker.kept() != (0, 0) || tab.worker.kept() != (2, 1) {
            quiet(&browser).await;
        }
        let page = &mut tab.page;
        let closing = page.call(Request::Room(a.clone(), RoomCall::Close));
        assert_eq!(closing.await, Err(ClientError::RoomClosed(a.clone())));
        let closing = page.call(Request::Room(b.clone(), RoomCall::Close));
        assert_eq!(closing.await, Ok(Answer::Done));
        assert_eq!(page.notice().await, ended(of_b));
    });
}

/// A follower that goes away in the middle of its restoration in the next leader, as a farewell
/// with `farewell`, or as a Worker that ends: the next leader lets go of what was of it, also of
/// the room that its restoration opened.
async fn a_follower_goes_away_in_its_restoration(seed: u64, farewell: bool) {
    let browser = TestBrowser::new(seeded(seed));
    let (server, room_id) = notes().await;
    let transport = server.transport();
    let queued = Queued::new(&transport, false);
    let mut leader = Queuing::leader(&browser, queued, Freshness::Manual).await;
    let opened = leader.own();
    let mut tabs = Queuing::following(&browser, &transport, &opened, 2).await;
    let page = &mut tabs[1].page;
    let room = page.call(Request::Room(room_id.clone(), RoomCall::Open));
    assert_eq!(room.await, Ok(Answer::Done));
    let _watching = watch_note(page, &room_id, 1, true).await;
    // The leader goes away, and the next leads, with no room of its page; the tab finds it, and
    // its restoration of A there, the first `room` in its client, has no reply yet.
    let mut registering = transport.hold_next_reply(ClientMessageKind::RegisterClient);
    leader.go(Goes::Dropped);
    tabs[0].leads().await;
    tabs[1].found(&browser, 2).await;
    registering.replied().await;
    // It goes away, and then its restoration gets its reply: its farewell waits for it.
    let farewell = match farewell {
        true => Some(tabs[1].page.send(Request::Shutdown)),
        false => {
            tabs[1].go(Goes::Ends);
            None
        }
    };
    drop(registering);
    if let Some(id) = farewell {
        assert_eq!(tabs[1].page.reply(id).await, Ok(Answer::Done));
    }
    let_go(&browser, &tabs[1].worker).await;
    // The next leader keeps nothing of it: neither its registration (its channel and its request
    // of the lock of the tab), nor A, nor its subscription.
    while tabs[0].worker.kept() != (2, 1) {
        quiet(&browser).await;
    }
    let next = &mut tabs[0].page;
    while is_open(next, &room_id).await {
        quiet(&browser).await;
    }
    let opening = next.call(Request::Room(room_id.clone(), RoomCall::Open));
    assert_eq!(opening.await, Ok(Answer::Done));
    let status = next.call(Request::Room(room_id.clone(), RoomCall::Status));
    let Ok(Answer::Status(status)) = status.await else {
        panic!("No status");
    };
    assert_eq!(status.watches, 0);
}

#[test]
fn the_next_leader_keeps_nothing_of_a_follower_that_says_goodbye_in_the_middle_of_its_restoration()
{
    with_each_seed(false, |seed| {
        a_follower_goes_away_in_its_restoration(seed, true)
    });
}

#[test]
fn the_next_leader_keeps_nothing_of_a_follower_that_ends_in_the_middle_of_its_restoration() {
    with_each_seed(false, |seed| {
        a_follower_goes_away_in_its_restoration(seed, false)
    });
}

/// The directory comes to a follower before the release of the lock of the tab of its leader,
/// which went away with a write of the follower in flight; another follower learns it only once
/// the first leads.
async fn the_directory_before_the_lock_of_the_leader(seed: u64) {
    let browser = TestBrowser::new(seeded(seed));
    let (server, room_id) = notes().await;
    let transport = server.transport();
    let queued = Queued::new(&transport, false);
    let mut leader = Queuing::leader(&browser, queued, Freshness::Manual).await;
    let opened = leader.own();
    let mut tabs = Queuing::following(&browser, &transport, &opened, 2).await;
    let page = &mut tabs[0].page;
    let room = page.call(Request::Room(room_id.clone(), RoomCall::Open));
    assert_eq!(room.await, Ok(Answer::Done));
    let watching = watch_note(page, &room_id, 1, true).await;
    failing_commits(&transport);
    let before = commits(&transport).len();
    let mut commit = transport.hold_next_reply(ClientMessageKind::Commit);
    let insert = TableCall::Insert(new_note(2, "Hi").into());
    let writing = page.send(Request::Table(notes_of(&room_id), insert));
    commit.replied().await;
    // The grants are held back: the leader goes away, and the directory comes to the first
    // before it learns it; its write in flight is unknown, and it leads, with A and its
    // subscription restored.
    let held = browser.hold_grants();
    leader.go(Goes::Dropped);
    tabs[0].queued.lock.add_permits(1);
    let page = &mut tabs[0].page;
    assert_eq!(page.reply(writing).await, Err(ClientError::OutcomeUnknown));
    let led = page.call(Request::ClientId).await;
    assert_eq!(led, tabs[0].own());
    let page = &mut tabs[0].page;
    watches_in(&browser, page, &room_id, 1).await;
    // The other follower sends its leader a command, which gets no reply until it learns that
    // the leader went away: then it goes once to the first, which serves it.
    let asking = tabs[1].page.send(Request::ClientId);
    quiet(&browser).await;
    assert_eq!(tabs[1].page.replied(asking), None);
    drop(held);
    assert_eq!(tabs[1].page.reply(asking).await, led);
    // The write ran in neither: the one that went away let go of it, and no attempt came after.
    transport.answer(|_| None);
    drop(commit);
    transport.settled().await;
    let page = &mut tabs[0].page;
    let insert = TableCall::Insert(new_note(3, "Hello again").into());
    let written = page.call(Request::Table(notes_of(&room_id), insert));
    assert_eq!(written.await, Ok(Answer::Key(key(3, PERSON))));
    let sent = commits(&transport)[before..].to_vec();
    let ids = sent.iter().map(|(id, _)| *id).collect::<HashSet<_>>();
    assert_eq!(ids.len(), 2, "{sent:?}");
    nothing_more(&browser, &mut tabs).await;
    let _ = watching;
}

#[test]
fn a_follower_that_gets_the_directory_before_the_lock_of_its_leader_stops_following_it_ends_its_write_unknown_and_leads_with_its_page_restored(
) {
    with_each_seed(false, the_directory_before_the_lock_of_the_leader);
}

#[test]
fn a_follower_that_gets_the_directory_before_the_lock_of_its_leader_leads_also_with_threads() {
    with_each_seed_on(
        PER_SEED,
        Runtime::Threads(4),
        the_directory_before_the_lock_of_the_leader,
    );
}

#[test]
fn the_open_that_fails_of_a_follower_that_gets_the_directory_leaves_it_with_its_error_for_what_its_page_had_and_the_next_leads(
) {
    with_each_seed(false, |seed| async move {
        let browser = TestBrowser::new(seeded(seed));
        let (server, a, b) = two_rooms().await;
        let transport = server.transport();
        let queued = Queued::new(&transport, false);
        let mut leader = Queuing::leader(&browser, queued, Freshness::Manual).await;
        let opened = leader.own();
        // Two tabs that follow it: the open of the first fails once it gets the lock.
        let fails = Queued {
            fails: true,
            ..Queued::new(&transport, false)
        };
        let mut failing = Queuing::new(&browser, fails);
        assert_eq!(failing.open(Freshness::Manual).await, opened);
        let mut next = Queuing::following(&browser, &transport, &opened, 1).await;
        // The first opens A, and watches a note of it; and opens B, whose registration has no
        // reply as the leader goes away, so that its open goes again.
        let page = &mut failing.page;
        let opening = page.call(Request::Room(a.clone(), RoomCall::Open));
        assert_eq!(opening.await, Ok(Answer::Done));
        let watching = watch_note(page, &a, 1, true).await;
        let mut registering = transport.hold_next_reply(ClientMessageKind::RegisterClient);
        let opening = page.send(Request::Room(b.clone(), RoomCall::Open));
        registering.replied().await;
        leader.go(Goes::Dropped);
        while failing.worker.kept() != (2, 1) {
            quiet(&browser).await;
        }
        let page = &mut failing.page;
        let waited = [
            page.send(Request::Room(a.clone(), RoomCall::Status)),
            page.send(Request::ClientId),
        ];
        // Its open gets the lock, and fails: what its page had gets the error, its subscription
        // ends with it, and it leaves the directory, without going back to the queue.
        failing.queued.lock.add_permits(1);
        let failed = Err(ClientError::Storage("The open failed".to_string()));
        for id in [opening].into_iter().chain(waited) {
            assert_eq!(page.reply(id).await, failed);
        }
        let value = Notice::Value {
            tab: TAB,
            subscription: watching,
            value: failed.clone(),
        };
        assert_eq!(page.notice().await, value);
        confirmed(page, watching).await;
        let ended = Notice::Ended {
            tab: TAB,
            subscription: watching,
        };
        assert_eq!(page.notice().await, ended);
        let_go(&browser, &failing.worker).await;
        // The next of the queue leads; the first, whose dispatcher did not open, opens again,
        // and follows it.
        drop(registering);
        next[0].leads().await;
        quiet(&browser).await;
        assert_eq!(failing.queued.opens.load(Ordering::SeqCst), 1);
        let refused = failing.page.call(Request::ClientId).await;
        assert!(
            matches!(refused, Err(ClientError::Config(_))),
            "{refused:?}"
        );
        assert_eq!(failing.open(Freshness::Manual).await, next[0].own());
        let page = &mut failing.page;
        assert!(!is_open(page, &a).await);
        assert!(!failing.queued.opened_one());
        nothing_more(&browser, &mut next).await;
    });
}
