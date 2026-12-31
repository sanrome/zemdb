//! What a hostile member of a room sends, or whoever has no token: bodies at the edge of the
//! limit, bodies whose length is not what they say, and frames at random.

use crate::fuzz::{mutate, mutation_id, operation, Rng};
use crate::wire::{team_of, Member, Reply, Socket, Wire};
use futures::future::join_all;
use futures::StreamExt;
use reqwest::Method;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;
use zemdb_client::endpoint;
use zemdb_core::protocol::PROTOCOL_HEADER_LEN;
use zemdb_core::{
    decode_client_message, encode_message, validate_snapshot_envelope, ClientId, ClientMessage,
    CompactRow, CorrelationId, ErrorCode, Operation, PrimaryKey, RoomId, SequenceNumber,
    ServerMessage, SnapshotCompression, SnapshotEnvelopeHeader, Value, MAX_FRAME_SIZE,
};
use zemdb_e2e::ROOM;
use zemdb_server::api::router::MAX_REGISTER_BODY_SIZE;

/// A snapshot of `len` bytes, valid for the server, which does not look into its body.
fn snapshot(len: usize) -> Vec<u8> {
    let header = |body: &[u8]| {
        let len = u32::try_from(body.len()).unwrap();
        SnapshotEnvelopeHeader::for_body(SnapshotCompression::Raw, len, body).to_bytes()
    };
    let body = vec![7; len - header(&[]).len()];
    [&header(&body)[..], &body].concat()
}

/// A body of the most bytes that a request may have passes, whole, and one with a byte more does
/// not, whether it says its length or not; and so with the limit of a registration, which is its
/// own. Of `member`, who joined a room that has an operation.
pub async fn edge(wire: &Wire, member: &Member) {
    // A name of a megabyte has a length of as many bytes as the longest.
    let commit = |len| encode_message(&member.commit(1, team_of(1, len))).unwrap();
    let largest = commit(MAX_FRAME_SIZE - (commit(1 << 20).len() - (1 << 20)));
    assert_eq!(largest.len(), MAX_FRAME_SIZE);
    // A token of any length that says so in as many bytes as the longest here.
    let register = |len| encode_message(&registration(member, "t".repeat(len))).unwrap();
    let register = register(MAX_REGISTER_BODY_SIZE - (register(1000).len() - 1000));
    assert_eq!(register.len(), MAX_REGISTER_BODY_SIZE);
    let snapshot = snapshot(MAX_FRAME_SIZE);
    let hash = ServerMessage::compute_snapshot_hash(&snapshot);
    let head = member.head(wire).await;
    for says_its_length in [true, false] {
        let post = |route: &'static str, body: Vec<u8>| {
            let request = {
                let request = wire.post(&member.path(route), &member.token);
                let request = request.header("x-snapshot-head-seq", head.get());
                match says_its_length {
                    true => request.body(body),
                    false => {
                        let parts: Vec<_> = body.chunks(1 << 20).map(<[u8]>::to_vec).collect();
                        let parts = futures::stream::iter(parts).map(Ok::<_, std::io::Error>);
                        request.body(reqwest::Body::wrap_stream(parts))
                    }
                }
            };
            Reply::to(request)
        };
        let over = |mut body: Vec<u8>| {
            body.push(0);
            body
        };
        let context = format!("{}, says its length: {says_its_length}", wire.name);
        // The room read the operation: it answers to its request, that no record of the log can
        // hold it with what goes around it.
        let reply = post("commit", largest.clone()).await.unwrap();
        match reply.message() {
            Some(ServerMessage::Error {
                correlation_id: Some(_),
                message,
                ..
            }) if reply.status == 400 && message.contains("log record") => {}
            other => panic!("{context}: {}: {other:?}", reply.status),
        }
        // And this one it takes.
        let reply = post("snapshot/upload", snapshot.clone()).await.unwrap();
        match reply.message() {
            Some(ServerMessage::SnapshotStaged { snapshot_hash, .. }) if snapshot_hash == hash => {}
            other => panic!("{context}: {}: {other:?}", reply.status),
        }
        // It read the registration too, whose token is not one.
        let reply = post("register", register.clone()).await.unwrap();
        let read = reply.is_error(401, ErrorCode::Unauthorized);
        assert!(read, "{context}: {reply:?}");
        for (route, body) in [
            ("commit", &largest),
            ("snapshot/upload", &snapshot),
            ("register", &register),
        ] {
            let reply = post(route, over(body.clone())).await;
            let reply = reply.unwrap_or_else(|err| panic!("{context}: {route}: {err:?}"));
            let refused = reply.is_error(413, ErrorCode::BadRequest);
            assert!(refused, "{context}: {route}: {reply:?}");
        }
    }
}

/// Requests of whoever has no token, one after the other until `ended`, whose body is of `len`
/// bytes and comes a moment after its head: the server may refuse them before it arrives. Each one
/// is told so. Gives how many.
pub async fn send_refused(wire: &Wire, member: &Member, len: usize, ended: &AtomicBool) -> usize {
    let mut sent = 0;
    while !ended.load(Ordering::Relaxed) {
        let body = futures::stream::once(async move {
            tokio::time::sleep(Duration::from_millis(1)).await;
            Ok::<_, std::io::Error>(vec![0; len])
        });
        let request = wire.post(&member.path("commit"), "bad");
        let request = request.header("content-length", len);
        let reply = Reply::to(request.body(reqwest::Body::wrap_stream(body))).await;
        let refused = |reply: &Reply| reply.is_error(401, ErrorCode::Unauthorized);
        let told = reply.as_ref().is_ok_and(refused);
        assert!(told, "{}: {len} bytes, after {sent}: {reply:?}", wire.name);
        sent += 1;
    }
    sent
}

/// The registration of `member` with `token`.
fn registration(member: &Member, token: String) -> ClientMessage {
    ClientMessage::RegisterClient {
        correlation_id: CorrelationId::new(1),
        room_id: member.room.clone(),
        client_id: member.client.clone(),
        auth_token: token,
        current_seq: None,
        known_incarnation: None,
    }
}

/// How a request goes on after what it sends of its body.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Then {
    /// It says that this is all.
    Ends,
    /// It stays open, and sends nothing more.
    Waits,
    /// It sends it a byte at a time, far below the least rate.
    Drips,
}

/// How often a body that drips sends a byte: at most 100 in a second.
const DRIP: Duration = Duration::from_millis(10);

/// Bodies whose length is not the one they say, or that do not arrive, each with a commit that is
/// valid but for that. All are refused, and none is sequenced. `member` joined the room.
pub async fn lies(wire: &Wire, member: &Member) {
    let commit = encode_message(&member.commit(2, team_of(2, 250))).unwrap();
    let head = member.head(wire).await;
    match wire.http2 {
        true => http2_lies(wire, member, &commit).await,
        false => http1_lies(wire, member, &commit).await,
    }
    for (route, frame) in frames_that_say_more(member) {
        let request = wire.post(&member.path(route), &member.token).body(frame);
        let reply = Reply::to(request).await.unwrap();
        let refused = reply.is_error(400, ErrorCode::BadRequest);
        assert!(refused, "{}: {route}: {reply:?}", wire.name);
    }
    assert_eq!(member.head(wire).await, head, "{}", wire.name);
}

async fn http1_lies(wire: &Wire, member: &Member, commit: &[u8]) {
    let whole = commit.len();
    let length = |len: usize| format!("content-length: {len}\r\n");
    let huge = format!("content-length: {}\r\n", u64::MAX);
    let two = length(whole) + &length(whole + 1);
    let chunked = "transfer-encoding: chunked\r\n".to_string();
    let chunk = [b"ffffff\r\n", commit].concat();
    let cases = [
        ("cut", length(whole), &commit[..whole - 1], Then::Ends),
        ("longer", length(whole + 1), commit, Then::Ends),
        ("the longest", huge, commit, Then::Ends),
        ("shorter", length(whole - 1), commit, Then::Waits),
        ("two lengths", two, commit, Then::Waits),
        ("a longer chunk", chunked.clone(), &chunk[..], Then::Ends),
        ("no chunks", length(whole) + &chunked, commit, Then::Ends),
        ("late", length(whole + 1), commit, Then::Waits),
        ("dripped", length(whole), commit, Then::Drips),
    ];
    // The proxy gives an answer in HTTP/1.1 once it has the whole body, or after a minute: the one
    // that drips gets to its end, long after the server refused it, and this one does not.
    let cases = cases.into_iter();
    let cases = cases.filter(|(name, ..)| !(wire.proxied && *name == "late"));
    let cases = cases.map(|(name, lengths, body, then)| async move {
        let mut socket = wire.connect().await;
        let head = head(member, "POST", "commit", &lengths);
        // One that is refused may be closed before it is all sent.
        let _ = socket.write_all(head.as_bytes()).await;
        let reply = match then {
            Then::Drips => {
                let (mut from, mut to) = tokio::io::split(socket);
                let drip = async {
                    for byte in body {
                        tokio::time::sleep(DRIP).await;
                        let _ = to.write_all(&[*byte]).await;
                    }
                    std::future::pending().await
                };
                tokio::select! {
                    () = drip => None,
                    reply = Reply::from(&mut from) => reply,
                }
            }
            Then::Ends | Then::Waits => {
                let _ = socket.write_all(body).await;
                if then == Then::Ends {
                    let _ = socket.shutdown().await;
                }
                Reply::from(&mut socket).await
            }
        };
        let reply = reply.unwrap_or_else(|| panic!("{}: {name}: no answer", wire.name));
        assert_refused(wire, name, &reply, matches!(name, "late" | "dripped"));
    });
    join_all(cases).await;
}

async fn http2_lies(wire: &Wire, member: &Member, commit: &[u8]) {
    let whole = commit.len();
    let cases = [
        ("cut", whole, &commit[..whole - 1], Then::Ends),
        ("longer", whole + 1, commit, Then::Ends),
        ("shorter", whole - 1, commit, Then::Ends),
        ("late", whole + 1, commit, Then::Waits),
        ("dripped", whole, commit, Then::Drips),
    ];
    let cases = cases.map(|(name, len, body, then)| async move {
        let request = wire.post(&member.path("commit"), &member.token);
        let request = request.header("content-length", len);
        let (pause, size) = match then {
            Then::Drips => (DRIP, 1),
            Then::Ends | Then::Waits => (Duration::ZERO, body.len()),
        };
        let parts: Vec<_> = body.chunks(size).map(<[u8]>::to_vec).collect();
        let parts = futures::stream::iter(parts).then(move |part| async move {
            tokio::time::sleep(pause).await;
            Ok::<_, std::io::Error>(part)
        });
        let reply = Reply::to(match then {
            Then::Ends => request.body(body.to_vec()),
            Then::Waits | Then::Drips => {
                let parts = parts.chain(futures::stream::pending());
                request.body(reqwest::Body::wrap_stream(parts))
            }
        });
        match reply.await {
            Ok(reply) => assert_refused(wire, name, &reply, then != Then::Ends),
            // The stream is reset: in HTTP/2 the length is a rule of the protocol.
            Err(err) => {
                let reset = then == Then::Ends && !err.is_timeout();
                assert!(reset, "{}: {name}: {err:?}", wire.name);
            }
        }
    });
    join_all(cases).await;
}

/// Refused by the server, with its frame or before its routes; or by the proxy, whose request to
/// the server broke with the one it was given. One that is `late` has to be told so.
fn assert_refused(wire: &Wire, name: &str, reply: &Reply, late: bool) {
    let refused = match reply.status {
        408 => reply.is_error(408, ErrorCode::RequestTimeout),
        _ if late => false,
        502 => wire.proxied && reply.body.is_empty(),
        400..=499 => reply.body.is_empty() || reply.is_error(400, ErrorCode::BadRequest),
        _ => false,
    };
    assert!(refused, "{}: {name}: {reply:?}", wire.name);
}

/// Frames of the routes that say that something in them, a token, a row, a value or a chunk of a
/// snapshot, is longer than what they bring: than their own length, or than any.
fn frames_that_say_more(member: &Member) -> Vec<(&'static str, Vec<u8>)> {
    let register = registration(member, String::new());
    let chunk = ClientMessage::UploadSnapshotChunk {
        correlation_id: CorrelationId::new(1),
        room_id: member.room.clone(),
        snapshot_head_seq: SequenceNumber::new(1),
        chunk_index: 0,
        total_chunks: 1,
        total_bytes: 1,
        snapshot_hash: [0; 32],
        data: bytes::Bytes::new(),
        room_incarnation: 0,
    };
    let insert = |values: &[Value]| {
        let row = CompactRow::new(values.to_vec());
        member.commit(3, Operation::insert(0, PrimaryKey::single(3), row, 1))
    };
    // Each has an empty one so many bytes before its end, with its length in the first of them.
    let frames = [
        ("register", register, 3),
        ("commit", insert(&[]), 1),
        ("commit", insert(&[Value::from("")]), 1),
        ("snapshot/upload-chunk", chunk, 2),
    ];
    let mut lying = Vec::new();
    for (route, message, from_end) in frames {
        let frame = encode_message(&message).unwrap();
        let (before, after) = frame.split_at(frame.len() - from_end);
        assert_eq!(after[0], 0);
        let almost_all = [&[0xFC][..], &16_000_000_u32.to_le_bytes()].concat();
        let more_than_any = [&[0xFD][..], &u64::MAX.to_le_bytes()].concat();
        for length in [almost_all, more_than_any] {
            lying.push((route, [before, &length, &after[1..], &[1; 100]].concat()));
        }
    }
    // And a row that brings all that it says: as many nulls, of a byte each, as fit in a frame. In
    // memory they would take 24 times that.
    let mut nulls = encode_message(&insert(&[])).unwrap();
    assert_eq!(nulls.pop(), Some(0));
    let len = MAX_FRAME_SIZE - nulls.len() - 5;
    nulls.push(0xFC);
    nulls.extend(u32::try_from(len).unwrap().to_le_bytes());
    nulls.resize(MAX_FRAME_SIZE, 0);
    lying.push(("commit", nulls));
    lying
}

/// The token of a request at random.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Token {
    Valid,
    Missing,
    Altered,
    /// Of another room.
    Elsewhere,
}

/// The routes of a room.
pub const ROUTES: [&str; 11] = [
    "register",
    "commit",
    "sync",
    "ack",
    "heartbeat",
    "schema",
    "deregister",
    "snapshot/upload",
    "snapshot/chunk",
    "snapshot/upload-chunk",
    "events",
];

/// Who asks for a chunk of a snapshot. Each takes a frame of the budget of responses until it is
/// read, so more at once could leave none for the others, and be refused for it.
static CHUNKS: Mutex<()> = Mutex::const_new(());

/// How many requests of each route the server took.
pub type Taken = BTreeMap<&'static str, usize>;

/// `cases` requests to the routes of the room of `member`, one after the other, with bodies and
/// tokens at random from `seed`: valid, damaged, or neither. Each has the answer of its token, and
/// one that is taken deserved it. A failure says the seed and the case, which give its request.
pub async fn send_at_random(wire: &Wire, member: &Member, seed: u64, cases: u64) -> Taken {
    let incarnation = member.join(wire).await;
    let mut taken = Taken::new();
    stray(wire, member).await;
    for case in 0..cases {
        let mut rng = Rng::new(seed ^ case.wrapping_mul(0xD1B5_4A32_D192_ED03));
        let route = *rng.pick(&ROUTES);
        let _alone = match route {
            "snapshot/chunk" => Some(CHUNKS.lock().await),
            _ => None,
        };
        match random(wire, member, incarnation, route, &mut rng).await {
            Ok(true) => {
                *taken.entry(route).or_default() += 1;
                if route == "deregister" {
                    member.join(wire).await;
                }
            }
            Ok(false) => {}
            Err(err) => panic!(
                "{}: case {case} of seed {seed:#x}: {route}: {err}",
                wire.name
            ),
        }
    }
    taken
}

/// Requests of `member` to what is not a route, or not a room: each is refused with a frame.
async fn stray(wire: &Wire, member: &Member) {
    let long = format!("/rooms/{}/commit", "a".repeat(65));
    let paths = [
        "/rooms/hostile/nothing",
        "/rooms/hostile/commit/",
        "/rooms/%00/commit",
        "/rooms/%ff/commit",
        "/rooms/..%2f..%2fdata/commit",
        "/rooms/a%2fb/snapshot/upload",
        &long,
    ];
    let strays = paths.map(|path| (Method::POST, path));
    let methods = [
        (Method::GET, "/rooms/hostile/commit"),
        (Method::DELETE, "/rooms/hostile/snapshot/upload"),
        (Method::POST, "/rooms/hostile/events"),
    ];
    for (method, path) in strays.into_iter().chain(methods) {
        let request = wire.request(method.clone(), path, Some(&member.token));
        let request = request.body("ZM");
        let reply = Reply::to(request).await.unwrap();
        let refused = [400, 404, 405].contains(&reply.status);
        let refused = refused && reply.is_error(reply.status, ErrorCode::BadRequest);
        assert!(refused, "{}: {method} {path}: {reply:?}", wire.name);
    }
}

/// A request at random to `route`, and whether it was taken: an error, if it should not have been,
/// or if it was refused in another way than its own.
async fn random(
    wire: &Wire,
    member: &Member,
    incarnation: u128,
    route: &'static str,
    rng: &mut Rng,
) -> Result<bool, String> {
    let token = match rng.below(10) {
        0 => Token::Missing,
        1 => Token::Altered,
        2 => Token::Elsewhere,
        _ => Token::Valid,
    };
    let text = match token {
        Token::Altered => Some(altered(&member.token, rng)),
        Token::Missing => None,
        Token::Valid | Token::Elsewhere => Some(member.token.clone()),
    };
    // The token of a member of the hostile room, in the room of the others.
    let room = match token {
        Token::Elsewhere => RoomId::new(ROOM).unwrap(),
        _ => member.room.clone(),
    };
    let sent = text.clone().unwrap_or_default();
    let mut body = body(member, &room, &sent, incarnation, route, rng);
    let damaged = rng.coin();
    if damaged {
        let others = [encode_message(&member.commit(5, team_of(5, 5))).unwrap()];
        mutate(rng, &mut body, PROTOCOL_HEADER_LEN, &others);
    }
    let (method, seq) = match route {
        "events" => (Method::GET, None),
        "snapshot/upload" if rng.chance(1, 4) => {
            let odd = ["0", "-1", "", "x", "18446744073709551616", "99999"];
            (Method::POST, Some(*rng.pick(&odd)))
        }
        _ => (Method::POST, Some("1")),
    };
    // A browser gives it in the URL.
    let in_url = route == "events" && rng.coin();
    let query = text.as_ref().filter(|_| in_url);
    let query = query.map_or(String::new(), |token| format!("?token={token}"));
    let path = format!("/rooms/{room}/{route}{query}");
    let mut request = wire.request(method, &path, text.as_deref().filter(|_| !in_url));
    if let Some(seq) = seq {
        request = request
            .header("x-snapshot-head-seq", seq)
            .body(body.clone());
    }
    let sent = format!("{token:?} {seq:?}, damaged: {damaged}, {body:02x?}");
    let mut response = request
        .send()
        .await
        .map_err(|err| format!("{err:?}: {sent}"))?;
    let status = response.status().as_u16();
    if route == "events" && status == 200 {
        let opens = response
            .chunk()
            .await
            .map_err(|err| format!("{err:?}: {sent}"))?;
        let opens = opens.is_some_and(|opens| opens.starts_with(b": open"));
        return match opens && token == Token::Valid {
            true => Ok(true),
            false => Err(format!("a stream, with a token {token:?}")),
        };
    }
    let reply = Reply::of(response).await;
    let reply = reply.map_err(|err| format!("{err:?}: {sent}"))?;
    // The token of a registration is in its frame.
    let by_token = route != "register" || !damaged;
    let right = match token {
        Token::Missing | Token::Altered if by_token => reply.is_error(401, ErrorCode::Unauthorized),
        Token::Elsewhere if by_token => reply.is_error(403, ErrorCode::Forbidden),
        _ if status == 200 => {
            !matches!(reply.message(), None | Some(ServerMessage::Error { .. }))
                && deserves(member, route, &body)
        }
        _ => {
            let refused = matches!(reply.message(), Some(ServerMessage::Error { .. }));
            refused && (400..500).contains(&status)
        }
    };
    match right {
        true => Ok(status == 200),
        false => Err(format!("{status} {:?}: {sent}", reply.message())),
    }
}

/// Whether `body` is what `route` takes from `member`: whatever its damage, a valid request in its
/// own name.
fn deserves(member: &Member, route: &str, body: &[u8]) -> bool {
    if route == "snapshot/upload" {
        return validate_snapshot_envelope(body).is_ok();
    }
    let Ok(message) = decode_client_message(body) else {
        return false;
    };
    let of_client = match &message {
        ClientMessage::Commit { client_id, .. }
        | ClientMessage::Ack { client_id, .. }
        | ClientMessage::Sync { client_id, .. }
        | ClientMessage::Heartbeat { client_id, .. }
        | ClientMessage::RegisterClient { client_id, .. }
        | ClientMessage::DeregisterClient { client_id, .. } => *client_id == member.client,
        _ => true,
    };
    let of_token = match &message {
        ClientMessage::RegisterClient { auth_token, .. } => *auth_token == member.token,
        _ => true,
    };
    of_client && of_token && endpoint(&message) == member.path(route)
}

/// A token that the server did not give, made from `token`, which it did.
fn altered(token: &str, rng: &mut Rng) -> String {
    let (claims, signature) = token.rsplit_once('.').unwrap();
    let mut fields: Vec<_> = token.split('.').map(str::to_string).collect();
    match rng.below(5) {
        0 => rng
            .bytes(16)
            .iter()
            .map(|byte| format!("{byte:x}"))
            .collect(),
        1 => token[..rng.below(token.len())].to_string(),
        // Of another client, and until later.
        2 => {
            fields[1] = "YW5h".to_string();
            fields.join(".")
        }
        3 => {
            fields[3].push('0');
            fields.join(".")
        }
        _ => format!("{claims}.{}", signature.chars().rev().collect::<String>()),
    }
}

/// A valid body for `route`, or one with fields at random.
fn body(
    member: &Member,
    room: &RoomId,
    token: &str,
    incarnation: u128,
    route: &str,
    rng: &mut Rng,
) -> Vec<u8> {
    let small = snapshot(200);
    if route == "snapshot/upload" {
        return small;
    }
    let odd = rng.chance(1, 4);
    let room_id = room.clone();
    // At times, in the name of another member.
    let client_id = match rng.chance(1, 8) {
        true => ClientId::new("mallory").unwrap(),
        false => member.client.clone(),
    };
    let correlation_id = CorrelationId::new(rng.u64());
    let seq = |rng: &mut Rng, usual: u64| SequenceNumber::new(if odd { rng.u64() } else { usual });
    let number = |rng: &mut Rng, usual: u32| if odd { rng.u32() } else { usual };
    let message = match route {
        "register" => ClientMessage::RegisterClient {
            correlation_id,
            room_id,
            client_id,
            auth_token: token.to_string(),
            current_seq: odd.then(|| seq(rng, 0)),
            known_incarnation: odd.then(|| rng.u128()),
        },
        "sync" => ClientMessage::Sync {
            correlation_id,
            room_id,
            client_id,
            from_seq: seq(rng, 0),
            max_batch_size: number(rng, 10),
        },
        "ack" => ClientMessage::Ack {
            correlation_id,
            room_id,
            client_id,
            ack_seq: seq(rng, 1),
        },
        "heartbeat" => ClientMessage::Heartbeat {
            correlation_id,
            room_id,
            client_id,
        },
        "schema" => ClientMessage::GetSchema {
            correlation_id,
            room_id,
        },
        "deregister" => ClientMessage::DeregisterClient {
            correlation_id,
            room_id,
            client_id,
        },
        "snapshot/chunk" => ClientMessage::RequestSnapshotChunk {
            correlation_id,
            room_id,
            chunk_index: number(rng, 0),
            chunk_size: number(rng, 1 << 20),
            snapshot_hash: odd.then(|| rng.array()),
            room_incarnation: incarnation,
        },
        "snapshot/upload-chunk" => ClientMessage::UploadSnapshotChunk {
            correlation_id,
            room_id,
            snapshot_head_seq: seq(rng, 1),
            chunk_index: number(rng, 0),
            total_chunks: number(rng, 1),
            total_bytes: small.len() as u64,
            snapshot_hash: ServerMessage::compute_snapshot_hash(&small),
            data: small.into(),
            room_incarnation: incarnation,
        },
        // A commit, also where nothing is read.
        _ => {
            let op = match odd {
                true => operation(rng),
                false => team_of(rng.u32().into(), 20),
            };
            ClientMessage::Commit {
                correlation_id,
                room_id,
                client_id,
                mutation_id: mutation_id(rng),
                last_ack_seq: seq(rng, 0),
                op,
            }
        }
    };
    encode_message(&message).unwrap()
}

/// What whoever attacks holds of the server while it is not dropped.
pub type Held = Vec<Box<dyn Socket>>;

/// So many bodies of the largest size, each sent but for its last byte.
pub async fn hold_bodies(wires: &[&Wire], member: &Member, bodies: usize) -> Held {
    let head = raw(member, "POST", "commit", MAX_FRAME_SIZE);
    let almost = vec![0; MAX_FRAME_SIZE - 1];
    let mut held = Held::new();
    for wire in wires.iter().cycle().take(bodies) {
        let mut socket = wire.connect().await;
        socket.write_all(head.as_bytes()).await.unwrap();
        socket.write_all(&almost).await.unwrap();
        held.push(socket);
    }
    held
}

/// Answers that nobody reads, each with the log of the room after `from`, until one is refused for
/// all that `member` holds of the budget. Each comes before the next is asked for.
pub async fn hold_answers(wire: &Wire, member: &Member, from: SequenceNumber) -> Held {
    let sync = encode_message(&member.sync(from)).unwrap();
    let request = [raw(member, "POST", "sync", sync.len()).as_bytes(), &sync].concat();
    let mut held = Held::new();
    loop {
        let (status, socket) = hold(wire, &request).await;
        match status {
            200 => held.push(socket),
            503 => return held,
            other => panic!("{other}"),
        }
    }
}

/// So many event streams that nobody reads, each opened before the next.
pub async fn hold_streams(wire: &Wire, member: &Member, streams: usize) -> Held {
    let request = raw(member, "GET", "events", 0);
    let mut held = Held::new();
    for _ in 0..streams {
        let (status, socket) = hold(wire, request.as_bytes()).await;
        assert_eq!(status, 200);
        held.push(socket);
    }
    held
}

/// Sends `request`, and reads no more than the start of its answer.
async fn hold(wire: &Wire, request: &[u8]) -> (u16, Box<dyn Socket>) {
    let mut socket = wire.connect().await;
    socket.write_all(request).await.unwrap();
    let (status, ..) = Reply::begins(&mut socket).await.unwrap();
    (status, socket)
}

/// The head of a request of `member` in HTTP/1.1.
fn raw(member: &Member, method: &str, route: &str, len: usize) -> String {
    let lengths = format!("content-length: {len}\r\n");
    head(member, method, route, &lengths)
}

/// As [`raw`], with any headers for its length.
fn head(member: &Member, method: &str, route: &str, lengths: &str) -> String {
    let (path, token) = (member.path(route), &member.token);
    let to = format!("{method} {path} HTTP/1.1\r\nhost: localhost\r\n");
    format!("{to}authorization: Bearer {token}\r\n{lengths}\r\n")
}
