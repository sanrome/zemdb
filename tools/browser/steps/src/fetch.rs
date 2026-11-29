//! The suite `fetch`: the transport of the browser (`zemdb_client::FetchTransport`), over `fetch`,
//! against the real router of the test server, and the client over it, on the engine and the
//! metadata of the OPFS, under `harness/fetch-{run}/`. Each step reaches the router through a via of
//! the test server (`server/src/via.rs`), which records each request (its endpoint, its method, its
//! token, its cookies, the length of its body and of its response, and when it came) and gives the
//! faults of the step: responses that announce or bring more than a frame, that are silent or slow,
//! event streams with their blocks split or joined, refusals and delays. A room behind the log, with
//! a snapshot in the relay, comes from `/harness/behind`.
//!
//! The transport measures its timeouts with the clock of the browser, with an idle timeout of
//! [`IDLE_MS`]: a timeout never comes before its time, and each one, a single interval, has the
//! wide margin of the suite `client` ([`LATE_MS`]) after it, for a moment in which the machine
//! stalls. What a step checks of the worker (its retries and its permits) has margins of its own,
//! which say why. Each step fails if it does not end within [`LIMIT_MS`].

use crate::client::{client, engine, gaps, insert, note, released, room_id, schema, LATE_MS};
use crate::files::check;
use crate::js::{describe, failed, now, sleep, within};
use crate::server::{fetch, harness, set_network};
use async_trait::async_trait;
use futures::StreamExt;
use serde_json::{json, Value as Json};
use std::cell::{Cell, RefCell};
use std::collections::HashSet;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::rc::Rc;
use std::time::Duration;
use wasm_bindgen::prelude::*;
use wasm_bindgen::JsCast;
use wasm_bindgen_futures::JsFuture;
use web_sys::ReadableStreamDefaultReader;
use zemdb_client::{
    endpoint, Client, ClientConfig, ClientError, EventStream, FetchTransport, FetchTransportConfig,
    FileMetadata, Freshness, MemoryMetadata, RoomHandle, Scan, TokenError, TokenProvider,
    TransportClient, ZemdbClient,
};
use zemdb_core::{
    decode_message, encode_message, ClientId, ClientMessage, CompactRow, CorrelationId, MutationId,
    Operation, PrimaryKey, RoomId, SequenceNumber, ServerMessage, Value, MAX_FRAME_SIZE,
};
use zemdb_storage::MemoryStorageEngine;

/// The longest a step of the suite may take.
const LIMIT_MS: i32 = 20_000;

/// The idle timeout of the transports of the steps that measure it, in milliseconds.
const IDLE_MS: f64 = 300.0;

/// The longest a step waits for what it expects to come, in milliseconds.
const WAIT_MS: f64 = 5000.0;

/// The bytes of a response that announces or brings more than a frame: twice a frame.
const LONG: usize = 2 * MAX_FRAME_SIZE;

/// The most bytes of such a response that the connection takes beyond what the transport reads of
/// it before the transport aborts it: the buffers of the browser and of the system, at the pace
/// at which the test server writes it (64 KiB every 10 ms).
const SLACK: usize = 4 << 20;

thread_local! {
    /// The client of the acceptance, which the step keeps open across the reload, with the worker
    /// of its room.
    static HELD: RefCell<Option<(ZemdbClient, RoomHandle)>> = const { RefCell::new(None) };
}

fn fail(what: impl AsRef<str>) -> JsError {
    JsError::new(what.as_ref())
}

thread_local! {
    /// When the step in progress has to end, by the clock of the Worker.
    static DEADLINE: Cell<f64> = const { Cell::new(f64::INFINITY) };
}

/// Runs the step `name`, failed if it does not end within `limit_ms`, and notes how long it took.
/// Its parts note theirs ([`part`]), so that a run says where the time of a step went, and a part
/// that hangs fails with its own name, before the step does.
async fn step<T>(
    name: &str,
    limit_ms: i32,
    step: impl Future<Output = Result<T, JsError>>,
) -> Result<T, JsError> {
    let started = now()?;
    DEADLINE.with(|deadline| deadline.set(started + f64::from(limit_ms)));
    // Boxed: a step is a large future, which moved by value would take the stack of the Worker.
    let done = within(limit_ms, name, Box::pin(step)).await;
    timing(name, started, done.is_ok());
    done
}

/// The milliseconds left of the step in progress, but `margin`, so that what waits within it
/// fails with its own name before the step does.
fn left(margin: f64) -> i32 {
    let left = DEADLINE.with(Cell::get) - now().unwrap_or(0.0) - margin;
    left.clamp(1.0, 120_000.0) as i32
}

/// `part`, failed with `name` if it does not end before the step in progress, noting how long it
/// took.
async fn part<T>(name: &str, part: impl Future<Output = Result<T, JsError>>) -> Result<T, JsError> {
    let started = now()?;
    let done = within(left(300.0), name, Box::pin(part)).await;
    timing(name, started, done.is_ok());
    done
}

/// What a helper waits for, failed with `name` before the part that calls it does, without a note.
async fn bounded<T>(
    name: &str,
    wait: impl Future<Output = Result<T, JsError>>,
) -> Result<T, JsError> {
    within(left(600.0), name, Box::pin(wait)).await
}

/// Notes how long `what` took since `started`, and whether it failed.
fn timing(what: &str, started: f64, ended: bool) {
    let took = now().unwrap_or(f64::NAN) - started;
    let failed = if ended { "" } else { ", and failed" };
    note(&format!("timing {what}: {took:.1} ms{failed}"));
}

/// Opens `room_id` through the facade, as a part.
async fn open_room(zemdb: &ZemdbClient, room_id: RoomId) -> Result<RoomHandle, JsError> {
    let name = format!("opening the room {room_id}");
    let opened = zemdb.room(room_id);
    part(&name, async { opened.await.map_err(client("room")) }).await
}

/// Shuts the facade down, as a part.
async fn shut_down(zemdb: &ZemdbClient) -> Result<(), JsError> {
    let shutdown = zemdb.shutdown();
    part("shutting the client down", async {
        shutdown.await.map_err(client("shutdown"))
    })
    .await
}

/// Closes `room`, as a part.
async fn close(room: &RoomHandle) -> Result<(), JsError> {
    let name = format!("closing the room {}", room.room_id());
    part(&name, async { room.close().await.map_err(client("close")) }).await
}

/// What `transport` gives for `message`, as a part.
async fn sending(
    transport: &FetchTransport,
    message: &ClientMessage,
    token: &str,
) -> Result<Result<Vec<u8>, zemdb_client::TransportError>, JsError> {
    let name = format!("sending a {:?}", message.kind());
    part(&name, async { Ok(transport.send(message, token).await) }).await
}

/// What `transport` gives for opening the stream of `room_id`, as a part.
async fn opening(
    transport: &FetchTransport,
    room_id: &RoomId,
    token: &str,
) -> Result<Result<EventStream, zemdb_client::TransportError>, JsError> {
    let name = format!("opening the stream of {room_id}");
    part(&name, async { Ok(transport.events(room_id, token).await) }).await
}

/// The directory of the scenario `name` of the run, relative to the root of the OPFS.
fn scenario(run: &str, name: &str) -> PathBuf {
    PathBuf::from(format!("harness/fetch-{run}/{name}"))
}

/// The room `name` of the run, created through the Control Plane with the schema of the suite
/// (that of the snapshots of the test server) and `lifecycle`.
async fn create_room(run: &str, name: &str, lifecycle: Json) -> Result<RoomId, JsError> {
    let id = format!("f-{run}-{name}");
    let schema = serde_json::to_value(schema()).map_err(|err| fail(err.to_string()))?;
    let declared = json!({ "schema_id": id, "schema": schema });
    let room = json!({ "room_id": id, "schema_id": id, "lifecycle": lifecycle });
    part(&format!("creating the room {id}"), async {
        harness("/harness/admin/schemas", declared, 201).await?;
        harness("/harness/admin/rooms", room, 201).await
    })
    .await?;
    room_id(&id)
}

/// A via of the test server with `faults`: the path under which the router is.
async fn via(id: &str, faults: Json) -> Result<String, JsError> {
    let configured = harness("/harness/fault", json!({ "id": id, "faults": faults }), 204);
    bounded(&format!("configuring the via {id}"), configured).await?;
    Ok(format!("/harness/via/{id}"))
}

/// What the via `id` saw.
async fn seen(id: &str) -> Result<Json, JsError> {
    let saw = harness("/harness/fault/check", json!({ "id": id }), 200);
    let saw = bounded(&format!("checking the via {id}"), saw).await?;
    serde_json::from_str(&saw).map_err(|err| fail(err.to_string()))
}

/// The requests of `endpoint` that a via saw, in the order they came.
fn of<'a>(saw: &'a Json, endpoint: &str) -> Vec<&'a Json> {
    let requests = saw["requests"].as_array().into_iter().flatten();
    requests
        .filter(|request| request["endpoint"] == endpoint)
        .collect()
}

/// How many requests of `endpoint` a via has in flight now (`in_flight`), or had at most at once
/// (`max_in_flight`).
fn flight(saw: &Json, which: &str, endpoint: &str) -> u64 {
    saw[which][endpoint].as_u64().unwrap_or(0)
}

/// When the requests of `endpoint` came, in milliseconds of the test server.
fn times(saw: &Json, endpoint: &str) -> Vec<f64> {
    of(saw, endpoint)
        .iter()
        .filter_map(|request| request["at"].as_f64())
        .collect()
}

fn authorization(request: &Json) -> Option<&str> {
    request["authorization"].as_str()
}

/// A transport to `url` with an idle timeout of `idle_ms` and at most `max_streams` streams.
fn transport(url: &str, idle_ms: f64, max_streams: u32) -> Result<FetchTransport, JsError> {
    let mut config = FetchTransportConfig::new(url);
    config.idle_timeout = Duration::from_secs_f64(idle_ms / 1000.0);
    config.max_streams = max_streams;
    FetchTransport::new(config).map_err(client("FetchTransport::new"))
}

/// The tokens of the test server, each one new, as a backend issues them: how many it gave.
#[derive(Debug, Clone, Default)]
struct Tokens(Rc<Cell<u32>>);

impl Tokens {
    fn given(&self) -> u32 {
        self.0.get()
    }
}

#[async_trait(?Send)]
impl TokenProvider for Tokens {
    async fn token(&self, client_id: &ClientId, room_id: &RoomId) -> Result<String, TokenError> {
        let given = self.0.get() + 1;
        self.0.set(given);
        // Each with another expiry, so that each one is another token.
        let ttl = 300 + u64::from(given);
        let asked = json!({
            "client_id": client_id.as_str(),
            "room_id": room_id.as_str(),
            "ttl_secs": ttl,
        });
        let token = bounded("asking the test server for a token", async {
            harness("/harness/token", asked, 200).await
        });
        token
            .await
            .map_err(|err| TokenError(describe(&JsValue::from(err))))
    }
}

/// The configuration of the clients of the suite in `freshness`, with short intervals and
/// retries: a heartbeat every 300 ms, and the retries of the worker from 50 to 300 ms.
fn config(freshness: Freshness) -> ClientConfig {
    let mut config = ClientConfig::new("harness");
    config.freshness = freshness;
    config.heartbeat_interval = Duration::from_millis(300);
    config.retry_base = Duration::from_millis(50);
    config.retry_max = Duration::from_millis(300);
    config
}

/// The facade over the engine and the metadata of the OPFS in `dir`, over `transport`: while a
/// file of a Worker that ended is taken, it retries.
async fn facade(
    dir: &Path,
    transport: &FetchTransport,
    config: ClientConfig,
    tokens: &Tokens,
) -> Result<ZemdbClient, JsError> {
    let opened = released("ZemdbClient::open", || {
        let (transport, config, tokens) = (transport.clone(), config.clone(), tokens.clone());
        let opened = engine(dir).map(|engine| {
            let metadata = FileMetadata::new(dir);
            ZemdbClient::open(config, engine, metadata, transport, tokens, None)
        });
        async move {
            match opened {
                Ok(opening) => opening.await,
                Err(err) => Err(ClientError::Config(format!("{err:?}"))),
            }
        }
    });
    part(&format!("opening the client in {}", dir.display()), opened).await
}

/// Another client of the rooms, in memory, which writes as another device would, straight to the
/// router.
struct Writer {
    client: Client,
    tokens: Tokens,
    rooms: RefCell<HashSet<RoomId>>,
}

impl Writer {
    async fn new() -> Result<Self, JsError> {
        let tokens = Tokens::default();
        let (storage, metadata) = (MemoryStorageEngine::new(), MemoryMetadata::default());
        let transport = transport("/", 60_000.0, 2)?;
        let config = ClientConfig::new("writer");
        let opened = Client::open(config, storage, metadata, transport, tokens.clone());
        let opened = part("opening the writer", async {
            opened.await.map_err(client("Client::open of the writer"))
        });
        let opened = opened.await?;
        Ok(Self {
            client: opened,
            tokens,
            rooms: RefCell::default(),
        })
    }

    /// Writes the row of `key` in `room_id`.
    async fn write(&self, room_id: &RoomId, key: i64) -> Result<(), JsError> {
        let name = format!("the writer writes {key} in {room_id}");
        part(&name, self.write_now(room_id, key)).await
    }

    async fn write_now(&self, room_id: &RoomId, key: i64) -> Result<(), JsError> {
        if !self.rooms.borrow().contains(room_id) {
            let token = self.tokens.token(&self.client.client_id(), room_id).await;
            let token = token.map_err(|err| fail(err.to_string()))?;
            let opened = self.client.open_room(room_id.clone(), token).await;
            opened.map_err(client("open_room of the writer"))?;
            self.rooms.borrow_mut().insert(room_id.clone());
        }
        let written = self.client.write(room_id.clone(), insert(key, &name(key)));
        written.await.map_err(client("write of the writer"))
    }

    async fn shutdown(self) -> Result<(), JsError> {
        let shutdown = self.client.shutdown();
        part("shutting the writer down", async {
            shutdown.await.map_err(client("shutdown"))
        })
        .await
    }
}

/// The name of the row of `key`, as the test server writes it too.
fn name(key: i64) -> String {
    format!("user {key}")
}

/// Waits until `done` is true, every 20 ms, for at most [`WAIT_MS`].
async fn until<F>(what: &str, mut done: impl FnMut() -> F) -> Result<(), JsError>
where
    F: Future<Output = Result<bool, JsError>>,
{
    let started = now()?;
    let deadline = started + WAIT_MS;
    let waited = async {
        while !bounded(what, done()).await? {
            check(now()? < deadline, || format!("{what} within {WAIT_MS} ms"))?;
            sleep(20).await?;
        }
        Ok(())
    };
    let waited = waited.await;
    timing(&format!("until {what}"), started, waited.is_ok());
    waited
}

/// How many rows the room has, and its head.
async fn rows(room: &RoomHandle) -> Result<(usize, u64), JsError> {
    let users = room.table("users").map_err(client("table"))?;
    let rows = bounded("scan", async {
        users.scan(&Scan::new()).await.map_err(client("scan"))
    });
    let rows = rows.await?;
    let status = bounded("status", async {
        room.status().await.map_err(client("status"))
    })
    .await?;
    Ok((rows.len(), status.head_seq.get()))
}

/// Waits until the room has `count` rows, at the head `head`.
async fn reaches(room: &RoomHandle, count: usize, head: u64) -> Result<(), JsError> {
    let what = format!("{} has {count} rows at {head}", room.room_id());
    until(&what, || async { Ok(rows(room).await? == (count, head)) }).await
}

/// Whether the event stream of the worker of the room is open.
async fn stream_open(room: &RoomHandle) -> Result<bool, JsError> {
    let status = bounded("status", async {
        room.status().await.map_err(client("status"))
    })
    .await?;
    Ok(status.worker.is_some_and(|worker| worker.stream_open))
}

/// The client id of the transport steps, and a token of the test server for it in `room_id`.
async fn bare_token(room_id: &RoomId) -> Result<(ClientId, String), JsError> {
    let client_id = ClientId::new("harness#fetch").map_err(|err| fail(err.to_string()))?;
    let token = Tokens::default().token(&client_id, room_id).await;
    Ok((client_id, token.map_err(|err| fail(err.to_string()))?))
}

fn heartbeat(room_id: &RoomId, client_id: &ClientId) -> ClientMessage {
    ClientMessage::Heartbeat {
        correlation_id: CorrelationId::new(1),
        room_id: room_id.clone(),
        client_id: client_id.clone(),
    }
}

/// Sends `message` and decodes its reply, which has to be a frame.
async fn exchange(
    transport: &FetchTransport,
    message: &ClientMessage,
    token: &str,
) -> Result<(ServerMessage, usize), JsError> {
    let reply = sending(transport, message, token).await?;
    let reply = reply.map_err(|err| fail(format!("{:?}: {err}", message.kind())))?;
    let decoded = decode_message(&reply).map_err(|err| fail(format!("{err}")))?;
    Ok((decoded, reply.len()))
}

/// The longest the diagnosis of the openings may take: an event stream that a browser gives only
/// once its body brings something opens at its first keep-alive, 15 s after it opens.
const OPEN_LIMIT_MS: i32 = 45_000;

/// A diagnosis, which only notes what it measures: how long the browser takes to give the response
/// of a `fetch` whose headers come at once and whose body comes 2 s later, and to open the event
/// stream of the router, which brings nothing until its first keep-alive (15 s): through a via that
/// sends a comment at once, and through one that does not, by the transport and by `fetch` by hand.
/// A browser that gives a response once its headers come gives the first at once, and opens both
/// streams at once; one that waits for the first bytes of the body gives the first after 2 s, and
/// opens the second stream only at its first keep-alive. It fails only if something fails or hangs.
#[wasm_bindgen]
pub async fn fetch_open(run: String) -> Result<(), JsError> {
    step("fetch_open", OPEN_LIMIT_MS, open_diagnosis(&run)).await
}

/// The first block of `reader`, as text, or `the end`.
async fn first_block(reader: &ReadableStreamDefaultReader) -> Result<String, JsError> {
    let read = JsFuture::from(reader.read())
        .await
        .map_err(failed("read"))?;
    let done = js_sys::Reflect::get(&read, &JsValue::from_str("done")).map_err(failed("done"))?;
    if done.is_truthy() {
        return Ok("the end".to_string());
    }
    let value =
        js_sys::Reflect::get(&read, &JsValue::from_str("value")).map_err(failed("value"))?;
    let bytes = js_sys::Uint8Array::new(&value).to_vec();
    let text = String::from_utf8_lossy(&bytes[..bytes.len().min(40)]).into_owned();
    Ok(format!("{} bytes, {text:?}", bytes.len()))
}

async fn open_diagnosis(run: &str) -> Result<(), JsError> {
    let room_id = create_room(run, "open", json!({})).await?;
    let (client_id, token) = bare_token(&room_id).await?;
    let bearer = format!("Bearer {token}");

    // A response whose headers come at once, and its body 2 s later.
    let late_fault = json!([{ "endpoint": "heartbeat", "fault": { "late": { "ms": 2000 } } }]);
    let late = via(&format!("late-{run}"), late_fault).await?;
    let beat = heartbeat(&room_id, &client_id);
    let frame = encode_message(&beat).map_err(|err| fail(err.to_string()))?;
    let path = format!("{late}/rooms/{room_id}/heartbeat");
    let headers = [
        ("authorization", bearer.as_str()),
        ("content-type", "application/octet-stream"),
    ];
    let started = now()?;
    let response = part(
        "diagnosis: fetch by hand of a response whose body comes late",
        async {
            let response = fetch("POST", &path, &headers, Some(&frame)).await;
            response.map_err(failed("fetch"))
        },
    )
    .await?;
    let given = now()? - started;
    let body = response
        .body()
        .ok_or_else(|| fail("the response has no body"))?;
    let reader: ReadableStreamDefaultReader = body.get_reader().unchecked_into();
    let first = part("diagnosis: its first block", first_block(&reader)).await?;
    let first_at = now()? - started;
    let started = now()?;
    let sent = sending(&transport_of(&late)?, &beat, &token).await?;
    let sent_at = now()? - started;
    note(&format!(
        "timing diagnosis: a response whose body comes 2 s after its headers: fetch by hand gave \
         it after {given:.1} ms and its first block ({first}) after {first_at:.1} ms; the \
         transport, after {sent_at:.1} ms ({})",
        match sent {
            Ok(reply) => format!("{} bytes", reply.len()),
            Err(err) => err.0,
        }
    ));

    // The event stream, with a comment at once.
    let primed_fault = json!([{ "endpoint": "events", "fault": "prime" }]);
    let primed = via(&format!("primed-{run}"), primed_fault).await?;
    let started = now()?;
    let opened = opening(&transport_of(&primed)?, &room_id, &token).await?;
    let primed_at = now()? - started;
    let primed_opened = matches!(opened, Ok(EventStream::Open(_)));
    drop(opened);

    // The event stream of the router as it is, by the transport and by hand, at once.
    let plain = via(&format!("plain-{run}"), json!([])).await?;
    let by_transport = transport_of(&plain)?;
    let path = format!("{plain}/rooms/{room_id}/events");
    let headers = [("authorization", bearer.as_str())];
    let started = now()?;
    let through_transport = part("diagnosis: the stream by the transport", async {
        let opened = opening(&by_transport, &room_id, &token).await?;
        Ok((matches!(opened, Ok(EventStream::Open(_))), now()? - started))
    });
    let by_hand = part("diagnosis: the stream by hand", async {
        let response = fetch("GET", &path, &headers, None).await;
        let response = response.map_err(failed("fetch of the stream"))?;
        let given = now()? - started;
        let body = response
            .body()
            .ok_or_else(|| fail("the stream has no body"))?;
        let reader: ReadableStreamDefaultReader = body.get_reader().unchecked_into();
        let first = within(
            17_000,
            "the first block of the stream",
            first_block(&reader),
        )
        .await;
        let first_at = now()? - started;
        // Its connection goes with it.
        let _ = JsFuture::from(reader.cancel()).await;
        Ok((given, first, first_at))
    });
    let (through_transport, by_hand) = futures::future::join(through_transport, by_hand).await;
    let (transport_opened, transport_at) = through_transport?;
    let (hand_given, hand_first, hand_first_at) = by_hand?;
    let hand_first = match hand_first {
        Ok(first) => first,
        Err(err) => describe(&JsValue::from(err)),
    };
    let server = |saw: &Json| -> String {
        let requests = of(saw, "events");
        let request = requests.first();
        let at = request.and_then(|request| request["at"].as_f64());
        let done = request.and_then(|request| request["done"].as_f64());
        match (at, done) {
            (Some(at), Some(done)) => format!("ready {:.1} ms after it came", done - at),
            _ => format!("{requests:?}"),
        }
    };
    let primed_server = server(&seen(&format!("primed-{run}")).await?);
    let plain_server = server(&seen(&format!("plain-{run}")).await?);
    note(&format!(
        "timing diagnosis: the stream with a comment at once opened ({primed_opened}) after \
         {primed_at:.1} ms, its response {primed_server}; the stream as it is, by the transport, \
         opened ({transport_opened}) after {transport_at:.1} ms, and by hand fetch gave it after \
         {hand_given:.1} ms and its first block ({hand_first}) after {hand_first_at:.1} ms; the \
         response of the second, {plain_server}"
    ));
    Ok(())
}

/// Each message of the protocol reaches its endpoint, through a `POST` with its token, without
/// cookies, with its frame as its body; its response comes back whole, also one of many blocks;
/// the event stream is a `GET` with the token in its header and not in its URL; and a redirect is
/// not followed, and the client takes it as a reply that is not a frame.
#[wasm_bindgen]
pub async fn fetch_messages(run: String) -> Result<(), JsError> {
    step("fetch_messages", LIMIT_MS, messages(&run)).await
}

async fn messages(run: &str) -> Result<(), JsError> {
    let room_id = create_room(run, "messages", json!({})).await?;
    // A cookie of the origin, which a request with credentials would carry.
    harness("/harness/cookie", json!({}), 204).await?;
    let id = format!("messages-{run}");
    let transport = transport(&via(&id, json!([])).await?, 60_000.0, 2)?;
    let (client_id, token) = bare_token(&room_id).await?;
    let correlation = Cell::new(0);
    let next = || {
        correlation.set(correlation.get() + 1);
        CorrelationId::new(correlation.get())
    };
    let mut sent: Vec<(ClientMessage, usize)> = Vec::new();
    let register = ClientMessage::RegisterClient {
        correlation_id: next(),
        room_id: room_id.clone(),
        client_id: client_id.clone(),
        auth_token: token.clone(),
        current_seq: None,
        known_incarnation: None,
    };
    let (registered, len) = exchange(&transport, &register, &token).await?;
    let ServerMessage::Registered {
        room_incarnation, ..
    } = registered
    else {
        return Err(fail(format!("register: {registered:?}")));
    };
    sent.push((register, len));
    // Rows of 60 KiB, so that the reply to the sync is many blocks long.
    const ROWS: u64 = 10;
    for key in 1..=ROWS {
        let big = CompactRow::new(vec![
            Value::Int(key as i64),
            Value::from("x".repeat(60 << 10).as_str()),
        ]);
        let mut mutation_id = [0; 16];
        mutation_id[..8].copy_from_slice(&key.to_be_bytes());
        let commit = ClientMessage::Commit {
            correlation_id: next(),
            room_id: room_id.clone(),
            client_id: client_id.clone(),
            mutation_id: MutationId::new(mutation_id),
            last_ack_seq: SequenceNumber::new(key - 1),
            op: Operation::insert(0, PrimaryKey::single(key as i64), big, 100),
        };
        let (acked, len) = exchange(&transport, &commit, &token).await?;
        check(matches!(acked, ServerMessage::CommitAck { .. }), || {
            format!("commit: {acked:?}")
        })?;
        sent.push((commit, len));
    }
    let messages = [
        ClientMessage::Sync {
            correlation_id: next(),
            room_id: room_id.clone(),
            client_id: client_id.clone(),
            from_seq: SequenceNumber::new(0),
            max_batch_size: u32::MAX,
        },
        ClientMessage::Ack {
            correlation_id: next(),
            room_id: room_id.clone(),
            client_id: client_id.clone(),
            ack_seq: SequenceNumber::new(ROWS),
        },
        heartbeat(&room_id, &client_id),
        ClientMessage::GetSchema {
            correlation_id: next(),
            room_id: room_id.clone(),
        },
        ClientMessage::RequestSnapshotChunk {
            correlation_id: next(),
            room_id: room_id.clone(),
            chunk_index: 0,
            chunk_size: 64 << 10,
            snapshot_hash: None,
            room_incarnation,
        },
        ClientMessage::UploadSnapshotChunk {
            correlation_id: next(),
            room_id: room_id.clone(),
            snapshot_head_seq: SequenceNumber::new(ROWS),
            chunk_index: 0,
            total_chunks: 1,
            total_bytes: 4,
            snapshot_hash: [0; 32],
            data: b"snap".to_vec().into(),
            room_incarnation,
        },
        ClientMessage::DeregisterClient {
            correlation_id: next(),
            room_id: room_id.clone(),
            client_id: client_id.clone(),
        },
    ];
    for message in messages {
        let (_, len) = exchange(&transport, &message, &token).await?;
        sent.push((message, len));
    }
    let opened = opening(&transport, &room_id, &token).await?;
    let opened = opened.map_err(|err| fail(format!("events: {err}")))?;
    check(matches!(opened, EventStream::Open(_)), || {
        format!("the event stream gave {opened:?}")
    })?;
    drop(opened);

    let saw = seen(&id).await?;
    let requests = saw["requests"].as_array().cloned().unwrap_or_default();
    check(requests.len() == sent.len() + 1, || {
        format!("the via saw {} requests: {requests:?}", requests.len())
    })?;
    let bearer = format!("Bearer {token}");
    let prefix = format!("/rooms/{room_id}/");
    for ((message, len), request) in sent.iter().zip(&requests) {
        let path = endpoint(message);
        let at = path.strip_prefix(&prefix).unwrap_or(&path);
        let frame = encode_message(message).map_err(|err| fail(err.to_string()))?;
        let expected = json!({
            "endpoint": at,
            "method": "POST",
            "query": null,
            "authorization": bearer,
            "cookie": false,
            "content_type": "application/octet-stream",
            "body": frame.len(),
            "response": len,
        });
        let got = json!({
            "endpoint": request["endpoint"],
            "method": request["method"],
            "query": request["query"],
            "authorization": request["authorization"],
            "cookie": request["cookie"],
            "content_type": request["content_type"],
            "body": request["body"],
            "response": request["response"],
        });
        check(got == expected, || {
            format!(
                "{:?} reached the router as {got}, not {expected}",
                message.kind()
            )
        })?;
    }
    let stream = &requests[sent.len()];
    let expected = json!({ "endpoint": "events", "method": "GET", "query": null,
        "authorization": bearer, "cookie": false });
    let got = json!({ "endpoint": stream["endpoint"], "method": stream["method"],
        "query": stream["query"], "authorization": stream["authorization"],
        "cookie": stream["cookie"] });
    check(got == expected, || {
        format!("the stream reached the router as {got}")
    })?;
    let first = requests
        .first()
        .and_then(|request| request["at"].as_f64())
        .unwrap_or(0.0);
    let server: Vec<String> = requests
        .iter()
        .map(|request| {
            let at = request["at"].as_f64().unwrap_or(f64::NAN);
            let done = request["done"].as_f64().unwrap_or(f64::NAN);
            format!(
                "{} at {:.1} ready {:.1}",
                request["endpoint"],
                at - first,
                done - at
            )
        })
        .collect();
    note(&format!(
        "timing the server saw, in ms from the first: {}",
        server.join("; ")
    ));
    let longest = sent.iter().map(|(_, len)| *len).max().unwrap_or(0);
    check(longest > 256 << 10, || {
        format!("the longest reply was of {longest} bytes, one block")
    })?;

    // A redirect, which is not followed.
    let id = format!("redirect-{run}");
    let faults = json!([{ "endpoint": "heartbeat", "fault": "redirect" }]);
    let redirecting = transport_of(&via(&id, faults).await?)?;
    let reply = sending(&redirecting, &heartbeat(&room_id, &client_id), &token).await?;
    check(reply.as_deref() == Ok(&[][..]), || {
        format!("a redirect gave {reply:?}, not an empty reply")
    })?;
    let core = Client::open(
        ClientConfig::new("harness"),
        MemoryStorageEngine::new(),
        MemoryMetadata::default(),
        redirecting.clone(),
        Tokens::default(),
    );
    let core = part("opening the core", async {
        core.await.map_err(client("Client::open"))
    });
    let core = core.await?;
    let token = Tokens::default().token(&core.client_id(), &room_id).await;
    let token = token.map_err(|err| fail(err.to_string()))?;
    let opened = core.open_room(room_id.clone(), token);
    part("opening the room of the core", async {
        opened.await.map_err(client("open_room"))
    })
    .await?;
    let beat = part("a heartbeat redirected", async {
        Ok(core.heartbeat(room_id.clone()).await)
    });
    let beat = beat.await?;
    check(
        matches!(&beat, Err(ClientError::Network(err)) if err.starts_with("Invalid reply")),
        || format!("a heartbeat redirected gave {beat:?}"),
    )?;
    let shutdown = core.shutdown();
    part("shutting the core down", async {
        shutdown.await.map_err(client("shutdown"))
    })
    .await?;
    let saw = seen(&id).await?;
    check(of(&saw, "landing").is_empty(), || {
        format!("the redirect was followed: {saw}")
    })?;
    note(&format!(
        "{} messages reached their endpoints with their token and no cookie, and their replies \
         came back whole, the longest of {longest} bytes",
        sent.len()
    ));
    Ok(())
}

fn transport_of(url: &str) -> Result<FetchTransport, JsError> {
    transport(url, 60_000.0, 2)
}

/// A response that announces more than a frame fails without being read, and its connection is
/// closed: the test server wrote little of its body. One that brings more without announcing it
/// fails once it passes the frame, and its connection is closed: the test server wrote about a
/// frame of it, not all. One of exactly a frame, with its length or without, is read whole, and one
/// of a byte more fails. And a refusal of the event stream that brings more than a frame fails the
/// same way.
#[wasm_bindgen]
pub async fn fetch_limits(run: String) -> Result<(), JsError> {
    step("fetch_limits", LIMIT_MS, limits(&run)).await
}

async fn limits(run: &str) -> Result<(), JsError> {
    let room_id = create_room(run, "limits", json!({})).await?;
    let id = format!("limits-{run}");
    let long = |len: usize, announce: bool, pace: u64| {
        json!({ "endpoint": "heartbeat", "times": 1,
            "fault": { "long": { "len": len, "announce": announce, "pace_ms": pace } } })
    };
    let faults = json!([
        long(LONG, true, 10),
        long(LONG, false, 10),
        long(MAX_FRAME_SIZE, true, 0),
        long(MAX_FRAME_SIZE, false, 0),
        long(MAX_FRAME_SIZE + 1, false, 0),
        { "endpoint": "events", "times": 1, "fault": { "long": {
            "len": LONG, "announce": false, "pace_ms": 10, "status": 404 } } },
    ]);
    let transport = transport_of(&via(&id, faults).await?)?;
    let (client_id, token) = bare_token(&room_id).await?;
    let beat = heartbeat(&room_id, &client_id);
    let too_long = |reply: &Result<Vec<u8>, zemdb_client::TransportError>| matches!(reply, Err(zemdb_client::TransportError(err)) if err.contains("longer than a frame"));

    let started = now()?;
    let announced = sending(&transport, &beat, &token).await?;
    let took = now()? - started;
    check(too_long(&announced), || {
        format!(
            "a response that announces {LONG} bytes gave {:?}",
            announced.map(|r| r.len())
        )
    })?;
    check(took < 1000.0, || {
        format!("a response that announces {LONG} bytes failed after {took} ms: it was read")
    })?;
    let announced_written = closed(&id, 0).await?;
    check(announced_written <= SLACK, || {
        format!("of a response that announces {LONG} bytes, the server wrote {announced_written}")
    })?;

    let brought = sending(&transport, &beat, &token).await?;
    check(too_long(&brought), || {
        format!(
            "a response that brings {LONG} bytes gave {:?}",
            brought.map(|r| r.len())
        )
    })?;
    let brought_written = closed(&id, 1).await?;
    check(
        (MAX_FRAME_SIZE..=MAX_FRAME_SIZE + SLACK).contains(&brought_written),
        || format!("of a response that brings {LONG} bytes, the server wrote {brought_written}"),
    )?;

    for announce in [true, false] {
        let whole = sending(&transport, &beat, &token).await?;
        let len = whole.as_ref().map(Vec::len);
        check(len == Ok(MAX_FRAME_SIZE), || {
            format!("a response of a frame (with its length: {announce}) gave {len:?}")
        })?;
    }
    let longer = sending(&transport, &beat, &token).await?;
    check(too_long(&longer), || {
        format!(
            "a response of a frame and a byte gave {:?}",
            longer.map(|r| r.len())
        )
    })?;

    let refused = opening(&transport, &room_id, &token).await?;
    check(refused.is_err(), || {
        format!("a refusal of the stream longer than a frame gave {refused:?}")
    })?;
    let refused_written = closed(&id, 5).await?;
    check(refused_written <= MAX_FRAME_SIZE + SLACK, || {
        format!("of a refusal of {LONG} bytes, the server wrote {refused_written}")
    })?;
    note(&format!(
        "of responses of {LONG} bytes, the server wrote {announced_written} of the one that \
         announced it, {brought_written} of the one that brought it, and {refused_written} of \
         the refusal of the stream, before their connections closed"
    ));
    Ok(())
}

/// The bytes that the server wrote of the `long` response of the request `index` of the via
/// `id`, once its connection closed, which it has to within [`WAIT_MS`].
async fn closed(id: &str, index: usize) -> Result<usize, JsError> {
    let deadline = now()? + WAIT_MS;
    loop {
        let saw = seen(id).await?;
        let request = &saw["requests"][index];
        if request["closed"] == true {
            return Ok(request["written"].as_u64().unwrap_or(u64::MAX) as usize);
        }
        check(now()? < deadline, || {
            format!("the connection of a response too long stays open: {request}")
        })?;
        sleep(20).await?;
    }
}

/// A request is cut once it waits for its headers, or for the next block of its body, for the
/// idle timeout ([`IDLE_MS`]): never before it, and soon after it. One whose headers come before
/// it, or whose body comes slowly, each block before it and all of it after several, is not cut,
/// and comes whole. Opening the event stream has the same timeout until its headers. A request
/// cut by the network fails at once, with another error than a timeout.
#[wasm_bindgen]
pub async fn fetch_timeouts(run: String) -> Result<(), JsError> {
    step("fetch_timeouts", LIMIT_MS, timeouts(&run)).await
}

async fn timeouts(run: &str) -> Result<(), JsError> {
    let room_id = create_room(run, "timeouts", json!({})).await?;
    let id = format!("timeouts-{run}");
    let beat = |fault: Json| json!({ "endpoint": "heartbeat", "times": 1, "fault": fault });
    let faults = json!([
        beat(json!("silent")),
        beat(json!({ "stall": { "bytes": 10 } })),
        beat(json!({ "delay": { "ms": (IDLE_MS * 2.0 / 3.0) as u64 } })),
        beat(json!({ "slow": { "pieces": 8, "ms": (IDLE_MS / 2.0) as u64 } })),
        { "endpoint": "events", "times": 1, "fault": "silent" },
    ]);
    let transport = transport(&via(&id, faults).await?, IDLE_MS, 2)?;
    let (client_id, token) = bare_token(&room_id).await?;
    let beat = heartbeat(&room_id, &client_id);
    let stalled = |reply: &Result<Vec<u8>, zemdb_client::TransportError>| matches!(reply, Err(err) if err.0.contains("did not advance"));
    let mut cuts = Vec::new();
    for what in [
        "silent before its headers",
        "silent in the middle of its body",
    ] {
        let started = now()?;
        let reply = sending(&transport, &beat, &token).await?;
        let took = now()? - started;
        check(stalled(&reply), || {
            format!("a request {what} gave {reply:?}")
        })?;
        check((IDLE_MS..IDLE_MS + LATE_MS).contains(&took), || {
            format!("a request {what} was cut after {took} ms, with an idle timeout of {IDLE_MS}")
        })?;
        cuts.push(took);
    }
    let started = now()?;
    let delayed = exchange(&transport, &beat, &token).await;
    let delayed_took = now()? - started;
    check(delayed.is_ok(), || {
        format!("a request whose headers came before the timeout gave {delayed:?}")
    })?;
    let started = now()?;
    let slow = exchange(&transport, &beat, &token).await;
    let slow_took = now()? - started;
    check(slow.is_ok(), || format!("a slow response gave {slow:?}"))?;
    // Seven gaps of half the timeout between its eight pieces.
    check(slow_took >= 3.0 * IDLE_MS, || {
        format!("a slow response came whole after {slow_took} ms, not slowly")
    })?;

    let started = now()?;
    let opened = opening(&transport, &room_id, &token).await?;
    let took = now()? - started;
    let opened_stalled = matches!(&opened, Err(err) if err.0.contains("did not advance"));
    check(opened_stalled, || {
        format!("a silent opening of the stream gave {opened:?}")
    })?;
    check((IDLE_MS..IDLE_MS + LATE_MS).contains(&took), || {
        format!("a silent opening of the stream was cut after {took} ms")
    })?;

    set_network(false).await?;
    let started = now()?;
    let offline = sending(&transport, &beat, &token).await?;
    let offline_took = now()? - started;
    set_network(true).await?;
    let failed = matches!(&offline, Err(err) if err.0.contains(" failed: "));
    check(failed && !stalled(&offline), || {
        format!("a request cut by the network gave {offline:?}")
    })?;
    check(offline_took < IDLE_MS + LATE_MS, || {
        format!("a request cut by the network failed after {offline_took} ms")
    })?;
    note(&format!(
        "with an idle timeout of {IDLE_MS} ms, silent requests were cut after {cuts:.1?} ms and \
         a silent opening of the stream after {took:.1} ms; one delayed took {delayed_took:.1} \
         ms, a slow one {slow_took:.1} ms, and one cut by the network failed after \
         {offline_took:.1} ms: {}",
        offline.err().map(|err| err.0).unwrap_or_default()
    ));
    Ok(())
}

/// A request whose caller stops waiting is aborted, and its connection closed: with HTTP/1.1,
/// requests dropped while the server holds them do not keep the connections of the origin, and
/// the next request goes at once.
#[wasm_bindgen]
pub async fn fetch_dropped(run: String) -> Result<(), JsError> {
    step("fetch_dropped", LIMIT_MS, dropped(&run)).await
}

async fn dropped(run: &str) -> Result<(), JsError> {
    let room_id = create_room(run, "dropped", json!({})).await?;
    let id = format!("dropped-{run}");
    let faults = json!([{ "endpoint": "heartbeat", "fault": "silent" }]);
    let transport = transport_of(&via(&id, faults).await?)?;
    let (client_id, token) = bare_token(&room_id).await?;
    let beat = heartbeat(&room_id, &client_id);
    // More than the connections of an origin over HTTP/1.1, six in a browser.
    const DROPPED: usize = 8;
    {
        type Sending<'a> =
            Pin<Box<dyn Future<Output = Result<Vec<u8>, zemdb_client::TransportError>> + 'a>>;
        let mut sending: Vec<Sending<'_>> = (0..DROPPED)
            .map(|_| -> Sending<'_> { Box::pin(transport.send(&beat, &token)) })
            .collect();
        let deadline = now()? + WAIT_MS;
        loop {
            for request in &mut sending {
                check(futures::poll!(request.as_mut()).is_pending(), || {
                    "a silent request ended".to_string()
                })?;
            }
            let held = flight(&seen(&id).await?, "in_flight", "heartbeat");
            if held >= 6 {
                break;
            }
            check(now()? < deadline, || {
                format!("{held} requests reached the server")
            })?;
            sleep(20).await?;
        }
    }
    let started = now()?;
    let sync = ClientMessage::Sync {
        correlation_id: CorrelationId::new(2),
        room_id: room_id.clone(),
        client_id,
        from_seq: SequenceNumber::new(0),
        max_batch_size: 10,
    };
    let reply = within(2000, "a request after the dropped ones", async {
        exchange(&transport, &sync, &token).await
    })
    .await?;
    let took = now()? - started;
    check(
        matches!(
            reply.0,
            ServerMessage::Error { .. } | ServerMessage::SyncBatch { .. }
        ),
        || format!("the request after the dropped ones gave {reply:?}"),
    )?;
    let gone = Cell::new(0);
    until("the server sees the dropped requests go", || async {
        let saw = seen(&id).await?;
        gone.set(saw["gone"].as_u64().unwrap_or(0));
        Ok(flight(&saw, "in_flight", "heartbeat") == 0)
    })
    .await?;
    let gone = gone.get();
    note(&format!(
        "after {DROPPED} requests dropped while the server held them, the next one took {took:.1} \
         ms, and the server saw {gone} of them go"
    ));
    Ok(())
}

/// The event stream comes block by block, as the server writes it: the half of an event comes
/// before its other half. Through the worker, the parser of the client takes an event split in
/// several blocks, and several events in one block, and applies their operations, which no sync
/// brings; and an event longer than 64 KiB closes the stream, and the worker opens another one.
#[wasm_bindgen]
pub async fn fetch_stream(run: String) -> Result<(), JsError> {
    step("fetch_stream", LIMIT_MS, stream(&run)).await
}

async fn stream(run: &str) -> Result<(), JsError> {
    let writer = Writer::new().await?;
    let blocks_room = create_room(run, "blocks", json!({})).await?;
    let id = format!("blocks-{run}");
    // The halves of each block of the stream a second apart: a browser that held the body back
    // until the event ends would give them together.
    let faults =
        json!([{ "endpoint": "events", "fault": { "split": { "pieces": 2, "ms": 1000 } } }]);
    let transport = transport_of(&via(&id, faults).await?)?;
    let (_, token) = bare_token(&blocks_room).await?;
    let opened = opening(&transport, &blocks_room, &token).await?;
    let Ok(EventStream::Open(mut blocks)) = opened else {
        return Err(fail(format!("the stream gave {opened:?}")));
    };
    writer.write(&blocks_room, 1).await?;
    // The blocks until the end of the `ops` event, with when each came.
    let mut came: Vec<(String, f64)> = Vec::new();
    loop {
        let block = within(WAIT_MS as i32, "the next block of the stream", async {
            match blocks.next().await {
                Some(Ok(block)) => Ok(block),
                other => Err(fail(format!("the stream gave {other:?}"))),
            }
        })
        .await?;
        came.push((String::from_utf8_lossy(&block).into_owned(), now()?));
        let joined: String = came.iter().map(|(text, _)| text.as_str()).collect();
        if let Some(at) = joined.find("event: ops") {
            if joined[at..].contains("\n\n") {
                break;
            }
        }
    }
    drop(blocks);
    let first = came
        .iter()
        .position(|(text, _)| text.contains("event: ops"));
    let Some(first) = first else {
        return Err(fail("no block starts the ops event"));
    };
    check(
        !came[first].0[came[first].0.find("event: ops").unwrap_or(0)..].contains("\n\n"),
        || format!("the ops event came in one block: {came:?}"),
    )?;
    let split = came[came.len() - 1].1 - came[first].1;
    check(split >= 1000.0 - LATE_MS, || {
        format!("the halves of the ops event came {split} ms apart, not as they were written")
    })?;

    // Through the worker: split events, joined events, and an event too long.
    let mut parsed = Vec::new();
    for (name, fault) in [
        ("split", json!({ "split": { "pieces": 3, "ms": 100 } })),
        ("joined", json!({ "join": { "ms": 300 } })),
        ("oversized", json!("oversized")),
    ] {
        let room_id = create_room(run, name, json!({})).await?;
        let id = format!("{name}-{run}");
        // The first sync, once the stream opens, goes; any after it is refused, so what comes
        // comes through the events.
        let faults = json!([
            { "endpoint": "events", "times": 1, "fault": fault },
            { "endpoint": "sync", "times": 1, "fault": { "delay": { "ms": 0 } } },
            { "endpoint": "sync", "fault": { "refuse": { "code": "Unavailable" } } },
        ]);
        let transport = transport_of(&via(&id, faults).await?)?;
        let tokens = Tokens::default();
        let dir = scenario(run, name);
        let zemdb = facade(&dir, &transport, config(Freshness::Live), &tokens).await?;
        let room = open_room(&zemdb, room_id.clone()).await?;
        let opened = || async {
            let saw = seen(&id).await?;
            Ok(stream_open(&room).await? && !of(&saw, "sync").is_empty())
        };
        until(&format!("the stream of {name} opens and syncs"), opened).await?;
        for key in 1..=3 {
            writer.write(&room_id, key).await?;
        }
        reaches(&room, 3, 3).await?;
        let saw = seen(&id).await?;
        let opens = of(&saw, "events").len();
        let syncs = of(&saw, "sync");
        let answered = syncs.iter().filter(|sync| sync["status"] == 200).count();
        check(answered == 1, || {
            format!("{answered} syncs of {name} were answered: the rows came by a sync")
        })?;
        let expected_opens = if name == "oversized" { 2 } else { 1 };
        check(opens == expected_opens, || {
            format!("the stream of {name} opened {opens} times, not {expected_opens}")
        })?;
        // The stream that the client closed is gone from the server once it sees its connection
        // close.
        until(
            &format!("the server has one stream of {name} open"),
            || async { Ok(flight(&seen(&id).await?, "in_flight", "events") == 1) },
        )
        .await?;
        parsed.push(format!("{name}: {opens} streams, {} syncs", syncs.len()));
        shut_down(&zemdb).await?;
    }
    writer.shutdown().await?;
    note(&format!(
        "the halves of an event came {split:.1} ms apart; through the worker, {}",
        parsed.join("; ")
    ));
    Ok(())
}

/// The refusals of the event stream, each with its frame, and the worker reacts to each as in
/// native: `EventsDisabled` leaves it as in `Periodic` (its status says so), and it opens the
/// stream again after `events_retry`, never before, while its heartbeats catch the room up;
/// `Unauthorized` renews the token and opens the stream again at once with the new one;
/// `Forbidden` renews the token before the next request of the room, and the stream opens again
/// after a retry; and `RateLimited` opens it again after the backoff of the worker.
#[wasm_bindgen]
pub async fn fetch_refusals(run: String) -> Result<(), JsError> {
    step("fetch_refusals", LIMIT_MS, refusals(&run)).await
}

async fn refusals(run: &str) -> Result<(), JsError> {
    const RETRY_MS: f64 = 1000.0;
    let writer = Writer::new().await?;
    let mut reactions = Vec::new();
    for (name, code, limit) in [
        ("disabled", "EventsDisabled", None),
        ("unauthorized", "Unauthorized", Some(1)),
        ("forbidden", "Forbidden", Some(1)),
        ("limited", "RateLimited", Some(3)),
    ] {
        let room_id = create_room(run, name, json!({})).await?;
        let id = format!("{name}-{run}");
        let faults = json!([{ "endpoint": "events", "times": limit,
            "fault": { "refuse": { "code": code } } }]);
        let transport = transport_of(&via(&id, faults).await?)?;
        let tokens = Tokens::default();
        let mut config = config(Freshness::Live);
        config.events_retry = Duration::from_secs_f64(RETRY_MS / 1000.0);
        let dir = scenario(run, name);
        let zemdb = facade(&dir, &transport, config, &tokens).await?;
        let room = open_room(&zemdb, room_id.clone()).await?;
        // The room asked for its first token.
        let first = 1;
        match code {
            "EventsDisabled" => {
                until("the stream is refused twice", || async {
                    Ok(of(&seen(&id).await?, "events").len() >= 2)
                })
                .await?;
                let status = bounded("status", async {
                    room.status().await.map_err(client("status"))
                })
                .await?;
                let worker = status
                    .worker
                    .ok_or_else(|| fail("the room has no worker"))?;
                check(
                    worker.freshness == Freshness::Live
                        && worker.effective == Freshness::Periodic
                        && !worker.stream_open,
                    || format!("with the stream turned off, the worker is {worker:?}"),
                )?;
                let gaps = gaps(&times(&seen(&id).await?, "events"));
                // Never before the retry, but for the moment between the instant the worker counts
                // from and its request.
                let off = gaps
                    .iter()
                    .find(|gap| !(RETRY_MS - 5.0..RETRY_MS + LATE_MS).contains(*gap));
                check(off.is_none(), || {
                    format!(
                        "the stream turned off was opened again after {gaps:?} ms, not {RETRY_MS}"
                    )
                })?;
                writer.write(&room_id, 1).await?;
                reaches(&room, 1, 1).await?;
                reactions.push(format!(
                    "disabled: as in Periodic, again after {gaps:.1?} ms"
                ));
            }
            "Unauthorized" => {
                until("the stream opens", || stream_open(&room)).await?;
                let saw = seen(&id).await?;
                let opens = of(&saw, "events");
                let gap =
                    opens[1]["at"].as_f64().unwrap_or(0.0) - opens[0]["at"].as_f64().unwrap_or(0.0);
                check(
                    opens.len() == 2
                        && authorization(opens[0]) != authorization(opens[1])
                        && tokens.given() == first + 1
                        && gap < LATE_MS,
                    || format!("after Unauthorized, the stream opened as {opens:?}"),
                )?;
                reactions.push(format!(
                    "unauthorized: a new token, again after {gap:.1} ms"
                ));
            }
            "Forbidden" => {
                until("the stream opens", || stream_open(&room)).await?;
                let saw = seen(&id).await?;
                let refused = of(&saw, "events")[0];
                let old = authorization(refused);
                let at = refused["at"].as_f64().unwrap_or(0.0);
                let requests = saw["requests"].as_array().cloned().unwrap_or_default();
                let after: Vec<&Json> = requests
                    .iter()
                    .filter(|request| request["at"].as_f64().unwrap_or(0.0) > at)
                    .collect();
                let renewed = !after.is_empty()
                    && after.iter().all(|request| authorization(request) != old)
                    && tokens.given() == first + 1;
                check(renewed, || {
                    format!("after Forbidden, the requests were {after:?}")
                })?;
                reactions.push(format!(
                    "forbidden: {} requests after it with a new token",
                    after.len()
                ));
            }
            _ => {
                until("the stream opens", || stream_open(&room)).await?;
                let saw = seen(&id).await?;
                let opens = of(&saw, "events");
                let gaps = gaps(&times(&saw, "events"));
                // The backoff doubles from 50 ms up to 300 ms: each retry within its longest delay
                // and the wide margin.
                let ceilings = [50.0, 100.0, 200.0];
                let late = gaps
                    .iter()
                    .zip(ceilings)
                    .find(|(gap, ceiling)| **gap > ceiling + LATE_MS);
                check(
                    opens.len() == 4 && late.is_none() && tokens.given() == first,
                    || format!("after RateLimited, the stream opened after {gaps:?} ms: {opens:?}"),
                )?;
                reactions.push(format!("rate limited: again after {gaps:.1?} ms"));
            }
        }
        shut_down(&zemdb).await?;
    }
    writer.shutdown().await?;
    note(&reactions.join("; "));
    Ok(())
}

/// More rooms in `Live` than the streams of the transport (2): the others go on as in `Periodic`,
/// with the stream closed and `Live` in their status, and catch up by their heartbeats; the
/// requests of all of them go, over HTTP/1.1; and a room that lets its stream go (closed, or in
/// `Periodic`) lets another one in.
#[wasm_bindgen]
pub async fn fetch_streams(run: String) -> Result<(), JsError> {
    step("fetch_streams", LIMIT_MS, streams(&run)).await
}

async fn streams(run: &str) -> Result<(), JsError> {
    // More than the connections of an origin over HTTP/1.1, six in a browser.
    const ROOMS: usize = 7;
    let writer = Writer::new().await?;
    let id = format!("streams-{run}");
    let transport = transport(&via(&id, json!([])).await?, 60_000.0, 2)?;
    let tokens = Tokens::default();
    let dir = scenario(run, "streams");
    let zemdb = facade(&dir, &transport, config(Freshness::Live), &tokens).await?;
    let mut rooms = Vec::new();
    for index in 0..ROOMS {
        let room_id = create_room(run, &format!("streams-{index}"), json!({})).await?;
        rooms.push(open_room(&zemdb, room_id).await?);
    }
    let open = |rooms: Vec<RoomHandle>| async move {
        let mut open = Vec::new();
        for room in &rooms {
            open.push(stream_open(room).await?);
        }
        Ok::<_, JsError>(open)
    };
    until("two streams open", || async {
        Ok(open(rooms.clone())
            .await?
            .iter()
            .filter(|open| **open)
            .count()
            == 2)
    })
    .await?;
    sleep(500).await?;
    let opened = open(rooms.clone()).await?;
    check(opened.iter().filter(|open| **open).count() == 2, || {
        format!("the streams open are {opened:?}")
    })?;
    for room in &rooms {
        let status = bounded("status", async {
            room.status().await.map_err(client("status"))
        })
        .await?;
        let worker = status
            .worker
            .ok_or_else(|| fail("a room without a worker"))?;
        check(
            worker.freshness == Freshness::Live && worker.effective == Freshness::Live,
            || format!("a room over the streams of the transport is {worker:?}"),
        )?;
    }
    let saw = seen(&id).await?;
    check(flight(&saw, "max_in_flight", "events") == 2, || {
        format!(
            "the server saw {} streams at once",
            flight(&saw, "max_in_flight", "events")
        )
    })?;
    // The requests of every room go, and what another client writes reaches every one.
    for (key, room) in (1..).zip(&rooms) {
        let users = room.table("users").map_err(client("table"))?;
        let written = users
            .insert(
                &zemdb_client::Row::new()
                    .with("id", Value::Int(key))
                    .with("name", Value::from(name(key).as_str())),
            )
            .await;
        written.map_err(client("insert"))?;
        writer.write(room.room_id(), key + 100).await?;
    }
    for room in &rooms {
        reaches(room, 2, 2).await?;
    }
    // A room that lets its stream go lets another one in.
    let streaming: Vec<usize> = (0..ROOMS).filter(|index| opened[*index]).collect();
    let (closing, periodic) = (streaming[0], streaming[1]);
    close(&rooms[closing]).await?;
    rooms[periodic].set_freshness(Freshness::Periodic);
    let left: Vec<RoomHandle> = (0..ROOMS)
        .filter(|index| *index != closing && *index != periodic)
        .map(|index| rooms[index].clone())
        .collect();
    until("two other rooms open their streams", || async {
        Ok(open(left.clone())
            .await?
            .iter()
            .filter(|open| **open)
            .count()
            == 2)
    })
    .await?;
    // The server counts a stream until it sees its connection close, which may come after the
    // transport let its place go to another: the two streams it ends with.
    until("the server has two streams open", || async {
        Ok(flight(&seen(&id).await?, "in_flight", "events") == 2)
    })
    .await?;
    let opens = of(&seen(&id).await?, "events").len();
    shut_down(&zemdb).await?;
    writer.shutdown().await?;
    note(&format!(
        "{ROOMS} rooms in Live over 2 streams: their writes went, and the stream of a room \
         closed and of one in Periodic went to two others; {opens} openings reached the server"
    ));
    Ok(())
}

/// The syncs of the workers of two rooms that catch up at once go one at a time, over the
/// permit of the syncs; a sync cut while it holds the permit lets it go, and a sync that waits
/// for it is cut with its room.
#[wasm_bindgen]
pub async fn fetch_permits_syncs(run: String) -> Result<(), JsError> {
    step("fetch_permits_syncs", LIMIT_MS, permits_syncs(&run)).await
}

async fn permits_syncs(run: &str) -> Result<(), JsError> {
    let writer = Writer::new().await?;
    let mut ids = Vec::new();
    for name in ["syncs-a", "syncs-b", "held", "waiting", "cut"] {
        let room_id = create_room(run, name, json!({})).await?;
        for key in 1..=3 {
            writer.write(&room_id, key).await?;
        }
        ids.push(room_id);
    }
    writer.shutdown().await?;
    let id = format!("syncs-{run}");
    let faults = json!([
        { "endpoint": "sync", "room": ids[2].as_str(), "fault": "silent" },
        { "endpoint": "sync", "fault": { "delay": { "ms": 400 } } },
    ]);
    let transport = transport_of(&via(&id, faults).await?)?;
    let tokens = Tokens::default();
    let dir = scenario(run, "syncs");
    let zemdb = facade(&dir, &transport, config(Freshness::Periodic), &tokens).await?;
    let a = open_room(&zemdb, ids[0].clone()).await?;
    let b = open_room(&zemdb, ids[1].clone()).await?;
    reaches(&a, 3, 3).await?;
    reaches(&b, 3, 3).await?;
    let seen1 = seen(&id).await?;
    let together = flight(&seen1, "max_in_flight", "sync");
    check(together == 1 && of(&seen1, "sync").len() >= 2, || {
        format!("{together} syncs of the worker were in flight at once")
    })?;

    // A sync held by the server, with the permit: the syncs of the others wait for it. Its own
    // request, which the server never answers: one more sync of the rooms before it may still be
    // in flight, and the permit would go to whichever sync asked first.
    let held = open_room(&zemdb, ids[2].clone()).await?;
    until("the sync of the room held reaches the server", || async {
        let saw = seen(&id).await?;
        Ok(of(&saw, "sync")
            .iter()
            .any(|sync| sync["room"] == ids[2].as_str()))
    })
    .await?;
    let waiting = open_room(&zemdb, ids[3].clone()).await?;
    let cut = open_room(&zemdb, ids[4].clone()).await?;
    sleep(1000).await?;
    let syncs = of(&seen(&id).await?, "sync").len();
    check(
        rows(&waiting).await?.0 == 0 && rows(&cut).await?.0 == 0,
        || "a room synced while another sync held the permit".to_string(),
    )?;
    // The sync that waits for the permit is cut with its room.
    let started = now()?;
    close(&cut).await?;
    let closing = now()? - started;
    check(closing < LATE_MS, || {
        format!("closing a room whose sync waits took {closing} ms")
    })?;
    // Closing the room cuts the sync that holds it, which lets it go.
    close(&held).await?;
    let released = now()?;
    reaches(&waiting, 3, 3).await?;
    let after = now()? - released;
    shut_down(&zemdb).await?;
    note(&format!(
        "the syncs of two rooms went one at a time ({together} at once); with one held, {syncs} \
         syncs had reached the server; closing a room whose sync waited took {closing:.1} ms, \
         and the room that waited synced {after:.1} ms after the held one was cut"
    ));
    Ok(())
}

/// The downloads of the workers of two rooms behind the log go one at a time, over the permit of
/// the transfers: one of a room in `Live`, which its sync downloads once its stream opens, and one
/// of a room in `Periodic`, which the task of its transfers downloads. Meanwhile a third room syncs
/// soon, while a download is in flight: a long download, also one of a sync, does not hold back
/// the sync of another room.
#[wasm_bindgen]
pub async fn fetch_permits_transfers(run: String) -> Result<(), JsError> {
    step("fetch_permits_transfers", LIMIT_MS, permits_transfers(&run)).await
}

async fn permits_transfers(run: &str) -> Result<(), JsError> {
    const CHUNK_MS: u64 = 2000;
    let mut behind = Vec::new();
    for name in ["behind-x", "behind-y"] {
        let room_id = create_room(run, name, json!({ "ram_max_ops": 5 })).await?;
        let made = json!({ "room_id": room_id.as_str(), "rows": 20, "more": 3 });
        harness("/harness/behind", made, 200).await?;
        behind.push(room_id);
    }
    let writer = Writer::new().await?;
    let ahead = create_room(run, "ahead", json!({})).await?;
    for key in 1..=3 {
        writer.write(&ahead, key).await?;
    }
    writer.shutdown().await?;
    let id = format!("transfers-{run}");
    let faults = json!([
        { "endpoint": "snapshot/chunk", "fault": { "delay": { "ms": CHUNK_MS } } },
        { "endpoint": "sync", "fault": { "delay": { "ms": 100 } } },
    ]);
    let transport = transport_of(&via(&id, faults).await?)?;
    let tokens = Tokens::default();
    let dir = scenario(run, "transfers");
    let zemdb = facade(&dir, &transport, config(Freshness::Periodic), &tokens).await?;
    let x = open_room(&zemdb, behind[0].clone()).await?;
    x.set_freshness(Freshness::Live);
    let y = open_room(&zemdb, behind[1].clone()).await?;
    until("a download reaches the server", || async {
        Ok(flight(&seen(&id).await?, "in_flight", "snapshot/chunk") == 1)
    })
    .await?;
    let started = now()?;
    let z = open_room(&zemdb, ahead).await?;
    reaches(&z, 3, 3).await?;
    let synced = now()? - started;
    let seen1 = seen(&id).await?;
    check(flight(&seen1, "in_flight", "snapshot/chunk") == 1, || {
        format!("the room ahead synced only once no download was in flight, after {synced} ms")
    })?;
    // Its first heartbeat within an interval, and its sync, well before a download ends.
    let soon = CHUNK_MS as f64 - LATE_MS;
    check(synced < soon, || {
        format!("the room ahead synced after {synced} ms, while a download took {CHUNK_MS}")
    })?;
    reaches(&x, 23, 23).await?;
    reaches(&y, 23, 23).await?;
    let seen2 = seen(&id).await?;
    let together = flight(&seen2, "max_in_flight", "snapshot/chunk");
    let chunks = of(&seen2, "snapshot/chunk").len();
    check(together == 1 && chunks >= 2, || {
        format!("{together} chunks of downloads were in flight at once, of {chunks}")
    })?;
    shut_down(&zemdb).await?;
    let confirmed = part("the confirmation", confirmation(run, CHUNK_MS)).await?;
    note(&format!(
        "{chunks} chunks of the downloads of two rooms behind the log (one in Live, one in \
         Periodic), {together} at a time, each held {CHUNK_MS} ms by the server; meanwhile a \
         third room synced in {synced:.1} ms; {confirmed}"
    ));
    Ok(())
}

/// The download of a confirmation (`Transfer::Beat`) goes over the permit of the transfers too:
/// a room in `Live` that waits for a snapshot that no reply announced downloads it once the event
/// `snapshot_available` comes, with the heartbeat of the task of its transfers, while another room
/// downloads in its sync. The heartbeats of the worker are far apart, so that the event, and not
/// one of them, starts the download.
async fn confirmation(run: &str, chunk_ms: u64) -> Result<String, JsError> {
    let mut rooms = Vec::new();
    for (name, stage) in [("confirmed", false), ("downloading", true)] {
        let room_id = create_room(run, name, json!({ "ram_max_ops": 5 })).await?;
        let made = json!({ "room_id": room_id.as_str(), "rows": 20, "stage": stage });
        harness("/harness/behind", made, 200).await?;
        rooms.push(room_id);
    }
    let id = format!("confirmation-{run}");
    let faults =
        json!([{ "endpoint": "snapshot/chunk", "fault": { "delay": { "ms": chunk_ms } } }]);
    let transport = transport_of(&via(&id, faults).await?)?;
    let tokens = Tokens::default();
    let dir = scenario(run, "confirmation");
    let mut config = config(Freshness::Live);
    config.heartbeat_interval = Duration::from_secs(59);
    let zemdb = facade(&dir, &transport, config, &tokens).await?;
    let confirmed = open_room(&zemdb, rooms[0].clone()).await?;
    until("the stream of the room that waits opens", || {
        stream_open(&confirmed)
    })
    .await?;
    let downloading = open_room(&zemdb, rooms[1].clone()).await?;
    until("the download in a sync reaches the server", || async {
        Ok(flight(&seen(&id).await?, "in_flight", "snapshot/chunk") == 1)
    })
    .await?;
    let staged = json!({ "room_id": rooms[0].as_str(), "rows": 20 });
    harness("/harness/stage", staged, 200).await?;
    reaches(&downloading, 20, 20).await?;
    reaches(&confirmed, 20, 20).await?;
    let saw = seen(&id).await?;
    let together = flight(&saw, "max_in_flight", "snapshot/chunk");
    let chunks = of(&saw, "snapshot/chunk").len();
    check(together == 1 && chunks == 2, || {
        format!(
            "{together} chunks of a confirmation and a sync were in flight at once, of {chunks}"
        )
    })?;
    shut_down(&zemdb).await?;
    Ok(format!(
        "the download of a confirmation and that of a sync went {together} at a time"
    ))
}

/// The acceptance with the real server: a client in `Live` writes, and what another client
/// writes comes through its event stream; the client stays open across the reload.
#[wasm_bindgen]
pub async fn fetch_accept(run: String) -> Result<(), JsError> {
    step("fetch_accept", LIMIT_MS, accept(&run)).await
}

async fn accept(run: &str) -> Result<(), JsError> {
    let room_id = create_room(run, "accept", json!({})).await?;
    let transport = transport_of("/")?;
    let tokens = Tokens::default();
    let dir = scenario(run, "accept");
    let zemdb = facade(&dir, &transport, config(Freshness::Live), &tokens).await?;
    let room = open_room(&zemdb, room_id.clone()).await?;
    until("the stream opens", || stream_open(&room)).await?;
    let users = room.table("users").map_err(client("table"))?;
    for key in 1..=3 {
        let row = zemdb_client::Row::new()
            .with("id", Value::Int(key))
            .with("name", Value::from(name(key).as_str()));
        let inserted = users.insert(&row);
        part("an insert", async {
            inserted.await.map_err(client("insert"))
        })
        .await?;
    }
    let writer = Writer::new().await?;
    for key in 4..=5 {
        writer.write(&room_id, key).await?;
    }
    writer.shutdown().await?;
    reaches(&room, 5, 5).await?;
    HELD.with(|held| *held.borrow_mut() = Some((zemdb, room)));
    Ok(())
}

/// After the reload: another client writes, and without network the room opens from its
/// metadata, reads what it had, and a write is `Offline`; once the network is back, the worker
/// catches the room up, and in `Live` what another client writes comes through its stream.
#[wasm_bindgen]
pub async fn fetch_accept_after_reload(run: String) -> Result<(), JsError> {
    step(
        "fetch_accept_after_reload",
        LIMIT_MS,
        accept_after_reload(&run),
    )
    .await
}

async fn accept_after_reload(run: &str) -> Result<(), JsError> {
    let room_id = room_id(&format!("f-{run}-accept"))?;
    let writer = Writer::new().await?;
    for key in 6..=7 {
        writer.write(&room_id, key).await?;
    }
    set_network(false).await?;
    let offline = async {
        let transport = transport_of("/")?;
        let tokens = Tokens::default();
        let dir = scenario(run, "accept");
        let zemdb = facade(&dir, &transport, config(Freshness::Live), &tokens).await?;
        let opening = &zemdb;
        let room = released("room", || opening.room(room_id.clone()));
        let room = part("opening the room offline", room).await?;
        check(rows(&room).await? == (5, 5), || {
            "offline, the room reads other rows".to_string()
        })?;
        let status = bounded("status", async {
            room.status().await.map_err(client("status"))
        })
        .await?;
        check(!status.registered, || {
            "offline, the room is registered".to_string()
        })?;
        let users = room.table("users").map_err(client("table"))?;
        let row = zemdb_client::Row::new()
            .with("id", Value::Int(9))
            .with("name", Value::from(name(9).as_str()));
        let written = part("an insert offline", async { Ok(users.insert(&row).await) }).await?;
        check(matches!(written, Err(ClientError::Offline(_))), || {
            format!("offline, a write gave {written:?}")
        })?;
        Ok::<_, JsError>((zemdb, room))
    };
    let opened = offline.await;
    set_network(true).await?;
    let (zemdb, room) = opened?;
    reaches(&room, 7, 7).await?;
    until("the stream opens", || stream_open(&room)).await?;
    writer.write(&room_id, 8).await?;
    reaches(&room, 8, 8).await?;
    writer.shutdown().await?;
    shut_down(&zemdb).await
}
