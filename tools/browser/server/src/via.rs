//! The faults of the harness between the page and the router, for the transport of the browser:
//! a *via* is a path, `/harness/via/{id}`, under which the page reaches the router as under `/`
//! (`/harness/via/{id}/rooms/{room}/commit` is `/rooms/{room}/commit`), with the faults that
//! `POST /harness/fault` gave it, and what it saw, which `POST /harness/fault/check` answers. With
//! the network cut, a request to a via closes its connection without an answer, whatever its fault;
//! a response of the router through a via is cut as one straight from the router, and one that a
//! fault makes without the router (`silent`, `long`, `redirect`, `refuse`) is not cut once it
//! started.
//!
//! Each request records its endpoint (what follows the room in its path, such as `commit`,
//! `snapshot/chunk` or `events`), its method, its query, its `Authorization`, whether it carried a
//! cookie, its `Content-Type`, the length of its body, when it came and when its response was
//! ready (in milliseconds since the server started), its status and the length of its body, and
//! the mutation id of a commit, so that a step sees each attempt of a write, and the first and the
//! last sequence of the operations that the response of a sync carries (`batch`). The
//! via counts the requests of each endpoint in flight, and the most at once: a request is in
//! flight until its response is ready, and an event stream until its body ends or its connection
//! closes. A request whose connection closes before its response is ready counts as gone.
//!
//! A via may be given marks (`marks`): each request records which of them its body holds, and the
//! chunks of a snapshot that a client uploads (`snapshot/upload-chunk`) are put together by the
//! hash of their snapshot, and the request of the chunk that completes it records which marks the
//! snapshot holds once decoded (its envelope opened and its body decompressed), or why it does not
//! decode. So a step sees whether a plaintext goes out, also in a snapshot compressed with Zstd.
//!
//! A fault applies to the requests of its endpoint (and of its room, if it names one), the first
//! `times` of them if it says how many:
//! - `delay`: the response of the router, `ms` milliseconds after the request came;
//! - `silent`: no response, until the connection closes;
//! - `stall`: the headers of the response of the router and the first `bytes` bytes of its body,
//!   and then nothing, until the connection closes;
//! - `slow`: the response of the router, its body in `pieces` pieces, `ms` milliseconds apart;
//! - `long`: a response of `status` (200 by default) with a body of `len` bytes, with its
//!   `Content-Length` if `announce`, written in pieces of 64 KiB, `pace_ms` milliseconds apart:
//!   the record says how many bytes it handed to the connection (`written`, which may be a piece
//!   more than the connection took: they go through a channel of one piece), and whether the
//!   connection closed before the end;
//! - `redirect`: a redirect (302) to `/harness/via/{id}/landing`, which the via records if it is
//!   followed;
//! - `refuse`: the refusal of the server with `code`, as the frame of its error with its status,
//!   and with `Cache-Control: max-age={max_age}` if it gives one, so that a browser may keep it in
//!   its cache;
//! - `split`, of an event stream: the stream of the router, each block of it in `pieces` pieces,
//!   `ms` milliseconds apart;
//! - `join`, of an event stream: the stream of the router, its blocks that come within `ms`
//!   milliseconds of the first written as one;
//! - `oversized`, of an event stream: an event of 70 KiB, longer than the client reads, and then
//!   the stream of the router.
//!
//! Of the faults that reshape the response of the router (`stall`, `slow`, `split`, `join` and
//! `oversized`), the record says how many ends of an event (blank lines) each block it wrote holds
//! (`blocks`): a piece of an event holds none, and a block of several events, several.

use crate::{status, text, Cut, Harness, MAX_HARNESS_BODY};
use axum::body::Body;
use axum::http::header::{
    AUTHORIZATION, CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE, COOKIE, LOCATION,
};
use axum::http::{HeaderValue, Request, Response, StatusCode, Uri};
use bytes::Bytes;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use zemdb_core::{
    decode_message, encode_message, ClientMessage, ErrorCode, RoomId, SequencedOperation,
    ServerMessage, MAX_FRAME_SIZE,
};
use zemdb_server::ShutdownSignal;
use zemdb_storage::snapshot::decode_snapshot_envelope;

/// The pieces of the body of a `long` response.
const LONG_PIECE: usize = 64 << 10;

/// The data of an `oversized` event: longer than the 64 KiB that a client reads of an event.
const OVERSIZED_BYTES: usize = 70 << 10;

/// The vias of the server, by their id.
pub(crate) struct Vias {
    vias: Mutex<HashMap<String, Arc<Via>>>,
    started: Instant,
    shutdown: ShutdownSignal,
}

/// The faults of a via, its marks, and what it saw.
struct Via {
    faults: Mutex<Vec<Rule>>,
    marks: Vec<String>,
    /// The chunks of each snapshot being uploaded, by the hash of the snapshot, until they are
    /// all there.
    uploads: Mutex<HashMap<[u8; 32], BTreeMap<u32, Bytes>>>,
    seen: Mutex<Seen>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    id: String,
    #[serde(default)]
    faults: Vec<Rule>,
    #[serde(default)]
    marks: Vec<String>,
}

/// A fault, and the requests it applies to.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rule {
    endpoint: String,
    #[serde(default)]
    room: Option<String>,
    #[serde(default)]
    times: Option<u32>,
    fault: Fault,
}

#[derive(Deserialize, Clone, Debug)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Fault {
    Delay {
        ms: u64,
    },
    Silent,
    Stall {
        bytes: usize,
    },
    Slow {
        pieces: usize,
        ms: u64,
    },
    Long {
        len: usize,
        announce: bool,
        #[serde(default)]
        pace_ms: u64,
        #[serde(default)]
        status: Option<u16>,
    },
    Redirect,
    Refuse {
        code: ErrorCode,
        #[serde(default)]
        max_age: Option<u64>,
    },
    Split {
        pieces: usize,
        ms: u64,
    },
    Join {
        ms: u64,
    },
    Oversized,
}

/// What a via saw.
#[derive(Serialize, Default, Clone)]
struct Seen {
    requests: Vec<Record>,
    in_flight: BTreeMap<String, usize>,
    max_in_flight: BTreeMap<String, usize>,
    gone: usize,
}

/// A request that a via saw.
#[derive(Serialize, Clone)]
struct Record {
    endpoint: String,
    room: Option<String>,
    method: String,
    query: Option<String>,
    authorization: Option<String>,
    cookie: bool,
    content_type: Option<String>,
    body: usize,
    at: f64,
    done: Option<f64>,
    status: Option<u16>,
    response: Option<usize>,
    fault: Option<String>,
    /// Of a `long` response: the bytes of its body handed to the connection (up to a piece more
    /// than it took), and whether it closed before the end.
    written: Option<usize>,
    closed: Option<bool>,
    /// Of a response reshaped by a fault: the ends of an event (blank lines) of each block it
    /// wrote.
    blocks: Vec<usize>,
    /// The marks of the via that its body holds.
    marks: Vec<String>,
    /// Of the chunk that completes the upload of a snapshot: the marks of the via that the
    /// snapshot holds, decoded, or why it does not decode.
    snapshot: Option<Result<Vec<String>, String>>,
    /// Of a commit: its mutation id, in hexadecimal.
    mutation: Option<String>,
    /// Of the response of a sync, once ready: the first and the last sequence of its operations.
    batch: Option<(u64, u64)>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Vias {
    pub(crate) fn new(shutdown: ShutdownSignal) -> Self {
        Self {
            vias: Mutex::default(),
            started: Instant::now(),
            shutdown,
        }
    }

    fn millis(&self) -> f64 {
        self.started.elapsed().as_secs_f64() * 1000.0
    }

    /// `POST /harness/fault`: a via with its faults, which replaces any of the same id.
    pub(crate) fn configure(&self, body: &[u8]) -> Response<Body> {
        let config = match serde_json::from_slice::<Config>(body) {
            Ok(config) => config,
            Err(err) => return text(StatusCode::BAD_REQUEST, err.to_string()),
        };
        let via = Via {
            faults: Mutex::new(config.faults),
            marks: config.marks,
            uploads: Mutex::default(),
            seen: Mutex::default(),
        };
        lock(&self.vias).insert(config.id, Arc::new(via));
        status(StatusCode::NO_CONTENT)
    }

    /// `POST /harness/fault/check`: what the via `{"id"}` saw.
    pub(crate) fn check(&self, body: &[u8]) -> Response<Body> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Check {
            id: String,
        }
        let id = match serde_json::from_slice::<Check>(body) {
            Ok(check) => check.id,
            Err(err) => return text(StatusCode::BAD_REQUEST, err.to_string()),
        };
        let Some(via) = lock(&self.vias).get(&id).cloned() else {
            return status(StatusCode::NOT_FOUND);
        };
        let seen = lock(&via.seen).clone();
        match serde_json::to_string(&seen) {
            Ok(json) => text(StatusCode::OK, json),
            Err(err) => text(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
        }
    }

    /// A request under `/harness/via/`: `route` is `{id}{path}`.
    pub(crate) async fn request(
        &self,
        harness: &Harness,
        route: &str,
        request: Request<Body>,
    ) -> Result<Response<Body>, Cut> {
        // With the network down, nothing through a via is answered, whatever its fault.
        if !*harness.network.borrow() {
            return Err(Cut);
        }
        let (id, path) = route.split_at(route.find('/').unwrap_or(route.len()));
        let Some(via) = lock(&self.vias).get(id).cloned() else {
            return Ok(status(StatusCode::NOT_FOUND));
        };
        let (room, endpoint) = match path.strip_prefix("/rooms/").and_then(|r| r.split_once('/')) {
            Some((room, endpoint)) => (Some(room.to_string()), endpoint.to_string()),
            None => (None, path.trim_start_matches('/').to_string()),
        };
        let (parts, body) = request.into_parts();
        let header = |name| {
            let value = parts
                .headers
                .get(name)
                .and_then(|value| value.to_str().ok());
            value.map(str::to_string)
        };
        let seen = Record {
            endpoint: endpoint.clone(),
            room: room.clone(),
            method: parts.method.to_string(),
            query: parts.uri.query().map(str::to_string),
            authorization: header(AUTHORIZATION),
            cookie: parts.headers.contains_key(COOKIE),
            content_type: header(CONTENT_TYPE),
            body: 0,
            at: self.millis(),
            done: None,
            status: None,
            response: None,
            fault: None,
            written: None,
            closed: None,
            blocks: Vec::new(),
            marks: Vec::new(),
            snapshot: None,
            mutation: None,
            batch: None,
        };
        let body = axum::body::to_bytes(body, MAX_FRAME_SIZE + MAX_HARNESS_BODY).await;
        let Ok(body) = body else {
            return Ok(text(
                StatusCode::BAD_REQUEST,
                "the body could not be read".into(),
            ));
        };
        let fault = via.fault(&endpoint, room.as_deref());
        let snapshot = match endpoint.as_str() {
            "snapshot/upload-chunk" => via.uploaded(&body),
            _ => None,
        };
        let index = {
            let mut recorded = lock(&via.seen);
            recorded.requests.push(Record {
                body: body.len(),
                fault: fault.as_ref().map(|fault| format!("{fault:?}")),
                marks: via.marks_in(&body),
                snapshot,
                mutation: mutation_of(&body),
                ..seen
            });
            recorded.requests.len() - 1
        };
        let mut flight = InFlight::enter(&via, &endpoint, index);
        let forward = |body: Bytes| {
            let query = parts
                .uri
                .query()
                .map(|q| format!("?{q}"))
                .unwrap_or_default();
            let mut forwarded = Request::new(Body::from(body));
            *forwarded.method_mut() = parts.method.clone();
            *forwarded.headers_mut() = parts.headers.clone();
            *forwarded.uri_mut() = Uri::try_from(format!("{path}{query}")).unwrap_or_default();
            harness.router_request(forwarded)
        };
        let response = match fault {
            None => forward(body).await?,
            Some(Fault::Delay { ms }) => {
                self.sleep(Duration::from_millis(ms)).await;
                forward(body).await?
            }
            Some(Fault::Silent) => {
                self.shutdown.wait().await;
                return Ok(status(StatusCode::SERVICE_UNAVAILABLE));
            }
            Some(Fault::Long {
                len,
                announce,
                pace_ms,
                status: code,
            }) => {
                let code = StatusCode::from_u16(code.unwrap_or(200)).unwrap_or(StatusCode::OK);
                let pace = Duration::from_millis(pace_ms);
                let mut response = Response::new(self.long(&via, index, len, pace));
                *response.status_mut() = code;
                if announce {
                    response
                        .headers_mut()
                        .insert(CONTENT_LENGTH, HeaderValue::from(len));
                }
                flight.ready(code.as_u16(), None, self.millis());
                return Ok(response);
            }
            Some(Fault::Redirect) => {
                let mut response = status(StatusCode::FOUND);
                let landing = format!("/harness/via/{id}/landing");
                if let Ok(landing) = HeaderValue::from_str(&landing) {
                    response.headers_mut().insert(LOCATION, landing);
                }
                response
            }
            Some(Fault::Refuse { code, max_age }) => refusal(room.as_deref(), code, max_age),
            Some(
                fault @ (Fault::Stall { .. }
                | Fault::Slow { .. }
                | Fault::Split { .. }
                | Fault::Join { .. }
                | Fault::Oversized),
            ) => {
                let response = forward(body).await?;
                flight.ready(response.status().as_u16(), None, self.millis());
                return Ok(self.reshape(response, fault, flight));
            }
        };
        if endpoint == "events" && response.status() == StatusCode::OK {
            flight.ready(200, None, self.millis());
            let (parts, body) = response.into_parts();
            let body = body.into_data_stream().map(move |block| {
                let _flight = &flight;
                block
            });
            return Ok(Response::from_parts(parts, Body::from_stream(body)));
        }
        let (parts, body) = response.into_parts();
        let Ok(body) = axum::body::to_bytes(body, usize::MAX).await else {
            return Err(Cut);
        };
        flight.ready(parts.status.as_u16(), Some(body.len()), self.millis());
        if let Ok(ServerMessage::SyncBatch { ops, .. }) = decode_message(&body) {
            let seq = |op: Option<&SequencedOperation>| op.map(|op| op.seq.get());
            if let (Some(first), Some(last)) = (seq(ops.first()), seq(ops.last())) {
                lock(&via.seen).requests[index].batch = Some((first, last));
            }
        }
        Ok(Response::from_parts(parts, Body::from(body)))
    }

    async fn sleep(&self, duration: Duration) {
        tokio::select! {
            () = tokio::time::sleep(duration) => {}
            () = self.shutdown.wait() => {}
        }
    }

    /// The body of a `long` response: `len` bytes, in pieces of [`LONG_PIECE`], `pace` apart,
    /// each counted in the record `index` of `via` once the connection takes it.
    fn long(&self, via: &Arc<Via>, index: usize, len: usize, pace: Duration) -> Body {
        let (pieces, taken) = mpsc::channel::<Result<Bytes, std::io::Error>>(1);
        let via = Arc::clone(via);
        let shutdown = self.shutdown.clone();
        tokio::spawn(async move {
            let record = |written: usize, closed: bool| {
                let mut seen = lock(&via.seen);
                seen.requests[index].written = Some(written);
                seen.requests[index].closed = Some(closed);
            };
            let mut written = 0;
            record(0, false);
            while written < len {
                let piece = Bytes::from(vec![b'x'; LONG_PIECE.min(len - written)]);
                let piece_len = piece.len();
                let sent = tokio::select! {
                    sent = pieces.send(Ok(piece)) => sent.is_ok(),
                    () = shutdown.wait() => false,
                };
                if !sent {
                    record(written, true);
                    return;
                }
                written += piece_len;
                record(written, false);
                if !pace.is_zero() {
                    tokio::time::sleep(pace).await;
                }
            }
        });
        Body::from_stream(receiver(taken))
    }

    /// The response of the router, reshaped by `fault`, in flight until its body ends.
    fn reshape(&self, response: Response<Body>, fault: Fault, flight: InFlight) -> Response<Body> {
        let (parts, body) = response.into_parts();
        let (blocks, out) = mpsc::channel::<Result<Bytes, std::io::Error>>(16);
        let shutdown = self.shutdown.clone();
        let mut body = body.into_data_stream();
        tokio::spawn(async move {
            let send = |block: Bytes| {
                flight.wrote(&block);
                blocks.send(Ok(block))
            };
            if let Fault::Oversized = fault {
                let event = format!("event: ops\ndata: {}\n\n", "A".repeat(OVERSIZED_BYTES));
                if send(Bytes::from(event)).await.is_err() {
                    return;
                }
            }
            loop {
                // The page may close the connection while the router writes nothing.
                let block = tokio::select! {
                    block = body.next() => block,
                    () = blocks.closed() => return,
                };
                let Some(Ok(block)) = block else {
                    return;
                };
                let sent = match &fault {
                    Fault::Stall { bytes } => {
                        let _ = send(block.slice(..(*bytes).min(block.len()))).await;
                        // Nothing more, until the connection closes or the server stops.
                        tokio::select! {
                            () = blocks.closed() => {},
                            () = shutdown.wait() => {},
                        }
                        return;
                    }
                    Fault::Slow { pieces, ms } | Fault::Split { pieces, ms } => {
                        let size = block.len().div_ceil((*pieces).max(1)).max(1);
                        let mut sent = true;
                        for (at, piece) in block.chunks(size).enumerate() {
                            if at > 0 && !pause(&shutdown, *ms).await {
                                return;
                            }
                            if send(block.slice_ref(piece)).await.is_err() {
                                sent = false;
                                break;
                            }
                        }
                        sent
                    }
                    Fault::Join { ms } => {
                        let mut joined = block.to_vec();
                        let window = tokio::time::sleep(Duration::from_millis(*ms));
                        tokio::pin!(window);
                        loop {
                            tokio::select! {
                                () = &mut window => break,
                                next = body.next() => match next {
                                    Some(Ok(next)) => joined.extend_from_slice(&next),
                                    _ => break,
                                },
                            }
                        }
                        send(Bytes::from(joined)).await.is_ok()
                    }
                    _ => send(block).await.is_ok(),
                };
                if !sent {
                    return;
                }
            }
        });
        Response::from_parts(parts, Body::from_stream(receiver(out)))
    }
}

/// The mutation id of `body`, the frame of a commit, in hexadecimal: `None` for another body.
fn mutation_of(body: &[u8]) -> Option<String> {
    match decode_message::<ClientMessage>(body) {
        Ok(ClientMessage::Commit { mutation_id, .. }) => Some(mutation_id.to_string()),
        _ => None,
    }
}

impl Via {
    /// The marks of the via that `bytes` holds.
    fn marks_in(&self, bytes: &[u8]) -> Vec<String> {
        let marks = self.marks.iter();
        marks
            .filter(|mark| holds(bytes, mark.as_bytes()))
            .cloned()
            .collect()
    }

    /// Takes `body`, the frame of a chunk of an upload, and, if it completes its snapshot, the
    /// marks of the via that the snapshot holds once decoded, or why it does not decode. A body
    /// that is not the frame of a chunk counts for no snapshot.
    fn uploaded(&self, body: &[u8]) -> Option<Result<Vec<String>, String>> {
        let Ok(ClientMessage::UploadSnapshotChunk {
            chunk_index,
            total_chunks,
            snapshot_hash,
            data,
            ..
        }) = decode_message::<ClientMessage>(body)
        else {
            return None;
        };
        let chunks = {
            let mut uploads = lock(&self.uploads);
            let chunks = uploads.entry(snapshot_hash).or_default();
            chunks.insert(chunk_index, data);
            if chunks.len() < total_chunks as usize {
                return None;
            }
            uploads.remove(&snapshot_hash)?
        };
        let snapshot: Vec<u8> = chunks.into_values().flatten().collect();
        let decoded = decode_snapshot_envelope(&snapshot).map_err(|err| err.to_string());
        Some(decoded.map(|payload| self.marks_in(&payload)))
    }

    /// The fault of the next request of `endpoint` in `room`, which counts it.
    fn fault(&self, endpoint: &str, room: Option<&str>) -> Option<Fault> {
        let mut faults = lock(&self.faults);
        let rule = faults.iter_mut().find(|rule| {
            rule.endpoint == endpoint
                && rule.room.as_deref().is_none_or(|of| Some(of) == room)
                && rule.times != Some(0)
        })?;
        if let Some(times) = rule.times.as_mut() {
            *times -= 1;
        }
        Some(rule.fault.clone())
    }
}

/// A request of a via in flight, until it is dropped: once its response is ready, or, for an
/// event stream, once its body ends or its connection closes. One dropped before its response
/// was ready is gone.
struct InFlight {
    via: Arc<Via>,
    endpoint: String,
    index: usize,
    ready: bool,
}

impl InFlight {
    fn enter(via: &Arc<Via>, endpoint: &str, index: usize) -> Self {
        let mut seen = lock(&via.seen);
        let in_flight = seen.in_flight.entry(endpoint.to_string()).or_default();
        *in_flight += 1;
        let now = *in_flight;
        let max = seen.max_in_flight.entry(endpoint.to_string()).or_default();
        *max = (*max).max(now);
        drop(seen);
        Self {
            via: Arc::clone(via),
            endpoint: endpoint.to_string(),
            index,
            ready: false,
        }
    }

    /// Records that its response wrote `block`, with how many ends of an event it holds.
    fn wrote(&self, block: &[u8]) {
        lock(&self.via.seen).requests[self.index]
            .blocks
            .push(ends(block));
    }

    /// Its response is ready, with `status`, and a body of `len` bytes if it is known.
    fn ready(&mut self, status: u16, len: Option<usize>, at: f64) {
        let mut seen = lock(&self.via.seen);
        let request = &mut seen.requests[self.index];
        request.status = Some(status);
        request.response = len;
        request.done = Some(at);
        self.ready = true;
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        let mut seen = lock(&self.via.seen);
        if let Some(in_flight) = seen.in_flight.get_mut(&self.endpoint) {
            *in_flight -= 1;
        }
        if !self.ready {
            seen.gone += 1;
        }
    }
}

/// Sleeps `ms` milliseconds: whether they went by before the server stopped.
async fn pause(shutdown: &ShutdownSignal, ms: u64) -> bool {
    tokio::select! {
        () = tokio::time::sleep(Duration::from_millis(ms)) => true,
        () = shutdown.wait() => false,
    }
}

/// The refusal of the server with `code`, for `room`: the frame of its error, with its status, and
/// with `Cache-Control: max-age={max_age}` if it gives one.
fn refusal(room: Option<&str>, code: ErrorCode, max_age: Option<u64>) -> Response<Body> {
    let refusal = ServerMessage::Error {
        correlation_id: None,
        room_id: room.and_then(|room| RoomId::new(room).ok()),
        code,
        message: format!("the harness refuses with {code:?}"),
    };
    let Ok(frame) = encode_message(&refusal) else {
        return status(StatusCode::INTERNAL_SERVER_ERROR);
    };
    let code = match code {
        ErrorCode::Unauthorized => StatusCode::UNAUTHORIZED,
        ErrorCode::Forbidden => StatusCode::FORBIDDEN,
        ErrorCode::RateLimited => StatusCode::TOO_MANY_REQUESTS,
        ErrorCode::EventsDisabled | ErrorCode::RoomNotFound => StatusCode::NOT_FOUND,
        _ => StatusCode::BAD_REQUEST,
    };
    let mut response = Response::new(Body::from(frame));
    *response.status_mut() = code;
    response.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    if let Some(max_age) = max_age {
        let cache = HeaderValue::from_str(&format!("max-age={max_age}"));
        if let Ok(cache) = cache {
            response.headers_mut().insert(CACHE_CONTROL, cache);
        }
    }
    response
}

/// Whether `bytes` holds `mark`, which is not empty.
fn holds(bytes: &[u8], mark: &[u8]) -> bool {
    !mark.is_empty() && bytes.windows(mark.len()).any(|window| window == mark)
}

/// How many ends of an event (blank lines, `\n\n`) `block` holds.
fn ends(block: &[u8]) -> usize {
    block.windows(2).filter(|pair| pair == b"\n\n").count()
}

/// The blocks that `taken` receives, as a stream.
fn receiver(
    taken: mpsc::Receiver<Result<Bytes, std::io::Error>>,
) -> impl futures::Stream<Item = Result<Bytes, std::io::Error>> {
    futures::stream::unfold(taken, |mut taken| async move {
        taken.recv().await.map(|block| (block, taken))
    })
}

#[cfg(test)]
#[path = "tests/via.rs"]
mod tests;
