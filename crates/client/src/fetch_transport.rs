//! The transport of the browser: `fetch` of the global scope (that of the Worker, or of the page),
//! for the requests and for the event streams.

use crate::config::NEVER;
use crate::rt;
use crate::{endpoint, ClientError, EventBlocks, EventStream, TransportClient, TransportError};
use async_trait::async_trait;
use bytes::Bytes;
use js_sys::{Promise, Uint8Array};
use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;
use wasm_bindgen::prelude::*;
use wasm_bindgen::JsCast;
use wasm_bindgen_futures::JsFuture;
use web_sys::{
    AbortController, Headers, ReadableStream, ReadableStreamDefaultReader,
    ReadableStreamReadResult, Request, RequestCache, RequestCredentials, RequestInit,
    RequestRedirect, Response, Url,
};
use zemdb_core::{encode_message, ClientMessage, ErrorCode, RoomId, ServerMessage, MAX_FRAME_SIZE};

/// The largest block of an event stream that the transport gives the client: a larger chunk of the
/// browser waits in JavaScript, and is given in blocks of this size.
const MAX_BLOCK: u32 = 64 << 10;

#[wasm_bindgen]
extern "C" {
    /// `fetch` of the global scope.
    #[wasm_bindgen(catch, js_name = fetch)]
    fn fetch(request: &Request) -> Result<Promise, JsValue>;

    /// The `location` of the global scope: of the script of the Worker, or of the page.
    type Location;

    #[wasm_bindgen(thread_local_v2, js_name = location)]
    static LOCATION: Location;

    #[wasm_bindgen(method, getter)]
    fn href(this: &Location) -> String;
}

/// The configuration of a [`FetchTransport`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchTransportConfig {
    /// The URL of the server, `http://` or `https://`, without a user, a query or a fragment: the
    /// paths of the Data Plane go under it (`{url}/rooms/{room_id}/commit`). A relative one is
    /// relative to the location of the global scope (the script of the Worker, or the page), as a
    /// link is: `/` is the server of the origin. The server is in the origin of the page, or
    /// answers with the headers of CORS.
    pub url: String,
    /// The longest a request may wait for the headers of its response, sending its body
    /// included, and then between two blocks of its body (60 s). Above zero, and at most about
    /// thirty years: a longer one is thirty years.
    pub idle_timeout: Duration,
    /// The most event streams the transport keeps open at once (2): one more is refused in
    /// place, with the frame of `RateLimited`. Above zero.
    pub max_streams: u32,
}

impl FetchTransportConfig {
    /// The configuration of a transport to the server at `url`.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            idle_timeout: Duration::from_secs(60),
            max_streams: 2,
        }
    }

    /// The URL of the server as the transport takes it, resolved against the location of the
    /// global scope and without the `/` at its end: `Config` for a configuration that cannot work,
    /// as [`FetchTransport::new`] says.
    pub(crate) fn server(&self) -> Result<String, ClientError> {
        let invalid = |reason: &str| ClientError::Config(format!("{reason}: {}", self.url));
        let base = LOCATION.with(Location::href);
        let url =
            Url::new_with_base(&self.url, &base).map_err(|_| invalid("Invalid server URL"))?;
        if !matches!(url.protocol().as_str(), "http:" | "https:") {
            return Err(invalid("The server URL is not http:// or https://"));
        }
        if !url.username().is_empty() || !url.password().is_empty() {
            return Err(invalid("The server URL has a user"));
        }
        // Parsed, a `?` or a `#` is only the start of a query or a fragment, also an empty one.
        let href = url.href();
        if href.contains(['?', '#']) {
            return Err(invalid("The server URL has a query or a fragment"));
        }
        if self.idle_timeout.is_zero() || self.max_streams == 0 {
            return Err(ClientError::Config(
                "The idle timeout and the event streams of the transport must be above zero"
                    .to_string(),
            ));
        }
        Ok(href.trim_end_matches('/').to_string())
    }
}

/// The transport of a client in the browser: each message is the body of a `POST` to its Data
/// Plane endpoint, with `fetch` of the global scope, its token as its bearer token, without
/// cookies (`credentials: "omit"`), without the cache of the browser (`cache: "no-store"`) and
/// without following redirects (`redirect: "manual"`). The browser chooses the connection, and
/// shows neither it nor how far the body of a request went.
///
/// Each request has one timeout, the idle one, which an `AbortController` of its own carries out:
/// until the headers of its response, sending its body included, and then between two blocks of
/// its body, set again with each block. A request whose caller stops waiting (a task cut, a write
/// past its deadline, a shutdown) is aborted, as is one whose response does not end, which closes
/// its connection over HTTP/1.1. Until then the transport holds the `Request` of its `fetch`, and
/// its `Response` as a precaution: in WebKit (Safari), aborting does not reach a `fetch` whose
/// `Request` the collector took, and the request goes on, with its connection (a response too long
/// comes whole, and an event stream stays open until the server ends it). A response is read from
/// its `ReadableStream`, block by block, up to the largest frame: one that announces more by its
/// `Content-Length` fails without reading its body, and one that brings more fails once a block
/// passes the limit, before that block is copied, and is aborted. A redirect is not followed: the
/// browser gives it without its status or its body, which the client takes as a response that is
/// not a frame, as it takes the body of a redirect in native.
///
/// An event stream is a `GET` of `/rooms/{room_id}/events` with `fetch` too, with its token in the
/// header, never in the URL; an open one has no timeout, and its body comes as it arrives, in
/// blocks of at most 64 KiB. At most `max_streams` are open at once, which its clones share: one
/// more is refused in place, without a request, with the frame of `RateLimited`. Its place comes
/// free once the stream ends, fails or is dropped, and once its opening fails or is refused.
#[derive(Debug, Clone)]
pub struct FetchTransport {
    url: String,
    idle_timeout: Duration,
    max_streams: u32,
    /// How many event streams are open.
    streams: Rc<Cell<u32>>,
}

impl FetchTransport {
    /// A transport with `config`: a URL that does not parse, is not `http://` or `https://`, or
    /// has a user, a query or a fragment, an idle timeout at zero, or `max_streams` at zero is
    /// `Config`. A relative URL is resolved here, against the location of the global scope.
    pub fn new(config: FetchTransportConfig) -> Result<Self, ClientError> {
        Ok(Self {
            url: config.server()?,
            idle_timeout: config.idle_timeout.min(NEVER),
            max_streams: config.max_streams,
            streams: Rc::default(),
        })
    }

    /// `fetch` of `method` to `url`, with `token` as its bearer token and `body` as its body: its
    /// response once its headers come within the idle timeout, and what aborts it once dropped. The
    /// `Request` takes a copy of the body, so `body`, which only the `RequestInit` holds once it
    /// names it, goes with it as soon as the `Request` exists.
    async fn request(
        &self,
        method: &str,
        url: &str,
        token: &str,
        body: Option<Uint8Array>,
    ) -> Result<(Response, Aborting), TransportError> {
        let failed =
            |err| TransportError(format!("The request to {url} failed: {}", describe(&err)));
        let mut aborting = Aborting {
            controller: AbortController::new().map_err(failed)?,
            request: None,
            response: None,
        };
        let headers = Headers::new().map_err(failed)?;
        headers
            .set("authorization", &format!("Bearer {token}"))
            .map_err(failed)?;
        let init = RequestInit::new();
        init.set_method(method);
        init.set_credentials(RequestCredentials::Omit);
        init.set_cache(RequestCache::NoStore);
        init.set_redirect(RequestRedirect::Manual);
        init.set_signal(Some(&aborting.controller.signal()));
        match body {
            Some(body) => {
                headers
                    .set("content-type", "application/octet-stream")
                    .map_err(failed)?;
                init.set_body(&body);
            }
            None => headers.set("accept", "text/event-stream").map_err(failed)?,
        }
        init.set_headers(&headers);
        let request = Request::new_with_str_and_init(url, &init).map_err(failed)?;
        drop(init);
        let response = JsFuture::from(fetch(&request).map_err(failed)?);
        aborting.request = Some(request);
        let response = rt::timeout(self.idle_timeout, response).await;
        let response = response.map_err(|_| self.stalled(url))?.map_err(failed)?;
        aborting.response = Some(response.clone().unchecked_into());
        Ok((response.unchecked_into(), aborting))
    }

    fn stalled(&self, url: &str) -> TransportError {
        let idle = self.idle_timeout;
        TransportError(format!("The request to {url} did not advance for {idle:?}"))
    }

    /// The body of `response`, from `url`, read up to the largest frame, with at most the idle
    /// timeout between its blocks: one longer by its `Content-Length` (taken only if it is all
    /// digits, as a length is) fails before any of it is read, and one longer without it, once a
    /// block passes the limit, before that block is copied. What the `Content-Length` announces is
    /// reserved at once, without aborting when memory is short.
    async fn read_frame(&self, response: &Response, url: &str) -> Result<Vec<u8>, TransportError> {
        let too_long = || TransportError(format!("The response from {url} is longer than a frame"));
        let failed = |err| {
            TransportError(format!(
                "The response from {url} failed: {}",
                describe(&err)
            ))
        };
        let length = response.headers().get("content-length").ok().flatten();
        let digits = length
            .filter(|length| !length.is_empty() && length.bytes().all(|b| b.is_ascii_digit()));
        let announced = digits.and_then(|length| length.parse::<u64>().ok());
        let announced = announced.unwrap_or(0);
        if announced > MAX_FRAME_SIZE as u64 {
            return Err(too_long());
        }
        let mut reply = Vec::new();
        reply
            .try_reserve_exact(announced as usize)
            .map_err(|_| TransportError(format!("No memory for the response from {url}")))?;
        // A redirect, which is not followed, has no body.
        let Some(body) = response.body() else {
            return Ok(reply);
        };
        let reader = reader(&body);
        loop {
            let read = rt::timeout(self.idle_timeout, block(&reader)).await;
            let Some(block) = read.map_err(|_| self.stalled(url))?.map_err(failed)? else {
                return Ok(reply);
            };
            let (start, len) = (reply.len(), block.length() as usize);
            if start + len > MAX_FRAME_SIZE {
                return Err(too_long());
            }
            reply.resize(start + len, 0);
            block.copy_to(&mut reply[start..]);
        }
    }
}

#[async_trait(?Send)]
impl TransportClient for FetchTransport {
    async fn send(&self, message: &ClientMessage, token: &str) -> Result<Vec<u8>, TransportError> {
        let url = format!("{}{}", self.url, endpoint(message));
        let frame = encode_message(message).map_err(|err| {
            TransportError(format!("The request to {url} was not encoded: {err}"))
        })?;
        // The browser keeps its own copy of the body while it sends it.
        let body = Uint8Array::from(&frame[..]);
        drop(frame);
        let (response, _aborting) = self.request("POST", &url, token, Some(body)).await?;
        self.read_frame(&response, &url).await
    }

    async fn events(&self, room_id: &RoomId, token: &str) -> Result<EventStream, TransportError> {
        let open = self.streams.get();
        if open >= self.max_streams {
            let refusal = ServerMessage::Error {
                correlation_id: None,
                room_id: Some(room_id.clone()),
                code: ErrorCode::RateLimited,
                message: format!("The transport has its {open} event streams open"),
            };
            let refusal = encode_message(&refusal).map_err(|err| TransportError(err.to_string()));
            return refusal.map(EventStream::Refused);
        }
        let slot = Slot::take(&self.streams);
        let url = format!("{}/rooms/{room_id}/events", self.url);
        let (response, aborting) = self.request("GET", &url, token, None).await?;
        if response.status() != 200 {
            let refusal = self.read_frame(&response, &url).await?;
            return Ok(EventStream::Refused(refusal));
        }
        let Some(body) = response.body() else {
            return Ok(EventStream::Open(Box::pin(futures::stream::empty())));
        };
        let stream = Open {
            reader: reader(&body),
            rest: None,
            url,
            _aborting: aborting,
            _slot: slot,
        };
        Ok(EventStream::Open(blocks(stream)))
    }
}

/// The blocks of `stream`, which is dropped once it ends or fails, or once they are dropped.
fn blocks(stream: Open) -> EventBlocks {
    let blocks = futures::stream::unfold(Some(stream), |stream| async move {
        let mut stream = stream?;
        match stream.next().await {
            Ok(Some(block)) => Some((Ok(block), Some(stream))),
            Ok(None) => None,
            Err(err) => Some((Err(err), None)),
        }
    });
    Box::pin(blocks)
}

/// Aborts its request once dropped: a request whose caller stopped waiting, that went past its
/// timeout or whose response was too long, and an event stream that ended or was dropped. Once the
/// response was read whole, it changes nothing.
///
/// Until then it holds the `Request` and the `Response` of its `fetch`, besides the controller of
/// the abort. In WebKit (Safari), as measured there, a `fetch` whose `Request` was let go went on
/// after its abort, with its connection, and one whose `Request` was held closed. The
/// specification explains it, though nobody saw the mechanism itself: `fetch` makes a request of
/// its own out of the `Request`, whose signal follows that of the `Request`, which follows that of
/// the controller, and WebKit would keep that tie only while the `Request` lives. The `Response`
/// is held as a precaution: an event stream that let it go closed in Safari and WebKit when it was
/// measured. Holding them costs no memory: the body of the `Request` went to the `fetch`, and that
/// of the `Response` is the one being read.
struct Aborting {
    controller: AbortController,
    request: Option<Request>,
    response: Option<Response>,
}

impl Drop for Aborting {
    fn drop(&mut self) {
        self.controller.abort();
    }
}

/// The place of an open event stream among the `max_streams` of its transport, which comes free
/// once it is dropped: when the stream ends, fails or is dropped, and when its opening fails or is
/// refused.
struct Slot(Rc<Cell<u32>>);

impl Slot {
    fn take(streams: &Rc<Cell<u32>>) -> Self {
        streams.set(streams.get() + 1);
        Self(Rc::clone(streams))
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.0.set(self.0.get() - 1);
    }
}

/// An open event stream: its reader, the rest of the chunk of the browser that its last block did
/// not take, and its request, which is aborted, and its place freed, once it is dropped.
struct Open {
    reader: ReadableStreamDefaultReader,
    rest: Option<(Uint8Array, u32)>,
    url: String,
    _aborting: Aborting,
    _slot: Slot,
}

impl Open {
    /// The next block of the stream, at most [`MAX_BLOCK`] bytes of the chunk of the browser, or
    /// `None` at its end.
    async fn next(&mut self) -> Result<Option<Bytes>, TransportError> {
        let (chunk, at) = match self.rest.take() {
            Some(rest) => rest,
            None => match block(&self.reader).await {
                Ok(Some(chunk)) => (chunk, 0),
                Ok(None) => return Ok(None),
                Err(err) => {
                    let url = &self.url;
                    let err = describe(&err);
                    return Err(TransportError(format!("The stream {url} failed: {err}")));
                }
            },
        };
        let end = chunk.length().min(at + MAX_BLOCK);
        let block = chunk.subarray(at, end).to_vec();
        if end < chunk.length() {
            self.rest = Some((chunk, end));
        }
        Ok(Some(Bytes::from(block)))
    }
}

/// The reader of the body `body`, which a response has once.
fn reader(body: &ReadableStream) -> ReadableStreamDefaultReader {
    body.get_reader().unchecked_into()
}

/// The next chunk of `reader`, or `None` at its end: an error once the browser fails it (a cut of
/// the network, or its request aborted), or for a chunk that is not bytes, which `fetch` never
/// gives.
async fn block(reader: &ReadableStreamDefaultReader) -> Result<Option<Uint8Array>, JsValue> {
    let read: ReadableStreamReadResult = JsFuture::from(reader.read()).await?.unchecked_into();
    if read.get_done().unwrap_or(false) {
        return Ok(None);
    }
    read.get_value().dyn_into().map(Some)
}

/// The name and the message of a JavaScript error, or the value that is not one.
pub(crate) fn describe(err: &JsValue) -> String {
    match err.dyn_ref::<js_sys::Error>() {
        Some(err) => format!(
            "{}: {}",
            String::from(err.name()),
            String::from(err.message())
        ),
        None => format!("{err:?}"),
    }
}

#[cfg(test)]
#[path = "tests/fetch_transport.rs"]
mod tests;
