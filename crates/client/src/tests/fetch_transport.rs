//! The unit tests of the transport of the browser, in a dedicated Worker of a browser with
//! `wasm-bindgen-test`: what the steps of the browser harness do not reach. Its configuration,
//! checked before it is used, with its URL resolved against the location of the Worker; a stream
//! over the limit, refused in place; the place of a stream, freed once its opening fails, is
//! refused or is dropped, once it ends and once its blocks are dropped, which aborts its request; a
//! chunk of the browser given in blocks of at most 64 KiB; and a response read up to the largest
//! frame, and cut once it is silent for the idle timeout, and not twice that.

use super::*;
use futures::StreamExt;
use std::pin::pin;
use wasm_bindgen_test::{wasm_bindgen_test, wasm_bindgen_test_configure};
use web_sys::ResponseInit;
use zemdb_core::decode_message;

wasm_bindgen_test_configure!(run_in_dedicated_worker);

fn transport(url: &str) -> FetchTransport {
    FetchTransport::new(FetchTransportConfig::new(url)).unwrap()
}

fn room_id() -> RoomId {
    RoomId::new("room-a").unwrap()
}

/// The origin of the location of the Worker, which a relative URL resolves against.
fn origin() -> String {
    Url::new(&LOCATION.with(Location::href)).unwrap().origin()
}

#[wasm_bindgen_test]
fn a_configuration_that_cannot_work_is_config() {
    for url in [
        "http://[",
        "ftp://example.com",
        "http://user@example.com",
        "http://user:secret@example.com",
        "http://example.com/?query",
        "http://example.com/?",
        "http://example.com/#fragment",
        "http://example.com/#",
    ] {
        let made = FetchTransport::new(FetchTransportConfig::new(url));
        assert!(
            matches!(made, Err(ClientError::Config(_))),
            "{url}: {made:?}"
        );
    }
    let mut config = FetchTransportConfig::new("http://example.com");
    config.idle_timeout = Duration::ZERO;
    let made = FetchTransport::new(config);
    assert!(matches!(made, Err(ClientError::Config(_))), "{made:?}");
    let mut config = FetchTransportConfig::new("http://example.com");
    config.max_streams = 0;
    let made = FetchTransport::new(config);
    assert!(matches!(made, Err(ClientError::Config(_))), "{made:?}");
    let mut config = FetchTransportConfig::new("http://example.com");
    config.idle_timeout = Duration::MAX;
    assert_eq!(FetchTransport::new(config).unwrap().idle_timeout, NEVER);
}

#[wasm_bindgen_test]
fn a_relative_url_is_resolved_against_the_location_of_the_scope() {
    let origin = origin();
    assert_eq!(transport("/").url, origin);
    assert_eq!(transport("/zemdb/").url, format!("{origin}/zemdb"));
    let absolute = transport("HTTPS://Example.com:8443/zemdb");
    assert_eq!(absolute.url, "https://example.com:8443/zemdb");
}

#[wasm_bindgen_test]
async fn a_stream_over_the_limit_is_refused_in_place_with_rate_limited() {
    // Nothing listens on the port 1: a request would fail, not be refused.
    let mut config = FetchTransportConfig::new("http://127.0.0.1:1/");
    config.max_streams = 2;
    let transport = FetchTransport::new(config).unwrap();
    transport.streams.set(2);
    let opened = transport.events(&room_id(), "token").await;
    let Ok(EventStream::Refused(refusal)) = opened else {
        panic!("a stream over the limit gave {opened:?}");
    };
    let refusal: ServerMessage = decode_message(&refusal).unwrap();
    let ServerMessage::Error {
        correlation_id: None,
        room_id: Some(of),
        code: ErrorCode::RateLimited,
        ..
    } = refusal
    else {
        panic!("the refusal is {refusal:?}");
    };
    assert_eq!(of, room_id());
    assert_eq!(transport.streams.get(), 2);
    transport.streams.set(1);
    let opened = transport.events(&room_id(), "token").await;
    assert!(opened.is_err(), "a stream within the limit gave {opened:?}");
}

#[wasm_bindgen_test]
async fn the_place_of_a_stream_is_freed_once_its_opening_fails_or_is_refused() {
    let failing = transport("http://127.0.0.1:1/");
    let room_id = room_id();
    let mut opening = pin!(failing.events(&room_id, "token"));
    assert!(futures::poll!(&mut opening).is_pending());
    assert_eq!(failing.streams.get(), 1);
    let opened = opening.await;
    assert!(opened.is_err(), "{opened:?}");
    assert_eq!(failing.streams.get(), 0);
    // The server of the tests answers its own files, and refuses this path.
    let refused = transport("/");
    let opened = refused.events(&room_id, "token").await;
    assert!(matches!(opened, Ok(EventStream::Refused(_))), "{opened:?}");
    assert_eq!(refused.streams.get(), 0);
}

#[wasm_bindgen_test]
async fn the_place_of_a_stream_is_freed_once_its_opening_is_dropped() {
    let transport = transport("/");
    let room_id = room_id();
    {
        let mut opening = pin!(transport.events(&room_id, "token"));
        assert!(futures::poll!(&mut opening).is_pending());
        assert_eq!(transport.streams.get(), 1);
    }
    assert_eq!(transport.streams.get(), 0);
}

/// The blocks of an open stream of `transport` over `body`, a response made in the Worker, and the
/// signal of its request.
fn open(transport: &FetchTransport, body: &Response) -> (EventBlocks, web_sys::AbortSignal) {
    let controller = AbortController::new().unwrap();
    let signal = controller.signal();
    let stream = Open {
        reader: reader(&body.body().unwrap()),
        rest: None,
        url: "the stream of the test".to_string(),
        _aborting: Aborting(controller, Vec::new()),
        _slot: Slot::take(&transport.streams),
    };
    (blocks(stream), signal)
}

fn bytes_response(body: &[u8]) -> Response {
    Response::new_with_opt_buffer_source(Some(&Uint8Array::from(body))).unwrap()
}

/// A response whose body never brings anything, nor ends.
fn silent_response(init: &ResponseInit) -> Response {
    let body = ReadableStream::new().unwrap();
    Response::new_with_opt_readable_stream_and_init(Some(&body), init).unwrap()
}

#[wasm_bindgen_test]
async fn the_place_of_a_stream_is_freed_once_it_ends_and_once_its_blocks_are_dropped() {
    let transport = transport("/");
    let (mut blocks, signal) = open(&transport, &bytes_response(b"data: x\n\n"));
    assert_eq!(transport.streams.get(), 1);
    let block = blocks.next().await.unwrap().unwrap();
    assert_eq!(&block[..], b"data: x\n\n");
    assert!(blocks.next().await.is_none());
    assert_eq!(transport.streams.get(), 0);
    assert!(
        signal.aborted(),
        "the request of a stream that ended is aborted"
    );
    drop(blocks);

    let (mut blocks, signal) = open(&transport, &silent_response(&ResponseInit::new()));
    assert!(futures::poll!(blocks.next()).is_pending());
    assert_eq!(transport.streams.get(), 1);
    assert!(!signal.aborted());
    drop(blocks);
    assert_eq!(transport.streams.get(), 0);
    assert!(
        signal.aborted(),
        "the request of a stream dropped is aborted"
    );
}

#[wasm_bindgen_test]
async fn a_large_chunk_of_the_browser_comes_in_blocks_of_at_most_64_kib() {
    let transport = transport("/");
    let body: Vec<u8> = (0..200_000u32).map(|at| (at % 251) as u8).collect();
    let (blocks, _signal) = open(&transport, &bytes_response(&body));
    let blocks: Vec<Bytes> = blocks.map(Result::unwrap).collect().await;
    assert!(blocks.len() >= 4, "{} blocks", blocks.len());
    assert!(blocks.iter().all(|block| block.len() <= MAX_BLOCK as usize));
    assert_eq!(blocks.concat(), body);
}

/// A response of `len` bytes made in the Worker, with a `Content-Length` of `announced` if it has
/// one.
fn response_of(len: usize, announced: Option<usize>) -> Response {
    let init = ResponseInit::new();
    let headers = Headers::new().unwrap();
    if let Some(announced) = announced {
        headers
            .set("content-length", &announced.to_string())
            .unwrap();
    }
    init.set_headers(&headers);
    let body = Uint8Array::new_with_length(len as u32);
    Response::new_with_opt_buffer_source_and_init(Some(&body), &init).unwrap()
}

#[wasm_bindgen_test]
async fn a_response_is_read_up_to_the_largest_frame() {
    let transport = transport("/");
    for announced in [None, Some(MAX_FRAME_SIZE)] {
        let response = response_of(MAX_FRAME_SIZE, announced);
        let read = transport.read_frame(&response, "a frame").await;
        assert_eq!(read.map(|read| read.len()), Ok(MAX_FRAME_SIZE));
    }
    let response = response_of(MAX_FRAME_SIZE + 1, None);
    let read = transport.read_frame(&response, "longer").await;
    assert!(
        read.is_err(),
        "a body longer than a frame gave {:?}",
        read.map(|r| r.len())
    );
}

#[wasm_bindgen_test]
async fn a_response_that_announces_more_than_a_frame_fails_without_being_read() {
    // Its body never comes: the idle timeout would cut it after a minute.
    let transport = transport("/");
    let init = ResponseInit::new();
    let headers = Headers::new().unwrap();
    let announced = (MAX_FRAME_SIZE + 1).to_string();
    headers.set("content-length", &announced).unwrap();
    init.set_headers(&headers);
    let started = rt::now();
    let read = transport
        .read_frame(&silent_response(&init), "announced")
        .await;
    assert!(read.is_err());
    assert!(rt::now().saturating_duration_since(started) < Duration::from_secs(1));
}

#[wasm_bindgen_test]
async fn a_response_silent_for_the_idle_timeout_is_cut() {
    let idle = Duration::from_millis(300);
    let mut config = FetchTransportConfig::new("/");
    config.idle_timeout = idle;
    let transport = FetchTransport::new(config).unwrap();
    let started = rt::now();
    let response = silent_response(&ResponseInit::new());
    let read = transport.read_frame(&response, "silent").await;
    let took = rt::now().saturating_duration_since(started);
    assert!(read.is_err_and(|err| err.0.contains("did not advance")));
    // Not before the timeout, and not as late as twice it.
    assert!(took >= idle && took < 2 * idle, "{took:?}");
}
