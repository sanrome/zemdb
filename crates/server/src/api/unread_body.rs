//! What is left of the body of a request that is answered before it was read.
//!
//! A request can be answered without waiting for its body: refused by its token or its path, or
//! once more of it came than its route takes. In HTTP/1.1 the next request comes after that body, so hyper
//! closes the connection, unless the whole body had already arrived. Two things are missing for
//! a client that keeps its connections, as a reverse proxy does:
//! - to know that the connection closes: it would send there the next request, of anyone, which
//!   would be lost. The answer says `Connection: close`;
//! - to be able to send the body meanwhile: with the connection closed it could fail to write
//!   before it reads the answer. The rest of the body is taken and dropped, up to
//!   [`MAX_UNREAD_BYTES`] and for [`UNREAD_TIMEOUT`].

use axum::body::Bytes;
use axum::extract::Request;
use axum::http::header::{CONNECTION, EXPECT};
use axum::http::{HeaderValue, Response, StatusCode, Version};
use http_body::{Body, Frame, SizeHint};
use hyper::body::Incoming;
use std::future::poll_fn;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;
use zemdb_core::protocol::codec::MAX_FRAME_SIZE;

/// The most that is taken of the body of a request already answered: the largest body that the
/// server reads.
const MAX_UNREAD_BYTES: usize = MAX_FRAME_SIZE;

/// How long the rest of the body of a request already answered may take to arrive.
const UNREAD_TIMEOUT: Duration = Duration::from_secs(5);

/// The body of an HTTP/1.1 request, which leaves what nobody read of it to its [`UnreadBody`]
/// when it is dropped.
pub(crate) struct RequestBody {
    /// `None` only once dropped.
    inner: Option<Incoming>,
    /// Whether someone started to read it, which asks for it a client that waits for that.
    asked: bool,
    /// Whether it was read until its end.
    ended: bool,
    unread: Arc<Mutex<Option<Rest>>>,
}

/// What nobody read of a body, and whether the client was asked for it.
struct Rest {
    body: Incoming,
    asked: bool,
}

/// Where the body of a request leaves what nobody read of it.
pub(crate) struct UnreadBody {
    unread: Arc<Mutex<Option<Rest>>>,
    http1: bool,
    /// Whether the client waits to be asked for the body: answered before, it sends none.
    waits: bool,
}

/// `request` with its body tracked, and where it leaves what nobody reads of it.
pub(crate) fn track_body(request: Request<Incoming>) -> (Request<RequestBody>, UnreadBody) {
    let unread = Arc::new(Mutex::new(None));
    let left = UnreadBody {
        unread: Arc::clone(&unread),
        http1: request.version() < Version::HTTP_2,
        waits: (request.headers().get(EXPECT))
            .is_some_and(|expects| expects.as_bytes().eq_ignore_ascii_case(b"100-continue")),
    };
    let request = request.map(|body| RequestBody {
        inner: Some(body),
        asked: false,
        ended: false,
        unread,
    });
    (request, left)
}

impl UnreadBody {
    /// Prepares `response`, once whoever answered the request dropped its body: if something is
    /// left of it, in HTTP/1.1, the response says that the connection closes, and the rest is
    /// taken in a task of its own. In HTTP/2 the other requests of the connection go on.
    pub(crate) fn close_after<B>(self, response: &mut Response<B>) {
        let mut unread = self.unread.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(rest) = unread.take().filter(|_| self.http1) else {
            return;
        };
        let close = HeaderValue::from_static("close");
        response.headers_mut().insert(CONNECTION, close);
        // One that did not arrive in its time gets no more.
        let late = response.status() == StatusCode::REQUEST_TIMEOUT;
        if (rest.asked || !self.waits) && !late {
            tokio::spawn(tokio::time::timeout(UNREAD_TIMEOUT, take(rest.body)));
        }
    }
}

/// Takes `body` until its end, its error or [`MAX_UNREAD_BYTES`]. Once it is dropped, hyper
/// closes the connection.
async fn take(mut body: Incoming) {
    let mut left = MAX_UNREAD_BYTES;
    while let Some(Ok(frame)) = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
        let len = frame.data_ref().map_or(0, Bytes::len);
        match left.checked_sub(len) {
            Some(rest) => left = rest,
            None => return,
        }
    }
}

impl Body for RequestBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, hyper::Error>>> {
        self.asked = true;
        let Some(inner) = &mut self.inner else {
            return Poll::Ready(None);
        };
        let frame = Pin::new(inner).poll_frame(cx);
        self.ended |= matches!(frame, Poll::Ready(None));
        frame
    }

    fn is_end_stream(&self) -> bool {
        self.inner.as_ref().is_none_or(Body::is_end_stream)
    }

    fn size_hint(&self) -> SizeHint {
        (self.inner.as_ref()).map_or_else(SizeHint::default, Body::size_hint)
    }
}

impl Drop for RequestBody {
    fn drop(&mut self) {
        if self.ended || self.is_end_stream() {
            return;
        }
        let asked = self.asked;
        let rest = self.inner.take().map(|body| Rest { body, asked });
        *self.unread.lock().unwrap_or_else(PoisonError::into_inner) = rest;
    }
}
