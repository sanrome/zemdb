//! The runtime of the client: its tasks, its timers, its clock, its randomness and its wall clock,
//! which nothing else in the client takes from Tokio, from the browser or from the system. In
//! native they are Tokio's and the system's: the paused clock of a test on Tokio controls every
//! timer of the client. In WebAssembly they are the browser's (`browser`), with the same API.
//!
//! Only this module calls what panics or does not run in WebAssembly, where Tokio has no runtime
//! and `std::time` has no clock: elsewhere, the lint `clippy::disallowed_methods`, with the
//! `clippy.toml` of the crate, refuses it, in native too, outside the unit tests of the crate.
#![allow(clippy::disallowed_methods)]

#[cfg(target_arch = "wasm32")]
mod browser;

#[cfg(target_arch = "wasm32")]
pub(crate) use browser::{
    now, random_uuid, sleep, sleep_until, spawn, spawn_blocking, timeout, timeout_at, wall_millis,
    Instant, MaybeSend, Task,
};
#[cfg(not(target_arch = "wasm32"))]
use futures::future::FutureExt;
#[cfg(not(target_arch = "wasm32"))]
use std::fmt;
#[cfg(not(target_arch = "wasm32"))]
use std::future::Future;
#[cfg(not(target_arch = "wasm32"))]
use std::pin::Pin;
#[cfg(not(target_arch = "wasm32"))]
use std::task::{Context, Poll};
#[cfg(not(target_arch = "wasm32"))]
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// `Send + Sync`, except in WebAssembly, where the objects of JavaScript are neither and the
/// client runs on the thread of its Worker: the bounds of what the platform or the application
/// gives the client ([`TransportClient`](crate::TransportClient),
/// [`TokenProvider`](crate::TokenProvider), [`MetadataStore`](crate::MetadataStore) and the
/// [`Platform`](crate::dispatch::Platform) of a dispatcher).
#[cfg(not(target_arch = "wasm32"))]
pub trait ClientConcurrencyBounds: Send + Sync {}
#[cfg(not(target_arch = "wasm32"))]
impl<T: Send + Sync> ClientConcurrencyBounds for T {}

/// `Send + Sync`, except in WebAssembly, where the objects of JavaScript are neither and the
/// client runs on the thread of its Worker: the bounds of what the platform or the application
/// gives the client ([`TransportClient`](crate::TransportClient),
/// [`TokenProvider`](crate::TokenProvider), [`MetadataStore`](crate::MetadataStore) and the
/// [`Platform`](crate::dispatch::Platform) of a dispatcher).
#[cfg(target_arch = "wasm32")]
pub trait ClientConcurrencyBounds {}
#[cfg(target_arch = "wasm32")]
impl<T> ClientConcurrencyBounds for T {}

/// A boxed stream that a task can hold: `Send` in native, and nothing in WebAssembly.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) type BoxStream<'a, T> = futures::stream::BoxStream<'a, T>;
/// A boxed stream that a task can hold: `Send` in native, and nothing in WebAssembly.
#[cfg(target_arch = "wasm32")]
pub(crate) type BoxStream<'a, T> = futures::stream::LocalBoxStream<'a, T>;

/// `stream`, boxed.
pub(crate) fn boxed<'a, S>(stream: S) -> BoxStream<'a, S::Item>
where
    S: futures::Stream + MaybeSend + 'a,
{
    Box::pin(stream)
}

/// Gives way once to the other tasks of the runtime: those that were ready run before the caller
/// goes on, also on one thread.
pub(crate) async fn yield_now() {
    let mut yielded = false;
    std::future::poll_fn(|context| {
        if std::mem::replace(&mut yielded, true) {
            return std::task::Poll::Ready(());
        }
        context.waker().wake_by_ref();
        std::task::Poll::Pending
    })
    .await;
}

/// The monotonic instant of the timers of the client: Tokio's, which the paused clock of a test
/// controls. [`now`] gives the current one.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) use tokio::time::Instant;

/// What a task, what it gives and the work of [`spawn_blocking`] need to be spawned: in native,
/// `Send`, since the runtime may move a task between its threads.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) trait MaybeSend: Send {}

#[cfg(not(target_arch = "wasm32"))]
impl<T: Send> MaybeSend for T {}

/// A task of the runtime, which runs until its end whether or not anything waits for it: dropping
/// its handle lets it go on. Awaiting it gives what the task gave, or an error once it panicked or
/// was cut.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Debug)]
pub(crate) struct Task<T>(tokio::task::JoinHandle<T>);

#[cfg(not(target_arch = "wasm32"))]
impl<T> Task<T> {
    /// Cuts the task at its next `.await`, where what it holds is dropped: awaiting it then gives
    /// an error, unless it had already ended. The work of [`spawn_blocking`] is not cut once it
    /// started.
    pub(crate) fn abort(&self) {
        self.0.abort();
    }

    /// Whether the task ended: it returned, panicked or was cut.
    pub(crate) fn is_finished(&self) -> bool {
        self.0.is_finished()
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl<T> Future for Task<T> {
    type Output = Result<T, TaskError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx).map_err(TaskError)
    }
}

/// Why a task gave nothing: it panicked or was cut.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Debug)]
pub(crate) struct TaskError(tokio::task::JoinError);

#[cfg(not(target_arch = "wasm32"))]
impl fmt::Display for TaskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

/// Runs `future` in a task of its own, on the Tokio runtime it is called in.
#[cfg(not(target_arch = "wasm32"))]
#[track_caller]
pub(crate) fn spawn<F>(future: F) -> Task<F::Output>
where
    F: Future + MaybeSend + 'static,
    F::Output: MaybeSend + 'static,
{
    Task(tokio::spawn(future))
}

/// Runs `work`, work of the CPU that would stall the runtime, in a task of its own on the
/// blocking pool of Tokio.
#[cfg(not(target_arch = "wasm32"))]
#[track_caller]
pub(crate) fn spawn_blocking<F, T>(work: F) -> Task<T>
where
    F: FnOnce() -> T + MaybeSend + 'static,
    T: MaybeSend + 'static,
{
    Task(tokio::task::spawn_blocking(work))
}

/// The current instant.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn now() -> Instant {
    Instant::now()
}

/// What sleeps for `duration`, counted from the call. A `duration` whose end does not fit in the
/// clock never ends, as in Tokio, which puts it about thirty years ahead.
#[cfg(not(target_arch = "wasm32"))]
#[track_caller]
pub(crate) fn sleep(duration: Duration) -> impl Future<Output = ()> {
    tokio::time::sleep(duration)
}

/// What sleeps until `deadline`: it never wakes before it.
#[cfg(not(target_arch = "wasm32"))]
#[track_caller]
pub(crate) fn sleep_until(deadline: Instant) -> impl Future<Output = ()> {
    tokio::time::sleep_until(deadline)
}

/// A deadline that came before its future ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Elapsed;

/// What `future` gives, or [`Elapsed`] once `duration`, counted from the call, went by before it:
/// `future` is dropped there. A `duration` whose end does not fit in the clock never comes, as in
/// Tokio, which puts it about thirty years ahead.
#[cfg(not(target_arch = "wasm32"))]
#[track_caller]
pub(crate) fn timeout<F: Future>(
    duration: Duration,
    future: F,
) -> impl Future<Output = Result<F::Output, Elapsed>> {
    tokio::time::timeout(duration, future).map(|output| output.map_err(|_| Elapsed))
}

/// What `future` gives, or [`Elapsed`] once `deadline` came before it: `future` is dropped there.
#[cfg(not(target_arch = "wasm32"))]
#[track_caller]
pub(crate) fn timeout_at<F: Future>(
    deadline: Instant,
    future: F,
) -> impl Future<Output = Result<F::Output, Elapsed>> {
    tokio::time::timeout_at(deadline, future).map(|output| output.map_err(|_| Elapsed))
}

/// A random version 4 UUID, as a number, from the randomness of the system: the `MutationId` of a
/// write, the id of a device and the jitter of a backoff.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn random_uuid() -> u128 {
    uuid::Uuid::new_v4().as_u128()
}

/// The wall clock, in milliseconds since the Unix epoch: 0 before it, and `u64::MAX` past what
/// fits.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn wall_millis() -> u64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    let millis = since.map_or(0, |since| since.as_millis());
    u64::try_from(millis).unwrap_or(u64::MAX)
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "tests/rt.rs"]
mod tests;
