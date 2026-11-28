//! The runtime of the client in WebAssembly: the browser's, from its global scope (that of the
//! Worker, or of the page), on the thread of its event loop. The tasks are those of the event loop
//! (`wasm_bindgen_futures::spawn_local`), and the work of the CPU runs in place, since there are no
//! threads; the timers are `setTimeout`s, the clock is `performance.now()`, the randomness
//! `crypto.getRandomValues` (through `getrandom`, as in the storage) and the wall clock
//! `Date.now()`.

use super::Elapsed;
use futures::future::{AbortHandle, Abortable, Either};
use std::cell::{Cell, RefCell};
use std::fmt;
use std::future::Future;
use std::ops::Add;
use std::pin::{pin, Pin};
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use tokio::sync::oneshot;
use wasm_bindgen::prelude::*;
use wasm_bindgen::JsCast;

#[wasm_bindgen]
extern "C" {
    /// The `performance` of the global scope.
    #[wasm_bindgen(thread_local_v2, js_name = performance)]
    static PERFORMANCE: web_sys::Performance;

    /// `setTimeout` of the global scope: `handler` is called once `timeout` milliseconds went by.
    #[wasm_bindgen(js_name = setTimeout)]
    fn set_timeout(handler: &js_sys::Function, timeout: i32) -> JsValue;

    /// `clearTimeout` of the global scope: the handler of the timer `id` is not called.
    #[wasm_bindgen(js_name = clearTimeout)]
    fn clear_timeout(id: &JsValue);
}

/// The monotonic instant of the timers of the client: the time since the time origin of the
/// global scope, as `performance.now()` gives it. [`now`] gives the current one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct Instant(Duration);

impl Instant {
    /// The instant `duration` after this one, or `None` if it does not fit in the clock.
    pub(crate) fn checked_add(self, duration: Duration) -> Option<Self> {
        self.0.checked_add(duration).map(Self)
    }

    /// How long after `earlier` this instant is, or zero if it is not after it.
    pub(crate) fn saturating_duration_since(self, earlier: Self) -> Duration {
        self.0.saturating_sub(earlier.0)
    }
}

impl Add<Duration> for Instant {
    type Output = Self;

    /// The instant `duration` after this one. Panics if it does not fit in the clock, as the
    /// instant of Tokio does.
    #[track_caller]
    fn add(self, duration: Duration) -> Self {
        let added = self.checked_add(duration);
        added.expect("overflow when adding duration to instant")
    }
}

/// What a task, what it gives and the work of [`spawn_blocking`] need to be spawned: in
/// WebAssembly, nothing, since everything runs on the thread of the event loop.
pub(crate) trait MaybeSend {}

impl<T> MaybeSend for T {}

/// A task of the event loop, which runs until its end whether or not anything waits for it:
/// dropping its handle lets it go on. Awaiting it gives what the task gave, or an error once it
/// was cut.
#[derive(Debug)]
pub(crate) struct Task<T> {
    /// What the task gave: nothing, once it was cut.
    output: oneshot::Receiver<T>,
    cut: AbortHandle,
    /// Whether the task ended, once what it ran with was dropped.
    ended: Rc<Cell<bool>>,
}

impl<T> Task<T> {
    /// Cuts the task at its next `.await`, where what it holds is dropped: awaiting it then gives
    /// an error, unless it had already ended. The work of [`spawn_blocking`] ended when it was
    /// spawned.
    pub(crate) fn abort(&self) {
        self.cut.abort();
    }

    /// Whether the task ended: it returned or was cut.
    pub(crate) fn is_finished(&self) -> bool {
        self.ended.get()
    }
}

impl<T> Future for Task<T> {
    type Output = Result<T, TaskError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.output).poll(cx).map_err(|_| TaskError)
    }
}

/// Why a task gave nothing: it was cut. In WebAssembly a panic is a trap that leaves the instance
/// unusable, so no task gives this because it panicked.
#[derive(Debug)]
pub(crate) struct TaskError;

impl fmt::Display for TaskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The words of the error of Tokio for a task that was cut.
        f.write_str("task was cancelled")
    }
}

/// Runs `future` in a task of its own, on the event loop of the browser.
pub(crate) fn spawn<F>(future: F) -> Task<F::Output>
where
    F: Future + MaybeSend + 'static,
    F::Output: MaybeSend + 'static,
{
    let (given, output) = oneshot::channel();
    let (cut, registration) = AbortHandle::new_pair();
    let ended = Rc::new(Cell::new(false));
    let ending = Ending(Rc::clone(&ended));
    wasm_bindgen_futures::spawn_local(async move {
        // Dropped last, once what the task holds was dropped, however it ends.
        let _ending = ending;
        // Dropped once this statement ends: a task that was cut drops what it holds there.
        let output = Abortable::new(future, registration).await;
        if let Ok(output) = output {
            // The receiver is gone if nobody waits any more: the task ran to its end all the same.
            drop(given.send(output));
        }
    });
    Task { output, cut, ended }
}

/// Marks its task ended once dropped: when the task returned or was cut, and also if the event
/// loop dropped it before its end.
struct Ending(Rc<Cell<bool>>);

impl Drop for Ending {
    fn drop(&mut self) {
        self.0.set(true);
    }
}

/// Runs `work`, work of the CPU, in place: WebAssembly has no threads, so it holds the event loop
/// while it runs. The task it gives has ended.
pub(crate) fn spawn_blocking<F, T>(work: F) -> Task<T>
where
    F: FnOnce() -> T + MaybeSend + 'static,
    T: MaybeSend + 'static,
{
    let (given, output) = oneshot::channel();
    drop(given.send(work()));
    let (cut, _) = AbortHandle::new_pair();
    let ended = Rc::new(Cell::new(true));
    Task { output, cut, ended }
}

/// The current instant. `performance.now()` is never negative, and a clock past what an instant
/// holds stays at its end.
pub(crate) fn now() -> Instant {
    let millis = PERFORMANCE.with(web_sys::Performance::now);
    let since = Duration::try_from_secs_f64(millis.max(0.0) / 1000.0);
    Instant(since.unwrap_or(Duration::MAX))
}

/// What sleeps for `duration`, counted from the call. A `duration` whose end does not fit in the
/// clock never ends.
pub(crate) fn sleep(duration: Duration) -> impl Future<Output = ()> {
    Sleep::until(now().checked_add(duration))
}

/// What sleeps until `deadline`: it never wakes before it.
pub(crate) fn sleep_until(deadline: Instant) -> impl Future<Output = ()> {
    Sleep::until(Some(deadline))
}

/// What `future` gives, or [`Elapsed`] once `duration`, counted from the call, went by before it:
/// `future` is dropped there. A `duration` whose end does not fit in the clock never comes.
pub(crate) fn timeout<F: Future>(
    duration: Duration,
    future: F,
) -> impl Future<Output = Result<F::Output, Elapsed>> {
    within(Sleep::until(now().checked_add(duration)), future)
}

/// What `future` gives, or [`Elapsed`] once `deadline` came before it: `future` is dropped there.
pub(crate) fn timeout_at<F: Future>(
    deadline: Instant,
    future: F,
) -> impl Future<Output = Result<F::Output, Elapsed>> {
    within(Sleep::until(Some(deadline)), future)
}

/// What `future` gives, or [`Elapsed`] once `deadline` ended before it. The future is polled
/// first, as Tokio does.
async fn within<F: Future>(deadline: Sleep, future: F) -> Result<F::Output, Elapsed> {
    match futures::future::select(pin!(future), deadline).await {
        Either::Left((output, _)) => Ok(output),
        Either::Right(_) => Err(Elapsed),
    }
}

/// A random version 4 UUID, as a number, from `crypto.getRandomValues`: the `MutationId` of a
/// write, the id of a device and the jitter of a backoff. Panics if the global scope has no
/// randomness, which a browser always has, as `Uuid::new_v4` does in native if the system has none.
pub(crate) fn random_uuid() -> u128 {
    let mut bytes = [0; 16];
    let filled = getrandom::fill(&mut bytes);
    filled.expect("crypto.getRandomValues gives no randomness");
    // The version (4) and the variant (RFC 4122) of a UUID, as `Uuid::new_v4` sets them.
    u128::from_ne_bytes(bytes) & 0xFFFF_FFFF_FFFF_4FFF_BFFF_FFFF_FFFF_FFFF
        | 0x4000_8000_0000_0000_0000
}

/// The wall clock, in milliseconds since the Unix epoch (`Date.now()`): 0 before it.
pub(crate) fn wall_millis() -> u64 {
    // `Date.now()` is a whole number of milliseconds, of at most 8.64e15 either way, and the
    // conversion saturates: a negative one is 0.
    js_sys::Date::now() as u64
}

/// The future of [`sleep`] and [`sleep_until`]: until its deadline, if it has one, a timer of
/// the global scope while it is pending, set again if it fired before the deadline. Without a
/// deadline it never ends, and sets no timer.
struct Sleep {
    deadline: Option<Instant>,
    timer: Option<Timer>,
}

impl Sleep {
    fn until(deadline: Option<Instant>) -> Self {
        Self {
            deadline,
            timer: None,
        }
    }
}

impl Future for Sleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let Some(deadline) = self.deadline else {
            return Poll::Pending;
        };
        let left = deadline.saturating_duration_since(now());
        if left.is_zero() {
            self.timer = None;
            return Poll::Ready(());
        }
        match &self.timer {
            Some(timer) if !timer.fired() => timer.wakes(cx.waker()),
            // None yet, or one that fired before the deadline: a browser rounds its clock and may
            // fire a timer early by a fraction of a millisecond, and one longer than the longest
            // `setTimeout` fires at that one. It sleeps again until the deadline.
            _ => self.timer = Some(Timer::set(left, cx.waker())),
        }
        Poll::Pending
    }
}

/// A `setTimeout` of the global scope that wakes a task once it fires. Dropping it clears it,
/// and then drops its handler: the browser never calls a handler that is gone, and nothing of it
/// is left.
struct Timer {
    id: JsValue,
    alarm: Rc<Alarm>,
    _handler: Closure<dyn FnMut()>,
}

/// What a [`Timer`] shares with its handler.
struct Alarm {
    fired: Cell<bool>,
    /// The waker of the task that waits for it, until it fires.
    waker: RefCell<Option<Waker>>,
}

impl Timer {
    /// A timer that fires once `left` went by, rounded up to a whole millisecond so that it does
    /// not fire before it, and that wakes `waker` then.
    fn set(left: Duration, waker: &Waker) -> Self {
        let alarm = Rc::new(Alarm {
            fired: Cell::new(false),
            waker: RefCell::new(Some(waker.clone())),
        });
        let ringing = Rc::clone(&alarm);
        let handler = Closure::<dyn FnMut()>::new(move || {
            ringing.fired.set(true);
            if let Some(waker) = ringing.waker.take() {
                waker.wake();
            }
        });
        let id = set_timeout(handler.as_ref().unchecked_ref(), millis(left));
        Self {
            id,
            alarm,
            _handler: handler,
        }
    }

    fn fired(&self) -> bool {
        self.alarm.fired.get()
    }

    /// Wakes `waker` once it fires, instead of the waker before.
    fn wakes(&self, waker: &Waker) {
        *self.alarm.waker.borrow_mut() = Some(waker.clone());
    }
}

impl Drop for Timer {
    fn drop(&mut self) {
        clear_timeout(&self.id);
    }
}

/// The milliseconds of a `setTimeout` that fires once `left` went by: rounded up, and at most
/// `i32::MAX` (about 24.8 days), the longest a browser waits, since it takes a longer one for 0.
fn millis(left: Duration) -> i32 {
    let millis = left.as_nanos().div_ceil(1_000_000);
    i32::try_from(millis).unwrap_or(i32::MAX)
}

#[cfg(test)]
#[path = "tests/browser.rs"]
mod tests;
