//! The unit tests of the runtime of the client in WebAssembly, in a dedicated Worker of a browser
//! with `wasm-bindgen-test`: what the steps of the browser harness do not reach. The tasks, cut or
//! dropped; the timers, which sleep again when they fire early, wake soon after their deadline,
//! wait at most the longest `setTimeout`, and are cleared with their handlers once dropped; a
//! timeout, which polls its future first; a deadline that does not fit in the clock; and the
//! clock, the randomness and the wall clock of the browser.

use super::*;
use futures::task::noop_waker_ref;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use wasm_bindgen_test::{wasm_bindgen_test, wasm_bindgen_test_configure};

wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[wasm_bindgen]
extern "C" {
    /// `addEventListener` of the global scope.
    #[wasm_bindgen(js_name = addEventListener)]
    fn add_event_listener(kind: &str, listener: &js_sys::Function);

    /// `removeEventListener` of the global scope.
    #[wasm_bindgen(js_name = removeEventListener)]
    fn remove_event_listener(kind: &str, listener: &js_sys::Function);
}

/// Marks its flag once it is dropped.
struct Dropped(Arc<AtomicBool>);

impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// The messages of the errors that reach the global scope uncaught while it lives, such as the
/// one that a handler of a timer throws if the browser calls it once it was dropped.
struct Uncaught {
    seen: Rc<RefCell<Vec<String>>>,
    listener: Closure<dyn FnMut(JsValue)>,
}

impl Uncaught {
    fn listen() -> Self {
        let seen = Rc::new(RefCell::new(Vec::new()));
        let into = Rc::clone(&seen);
        let listener = Closure::<dyn FnMut(JsValue)>::new(move |event: JsValue| {
            let message = js_sys::Reflect::get(&event, &JsValue::from_str("message"));
            let message = message.ok().and_then(|message| message.as_string());
            into.borrow_mut().push(message.unwrap_or_default());
        });
        add_event_listener("error", listener.as_ref().unchecked_ref());
        Self { seen, listener }
    }

    fn seen(&self) -> Vec<String> {
        self.seen.borrow().clone()
    }
}

impl Drop for Uncaught {
    fn drop(&mut self) {
        remove_event_listener("error", self.listener.as_ref().unchecked_ref());
    }
}

/// Lets the other tasks run once.
async fn yield_once() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            return Poll::Ready(());
        }
        yielded = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

#[wasm_bindgen_test]
async fn a_task_runs_until_its_end_after_its_handle_is_dropped() {
    let (go, wait) = oneshot::channel::<()>();
    let (done, ended) = oneshot::channel();
    let task = spawn(async move {
        let _ = wait.await;
        // Past an `.await` that comes after its handle was dropped.
        yield_once().await;
        let _ = done.send(7);
    });
    drop(task);
    go.send(()).unwrap();
    assert_eq!(ended.await, Ok(7));
}

#[wasm_bindgen_test]
async fn cutting_a_task_stops_it_at_its_next_await_and_drops_what_it_holds() {
    let (dropped, after) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let (started, running) = oneshot::channel();
    let (go, wait) = oneshot::channel::<()>();
    let task = spawn({
        let (held, after) = (Dropped(Arc::clone(&dropped)), Arc::clone(&after));
        async move {
            let _held = held;
            let _ = started.send(());
            let _ = wait.await;
            after.store(true, Ordering::SeqCst);
        }
    });
    running.await.unwrap();
    assert!(!task.is_finished());
    task.abort();
    // It ends once the event loop runs it again, not in the call.
    assert!(!task.is_finished());
    // What would wake it, once it was cut.
    let _ = go.send(());
    let mut task = task;
    let cut = (&mut task).await.unwrap_err();
    // What the worker shows of a task that failed: the words of the error of Tokio.
    assert_eq!(cut.to_string(), "task was cancelled");
    assert!(task.is_finished());
    assert!(dropped.load(Ordering::SeqCst));
    assert!(!after.load(Ordering::SeqCst));
}

#[wasm_bindgen_test]
async fn a_task_is_finished_once_it_ended_and_gives_what_it_gave_also_once_cut() {
    let (go, wait) = oneshot::channel::<()>();
    let task = spawn(async {
        let _ = wait.await;
        7
    });
    for _ in 0..10 {
        yield_once().await;
    }
    assert!(!task.is_finished(), "a task that waits did not end");
    go.send(()).unwrap();
    for _ in 0..100 {
        if task.is_finished() {
            break;
        }
        yield_once().await;
    }
    assert!(task.is_finished());
    task.abort();
    assert_eq!(task.await.unwrap(), 7);
}

#[wasm_bindgen_test]
async fn the_work_of_the_cpu_runs_in_place() {
    let worked = Rc::new(Cell::new(false));
    let working = Rc::clone(&worked);
    let work = spawn_blocking(move || {
        working.set(true);
        7
    });
    assert!(worked.get(), "the work did not run in the call");
    assert!(work.is_finished());
    assert_eq!(work.await.unwrap(), 7);
}

#[wasm_bindgen_test]
async fn a_sleep_until_wakes_at_its_deadline_and_never_before() {
    let deadline = now() + Duration::from_millis(30);
    sleep_until(deadline).await;
    assert!(now() >= deadline);
    let start = now();
    sleep(Duration::from_millis(30)).await;
    assert!(now().saturating_duration_since(start) >= Duration::from_millis(30));
}

#[wasm_bindgen_test]
async fn a_sleep_wakes_soon_after_its_deadline() {
    // A margin wide enough for a busy machine, and narrow enough that a timer half late misses it.
    let late = Duration::from_millis(100);
    let deadline = now() + Duration::from_millis(300);
    sleep_until(deadline).await;
    let woke = now().saturating_duration_since(deadline);
    assert!(woke < late, "it woke {woke:?} after its deadline");
    let start = now();
    let ended = timeout(Duration::from_millis(300), std::future::pending::<()>()).await;
    assert_eq!(ended, Err(Elapsed));
    let took = now().saturating_duration_since(start);
    let expected = Duration::from_millis(300)..Duration::from_millis(300) + late;
    assert!(
        expected.contains(&took),
        "a timeout of 300 ms took {took:?}"
    );
}

#[wasm_bindgen_test]
async fn a_timeout_polls_its_future_before_its_deadline() {
    // Its deadline came already, and its future is ready: it gives what its future gives, as the
    // timeout of Tokio does.
    assert_eq!(timeout_at(now(), async { 7 }).await, Ok(7));
    assert_eq!(timeout(Duration::ZERO, async { 7 }).await, Ok(7));
    let late = timeout(Duration::ZERO, std::future::pending::<()>()).await;
    assert_eq!(late, Err(Elapsed));
}

#[wasm_bindgen_test]
async fn a_timer_that_fires_before_the_deadline_sleeps_again_until_it() {
    let deadline = now() + Duration::from_millis(60);
    // As a browser that fires a timer early: one of 1 ms, for a deadline 60 ms ahead.
    let mut asleep = Sleep::until(Some(deadline));
    asleep.timer = Some(Timer::set(Duration::from_millis(1), noop_waker_ref()));
    let early = Rc::clone(&asleep.timer.as_ref().unwrap().alarm);
    (&mut asleep).await;
    assert!(early.fired.get(), "the early timer did not fire");
    assert!(now() >= deadline);
    assert!(asleep.timer.is_none());
}

#[wasm_bindgen_test]
async fn a_timer_waits_at_most_the_longest_set_timeout() {
    assert_eq!(millis(Duration::from_nanos(1)), 1);
    assert_eq!(millis(Duration::from_micros(1500)), 2);
    assert_eq!(millis(Duration::from_millis(i32::MAX as u64)), i32::MAX);
    assert_eq!(millis(Duration::from_millis(i32::MAX as u64 + 1)), i32::MAX);
    assert_eq!(millis(Duration::from_secs(30 * 86_400)), i32::MAX);
    assert_eq!(millis(Duration::MAX), i32::MAX);
    // A longer one would fire at once: thirty days later it still sleeps.
    let mut asleep = Sleep::until(Some(now() + Duration::from_secs(30 * 86_400)));
    assert!(futures::poll!(&mut asleep).is_pending());
    sleep(Duration::from_millis(50)).await;
    assert!(!asleep.timer.as_ref().unwrap().fired());
    assert!(futures::poll!(&mut asleep).is_pending());
}

#[wasm_bindgen_test]
async fn a_duration_whose_end_does_not_fit_in_the_clock_never_comes() {
    let mut asleep = Sleep::until(now().checked_add(Duration::MAX));
    assert!(asleep.deadline.is_none());
    assert!(futures::poll!(&mut asleep).is_pending());
    assert!(
        asleep.timer.is_none(),
        "a sleep without a deadline set a timer"
    );
    let mut late = std::pin::pin!(timeout(Duration::MAX, std::future::pending::<()>()));
    assert!(futures::poll!(&mut late).is_pending());
    sleep(Duration::from_millis(50)).await;
    assert!(futures::poll!(&mut asleep).is_pending());
    assert!(futures::poll!(&mut late).is_pending());
    assert_eq!(timeout(Duration::MAX, async { 7 }).await, Ok(7));
    assert_eq!(
        Instant(Duration::MAX).checked_add(Duration::from_nanos(1)),
        None
    );
}

#[wasm_bindgen_test]
async fn a_sleep_and_a_timeout_count_from_their_call() {
    let asleep = sleep(Duration::from_millis(100));
    let late = timeout(Duration::from_millis(100), std::future::pending::<()>());
    sleep(Duration::from_millis(300)).await;
    // Their deadlines went by before their first poll: they end in it.
    assert!(futures::poll!(std::pin::pin!(asleep)).is_ready());
    let late = futures::poll!(std::pin::pin!(late));
    assert_eq!(late, Poll::Ready(Err(Elapsed)));
}

#[wasm_bindgen_test]
async fn a_deadline_gives_the_future_that_ends_before_it_and_cuts_the_one_that_does_not() {
    let ends = timeout_at(now() + Duration::from_secs(5), async {
        sleep(Duration::from_millis(10)).await;
        7
    });
    assert_eq!(ends.await, Ok(7));

    let deadline = now() + Duration::from_millis(50);
    let dropped = Arc::new(AtomicBool::new(false));
    let held = Dropped(Arc::clone(&dropped));
    let late = timeout_at(deadline, async move {
        let _held = held;
        sleep(Duration::from_secs(10)).await;
    });
    assert_eq!(late.await, Err(Elapsed));
    assert!(now() >= deadline);
    assert!(dropped.load(Ordering::SeqCst));
}

#[wasm_bindgen_test]
async fn dropping_a_sleep_clears_its_timer_and_drops_its_handler() {
    let uncaught = Uncaught::listen();
    let mut asleep = Sleep::until(Some(now() + Duration::from_millis(20)));
    assert!(futures::poll!(&mut asleep).is_pending());
    let alarm = Rc::clone(&asleep.timer.as_ref().unwrap().alarm);
    assert_eq!(
        Rc::strong_count(&alarm),
        3,
        "the sleep, its handler and the test"
    );
    drop(asleep);
    // Its handler went with it.
    assert_eq!(Rc::strong_count(&alarm), 1);
    sleep(Duration::from_millis(100)).await;
    // A timer that was not cleared would call the handler that is gone, which throws.
    assert_eq!(uncaught.seen(), Vec::<String>::new());
    assert!(!alarm.fired.get());
}

#[wasm_bindgen_test]
fn the_instant_is_that_of_performance_now() {
    let before = PERFORMANCE.with(web_sys::Performance::now);
    let instant = now();
    let after = PERFORMANCE.with(web_sys::Performance::now);
    let millis = instant.0.as_secs_f64() * 1000.0;
    assert!(
        before <= millis + 0.001 && millis <= after + 0.001,
        "{before} {millis} {after}"
    );
    let later = instant + Duration::from_secs(1);
    assert_eq!(
        later.saturating_duration_since(instant),
        Duration::from_secs(1)
    );
    assert_eq!(instant.saturating_duration_since(later), Duration::ZERO);
    assert!(later > instant);
}

#[wasm_bindgen_test]
fn a_random_uuid_is_of_version_4_and_at_random() {
    let ids: HashSet<u128> = (0..1000).map(|_| random_uuid()).collect();
    assert_eq!(ids.len(), 1000);
    for id in &ids {
        assert_eq!((id >> 76) & 0xF, 4, "the version of {id:032x}");
        assert_eq!((id >> 62) & 0b11, 0b10, "the variant of {id:032x}");
    }
    // Every other bit varies.
    let fixed = 0xF << 76 | 0b11 << 62;
    let ones = ids.iter().fold(0, |seen, id| seen | id);
    let zeros = ids.iter().fold(0, |seen, id| seen | !id);
    assert_eq!((ones | fixed, zeros | fixed), (u128::MAX, u128::MAX));
}

#[wasm_bindgen_test]
fn the_wall_clock_is_date_now() {
    let before = js_sys::Date::now() as u64;
    let wall = wall_millis();
    let after = js_sys::Date::now() as u64;
    assert!(before <= wall && wall <= after, "{before} {wall} {after}");
    assert!(wall > 1_700_000_000_000, "{wall} is not of this century");
}
