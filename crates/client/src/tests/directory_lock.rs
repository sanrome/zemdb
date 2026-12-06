//! The unit tests of the lock of a directory in WebAssembly, the Web Lock of the global scope, in a
//! dedicated Worker of a browser with `wasm-bindgen-test`: what the steps of the browser harness do
//! not reach. Its name, one for every way of writing a directory and another for each directory;
//! a lock that another holds, refused at once, or waited for until the other is dropped; a
//! request that waits, dropped, which leaves the queue and never takes the lock; and one that
//! waits, cut, which leaves the queue too, unless the lock came first; and a lock taken, which is
//! told, and only then.

use super::browser::name;
use super::*;
use crate::dispatch::{Cut, Granted};
use crate::{rt, StoreTaken};
use std::io;
use std::path::Path;
use std::pin::pin;
use std::time::Duration;
use tokio::sync::oneshot::{self, error::TryRecvError};
use wasm_bindgen_test::{wasm_bindgen_test, wasm_bindgen_test_configure};

wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A margin for a moment in which a slow machine stalls.
const LATE: Duration = Duration::from_millis(400);

/// A directory of its own for a test.
fn dir() -> String {
    format!("tests/lock-{:032x}", rt::random_uuid())
}

/// What a request tells once it took its lock, and what tells whether it did: `Ok` once it did,
/// `Empty` before, and `Closed` once the request ended without it.
fn granted() -> (Granted, oneshot::Receiver<()>) {
    let (tell, told) = oneshot::channel();
    (Granted(tell), told)
}

/// The lock of `dir`, waiting for it at most [`LATE`]: once another was released, the browser
/// gives it in a few milliseconds.
async fn lock_soon(dir: &str) -> DirectoryLock {
    let waiting = rt::timeout(LATE, lock(Path::new(dir), true, None, None)).await;
    let (lock, taken_at) = waiting.expect("the lock was not released").unwrap();
    assert!(taken_at.is_some());
    lock
}

#[wasm_bindgen_test]
fn every_way_of_writing_a_directory_gives_its_lock_one_name() {
    let name = |dir: &str| name(Path::new(dir)).unwrap();
    assert_eq!(name("a/b"), "zemdb:a/b");
    for same in ["./a//b/", "a/./b", "a/b/."] {
        assert_eq!(name(same), name("a/b"), "{same}");
    }
    assert_ne!(name("a/b"), name("a/c"));
    assert_ne!(name("a/b"), name("a"));
    assert_ne!(name("a/b"), name("ab"));
    assert_eq!(name(""), "zemdb:");
    for refused in ["/a", "a/../b", "a~1/b", "a\\b"] {
        let refused = super::browser::name(Path::new(refused)).unwrap_err();
        assert_eq!(refused.kind(), io::ErrorKind::InvalidInput);
    }
}

#[wasm_bindgen_test]
async fn a_lock_that_another_holds_is_a_taken_store_at_once() {
    let dir = dir();
    let (held, taken_at) = lock(Path::new(&dir), false, None, None).await.unwrap();
    assert!(taken_at.is_some());
    for same in [dir.clone(), format!("./{dir}//")] {
        let started = rt::now();
        let (granted, mut told) = granted();
        let taken = lock(Path::new(&same), false, None, Some(granted)).await;
        let taken = taken.unwrap_err();
        assert!(StoreTaken::is(&taken), "{taken:?}");
        assert_eq!(told.try_recv(), Err(TryRecvError::Closed));
        assert!(rt::now().saturating_duration_since(started) < LATE);
    }
    // Another directory, inside this one too, has a lock of its own.
    lock(Path::new(&format!("{dir}/inner")), false, None, None)
        .await
        .unwrap();
    drop(held);
    lock_soon(&dir).await;
}

#[wasm_bindgen_test]
async fn a_lock_that_waits_comes_once_the_other_is_released() {
    let dir = dir();
    let (held, _) = lock(Path::new(&dir), false, None, None).await.unwrap();
    let (granted, mut told) = granted();
    let mut waiting = pin!(lock(Path::new(&dir), true, None, Some(granted)));
    let waited = rt::timeout(Duration::from_millis(300), waiting.as_mut()).await;
    assert!(waited.is_err(), "it did not wait");
    assert_eq!(told.try_recv(), Err(TryRecvError::Empty));
    drop(held);
    let came = rt::timeout(LATE, waiting).await.expect("it did not come");
    let (lock, taken_at) = came.unwrap();
    assert!(taken_at.is_some());
    assert_eq!(told.try_recv(), Ok(()));
    drop(lock);
    lock_soon(&dir).await;
}

#[wasm_bindgen_test]
async fn a_request_that_waits_once_dropped_never_takes_the_lock() {
    let dir = dir();
    let (held, _) = lock(Path::new(&dir), false, None, None).await.unwrap();
    let waiting = rt::timeout(
        Duration::from_millis(100),
        lock(Path::new(&dir), true, None, None),
    )
    .await;
    assert!(waiting.is_err(), "it did not wait");
    drop(held);
    // The dropped request does not take the lock, nor holds it once it is released.
    let again = lock_soon(&dir).await;
    drop(again);
    lock_soon(&dir).await;
}

/// How many requests of the lock `name` wait in its queue, as `navigator.locks.query()` says.
async fn pending(name: &str) -> usize {
    use js_sys::{Array, Function, Promise, Reflect};
    use wasm_bindgen::JsCast;
    let navigator = Reflect::get(&js_sys::global(), &"navigator".into()).unwrap();
    let locks = Reflect::get(&navigator, &"locks".into()).unwrap();
    let query: Function = Reflect::get(&locks, &"query".into())
        .unwrap()
        .unchecked_into();
    let snapshot: Promise = query.call0(&locks).unwrap().unchecked_into();
    let snapshot = wasm_bindgen_futures::JsFuture::from(snapshot)
        .await
        .unwrap();
    let waiting: Array = Reflect::get(&snapshot, &"pending".into())
        .unwrap()
        .unchecked_into();
    let of = |request: &wasm_bindgen::JsValue| {
        let named = Reflect::get(request, &"name".into()).unwrap();
        named.as_string().as_deref() == Some(name)
    };
    waiting.iter().filter(of).count()
}

#[wasm_bindgen_test]
async fn a_request_that_waits_once_dropped_leaves_the_queue() {
    let dir = dir();
    let (held, _) = lock(Path::new(&dir), false, None, None).await.unwrap();
    let waiting = rt::timeout(
        Duration::from_millis(100),
        lock(Path::new(&dir), true, None, None),
    )
    .await;
    assert!(waiting.is_err(), "it did not wait");
    rt::sleep(Duration::from_millis(50)).await;
    assert_eq!(pending(&name(Path::new(&dir)).unwrap()).await, 0);
    drop(held);
}

/// A cut for a request, as the shutdown of a dispatcher makes it: dropping what it gives ends it.
fn cut() -> (tokio::sync::oneshot::Sender<()>, Cut) {
    let (end, cut) = tokio::sync::oneshot::channel();
    (end, Cut(cut))
}

#[wasm_bindgen_test]
async fn a_request_that_waits_once_cut_leaves_the_queue_and_is_a_taken_store() {
    let dir = dir();
    let name = name(Path::new(&dir)).unwrap();
    let (held, _) = lock(Path::new(&dir), false, None, None).await.unwrap();
    let (end, cut) = cut();
    let (granted, mut told) = granted();
    let mut waiting = pin!(lock(Path::new(&dir), true, Some(cut), Some(granted)));
    let waited = rt::timeout(Duration::from_millis(100), waiting.as_mut()).await;
    assert!(waited.is_err(), "it did not wait");
    assert_eq!(pending(&name).await, 1);
    let started = rt::now();
    drop(end);
    let came = rt::timeout(LATE, waiting)
        .await
        .expect("the cut did not end it");
    let taken = came.unwrap_err();
    assert!(StoreTaken::is(&taken), "{taken:?}");
    assert!(rt::now().saturating_duration_since(started) < LATE);
    assert_eq!(told.try_recv(), Err(TryRecvError::Closed));
    // Out of the queue once it ends, so nothing of it takes the lock once the other releases it.
    assert_eq!(pending(&name).await, 0);
    drop(held);
    lock_soon(&dir).await;
}

#[wasm_bindgen_test]
async fn a_lock_that_came_before_the_cut_is_taken() {
    let dir = dir();
    let (held, _) = lock(Path::new(&dir), false, None, None).await.unwrap();
    let (end, cut) = cut();
    let (granted, mut told) = granted();
    let mut waiting = Box::pin(lock(Path::new(&dir), true, Some(cut), Some(granted)));
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    drop(held);
    // The browser gives the lock to the request while its future is not polled, and then the
    // cut ends: the lock that came first is taken.
    rt::sleep(Duration::from_millis(200)).await;
    drop(end);
    let (got, taken_at) = waiting.await.unwrap();
    assert!(taken_at.is_some());
    assert_eq!(told.try_recv(), Ok(()));
    drop(got);
    lock_soon(&dir).await;
}
