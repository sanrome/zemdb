//! The unit tests of the metadata in WebAssembly, on the Origin Private File System, in a dedicated
//! Worker of a browser with `wasm-bindgen-test`: what the steps of the browser harness do not
//! reach. The lock of the directory, which a store holds from its open to its close or until it is
//! dropped, which a second open of the same store does not change, and which an open that fails
//! releases; and the wait for the handles of a Worker that ended, which counts from the lock, and
//! in which an error that is not of a taken file is not tried again.

use super::*;
use crate::directory_lock::lock;
use std::pin::pin;
use wasm_bindgen_test::{wasm_bindgen_test, wasm_bindgen_test_configure};
use zemdb_storage::files::OpfsFiles;

wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A margin for a moment in which a slow machine stalls.
const LATE: Duration = Duration::from_millis(400);

/// A directory of its own for a test.
fn dir() -> String {
    format!("tests/metadata-{:032x}", rt::random_uuid())
}

/// Whether the lock of `dir` comes within [`LATE`], once whoever held it released it. It is
/// released again before this returns.
async fn freed(dir: &str) -> bool {
    match rt::timeout(LATE, lock(Path::new(dir), true)).await {
        Ok(Ok((lock, _))) => {
            lock.release().await;
            true
        }
        _ => false,
    }
}

/// Whether another holds the lock of `dir`.
async fn held(dir: &str) -> bool {
    let taken = lock(Path::new(dir), false).await;
    matches!(&taken, Err(err) if StoreTaken::is(err))
}

#[wasm_bindgen_test]
async fn a_store_holds_the_lock_of_its_directory_from_its_open_to_its_close() {
    let dir = dir();
    let store = FileMetadata::new(&dir);
    let device_id = store.open().await.unwrap();
    assert!(held(&dir).await);
    let other = FileMetadata::new(&dir).open().await.unwrap_err();
    assert!(StoreTaken::is(&other), "{other:?}");
    // A second open of the same store finds the lock taken, and the store stays open.
    let again = store.open().await.unwrap_err();
    assert!(StoreTaken::is(&again), "{again:?}");
    assert!(held(&dir).await);
    store.close().await;
    // Released once the close returns: a request that does not wait gets it.
    let (probe, _) = lock(Path::new(&dir), false).await.unwrap();
    probe.release().await;

    assert_eq!(store.open().await.unwrap(), device_id);
    drop(store);
    assert!(freed(&dir).await);
}

#[wasm_bindgen_test]
async fn a_store_that_waited_for_the_lock_releases_it_once_it_closes() {
    let dir = dir();
    let store = FileMetadata::new(&dir).wait(true);
    store.open().await.unwrap();
    assert!(held(&dir).await);
    store.close().await;
    // Its request got the lock as one that waits: it is released once the close returns.
    let (probe, _) = lock(Path::new(&dir), false).await.unwrap();
    probe.release().await;
}

#[wasm_bindgen_test]
async fn an_open_that_fails_releases_the_lock() {
    let dir = dir();
    // A file where the directory of the store would go: creating it fails, with the lock taken.
    OpfsFiles.create_dir_all(Path::new("tests")).await.unwrap();
    drop(OpfsFiles.create(Path::new(&dir)).await.unwrap());
    let store_dir = format!("{dir}/metadata");
    let failed = FileMetadata::new(&store_dir).open().await.unwrap_err();
    assert!(!StoreTaken::is(&failed), "{failed:?}");
    assert!(freed(&store_dir).await);
}

#[wasm_bindgen_test]
async fn an_error_that_is_not_of_a_taken_file_is_not_tried_again() {
    let dir = dir();
    let store = FileMetadata::new(&dir);
    store.open().await.unwrap();
    // A directory where the metadata of a room would be: reading them fails, and not with the
    // error of a taken file, while the store waits for the handles of a Worker that ended.
    let entry = Path::new(&dir).join("room_broken.meta");
    OpfsFiles.create_dir_all(&entry).await.unwrap();
    let started = rt::now();
    let failed = store
        .room(&RoomId::new("broken").unwrap())
        .await
        .unwrap_err();
    assert!(!FileTaken::is(&failed), "{failed:?}");
    assert!(store.taken_wait() > Duration::ZERO);
    let took = rt::now().saturating_duration_since(started);
    assert!(took < LATE, "the read was tried again for {took:?}");
    store.close().await;
}

#[wasm_bindgen_test]
async fn the_wait_for_the_handles_counts_from_the_lock() {
    let dir = dir();
    let (holder, _) = lock(Path::new(&dir), false).await.unwrap();
    let store = FileMetadata::new(&dir).wait(true);
    let mut opening = pin!(store.open());
    let early = rt::timeout(Duration::from_millis(500), opening.as_mut()).await;
    assert!(early.is_err(), "the open did not wait for the lock");
    drop(holder);
    let opened = rt::timeout(LATE, opening).await;
    opened.expect("the open did not come").unwrap();
    let wait = store.taken_wait();
    let since_the_lock = RELEASE_WAIT - Duration::from_millis(300);
    assert!(wait > since_the_lock && wait <= RELEASE_WAIT, "{wait:?}");
    store.close().await;
    assert_eq!(store.taken_wait(), Duration::ZERO);
}
