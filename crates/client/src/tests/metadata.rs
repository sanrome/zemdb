//! The unit tests of the metadata in WebAssembly, on the Origin Private File System, in a dedicated
//! Worker of a browser with `wasm-bindgen-test`: what the steps of the browser harness do not
//! reach. The lock of the directory, which a store holds from its open to its close or until it is
//! dropped, which a second open of the same store does not change, and which an open that fails
//! has released once it returns; and the wait for the handles of a Worker that ended, which counts
//! from the lock, in which the device id, a save and a removal wait for a taken file, an error
//! that is not of a taken file is not tried again, and the close waits for the operations that try
//! again, and for an open that waits for `client.lock`, and not for one that waits in the queue
//! of the lock; an open cut while it waits in that queue, or before it asks for the lock, also
//! without waiting, which fails and touches nothing; and an open that tells once it has the lock,
//! and one refused, which does not.

use super::*;
use crate::directory_lock::lock;
use std::cell::Cell;
use std::pin::pin;
use std::rc::Rc;
use wasm_bindgen_test::{wasm_bindgen_test, wasm_bindgen_test_configure};
use zemdb_storage::files::OpfsFiles;

wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Longer than a slow machine takes for anything that does not wait, and shorter than
/// [`RELEASE_WAIT`], for which a file is tried again.
const LATE: Duration = Duration::from_millis(2500);

/// A directory of its own for a test.
fn dir() -> String {
    format!("tests/metadata-{:032x}", rt::random_uuid())
}

/// Whether the lock of `dir` comes within [`LATE`], once whoever held it released it. It is
/// released again before this returns.
async fn freed(dir: &str) -> bool {
    match rt::timeout(LATE, lock(Path::new(dir), true, None, None)).await {
        Ok(Ok((lock, _))) => {
            lock.release().await;
            true
        }
        _ => false,
    }
}

/// Whether another holds the lock of `dir`.
async fn held(dir: &str) -> bool {
    let taken = lock(Path::new(dir), false, None, None).await;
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
    let (probe, _) = lock(Path::new(&dir), false, None, None).await.unwrap();
    probe.release().await;

    assert_eq!(store.open().await.unwrap(), device_id);
    drop(store);
    assert!(freed(&dir).await);
}

/// An open tells that the directory is of its store once it has its lock, before it goes on, and
/// one refused for a directory that another store holds does not.
#[wasm_bindgen_test]
async fn an_open_tells_once_it_has_the_lock_of_its_directory_and_one_refused_does_not() {
    use crate::dispatch::Granted;
    use tokio::sync::oneshot::{self, error::TryRecvError};
    let dir = dir();
    let (holder, _) = lock(Path::new(&dir), false, None, None).await.unwrap();
    let (tell, mut told) = oneshot::channel();
    let refused = FileMetadata::new(&dir).on_locked(Granted(tell));
    let taken = refused.open().await.unwrap_err();
    assert!(StoreTaken::is(&taken), "{taken:?}");
    assert_eq!(told.try_recv(), Err(TryRecvError::Closed));
    let (tell, mut told) = oneshot::channel();
    let store = FileMetadata::new(&dir).wait(true).on_locked(Granted(tell));
    let mut opening = pin!(store.open());
    let early = rt::timeout(Duration::from_millis(200), opening.as_mut()).await;
    assert!(early.is_err(), "the open did not wait for the lock");
    assert_eq!(told.try_recv(), Err(TryRecvError::Empty));
    // Told once it has the lock, before it goes on: here, held back as a close holds it back.
    let closing = store.in_flight.write().await;
    holder.release().await;
    let held_back = rt::timeout(Duration::from_millis(200), opening.as_mut()).await;
    assert!(held_back.is_err(), "the open did not wait for the close");
    assert_eq!(told.try_recv(), Ok(()));
    drop(closing);
    let opened = rt::timeout(LATE, opening).await;
    opened.expect("the open did not come").unwrap();
    store.close().await;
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
    let (probe, _) = lock(Path::new(&dir), false, None, None).await.unwrap();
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
    // Released once the open returns: a request that does not wait gets it.
    let (probe, _) = lock(Path::new(&store_dir), false, None, None)
        .await
        .unwrap();
    probe.release().await;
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
    let (holder, _) = lock(Path::new(&dir), false, None, None).await.unwrap();
    let store = FileMetadata::new(&dir).wait(true);
    let mut opening = pin!(store.open());
    let early = rt::timeout(Duration::from_millis(500), opening.as_mut()).await;
    assert!(early.is_err(), "the open did not wait for the lock");
    let released = rt::now();
    drop(holder);
    let opened = rt::timeout(LATE, opening).await;
    opened.expect("the open did not come").unwrap();
    let wait = store.taken_wait();
    // It got the lock after this one let it go, so its wait is not over before this.
    let since_the_lock = rt::now().saturating_duration_since(released);
    assert!(
        wait + since_the_lock >= RELEASE_WAIT && wait <= RELEASE_WAIT,
        "{wait:?} left, {since_the_lock:?} after the lock"
    );
    store.close().await;
    assert_eq!(store.taken_wait(), Duration::ZERO);
}

/// The metadata of a room of the tests.
fn metadata() -> RoomMetadata {
    let table = zemdb_core::TableSchema::builder("tasks")
        .primary_key("id", zemdb_core::DataType::Int)
        .column("title", zemdb_core::DataType::String);
    RoomMetadata {
        room_incarnation: 1,
        schema_id: SchemaId::new("tasks").unwrap(),
        schema: Schema::builder().table(table).build(),
    }
}

/// Holds the file `name` of `dir` with a handle of the layer, and lets it go after `ms`.
async fn hold_for(dir: &str, name: &str, ms: u64) {
    let path = Path::new(dir).join(name);
    let held = OpfsFiles.open_locked(&path).await.unwrap().unwrap();
    drop(rt::spawn(async move {
        rt::sleep(Duration::from_millis(ms)).await;
        drop(held);
    }));
}

#[wasm_bindgen_test]
async fn the_device_id_of_an_open_waits_for_a_taken_file() {
    let dir = dir();
    OpfsFiles.create_dir_all(Path::new(&dir)).await.unwrap();
    // The temporary file of the device id, which a new directory saves.
    hold_for(&dir, "client.meta.tmp", 300).await;
    let started = rt::now();
    let store = FileMetadata::new(&dir);
    store.open().await.unwrap();
    let took = rt::now().saturating_duration_since(started);
    assert!(took >= Duration::from_millis(290), "{took:?}");
    store.close().await;
}

#[wasm_bindgen_test]
async fn a_save_and_a_removal_wait_for_a_taken_temporary_file() {
    let dir = dir();
    let store = FileMetadata::new(&dir);
    store.open().await.unwrap();
    let room = RoomId::new("held").unwrap();
    for removal in [false, true] {
        hold_for(&dir, "room_held.meta.tmp", 300).await;
        let started = rt::now();
        match removal {
            false => store.save_room(&room, &metadata()).await.unwrap(),
            true => store.remove_room(&room).await.unwrap(),
        }
        let took = rt::now().saturating_duration_since(started);
        assert!(took >= Duration::from_millis(290), "{removal}: {took:?}");
    }
    store.close().await;
}

/// Three saves of three rooms that try their taken temporary files again, each let go at another
/// moment, and a close that comes while they all try again, with the files still taken: the close
/// returns once all of them ended, none of them failing, and does not hang; and the lock is free.
#[wasm_bindgen_test]
async fn a_close_waits_for_several_operations_that_try_again_and_does_not_hang() {
    let dir = dir();
    let store = Rc::new(FileMetadata::new(&dir));
    store.open().await.unwrap();
    let mut saves = Vec::new();
    for (name, ms) in [("a", 200), ("b", 300), ("c", 400)] {
        hold_for(&dir, &format!("room_{name}.meta.tmp"), ms).await;
        let (saving, ended) = (Rc::clone(&store), Rc::new(Cell::new(false)));
        let flag = Rc::clone(&ended);
        let task = rt::spawn(async move {
            let room = RoomId::new(name).unwrap();
            let saved = saving.save_room(&room, &metadata()).await;
            flag.set(true);
            saved
        });
        saves.push((ended, task));
    }
    rt::sleep(Duration::from_millis(50)).await;
    let started = rt::now();
    let closed = rt::timeout(Duration::from_secs(3), store.close()).await;
    let took = rt::now().saturating_duration_since(started);
    assert!(closed.is_ok(), "the close hung");
    assert!(took >= Duration::from_millis(300), "{took:?}");
    for (ended, task) in saves {
        assert!(ended.get(), "a save had not ended once the close returned");
        task.await.unwrap().unwrap();
    }
    // A request that does not wait gets the lock once the close returned.
    let (probe, _) = lock(Path::new(&dir), false, None, None).await.unwrap();
    probe.release().await;
}

/// A second open of a store that waits, which waits in the queue of the lock that the first
/// open holds, does not hold off its close: the close returns, and the second open opens the
/// store once it gets the lock.
#[wasm_bindgen_test]
async fn a_close_does_not_wait_for_an_open_that_waits_in_the_queue() {
    let dir = dir();
    let store = Rc::new(FileMetadata::new(&dir).wait(true));
    let device_id = store.open().await.unwrap();
    let again = Rc::clone(&store);
    let second = rt::spawn(async move { again.open().await });
    rt::sleep(Duration::from_millis(100)).await;
    let closed = rt::timeout(Duration::from_secs(3), store.close()).await;
    assert!(
        closed.is_ok(),
        "the close waited for an open in the queue of the lock"
    );
    let opened = rt::timeout(Duration::from_secs(3), second).await;
    assert_eq!(
        opened
            .expect("the second open did not come")
            .unwrap()
            .unwrap(),
        device_id
    );
    assert!(store.taken_wait() > Duration::ZERO);
    store.close().await;
    let (probe, _) = lock(Path::new(&dir), false, None, None).await.unwrap();
    probe.release().await;
}

/// A close that comes while an open, with the lock of the directory, waits for `client.lock`,
/// held for a moment: the close waits for the open, and leaves the store closed and the lock
/// free.
#[wasm_bindgen_test]
async fn a_close_during_an_open_waits_for_it_and_leaves_the_store_closed() {
    let dir = dir();
    OpfsFiles.create_dir_all(Path::new(&dir)).await.unwrap();
    hold_for(&dir, "client.lock", 300).await;
    let store = Rc::new(FileMetadata::new(&dir));
    let opening = Rc::clone(&store);
    let open = rt::spawn(async move { opening.open().await });
    rt::sleep(Duration::from_millis(100)).await;
    let started = rt::now();
    store.close().await;
    let took = rt::now().saturating_duration_since(started);
    assert!(took >= Duration::from_millis(150), "{took:?}");
    open.await.unwrap().unwrap();
    assert_eq!(store.taken_wait(), Duration::ZERO);
    let (probe, _) = lock(Path::new(&dir), false, None, None).await.unwrap();
    probe.release().await;
}

/// An open cut while it waits in the queue of the lock of its directory fails with the error of a
/// taken store, holding nothing, and touches no file: the next open of the store waits again, and
/// opens once the lock is free.
#[wasm_bindgen_test]
async fn an_open_cut_while_it_waits_for_the_lock_fails_and_the_next_one_opens() {
    let dir = dir();
    let (holder, _) = lock(Path::new(&dir), false, None, None).await.unwrap();
    let (end, cut) = tokio::sync::oneshot::channel();
    let store = FileMetadata::new(&dir)
        .wait(true)
        .stop_waiting(crate::dispatch::Cut(cut));
    let mut opening = pin!(store.open());
    let early = rt::timeout(Duration::from_millis(200), opening.as_mut()).await;
    assert!(early.is_err(), "the open did not wait for the lock");
    drop(end);
    let cut = rt::timeout(LATE, opening)
        .await
        .expect("the cut did not end the open");
    let taken = cut.unwrap_err();
    assert!(StoreTaken::is(&taken), "{taken:?}");
    let touched = OpfsFiles.exists(&Path::new(&dir).join("client.lock")).await;
    assert!(!touched.unwrap(), "the open cut created client.lock");
    holder.release().await;
    let again = rt::timeout(LATE, store.open()).await;
    again.expect("the next open did not come").unwrap();
    store.close().await;
    assert!(freed(&dir).await);
}

/// An open whose cut ended before it asked for the lock fails with the error of a taken store,
/// also one that does not wait and finds the directory free, touching no file: the shutdown that
/// ended it came first.
#[wasm_bindgen_test]
async fn an_open_cut_before_it_asks_for_the_lock_fails_without_waiting_too() {
    let dir = dir();
    let (end, cut) = tokio::sync::oneshot::channel::<()>();
    drop(end);
    let store = FileMetadata::new(&dir).stop_waiting(crate::dispatch::Cut(cut));
    let cut = rt::timeout(LATE, store.open()).await;
    let taken = cut.expect("the cut did not end the open").unwrap_err();
    assert!(StoreTaken::is(&taken), "{taken:?}");
    assert!(taken.to_string().contains("stopped waiting"), "{taken}");
    let touched = OpfsFiles.exists(&Path::new(&dir).join("client.lock")).await;
    assert!(!touched.unwrap(), "the open cut created client.lock");
    assert!(freed(&dir).await);
}
