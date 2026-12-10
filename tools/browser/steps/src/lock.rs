//! The suite `lock`: one tab at a time opens a directory of the client. Two pages of the same
//! context, each with its Worker, open the client of the SDK in wasm32 over the engine and the
//! metadata of the OPFS, under `harness/lock-{run}/`, each scenario in a directory of its own. The
//! store of the metadata takes the lock of its directory, a Web Lock of the scope of its Worker,
//! before it touches any file:
//! - a second page that does not wait gets `InUse` at once, and touches no file: a layer that
//!   records the operations around the one over the OPFS, those of its files and their closes
//!   included ([`Recorded`]), sees none; another directory opens at the same time;
//! - one that waits opens once the first page shuts its client down, which closes its last file
//!   before it releases the lock, and once its Worker is terminated: with many handles open, in
//!   the middle of a compaction, and in the middle of a save of the metadata, which the browser
//!   releases after the lock, so the store waits for `client.lock` and the client tries the
//!   openings of the rooms again;
//! - with files held longer than the wait for them, by handles of the browser without the lock:
//!   the store gives `InUse` once the wait ends, counted from the lock, and releases the lock, and
//!   the opening of a room gives its own error; held for a moment after the lock is released, as
//!   by a Worker that ended, each wait comes to its end;
//! - in a single page, the rooms try a file of theirs that a handle of the browser holds for a
//!   moment again: the deletion of a room without metadata, its opening once it registers, and
//!   its opening again, with its snapshot taken;
//! - and the page that reloads with the client open opens it again, with no retries of its own.
//!
//! The actions of the page run one at a time. So a step of the second page starts its opening in
//! a task of its Worker, and returns while the opening waits ([`start`]); the first page then
//! shuts down, or the page terminates its Worker; and a later step of the second page waits for
//! the opening and checks it ([`finish`]). The two pages tell each other when something happened
//! through files of the harness, on the clock of the pages ([`wall`]).
//!
//! A single interval has the wide margin of the suite `client` ([`LATE_MS`]). Each step fails if
//! it does not end within [`LIMIT_MS`].

use crate::client::{
    client, config, expect_rows, first_rows, insert, metadata, name, note, room_id, schema, store,
    Frames, Tokens, LATE_MS,
};
use crate::engine::{in_flight, Progress, STARTED};
use crate::files::{check, entries};
use crate::js::{describe, failed, scope, sleep, within};
use crate::opfs::{file_handle, harness_dir, open, read_all, write_all};
use async_trait::async_trait;
use js_sys::{Function, Object, Promise, Reflect};
use std::cell::{Cell, RefCell};
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::rc::Rc;
use wasm_bindgen::prelude::*;
use wasm_bindgen::JsCast;
use wasm_bindgen_futures::JsFuture;
use web_sys::{
    FileSystemDirectoryHandle, FileSystemGetDirectoryOptions, FileSystemSyncAccessHandle,
};
use zemdb_client::{ClientError, FileMetadata, MetadataStore, StoreTaken, ZemdbClient};
use zemdb_core::{ClientMessageKind, SequencedOperation};
use zemdb_storage::files::{FileTaken, OpfsFile, OpfsFiles, RoomFile, RoomFiles};
use zemdb_storage::{DiskStorageEngine, DiskStorageOptions, StorageEngine};

/// The longest a step of the suite may take.
const LIMIT_MS: i32 = 20_000;

/// How long the store waits for the files of a Worker that ended, since it took the lock: that of
/// `zemdb_client`, which the steps of the wait check.
const RELEASE_WAIT_MS: f64 = 5000.0;

/// How much earlier than the instant it follows the clock of one page may read in another, in
/// milliseconds: each Worker has its own origin of time, rounded.
const SKEW_MS: f64 = 5.0;

/// The rows of each room of the suite.
const ROWS: i64 = 30;

/// How many rooms the first page has open when its Worker is terminated: two handles each, and
/// `client.lock`.
const MANY: usize = 24;

thread_local! {
    /// What a step of the first page keeps open until its Worker ends or a later step lets it go:
    /// clients, stores and engines.
    static KEPT: RefCell<Vec<Box<dyn std::any::Any>>> = const { RefCell::new(Vec::new()) };
    /// The handles of the browser that a step of the first page holds, by their names.
    static RAW: RefCell<Vec<(String, FileSystemSyncAccessHandle)>> = const { RefCell::new(Vec::new()) };
    /// The Web Lock that a step of the first page holds without a store.
    static RAW_LOCK: RefCell<Option<HeldLock>> = const { RefCell::new(None) };
    /// The opening that a step of the second page started, with the layer it records.
    static OPENING: RefCell<Option<(Slot, Recorded)>> = const { RefCell::new(None) };
}

/// The directory of the scenario `name` of the run, relative to the root of the OPFS.
fn scenario(run: &str, name: &str) -> PathBuf {
    PathBuf::from(format!("harness/lock-{run}/{name}"))
}

/// The name of the lock of the directory `path`, written without `.`, `..` or empty names: what
/// `zemdb_client` names it, `zemdb:` and the path.
fn lock_name(path: &Path) -> String {
    format!("zemdb:{}", path.display())
}

/// The instant of the clock of the pages, in milliseconds since the epoch: the origin of time of
/// the Worker and the time since it, which two Workers read alike.
fn wall() -> Result<f64, JsError> {
    let performance = scope()?
        .performance()
        .ok_or_else(|| JsError::new("the Worker has no performance"))?;
    Ok(performance.time_origin() + performance.now())
}

/// Makes an error a line for the outcome of an opening.
fn line(err: JsError) -> String {
    describe(&JsValue::from(err))
}

// ---------------------------------------------------------------------------------------------
// The layer that records

/// How an operation of a [`Recorded`] layer ended.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Outcome {
    Done,
    /// The file was taken: `None` of an opening with its lock, or the error of a taken file.
    Taken,
    Failed,
}

/// An operation of a [`Recorded`] layer: what it was, on which path, how it ended and when it
/// came, on the clock of the pages.
#[derive(Debug, Clone)]
struct Op {
    what: &'static str,
    path: String,
    outcome: Outcome,
    at: f64,
}

/// The layer over the OPFS, which records every operation of the directory, the openings of the
/// files included, and those of its files ([`RecordedFile`]), their closes included: without one,
/// no file is touched.
#[derive(Debug, Clone, Default)]
struct Recorded(Rc<RefCell<Vec<Op>>>);

impl Recorded {
    fn ops(&self) -> Vec<Op> {
        self.0.borrow().clone()
    }

    /// The file `file`, opened at `path`, which records its operations here.
    fn file(&self, path: &Path, file: OpfsFile) -> RecordedFile {
        RecordedFile {
            file,
            path: path.to_path_buf(),
            layer: self.clone(),
        }
    }

    /// Records `result` of `what` on `path`, whose `Ok` value `taken` says is a file taken.
    fn record<T>(
        &self,
        what: &'static str,
        path: &Path,
        result: io::Result<T>,
        taken: impl Fn(&T) -> bool,
    ) -> io::Result<T> {
        let outcome = match &result {
            Ok(value) if taken(value) => Outcome::Taken,
            Ok(_) => Outcome::Done,
            Err(err) if FileTaken::is(err) => Outcome::Taken,
            Err(_) => Outcome::Failed,
        };
        let path = path.display().to_string();
        let at = wall().unwrap_or(f64::NAN);
        self.0.borrow_mut().push(Op {
            what,
            path,
            outcome,
            at,
        });
        result
    }

    /// When the first operation came, right after the lock of the directory: `None` without one.
    fn first(&self) -> Option<f64> {
        self.0.borrow().first().map(|op| op.at)
    }

    /// How many operations found a file taken, and how long after the first operation the last
    /// one of them came, in milliseconds.
    fn taken(&self) -> (usize, f64) {
        let ops = self.ops();
        let taken: Vec<&Op> = ops
            .iter()
            .filter(|op| op.outcome == Outcome::Taken)
            .collect();
        let first = self.first().unwrap_or(f64::NAN);
        let last = taken.last().map_or(0.0, |op| op.at - first);
        (taken.len(), last)
    }

    /// Fails unless the operations began with the directory and then `client.lock`, which no
    /// other operation came before, and once it was had: the store touched no file before it.
    fn expect_order(&self, what: &str) -> Result<(), JsError> {
        let ops = self.ops();
        let lock = |op: &Op| op.what == "open_locked" && op.path.ends_with("/client.lock");
        let had = ops
            .iter()
            .position(|op| lock(op) && op.outcome == Outcome::Done);
        let before = had.map_or(&ops[..], |had| &ops[..had]);
        let stray = before
            .iter()
            .enumerate()
            .find(|(at, op)| !(lock(op) || (*at == 0 && op.what == "create_dir_all")));
        check(stray.is_none() && had.is_some(), || {
            format!("{what}: the store touched {stray:?} before it had client.lock, in {ops:?}")
        })
    }

    /// A line for the notes: how the opening waited for the files that were taken.
    fn waits(&self) -> String {
        let ops = self.ops();
        let lock = |op: &&Op| op.what == "open_locked" && op.path.ends_with("/client.lock");
        let attempts: Vec<&Op> = ops.iter().filter(lock).collect();
        let first = self.first().unwrap_or(f64::NAN);
        let had = attempts
            .iter()
            .find(|op| op.outcome == Outcome::Done)
            .map_or(f64::NAN, |op| op.at - first);
        let (taken, last) = self.taken();
        format!(
            "client.lock asked for {} times, had {had:.1} ms after the lock; {taken} operations \
             found a file taken, the last {last:.1} ms after the lock",
            attempts.len()
        )
    }
}

/// A file of a [`Recorded`] layer, which records each of its operations, and its close once it is
/// dropped, which closes the handle of the browser.
#[derive(Debug)]
struct RecordedFile {
    file: OpfsFile,
    path: PathBuf,
    layer: Recorded,
}

impl Drop for RecordedFile {
    fn drop(&mut self) {
        let closed: io::Result<()> = Ok(());
        drop(self.layer.record("close", &self.path, closed, |_| false));
    }
}

#[async_trait(?Send)]
impl RoomFile for RecordedFile {
    async fn read_at(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let read = self.file.read_at(offset, len).await;
        self.layer.record("read_at", &self.path, read, |_| false)
    }

    async fn write_at(&self, offset: u64, bytes: Vec<u8>) -> io::Result<()> {
        let written = self.file.write_at(offset, bytes).await;
        self.layer
            .record("write_at", &self.path, written, |_| false)
    }

    async fn size(&self) -> io::Result<u64> {
        let size = self.file.size().await;
        self.layer.record("size", &self.path, size, |_| false)
    }

    async fn set_len(&self, len: u64) -> io::Result<()> {
        let set = self.file.set_len(len).await;
        self.layer.record("set_len", &self.path, set, |_| false)
    }

    async fn sync_data(&self) -> io::Result<()> {
        let synced = self.file.sync_data().await;
        self.layer
            .record("sync_data", &self.path, synced, |_| false)
    }

    async fn sync_all(&self) -> io::Result<()> {
        let synced = self.file.sync_all().await;
        self.layer.record("sync_all", &self.path, synced, |_| false)
    }

    async fn rename(&mut self, to: &Path) -> io::Result<()> {
        let renamed = self.file.rename(to).await;
        if renamed.is_ok() {
            self.path = to.to_path_buf();
        }
        self.layer.record("rename", to, renamed, |_| false)
    }
}

#[async_trait(?Send)]
impl RoomFiles for Recorded {
    type File = RecordedFile;

    async fn open_locked(&self, path: &Path) -> io::Result<Option<RecordedFile>> {
        let opened = OpfsFiles.open_locked(path).await;
        let opened = self.record("open_locked", path, opened, Option::is_none)?;
        Ok(opened.map(|file| self.file(path, file)))
    }

    async fn create_locked(&self, path: &Path) -> io::Result<Option<RecordedFile>> {
        let created = OpfsFiles.create_locked(path).await;
        let created = self.record("create_locked", path, created, Option::is_none)?;
        Ok(created.map(|file| self.file(path, file)))
    }

    async fn create(&self, path: &Path) -> io::Result<RecordedFile> {
        let created = OpfsFiles.create(path).await;
        let created = self.record("create", path, created, |_| false)?;
        Ok(self.file(path, created))
    }

    async fn open_read(&self, path: &Path) -> io::Result<RecordedFile> {
        let opened = OpfsFiles.open_read(path).await;
        let opened = self.record("open_read", path, opened, |_| false)?;
        Ok(self.file(path, opened))
    }

    async fn exists(&self, path: &Path) -> io::Result<bool> {
        let exists = OpfsFiles.exists(path).await;
        self.record("exists", path, exists, |_| false)
    }

    async fn list(&self, dir: &Path, prefix: &str) -> io::Result<Vec<PathBuf>> {
        let listed = OpfsFiles.list(dir, prefix).await;
        self.record("list", dir, listed, |_| false)
    }

    async fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let renamed = OpfsFiles.rename(from, to).await;
        self.record("rename", to, renamed, |_| false)
    }

    async fn remove(&self, path: &Path) -> io::Result<()> {
        let removed = OpfsFiles.remove(path).await;
        self.record("remove", path, removed, |_| false)
    }

    async fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        let created = OpfsFiles.create_dir_all(path).await;
        self.record("create_dir_all", path, created, |_| false)
    }

    async fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        let synced = OpfsFiles.sync_dir(dir).await;
        self.record("sync_dir", dir, synced, |_| false)
    }

    fn sync_dir_covers_earlier_changes(&self) -> bool {
        OpfsFiles.sync_dir_covers_earlier_changes()
    }
}

/// The engine and the store of `dir` over `layer`, and the facade over them, with `frames` (a
/// second page has no network, [`Frames::offline`]): its store waits for the lock of the
/// directory if `wait`.
fn opening(
    dir: &Path,
    layer: &Recorded,
    wait: bool,
    frames: Frames,
) -> Result<impl Future<Output = Result<ZemdbClient, ClientError>>, JsError> {
    let options = DiskStorageOptions::new(dir);
    let engine = DiskStorageEngine::with_files(options, layer.clone());
    let engine = engine.map_err(|err| JsError::new(&format!("DiskStorageEngine: {err}")))?;
    let metadata = FileMetadata::with_files(dir, layer.clone()).wait(wait);
    Ok(ZemdbClient::open(
        config(),
        engine,
        metadata,
        frames,
        Tokens,
        None,
    ))
}

/// Opens the rooms `rooms` of `zemdb`, which read the rows of the suite.
async fn open_rooms(zemdb: &ZemdbClient, rooms: &[String]) -> Result<(), JsError> {
    for name in rooms {
        let room = zemdb.room(room_id(name)?).await;
        let room = room.map_err(client(&format!("the room {name}")))?;
        expect_rows(&room, &first_rows(ROWS)).await?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// An opening in the background, and the clock of the pages

/// What an opening gave once it ended, and when, on the clock of the pages.
type Slot = Rc<RefCell<Option<(f64, Result<ZemdbClient, String>)>>>;

/// Starts `job`, an opening over `layer`, in a task of the Worker, which a later step waits for
/// ([`finish`]); fails unless it still waits after `ms` milliseconds, without touching a file if
/// `untouched`.
async fn start(
    layer: Recorded,
    job: Pin<Box<dyn Future<Output = Result<ZemdbClient, String>>>>,
    ms: i32,
    untouched: bool,
) -> Result<(), JsError> {
    let slot: Slot = Rc::default();
    let filled = Rc::clone(&slot);
    wasm_bindgen_futures::spawn_local(async move {
        let opened = job.await;
        let at = wall().unwrap_or(f64::NAN);
        *filled.borrow_mut() = Some((at, opened));
    });
    OPENING.with(|opening| *opening.borrow_mut() = Some((Rc::clone(&slot), layer.clone())));
    sleep(ms).await?;
    if let Some((_, opened)) = slot.borrow().as_ref() {
        let opened = opened.as_ref().map(|_| "opened");
        return Err(JsError::new(&format!(
            "the opening did not wait: {opened:?}"
        )));
    }
    check(!untouched || layer.ops().is_empty(), || {
        format!("while it waited, the opening touched {:?}", layer.ops())
    })
}

/// Waits at most `ms` milliseconds for the opening that a step started, and gives what it gave,
/// when it ended and its layer.
async fn finish(ms: f64) -> Result<(f64, Result<ZemdbClient, String>, Recorded), JsError> {
    let (slot, layer) = OPENING
        .with(|opening| opening.borrow_mut().take())
        .ok_or_else(|| JsError::new("no opening started: the step that starts it runs first"))?;
    let deadline = wall()? + ms;
    loop {
        if let Some((at, opened)) = slot.borrow_mut().take() {
            return Ok((at, opened, layer));
        }
        check(wall()? < deadline, || {
            format!("the opening did not end within {ms} ms")
        })?;
        sleep(5).await?;
    }
}

/// The directory of the times of the run, through the browser.
async fn times_dir(run: &str) -> Result<FileSystemDirectoryHandle, JsError> {
    let options = FileSystemGetDirectoryOptions::new();
    options.set_create(true);
    let next = harness_dir()
        .await?
        .get_directory_handle_with_options(&format!("lock-{run}-times"), &options);
    let dir = JsFuture::from(next)
        .await
        .map_err(failed("getDirectoryHandle"))?;
    Ok(dir.unchecked_into())
}

/// Tells the other page that `name` happened at `at`, on the clock of the pages.
async fn tell(run: &str, name: &str, at: f64) -> Result<(), JsError> {
    let file = file_handle(&times_dir(run).await?, name, true)
        .await
        .map_err(failed("getFileHandle"))?;
    let handle = open(&file)
        .await
        .map_err(failed("createSyncAccessHandle"))?;
    let written = write_all(&handle, &at.to_le_bytes());
    handle.close();
    written
}

/// When `name` happened, as the other page told it.
async fn told(run: &str, name: &str) -> Result<f64, JsError> {
    let file = file_handle(&times_dir(run).await?, name, false)
        .await
        .map_err(failed(&format!("the other page did not tell {name}")))?;
    let handle = open(&file)
        .await
        .map_err(failed("createSyncAccessHandle"))?;
    let read = read_all(&handle);
    handle.close();
    let bytes: [u8; 8] = read?
        .try_into()
        .map_err(|_| JsError::new("a time of another length"))?;
    Ok(f64::from_le_bytes(bytes))
}

// ---------------------------------------------------------------------------------------------
// The Web Lock and the handles of the browser, without a store

#[wasm_bindgen]
extern "C" {
    /// The `LockManager` of the Web Locks (`navigator.locks`).
    type LockManager;

    #[wasm_bindgen(method, catch)]
    fn request(
        this: &LockManager,
        name: &str,
        options: &Object,
        callback: &Function,
    ) -> Result<Promise, JsValue>;
}

/// A Web Lock that a step holds: resolving `release` releases it, and `request` settles then.
/// Dropping it releases it too.
pub(crate) struct HeldLock {
    release: Function,
    request: Promise,
}

impl HeldLock {
    /// Releases the lock, and waits until the browser released it.
    pub(crate) async fn release(self) -> Result<(), JsError> {
        self.release
            .call0(&JsValue::UNDEFINED)
            .map_err(failed("resolve"))?;
        JsFuture::from(self.request.clone())
            .await
            .map_err(failed("the request of the lock"))?;
        Ok(())
    }
}

impl Drop for HeldLock {
    fn drop(&mut self) {
        // Once resolved, resolving it again does nothing.
        drop(self.release.call0(&JsValue::UNDEFINED));
    }
}

/// A request of the Web Lock `name`, which waits in its queue, or, if `if_available`, gets it only
/// if no one holds it: the promise of what the browser grants (null for a lock that was not
/// available), and the lock.
fn request_lock(name: &str, if_available: bool) -> Result<(JsFuture, HeldLock), JsError> {
    let mut resolvers = None;
    let held = Promise::new(&mut |resolve, _| resolvers = Some(resolve));
    let mut answers = None;
    let granted = Promise::new(&mut |resolve, _| answers = Some(resolve));
    let (release, answer) = resolvers
        .zip(answers)
        .ok_or_else(|| JsError::new("Promise gave no resolver"))?;
    // Called once by the browser, which then lets it go.
    let callback = Closure::once_into_js(move |lock: JsValue| {
        drop(answer.call1(&JsValue::UNDEFINED, &lock));
        held
    });
    let options = Object::new();
    if if_available {
        let set = Reflect::set(&options, &"ifAvailable".into(), &JsValue::TRUE);
        set.map_err(failed("ifAvailable"))?;
    }
    let navigator = Reflect::get(&js_sys::global(), &"navigator".into());
    let locks = navigator.and_then(|navigator| Reflect::get(&navigator, &"locks".into()));
    let locks: LockManager = locks.map_err(failed("navigator.locks"))?.unchecked_into();
    let request = locks
        .request(name, &options, callback.unchecked_ref())
        .map_err(failed("navigator.locks.request"))?;
    Ok((JsFuture::from(granted), HeldLock { release, request }))
}

/// The Web Lock `name`, if no one holds it (`ifAvailable`).
pub(crate) async fn take_lock(name: &str) -> Result<Option<HeldLock>, JsError> {
    let (granted, held) = request_lock(name, true)?;
    let got = granted.await.map_err(failed("granted"))?;
    if got.is_null() {
        held.release().await?;
        return Ok(None);
    }
    Ok(Some(held))
}

/// A request of a Web Lock that waits in its queue. Dropping it leaves the queue, or releases
/// the lock once it comes.
pub(crate) struct QueuedLock {
    granted: JsFuture,
    held: HeldLock,
}

impl QueuedLock {
    /// The lock, once the browser grants it.
    pub(crate) async fn held(self) -> Result<HeldLock, JsError> {
        self.granted.await.map_err(failed("granted"))?;
        Ok(self.held)
    }
}

/// A request of the Web Lock `name`, in its queue from now on.
pub(crate) fn queue_lock(name: &str) -> Result<QueuedLock, JsError> {
    let (granted, held) = request_lock(name, false)?;
    Ok(QueuedLock { granted, held })
}

/// Whether the Web Lock `name` is free: a request that does not wait gets it, and releases it.
async fn lock_is_free(name: &str) -> Result<bool, JsError> {
    match take_lock(name).await? {
        Some(held) => {
            held.release().await?;
            Ok(true)
        }
        None => Ok(false),
    }
}

/// The directory `dir`, relative to the root of the OPFS, through the browser, created if missing.
async fn browser_dir(dir: &Path) -> Result<FileSystemDirectoryHandle, JsError> {
    let storage = scope()?.navigator().storage();
    let root = JsFuture::from(storage.get_directory())
        .await
        .map_err(failed("navigator.storage.getDirectory"))?;
    let mut handle: FileSystemDirectoryHandle = root.unchecked_into();
    let options = FileSystemGetDirectoryOptions::new();
    options.set_create(true);
    for name in dir.iter().filter_map(|name| name.to_str()) {
        let next = handle.get_directory_handle_with_options(name, &options);
        let next = JsFuture::from(next)
            .await
            .map_err(failed(&format!("getDirectoryHandle({name})")))?;
        handle = next.unchecked_into();
    }
    Ok(handle)
}

/// Holds the entry `entry` of `dir` with a handle of the browser, without the lock of the
/// directory, until [`let_go`].
pub(crate) async fn hold(dir: &Path, entry: &str) -> Result<(), JsError> {
    let file = file_handle(&browser_dir(dir).await?, entry, true)
        .await
        .map_err(failed(&format!("getFileHandle({entry})")))?;
    let handle = open(&file)
        .await
        .map_err(failed(&format!("createSyncAccessHandle({entry})")))?;
    RAW.with(|raw| raw.borrow_mut().push((entry.to_string(), handle)));
    Ok(())
}

/// Closes the handle of the browser on `entry`, and gives when, on the clock of the pages.
pub(crate) fn let_go(entry: &str) -> Result<f64, JsError> {
    let handle = RAW.with(|raw| {
        let mut raw = raw.borrow_mut();
        let found = raw.iter().position(|(name, _)| name == entry);
        found.map(|found| raw.remove(found).1)
    });
    let handle = handle.ok_or_else(|| JsError::new(&format!("{entry} is not held")))?;
    let at = wall()?;
    handle.close();
    Ok(at)
}

/// The rooms `names` in `dir`, with their metadata, and [`ROWS`] rows each, through a store and an
/// engine that compacts only when asked to, both open.
async fn rooms(dir: &Path, names: &[String]) -> Result<(FileMetadata, DiskStorageEngine), JsError> {
    let metadata_store = FileMetadata::new(dir);
    metadata_store.open().await.map_err(store("open"))?;
    let options = DiskStorageOptions::new(dir).auto_compact(false);
    let engine = DiskStorageEngine::new(options)
        .map_err(|err| JsError::new(&format!("DiskStorageEngine::new: {err}")))?;
    for room_name in names {
        let room = room_id(room_name)?;
        let saved = metadata_store.save_room(&room, &metadata("users")?).await;
        saved.map_err(store("save_room"))?;
        engine
            .open_room(&room, schema())
            .await
            .map_err(|err| JsError::new(&format!("open_room: {err}")))?;
        let rows =
            (1..=ROWS).map(|key| SequencedOperation::new(key as u64, insert(key, &name(key))));
        let applied = engine.apply_batch(&room, rows.collect()).await;
        applied.map_err(|err| JsError::new(&format!("apply_batch: {err}")))?;
    }
    Ok((metadata_store, engine))
}

/// The names of `count` rooms of a scenario.
fn names(prefix: &str, count: usize) -> Vec<String> {
    (0..count).map(|room| format!("{prefix}-{room}")).collect()
}

/// Keeps `what` open in the Worker until it ends.
fn keep(what: impl std::any::Any) {
    KEPT.with(|kept| kept.borrow_mut().push(Box::new(what)));
}

// ---------------------------------------------------------------------------------------------
// The steps

thread_local! {
    /// The client that `lock_hold` keeps open until `lock_shutdown` shuts it down, with the layer
    /// that records its files.
    static CLIENT: RefCell<Option<(ZemdbClient, Recorded)>> = const { RefCell::new(None) };
}

/// Starts, in the second page, an opening of the scenario `name` that waits for the lock of its
/// directory, and then opens `rooms`, which read the rows of the suite, and `also`, which a later
/// step reads: the first page holds the directory, so it waits, touching no file.
async fn start_waiting(
    run: &str,
    name: &str,
    rooms: Vec<String>,
    also: Vec<String>,
) -> Result<(), JsError> {
    let layer = Recorded::default();
    let opened = opening(&scenario(run, name), &layer, true, Frames::offline())?;
    let job = async move {
        let zemdb = opened.await.map_err(|err| format!("{err:?}"))?;
        open_rooms(&zemdb, &rooms).await.map_err(line)?;
        for name in also {
            let room = zemdb.room(room_id(&name).map_err(line)?).await;
            room.map_err(|err| format!("the room {name}: {err:?}"))?;
        }
        Ok(zemdb)
    };
    start(layer, Box::pin(job), 300, true).await
}

/// Waits for the opening that the termination of the Worker of the first page let in: it opened,
/// touching no file before `client.lock`, and the waits for the handles go to the notes.
async fn waited(what: &str) -> Result<ZemdbClient, JsError> {
    let (_, opened, layer) = finish(f64::from(LIMIT_MS) - 2000.0).await?;
    let zemdb =
        opened.map_err(|err| JsError::new(&format!("{what}: the opening failed: {err}")))?;
    layer.expect_order(what)?;
    note(&format!("{what}: {}", layer.waits()));
    Ok(zemdb)
}

/// In the first page: a client over `held`, with the room `shut` and its rows, open until
/// `lock_shutdown`, over a layer that records its files.
#[wasm_bindgen]
pub async fn lock_hold(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "lock_hold", hold_client(&run)).await
}

async fn hold_client(run: &str) -> Result<(), JsError> {
    let room = room_id("shut")?;
    let frames = Frames::serving(&room, ROWS)?;
    let layer = Recorded::default();
    let opened = opening(&scenario(run, "held"), &layer, true, frames.clone())?.await;
    let zemdb = opened.map_err(client("ZemdbClient::open"))?;
    let handle = zemdb.room(room).await.map_err(client("room"))?;
    handle.sync().await.map_err(client("sync"))?;
    expect_rows(&handle, &first_rows(ROWS)).await?;
    keep((frames, handle));
    CLIENT.with(|held| *held.borrow_mut() = Some((zemdb, layer)));
    Ok(())
}

/// In the second page, while the first one holds `held`: the client over it, and over another way
/// of writing it, is `InUse` at once, and so is its store alone, the error of a taken store; and
/// none touched a file. Another directory opens at the same time.
#[wasm_bindgen]
pub async fn lock_in_use(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "lock_in_use", in_use(&run)).await
}

async fn in_use(run: &str) -> Result<(), JsError> {
    let held = scenario(run, "held");
    let other_way = PathBuf::from(format!("./harness//lock-{run}/./held/"));
    let mut took = Vec::new();
    for dir in [&held, &other_way] {
        let layer = Recorded::default();
        let started = wall()?;
        let opened = opening(dir, &layer, false, Frames::offline())?;
        let opened = within(LATE_MS as i32, "an open over a held directory", async {
            Ok(opened.await)
        });
        let opened = opened.await?;
        took.push(wall()? - started);
        check(matches!(&opened, Err(ClientError::InUse(_))), || {
            let opened = opened.as_ref().map(|_| "a client");
            format!("over {}, the open gave {opened:?}", dir.display())
        })?;
        check(layer.ops().is_empty(), || {
            format!("the open that is InUse touched {:?}", layer.ops())
        })?;
    }
    let layer = Recorded::default();
    let taken = FileMetadata::with_files(&held, layer.clone()).open().await;
    check(matches!(&taken, Err(err) if StoreTaken::is(err)), || {
        format!("the store over a held directory gave {taken:?}")
    })?;
    check(layer.ops().is_empty(), || {
        format!("the store that is taken touched {:?}", layer.ops())
    })?;
    let layer = Recorded::default();
    let other = opening(&scenario(run, "other"), &layer, false, Frames::offline())?.await;
    let other = other.map_err(client("the open of another directory"))?;
    layer.expect_order("another directory")?;
    note(&format!(
        "lock_in_use: InUse came {:.1} and {:.1} ms after the open",
        took[0], took[1]
    ));
    other.shutdown().await.map_err(client("shutdown"))
}

/// In the second page: starts an opening of `held` that waits for the first page.
#[wasm_bindgen]
pub async fn lock_wait_start(run: String) -> Result<(), JsError> {
    let rooms = vec!["shut".to_string()];
    let started = start_waiting(&run, "held", rooms, Vec::new());
    within(LIMIT_MS, "lock_wait_start", started).await
}

/// In the first page: shuts the client of `lock_hold` down, which closes the files of its room
/// and then `client.lock`, its last operation of a file, before it releases the lock of its
/// directory; and tells when that last operation came, and when the shutdown ended.
#[wasm_bindgen]
pub async fn lock_shutdown(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "lock_shutdown", shutdown(&run)).await
}

async fn shutdown(run: &str) -> Result<(), JsError> {
    let held = CLIENT.with(|held| held.borrow_mut().take());
    let (zemdb, layer) =
        held.ok_or_else(|| JsError::new("no client is open: lock_hold runs first"))?;
    let started = wall()?;
    zemdb.shutdown().await.map_err(client("shutdown"))?;
    let ended = wall()?;
    let ops = layer.ops();
    let during: Vec<&Op> = ops.iter().filter(|op| op.at >= started).collect();
    let closed = |op: &Op, entry: &str| op.what == "close" && op.path.ends_with(entry);
    let room = during.iter().position(|op| closed(op, "/room_shut.wal"));
    let last = during
        .last()
        .ok_or_else(|| JsError::new("the shutdown touched no file"))?;
    check(room.is_some() && closed(last, "/client.lock"), || {
        format!("the shutdown did not close the room and then client.lock, last: {during:?}")
    })?;
    tell(run, "shutdown-last-file", last.at).await?;
    tell(run, "shutdown-ended", ended).await?;
    note(&format!(
        "lock_shutdown: client.lock closed {:.1} ms before the shutdown ended, after {} \
         operations of files",
        ended - last.at,
        during.len() - 1
    ));
    Ok(())
}

/// In the second page: the opening that waited opened once the first page shut down, at once,
/// with the lock after the last operation of a file of the shutdown, and found no file taken,
/// since the shutdown closed them before it released the lock. Its own shutdown, of a store that
/// waited in the queue of the lock, leaves the lock free once it returns: a request that does not
/// wait gets it.
#[wasm_bindgen]
pub async fn lock_wait_end(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "lock_wait_end", wait_end(&run)).await
}

async fn wait_end(run: &str) -> Result<(), JsError> {
    let (at, opened, layer) = finish(5000.0).await?;
    let zemdb = opened.map_err(|err| JsError::new(&format!("the opening failed: {err}")))?;
    let last_file = told(run, "shutdown-last-file").await?;
    let ended = told(run, "shutdown-ended").await?;
    let granted = layer
        .first()
        .ok_or_else(|| JsError::new("the opening touched no file"))?;
    check(granted >= last_file - SKEW_MS, || {
        format!(
            "the opening touched a file {:.1} ms before the last operation of a file of the \
             shutdown",
            last_file - granted
        )
    })?;
    check(granted - ended <= LATE_MS, || {
        format!("the lock came {:.1} ms after the shutdown", granted - ended)
    })?;
    layer.expect_order("lock_wait_end")?;
    let (taken, _) = layer.taken();
    check(taken == 0, || {
        format!(
            "after a shutdown, {taken} operations found a file taken: {:?}",
            layer.ops()
        )
    })?;
    note(&format!(
        "lock_wait_end: the lock came {:.1} ms after the last file of the shutdown and {:.1} ms \
         after it ended, and the opening, with its room, {:.1} ms after it",
        granted - last_file,
        granted - ended,
        at - ended
    ));
    zemdb.shutdown().await.map_err(client("shutdown"))?;
    let free = lock_is_free(&lock_name(&scenario(run, "held"))).await?;
    check(free, || {
        "the shutdown of a store that waited for the lock returned with the lock held".to_string()
    })
}

/// In the first page: [`MANY`] rooms open in `many`, with their store, until its Worker is
/// terminated.
#[wasm_bindgen]
pub async fn lock_many(run: String) -> Result<(), JsError> {
    let opened = async {
        let (metadata_store, engine) = rooms(&scenario(&run, "many"), &names("many", MANY)).await?;
        keep(metadata_store);
        keep(engine);
        Ok(())
    };
    within(LIMIT_MS, "lock_many", opened).await
}

/// In the second page: starts an opening of `many`, and of its rooms, that waits for the first
/// page.
#[wasm_bindgen]
pub async fn lock_many_start(run: String) -> Result<(), JsError> {
    let started = start_waiting(&run, "many", names("many", MANY), Vec::new());
    within(LIMIT_MS, "lock_many_start", started).await
}

/// In the second page, once the Worker of the first one was terminated with many handles open:
/// the opening opened, and its rooms, with all their rows.
#[wasm_bindgen]
pub async fn lock_many_end(_run: String) -> Result<(), JsError> {
    let ended = async {
        let zemdb = waited("lock_many_end").await?;
        zemdb.shutdown().await.map_err(client("shutdown"))
    };
    within(LIMIT_MS, "lock_many_end", ended).await
}

/// The rows of the room that compacts in `compaction` before its loop, so that a compaction takes
/// a while.
const COMPACTED: i64 = 1000;

/// In the first page: rooms open in `compaction`, with their store, and a loop in flight of a
/// write and a compaction in the room `compacting`, as the suite `engine` runs it, until its
/// Worker is terminated.
#[wasm_bindgen]
pub async fn lock_compaction(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "lock_compaction", compaction(&run)).await
}

async fn compaction(run: &str) -> Result<(), JsError> {
    let dir = scenario(run, "compaction");
    let (metadata_store, engine) = rooms(&dir, &names("compaction", 4)).await?;
    let room = room_id("compacting")?;
    let saved = metadata_store.save_room(&room, &metadata("users")?).await;
    saved.map_err(store("save_room"))?;
    keep(metadata_store);
    let failed_engine = |err: zemdb_storage::StorageError| JsError::new(&format!("{err}"));
    engine
        .open_room(&room, schema())
        .await
        .map_err(failed_engine)?;
    for first in (1..=COMPACTED).step_by(100) {
        let rows = (first..first + 100)
            .map(|key| SequencedOperation::new(key as u64, insert(key, &name(key))));
        let applied = engine.apply_batch(&room, rows.collect()).await;
        applied.map_err(failed_engine)?;
    }
    engine.compact_room(&room).await.map_err(failed_engine)?;
    let progress = Progress::start(run, "lock-compaction", COMPACTED as u64).await?;
    let next = Rc::new(Cell::new(COMPACTED + 1));
    // The acknowledged row is recorded as the next step starts, before its compaction.
    let compacting = Rc::new(Cell::new(false));
    in_flight(progress, 1, move || {
        let (engine, room) = (engine.clone(), room.clone());
        let (next, compacting) = (Rc::clone(&next), Rc::clone(&compacting));
        async move {
            if compacting.replace(true) {
                let compacted = engine.compact_room(&room).await;
                compacted.map_err(|err| JsError::new(&format!("compact_room: {err}")))?;
            }
            let key = next.get();
            let row = SequencedOperation::new(key as u64, insert(key, &name(key)));
            let applied = engine.apply_batch(&room, vec![row]).await;
            applied.map_err(|err| JsError::new(&format!("apply_batch: {err}")))?;
            next.set(key + 1);
            Ok(key as u64)
        }
    })
    .await
}

/// In the second page: starts an opening of `compaction`, and of its rooms, that waits for the
/// first page.
#[wasm_bindgen]
pub async fn lock_compaction_start(run: String) -> Result<(), JsError> {
    let also = vec!["compacting".to_string()];
    let started = start_waiting(&run, "compaction", names("compaction", 4), also);
    within(LIMIT_MS, "lock_compaction_start", started).await
}

/// In the second page, once the Worker of the first one was terminated in the middle of a
/// compaction: the opening opened, and its rooms, with all their rows, and the room that compacted
/// with every row acknowledged and at most the one in flight.
#[wasm_bindgen]
pub async fn lock_compaction_end(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "lock_compaction_end", compaction_end(&run)).await
}

async fn compaction_end(run: &str) -> Result<(), JsError> {
    let zemdb = waited("lock_compaction_end").await?;
    let acknowledged = Progress::read(run, "lock-compaction").await? as i64;
    check(acknowledged >= COMPACTED + STARTED as i64, || {
        format!("the loop recorded {acknowledged}: it had not started")
    })?;
    let room = zemdb.room(room_id("compacting")?).await;
    let room = room.map_err(client("the room compacting"))?;
    let status = room.status().await.map_err(client("status"))?;
    let head = status.head_seq.get() as i64;
    check(head == acknowledged || head == acknowledged + 1, || {
        format!("{acknowledged} rows were acknowledged, and the room opens at {head}")
    })?;
    expect_rows(&room, &first_rows(head)).await?;
    zemdb.shutdown().await.map_err(client("shutdown"))
}

/// In the first page: a room in `save`, with its store, and a loop in flight of saves of its
/// metadata, until its Worker is terminated.
#[wasm_bindgen]
pub async fn lock_save(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "lock_save", save(&run)).await
}

async fn save(run: &str) -> Result<(), JsError> {
    let (metadata_store, engine) = rooms(&scenario(run, "save"), &["saved".to_string()]).await?;
    keep(engine);
    let room = room_id("saved")?;
    let progress = Progress::start(run, "lock-save", 0).await?;
    let saving = Rc::new(metadata_store);
    let saves = Rc::new(Cell::new(1_u64));
    in_flight(progress, 1, move || {
        let (saving, room, saves) = (Rc::clone(&saving), room.clone(), Rc::clone(&saves));
        async move {
            let count = saves.get();
            let saved = metadata(&format!("users-{}", count % 2))?;
            let saved = saving.save_room(&room, &saved).await;
            saved.map_err(store("save_room"))?;
            saves.set(count + 1);
            Ok(count)
        }
    })
    .await
}

/// In the second page: starts an opening of `save`, and of its room, that waits for the first
/// page.
#[wasm_bindgen]
pub async fn lock_save_start(run: String) -> Result<(), JsError> {
    let started = start_waiting(&run, "save", vec!["saved".to_string()], Vec::new());
    within(LIMIT_MS, "lock_save_start", started).await
}

/// In the second page, once the Worker of the first one was terminated in the middle of a save of
/// the metadata: the opening opened, and its room, with all its rows.
#[wasm_bindgen]
pub async fn lock_save_end(run: String) -> Result<(), JsError> {
    let ended = async {
        let zemdb = waited("lock_save_end").await?;
        let saves = Progress::read(&run, "lock-save").await?;
        check(saves >= STARTED, || {
            format!("the loop recorded {saves} saves: it had not started")
        })?;
        zemdb.shutdown().await.map_err(client("shutdown"))
    };
    within(LIMIT_MS, "lock_save_end", ended).await
}

/// In the first page: a room in `deadline`, with its metadata, and then, without a store, the
/// lock of the directory and a handle of the browser on `client.lock`.
#[wasm_bindgen]
pub async fn lock_raw_hold(run: String) -> Result<(), JsError> {
    let held = async {
        raw_hold(&run, "deadline", "late").await?;
        // Where the WAL of another room would go: opening it fails, and not with the error of a
        // taken file.
        browser_dir(&scenario(&run, "deadline").join("room_broken.wal")).await?;
        Ok(())
    };
    within(LIMIT_MS, "lock_raw_hold", held).await
}

/// Makes the room `room` in the scenario `name`, closes it and its store, and holds the lock of
/// the directory and a handle of the browser on `client.lock`.
async fn raw_hold(run: &str, name: &str, room: &str) -> Result<(), JsError> {
    let dir = scenario(run, name);
    let (metadata_store, engine) = rooms(&dir, &[room.to_string()]).await?;
    let closed = engine.close_room(&room_id(room)?).await;
    closed.map_err(|err| JsError::new(&format!("close_room: {err}")))?;
    metadata_store.close().await;
    let lock = take_lock(&lock_name(&dir)).await?;
    let lock = lock.ok_or_else(|| JsError::new("the lock of the directory is taken"))?;
    RAW_LOCK.with(|held| *held.borrow_mut() = Some(lock));
    hold(&dir, "client.lock").await
}

/// In the second page: starts an opening of `deadline`, which waits for the lock that the first
/// page holds.
#[wasm_bindgen]
pub async fn lock_deadline_start(run: String) -> Result<(), JsError> {
    let started = async {
        let layer = Recorded::default();
        let opened = opening(&scenario(&run, "deadline"), &layer, true, Frames::offline())?;
        let job = async move { opened.await.map_err(|err| format!("{err:?}")) };
        start(layer, Box::pin(job), 300, true).await
    };
    within(LIMIT_MS, "lock_deadline_start", started).await
}

/// In the first page, a second after the opening of the second page started to wait: releases
/// the lock of `deadline`, and keeps `client.lock`, and tells when.
#[wasm_bindgen]
pub async fn lock_raw_release_lock(run: String) -> Result<(), JsError> {
    let released = async {
        sleep(1000).await?;
        let lock = RAW_LOCK.with(|held| held.borrow_mut().take());
        let lock = lock.ok_or_else(|| JsError::new("no lock is held: lock_raw_hold runs first"))?;
        let at = wall()?;
        lock.release().await?;
        tell(&run, "deadline-lock", at).await
    };
    within(LIMIT_MS, "lock_raw_release_lock", released).await
}

/// In the second page: the opening got the lock once the first page released it, and with
/// `client.lock` still taken, it gave `InUse` once the wait for the handles ended, counted from
/// the lock and not from the open; it asked only for `client.lock`, and released the lock.
#[wasm_bindgen]
pub async fn lock_deadline_end(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "lock_deadline_end", deadline_end(&run)).await
}

async fn deadline_end(run: &str) -> Result<(), JsError> {
    let (at, opened, layer) = finish(RELEASE_WAIT_MS + 3000.0).await?;
    let released = told(run, "deadline-lock").await?;
    let in_use =
        matches!(&opened, Err(err) if err.starts_with("InUse(") && err.contains("still taken"));
    check(in_use, || {
        let opened = opened.as_ref().map(|_| "a client");
        format!("with client.lock taken, the opening gave {opened:?}")
    })?;
    let after = at - released;
    check(
        (RELEASE_WAIT_MS - SKEW_MS..=RELEASE_WAIT_MS + LATE_MS).contains(&after),
        || format!("InUse came {after:.1} ms after the lock, not {RELEASE_WAIT_MS} ms"),
    )?;
    let ops = layer.ops();
    let asked = |op: &Op| op.what == "open_locked" && op.path.ends_with("/client.lock");
    let only_the_lock = ops.iter().enumerate().all(|(at, op)| {
        (at == 0 && op.what == "create_dir_all") || (asked(op) && op.outcome == Outcome::Taken)
    });
    check(only_the_lock && ops.len() > 2, || {
        format!("the opening touched {ops:?}")
    })?;
    let dir = scenario(run, "deadline");
    check(lock_is_free(&lock_name(&dir)).await?, || {
        "the store kept the lock of the directory after its open failed".to_string()
    })?;
    note(&format!(
        "lock_deadline_end: InUse came {after:.1} ms after the lock was released, with client.lock \
         asked for {} times",
        ops.len() - 1
    ));
    Ok(())
}

/// In the first page: lets `client.lock` of `deadline` go, and holds the lock file of its room.
#[wasm_bindgen]
pub async fn lock_raw_swap(run: String) -> Result<(), JsError> {
    let swapped = async {
        let_go("client.lock")?;
        hold(&scenario(&run, "deadline"), "room_late.lock").await
    };
    within(LIMIT_MS, "lock_raw_swap", swapped).await
}

/// In the second page: the client over `deadline` opens; a room whose WAL would go where there is
/// a directory fails at once, with an error that is not of a taken file, which is not tried again;
/// and the room whose lock file stays taken gives its own error once the wait for the handles
/// ended, and not `InUse`; the client goes on.
#[wasm_bindgen]
pub async fn lock_room_deadline(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "lock_room_deadline", room_deadline(&run)).await
}

async fn room_deadline(run: &str) -> Result<(), JsError> {
    let layer = Recorded::default();
    let started = wall()?;
    let zemdb = opening(&scenario(run, "deadline"), &layer, false, Frames::offline())?.await;
    let zemdb = zemdb.map_err(client("ZemdbClient::open"))?;
    let broke = wall()?;
    let broken = zemdb.room(room_id("broken")?).await;
    let broke = wall()? - broke;
    check(
        matches!(&broken, Err(ClientError::Storage(err)) if !err.contains("locked")),
        || {
            let broken = broken.as_ref().map(|_| "a room");
            format!("with a directory where its WAL goes, the room gave {broken:?}")
        },
    )?;
    check(broke <= LATE_MS, || {
        format!("the room whose WAL is a directory failed after {broke:.1} ms: it was tried again")
    })?;
    let refused = zemdb.room(room_id("late")?).await;
    let after = wall()? - started;
    check(
        matches!(&refused, Err(ClientError::Storage(err)) if err.contains("locked")),
        || {
            let refused = refused.as_ref().map(|_| "a room");
            format!("with its lock file taken, the room gave {refused:?}")
        },
    )?;
    check(
        (RELEASE_WAIT_MS - SKEW_MS..=RELEASE_WAIT_MS + LATE_MS).contains(&after),
        || format!("the room failed {after:.1} ms after the open, not {RELEASE_WAIT_MS} ms"),
    )?;
    let (taken, _) = layer.taken();
    note(&format!(
        "lock_room_deadline: the room whose WAL is a directory failed after {broke:.1} ms; the \
         room failed {after:.1} ms after the open, its lock file found taken {taken} times"
    ));
    zemdb.shutdown().await.map_err(client("shutdown"))
}

/// In the first page: lets the lock file of the room of `deadline` go.
#[wasm_bindgen]
pub async fn lock_raw_free(_run: String) -> Result<(), JsError> {
    let_go("room_late.lock").map(drop)
}

/// How long [`lock_room_retries`] holds each file, in milliseconds.
const HELD_MS: i32 = 300;

/// Holds the entry `entry` of `dir` with a handle of the browser, and lets it go after `ms`
/// milliseconds, in a task of the Worker: the cell then has when, on the clock of the pages.
async fn hold_for(dir: &Path, entry: &str, ms: i32) -> Result<Rc<Cell<f64>>, JsError> {
    hold(dir, entry).await?;
    let released = Rc::new(Cell::new(f64::NAN));
    let (at, entry) = (Rc::clone(&released), entry.to_string());
    wasm_bindgen_futures::spawn_local(async move {
        if sleep(ms).await.is_ok() {
            if let Ok(when) = let_go(&entry) {
                at.set(when);
            }
        }
    });
    Ok(released)
}

/// The newest generation of the file `name` in `dir`: the entry that the layer over the OPFS
/// opens.
async fn newest(dir: &Path, name: &str) -> Result<String, JsError> {
    let found = entries(&browser_dir(dir).await?).await?;
    let generation = |entry: &str| match entry.strip_prefix(name)? {
        "" => Some(0),
        rest => rest.strip_prefix('~')?.parse::<u64>().ok(),
    };
    let newest = found
        .iter()
        .filter_map(|entry| Some((generation(entry)?, entry)))
        .max();
    let newest = newest.map(|(_, entry)| entry.clone());
    newest.ok_or_else(|| JsError::new(&format!("{name} has no generation in {found:?}")))
}

/// Fails unless the operations `ops` found `entry` taken with `what`, and then had it soon after
/// it was let go at `released`; gives a line for the notes.
fn expect_wait(ops: &[Op], entry: &str, what: &str, released: f64) -> Result<String, JsError> {
    let suffix = format!("/{entry}");
    let ops: Vec<&Op> = ops
        .iter()
        .filter(|op| op.what == what && op.path.ends_with(&suffix))
        .collect();
    let taken = ops.iter().filter(|op| op.outcome == Outcome::Taken).count();
    let done = ops.iter().find(|op| op.outcome == Outcome::Done);
    let after = done.map_or(f64::NAN, |done| done.at - released);
    check(taken > 0 && (-SKEW_MS..=LATE_MS).contains(&after), || {
        format!("{entry}, let go at {released:.1}: {ops:?}")
    })?;
    Ok(format!(
        "{entry} taken {taken} times, had {after:.1} ms after it was let go"
    ))
}

/// In the first page, in `retries`, with a server that serves the room `fresh`: a handle of the
/// browser holds a file of the room for a moment, and the client tries it again until it is let
/// go, and then soon. Without metadata, the room is deleted first, with its lock file taken; its
/// registration fails, and leaves it empty. Once it registers, it saves its metadata and opens
/// its storage room, with its lock file taken. And closed, it opens again, with its snapshot
/// taken, the error of a taken file of the layer and not `RoomLocked`; with all its rows.
#[wasm_bindgen]
pub async fn lock_room_retries(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "lock_room_retries", room_retries(&run)).await
}

async fn room_retries(run: &str) -> Result<(), JsError> {
    let dir = scenario(run, "retries");
    let room = room_id("fresh")?;
    let frames = Frames::serving(&room, ROWS)?;
    let layer = Recorded::default();
    let zemdb = opening(&dir, &layer, false, frames.clone())?.await;
    let zemdb = zemdb.map_err(client("ZemdbClient::open"))?;
    let mut waits = Vec::new();

    frames.fail(ClientMessageKind::RegisterClient, true);
    let since = layer.ops().len();
    let released = hold_for(&dir, "room_fresh.lock", HELD_MS).await?;
    let deleted = zemdb.room(room.clone()).await;
    check(matches!(&deleted, Err(ClientError::Network(_))), || {
        let deleted = deleted.as_ref().map(|_| "a handle");
        format!("deleted, without a registration, the room gave {deleted:?}")
    })?;
    let ops = layer.ops();
    let line = expect_wait(
        &ops[since..],
        "room_fresh.lock",
        "open_locked",
        released.get(),
    )?;
    waits.push(format!("the deletion: {line}"));

    frames.fail(ClientMessageKind::RegisterClient, false);
    let since = layer.ops().len();
    let released = hold_for(&dir, "room_fresh.lock", HELD_MS).await?;
    let handle = zemdb.room(room.clone()).await;
    let handle = handle.map_err(client("the room, once it registers"))?;
    let ops = layer.ops();
    let line = expect_wait(
        &ops[since..],
        "room_fresh.lock",
        "open_locked",
        released.get(),
    )?;
    // Not deleted again: its metadata saved before its storage room is opened.
    let saved = ops[since..]
        .iter()
        .position(|op| op.what == "rename" && op.path.ends_with("/room_fresh.meta"));
    let removed = ops[since..]
        .iter()
        .any(|op| op.what == "remove" && op.path.contains("/room_fresh.meta"));
    check(saved.is_some() && !removed, || {
        format!("once it registers, the room did {:?}", &ops[since..])
    })?;
    waits.push(format!("the opening once it registers: {line}"));
    handle.sync().await.map_err(client("sync"))?;
    expect_rows(&handle, &first_rows(ROWS)).await?;

    handle.close().await.map_err(client("close"))?;
    let snapshot = newest(&dir, "room_fresh.snap").await?;
    let since = layer.ops().len();
    let released = hold_for(&dir, &snapshot, HELD_MS).await?;
    let handle = zemdb.room(room.clone()).await;
    let handle = handle.map_err(client("the room, opened again"))?;
    let ops = layer.ops();
    let line = expect_wait(
        &ops[since..],
        "room_fresh.snap",
        "open_read",
        released.get(),
    )?;
    waits.push(format!("the opening again ({snapshot}): {line}"));
    expect_rows(&handle, &first_rows(ROWS)).await?;
    note(&format!("lock_room_retries: {}", waits.join("; ")));
    zemdb.shutdown().await.map_err(client("shutdown"))
}

/// The files of `slow` that the first page holds for a moment, in the order it lets them go, each
/// with the operation of the opening that finds it taken.
const SLOW: [(&str, &str); 3] = [
    ("client.lock", "open_locked"),
    ("room_slow.meta.tmp", "create"),
    ("room_slow.lock", "open_locked"),
];

/// In the first page: a room in `slow`, with its metadata, and then, without a store, the lock of
/// the directory, and handles of the browser on `client.lock`, on the temporary file of the
/// metadata of the room and on its lock file.
#[wasm_bindgen]
pub async fn lock_slow_hold(run: String) -> Result<(), JsError> {
    let held = async {
        raw_hold(&run, "slow", "slow").await?;
        let dir = scenario(&run, "slow");
        for (entry, _) in &SLOW[1..] {
            hold(&dir, entry).await?;
        }
        Ok(())
    };
    within(LIMIT_MS, "lock_slow_hold", held).await
}

/// In the second page: starts an opening of `slow`, and of its room, which waits for the lock of
/// the directory that the first page holds, touching no file.
#[wasm_bindgen]
pub async fn lock_slow_start(run: String) -> Result<(), JsError> {
    let started = async {
        let layer = Recorded::default();
        let opened = opening(&scenario(&run, "slow"), &layer, true, Frames::offline())?;
        let job = async move {
            let zemdb = opened.await.map_err(|err| format!("{err:?}"))?;
            let rooms = ["slow".to_string()];
            open_rooms(&zemdb, &rooms).await.map_err(line)?;
            Ok(zemdb)
        };
        start(layer, Box::pin(job), 200, true).await
    };
    within(LIMIT_MS, "lock_slow_start", started).await
}

/// In the first page, as a Worker that ends: releases the lock of `slow`, and then lets its files
/// go, one each 300 ms, and tells when.
#[wasm_bindgen]
pub async fn lock_slow_release(run: String) -> Result<(), JsError> {
    let released = async {
        sleep(300).await?;
        let lock = RAW_LOCK.with(|held| held.borrow_mut().take());
        let lock =
            lock.ok_or_else(|| JsError::new("no lock is held: lock_slow_hold runs first"))?;
        let at = wall()?;
        lock.release().await?;
        tell(&run, "slow-lock", at).await?;
        for (entry, _) in SLOW {
            sleep(300).await?;
            let at = let_go(entry)?;
            tell(&run, &format!("slow-{entry}"), at).await?;
        }
        Ok(())
    };
    within(LIMIT_MS, "lock_slow_release", released).await
}

/// In the second page: the opening got the lock of `slow` soon after the first page released it,
/// and then waited for each file, asking again until the first page let it go, and then soon:
/// `client.lock` by the store, the temporary file of the metadata by the store, which saves them
/// again before it serves them, and the lock file of the room by the client, which opens the room
/// again; and the room opened, with all its rows.
#[wasm_bindgen]
pub async fn lock_slow_end(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "lock_slow_end", slow_end(&run)).await
}

async fn slow_end(run: &str) -> Result<(), JsError> {
    let (_, opened, layer) = finish(5000.0).await?;
    let zemdb = opened.map_err(|err| JsError::new(&format!("the opening failed: {err}")))?;
    layer.expect_order("lock_slow_end")?;
    let released = told(run, "slow-lock").await?;
    let granted = layer
        .first()
        .ok_or_else(|| JsError::new("the opening touched no file"))?;
    let after = granted - released;
    check((-SKEW_MS..=LATE_MS).contains(&after), || {
        format!("the opening touched a file {after:.1} ms after the lock was released")
    })?;
    let mut waits = vec![format!("the lock had {after:.1} ms after it was released")];
    let ops = layer.ops();
    for (entry, what) in SLOW {
        let released = told(run, &format!("slow-{entry}")).await?;
        waits.push(expect_wait(&ops, entry, what, released)?);
    }
    note(&format!("lock_slow_end: {}", waits.join("; ")));
    zemdb.shutdown().await.map_err(client("shutdown"))
}

/// In the first page: a client over `reload`, with the room `kept` and its rows, open across the
/// reload that follows.
#[wasm_bindgen]
pub async fn lock_reload_hold(run: String) -> Result<(), JsError> {
    let held = async {
        let room = room_id("kept")?;
        let frames = Frames::serving(&room, ROWS)?;
        let zemdb = crate::client::facade(&scenario(&run, "reload"), &frames, config()).await?;
        let handle = zemdb.room(room).await.map_err(client("room"))?;
        handle.sync().await.map_err(client("sync"))?;
        expect_rows(&handle, &first_rows(ROWS)).await?;
        keep((zemdb, frames, handle));
        Ok(())
    };
    within(LIMIT_MS, "lock_reload_hold", held).await
}

/// After the page reloaded with the client open: the new page opens it, with its store waiting for
/// the lock and for the handles of the Worker that ended, and no retries of the step; its room has
/// its rows.
#[wasm_bindgen]
pub async fn lock_after_reload(run: String) -> Result<(), JsError> {
    let reopened = async {
        let layer = Recorded::default();
        let zemdb = opening(&scenario(&run, "reload"), &layer, true, Frames::offline())?.await;
        let zemdb = zemdb.map_err(client("ZemdbClient::open after the reload"))?;
        open_rooms(&zemdb, &["kept".to_string()]).await?;
        layer.expect_order("lock_after_reload")?;
        note(&format!("lock_after_reload: {}", layer.waits()));
        zemdb.shutdown().await.map_err(client("shutdown"))
    };
    within(LIMIT_MS, "lock_after_reload", reopened).await
}
