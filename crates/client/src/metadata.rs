use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt::{self, Debug};
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use zemdb_core::{RoomId, Schema, SchemaId};
use zemdb_storage::files::{FileTaken, PlatformFiles, RoomFile, RoomFiles};

use crate::directory_lock::{self, DirectoryLock};
use crate::dispatch::{Cut, Granted};
use crate::rt::{self, MaybeSend};
use crate::ClientConcurrencyBounds;

/// How long, since a store took the lock of its directory, the handles of a Worker that ended
/// may still hold the files of the directory, which the store and the client wait for: the
/// browsers released them some 10 to 200 ms after the lock, where they were measured.
const RELEASE_WAIT: Duration = Duration::from_secs(5);

/// How often a file that the handles of a Worker that ended still hold is tried again.
const RETRY_EVERY: Duration = Duration::from_millis(10);

/// The metadata of the replica of a room, which describe all of its data.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoomMetadata {
    /// The incarnation of the room the replica belongs to, from `Registered`.
    pub room_incarnation: u128,
    /// The id of the schema the replica is opened with.
    pub schema_id: SchemaId,
    /// The schema the replica is opened with.
    pub schema: Schema,
}

/// Where a client keeps its durable metadata: the device id and the metadata of each room.
/// `Send + Sync`, except in WebAssembly ([`ClientConcurrencyBounds`]).
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
pub trait MetadataStore: Debug + ClientConcurrencyBounds {
    /// Takes the store for a client until [`close`](Self::close), and returns the device id,
    /// generating and saving one the first time. If another client holds the store, it fails with
    /// the error of a taken store ([`StoreTaken`]), which nothing else gives: the client makes it
    /// `ClientError::InUse`. An error reading the device id is an error, never a missing id.
    async fn open(&self) -> io::Result<u128>;

    /// How much longer a file of the directory of the store that is taken may be one that the
    /// handles of a client that ended have not released yet: the client tries the opening of a
    /// storage room again while it lasts, if a file of the room is taken (`RoomLocked`, or the
    /// error of a taken file of the file layer). Zero by default, and natively; in WebAssembly a
    /// [`FileMetadata`] waits for a few seconds since it took the lock of its directory. A store
    /// that wraps a `FileMetadata` gives what it gives, or the client does not try its rooms again.
    fn taken_wait(&self) -> Duration {
        Duration::ZERO
    }

    /// Releases the store, so that another client can open it, once its operations in progress
    /// ended.
    async fn close(&self);

    /// The metadata of `room_id`, or `None` if it has none. An error reading them is an error,
    /// never missing metadata. While the store is open, from [`open`](Self::open) to
    /// [`close`](Self::close), what it serves is as durable as the store keeps its metadata, also
    /// after a save or a removal of them that failed; a store that is not open serves what it
    /// reads, without that guarantee.
    async fn room(&self, room_id: &RoomId) -> io::Result<Option<RoomMetadata>>;

    /// Replaces the metadata of `room_id`, durably and atomically.
    async fn save_room(&self, room_id: &RoomId, metadata: &RoomMetadata) -> io::Result<()>;

    /// Removes the metadata of `room_id`, durably, with what a cut save left. Removing missing
    /// metadata succeeds.
    async fn remove_room(&self, room_id: &RoomId) -> io::Result<()>;
}

/// The metadata in files of a directory, through a file layer: any directory, also the data
/// directory of a disk engine, next to its files and with names it does not use.
///
/// - `client.lock`, whose exclusive lock the store holds while it is open;
/// - `client.meta`, the device id;
/// - `room_{id}.meta`, the metadata of a room.
///
/// In WebAssembly the store holds, while it is open, a Web Lock of the global scope (of its
/// Worker, or of its page), named after the directory, which it takes before it touches any file
/// of it, also before it creates it: a store whose directory another holds fails at once with the
/// error of a taken store, touching no file, or, with `FileMetadata::wait`, waits in the queue of
/// the lock until the other releases it. Once it has the lock, the files may still be held for a
/// moment by the handles of the Worker that held it before and ended, which the browser releases
/// after the lock: for a few seconds since it took the lock ([`MetadataStore::taken_wait`]), it
/// asks for `client.lock` every few milliseconds, touching no other file until it has it, and
/// tries each operation again while it fails with the error of a taken file. If `client.lock`
/// stays taken, the open fails with the error of a taken store. The lock is released once the
/// open fails, once the store closes, once it is dropped, and once its Worker ends.
///
/// A `.meta` file is JSON followed by a line with its CRC32, and is replaced atomically through
/// a temporary file (`.meta.tmp`), synced before it is renamed over the file. A file that does
/// not verify counts as missing. A temporary file is never read: the next save replaces it, and
/// removing the metadata of its room removes it.
///
/// While the store is open, the metadata of a room are durable before they are served: the
/// first time since the store opened, and after a save or a removal of them that failed, at any
/// step. Where a sync of the directory makes durable what already happened
/// (`sync_dir_covers_earlier_changes`), as on the file system of the process, the store syncs
/// the directory and its parent when it opens, and the directory before it serves a room after
/// a failure. Where it does not, as on the Origin Private File System, it saves again what it
/// reads before it serves it, and repeats a removal that failed, serving no metadata. If it
/// cannot, reading the room fails, so the room does not open.
///
/// Each operation runs in a task of its own, which runs to its end even if its caller stops
/// waiting, after the operations before it: none lands after a later one, and the lock of
/// `client.lock` is released only once the last one ended. One that tries a taken file again
/// holds off `close` through all its attempts, so that none runs after it.
#[derive(Debug)]
pub struct FileMetadata<F: RoomFiles = PlatformFiles> {
    files: Arc<F>,
    dir: PathBuf,
    state: Arc<tokio::sync::Mutex<State<F>>>,
    /// While the store is open, until when the handles of a Worker that ended may still hold the
    /// files of its directory: in WebAssembly, for a while since it took the lock of its
    /// directory; natively, never.
    released_by: Mutex<Option<rt::Instant>>,
    /// Whether an open waits for the lock of the directory, in WebAssembly.
    wait: bool,
    /// What makes the next open stop waiting for the lock of the directory, in WebAssembly.
    cut: Mutex<Option<Cut>>,
    /// What the next open tells once it has the lock of the directory, in WebAssembly.
    granted: Mutex<Option<Granted>>,
    /// Held for reading by each operation through all its attempts, and by an open from the lock
    /// of the directory until the store keeps it, and for writing by `close`, which so waits for
    /// them, also for one between two attempts.
    in_flight: tokio::sync::RwLock<()>,
}

/// What the operations of a [`FileMetadata`] share, under the lock each one holds while it runs
/// in its task.
#[derive(Debug)]
struct State<F: RoomFiles> {
    /// The handle of `client.lock` and the lock of the directory while the store is open, the
    /// handle closed first.
    lock: Option<(F::File, DirectoryLock)>,
    /// What the store knows of the metadata of each room since it opened, by the name of their
    /// file, which holds while it is open. Those of a room it knows nothing of are durable where
    /// a sync of the directory makes durable what already happened, since the open synced it;
    /// elsewhere, they are served for the first time.
    rooms: HashMap<String, Known>,
}

/// What a [`FileMetadata`] knows of the metadata of a room. A save or a removal marks them failed
/// before its first step, and durable once it succeeded, in its task, which runs to its end even
/// if its caller stopped waiting: an error at any step, or a panic, leaves them marked failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Known {
    /// Saved, removed or made durable since the store opened.
    Durable,
    /// A save of them failed.
    SaveFailed,
    /// A removal of them failed.
    RemovalFailed,
}

/// The lock of the [`State`] of a [`FileMetadata`], which an operation holds in its task.
type Held<F> = tokio::sync::OwnedMutexGuard<State<F>>;

impl FileMetadata {
    /// The metadata in `dir`, on the file layer of the platform (`PlatformFiles`, that of
    /// `DiskStorageEngine::new`): natively the file system of the process, and in WebAssembly the
    /// Origin Private File System, where `dir` is relative to its root.
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self::with_files(dir, PlatformFiles::default())
    }
}

impl<F: RoomFiles> FileMetadata<F> {
    /// The metadata in `dir`, through `files`. In WebAssembly the lock of the directory is named
    /// after `dir` as the layer over the Origin Private File System resolves it, whatever
    /// `files`: a path that that layer refuses (an absolute one, say) fails the open, before
    /// anything is touched.
    pub fn with_files(dir: impl Into<PathBuf>, files: F) -> Self {
        let state = State {
            lock: None,
            rooms: HashMap::new(),
        };
        Self {
            files: Arc::new(files),
            dir: dir.into(),
            state: Arc::new(tokio::sync::Mutex::new(state)),
            released_by: Mutex::default(),
            wait: false,
            cut: Mutex::default(),
            granted: Mutex::default(),
            in_flight: tokio::sync::RwLock::default(),
        }
    }

    /// The store, whose open, if `wait`, waits in the queue of the lock of its directory for the
    /// tab that holds it to release it, instead of failing at once (off by default). Dropping the
    /// open while it waits takes it out of the queue.
    #[cfg(target_arch = "wasm32")]
    pub fn wait(mut self, wait: bool) -> Self {
        self.wait = wait;
        self
    }

    /// The store, whose next open stops waiting for the lock of its directory once `cut` ends:
    /// it leaves the queue of the lock, and fails with the error of a taken store once the browser
    /// took its request out of the queue, or released the lock that it gave it meanwhile. An open
    /// that got the lock goes on. So a dispatcher cuts the open of its client with a `Shutdown`.
    #[cfg(target_arch = "wasm32")]
    pub fn stop_waiting(mut self, cut: Cut) -> Self {
        self.cut = Mutex::new(Some(cut));
        self
    }

    /// The store, whose next open tells `granted` once it has the lock of its directory, before
    /// it touches any file of it: so a dispatcher knows that the directory is of its tab.
    #[cfg(target_arch = "wasm32")]
    pub fn on_locked(mut self, granted: Granted) -> Self {
        self.granted = Mutex::new(Some(granted));
        self
    }

    /// Until when the handles of a Worker that ended may still hold the files of the directory.
    fn released_by(&self) -> std::sync::MutexGuard<'_, Option<rt::Instant>> {
        self.released_by
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Runs `op` on the files, the directory and the state of the store in a task of its own,
    /// once the operations before it ended: the task holds the state until `op` ends.
    async fn run<T, Fut>(&self, op: impl FnOnce(Arc<F>, PathBuf, Held<F>) -> Fut) -> io::Result<T>
    where
        T: MaybeSend + 'static,
        Fut: Future<Output = io::Result<T>> + MaybeSend + 'static,
    {
        let state = Arc::clone(&self.state).lock_owned().await;
        let task = rt::spawn(op(Arc::clone(&self.files), self.dir.clone(), state));
        task.await
            .map_err(|err| io::Error::other(format!("Metadata task failed: {err}")))?
    }

    /// Runs `op` as [`run`](Self::run) does, and again while it fails with the error of a taken
    /// file that the handles of a Worker that ended may still hold: each time in a task of its
    /// own, so that the operations of other rooms run in between.
    async fn run_released<T, Fut>(
        &self,
        op: impl Fn(Arc<F>, PathBuf, Held<F>) -> Fut,
    ) -> io::Result<T>
    where
        T: MaybeSend + 'static,
        Fut: Future<Output = io::Result<T>> + MaybeSend + 'static,
    {
        let _in_flight = self.in_flight.read().await;
        released(|| *self.released_by(), FileTaken::is, || self.run(&op)).await
    }
}

/// What `attempt` gives, tried again every few milliseconds while it fails with an error that
/// `taken` says is of a file taken, until the instant that `until` gives (never, with `None`).
pub(crate) async fn released<T, E, Fut>(
    until: impl Fn() -> Option<rt::Instant>,
    taken: impl Fn(&E) -> bool,
    mut attempt: impl FnMut() -> Fut,
) -> Result<T, E>
where
    Fut: Future<Output = Result<T, E>>,
{
    loop {
        match attempt().await {
            Err(err) if taken(&err) && until().is_some_and(|until| rt::now() < until) => {
                rt::sleep(RETRY_EVERY).await;
            }
            done => return done,
        }
    }
}

/// The error of a store that another client holds, which [`MetadataStore::open`] gives: an
/// [`io::Error`] of kind [`io::ErrorKind::ResourceBusy`] that wraps this type, and
/// [`StoreTaken::is`] recognizes it, as `Client::open` does, which makes it `ClientError::InUse`.
/// Another error of that kind is not this one.
#[derive(Debug)]
pub struct StoreTaken {
    message: String,
}

impl StoreTaken {
    /// The error of a taken store, with `message`, which says what holds it.
    pub fn error(message: impl Into<String>) -> io::Error {
        let message = message.into();
        io::Error::new(io::ErrorKind::ResourceBusy, Self { message })
    }

    /// Whether `err` is the error of a taken store.
    pub fn is(err: &io::Error) -> bool {
        err.get_ref().is_some_and(|inner| inner.is::<Self>())
    }
}

impl fmt::Display for StoreTaken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for StoreTaken {}

/// The name of the metadata file of `room_id`.
fn room_file(room_id: &RoomId) -> String {
    format!("room_{room_id}.meta")
}

/// The value saved in the file `name` of `dir`, or `None` if there is none or it does not verify.
async fn read<T: DeserializeOwned>(
    files: &impl RoomFiles,
    dir: &Path,
    name: &str,
) -> io::Result<Option<T>> {
    let file = match files.open_read(&dir.join(name)).await {
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        file => file?,
    };
    let len = usize::try_from(file.size().await?).map_err(io::Error::other)?;
    let bytes = file.read_at(0, len).await?;
    Ok(verified_json(&bytes).and_then(|json| serde_json::from_str(json).ok()))
}

/// Replaces the file `name` of `dir` with `value`.
async fn write(
    files: &impl RoomFiles,
    dir: &Path,
    name: &str,
    value: &impl Serialize,
) -> io::Result<()> {
    let mut bytes = serde_json::to_vec(value)?;
    let crc = crc32fast::hash(&bytes);
    bytes.extend_from_slice(format!("\ncrc32:{crc:08x}\n").as_bytes());
    let tmp = dir.join(format!("{name}.tmp"));
    let file = files.create(&tmp).await?;
    file.write_at(0, bytes).await?;
    file.sync_all().await?;
    // A file is renamed by path with no handle open (the Origin Private File System refuses to
    // move one that has).
    drop(file);
    files.rename(&tmp, &dir.join(name)).await?;
    files.sync_dir(dir).await
}

/// Removes the file `name` of `dir` and its temporary file, if they are there.
async fn remove(files: &impl RoomFiles, dir: &Path, name: &str) -> io::Result<()> {
    for path in [dir.join(name), dir.join(format!("{name}.tmp"))] {
        match files.remove(&path).await {
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            removed => removed?,
        }
    }
    files.sync_dir(dir).await
}

/// The error of a taken store for `err`, if it is the error of a taken file that `client.lock` of
/// `dir` gave: at once, natively, or still once `until` came, in WebAssembly.
fn taken_store(err: io::Error, dir: &Path, until: Option<rt::Instant>) -> io::Error {
    let dir = dir.display();
    match (FileTaken::is(&err), until) {
        (false, _) => err,
        (true, None) => StoreTaken::error(format!("{dir} is held by another client")),
        (true, Some(_)) => StoreTaken::error(format!(
            "{dir}: client.lock is still taken {} s after the lock of the directory",
            RELEASE_WAIT.as_secs()
        )),
    }
}

/// The content of `client.meta`.
#[derive(Serialize, Deserialize)]
struct Device {
    device_id: u128,
}

/// The device id that `client.meta` of `dir` keeps, generated and saved if there is none.
async fn device(files: &impl RoomFiles, dir: &Path) -> io::Result<u128> {
    if let Some(device) = read::<Device>(files, dir, "client.meta").await? {
        return Ok(device.device_id);
    }
    let device_id = rt::random_uuid();
    write(files, dir, "client.meta", &Device { device_id }).await?;
    Ok(device_id)
}

#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
impl<F: RoomFiles> MetadataStore for FileMetadata<F> {
    async fn open(&self) -> io::Result<u128> {
        let cut = self.cut.lock().ok().and_then(|mut cut| cut.take());
        let granted = self
            .granted
            .lock()
            .ok()
            .and_then(|mut granted| granted.take());
        let (directory, taken_at) =
            directory_lock::lock(&self.dir, self.wait, cut, granted).await?;
        // Once it has the lock, a close waits until the store keeps it, or released it.
        let _opening = self.in_flight.read().await;
        let until = taken_at.and_then(|taken_at| taken_at.checked_add(RELEASE_WAIT));
        // The task holds the lock of the directory until it ends, after its last operation, also
        // if its caller stopped waiting, and gives it back with what the open gave.
        let (directory, opened) = self
            .run(move |files, dir, mut state| async move {
                let opened = async {
                    files.create_dir_all(&dir).await?;
                    let path = dir.join("client.lock");
                    let lock = released(
                        || until,
                        FileTaken::is,
                        || async {
                            let lock = files.open_locked(&path).await?;
                            lock.ok_or_else(|| FileTaken::error("client.lock is taken"))
                        },
                    );
                    let lock = lock.await.map_err(|err| taken_store(err, &dir, until))?;
                    // Where it does, this sync makes durable what the operations before this
                    // open left, those that failed included, before anything is served, and so
                    // does the sync of the parent for the entry of the directory, whose creation
                    // may not have been synced; elsewhere, each room is saved again the first
                    // time it is served. So the store forgets its failures, which another store
                    // over the same directory never knew.
                    for synced in [Some(dir.as_path()), dir.parent()].into_iter().flatten() {
                        files.sync_dir(synced).await?;
                    }
                    state.rooms.clear();
                    let device_id = released(|| until, FileTaken::is, || device(&*files, &dir));
                    Ok((lock, device_id.await?))
                };
                Ok((directory, opened.await))
            })
            .await?;
        match opened {
            Ok((lock, device_id)) => {
                self.state.lock().await.lock = Some((lock, directory));
                *self.released_by() = until;
                Ok(device_id)
            }
            Err(err) => {
                directory.release().await;
                Err(err)
            }
        }
    }

    /// Waits for the operations in progress, also for one that tries a taken file again, which
    /// holds `close` off through all its attempts (at most until the wait for the handles of a
    /// Worker that ended is over): none of its attempts runs after `close`, once another client
    /// may hold the directory. Waits too for an open that has the lock of the directory, until it
    /// opened the store or released the lock, but not for one that waits for the lock in its
    /// queue, which opens the store once it gets it. Then closes `client.lock`, releases the lock
    /// of the directory and, in WebAssembly, waits until the browser released it.
    async fn close(&self) {
        let _closing = self.in_flight.write().await;
        let mut state = self.state.lock().await;
        *self.released_by() = None;
        if let Some((lock, directory)) = state.lock.take() {
            drop(lock);
            directory.release().await;
        }
    }

    fn taken_wait(&self) -> Duration {
        let until = *self.released_by();
        until.map_or(Duration::ZERO, |until| {
            until.saturating_duration_since(rt::now())
        })
    }

    async fn room(&self, room_id: &RoomId) -> io::Result<Option<RoomMetadata>> {
        let name = room_file(room_id);
        self.run_released(|files, dir, mut state| {
            let name = name.clone();
            async move {
                let known = state.rooms.get(&name).copied();
                let metadata = if files.sync_dir_covers_earlier_changes() {
                    if known.is_some_and(|known| known != Known::Durable) {
                        files.sync_dir(&dir).await?;
                    }
                    read(&*files, &dir, &name).await?
                } else if known == Some(Known::RemovalFailed) {
                    remove(&*files, &dir, &name).await?;
                    None
                } else {
                    let metadata = read::<RoomMetadata>(&*files, &dir, &name).await?;
                    let unknown = known != Some(Known::Durable);
                    if let Some(metadata) = metadata.as_ref().filter(|_| unknown) {
                        write(&*files, &dir, &name, metadata).await?;
                    }
                    metadata
                };
                state.rooms.insert(name, Known::Durable);
                Ok(metadata)
            }
        })
        .await
    }

    async fn save_room(&self, room_id: &RoomId, metadata: &RoomMetadata) -> io::Result<()> {
        let name = room_file(room_id);
        self.run_released(|files, dir, mut state| {
            let (name, metadata) = (name.clone(), metadata.clone());
            async move {
                state.rooms.insert(name.clone(), Known::SaveFailed);
                write(&*files, &dir, &name, &metadata).await?;
                state.rooms.insert(name, Known::Durable);
                Ok(())
            }
        })
        .await
    }

    async fn remove_room(&self, room_id: &RoomId) -> io::Result<()> {
        let name = room_file(room_id);
        self.run_released(|files, dir, mut state| {
            let name = name.clone();
            async move {
                state.rooms.insert(name.clone(), Known::RemovalFailed);
                remove(&*files, &dir, &name).await?;
                state.rooms.insert(name, Known::Durable);
                Ok(())
            }
        })
        .await
    }
}

/// The JSON of a file written by [`FileMetadata`], or `None` if it is not UTF-8 or its CRC32
/// line is missing or does not match.
fn verified_json(bytes: &[u8]) -> Option<&str> {
    let text = std::str::from_utf8(bytes).ok()?.strip_suffix('\n')?;
    let (json, crc) = text.rsplit_once("\ncrc32:")?;
    (crc == format!("{:08x}", crc32fast::hash(json.as_bytes()))).then_some(json)
}

/// The metadata in memory, for a client over a `MemoryStorageEngine`: they last as long as the
/// store, which has a new device id each time it is opened.
#[derive(Debug, Default)]
pub struct MemoryMetadata {
    rooms: Mutex<HashMap<RoomId, RoomMetadata>>,
}

#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
impl MetadataStore for MemoryMetadata {
    async fn open(&self) -> io::Result<u128> {
        Ok(rt::random_uuid())
    }

    async fn close(&self) {}

    async fn room(&self, room_id: &RoomId) -> io::Result<Option<RoomMetadata>> {
        let rooms = self.rooms.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(rooms.get(room_id).cloned())
    }

    async fn save_room(&self, room_id: &RoomId, metadata: &RoomMetadata) -> io::Result<()> {
        let mut rooms = self.rooms.lock().unwrap_or_else(PoisonError::into_inner);
        rooms.insert(room_id.clone(), metadata.clone());
        Ok(())
    }

    async fn remove_room(&self, room_id: &RoomId) -> io::Result<()> {
        let mut rooms = self.rooms.lock().unwrap_or_else(PoisonError::into_inner);
        rooms.remove(room_id);
        Ok(())
    }
}

#[cfg(all(test, target_arch = "wasm32"))]
#[path = "tests/metadata.rs"]
mod tests;
