//! The disk engine on a file layer that refuses what the Origin Private File System refuses, as a
//! spike on the OPFS found: moving or removing a file with a handle open, at the source or at the
//! destination, read-only handles included, and opening a file that another handle has open, as
//! `createSyncAccessHandle` refuses it (`None` for `open_locked` and `create_locked`, the error of
//! a taken file for `create` and `open_read`). It renames an open file as the layer on the OPFS
//! does: it closes the handle, moves the file and opens it again, and if it cannot open it again,
//! the handle is dead. Its paths are virtual, mapped to a real directory, and nothing exists at
//! them: an operation of the engine on its files that does not go through the layer fails. It can
//! also move a file as Safari moves one: a move of a file that another handle has open, or onto
//! one, goes through, and is noted.

use super::snapshot_with_rows;
use super::support::*;
use crate::disk::compactor::{absorbing_wal_path, compacting_wal_path};
use crate::fail_point;
use crate::files::{FileTaken, NativeFile, NativeFiles, RoomFile, RoomFiles};
use crate::{DiskStorageEngine, DiskStorageOptions, StorageEngine, StorageError};
use async_trait::async_trait;
use std::collections::{BTreeSet, HashMap};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use zemdb_core::{RoomId, SequenceNumber};

/// How a file was opened, so that it is opened the same way again after a move.
#[derive(Debug, Clone, Copy)]
enum Mode {
    Locked,
    Write,
    Read,
}

/// The handles open on each virtual path, what the layer refused, and every file opened or
/// created, with the operation that did it.
#[derive(Debug, Default)]
struct Handles {
    open: HashMap<PathBuf, usize>,
    refused: Vec<String>,
    opened: Vec<(PathBuf, &'static str)>,
    /// Each move of a file that another handle has open, at the source or at the destination,
    /// that the layer let go through as Safari does.
    moved_open: Vec<String>,
}

#[derive(Debug, Clone)]
struct OpfsLikeFiles {
    native: NativeFiles,
    virtual_root: PathBuf,
    real_root: PathBuf,
    handles: Arc<Mutex<Handles>>,
    /// Makes the next reopening after a move fail, as a reopening on the OPFS can.
    fail_reopen: Arc<AtomicBool>,
    /// Makes the next `create_locked` of a staged snapshot fail once it created the file, through
    /// the native layer, which fails one whose lock it cannot take for another reason than
    /// another handle.
    fail_staged_lock: Arc<AtomicBool>,
    /// Moves a file as Safari 27.2 moves one: a move, by path or through the handle, of a file
    /// that another handle has open goes through (here that handle follows the file, as a
    /// descriptor of Unix does; in Safari it goes on reading its content), and a move onto a file
    /// open replaces it.
    moves_as_safari: Arc<AtomicBool>,
}

impl OpfsLikeFiles {
    /// A layer whose virtual root is `dir/virtual`, mapped to `dir/real`.
    fn new(dir: &Path) -> Self {
        let real_root = dir.join("real");
        std::fs::create_dir(&real_root).unwrap();
        Self {
            native: NativeFiles,
            virtual_root: dir.join("virtual"),
            real_root,
            handles: Arc::default(),
            fail_reopen: Arc::default(),
            fail_staged_lock: Arc::default(),
            moves_as_safari: Arc::default(),
        }
    }

    /// The real path of the virtual `path`.
    fn real(&self, path: &Path) -> PathBuf {
        let relative = path
            .strip_prefix(&self.virtual_root)
            .unwrap_or_else(|_| panic!("{path:?} is outside the layer's root"));
        self.real_root.join(relative)
    }

    fn handles(&self) -> MutexGuard<'_, Handles> {
        self.handles.lock().unwrap()
    }

    fn refused(&self) -> Vec<String> {
        self.handles().refused.clone()
    }

    /// Fails with the error of a taken file, as the OPFS does, if `path` has more than `own`
    /// handles open.
    fn refuse_if_open(&self, what: &str, path: &Path, own: usize) -> io::Result<()> {
        let mut handles = self.handles();
        if handles.open.get(path).copied().unwrap_or(0) > own {
            let refusal = format!("NoModificationAllowedError: {what} {path:?}, open elsewhere");
            handles.refused.push(refusal.clone());
            return Err(FileTaken::error(refusal));
        }
        Ok(())
    }

    /// As [`refuse_if_open`](Self::refuse_if_open), for a move: where the layer moves as Safari
    /// does, it lets the move go through, and notes it.
    fn refuse_move_if_open(&self, what: &str, path: &Path, own: usize) -> io::Result<()> {
        if !self.moves_as_safari.load(Ordering::SeqCst) {
            return self.refuse_if_open(what, path, own);
        }
        let mut handles = self.handles();
        if handles.open.get(path).copied().unwrap_or(0) > own {
            handles
                .moved_open
                .push(format!("{what} {path:?}, open elsewhere"));
        }
        Ok(())
    }

    /// Whether opening `path` is refused, as `createSyncAccessHandle` refuses a file that another
    /// handle has open, with the refusal recorded.
    fn taken(&self, path: &Path) -> bool {
        self.refuse_if_open("cannot open", path, 0).is_err()
    }

    fn register(&self, native: NativeFile, path: &Path, mode: Mode) -> OpfsLikeFile {
        *self.handles().open.entry(path.to_path_buf()).or_default() += 1;
        OpfsLikeFile {
            native: Some(native),
            path: path.to_path_buf(),
            mode,
            layer: self.clone(),
        }
    }

    /// Opens the real file of `path` again as `mode` opened it.
    async fn reopen(&self, path: &Path, mode: Mode) -> io::Result<NativeFile> {
        let real = self.real(path);
        if self.fail_reopen.swap(false, Ordering::SeqCst) {
            return Err(io::Error::other("the file could not be opened again"));
        }
        match mode {
            Mode::Locked => self
                .native
                .open_locked(&real)
                .await?
                .ok_or_else(|| io::Error::other("the lock was taken while the file was closed")),
            Mode::Read => self.native.open_read(&real).await,
            Mode::Write => Err(io::Error::other(
                "a file created truncating is not reopened",
            )),
        }
    }
}

#[async_trait]
impl RoomFiles for OpfsLikeFiles {
    type File = OpfsLikeFile;

    async fn open_locked(&self, path: &Path) -> io::Result<Option<OpfsLikeFile>> {
        self.handles()
            .opened
            .push((path.to_path_buf(), "open_locked"));
        if self.taken(path) {
            return Ok(None);
        }
        let native = self.native.open_locked(&self.real(path)).await?;
        Ok(native.map(|native| self.register(native, path, Mode::Locked)))
    }

    /// Created before it is refused, as on the OPFS, which checks that the file is missing and
    /// then creates it, and only then opens it: the file is left created.
    async fn create_locked(&self, path: &Path) -> io::Result<Option<OpfsLikeFile>> {
        self.handles()
            .opened
            .push((path.to_path_buf(), "create_locked"));
        let real = self.real(path);
        let staged = real.to_string_lossy().contains(".snap.tmp.");
        if staged && self.fail_staged_lock.swap(false, Ordering::SeqCst) {
            fail_point::arm("lock", &real);
        }
        let native = self.native.create_locked(&real).await?;
        if self.taken(path) {
            return Ok(None);
        }
        Ok(native.map(|native| self.register(native, path, Mode::Locked)))
    }

    /// Refused before it empties the file, as on the OPFS, which empties it once it is open.
    async fn create(&self, path: &Path) -> io::Result<OpfsLikeFile> {
        self.handles().opened.push((path.to_path_buf(), "create"));
        self.refuse_if_open("cannot open", path, 0)?;
        let native = self.native.create(&self.real(path)).await?;
        Ok(self.register(native, path, Mode::Write))
    }

    async fn open_read(&self, path: &Path) -> io::Result<OpfsLikeFile> {
        self.handles()
            .opened
            .push((path.to_path_buf(), "open_read"));
        self.refuse_if_open("cannot open", path, 0)?;
        let native = self.native.open_read(&self.real(path)).await?;
        Ok(self.register(native, path, Mode::Read))
    }

    async fn exists(&self, path: &Path) -> io::Result<bool> {
        self.native.exists(&self.real(path)).await
    }

    async fn list(&self, dir: &Path, prefix: &str) -> io::Result<Vec<PathBuf>> {
        let found = self.native.list(&self.real(dir), prefix).await?;
        Ok(found
            .into_iter()
            .map(|real| {
                self.virtual_root
                    .join(real.strip_prefix(&self.real_root).unwrap())
            })
            .collect())
    }

    async fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.refuse_move_if_open("cannot move", from, 0)?;
        self.refuse_move_if_open("cannot move to", to, 0)?;
        self.native.rename(&self.real(from), &self.real(to)).await
    }

    async fn remove(&self, path: &Path) -> io::Result<()> {
        self.refuse_if_open("cannot remove", path, 0)?;
        self.native.remove(&self.real(path)).await
    }

    async fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        self.native.create_dir_all(&self.real(path)).await
    }

    async fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        self.native.sync_dir(&self.real(dir)).await
    }

    fn sync_dir_covers_earlier_changes(&self) -> bool {
        self.native.sync_dir_covers_earlier_changes()
    }
}

#[derive(Debug)]
struct OpfsLikeFile {
    /// `None` once the file could not be opened again after a move: the handle is dead.
    native: Option<NativeFile>,
    path: PathBuf,
    mode: Mode,
    layer: OpfsLikeFiles,
}

impl OpfsLikeFile {
    fn native(&self) -> io::Result<&NativeFile> {
        self.native
            .as_ref()
            .ok_or_else(|| io::Error::other("the handle was closed by a move"))
    }

    fn close(&mut self) {
        if self.native.take().is_some() {
            let mut handles = self.layer.handles();
            let open = handles.open.get_mut(&self.path).unwrap();
            *open -= 1;
            if *open == 0 {
                handles.open.remove(&self.path);
            }
        }
    }
}

impl Drop for OpfsLikeFile {
    fn drop(&mut self) {
        self.close();
    }
}

#[async_trait]
impl RoomFile for OpfsLikeFile {
    async fn read_at(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        self.native()?.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, bytes: Vec<u8>) -> io::Result<()> {
        self.native()?.write_at(offset, bytes).await
    }

    async fn size(&self) -> io::Result<u64> {
        self.native()?.size().await
    }

    async fn set_len(&self, len: u64) -> io::Result<()> {
        self.native()?.set_len(len).await
    }

    async fn sync_data(&self) -> io::Result<()> {
        self.native()?.sync_data().await
    }

    async fn sync_all(&self) -> io::Result<()> {
        self.native()?.sync_all().await
    }

    /// Closes the handle, moves the file and opens it again where it is (at `to`, unless the move
    /// failed). If it cannot be opened again, the handle is dead.
    async fn rename(&mut self, to: &Path) -> io::Result<()> {
        self.native()?;
        self.layer
            .refuse_move_if_open("cannot move", &self.path, 1)?;
        self.layer.refuse_move_if_open("cannot move to", to, 0)?;
        self.close();
        let layer = self.layer.clone();
        let moved = layer
            .native
            .rename(&layer.real(&self.path), &layer.real(to))
            .await;
        if moved.is_ok() {
            self.path = to.to_path_buf();
        }
        let native = match layer.reopen(&self.path, self.mode).await {
            Ok(native) => native,
            Err(err) => return Err(moved.err().unwrap_or(err)),
        };
        *layer.handles().open.entry(self.path.clone()).or_default() += 1;
        self.native = Some(native);
        moved
    }
}

/// Checks that `result` is the error of a taken file.
fn assert_taken<T: std::fmt::Debug>(result: io::Result<T>) {
    assert!(
        matches!(&result, Err(err) if FileTaken::is(err)),
        "{result:?}"
    );
}

/// Opens a file of `layer` at `path`, which exists, as `mode`.
async fn open_as(layer: &OpfsLikeFiles, path: &Path, mode: Mode) -> OpfsLikeFile {
    match mode {
        Mode::Locked => layer.open_locked(path).await.unwrap().unwrap(),
        Mode::Write => layer.create(path).await.unwrap(),
        Mode::Read => layer.open_read(path).await.unwrap(),
    }
}

#[tokio::test]
async fn the_layer_refuses_to_move_or_remove_a_file_with_a_handle_open() {
    let dir = tempfile::tempdir().unwrap();
    let layer = OpfsLikeFiles::new(dir.path());
    let (a, b) = (layer.virtual_root.join("a"), layer.virtual_root.join("b"));
    drop(layer.create(&a).await.unwrap());
    drop(layer.create(&b).await.unwrap());

    for mode in [Mode::Locked, Mode::Write, Mode::Read] {
        let handle = open_as(&layer, &a, mode).await;
        assert_taken(layer.rename(&a, &b).await);
        assert_taken(layer.rename(&b, &a).await);
        assert_taken(layer.remove(&a).await);
        drop(handle);
        layer.rename(&a, &b).await.unwrap();
        layer.rename(&b, &a).await.unwrap();
    }
    assert_eq!(layer.refused().len(), 9);
    layer.remove(&a).await.unwrap();
    assert!(!layer.exists(&a).await.unwrap() && !layer.exists(&b).await.unwrap());
    assert!(!layer.virtual_root.exists());
}

/// A file that a handle has open is not opened again, as `createSyncAccessHandle` refuses it:
/// `open_locked` and `create_locked` give `None`, `create` and `open_read` the error of a taken
/// file, and nothing changes what the file holds.
#[tokio::test]
async fn the_layer_refuses_a_second_handle_on_a_file() {
    let dir = tempfile::tempdir().unwrap();
    let layer = OpfsLikeFiles::new(dir.path());
    let a = layer.virtual_root.join("a");
    for mode in [Mode::Locked, Mode::Write, Mode::Read] {
        std::fs::write(layer.real(&a), b"held").unwrap();
        let file = open_as(&layer, &a, mode).await;
        if let Mode::Write = mode {
            file.write_at(0, b"held".to_vec()).await.unwrap();
        }
        assert!(layer.open_locked(&a).await.unwrap().is_none(), "{mode:?}");
        assert_taken(layer.open_read(&a).await);
        assert_taken(layer.create(&a).await);
        // It exists, which `create_locked` finds first.
        let created = layer.create_locked(&a).await.map(drop);
        assert!(
            matches!(&created, Err(err) if err.kind() == io::ErrorKind::AlreadyExists),
            "{mode:?}: {created:?}"
        );
        // Read once the handle is closed: on Windows, another handle cannot read a locked file.
        drop(file);
        assert_eq!(std::fs::read(layer.real(&a)).unwrap(), b"held", "{mode:?}");
        drop(layer.open_locked(&a).await.unwrap().unwrap());
    }
    assert_eq!(layer.refused().len(), 9);
}

/// A file created between the check of `create_locked` and its opening, as on the OPFS, where
/// another handle can take it there, is `None`, and is left created: here, a handle whose file was
/// removed outside the layer. Only on Unix: on Windows a file removed with a handle open stays,
/// pending deletion, until the handle closes, and nothing can create it again meanwhile.
#[cfg(unix)]
#[tokio::test]
async fn the_layer_refuses_a_second_handle_on_a_file_that_create_locked_created() {
    let dir = tempfile::tempdir().unwrap();
    let layer = OpfsLikeFiles::new(dir.path());
    let a = layer.virtual_root.join("a");
    drop(layer.create(&a).await.unwrap());
    let reader = layer.open_read(&a).await.unwrap();
    std::fs::remove_file(layer.real(&a)).unwrap();
    assert!(layer.create_locked(&a).await.unwrap().is_none());
    assert!(layer.real(&a).exists(), "the file is left created");
    drop(reader);
    assert_eq!(layer.refused().len(), 1);
}

#[tokio::test]
async fn the_layer_renames_an_open_file_by_closing_moving_and_reopening_it() {
    let dir = tempfile::tempdir().unwrap();
    let layer = OpfsLikeFiles::new(dir.path());
    let (a, b) = (layer.virtual_root.join("a"), layer.virtual_root.join("b"));
    let mut file = layer.open_locked(&a).await.unwrap().unwrap();
    file.write_at(0, b"wal".to_vec()).await.unwrap();

    // Another handle at the destination refuses the move.
    drop(layer.create(&b).await.unwrap());
    let reader = layer.open_read(&b).await.unwrap();
    assert_taken(file.rename(&b).await);
    drop(reader);
    assert_eq!(layer.refused().len(), 1);

    file.rename(&b).await.unwrap();
    assert!(!layer.exists(&a).await.unwrap());
    assert_eq!(file.read_at(0, 3).await.unwrap(), b"wal");
    let native = layer.native.open_locked(&layer.real(&b)).await.unwrap();
    assert!(native.is_none(), "reopened without its lock");

    // A move that fails opens the file again where it was.
    let nowhere = layer.virtual_root.join("missing").join("c");
    assert!(file.rename(&nowhere).await.is_err());
    assert_eq!(file.read_at(0, 3).await.unwrap(), b"wal");
    let native = layer.native.open_locked(&layer.real(&b)).await.unwrap();
    assert!(native.is_none(), "reopened without its lock");
    assert_eq!(layer.refused().len(), 1);

    // A reopening that fails leaves the handle dead: every later operation fails.
    layer.fail_reopen.store(true, Ordering::SeqCst);
    assert!(file.rename(&a).await.is_err());
    assert!(layer.real(&a).exists() && !layer.real(&b).exists());
    assert!(file.read_at(0, 3).await.is_err());
    assert!(file.write_at(0, b"lost".to_vec()).await.is_err());
    assert!(file.rename(&b).await.is_err());
    assert_eq!(std::fs::read(layer.real(&a)).unwrap(), b"wal");
}

/// A disk engine on `layer`, with its data directory under the layer's root, that compacts only
/// when asked to.
fn engine_on(layer: &OpfsLikeFiles) -> DiskStorageEngine<OpfsLikeFiles> {
    let options = DiskStorageOptions::new(layer.virtual_root.join("data")).auto_compact(false);
    DiskStorageEngine::with_files(options, layer.clone()).unwrap()
}

async fn open_on(layer: &OpfsLikeFiles, room: &RoomId) -> DiskStorageEngine<OpfsLikeFiles> {
    let engine = engine_on(layer);
    engine.open_room(room, schema()).await.unwrap();
    engine
}

async fn reopen_on(
    engine: DiskStorageEngine<OpfsLikeFiles>,
    layer: &OpfsLikeFiles,
    room: &RoomId,
) -> DiskStorageEngine<OpfsLikeFiles> {
    engine.close_room(room).await.unwrap();
    drop(engine);
    open_on(layer, room).await
}

/// How the engine opens or creates each of its files: the lock file and the WAL with their
/// lock, creating them if missing; the fresh WAL of a rotation and the staged snapshots with their
/// lock, never adopting a file; the copy of an absorption truncating; the snapshot and the rotated
/// WAL for reading.
fn expected_opening(path: &Path) -> &'static [&'static str] {
    let name = path.file_name().unwrap().to_str().unwrap();
    if name.ends_with(".lock") {
        &["open_locked"]
    } else if name.ends_with(".wal") {
        &["open_locked", "create_locked"]
    } else if name.contains(".snap.tmp.") {
        &["create_locked"]
    } else if name.ends_with(".wal.compacting.tmp") {
        &["create"]
    } else if name.ends_with(".snap") || name.ends_with(".wal.compacting") {
        &["open_read"]
    } else {
        panic!("the engine opened {path:?}")
    }
}

/// Closes `room` and checks that the layer refused nothing, that no handle is left open, that
/// every file was opened as `expected_opening` says, that nothing exists at a virtual path, and
/// that the room's directory holds its lock file, its snapshot and its WAL, and nothing else.
async fn assert_clean(
    engine: DiskStorageEngine<OpfsLikeFiles>,
    layer: &OpfsLikeFiles,
    room: &RoomId,
) {
    engine.close_room(room).await.unwrap();
    let expected: BTreeSet<PathBuf> = [
        engine.lock_file_path(room),
        engine.snap_file_path(room),
        engine.wal_file_path(room),
    ]
    .iter()
    .map(|path| layer.real(path))
    .collect();
    let data_dir = layer.real(&layer.virtual_root.join("data"));
    drop(engine);

    assert_eq!(layer.refused(), Vec::<String>::new());
    assert!(
        layer.handles().open.is_empty(),
        "{:?}",
        layer.handles().open
    );
    for (path, operation) in &layer.handles().opened {
        assert!(
            expected_opening(path).contains(operation),
            "{path:?} opened with {operation}"
        );
    }
    assert!(!layer.virtual_root.exists());
    let found: BTreeSet<PathBuf> = std::fs::read_dir(data_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(found, expected);
}

#[tokio::test]
async fn compaction_runs_on_a_layer_that_fails_like_the_opfs() {
    let dir = tempfile::tempdir().unwrap();
    let layer = OpfsLikeFiles::new(dir.path());
    let room = RoomId::new("opfs-compaction").unwrap();
    let engine = open_on(&layer, &room).await;

    apply_range(&engine, &room, 1..=5).await;
    engine.compact_room(&room).await.unwrap();
    apply_range(&engine, &room, 6..=8).await;
    engine.compact_room(&room).await.unwrap();
    apply_range(&engine, &room, 9..=9).await;

    let engine = reopen_on(engine, &layer, &room).await;
    assert_rows(&engine, &room, 9).await;
    assert_clean(engine, &layer, &room).await;
}

/// A compaction that finds the rotated WAL of a failed one absorbs the active WAL into it,
/// also after an absorption that failed writing or renaming its copy.
#[tokio::test]
async fn absorption_runs_on_a_layer_that_fails_like_the_opfs() {
    let dir = tempfile::tempdir().unwrap();
    let layer = OpfsLikeFiles::new(dir.path());
    let room = RoomId::new("opfs-absorption").unwrap();
    let engine = open_on(&layer, &room).await;
    let wal_path = engine.wal_file_path(&room);

    apply_range(&engine, &room, 1..=5).await;
    fail_compaction_leaving_compacting_wal(&engine, &room).await;
    apply_range(&engine, &room, 6..=10).await;
    for point in ["compaction.absorb_write", "compaction.absorb_rename"] {
        fail_point::arm(point, &wal_path);
        assert!(engine.compact_room(&room).await.is_err(), "{point}");
        assert!(
            !layer.real(&absorbing_wal_path(&wal_path)).exists(),
            "{point}"
        );
    }
    engine.compact_room(&room).await.unwrap();
    assert!(!layer.real(&compacting_wal_path(&wal_path)).exists());
    apply_range(&engine, &room, 11..=11).await;

    let engine = reopen_on(engine, &layer, &room).await;
    assert_rows(&engine, &room, 11).await;
    assert_clean(engine, &layer, &room).await;
}

/// The two rollbacks of a rotation whose fresh WAL cannot be created: the rotated WAL is renamed
/// back with its handle, over a file found in the fresh WAL's place too, and a rollback that
/// fails leaves the room failed until it is reopened.
#[tokio::test]
async fn rotation_rollbacks_run_on_a_layer_that_fails_like_the_opfs() {
    let dir = tempfile::tempdir().unwrap();
    let layer = OpfsLikeFiles::new(dir.path());
    let room = RoomId::new("opfs-rollbacks").unwrap();
    let engine = open_on(&layer, &room).await;
    let wal_path = engine.wal_file_path(&room);
    let compacting = layer.real(&compacting_wal_path(&wal_path));

    apply_range(&engine, &room, 1..=5).await;
    fail_point::arm("compaction.rotate_open", &wal_path);
    assert!(engine.compact_room(&room).await.is_err());
    assert!(!compacting.exists());
    apply_range(&engine, &room, 6..=7).await;

    let mut renamed = fail_point::arm_pause("compaction.rotate_renamed", &wal_path);
    let compaction = {
        let (engine, room) = (engine.clone(), room.clone());
        tokio::spawn(async move { engine.compact_room(&room).await })
    };
    tokio::time::timeout(Duration::from_secs(10), renamed.reached())
        .await
        .expect("the rotation renames the WAL");
    std::fs::write(layer.real(&wal_path), vec![0xFF; 4096]).unwrap();
    renamed.release();
    let result = compaction.await.unwrap();
    assert!(
        matches!(&result, Err(StorageError::Io(err)) if err.kind() == io::ErrorKind::AlreadyExists),
        "{result:?}"
    );
    assert!(!compacting.exists());
    apply_range(&engine, &room, 8..=10).await;

    fail_point::arm("compaction.rotate_open", &wal_path);
    fail_point::arm("compaction.rotate_rollback", &wal_path);
    assert!(engine.compact_room(&room).await.is_err());
    assert_room_failed(&engine, &room, 11).await;

    let engine = reopen_on(engine, &layer, &room).await;
    assert_rows(&engine, &room, 10).await;
    apply_range(&engine, &room, 11..=11).await;
    engine.compact_room(&room).await.unwrap();
    let engine = reopen_on(engine, &layer, &room).await;
    assert_rows(&engine, &room, 11).await;
    assert_clean(engine, &layer, &room).await;
}

/// `apply_snapshot` installs a snapshot over a room with a rotated WAL left behind, after an
/// install whose rename failed.
#[tokio::test]
async fn snapshot_install_runs_on_a_layer_that_fails_like_the_opfs() {
    let dir = tempfile::tempdir().unwrap();
    let layer = OpfsLikeFiles::new(dir.path());
    let room = RoomId::new("opfs-install").unwrap();
    let engine = open_on(&layer, &room).await;
    let wal_path = engine.wal_file_path(&room);
    apply_range(&engine, &room, 1..=5).await;
    fail_compaction_leaving_compacting_wal(&engine, &room).await;
    apply_range(&engine, &room, 6..=7).await;

    let snapshot = snapshot_with_rows(&room, 1, 20).await;
    let head = SequenceNumber::from(20u64);
    fail_point::arm("apply_snapshot.rename", &wal_path);
    let result = engine
        .apply_snapshot(&room, schema(), snapshot.clone().into(), head)
        .await;
    assert!(result.is_err(), "{result:?}");
    assert!(staged_snapshot_files(&layer.real(&layer.virtual_root.join("data"))).is_empty());

    engine
        .apply_snapshot(&room, schema(), snapshot.into(), head)
        .await
        .unwrap();
    assert!(!layer.real(&compacting_wal_path(&wal_path)).exists());
    apply_range(&engine, &room, 21..=21).await;

    let engine = reopen_on(engine, &layer, &room).await;
    assert_rows(&engine, &room, 21).await;
    assert_clean(engine, &layer, &room).await;
}

/// Opening a room recovers it from compactions interrupted before their snapshot, after it and
/// while staging it, and from the files a crash leaves behind.
#[tokio::test]
async fn recovery_of_interrupted_compactions_runs_on_a_layer_that_fails_like_the_opfs() {
    let dir = tempfile::tempdir().unwrap();
    let layer = OpfsLikeFiles::new(dir.path());
    let room = RoomId::new("opfs-recovery").unwrap();
    let engine = open_on(&layer, &room).await;
    let (snap_path, wal_path) = (engine.snap_file_path(&room), engine.wal_file_path(&room));

    apply_range(&engine, &room, 1..=5).await;
    fail_compaction_leaving_compacting_wal(&engine, &room).await;
    apply_range(&engine, &room, 6..=8).await;
    let staged = layer.real(&snap_path).with_extension("snap.tmp.crashed");
    std::fs::write(&staged, b"partial").unwrap();
    std::fs::write(layer.real(&absorbing_wal_path(&wal_path)), b"partial").unwrap();
    let engine = reopen_on(engine, &layer, &room).await;
    assert_rows(&engine, &room, 8).await;
    assert!(!staged.exists());

    apply_range(&engine, &room, 9..=10).await;
    fail_point::arm("compaction.cleanup", &wal_path);
    assert!(engine.compact_room(&room).await.is_err());
    assert!(layer.real(&compacting_wal_path(&wal_path)).exists());
    let engine = reopen_on(engine, &layer, &room).await;
    assert_rows(&engine, &room, 10).await;

    apply_range(&engine, &room, 11..=12).await;
    fail_point::arm("snapshot.stage_write", &snap_path);
    assert!(engine.compact_room(&room).await.is_err());
    let engine = reopen_on(engine, &layer, &room).await;
    assert_rows(&engine, &room, 12).await;
    assert_clean(engine, &layer, &room).await;
}

/// A staged snapshot whose `create_locked` fails once it created the file (taking its lock, for
/// another reason than another handle) is removed, as one whose lock another handle holds: the
/// compaction fails, and the next one goes on.
#[tokio::test]
async fn a_staged_snapshot_whose_lock_fails_is_removed() {
    let dir = tempfile::tempdir().unwrap();
    let layer = OpfsLikeFiles::new(dir.path());
    let room = RoomId::new("opfs-staged-lock").unwrap();
    let engine = open_on(&layer, &room).await;
    apply_range(&engine, &room, 1..=5).await;

    layer.fail_staged_lock.store(true, Ordering::SeqCst);
    let compacted = engine.compact_room(&room).await;
    assert!(
        matches!(compacted, Err(StorageError::Io(_))),
        "{compacted:?}"
    );
    assert!(!layer.fail_staged_lock.load(Ordering::SeqCst));
    let data_dir = layer.real(&layer.virtual_root.join("data"));
    assert_eq!(staged_snapshot_files(&data_dir), Vec::<String>::new());

    engine.compact_room(&room).await.unwrap();
    let engine = reopen_on(engine, &layer, &room).await;
    assert_rows(&engine, &room, 5).await;
    assert_clean(engine, &layer, &room).await;
}

/// `delete_room` removes the files of a room by path with no handle open on them, those of an
/// interrupted compaction too, and the room opens again empty.
#[tokio::test]
async fn delete_room_runs_on_a_layer_that_fails_like_the_opfs() {
    let dir = tempfile::tempdir().unwrap();
    let layer = OpfsLikeFiles::new(dir.path());
    let room = RoomId::new("opfs-delete").unwrap();
    let engine = open_on(&layer, &room).await;
    let (snap_path, wal_path) = (engine.snap_file_path(&room), engine.wal_file_path(&room));
    apply_range(&engine, &room, 1..=5).await;
    engine.compact_room(&room).await.unwrap();
    apply_range(&engine, &room, 6..=8).await;
    fail_compaction_leaving_compacting_wal(&engine, &room).await;
    apply_range(&engine, &room, 9..=10).await;
    engine.close_room(&room).await.unwrap();
    std::fs::write(
        layer.real(&snap_path).with_extension("snap.tmp.crashed"),
        b"partial",
    )
    .unwrap();
    std::fs::write(layer.real(&absorbing_wal_path(&wal_path)), b"partial").unwrap();

    engine.delete_room(&room).await.unwrap();
    let data_dir = layer.real(&layer.virtual_root.join("data"));
    let left: Vec<PathBuf> = std::fs::read_dir(data_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(left, [layer.real(&engine.lock_file_path(&room))]);
    engine.open_room(&room, schema()).await.unwrap();
    assert_rows(&engine, &room, 0).await;
    assert_clean(engine, &layer, &room).await;
}

/// A removal the layer refuses, as the OPFS refuses that of a file with a handle open, is returned
/// by `delete_room`, and the room opens at a prefix of its log.
#[tokio::test]
async fn delete_room_returns_a_removal_the_layer_refuses() {
    let dir = tempfile::tempdir().unwrap();
    let layer = OpfsLikeFiles::new(dir.path());
    let room = RoomId::new("opfs-refused-delete").unwrap();
    let engine = open_on(&layer, &room).await;
    apply_range(&engine, &room, 1..=5).await;
    fail_compaction_leaving_compacting_wal(&engine, &room).await;
    apply_range(&engine, &room, 6..=8).await;
    engine.close_room(&room).await.unwrap();

    let compacting_path = compacting_wal_path(&engine.wal_file_path(&room));
    let held = layer.open_read(&compacting_path).await.unwrap();
    let result = engine.delete_room(&room).await;
    assert!(matches!(result, Err(StorageError::Io(_))), "{result:?}");
    drop(held);
    engine.open_room(&room, schema()).await.unwrap();
    assert_rows(&engine, &room, 5).await;
}

/// A rotation whose move succeeds and whose reopening fails leaves the WAL's handle dead, as on
/// the OPFS: the rotation fails, without marking the room as failed, and readers still see every
/// acknowledged row; the next write fails on the dead handle and marks the room as failed; closing
/// it gives the error of its sync; and the room reopens with every row, from `.wal.compacting`.
#[tokio::test]
async fn a_rotation_that_leaves_a_dead_handle_loses_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let layer = OpfsLikeFiles::new(dir.path());
    let room = RoomId::new("opfs-dead-handle").unwrap();
    let engine = open_on(&layer, &room).await;
    let wal_path = engine.wal_file_path(&room);
    apply_range(&engine, &room, 1..=5).await;

    layer.fail_reopen.store(true, Ordering::SeqCst);
    let compacted = engine.compact_room(&room).await;
    assert!(compacted.is_err(), "{compacted:?}");
    assert!(layer.real(&compacting_wal_path(&wal_path)).exists());
    assert!(!layer.real(&wal_path).exists());
    assert_rows(&engine, &room, 5).await;
    let written = engine.apply_batch(&room, vec![insert(6)]).await;
    assert!(matches!(written, Err(StorageError::Io(_))), "{written:?}");
    assert_room_failed(&engine, &room, 6).await;
    let closed = engine.close_room(&room).await;
    assert!(matches!(closed, Err(StorageError::Io(_))), "{closed:?}");
    assert!(matches!(
        engine.get_head_seq(&room).await,
        Err(StorageError::RoomNotFound(_))
    ));
    drop(engine);

    let engine = open_on(&layer, &room).await;
    assert_rows(&engine, &room, 5).await;
    apply_range(&engine, &room, 6..=7).await;
    engine.compact_room(&room).await.unwrap();
    let engine = reopen_on(engine, &layer, &room).await;
    assert_rows(&engine, &room, 7).await;
    assert_clean(engine, &layer, &room).await;
}

/// The rollback of a rotation whose fresh WAL cannot be created moves the WAL back, and if its
/// reopening fails, the handle is dead and the room is marked as failed: it reopens with every
/// acknowledged row.
#[tokio::test]
async fn a_rollback_that_leaves_a_dead_handle_marks_the_room_failed() {
    let dir = tempfile::tempdir().unwrap();
    let layer = OpfsLikeFiles::new(dir.path());
    let room = RoomId::new("opfs-dead-rollback").unwrap();
    let engine = open_on(&layer, &room).await;
    let wal_path = engine.wal_file_path(&room);
    apply_range(&engine, &room, 1..=5).await;

    fail_point::arm("compaction.rotate_open", &wal_path);
    // The rotation moves the WAL and reopens it; the rollback moves it back and cannot reopen it.
    let mut renamed = fail_point::arm_pause("compaction.rotate_renamed", &wal_path);
    let compaction = {
        let (engine, room) = (engine.clone(), room.clone());
        tokio::spawn(async move { engine.compact_room(&room).await })
    };
    tokio::time::timeout(Duration::from_secs(10), renamed.reached())
        .await
        .expect("the rotation renames the WAL");
    layer.fail_reopen.store(true, Ordering::SeqCst);
    renamed.release();
    let compacted = compaction.await.unwrap();
    assert!(compacted.is_err(), "{compacted:?}");
    assert!(layer.real(&wal_path).exists());
    assert!(!layer.real(&compacting_wal_path(&wal_path)).exists());
    assert_room_failed(&engine, &room, 6).await;
    let closed = engine.close_room(&room).await;
    assert!(matches!(closed, Err(StorageError::Io(_))), "{closed:?}");
    drop(engine);

    let engine = open_on(&layer, &room).await;
    assert_rows(&engine, &room, 5).await;
    apply_range(&engine, &room, 6..=6).await;
    let engine = reopen_on(engine, &layer, &room).await;
    assert_rows(&engine, &room, 6).await;
    assert_clean(engine, &layer, &room).await;
}

/// With a layer that moves a file as Safari 27.2 moves one (a move of a file that another handle
/// has open goes through, and so does one onto a file open, which it replaces), the engine never
/// asks for such a move. (a) Its cycle (compactions, an absorption that fails as it writes and as
/// it renames its copy, the rollback of a rotation, a snapshot installed over a `.wal.compacting`
/// left behind, a compaction cut while it stages its snapshot, and the recovery as it reopens)
/// moves no file open, at the source or at the destination. (b) With a handle left open by another
/// instance (as one of a terminated Worker that the browser has not released yet) on each file of
/// the room that an opening reads or removes (`.snap`, `.wal.compacting`, `.wal.compacting.tmp`
/// and a staged snapshot), the opening fails with the error of a taken file, which the client
/// retries while it waits for the handles of the Worker that ended, with nothing moved and the
/// files that hold data unchanged, and once it is released, it opens with every row. So what
/// Safari moves that the other browsers refuse to is never reached.
#[tokio::test]
async fn the_engine_moves_no_open_file_also_with_a_layer_that_moves_it_as_safari_does() {
    let dir = tempfile::tempdir().unwrap();
    let layer = OpfsLikeFiles::new(dir.path());
    layer.moves_as_safari.store(true, Ordering::SeqCst);
    let room = RoomId::new("opfs-safari").unwrap();
    let engine = open_on(&layer, &room).await;
    let (snap_path, wal_path) = (engine.snap_file_path(&room), engine.wal_file_path(&room));

    // (a) The cycle of the engine.
    apply_range(&engine, &room, 1..=5).await;
    engine.compact_room(&room).await.unwrap();
    apply_range(&engine, &room, 6..=8).await;
    fail_compaction_leaving_compacting_wal(&engine, &room).await;
    apply_range(&engine, &room, 9..=10).await;
    for point in ["compaction.absorb_write", "compaction.absorb_rename"] {
        fail_point::arm(point, &wal_path);
        assert!(engine.compact_room(&room).await.is_err(), "{point}");
    }
    engine.compact_room(&room).await.unwrap();
    apply_range(&engine, &room, 11..=12).await;
    fail_point::arm("compaction.rotate_open", &wal_path);
    assert!(engine.compact_room(&room).await.is_err());
    apply_range(&engine, &room, 13..=13).await;
    fail_compaction_leaving_compacting_wal(&engine, &room).await;
    let snapshot = snapshot_with_rows(&room, 1, 20).await;
    let head = SequenceNumber::from(20u64);
    engine
        .apply_snapshot(&room, schema(), snapshot.into(), head)
        .await
        .unwrap();
    apply_range(&engine, &room, 21..=21).await;
    fail_point::arm("snapshot.stage_write", &snap_path);
    assert!(engine.compact_room(&room).await.is_err());
    let engine = reopen_on(engine, &layer, &room).await;
    assert_rows(&engine, &room, 21).await;
    engine.close_room(&room).await.unwrap();
    drop(engine);
    assert_eq!(layer.refused(), Vec::<String>::new());
    assert_eq!(layer.handles().moved_open, Vec::<String>::new());

    // (b) A handle left open on each file that an opening reads or removes.
    let compacting = compacting_wal_path(&wal_path);
    let absorbing = absorbing_wal_path(&wal_path);
    let staged = snap_path.with_extension("snap.tmp.dead");
    let data_dir = layer.real(&layer.virtual_root.join("data"));
    let with_data = [&snap_path, &wal_path, &compacting].map(|path| layer.real(path));
    let data = || {
        file_contents(&data_dir)
            .into_iter()
            .filter(|(name, _)| with_data.iter().any(|path| path.ends_with(name)))
            .collect::<Vec<_>>()
    };
    let mut last = 21;
    for held in [&snap_path, &compacting, &absorbing, &staged] {
        let engine = open_on(&layer, &room).await;
        apply_range(&engine, &room, last + 1..=last + 2).await;
        fail_compaction_leaving_compacting_wal(&engine, &room).await;
        apply_range(&engine, &room, last + 3..=last + 3).await;
        last += 3;
        engine.close_room(&room).await.unwrap();
        drop(engine);
        for temporary in [&absorbing, &staged] {
            let file = layer.create(temporary).await.unwrap();
            file.write_at(0, b"partial".to_vec()).await.unwrap();
        }
        let before = data();
        assert_eq!(before.len(), 3, "{before:?}");

        let lingering = layer.open_read(held).await.unwrap();
        let engine = engine_on(&layer);
        let opened = engine.open_room(&room, schema()).await;
        assert!(
            matches!(&opened, Err(StorageError::Io(err)) if FileTaken::is(err)),
            "{held:?}: {opened:?}"
        );
        drop(lingering);
        assert_eq!(data(), before, "{held:?}");
        engine.open_room(&room, schema()).await.unwrap();
        assert_rows(&engine, &room, last).await;
        engine.close_room(&room).await.unwrap();
    }
    assert_eq!(layer.handles().moved_open, Vec::<String>::new());
}
