//! FUSE frontend of tierfs.
//!
//! [`TierFs`] implements `fuser::Filesystem`. The namespace and attributes
//! come from a [`MetaStore`], file contents go through the tier engine
//! ([`Engine`], implemented by `tierfs_tier::Tier` with the `real-tier`
//! feature), and the policy of new paths comes from a [`PolicyResolver`].
//!
//! Each FUSE operation has an `op_*` method that returns a `Result`. The
//! `Filesystem` impl only converts arguments and replies, so the tests drive
//! the `op_*` methods directly without a mount.
//!
//! Unlinking the last name of a file that is still open does not delete it:
//! the file moves to the hidden directory `/.tierfs-unlinked/<ino>` (silly
//! rename), so reads, writes and `fstat` through the open handles keep
//! working. The last release unlinks it there. `TierFs::new` purges what a
//! crash left in that directory. The directory is hidden from `lookup` and
//! from `readdir` of the root, and its name is reserved in the root.
//!
//! Blob deletion and handle release run on a background thread, so unlink,
//! rename and release reply at once even when the engine has to wait for an
//! upload or fetch of the blob to stop.
//!
//! Lock order: `ns` (namespace changes) before `files` (open handles and
//! silly-rename state). Neither is held across a call into the engine that
//! can block on a fetch or upload: blob deletion is queued for the reaper
//! while `ns` is held, and if the reaper is gone, the inline fallback runs
//! only after `ns` is released.
//!
//! `fallocate` reserves L1 space instead of allocating it; see
//! [`TierFs::op_fallocate`].
//!
//! A read of an evicted file is served by range, from L2 or through the
//! chunks of a running fetch it needs, and the engine decides on its own
//! when to fetch the whole blob into L1 (see the admission rule in
//! `tierfs-tier`). An
//! open for writing fetches nothing: the first write to an evicted file
//! fetches it and fails with `ENOSPC` if it does not fit into the free L1
//! space. The engine may evict a file that is open for reading; its
//! handles go on reading from L2, so this crate needs no invalidation for
//! it.
//!
//! Kernel page cache: with [`TierFs::with_keep_cache`], open and create
//! reply with `FOPEN_KEEP_CACHE`, so the kernel keeps the cached pages of a
//! file across opens. That is only correct while every content change
//! either goes through the kernel's write path or invalidates the cache.
//! The one change that does neither is the shared copy of
//! `copy_file_range` ([`TierFs::op_copy_file_range`]): it points the
//! destination at another blob. After it, the destination inode goes to
//! the invalidation thread, which calls `inval_inode` on the notifier set
//! through [`NotifierSlot`]. The other paths need no invalidation:
//! - Writes, truncation (`setattr` with a size, also `O_TRUNC`, which the
//!   kernel sends as `setattr` because tierfs does not ask for
//!   `FUSE_ATOMIC_O_TRUNC`), `fallocate` and the copy through the handles in
//!   `copy_file_range` are requests from the kernel, which updates or drops
//!   its pages and size for the affected range itself.
//! - Copy on write, `make_private`, reservations, uploads, fetches and
//!   eviction move bytes between blobs or layers but keep the content.
//! - Silly rename, rename and link change names, not the inode's content.
//! - The engine's `refresh_ino` is not called by this crate.
//! - Inode numbers are never reused, so a new file cannot inherit the
//!   cached pages of a deleted one.
//!
//! The invalidation runs on its own thread, not in the request handler:
//! `inval_inode` waits for page locks, and a page lock can be held by a read
//! request that waits for a reply from the very worker thread that would
//! send the notification. It never runs with `ns` or `files` held. It can
//! reach the kernel before or after the reply. Either way the kernel itself
//! drops its pages of the copied range after the reply. The notification
//! covers the rest: the size (a large copy is answered in several replies)
//! and pages that a concurrent writer filled while the share ran.
//!
//! With [`TierFs::with_metrics`], every handled operation is counted in
//! `tierfs_fuse_ops_total` (errors also in `tierfs_fuse_errors_total`), and
//! written bytes in `tierfs_write_bytes_total` by the policy the file had
//! when it was opened.
//!
//! Known gaps of the draft:
//! - Truncation (`O_TRUNC` or `truncate`) to another size is a write, so
//!   the engine fetches the whole blob into L1 first if it was evicted, and
//!   copies it first if it is shared (copy on write), even to truncate to 0.
//!   If the evicted blob does not fit into the free L1 space, the
//!   truncation fails with `ENOSPC`, like any write to such a file. A
//!   truncation to the size the file has opens nothing
//!   ([`Engine::keep_len`]). `init` does not ask for `FUSE_ATOMIC_O_TRUNC`:
//!   the kernel opens the file without `O_TRUNC` and then sends the
//!   truncation as a setattr without a file handle (it passes no file for
//!   `ATTR_OPEN`), which takes the same path.
//! - An open counts as in use from the moment `op_open` starts. An unlink
//!   that the kernel sends after its path lookup for that open but before
//!   the FUSE open request arrives still deletes the file; the open then
//!   fails with `ENOENT`.
//! - Rename over a target that is open moves the target to the hidden
//!   directory first, then renames: between the two steps the target name
//!   does not exist (POSIX wants rename to be atomic).
//! - `create` makes the metadata entry and then opens it. If the open fails,
//!   the entry is unlinked again, but for that short window another process
//!   can see (and open) a file the creator never got.
//! - A write to a `copy_file_range` destination by another process while the
//!   share runs can be lost: the destination's old blob is replaced by the
//!   source's.
//! - `readdir` offsets are positions, not cookies: "." is 0, ".." is 1, and
//!   entry `i` of `MetaStore::readdir` is `i + 2`. If entries are added or
//!   removed between two `readdir` calls on the same open directory, the
//!   second call can skip or repeat entries.
//! - `copy_file_range` treats a length of `MAX_COPY_REPLY` or more as "the
//!   whole file"; see [`TierFs::op_copy_file_range`].
//! - The write metrics use the policy of a file at open time. A rename
//!   while the file is open does not change the label of later writes.

mod engine;

pub use engine::{Engine, EngineHandle};

use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, SystemTime};

use fuser::{
    CopyFileRangeFlags, Errno, FileAttr, FileHandle, FileType, Filesystem, FopenFlags, Generation,
    INodeNo, InitFlags, KernelConfig, LockOwner, MountOption, OpenAccMode, OpenFlags, Owner,
    RenameFlags, ReplyAttr, ReplyCreate, ReplyData, ReplyDirectory, ReplyEmpty, ReplyEntry,
    ReplyOpen, ReplyStatfs, ReplyWrite, Request, SessionACL, TimeOrNow, WriteFlags,
};
use log::{debug, error, info, warn};
use tierfs_core::{
    fs_space, Attr, BlobId, Error, FileKind, Ino, MetaStore, NewNode, Policy, PolicyResolver,
    Result, SetAttr, ROOT_INO,
};
use tierfs_metrics::{FuseOp, Metrics};

/// Attribute and entry TTL given to the kernel.
const TTL: Duration = Duration::from_secs(1);

/// Block size reported by `statfs` and `stat`.
const BLOCK_SIZE: u64 = 4096;

/// How often a create on an `upload_early` path tries to set the early flag
/// before it fails (with 10, 20 and 40 ms between the tries, without the
/// namespace lock).
const RETAG_TRIES: u32 = 4;

/// Largest byte count one `copy_file_range` reply reports. The FUSE reply
/// carries a u32, and the kernel clamps the request length to
/// `UINT_MAX & PAGE_MASK`, so a whole-file copy of a large file arrives with
/// this length.
const MAX_COPY_REPLY: u64 = u32::MAX as u64 & !(BLOCK_SIZE - 1);

/// Name of the hidden directory in the root that holds unlinked files that
/// are still open.
pub const UNLINKED_DIR: &str = ".tierfs-unlinked";

/// Chunk size for copies through the handles.
const COPY_CHUNK: usize = 1 << 20;

/// `max_write` asked from the kernel in `init`.
const MAX_WRITE: u32 = 1 << 20;
/// `max_readahead` asked from the kernel in `init` (it may grant less).
const MAX_READAHEAD: u32 = 1 << 20;

thread_local! {
    /// True while this thread holds `TierFs::ns`.
    static NS_HELD: Cell<bool> = const { Cell::new(false) };
}

fn ebadf() -> Error {
    Error::Io(std::io::Error::from_raw_os_error(libc::EBADF))
}

fn errno(e: &Error) -> Errno {
    Errno::from_i32(e.errno())
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    // A panic while holding one of these locks leaves plain data behind, no
    // broken invariant worth refusing all further requests for.
    m.lock().unwrap_or_else(|p| p.into_inner())
}

/// One open file handle.
struct OpenFile<H> {
    ino: Ino,
    write: bool,
    /// Policy at open time, for the write metrics.
    policy: Policy,
    handle: Arc<H>,
}

/// One entry of [`TierFs::op_readdir`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReaddirEntry {
    pub ino: Ino,
    /// Offset to pass to get the entries after this one.
    pub next_offset: u64,
    pub kind: FileKind,
    pub name: OsString,
}

/// Values for a `statfs` reply.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StatFs {
    pub blocks: u64,
    pub bfree: u64,
    pub bavail: u64,
    pub files: u64,
    pub ffree: u64,
    pub bsize: u32,
    pub namelen: u32,
}

/// Work for the background reaper thread.
enum Job<H> {
    /// Orphaned blobs to hand to the engine.
    Delete(Vec<BlobId>),
    /// A released handle to drop (the engine's release can wait for an
    /// upload or fetch to stop when it deletes an orphaned blob).
    Release(Arc<H>),
    /// Unlink `/.tierfs-unlinked/<ino>` after its last handle was released.
    UnlinkHidden(Ino),
    /// Signals the sender once every job queued before it is done.
    Barrier(Sender<()>),
}

/// Open-file bookkeeping, all under one lock. Never call into the engine
/// or the metadata while holding it.
struct Handles<H> {
    by_fh: HashMap<u64, OpenFile<H>>,
    /// Open handles per inode.
    open_count: HashMap<Ino, u32>,
    /// Opens in flight per inode (between the start of `op_open` and the
    /// insert of the handle, or a temporary handle of `op_setattr`). They
    /// count as open for silly rename.
    opening: HashMap<Ino, u32>,
    /// Renames in progress that moved this inode to the hidden directory to
    /// make room and may still have to move it back. They keep it in use.
    renaming: HashMap<Ino, u32>,
    /// Inodes moved to the hidden directory while open.
    unlinked: HashSet<Ino>,
    /// Inodes whose hidden entry is queued for unlink. Opens fail with
    /// `ENOENT` and their `nlink` is reported as 0.
    reaping: HashSet<Ino>,
}

fn count_up(map: &mut HashMap<Ino, u32>, ino: Ino) {
    *map.entry(ino).or_insert(0) += 1;
}

fn count_down(map: &mut HashMap<Ino, u32>, ino: Ino) {
    if let Some(n) = map.get_mut(&ino) {
        *n -= 1;
        if *n == 0 {
            map.remove(&ino);
        }
    }
}

impl<H> Handles<H> {
    fn in_use(&self, ino: Ino) -> bool {
        self.open_count.contains_key(&ino)
            || self.opening.contains_key(&ino)
            || self.renaming.contains_key(&ino)
    }

    /// Called whenever a use of `ino` ends. If that was the last use of a
    /// file in the hidden directory, marks it for the reaper and returns
    /// true: the caller then queues `Job::UnlinkHidden` (after dropping the
    /// lock).
    fn claim_reap(&mut self, ino: Ino) -> bool {
        if !self.in_use(ino) && self.unlinked.remove(&ino) {
            self.reaping.insert(ino);
            true
        } else {
            false
        }
    }
}

/// Lets the binary wait, with a bound, for the pin thread after
/// `Tier::shutdown()`. See the shutdown order in the [`TierFs`] docs.
#[derive(Clone)]
pub struct PinThreadDone(Arc<(Mutex<bool>, Condvar)>);

impl PinThreadDone {
    fn set(&self) {
        *lock(&self.0 .0) = true;
        self.0 .1.notify_all();
    }

    /// Waits until the pin thread has ended or `timeout` passed. Returns
    /// true if it ended.
    pub fn wait(&self, timeout: Duration) -> bool {
        let guard = lock(&self.0 .0);
        let (guard, _) = self
            .0
             .1
            .wait_timeout_while(guard, timeout, |done| !*done)
            .unwrap_or_else(|p| p.into_inner());
        *guard
    }
}

/// Sets the flag when the pin thread ends, also on a panic.
struct SetOnDrop(PinThreadDone);

impl Drop for SetOnDrop {
    fn drop(&mut self) {
        self.0.set();
    }
}

/// Wraps the configured resolver: paths in the hidden directory are Pinned,
/// so a file unlinked while open is neither uploaded nor evicted.
struct HiddenPinned(Arc<dyn PolicyResolver>);

impl PolicyResolver for HiddenPinned {
    fn policy_for(&self, path: &Path) -> Policy {
        if path.starts_with(Path::new("/").join(UNLINKED_DIR)) {
            Policy::Pinned
        } else {
            self.0.policy_for(path)
        }
    }

    /// Files in the hidden directory are on their way out: no uploads.
    fn upload_early_for(&self, path: &Path) -> bool {
        !path.starts_with(Path::new("/").join(UNLINKED_DIR)) && self.0.upload_early_for(path)
    }
}

/// Drops the kernel's cached pages and attributes of an inode. Implemented
/// for `fuser::Notifier`; the tests use a recorder.
pub trait InvalidateInode: Send + Sync + 'static {
    fn inval_inode(&self, ino: Ino) -> std::io::Result<()>;
}

impl InvalidateInode for fuser::Notifier {
    fn inval_inode(&self, ino: Ino) -> std::io::Result<()> {
        // Offset 0 and length 0: all pages, and the attributes.
        fuser::Notifier::inval_inode(self, INodeNo(ino), 0, 0)
    }
}

/// Takes the session's notifier after the mount. The session needs the
/// `TierFs` to exist first, so get the slot with [`TierFs::notifier_slot`]
/// before mounting and call [`NotifierSlot::set`] with
/// `Session::notifier()` (or `BackgroundSession::notifier()`) right after.
/// Until then, invalidations are dropped with a debug log line.
#[derive(Clone)]
pub struct NotifierSlot(Arc<OnceLock<Box<dyn InvalidateInode>>>);

impl NotifierSlot {
    /// Sets the notifier. A second call is ignored with a warning.
    pub fn set(&self, notifier: impl InvalidateInode) {
        if self.0.set(Box::new(notifier)).is_err() {
            warn!("notifier already set, ignoring the new one");
        }
    }
}

/// How long `drop` waits for a busy pin thread before detaching it.
const PIN_JOIN_TIMEOUT: Duration = Duration::from_millis(500);

/// The tierfs FUSE filesystem.
///
/// Startup and shutdown order for the binary (the `tierfs` crate follows
/// it):
///
/// 1. Call `LocalDirStore::clean_tmp` on the L1 and L2 stores, before the
///    engine starts and creates temporary blobs of its own.
/// 2. Start the engine, build the `TierFs` (`new` purges the hidden
///    directory), and keep its [`PinThreadDone`] from
///    [`TierFs::pin_thread_done`] and its [`NotifierSlot`] from
///    [`TierFs::notifier_slot`] before mounting: the mount consumes the
///    `TierFs`.
/// 3. Mount (`Session::new`), then call
///    `notifier_slot.set(session.notifier())` before serving, and serve
///    until a signal or an external unmount.
/// 4. Unmount. The session drops the `TierFs` (see below).
/// 5. `Tier::shutdown()`.
/// 6. A bounded wait on the [`PinThreadDone`].
///
/// Details: unmount first. When the fuser session
/// ends (`fuser::mount` returns, or `BackgroundSession::umount_and_join`),
/// fuser drops the `TierFs`. Its `drop` stops the reaper, pin and
/// invalidation threads, joins the invalidation thread and the reaper, and
/// waits up to `PIN_JOIN_TIMEOUT` for the pin thread.
///
/// The join of the `tierfs-inval` thread has no time limit. That is safe:
/// the thread only sends notifications. Once the session has ended, the
/// kernel has aborted all requests (so no read holds a page lock waiting
/// for a reply) and has no inode left to invalidate, so each queued
/// `inval_inode` returns at once. The thread drains its queue and exits
/// when the closed channel ends its loop.
/// A pin thread that is still inside `ensure_l1` (a whole L2 fetch) is
/// detached; it holds its own `Arc` of the engine and ends once
/// `Tier::shutdown()` cancels the fetch. So call `Tier::shutdown()` right
/// after the unmount returns, not before: before, open files could still be
/// read and written through the mount.
///
/// To wait for a detached pin thread, keep the [`PinThreadDone`] from
/// [`TierFs::pin_thread_done`] before mounting and call `wait` with a bound
/// after `Tier::shutdown()`. If it does not end in time, the process may
/// exit anyway: the worst it leaves is an uncommitted L1 temp blob, which
/// `LocalDirStore::clean_tmp` at the next start removes.
pub struct TierFs<E: Engine> {
    meta: Arc<dyn MetaStore>,
    tier: Arc<E>,
    resolver: Arc<dyn PolicyResolver>,
    /// Open handles and the silly-rename state. Shared with the reaper.
    files: Arc<Mutex<Handles<E::Handle>>>,
    next_fh: AtomicU64,
    /// The hidden directory exists (root `nlink` does not count it).
    hidden_exists: AtomicBool,
    /// Serializes namespace changes that decide on silly rename (unlink,
    /// rename, link), so the `nlink` they see is current: of two unlinks of
    /// two hard links of an open file, the second sees `nlink == 1`. Also
    /// held while creating entries, so `RENAME_NOREPLACE` can check the
    /// target. Take it with `lock_ns`.
    ns: Mutex<()>,
    /// Reaper jobs that had to run inline while this or another thread held
    /// `ns`. The next `NsGuard` drop runs them.
    deferred: Mutex<Vec<Job<E::Handle>>>,
    metrics: Option<Arc<Metrics>>,
    /// Set by `drop`: the background threads stop taking new work.
    stop: Arc<AtomicBool>,
    pin_done: PinThreadDone,
    /// Inodes to scan for Pinned files whose blob is missing from L1.
    /// `None` once `drop` has started stopping the pin thread.
    pin_tx: Mutex<Option<Sender<Ino>>>,
    pin_thread: Option<JoinHandle<()>>,
    /// Work for the reaper thread. `None` once `drop` has started.
    reap_tx: Mutex<Option<Sender<Job<E::Handle>>>>,
    reap_thread: Option<JoinHandle<()>>,
    /// Reply to open and create with `FOPEN_KEEP_CACHE`.
    keep_cache: bool,
    /// Where the invalidation thread finds the notifier.
    notifier: NotifierSlot,
    /// Inodes whose kernel cache to drop. `None` once `drop` has started.
    inval_tx: Mutex<Option<Sender<Ino>>>,
    inval_thread: Option<JoinHandle<()>>,
}

impl<E: Engine> TierFs<E> {
    /// Builds the filesystem, purges files left in the hidden directory by
    /// an earlier run, and starts two background threads: the pin thread
    /// fetches blobs into L1 after a move or copy made them Pinned, and the
    /// reaper deletes orphaned blobs and drops released handles. Dropping
    /// the `TierFs` stops both and joins them; queued work that has not
    /// started is dropped with a log line (`fsck` finds leftover blobs).
    pub fn new(meta: Arc<dyn MetaStore>, tier: Arc<E>, resolver: Arc<dyn PolicyResolver>) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let resolver: Arc<dyn PolicyResolver> = Arc::new(HiddenPinned(resolver));
        let files = Arc::new(Mutex::new(Handles {
            by_fh: HashMap::new(),
            open_count: HashMap::new(),
            opening: HashMap::new(),
            renaming: HashMap::new(),
            unlinked: HashSet::new(),
            reaping: HashSet::new(),
        }));

        let (pin_tx, pin_rx) = mpsc::channel::<Ino>();
        let pin_done = PinThreadDone(Arc::new((Mutex::new(false), Condvar::new())));
        let (m, t, st, d) = (meta.clone(), tier.clone(), stop.clone(), pin_done.clone());
        let pin_thread = spawn_named("tierfs-pin", move || {
            let _done = SetOnDrop(d);
            pin_loop(pin_rx, &*m, &*t, &st)
        });
        if pin_thread.is_none() {
            pin_done.set();
        }

        let (reap_tx, reap_rx) = mpsc::channel::<Job<E::Handle>>();
        let (m, t, st, f) = (meta.clone(), tier.clone(), stop.clone(), files.clone());
        let reap_thread = spawn_named("tierfs-reap", move || reap_loop(reap_rx, &*m, &*t, &st, &f));

        let notifier = NotifierSlot(Arc::new(OnceLock::new()));
        let (inval_tx, inval_rx) = mpsc::channel::<Ino>();
        let slot = notifier.clone();
        let inval_thread = spawn_named("tierfs-inval", move || inval_loop(inval_rx, &slot));

        let fs = TierFs {
            meta,
            tier,
            resolver,
            files,
            next_fh: AtomicU64::new(1),
            hidden_exists: AtomicBool::new(false),
            ns: Mutex::new(()),
            deferred: Mutex::new(Vec::new()),
            metrics: None,
            pin_done,
            stop,
            pin_tx: Mutex::new(Some(pin_tx)),
            pin_thread,
            reap_tx: Mutex::new(Some(reap_tx)),
            reap_thread,
            keep_cache: false,
            notifier,
            inval_tx: Mutex::new(Some(inval_tx)),
            inval_thread,
        };
        fs.purge_unlinked();
        fs
    }

    /// Reports operations and writes to `metrics`.
    pub fn with_metrics(mut self, metrics: Arc<Metrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Lets the kernel keep its page cache of a file across opens
    /// (`FOPEN_KEEP_CACHE`). Off by default. See the crate docs for the
    /// invalidation this relies on.
    pub fn with_keep_cache(mut self, keep_cache: bool) -> Self {
        self.keep_cache = keep_cache;
        self
    }

    /// The slot for the session's notifier; see [`NotifierSlot`].
    pub fn notifier_slot(&self) -> NotifierSlot {
        self.notifier.clone()
    }

    /// Flags for the reply to open and create.
    pub fn open_flags(&self) -> FopenFlags {
        if self.keep_cache {
            FopenFlags::FOPEN_KEEP_CACHE
        } else {
            FopenFlags::empty()
        }
    }

    /// Queues the invalidation of the kernel cache of `ino` for the
    /// invalidation thread. Never blocks.
    fn invalidate(&self, ino: Ino) {
        let sent = match lock(&self.inval_tx).as_ref() {
            Some(tx) => tx.send(ino).is_ok(),
            None => false,
        };
        if !sent {
            warn!("invalidation thread is gone, kernel cache of inode {ino} may be stale");
        }
    }

    /// Takes the namespace lock. Reaper work that has to run inline while
    /// it is held waits until the guard is dropped.
    fn lock_ns(&self) -> NsGuard<'_, E> {
        let guard = lock(&self.ns);
        NS_HELD.with(|h| h.set(true));
        NsGuard {
            fs: self,
            guard: Some(guard),
        }
    }

    fn run_deferred(&self) {
        let jobs = std::mem::take(&mut *lock(&self.deferred));
        for job in jobs {
            run_job(job, &*self.meta, &*self.tier, &self.files);
        }
    }

    /// Counts a FUSE operation and its error, if metrics are on.
    fn count<T>(&self, op: FuseOp, r: &Result<T>) {
        if let Some(m) = &self.metrics {
            m.fuse_result(op, r);
        }
    }

    /// Unlinks everything in the hidden directory (left by a crash or an
    /// unclean shutdown while files were open).
    fn purge_unlinked(&self) {
        let dir = match self.meta.lookup(ROOT_INO, OsStr::new(UNLINKED_DIR)) {
            Ok(a) => {
                self.hidden_exists.store(true, Ordering::SeqCst);
                a.ino
            }
            Err(Error::NotFound) => return,
            Err(e) => {
                error!("looking up /{UNLINKED_DIR}: {e}");
                return;
            }
        };
        let entries = match self.meta.readdir(dir, 0) {
            Ok(v) => v,
            Err(e) => {
                error!("reading /{UNLINKED_DIR}: {e}");
                return;
            }
        };
        let mut orphans = Vec::new();
        for e in entries {
            match self.meta.unlink(dir, &e.name) {
                Ok(released) => orphans.extend(released.orphaned),
                Err(err) => error!("purging /{UNLINKED_DIR}/{:?}: {err}", e.name),
            }
        }
        if !orphans.is_empty() {
            info!(
                "purged {} blobs of files unlinked while open",
                orphans.len()
            );
        }
        self.release_orphans(orphans);
    }

    // -- helpers ----------------------------------------------------------

    fn child_path(&self, parent: Ino, name: &OsStr) -> Result<PathBuf> {
        let paths = self.meta.paths(parent)?;
        let base = paths.into_iter().next().ok_or(Error::NotFound)?;
        Ok(base.join(name))
    }

    fn handle(&self, fh: u64) -> Result<(Ino, bool, Arc<E::Handle>)> {
        let files = lock(&self.files);
        let f = files.by_fh.get(&fh).ok_or_else(ebadf)?;
        Ok((f.ino, f.write, f.handle.clone()))
    }

    fn policy_of(&self, fh: u64) -> Option<Policy> {
        lock(&self.files).by_fh.get(&fh).map(|f| f.policy)
    }

    /// Adjusts attributes from the metadata for what it does not know: a
    /// file in the hidden directory has lost its visible name, and the root
    /// does not count the hidden directory.
    fn fix_attr(&self, mut a: Attr) -> Attr {
        let hidden = {
            let h = lock(&self.files);
            h.unlinked.contains(&a.ino) || h.reaping.contains(&a.ino)
        };
        let root_hidden = a.ino == ROOT_INO && self.hidden_exists.load(Ordering::SeqCst);
        if hidden || root_hidden {
            a.nlink = a.nlink.saturating_sub(1);
        }
        a
    }

    /// Hands orphaned blobs to the reaper thread, which passes them to the
    /// engine. The engine defers the deletion of blobs that still have open
    /// handles until their release.
    fn release_orphans(&self, ids: Vec<BlobId>) {
        if !ids.is_empty() {
            self.reap(Job::Delete(ids));
        }
    }

    fn reap(&self, job: Job<E::Handle>) {
        let job = match lock(&self.reap_tx).as_ref() {
            Some(tx) => match tx.send(job) {
                Ok(()) => return,
                Err(mpsc::SendError(job)) => job,
            },
            None => job,
        };
        // No reaper thread: do the work here rather than lose it, but not
        // while `ns` is held (an engine delete can wait for an upload).
        if NS_HELD.with(|h| h.get()) {
            warn!("reaper thread is gone, deferring its work until the namespace lock is free");
            lock(&self.deferred).push(job);
            return;
        }
        warn!("reaper thread is gone, doing its work inline");
        run_job(job, &*self.meta, &*self.tier, &self.files);
    }

    /// A handle to wait for the pin thread after shutdown; see the type docs.
    pub fn pin_thread_done(&self) -> PinThreadDone {
        self.pin_done.clone()
    }

    /// Blocks until the reaper thread has done all work queued so far
    /// (deletions, releases, unlinks in the hidden directory).
    pub fn wait_reaper(&self) {
        let (tx, rx) = mpsc::channel();
        self.reap(Job::Barrier(tx));
        // An error means the reaper is gone; then nothing is pending.
        let _ = rx.recv();
    }

    /// True for the reserved name of the hidden directory in the root.
    fn reserved(parent: Ino, name: &OsStr) -> bool {
        parent == ROOT_INO && name == UNLINKED_DIR
    }

    fn check_name(parent: Ino, name: &OsStr) -> Result<()> {
        if Self::reserved(parent, name) {
            return Err(Error::Invalid(format!("/{UNLINKED_DIR} is reserved")));
        }
        Ok(())
    }

    /// Inode of the hidden directory, created on first use.
    fn unlinked_dir(&self) -> Result<Ino> {
        let name = OsStr::new(UNLINKED_DIR);
        match self.meta.lookup(ROOT_INO, name) {
            Ok(a) => {
                self.hidden_exists.store(true, Ordering::SeqCst);
                return Ok(a.ino);
            }
            Err(Error::NotFound) => {}
            Err(e) => return Err(e),
        }
        let node = NewNode {
            kind: FileKind::Dir,
            perm: 0o700,
            uid: 0,
            gid: 0,
            symlink_target: None,
        };
        let policy = self.resolver.policy_for(&Path::new("/").join(name));
        let ino = match self.meta.create(ROOT_INO, name, &node, policy) {
            Ok(a) => a.ino,
            Err(Error::Exists) => self.meta.lookup(ROOT_INO, name)?.ino,
            Err(e) => return Err(e),
        };
        self.hidden_exists.store(true, Ordering::SeqCst);
        Ok(ino)
    }

    /// If `attr` is a file whose last name is `parent/name` and it is in
    /// use (open handles or an open in flight), moves it to the hidden
    /// directory instead of dropping it, and returns true. The last use
    /// unlinks it there. With `hold`, the move counts as a use until
    /// `end_rename`, so `undo_silly_rename` can still move it back. Call
    /// with `self.ns` held.
    fn silly_rename(&self, parent: Ino, name: &OsStr, attr: &Attr, hold: bool) -> Result<bool> {
        let ino = attr.ino;
        if attr.kind != FileKind::File || attr.nlink != 1 {
            return Ok(false);
        }
        {
            let mut h = lock(&self.files);
            if !h.in_use(ino) {
                return Ok(false);
            }
            if hold {
                count_up(&mut h.renaming, ino);
            }
        }
        let moved = self
            .unlinked_dir()
            .and_then(|dir| self.meta.rename(parent, name, dir, &hidden_name(ino)));
        let released = match moved {
            Ok(r) => r,
            Err(e) => {
                if hold {
                    self.end_rename(ino);
                }
                return Err(e);
            }
        };
        self.release_orphans(released.orphaned);
        debug!("inode {ino} unlinked while open, moved to /{UNLINKED_DIR}");
        // The last use may have ended since the check above; then nobody
        // else will unlink it.
        let gone = {
            let mut h = lock(&self.files);
            h.unlinked.insert(ino);
            h.claim_reap(ino)
        };
        if gone {
            self.reap(Job::UnlinkHidden(ino));
        } else {
            // Pinned in the hidden directory: not uploaded, not evicted.
            self.retag_if_alive(ino);
        }
        Ok(true)
    }

    /// Ends the hold of `silly_rename(.., hold = true)`.
    fn end_rename(&self, ino: Ino) {
        let gone = {
            let mut h = lock(&self.files);
            count_down(&mut h.renaming, ino);
            h.claim_reap(ino)
        };
        if gone {
            self.reap(Job::UnlinkHidden(ino));
        }
    }

    /// Moves `ino` back from the hidden directory to `parent/name` after the
    /// rename it made room for failed, then ends the hold. If the move back
    /// fails, the file stays hidden and its last use unlinks it.
    fn undo_silly_rename(&self, ino: Ino, parent: Ino, name: &OsStr) {
        // The hold keeps it out of `reaping`, so it is still in `unlinked`.
        lock(&self.files).unlinked.remove(&ino);
        let res = self
            .unlinked_dir()
            .and_then(|dir| self.meta.rename(dir, &hidden_name(ino), parent, name));
        match res {
            Ok(released) => {
                self.release_orphans(released.orphaned);
                self.retag_if_alive(ino);
            }
            Err(e) => {
                error!("moving inode {ino} back from /{UNLINKED_DIR} to {name:?}: {e}");
                lock(&self.files).unlinked.insert(ino);
            }
        }
        self.end_rename(ino);
    }

    /// Registers an open in flight of `ino`. Fails for a file whose hidden
    /// entry is already queued for unlink.
    fn begin_open(&self, ino: Ino) -> Result<()> {
        let mut h = lock(&self.files);
        if h.reaping.contains(&ino) {
            return Err(Error::NotFound);
        }
        count_up(&mut h.opening, ino);
        Ok(())
    }

    /// Ends an open in flight of `ino`, inserting its handle as `fh` if it
    /// succeeded. If it failed and was the last use of a file unlinked
    /// meanwhile, queues the unlink of its hidden entry.
    fn end_open(&self, ino: Ino, opened: Option<(u64, OpenFile<E::Handle>)>) {
        let gone = {
            let mut h = lock(&self.files);
            count_down(&mut h.opening, ino);
            if let Some((fh, file)) = opened {
                count_up(&mut h.open_count, ino);
                h.by_fh.insert(fh, file);
            }
            h.claim_reap(ino)
        };
        if gone {
            self.reap(Job::UnlinkHidden(ino));
        }
    }

    /// Recomputes the policy of an inode that lost a name, if it still
    /// exists. Losing the last Pinned name makes it Tiered.
    fn retag_if_alive(&self, ino: Ino) {
        match self.meta.retag_changed(ino, &*self.resolver) {
            Ok(changed) => self.tier.policy_changed(&changed),
            Err(Error::NotFound) => {}
            Err(e) => error!("retag of inode {ino} after it lost a name: {e}"),
        }
    }

    /// Queues the whole tree for the pin thread: brings the blobs of every
    /// pinned file that are not in L1 into L1, except those that only
    /// `upload_early` files pin. For the start, after the retag of the
    /// whole tree may have pinned files whose blobs are out of L1 (a rule
    /// that lost `upload_early`, or a file that a changed rule pins now).
    pub fn pin_all(&self) {
        self.queue_pin(ROOT_INO);
    }

    /// Queues `ino` for the pin thread, which fetches into L1 the blobs of
    /// Pinned files at or below it that are not in L1 (except those that
    /// only `upload_early` files pin, whose chunks may stay punched).
    fn queue_pin(&self, ino: Ino) {
        let sent = match lock(&self.pin_tx).as_ref() {
            Some(tx) => tx.send(ino).is_ok(),
            None => false,
        };
        if !sent {
            warn!("pin thread is gone, not fetching blobs below inode {ino}");
        }
    }

    /// Recomputes policies below `ino` after a rename or link and queues the
    /// fetch of blobs that became Pinned while not in L1. The namespace
    /// change already happened, so a failure here is logged, not returned:
    /// the policies stay stale until the next retag of that subtree.
    fn after_move(&self, ino: Ino) {
        match self.meta.retag_changed(ino, &*self.resolver) {
            Ok(changed) => self.tier.policy_changed(&changed),
            Err(e) => {
                error!("retag of inode {ino} after a move failed: {e}");
                return;
            }
        }
        self.queue_pin(ino);
    }

    fn new_node(&self, kind: FileKind, mode: u32, umask: u32, uid: u32, gid: u32) -> NewNode {
        NewNode {
            kind,
            perm: (mode & !umask & 0o7777) as u16,
            uid,
            gid,
            symlink_target: None,
        }
    }

    // -- operations -------------------------------------------------------

    pub fn op_lookup(&self, parent: Ino, name: &OsStr) -> Result<Attr> {
        if Self::reserved(parent, name) {
            return Err(Error::NotFound);
        }
        self.meta.lookup(parent, name).map(|a| self.fix_attr(a))
    }

    pub fn op_getattr(&self, ino: Ino) -> Result<Attr> {
        self.meta.getattr(ino).map(|a| self.fix_attr(a))
    }

    /// Changes attributes. A size change resizes the blob through the open
    /// handle `fh` if it is writable, otherwise through a temporary handle.
    pub fn op_setattr(&self, ino: Ino, set: &SetAttr, fh: Option<u64>) -> Result<Attr> {
        if let Some(size) = set.size {
            let attr = self.meta.getattr(ino)?;
            match attr.kind {
                FileKind::File => {}
                FileKind::Dir => return Err(Error::IsDir),
                FileKind::Symlink => return Err(Error::Invalid("truncate of a symlink".into())),
            }
            // A truncation to the current length (some programs call
            // ftruncate with the size the file has) changes no data: no
            // fetch, no dirty chunk, no new upload, and no new mtime or
            // ctime unless the request sets a time. Linux sends the mtime
            // (now) with ftruncate and open(O_TRUNC), and the size alone
            // with truncate(path). So truncate(path) to the current size
            // keeps the mtime and ctime here. POSIX allows that (it asks
            // for new times only when the size changes); ext4 and tmpfs
            // move them. An error (the blob row may be gone after a
            // concurrent share) falls back to the full path.
            let unchanged = self.tier.keep_len(ino, size).unwrap_or_else(|e| {
                debug!("truncation of inode {ino} to its length: {e}, taking the full path");
                false
            });
            let open = fh.and_then(|fh| self.handle(fh).ok());
            match open {
                _ if unchanged => {}
                Some((h_ino, true, handle)) if h_ino == ino => handle.set_len(size)?,
                _ => {
                    // A temporary handle: an open in flight for silly
                    // rename, dropped by the reaper like a release.
                    self.begin_open(ino)?;
                    let resized = self.tier.open_ino(ino, true).and_then(|h| {
                        let r = h.set_len(size);
                        self.reap(Job::Release(Arc::new(h)));
                        r
                    });
                    self.end_open(ino, None);
                    resized?;
                }
            }
            // The engine recorded the size, in the blob, its chunk bits and
            // every inode that uses it, and the write time. A size here
            // would resize the blob and its bits once more outside the
            // engine, and undo a write that grew the file in between.
            let mtime = match unchanged {
                true => set.mtime,
                false => set.mtime.or_else(|| Some(SystemTime::now())),
            };
            let rest = SetAttr {
                size: None,
                mtime,
                ..set.clone()
            };
            // Only a truncation to the current size with nothing else to
            // set skips the metadata call. An empty setattr without a size
            // (`chown(f, -1, -1)`) goes to the metadata below and moves
            // the ctime, as on Linux.
            if rest.is_empty() {
                return self.op_getattr(ino);
            }
            return self.meta.setattr(ino, &rest).map(|a| self.fix_attr(a));
        }
        self.meta.setattr(ino, set).map(|a| self.fix_attr(a))
    }

    pub fn op_readlink(&self, ino: Ino) -> Result<PathBuf> {
        self.meta.readlink(ino)
    }

    /// Creates a regular file. Other node types are not supported. The
    /// engine creates the empty L1 blob on the first open.
    pub fn op_mknod(
        &self,
        parent: Ino,
        name: &OsStr,
        mode: u32,
        umask: u32,
        uid: u32,
        gid: u32,
    ) -> Result<Attr> {
        if mode & libc::S_IFMT != libc::S_IFREG {
            return Err(Error::Unsupported);
        }
        self.create_file(parent, name, mode, umask, uid, gid)
    }

    fn create_file(
        &self,
        parent: Ino,
        name: &OsStr,
        mode: u32,
        umask: u32,
        uid: u32,
        gid: u32,
    ) -> Result<Attr> {
        Self::check_name(parent, name)?;
        let path = self.child_path(parent, name)?;
        let policy = self.resolver.policy_for(&path);
        let node = self.new_node(FileKind::File, mode, umask, uid, gid);
        let ns = self.lock_ns();
        let attr = self.meta.create(parent, name, &node, policy)?;
        if !self.resolver.upload_early_for(&path) {
            return Ok(attr);
        }
        // `create` knows only the policy; retag sets the early flag. Without
        // it the file would be uploaded whole and late until the next
        // startup retags everything: retry, and if it still fails, take the
        // new file back and fail the create. The waits between the tries
        // run without the namespace lock.
        let mut ns = Some(ns);
        let mut delay = Duration::from_millis(10);
        let mut tries = 0;
        loop {
            let guard = match ns.take() {
                Some(g) => g,
                None => self.lock_ns(),
            };
            let e = match self.meta.retag(attr.ino, &*self.resolver) {
                Ok(()) => return Ok(attr),
                Err(e) => e,
            };
            tries += 1;
            if tries == RETAG_TRIES {
                warn!("marking inode {} for early upload failed: {e}", attr.ino);
                // The name may lead to another file by now: a rename or
                // an unlink may have run between the tries. Only a file
                // that is still there under another name needs the
                // operator.
                let removed = match self.meta.lookup(parent, name) {
                    Ok(a) if a.ino == attr.ino => self
                        .meta
                        .unlink(parent, name)
                        .map(|rel| self.release_orphans(rel.orphaned)),
                    Ok(_) | Err(Error::NotFound) => {
                        let unlinked = {
                            let f = lock(&self.files);
                            f.unlinked.contains(&attr.ino) || f.reaping.contains(&attr.ino)
                        };
                        match self.meta.getattr(attr.ino) {
                            Err(Error::NotFound) => Ok(()),
                            Ok(_) if unlinked => Ok(()),
                            Ok(_) => Err(Error::Other(format!(
                                "inode {} has another name now",
                                attr.ino
                            ))),
                            Err(e2) => Err(e2),
                        }
                    }
                    Err(e2) => Err(e2),
                };
                // The file stays without the early flag until the next
                // startup retags it: tell the operator.
                if let Err(e2) = removed {
                    error!(
                        "removing the new file {} after its failed create failed: {e2}; \
                         remove it by hand or restart to retag it",
                        path.display()
                    );
                }
                drop(guard);
                return Err(e);
            }
            drop(guard);
            std::thread::sleep(delay);
            delay *= 2;
        }
    }

    pub fn op_mkdir(
        &self,
        parent: Ino,
        name: &OsStr,
        mode: u32,
        umask: u32,
        uid: u32,
        gid: u32,
    ) -> Result<Attr> {
        Self::check_name(parent, name)?;
        let policy = self.resolver.policy_for(&self.child_path(parent, name)?);
        let node = self.new_node(FileKind::Dir, mode, umask, uid, gid);
        let _ns = self.lock_ns();
        self.meta.create(parent, name, &node, policy)
    }

    /// Unlinks a name. The last name of an open file goes to the hidden
    /// directory instead. An inode that keeps other names is retagged, so it
    /// becomes Tiered when its last Pinned name goes away.
    pub fn op_unlink(&self, parent: Ino, name: &OsStr) -> Result<()> {
        Self::check_name(parent, name)?;
        let attr = {
            let _ns = self.lock_ns();
            let attr = self.meta.lookup(parent, name)?;
            if self.silly_rename(parent, name, &attr, false)? {
                return Ok(());
            }
            let released = self.meta.unlink(parent, name)?;
            self.release_orphans(released.orphaned);
            attr
        };
        if attr.kind == FileKind::File && attr.nlink > 1 {
            self.retag_if_alive(attr.ino);
        }
        Ok(())
    }

    pub fn op_rmdir(&self, parent: Ino, name: &OsStr) -> Result<()> {
        Self::check_name(parent, name)?;
        self.meta.rmdir(parent, name)
    }

    pub fn op_symlink(
        &self,
        parent: Ino,
        name: &OsStr,
        target: &Path,
        uid: u32,
        gid: u32,
    ) -> Result<Attr> {
        Self::check_name(parent, name)?;
        let policy = self.resolver.policy_for(&self.child_path(parent, name)?);
        let node = NewNode {
            kind: FileKind::Symlink,
            perm: 0o777,
            uid,
            gid,
            symlink_target: Some(target.to_path_buf()),
        };
        let _ns = self.lock_ns();
        self.meta.create(parent, name, &node, policy)
    }

    /// Renames. Supports `flags == 0` and `RENAME_NOREPLACE` (fails with
    /// `EEXIST` if the target exists). Other flags are `EINVAL`.
    pub fn op_rename(
        &self,
        parent: Ino,
        name: &OsStr,
        new_parent: Ino,
        new_name: &OsStr,
        flags: u32,
    ) -> Result<()> {
        let noreplace = flags == libc::RENAME_NOREPLACE;
        if flags != 0 && !noreplace {
            return Err(Error::Invalid(format!("rename flags {flags:#x}")));
        }
        Self::check_name(parent, name)?;
        Self::check_name(new_parent, new_name)?;
        let ns = self.lock_ns();
        let source = self.meta.lookup(parent, name)?;
        if noreplace {
            // Every entry creation holds `ns`, so the target cannot appear
            // between this check and the rename.
            match self.meta.lookup(new_parent, new_name) {
                Ok(_) => return Err(Error::Exists),
                Err(Error::NotFound) => {}
                Err(e) => return Err(e),
            }
        }
        // A file target that is replaced: keep it alive if it is open, and
        // retag it afterwards if it has other names.
        let target = match self.meta.lookup(new_parent, new_name) {
            Ok(t) if t.ino != source.ino && t.kind == FileKind::File => {
                // Pre-checks of what the metadata rename can reject, so the
                // target is not hidden for a rename that cannot work: the
                // source exists (looked up above) and is not a directory
                // (a directory over a file is ENOTDIR), so the "directory
                // into its own subtree" case cannot occur either.
                if source.kind == FileKind::Dir {
                    return Err(Error::NotDir);
                }
                let hidden = self.silly_rename(new_parent, new_name, &t, true)?;
                Some((t.ino, hidden))
            }
            _ => None,
        };
        let released = match self.meta.rename(parent, name, new_parent, new_name) {
            Ok(r) => r,
            Err(e) => {
                if let Some((t, true)) = target {
                    self.undo_silly_rename(t, new_parent, new_name);
                }
                return Err(e);
            }
        };
        if let Some((t, true)) = target {
            self.end_rename(t);
        }
        drop(ns);
        self.release_orphans(released.orphaned);
        // The rename succeeded; what follows only logs its errors.
        self.after_move(source.ino);
        // A target moved to the hidden directory has no other name.
        if let Some((t, false)) = target {
            self.retag_if_alive(t);
        }
        Ok(())
    }

    pub fn op_link(&self, ino: Ino, new_parent: Ino, new_name: &OsStr) -> Result<Attr> {
        Self::check_name(new_parent, new_name)?;
        let linked = {
            let _ns = self.lock_ns();
            // Checked under `ns`, so a concurrent unlink cannot move the
            // inode to the hidden directory between the check and the link.
            {
                let h = lock(&self.files);
                if h.unlinked.contains(&ino) || h.reaping.contains(&ino) {
                    // Like linkat(2) of an unlinked O_TMPFILE-less file.
                    return Err(Error::NotFound);
                }
            }
            self.meta.link(ino, new_parent, new_name)?
        };
        self.after_move(ino);
        // Reply with the attributes after retag (new policy). If that read
        // fails, the ones from `link` are still correct apart from policy.
        match self.meta.getattr(ino) {
            Ok(a) => Ok(self.fix_attr(a)),
            Err(e) => {
                error!("getattr of inode {ino} after link: {e}");
                Ok(self.fix_attr(linked))
            }
        }
    }

    /// Opens a file and returns the handle number. The open counts as in
    /// use from its start, so an unlink racing it (the engine may block,
    /// for example until an eviction of the blob ends) silly-renames
    /// instead of deleting.
    pub fn op_open(&self, ino: Ino, flags: i32) -> Result<u64> {
        self.begin_open(ino)?;
        let write = OpenFlags(flags).acc_mode() != OpenAccMode::O_RDONLY;
        let opened = self.meta.getattr(ino).and_then(|attr| match attr.kind {
            FileKind::File => Ok((attr, self.tier.open_ino(ino, write)?)),
            FileKind::Dir => Err(Error::IsDir),
            FileKind::Symlink => Err(Error::Invalid("open of a symlink".into())),
        });
        let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
        let attr = match opened {
            Ok((attr, handle)) => {
                let handle = Arc::new(handle);
                let file = OpenFile {
                    ino,
                    write,
                    policy: attr.policy,
                    handle,
                };
                self.end_open(ino, Some((fh, file)));
                attr
            }
            Err(e) => {
                self.end_open(ino, None);
                return Err(e);
            }
        };
        if write && flags & libc::O_TRUNC != 0 {
            // Not reached while `init` does not ask for
            // `FUSE_ATOMIC_O_TRUNC`: without it the kernel takes `O_TRUNC`
            // out of the open flags and sends a setattr. With it, the open
            // truncates. The engine records the size and the write time of
            // a non-empty file (see `op_setattr`); an empty file gets new
            // times only, as POSIX asks for every `O_TRUNC` of an existing
            // file.
            let truncated = if attr.size != 0 {
                self.handle(fh).and_then(|(_, _, handle)| handle.set_len(0))
            } else {
                let now = SetAttr {
                    mtime: Some(SystemTime::now()),
                    ..SetAttr::default()
                };
                self.meta.setattr(ino, &now).map(|_| ())
            };
            if let Err(e) = truncated {
                let _ = self.op_release(fh);
                return Err(e);
            }
        }
        Ok(fh)
    }

    /// Creates a file and opens it. Returns its attributes and the handle.
    #[allow(clippy::too_many_arguments)]
    pub fn op_create(
        &self,
        parent: Ino,
        name: &OsStr,
        mode: u32,
        umask: u32,
        flags: i32,
        uid: u32,
        gid: u32,
    ) -> Result<(Attr, u64)> {
        let attr = self.create_file(parent, name, mode, umask, uid, gid)?;
        match self.op_open(attr.ino, flags & !libc::O_TRUNC) {
            Ok(fh) => Ok((attr, fh)),
            Err(e) => {
                // Do not leave a file behind that the caller never saw.
                error!("opening new file {name:?} in inode {parent}: {e}");
                match self.meta.unlink(parent, name) {
                    Ok(released) => self.release_orphans(released.orphaned),
                    Err(e2) => error!("rolling back {name:?} in inode {parent}: {e2}"),
                }
                Err(e)
            }
        }
    }

    pub fn op_read(&self, fh: u64, off: u64, size: u32) -> Result<Vec<u8>> {
        let (_, _, handle) = self.handle(fh)?;
        let mut buf = vec![0u8; size as usize];
        let n = handle.read_at(&mut buf, off)?;
        buf.truncate(n);
        Ok(buf)
    }

    pub fn op_write(&self, fh: u64, off: u64, data: &[u8]) -> Result<u32> {
        let (_, write, handle) = self.handle(fh)?;
        if !write {
            return Err(ebadf());
        }
        handle.write_at(data, off)?;
        if let (Some(m), Some(policy)) = (&self.metrics, self.policy_of(fh)) {
            m.write(policy, data.len() as u64);
        }
        Ok(data.len() as u32)
    }

    /// `flush` runs on every close(2). Writes already went to the store
    /// with pwrite, so there is nothing to do but check the handle.
    pub fn op_flush(&self, fh: u64) -> Result<()> {
        self.handle(fh).map(|_| ())
    }

    /// `fsync` and `fdatasync`: syncs the file's L1 data, then makes the
    /// metadata commits so far durable (`Handle::sync`), so the size and
    /// the chunk state of the writes survive a power failure too.
    pub fn op_fsync(&self, fh: u64) -> Result<()> {
        let (_, _, handle) = self.handle(fh)?;
        handle.sync()
    }

    /// `fsyncdir`: makes the metadata commits so far durable, so the
    /// creates, renames and unlinks in the directory survive a power
    /// failure. Commits of namespace changes are not synced one by one
    /// (see the metadata docs on durability).
    pub fn op_fsyncdir(&self, ino: Ino) -> Result<()> {
        if self.meta.getattr(ino)?.kind != FileKind::Dir {
            return Err(Error::NotDir);
        }
        self.meta.make_durable()
    }

    /// Releases a handle. The reaper thread drops it (the engine's
    /// release, which may delete an orphaned blob) and, for the last handle
    /// of a file unlinked while open, unlinks it from the hidden directory.
    pub fn op_release(&self, fh: u64) -> Result<()> {
        let (entry, hidden) = {
            let mut h = lock(&self.files);
            let entry = h.by_fh.remove(&fh).ok_or_else(ebadf)?;
            count_down(&mut h.open_count, entry.ino);
            // Another use (e.g. a reopen through /proc/self/fd in flight)
            // keeps the file; the last use unlinks it.
            let hidden = h.claim_reap(entry.ino);
            (entry, hidden)
        };
        let ino = entry.ino;
        self.reap(Job::Release(entry.handle));
        if hidden {
            self.reap(Job::UnlinkHidden(ino));
        }
        Ok(())
    }

    /// Directory entries starting at `offset`, with "." at offset 0 and ".."
    /// at offset 1.
    pub fn op_readdir(&self, ino: Ino, offset: u64) -> Result<Vec<ReaddirEntry>> {
        let attr = self.meta.getattr(ino)?;
        if attr.kind != FileKind::Dir {
            return Err(Error::NotDir);
        }
        let mut out = Vec::new();
        if offset == 0 {
            out.push(ReaddirEntry {
                ino,
                next_offset: 1,
                kind: FileKind::Dir,
                name: ".".into(),
            });
        }
        if offset <= 1 {
            out.push(ReaddirEntry {
                ino: self.parent_of(ino)?,
                next_offset: 2,
                kind: FileKind::Dir,
                name: "..".into(),
            });
        }
        let skip = offset.saturating_sub(2);
        for (i, e) in self.meta.readdir(ino, skip)?.into_iter().enumerate() {
            // Hidden, but it keeps its position so offsets stay stable.
            if Self::reserved(ino, &e.name) {
                continue;
            }
            out.push(ReaddirEntry {
                ino: e.ino,
                next_offset: skip + i as u64 + 3,
                kind: e.kind,
                name: e.name,
            });
        }
        Ok(out)
    }

    /// Inode of the parent of directory `ino`, by walking its path from the
    /// root (the metadata API has no parent lookup).
    fn parent_of(&self, ino: Ino) -> Result<Ino> {
        if ino == ROOT_INO {
            return Ok(ROOT_INO);
        }
        let path = self
            .meta
            .paths(ino)?
            .into_iter()
            .next()
            .ok_or(Error::NotFound)?;
        let mut cur = ROOT_INO;
        if let Some(parent) = path.parent() {
            for comp in parent.components() {
                if let std::path::Component::Normal(name) = comp {
                    cur = self.meta.lookup(cur, name)?.ino;
                }
            }
        }
        Ok(cur)
    }

    /// Combines the space of the layers ([`Engine::layer_spaces`]) with
    /// `tierfs_core::fs_space`. With L2, `f_blocks` is the size of L2,
    /// `f_bfree` its free space minus the dirty bytes waiting for upload,
    /// and `f_bavail` the smaller of that and what a write can still put
    /// into L1 (free plus evictable, minus `min_free`, outstanding
    /// reservations and running copies). Without L2, `f_blocks` is the size
    /// of L1, `f_bfree` its free space minus reservations and running
    /// copies, and `f_bavail` also subtracts `min_free`. `f_bavail` can be
    /// below `f_bfree`, so Size is not Used plus Avail in `df`, as with the
    /// reserved blocks of ext4. Never waits for L2 (see
    /// `Tier::layer_spaces`).
    pub fn op_statfs(&self) -> Result<StatFs> {
        let space = fs_space(&self.tier.layer_spaces()?);
        Ok(StatFs {
            blocks: space.total / BLOCK_SIZE,
            bfree: space.free / BLOCK_SIZE,
            bavail: space.avail / BLOCK_SIZE,
            // Inodes live in SQLite and have no fixed limit.
            files: u32::MAX as u64,
            ffree: u32::MAX as u64,
            bsize: BLOCK_SIZE as u32,
            namelen: 255,
        })
    }

    /// `copy_file_range`. A whole-file copy into an empty file shares the
    /// blob and copies no data. Otherwise the data goes through the handles.
    ///
    /// The kernel clamps the length of one request to `UINT_MAX & PAGE_MASK`
    /// (`MAX_COPY_REPLY`, 4 GiB - 4 KiB), so `cp` of a larger file never
    /// sends `len >= size`. To keep such copies free, a request with
    /// `len >= MAX_COPY_REPLY` also counts as a whole-file copy. Limitation:
    /// a tool that deliberately copies a prefix of `MAX_COPY_REPLY` bytes or
    /// more of a larger file into an empty destination at offset 0 gets the
    /// whole file instead of the prefix.
    #[allow(clippy::too_many_arguments)]
    pub fn op_copy_file_range(
        &self,
        ino_in: Ino,
        fh_in: u64,
        off_in: u64,
        ino_out: Ino,
        fh_out: u64,
        off_out: u64,
        len: u64,
    ) -> Result<u64> {
        let (_, _, h_in) = self.handle(fh_in)?;
        let (_, write_out, h_out) = self.handle(fh_out)?;
        if !write_out {
            return Err(ebadf());
        }
        let src = self.meta.getattr(ino_in)?;
        let dst = self.meta.getattr(ino_out)?;
        if src.kind != FileKind::File || dst.kind != FileKind::File {
            return Err(Error::Invalid("copy_file_range on a non-file".into()));
        }

        // Whole-file copy into an empty file: share the blob. A length of
        // MAX_COPY_REPLY or more is the kernel's clamp of "copy everything",
        // the rest is then handled by the same-blob case below.
        let whole = len >= src.size || len >= MAX_COPY_REPLY;
        if off_in == 0 && off_out == 0 && dst.size == 0 && whole && ino_in != ino_out {
            if src.size == 0 {
                return Ok(0);
            }
            drop((h_in, h_out));
            self.share(ino_in, ino_out)?;
            return Ok(src.size.min(len).min(MAX_COPY_REPLY));
        }

        // Same blob and same offset: the bytes are already there.
        if off_in == off_out && self.meta.blob_of(ino_in)? == self.meta.blob_of(ino_out)? {
            let n = src.size.saturating_sub(off_in).min(len).min(MAX_COPY_REPLY);
            return Ok(n);
        }

        let want = len.min(MAX_COPY_REPLY);
        let mut buf = vec![0u8; COPY_CHUNK.min(want as usize)];
        let mut done = 0u64;
        while done < want {
            let chunk = (want - done).min(buf.len() as u64) as usize;
            let n = h_in.read_at(&mut buf[..chunk], off_in + done)?;
            if n == 0 {
                break;
            }
            h_out.write_at(&buf[..n], off_out + done)?;
            done += n as u64;
        }
        Ok(done)
    }

    /// `fallocate` as a reservation. Nothing is allocated on L1: the
    /// engine records that the first `offset + length` bytes of the blob
    /// may need L1 space ([`Engine::reserve`]), `statfs` reports that much
    /// less available space, and the evictor counts it as used.
    ///
    /// - Mode 0 also extends the file to `offset + length` if it is
    ///   shorter. The blob stays sparse, so the new range reads as zeros.
    /// - `FALLOC_FL_KEEP_SIZE` records the reservation only.
    /// - Other modes (punch hole, zero range, collapse, insert) return
    ///   `EOPNOTSUPP`.
    ///
    /// The reservation covers the range from 0, not just `offset..`, which
    /// matches the common preallocation of a whole file. The check is
    /// against the effective free space: `ENOSPC` when `free - outstanding -
    /// request` would drop below `min_free` after the engine evicted what it
    /// can, even if the disk physically has room (also without L2).
    ///
    /// Assumption: tierfs is the only allocator on the L1 filesystem. If
    /// other processes write to it, they can take space a reservation
    /// promised: a later write into the reserved range then fails with
    /// `ENOSPC` although `fallocate` succeeded, and eviction reacts late.
    /// Put L1 on a dedicated filesystem; otherwise set a large `min_free`
    /// and monitor `tierfs_l1_free_bytes`.
    ///
    /// A file whose blob is shared (after a whole-file copy) is made
    /// private first (copy on write), so the reservation belongs to this
    /// file's own blob. A file whose blob has no L1 copy needs no
    /// reservation inside its size: the engine records nothing and fetches
    /// nothing then, and fetches the blob first for a range past the end
    /// (see [`Engine::reserve`]). If extending the file fails, the reservation is
    /// rolled back. The size check and the extension are not atomic with
    /// concurrent writes of other handles; a write that grows the file in
    /// between is not undone, because the file only grows.
    pub fn op_fallocate(
        &self,
        ino: Ino,
        fh: u64,
        offset: u64,
        length: u64,
        mode: i32,
    ) -> Result<()> {
        let keep_size = mode == libc::FALLOC_FL_KEEP_SIZE;
        if mode != 0 && !keep_size {
            return Err(Error::Unsupported);
        }
        let (h_ino, write, handle) = self.handle(fh)?;
        if !write || h_ino != ino {
            return Err(ebadf());
        }
        if length == 0 {
            return Err(Error::Invalid("fallocate of length 0".into()));
        }
        let end = offset
            .checked_add(length)
            .ok_or_else(|| Error::Invalid("fallocate range overflows".into()))?;
        let attr = self.meta.getattr(ino)?;
        if attr.kind != FileKind::File {
            return Err(Error::Invalid("fallocate on a non-file".into()));
        }
        let id = handle.make_private()?;
        let previous = self.tier.reserve(id, end)?;
        // Only grow: another handle may have grown the file meanwhile.
        if !keep_size && self.meta.getattr(ino)?.size < end {
            if let Err(e) = handle.set_len(end) {
                // set_len may have copied the blob (if it was shared again
                // meanwhile), and the copy got the reservation too.
                let now = handle.blob_id();
                self.tier.restore_reservation(now, end, previous);
                if now != id {
                    self.tier.restore_reservation(id, end, previous);
                }
                return Err(e);
            }
        }
        Ok(())
    }

    /// Points `dst` at the blob of `src` through the engine (which also
    /// repoints the open handles of `dst`), hands the old blob of `dst` to
    /// the reaper, queues `dst` for the pin thread in case it is Pinned
    /// and the shared blob is not in L1, and queues the invalidation of the
    /// kernel cache of `dst`, whose content changed without a kernel write.
    fn share(&self, src: Ino, dst: Ino) -> Result<()> {
        let released = self.tier.share(src, dst)?;
        self.invalidate(dst);
        self.release_orphans(released.orphaned);
        self.queue_pin(dst);
        Ok(())
    }
}

impl<E: Engine> Drop for TierFs<E> {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        // Closing the channels ends the loops once they drained them.
        lock(&self.pin_tx).take();
        lock(&self.reap_tx).take();
        lock(&self.inval_tx).take();
        if let Some(t) = self.inval_thread.take() {
            if t.join().is_err() {
                error!("invalidation thread panicked");
            }
        }
        if let Some(t) = self.reap_thread.take() {
            if t.join().is_err() {
                error!("reaper thread panicked");
            }
        }
        // Inline work deferred while `ns` was held (only without a reaper).
        self.run_deferred();
        // The pin thread may be inside a whole L2 fetch. Do not block the
        // unmount on it; see the shutdown order in the type docs.
        if let Some(t) = self.pin_thread.take() {
            let deadline = std::time::Instant::now() + PIN_JOIN_TIMEOUT;
            while !t.is_finished() && std::time::Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(10));
            }
            if t.is_finished() {
                if t.join().is_err() {
                    error!("pin thread panicked");
                }
            } else {
                warn!("pin thread busy with a fetch, detaching it; Tier::shutdown() ends it");
            }
        }
    }
}

/// Holds `TierFs::ns`. On drop it releases the lock and then runs reaper
/// jobs deferred while the lock was held.
struct NsGuard<'a, E: Engine> {
    fs: &'a TierFs<E>,
    guard: Option<MutexGuard<'a, ()>>,
}

impl<E: Engine> Drop for NsGuard<'_, E> {
    fn drop(&mut self) {
        self.guard.take();
        NS_HELD.with(|h| h.set(false));
        self.fs.run_deferred();
    }
}

fn hidden_name(ino: Ino) -> OsString {
    OsString::from(ino.to_string())
}

fn spawn_named(name: &str, f: impl FnOnce() + Send + 'static) -> Option<JoinHandle<()>> {
    match std::thread::Builder::new().name(name.into()).spawn(f) {
        Ok(t) => Some(t),
        Err(e) => {
            // Without the thread its channel fills up unused. The callers
            // fall back to doing the work inline where it matters.
            error!("cannot start thread {name}: {e}");
            None
        }
    }
}

fn pin_loop<E: Engine>(rx: Receiver<Ino>, meta: &dyn MetaStore, tier: &E, stop: &AtomicBool) {
    let mut skipped = 0usize;
    for ino in rx {
        if stop.load(Ordering::SeqCst) {
            skipped += 1;
            continue;
        }
        fetch_pinned(meta, tier, ino, stop);
    }
    if skipped > 0 {
        info!("shutdown: skipped {skipped} queued pin fetches");
    }
}

/// Sends the queued invalidations to the kernel. Holds no lock of
/// `TierFs` while the kernel processes one.
fn inval_loop(rx: Receiver<Ino>, slot: &NotifierSlot) {
    for ino in rx {
        match slot.0.get() {
            Some(n) => match n.inval_inode(ino) {
                Ok(()) => debug!("invalidated the kernel cache of inode {ino}"),
                Err(e) => warn!("invalidating the kernel cache of inode {ino}: {e}"),
            },
            None => debug!("no notifier set, not invalidating inode {ino}"),
        }
    }
}

fn reap_loop<E: Engine>(
    rx: Receiver<Job<E::Handle>>,
    meta: &dyn MetaStore,
    tier: &E,
    stop: &AtomicBool,
    files: &Mutex<Handles<E::Handle>>,
) {
    let mut dropped = 0usize;
    for job in rx {
        if stop.load(Ordering::SeqCst) {
            match job {
                // Dropping the handle is the release; it has to happen.
                Job::Release(h) => drop(h),
                Job::Delete(ids) => dropped += ids.len(),
                // TierFs::new purges the hidden directory at the next start.
                Job::UnlinkHidden(_) => dropped += 1,
                Job::Barrier(tx) => drop(tx.send(())),
            }
            continue;
        }
        run_job(job, meta, tier, files);
    }
    if dropped > 0 {
        warn!("shutdown: dropped {dropped} pending deletions; fsck finds leftover blobs");
    }
}

fn run_job<E: Engine>(
    job: Job<E::Handle>,
    meta: &dyn MetaStore,
    tier: &E,
    files: &Mutex<Handles<E::Handle>>,
) {
    match job {
        Job::Delete(ids) => tier.delete_blobs(&ids),
        Job::Release(h) => drop(h),
        Job::Barrier(tx) => drop(tx.send(())),
        Job::UnlinkHidden(ino) => {
            let res = meta
                .lookup(ROOT_INO, OsStr::new(UNLINKED_DIR))
                .and_then(|dir| meta.unlink(dir.ino, &hidden_name(ino)));
            lock(files).reaping.remove(&ino);
            match res {
                Ok(released) if !released.orphaned.is_empty() => {
                    tier.delete_blobs(&released.orphaned)
                }
                Ok(_) => {}
                Err(e) => error!("unlinking /{UNLINKED_DIR}/{ino}: {e}"),
            }
        }
    }
}

/// Fetches into L1 the blobs of Pinned files at or below `ino` that are not
/// in L1. Runs on the pin thread after a rename, link or share, and for the
/// whole tree at the start (`pin_all`). Stops early when `stop` is set. An
/// entry that fails is logged and skipped; the walk goes on with the rest.
fn fetch_pinned<E: Engine + ?Sized>(meta: &dyn MetaStore, tier: &E, ino: Ino, stop: &AtomicBool) {
    let mut stack = vec![ino];
    while let Some(ino) = stack.pop() {
        if stop.load(Ordering::SeqCst) {
            return;
        }
        match fetch_pinned_entry(meta, tier, ino, &mut stack) {
            // Removed in the meantime.
            Ok(()) | Err(Error::NotFound) => {}
            Err(e) => warn!("fetching pinned blobs: inode {ino} skipped: {e}"),
        }
    }
}

/// One entry of `fetch_pinned`: pushes the children of a directory onto
/// `stack`, fetches the blob of a pinned file.
fn fetch_pinned_entry<E: Engine + ?Sized>(
    meta: &dyn MetaStore,
    tier: &E,
    ino: Ino,
    stack: &mut Vec<Ino>,
) -> Result<()> {
    let attr = meta.getattr(ino)?;
    match attr.kind {
        FileKind::Dir => {
            stack.extend(meta.readdir(ino, 0)?.into_iter().map(|e| e.ino));
        }
        FileKind::File if attr.policy == Policy::Pinned => {
            let id = meta.blob_of(ino)?;
            // A blob that only `upload_early` files pin may keep its
            // chunks punched out of L1.
            if !meta.blob(id)?.in_l1 && !meta.punch_allowed(id).unwrap_or(false) {
                debug!("inode {ino} became pinned, fetching blob {id} into L1");
                if let Err(e) = tier.ensure_l1(id) {
                    warn!("fetching blob {id} of pinned inode {ino}: {e}");
                }
            }
        }
        _ => {}
    }
    Ok(())
}

fn file_type(kind: FileKind) -> FileType {
    match kind {
        FileKind::File => FileType::RegularFile,
        FileKind::Dir => FileType::Directory,
        FileKind::Symlink => FileType::Symlink,
    }
}

fn file_attr(a: &Attr) -> FileAttr {
    FileAttr {
        ino: INodeNo(a.ino),
        size: a.size,
        blocks: a.size.div_ceil(512),
        atime: a.atime,
        mtime: a.mtime,
        ctime: a.ctime,
        crtime: a.ctime,
        kind: file_type(a.kind),
        perm: a.perm,
        nlink: a.nlink,
        uid: a.uid,
        gid: a.gid,
        rdev: 0,
        blksize: BLOCK_SIZE as u32,
        flags: 0,
    }
}

fn time(t: TimeOrNow) -> SystemTime {
    match t {
        TimeOrNow::SpecificTime(t) => t,
        TimeOrNow::Now => SystemTime::now(),
    }
}

fn reply_entry(reply: ReplyEntry, r: Result<Attr>) {
    match r {
        Ok(a) => reply.entry(&TTL, &file_attr(&a), Generation(0)),
        Err(e) => reply.error(errno(&e)),
    }
}

fn reply_empty(reply: ReplyEmpty, r: Result<()>) {
    match r {
        Ok(()) => reply.ok(),
        Err(e) => reply.error(errno(&e)),
    }
}

/// Mount options for tierfs: kernel permission checks, and `allow_other`
/// if requested. `threads` is the number of FUSE worker threads; more than
/// one keeps a blocking fetch from L2 from stalling all other requests.
pub fn mount_config(allow_other: bool, threads: usize) -> fuser::Config {
    let mut config = fuser::Config::default();
    config.mount_options = vec![
        MountOption::FSName("tierfs".into()),
        MountOption::Subtype("tierfs".into()),
        MountOption::DefaultPermissions,
    ];
    if allow_other {
        config.acl = SessionACL::All;
    }
    config.n_threads = Some(threads.max(1));
    config
}

impl<E: Engine> Filesystem for TierFs<E> {
    /// Raises `max_write` and `max_readahead` to 1 MiB (or what the kernel
    /// allows) and asks for async reads and parallel directory operations.
    /// The writeback cache stays off: with it the kernel would report sizes
    /// and write data back later, which conflicts with the engine's size and
    /// dirty bookkeeping.
    fn init(&mut self, _req: &Request, config: &mut KernelConfig) -> std::io::Result<()> {
        if let Err(nearest) = config.set_max_write(MAX_WRITE) {
            let _ = config.set_max_write(nearest);
        }
        if let Err(nearest) = config.set_max_readahead(MAX_READAHEAD) {
            let _ = config.set_max_readahead(nearest);
        }
        for flag in [InitFlags::FUSE_ASYNC_READ, InitFlags::FUSE_PARALLEL_DIROPS] {
            if let Err(refused) = config.add_capabilities(flag) {
                info!("kernel does not offer FUSE capability {refused:?}");
            }
        }
        Ok(())
    }

    fn lookup(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        let r = self.op_lookup(parent.0, name);
        self.count(FuseOp::Lookup, &r);
        reply_entry(reply, r);
    }

    fn getattr(&self, _req: &Request, ino: INodeNo, _fh: Option<FileHandle>, reply: ReplyAttr) {
        let r = self.op_getattr(ino.0);
        self.count(FuseOp::Getattr, &r);
        match r {
            Ok(a) => reply.attr(&TTL, &file_attr(&a)),
            Err(e) => reply.error(errno(&e)),
        }
    }

    fn setattr(
        &self,
        _req: &Request,
        ino: INodeNo,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime: Option<TimeOrNow>,
        mtime: Option<TimeOrNow>,
        _ctime: Option<SystemTime>,
        fh: Option<FileHandle>,
        _crtime: Option<SystemTime>,
        _chgtime: Option<SystemTime>,
        _bkuptime: Option<SystemTime>,
        _flags: Option<fuser::BsdFileFlags>,
        _kill_suid_gid: bool,
        reply: ReplyAttr,
    ) {
        let set = SetAttr {
            size,
            perm: mode.map(|m| (m & 0o7777) as u16),
            uid,
            gid,
            atime: atime.map(time),
            mtime: mtime.map(time),
        };
        let r = self.op_setattr(ino.0, &set, fh.map(|f| f.0));
        self.count(FuseOp::Setattr, &r);
        match r {
            Ok(a) => reply.attr(&TTL, &file_attr(&a)),
            Err(e) => reply.error(errno(&e)),
        }
    }

    fn readlink(&self, _req: &Request, ino: INodeNo, reply: ReplyData) {
        let r = self.op_readlink(ino.0);
        self.count(FuseOp::Readlink, &r);
        match r {
            Ok(p) => reply.data(p.as_os_str().as_encoded_bytes()),
            Err(e) => reply.error(errno(&e)),
        }
    }

    fn mknod(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: u32,
        umask: u32,
        _rdev: u32,
        owner: Owner,
        reply: ReplyEntry,
    ) {
        let r = self.op_mknod(parent.0, name, mode, umask, owner.uid, owner.gid);
        self.count(FuseOp::Mknod, &r);
        reply_entry(reply, r);
    }

    fn mkdir(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: u32,
        umask: u32,
        owner: Owner,
        reply: ReplyEntry,
    ) {
        let r = self.op_mkdir(parent.0, name, mode, umask, owner.uid, owner.gid);
        self.count(FuseOp::Mkdir, &r);
        reply_entry(reply, r);
    }

    fn unlink(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        let r = self.op_unlink(parent.0, name);
        self.count(FuseOp::Unlink, &r);
        reply_empty(reply, r);
    }

    fn rmdir(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        let r = self.op_rmdir(parent.0, name);
        self.count(FuseOp::Rmdir, &r);
        reply_empty(reply, r);
    }

    fn symlink(
        &self,
        _req: &Request,
        parent: INodeNo,
        link_name: &OsStr,
        target: &Path,
        owner: Owner,
        reply: ReplyEntry,
    ) {
        let r = self.op_symlink(parent.0, link_name, target, owner.uid, owner.gid);
        self.count(FuseOp::Symlink, &r);
        reply_entry(reply, r);
    }

    fn rename(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        newparent: INodeNo,
        newname: &OsStr,
        flags: RenameFlags,
        _owner: Option<Owner>,
        reply: ReplyEmpty,
    ) {
        let r = self.op_rename(parent.0, name, newparent.0, newname, flags.bits());
        self.count(FuseOp::Rename, &r);
        reply_empty(reply, r);
    }

    fn link(
        &self,
        _req: &Request,
        ino: INodeNo,
        newparent: INodeNo,
        newname: &OsStr,
        reply: ReplyEntry,
    ) {
        let r = self.op_link(ino.0, newparent.0, newname);
        self.count(FuseOp::Link, &r);
        reply_entry(reply, r);
    }

    fn open(
        &self,
        _req: &Request,
        ino: INodeNo,
        flags: OpenFlags,
        _kill_suid_gid: bool,
        reply: ReplyOpen,
    ) {
        let r = self.op_open(ino.0, flags.0);
        self.count(FuseOp::Open, &r);
        match r {
            Ok(fh) => reply.opened(FileHandle(fh), self.open_flags()),
            Err(e) => reply.error(errno(&e)),
        }
    }

    fn read(
        &self,
        _req: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        size: u32,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        reply: ReplyData,
    ) {
        let r = self.op_read(fh.0, offset, size);
        self.count(FuseOp::Read, &r);
        match r {
            Ok(data) => reply.data(&data),
            Err(e) => reply.error(errno(&e)),
        }
    }

    fn write(
        &self,
        _req: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        data: &[u8],
        _write_flags: WriteFlags,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        reply: ReplyWrite,
    ) {
        let r = self.op_write(fh.0, offset, data);
        self.count(FuseOp::Write, &r);
        match r {
            Ok(n) => reply.written(n),
            Err(e) => reply.error(errno(&e)),
        }
    }

    fn flush(
        &self,
        _req: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        _lock_owner: LockOwner,
        reply: ReplyEmpty,
    ) {
        let r = self.op_flush(fh.0);
        self.count(FuseOp::Flush, &r);
        reply_empty(reply, r);
    }

    fn release(
        &self,
        _req: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        let r = self.op_release(fh.0);
        self.count(FuseOp::Release, &r);
        reply_empty(reply, r);
    }

    fn fsync(
        &self,
        _req: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        _datasync: bool,
        reply: ReplyEmpty,
    ) {
        let r = self.op_fsync(fh.0);
        self.count(FuseOp::Fsync, &r);
        reply_empty(reply, r);
    }

    fn fsyncdir(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        _datasync: bool,
        reply: ReplyEmpty,
    ) {
        let r = self.op_fsyncdir(ino.0);
        self.count(FuseOp::Fsyncdir, &r);
        reply_empty(reply, r);
    }

    fn readdir(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        offset: u64,
        mut reply: ReplyDirectory,
    ) {
        let r = self.op_readdir(ino.0, offset);
        self.count(FuseOp::Readdir, &r);
        match r {
            Ok(entries) => {
                for e in entries {
                    if reply.add(INodeNo(e.ino), e.next_offset, file_type(e.kind), &e.name) {
                        break;
                    }
                }
                reply.ok();
            }
            Err(e) => reply.error(errno(&e)),
        }
    }

    fn statfs(&self, _req: &Request, _ino: INodeNo, reply: ReplyStatfs) {
        let r = self.op_statfs();
        self.count(FuseOp::Statfs, &r);
        match r {
            Ok(s) => reply.statfs(
                s.blocks, s.bfree, s.bavail, s.files, s.ffree, s.bsize, s.namelen, s.bsize,
            ),
            Err(e) => reply.error(errno(&e)),
        }
    }

    fn create(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: u32,
        umask: u32,
        flags: i32,
        _kill_suid_gid: bool,
        owner: Owner,
        reply: ReplyCreate,
    ) {
        let r = self.op_create(parent.0, name, mode, umask, flags, owner.uid, owner.gid);
        self.count(FuseOp::Create, &r);
        match r {
            Ok((a, fh)) => reply.created(
                &TTL,
                &file_attr(&a),
                Generation(0),
                FileHandle(fh),
                self.open_flags(),
            ),
            Err(e) => reply.error(errno(&e)),
        }
    }

    fn copy_file_range(
        &self,
        _req: &Request,
        ino_in: INodeNo,
        fh_in: FileHandle,
        offset_in: u64,
        ino_out: INodeNo,
        fh_out: FileHandle,
        offset_out: u64,
        len: u64,
        _flags: CopyFileRangeFlags,
        reply: ReplyWrite,
    ) {
        let r = self.op_copy_file_range(
            ino_in.0, fh_in.0, offset_in, ino_out.0, fh_out.0, offset_out, len,
        );
        self.count(FuseOp::CopyFileRange, &r);
        match r {
            // MAX_COPY_REPLY fits in u32.
            Ok(n) => reply.written(n.min(MAX_COPY_REPLY) as u32),
            Err(e) => reply.error(errno(&e)),
        }
    }

    fn fallocate(
        &self,
        _req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        length: u64,
        mode: i32,
        reply: ReplyEmpty,
    ) {
        let r = self.op_fallocate(ino.0, fh.0, offset, length, mode);
        self.count(FuseOp::Fallocate, &r);
        reply_empty(reply, r);
    }
}

#[cfg(test)]
mod fakes;
#[cfg(all(test, feature = "real-tier"))]
mod noop_tests;
#[cfg(all(test, feature = "real-tier"))]
mod real_tests;
#[cfg(test)]
mod tests;
