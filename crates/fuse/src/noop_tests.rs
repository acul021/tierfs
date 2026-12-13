//! Operations that change no file data must cause no data work, through
//! the FUSE operations of `TierFs` against the real engine, SQLite
//! metadata and directory stores in a temp dir. Built only with
//! `real-tier`.
//!
//! Each test puts one file into one of five states, applies one operation
//! that leaves the file's bytes as they are, runs one upload pass
//! (`Tier::test_upload_pass`, the engine's workers are not started) and
//! compares: the files of both stores (length, mtime, allocated blocks and,
//! for L2, a hash of the bytes), the blob's chunk bits and write time, the
//! inode's times, and the engine's upload, fetch and refill counters.

use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::hash::{Hash, Hasher};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tierfs_core::*;
use tierfs_meta::SqliteMeta;
use tierfs_metrics::Metrics;
use tierfs_store::LocalDirStore;
use tierfs_tier::{ReadCacheConfig, Tier, TierConfig};

use crate::TierFs;

const RW: i32 = libc::O_RDWR;
/// Three chunks, the last one partial.
const LEN: usize = 2 * CHUNK_SIZE as usize + 1000;

fn n(s: &str) -> &OsStr {
    OsStr::new(s)
}

/// `/pin` is pinned, `/in` pinned with `upload_early`, the rest tiered.
struct Rules;

impl PolicyResolver for Rules {
    fn policy_for(&self, path: &Path) -> Policy {
        if path.starts_with("/pin") || path.starts_with("/in") {
            Policy::Pinned
        } else {
            Policy::Tiered
        }
    }
    fn upload_early_for(&self, path: &Path) -> bool {
        path.starts_with("/in")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    /// `/a/f`: tiered, clean, only in L2 (evicted).
    Evicted,
    /// `/a/f`: tiered, clean, in L1 and L2.
    Clean,
    /// `/in/f`: pinned with `upload_early`, every chunk uploaded, the first
    /// two punched out of L1.
    Punched,
    /// `/pin/f`: pinned, only in L1, dirty (never uploaded).
    PinnedDirty,
    /// `/a/f`: tiered, written just now: dirty and inside `upload_delay`.
    Fresh,
}

/// What an operation may do besides reading the bytes it asks for.
#[derive(Clone, Copy, Debug)]
struct Allow {
    /// Bring chunks from L2 into L1 (a fetch or a refill).
    fetch: bool,
    /// Write to L2.
    upload: bool,
    /// Mark chunks dirty.
    dirty: bool,
    /// Change the blob's write time (delays the upload).
    write_time: bool,
    /// Change the inode's mtime.
    mtime: bool,
    /// Change the inode's ctime.
    ctime: bool,
}

const NONE: Allow = Allow {
    fetch: false,
    upload: false,
    dirty: false,
    write_time: false,
    mtime: false,
    ctime: false,
};

/// Attribute changes: the ctime moves, nothing else.
const CTIME: Allow = Allow {
    ctime: true,
    ..NONE
};

const REAL_WRITE: Allow = Allow {
    fetch: true,
    upload: true,
    dirty: true,
    write_time: true,
    mtime: true,
    ctime: true,
};

struct Fx {
    fs: TierFs<Tier>,
    meta: Arc<SqliteMeta>,
    tier: Arc<Tier>,
    metrics: Arc<Metrics>,
    dir: tempfile::TempDir,
    /// The directory of the file and the file.
    parent: Ino,
    ino: Ino,
    /// Tiered directories `/a` and `/b`, pinned `/pin`, early `/in`.
    a: Ino,
    b: Ino,
    pin: Ino,
    data: Vec<u8>,
}

fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i as u8).wrapping_mul(29) | 1).collect()
}

fn setup(state: State) -> Fx {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("l1")).unwrap();
    std::fs::create_dir(dir.path().join("l2")).unwrap();
    let meta = Arc::new(SqliteMeta::open_in_memory(Policy::Tiered).unwrap());
    let l1 = Arc::new(LocalDirStore::new(dir.path().join("l1")).unwrap());
    let l2 = Arc::new(LocalDirStore::new(dir.path().join("l2")).unwrap());
    let cfg = TierConfig {
        min_free: 0,
        target_free: 0,
        upload_delay: if state == State::Fresh {
            Duration::from_secs(3600)
        } else {
            Duration::ZERO
        },
        upload_workers: 1,
        fetch_workers: 1,
        evict_interval: Duration::from_secs(3600),
        // Reads of a file that is not in L1 are never admitted: they are
        // served from L2 and leave nothing in L1.
        episode_gap: Duration::from_secs(60),
        admit_window: Duration::ZERO,
        admit_bytes: u64::MAX,
        max_fetch_fraction: 1.0,
        chunk_quiet: Duration::ZERO,
        sync_max_bytes: 1 << 30,
        sync_max_age: Duration::from_secs(600),
        write_wait_timeout: Duration::from_secs(5),
        // The defaults of the daemon: no whole fetches on reads, and the
        // read cache on. One read of a chunk keeps nothing in L1.
        whole_fetch: false,
        read_cache: ReadCacheConfig::default(),
    };
    let metrics = Arc::new(Metrics::new());
    let tier = Tier::with_metrics(
        meta.clone(),
        l1.clone(),
        Some(l2.clone()),
        cfg,
        Some(metrics.clone()),
    );
    let fs = TierFs::new(meta.clone(), tier.clone(), Arc::new(Rules));
    let mkdir = |name: &str| fs.op_mkdir(ROOT_INO, n(name), 0o755, 0, 0, 0).unwrap().ino;
    let (a, b, pin, inbox) = (mkdir("a"), mkdir("b"), mkdir("pin"), mkdir("in"));
    let parent = match state {
        State::Evicted | State::Clean | State::Fresh => a,
        State::Punched => inbox,
        State::PinnedDirty => pin,
    };
    let data = pattern(LEN);
    let (attr, fh) = fs.op_create(parent, n("f"), 0o644, 0, RW, 0, 0).unwrap();
    fs.op_write(fh, 0, &data).unwrap();
    fs.op_release(fh).unwrap();
    fs.wait_reaper();
    let ino = attr.ino;
    let id = meta.blob_of(ino).unwrap();
    match state {
        State::Evicted => {
            assert_eq!(tier.test_upload_pass().unwrap(), 1);
            assert_eq!(tier.test_evict_all().unwrap(), 1);
            let st = meta.blob(id).unwrap();
            assert!(!st.in_l1 && st.in_l2 && !st.dirty, "{st:?}");
        }
        State::Clean => {
            assert_eq!(tier.test_upload_pass().unwrap(), 1);
            let st = meta.blob(id).unwrap();
            assert!(st.in_l1 && st.in_l2 && !st.dirty, "{st:?}");
        }
        State::Punched => {
            assert_eq!(tier.test_upload_pass().unwrap(), 1);
            assert_eq!(tier.test_evict_all().unwrap(), 0);
            let map = meta.chunks(id).unwrap();
            assert_eq!(bits(&map.l1), "001", "{map:?}");
            assert!(map.l2.all() && !map.dirty.any(), "{map:?}");
        }
        State::PinnedDirty | State::Fresh => {
            let st = meta.blob(id).unwrap();
            assert!(st.in_l1 && !st.in_l2 && st.dirty, "{st:?}");
        }
    }
    // The state is stable: a pass of the workers does nothing.
    assert_eq!(tier.test_upload_pass().unwrap(), 0);
    Fx {
        fs,
        meta,
        tier,
        metrics,
        dir,
        parent,
        ino,
        a,
        b,
        pin,
        data,
    }
}

impl Drop for Fx {
    fn drop(&mut self) {
        self.tier.shutdown();
    }
}

fn bits(b: &Bits) -> String {
    (0..b.len())
        .map(|i| if b.get(i) { '1' } else { '0' })
        .collect()
}

/// Length, mtime (ns), allocated bytes and a hash of the content.
type FileSnap = (u64, i128, u64, u64);

/// The files of blob `id` under a store root (committed and temporary).
fn files_under(root: &Path, id: BlobId, hash: bool) -> BTreeMap<PathBuf, FileSnap> {
    let hex = id.to_hex();
    let mut out = BTreeMap::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let e = e.unwrap();
            let md = e.metadata().unwrap();
            if md.is_dir() {
                stack.push(e.path());
                continue;
            }
            if e.file_name() != hex.as_str() {
                continue;
            }
            let mtime = i128::from(md.mtime()) * 1_000_000_000 + i128::from(md.mtime_nsec());
            let h = if hash {
                let mut s = std::collections::hash_map::DefaultHasher::new();
                std::fs::read(e.path()).unwrap().hash(&mut s);
                s.finish()
            } else {
                0
            };
            let rel = e.path().strip_prefix(root).unwrap().to_path_buf();
            out.insert(rel, (md.len(), mtime, md.blocks() * 512, h));
        }
    }
    out
}

/// Sum of all series of counter `name` (with its `_total` suffix) whose
/// labels contain `filter`.
fn counter(m: &Metrics, name: &str, filter: &str) -> u64 {
    let text = m.encode().unwrap();
    text.lines()
        .filter(|l| l.starts_with(name) && l[name.len()..].starts_with(['{', ' ']))
        .filter(|l| l.contains(filter))
        .filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok())
        .sum::<f64>() as u64
}

#[derive(PartialEq)]
struct Snap {
    l1_bits: String,
    l2_bits: String,
    dirty_bits: String,
    size: u64,
    last_write: SystemTime,
    mtime: SystemTime,
    ctime: SystemTime,
    l1: BTreeMap<PathBuf, FileSnap>,
    l2: BTreeMap<PathBuf, FileSnap>,
    upload_bytes: u64,
    upload_blobs: u64,
    early_chunks: u64,
    reuploaded: u64,
    fetch_bytes: u64,
    refilled: u64,
    l2_read_bytes: u64,
}

impl std::fmt::Debug for Snap {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let t = |t: SystemTime| t.duration_since(UNIX_EPOCH).unwrap_or_default();
        writeln!(
            f,
            "size {} l1 {} l2 {} dirty {} last_write {:?} mtime {:?} ctime {:?}",
            self.size,
            self.l1_bits,
            self.l2_bits,
            self.dirty_bits,
            t(self.last_write),
            t(self.mtime),
            t(self.ctime)
        )?;
        writeln!(
            f,
            "  uploaded {} bytes {} blobs {} early chunks, re-uploaded {}, fetched {}, \
             refilled {}, read from L2 {}",
            self.upload_bytes,
            self.upload_blobs,
            self.early_chunks,
            self.reuploaded,
            self.fetch_bytes,
            self.refilled,
            self.l2_read_bytes
        )?;
        writeln!(f, "  L1 {:?}", self.l1)?;
        write!(f, "  L2 {:?}", self.l2)
    }
}

impl Fx {
    fn id(&self) -> BlobId {
        self.meta.blob_of(self.ino).unwrap()
    }

    fn snap(&self) -> Snap {
        let id = self.id();
        let map = self.meta.chunks(id).unwrap();
        let st = self.meta.blob(id).unwrap();
        let attr = self.meta.getattr(self.ino).unwrap();
        let m = &*self.metrics;
        Snap {
            l1_bits: bits(&map.l1),
            l2_bits: bits(&map.l2),
            dirty_bits: bits(&map.dirty),
            size: map.size,
            last_write: st.last_write,
            mtime: attr.mtime,
            ctime: attr.ctime,
            l1: files_under(&self.dir.path().join("l1"), id, false),
            l2: files_under(&self.dir.path().join("l2"), id, true),
            upload_bytes: counter(m, "tierfs_upload_bytes_total", ""),
            upload_blobs: counter(m, "tierfs_upload_blobs_total", ""),
            early_chunks: counter(m, "tierfs_chunks_uploaded_early_total", ""),
            reuploaded: counter(m, "tierfs_chunks_reuploaded_total", ""),
            fetch_bytes: counter(m, "tierfs_fetch_bytes_total", ""),
            refilled: counter(m, "tierfs_chunks_refilled_total", ""),
            l2_read_bytes: counter(m, "tierfs_read_bytes_total", "source=\"l2\""),
        }
    }

    fn open(&self, flags: i32) -> u64 {
        self.fs.op_open(self.ino, flags).unwrap()
    }

    /// close(2): flush, then release.
    fn close(&self, fh: u64) {
        self.fs.op_flush(fh).unwrap();
        self.fs.op_release(fh).unwrap();
        self.fs.wait_reaper();
    }

    fn content(&self) -> Vec<u8> {
        let fh = self.open(libc::O_RDONLY);
        let mut out = Vec::new();
        loop {
            let got = self.fs.op_read(fh, out.len() as u64, 1 << 20).unwrap();
            if got.is_empty() {
                break;
            }
            out.extend_from_slice(&got);
        }
        self.close(fh);
        out
    }

    /// Waits until the pin thread brought the blob into L1.
    fn wait_in_l1(&self) {
        let start = Instant::now();
        while !self.meta.blob(self.id()).unwrap().in_l1 {
            assert!(start.elapsed() < Duration::from_secs(10), "not in L1");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// A new empty file in the directory of the file.
    fn empty(&self, name: &str) -> Ino {
        let (attr, fh) = self
            .fs
            .op_create(self.parent, n(name), 0o644, 0, RW, 0, 0)
            .unwrap();
        self.close(fh);
        attr.ino
    }
}

/// An operation. Returns the number of bytes it read through the file.
type Op = fn(&Fx) -> u64;

/// Applies `op` to a file in `state`, runs an upload pass and checks that
/// nothing beyond `allow` happened. Returns the snapshots before, after the
/// operation and after the upload pass.
fn check(state: State, op: Op, allow: Allow) -> (Snap, Snap, Snap) {
    let fx = setup(state);
    let before = fx.snap();
    let read = op(&fx);
    fx.fs.wait_reaper();
    // The fetch workers' share: fills and fetches that the operation
    // queued.
    fx.tier.test_fetch_pass().unwrap();
    let mid = fx.snap();
    fx.tier.test_upload_pass().unwrap();
    let after = fx.snap();
    let mut bad: Vec<&str> = Vec::new();
    let mut want = |ok: bool, what: &'static str| {
        if !ok {
            bad.push(what);
        }
    };
    if !allow.upload {
        want(after.l2 == before.l2, "the L2 store changed");
        want(
            after.upload_bytes == before.upload_bytes,
            "bytes were uploaded",
        );
        want(
            after.upload_blobs == before.upload_blobs,
            "a blob was uploaded",
        );
        want(
            after.early_chunks == before.early_chunks,
            "early chunks were uploaded",
        );
        want(
            after.reuploaded == before.reuploaded,
            "chunks were re-uploaded",
        );
        want(after.l2_bits == before.l2_bits, "the l2 bits changed");
    }
    if !allow.dirty {
        want(
            mid.dirty_bits == before.dirty_bits,
            "chunks were marked dirty",
        );
        want(
            after.dirty_bits == before.dirty_bits,
            "the dirty bits changed",
        );
    }
    if !allow.write_time {
        want(
            after.last_write == before.last_write,
            "the write time changed",
        );
    }
    if !allow.mtime {
        want(after.mtime == before.mtime, "the mtime changed");
    }
    if !allow.ctime {
        want(after.ctime == before.ctime, "the ctime changed");
    }
    if !allow.fetch {
        want(after.l1 == before.l1, "the L1 store changed");
        want(
            after.fetch_bytes == before.fetch_bytes,
            "bytes were fetched",
        );
        want(after.refilled == before.refilled, "chunks were refilled");
        want(after.l1_bits == before.l1_bits, "the l1 bits changed");
        want(
            after.l2_read_bytes - before.l2_read_bytes <= read,
            "L2 was read beyond the bytes the operation read",
        );
    }
    want(after.size == LEN as u64, "the size changed");
    want(fx.content() == fx.data, "the content changed");
    assert!(
        bad.is_empty(),
        "state {state:?}: {}\nbefore:     {before:?}\nafter op:   {mid:?}\nafter pass: {after:?}",
        bad.join(", ")
    );
    (before, mid, after)
}

// ---------------------------------------------------------------------------
// Operations
// ---------------------------------------------------------------------------

fn open_ro(fx: &Fx) -> u64 {
    let fh = fx.open(libc::O_RDONLY);
    fx.close(fh);
    0
}

fn open_rw(fx: &Fx) -> u64 {
    let fh = fx.open(libc::O_RDWR);
    fx.close(fh);
    0
}

fn open_wo(fx: &Fx) -> u64 {
    let fh = fx.open(libc::O_WRONLY);
    fx.close(fh);
    0
}

fn fsync_ro(fx: &Fx) -> u64 {
    let fh = fx.open(libc::O_RDONLY);
    fx.fs.op_fsync(fh).unwrap();
    fx.close(fh);
    0
}

fn fsync_rw(fx: &Fx) -> u64 {
    let fh = fx.open(libc::O_RDWR);
    fx.fs.op_fsync(fh).unwrap();
    fx.fs.op_fsync(fh).unwrap();
    fx.close(fh);
    0
}

fn set(fx: &Fx, set: SetAttr, fh: Option<u64>) {
    fx.fs.op_setattr(fx.ino, &set, fh).unwrap();
}

/// ftruncate(fd, size) on a descriptor opened O_RDWR. The kernel sends
/// the size, the descriptor and the mtime (now): `do_sys_ftruncate` passes
/// `ATTR_MTIME | ATTR_CTIME`, which FUSE sends as `FATTR_MTIME_NOW`.
fn ftruncate_same(fx: &Fx) -> u64 {
    let fh = fx.open(libc::O_RDWR);
    let s = SetAttr {
        size: Some(LEN as u64),
        mtime: Some(SystemTime::now()),
        ..SetAttr::default()
    };
    set(fx, s, Some(fh));
    fx.close(fh);
    0
}

/// truncate(path, size): no descriptor, and the kernel sends the size
/// alone (`vfs_truncate` passes no time attributes).
fn truncate_same(fx: &Fx) -> u64 {
    let size = Some(LEN as u64);
    set(
        fx,
        SetAttr {
            size,
            ..SetAttr::default()
        },
        None,
    );
    0
}

fn chmod(fx: &Fx) -> u64 {
    let perm = Some(0o600);
    set(
        fx,
        SetAttr {
            perm,
            ..SetAttr::default()
        },
        None,
    );
    0
}

fn chown(fx: &Fx) -> u64 {
    let s = SetAttr {
        uid: Some(1234),
        gid: Some(5678),
        ..SetAttr::default()
    };
    set(fx, s, None);
    0
}

/// utimensat with an explicit atime and UTIME_OMIT for the mtime.
fn set_atime(fx: &Fx) -> u64 {
    let atime = Some(UNIX_EPOCH + Duration::from_secs(1_000_000));
    set(
        fx,
        SetAttr {
            atime,
            ..SetAttr::default()
        },
        None,
    );
    0
}

/// utimensat with an explicit mtime (and atime), like `touch -d`.
fn set_mtime(fx: &Fx) -> u64 {
    let t = UNIX_EPOCH + Duration::from_secs(2_000_000);
    let s = SetAttr {
        atime: Some(t),
        mtime: Some(t),
        ..SetAttr::default()
    };
    set(fx, s, None);
    assert_eq!(fx.meta.getattr(fx.ino).unwrap().mtime, t);
    0
}

/// utimensat with UTIME_NOW for both (`touch`): the kernel sends the
/// current time.
fn utime_now(fx: &Fx) -> u64 {
    let now = Some(SystemTime::now());
    let s = SetAttr {
        atime: now,
        mtime: now,
        ..SetAttr::default()
    };
    set(fx, s, None);
    0
}

/// touch(1): open(O_WRONLY | O_CREAT), then utimensat on the descriptor
/// with UTIME_NOW.
fn touch(fx: &Fx) -> u64 {
    let fh = fx.open(libc::O_WRONLY | libc::O_CREAT | libc::O_NONBLOCK);
    let now = Some(SystemTime::now());
    let s = SetAttr {
        atime: now,
        mtime: now,
        ..SetAttr::default()
    };
    fx.fs.op_setattr(fx.ino, &s, Some(fh)).unwrap();
    fx.close(fh);
    0
}

/// A setattr that sets nothing (utimensat with UTIME_OMIT for both, if
/// the kernel sends it at all).
fn set_nothing(fx: &Fx) -> u64 {
    set(fx, SetAttr::default(), None);
    0
}

fn rename_same_dir(fx: &Fx) -> u64 {
    fx.fs
        .op_rename(fx.parent, n("f"), fx.parent, n("g"), 0)
        .unwrap();
    0
}

fn rename_to_tiered(fx: &Fx) -> u64 {
    let to = if fx.parent == fx.b { fx.a } else { fx.b };
    fx.fs.op_rename(fx.parent, n("f"), to, n("f"), 0).unwrap();
    0
}

/// To `/pin`: the pin thread brings the blob into L1.
fn rename_to_pinned(fx: &Fx) -> u64 {
    fx.fs
        .op_rename(fx.parent, n("f"), fx.pin, n("g"), 0)
        .unwrap();
    fx.wait_in_l1();
    0
}

fn link_unlink(fx: &Fx) -> u64 {
    fx.fs.op_link(fx.ino, fx.parent, n("extra")).unwrap();
    assert_eq!(fx.meta.getattr(fx.ino).unwrap().nlink, 2);
    fx.fs.op_unlink(fx.parent, n("extra")).unwrap();
    fx.fs.wait_reaper();
    0
}

/// fallocate within the size.
fn fallocate(fx: &Fx, mode: i32) -> u64 {
    let fh = fx.open(libc::O_RDWR);
    fx.fs.op_fallocate(fx.ino, fh, 0, LEN as u64, mode).unwrap();
    fx.fs.op_fallocate(fx.ino, fh, 4096, 4096, mode).unwrap();
    fx.close(fh);
    0
}

fn fallocate_mode0(fx: &Fx) -> u64 {
    fallocate(fx, 0)
}

fn fallocate_keep_size(fx: &Fx) -> u64 {
    fallocate(fx, libc::FALLOC_FL_KEEP_SIZE)
}

/// Not supported: fails with EOPNOTSUPP and changes nothing.
fn fallocate_punch_hole(fx: &Fx) -> u64 {
    let fh = fx.open(libc::O_RDWR);
    let mode = libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE;
    let r = fx.fs.op_fallocate(fx.ino, fh, 0, 4096, mode);
    assert!(matches!(r, Err(Error::Unsupported)), "{r:?}");
    fx.close(fh);
    0
}

/// `cp` of coreutils 9: copy_file_range of the whole file into a new
/// empty file shares the blob.
fn copy_whole(fx: &Fx) -> u64 {
    let dst = fx.empty("copy");
    let fh_in = fx.open(libc::O_RDONLY);
    let fh_out = fx.fs.op_open(dst, libc::O_WRONLY).unwrap();
    let got = fx
        .fs
        .op_copy_file_range(fx.ino, fh_in, 0, dst, fh_out, 0, 1 << 30)
        .unwrap();
    assert_eq!(got, LEN as u64);
    // The next call of cp's loop gets 0 at the end of the file.
    let got = fx
        .fs
        .op_copy_file_range(fx.ino, fh_in, LEN as u64, dst, fh_out, LEN as u64, 1 << 30)
        .unwrap();
    assert_eq!(got, 0);
    fx.close(fh_in);
    fx.close(fh_out);
    assert_eq!(fx.meta.blob_of(dst).unwrap(), fx.id());
    0
}

fn copy_zero_bytes(fx: &Fx) -> u64 {
    let dst = fx.empty("copy");
    let fh_in = fx.open(libc::O_RDONLY);
    let fh_out = fx.fs.op_open(dst, libc::O_WRONLY).unwrap();
    let got = fx
        .fs
        .op_copy_file_range(fx.ino, fh_in, 0, dst, fh_out, 0, 0)
        .unwrap();
    assert_eq!(got, 0);
    fx.close(fh_in);
    fx.close(fh_out);
    assert_eq!(fx.meta.getattr(dst).unwrap().size, 0);
    // The new empty file would be uploaded; only the source counts here.
    fx.fs.op_unlink(fx.parent, n("copy")).unwrap();
    0
}

fn read_small(fx: &Fx) -> u64 {
    let fh = fx.open(libc::O_RDONLY);
    let off = CHUNK_SIZE + 100;
    let got = fx.fs.op_read(fh, off, 4096).unwrap();
    assert_eq!(got, fx.data[off as usize..][..4096]);
    fx.close(fh);
    got.len() as u64
}

fn read_all(fx: &Fx) -> u64 {
    let fh = fx.open(libc::O_RDONLY);
    let mut done = 0u64;
    loop {
        let got = fx.fs.op_read(fh, done, 128 << 10).unwrap();
        if got.is_empty() {
            break;
        }
        assert_eq!(got, fx.data[done as usize..][..got.len()]);
        done += got.len() as u64;
    }
    fx.close(fh);
    done
}

fn read_rw_handle(fx: &Fx) -> u64 {
    let fh = fx.open(libc::O_RDWR);
    let got = fx.fs.op_read(fh, 0, 4096).unwrap();
    fx.close(fh);
    got.len() as u64
}

fn stat_readdir_statfs(fx: &Fx) -> u64 {
    fx.fs.op_lookup(fx.parent, n("f")).unwrap();
    fx.fs.op_getattr(fx.ino).unwrap();
    let names: Vec<_> = fx.fs.op_readdir(fx.parent, 0).unwrap();
    assert!(names.iter().any(|e| e.name == "f"), "{names:?}");
    fx.fs.op_readdir(ROOT_INO, 0).unwrap();
    fx.fs.op_statfs().unwrap();
    0
}

fn many_open_close(fx: &Fx) -> u64 {
    for i in 0..60 {
        let flags = [libc::O_RDONLY, libc::O_RDWR, libc::O_WRONLY][i % 3];
        let fh = fx.open(flags);
        fx.close(fh);
    }
    0
}

fn many_open_close_ro(fx: &Fx) -> u64 {
    for _ in 0..60 {
        let fh = fx.open(libc::O_RDONLY);
        fx.close(fh);
    }
    0
}

fn write_same_bytes(fx: &Fx) -> u64 {
    let fh = fx.open(libc::O_RDWR);
    fx.fs.op_write(fh, 0, &fx.data[..4096]).unwrap();
    fx.close(fh);
    0
}

fn append_then_truncate_back(fx: &Fx) -> u64 {
    let fh = fx.open(libc::O_RDWR);
    fx.fs.op_write(fh, LEN as u64, b"tail").unwrap();
    let size = Some(LEN as u64);
    set(
        fx,
        SetAttr {
            size,
            ..SetAttr::default()
        },
        Some(fh),
    );
    fx.close(fh);
    0
}

// ---------------------------------------------------------------------------
// The matrix
// ---------------------------------------------------------------------------

macro_rules! cases {
    ($( $(#[$attr:meta])* $name:ident: $state:ident, $op:ident, $allow:expr; )*) => {
        $(
            #[test]
            $(#[$attr])*
            fn $name() {
                check(State::$state, $op, $allow);
            }
        )*
    };
}

/// Every state.
macro_rules! all_states {
    ($( $(#[$attr:meta])* $name:ident: $op:ident, $allow:expr; )*) => {
        $(
            mod $name {
                use super::*;
                cases! {
                    $(#[$attr])* evicted: Evicted, $op, $allow;
                    $(#[$attr])* clean: Clean, $op, $allow;
                    $(#[$attr])* punched: Punched, $op, $allow;
                    $(#[$attr])* pinned_dirty: PinnedDirty, $op, $allow;
                    $(#[$attr])* fresh: Fresh, $op, $allow;
                }
            }
        )*
    };
}

all_states! {
    open_ro_close: open_ro, NONE;
    open_rw_close: open_rw, NONE;
    open_wo_close: open_wo, NONE;
    fsync_ro: fsync_ro, NONE;
    fsync_rw: fsync_rw, NONE;
    chmod: chmod, CTIME;
    chown: chown, CTIME;
    utimensat_atime_only: set_atime, CTIME;
    utimensat_explicit_mtime: set_mtime, Allow { mtime: true, ..CTIME };
    utimensat_now: utime_now, Allow { mtime: true, ..CTIME };
    touch: touch, Allow { mtime: true, ..CTIME };
    setattr_nothing: set_nothing, CTIME;
    rename_same_dir: rename_same_dir, CTIME;
    link_unlink: link_unlink, CTIME;
    fallocate_mode0_within: fallocate_mode0, NONE;
    fallocate_keep_size_within: fallocate_keep_size, NONE;
    fallocate_punch_hole: fallocate_punch_hole, NONE;
    copy_whole_file: copy_whole, NONE;
    copy_zero_bytes: copy_zero_bytes, NONE;
    stat_readdir_statfs: stat_readdir_statfs, NONE;
    many_open_close: many_open_close, NONE;
    many_open_close_ro: many_open_close_ro, NONE;
}

// ftruncate and truncate to the current size. ftruncate on Linux sets the
// mtime and ctime even if the size stays (POSIX asks for it only if the
// size changes): the kernel sends the mtime, so the times may move.
// truncate(path) to the same size sends the size alone, and tierfs keeps
// both times (POSIX allows it; ext4 and tmpfs move them). The blob must
// not change in either case.
const TRUNCATE: Allow = Allow {
    mtime: true,
    ..CTIME
};

all_states! {
    ftruncate_same_size: ftruncate_same, TRUNCATE;
    truncate_same_size: truncate_same, NONE;
}

cases! {
    // Reads come from L1 where it has the chunk, else from L2 without
    // landing in L1 (not admitted in this config). A blob that only
    // `upload_early` paths pin counts as not pinned for the admission, as
    // for the pin thread: a read of a punched chunk follows the episode
    // rule. A handle opened for writing reads like one opened for reading
    // until it writes.
    read_small_evicted: Evicted, read_small, NONE;
    read_small_clean: Clean, read_small, NONE;
    read_small_punched: Punched, read_small, NONE;
    read_small_pinned_dirty: PinnedDirty, read_small, NONE;
    read_small_fresh: Fresh, read_small, NONE;
    read_all_evicted: Evicted, read_all, NONE;
    read_all_clean: Clean, read_all, NONE;
    read_all_punched: Punched, read_all, NONE;
    read_all_pinned_dirty: PinnedDirty, read_all, NONE;
    read_all_fresh: Fresh, read_all, NONE;
    read_rw_handle_evicted: Evicted, read_rw_handle, NONE;
    read_rw_handle_clean: Clean, read_rw_handle, NONE;
    read_rw_handle_punched: Punched, read_rw_handle, NONE;
    read_rw_handle_pinned_dirty: PinnedDirty, read_rw_handle, NONE;
    read_rw_handle_fresh: Fresh, read_rw_handle, NONE;

    // Renames between rules. The blob stays where it is; a move to a
    // pinned path brings it into L1 (fetch or refill), and nothing else.
    rename_tiered_to_tiered_evicted: Evicted, rename_to_tiered, CTIME;
    rename_tiered_to_tiered_clean: Clean, rename_to_tiered, CTIME;
    rename_tiered_to_tiered_fresh: Fresh, rename_to_tiered, CTIME;
    rename_tiered_to_pinned_evicted: Evicted, rename_to_pinned, Allow { fetch: true, ..CTIME };
    rename_tiered_to_pinned_clean: Clean, rename_to_pinned, CTIME;
    rename_tiered_to_pinned_fresh: Fresh, rename_to_pinned, CTIME;
    // From a pinned path. The early file is uploaded already; the file
    // that never was is uploaded now, with its write time unchanged.
    rename_early_to_tiered_punched: Punched, rename_to_tiered, CTIME;
    rename_pinned_to_tiered_dirty: PinnedDirty, rename_to_tiered, Allow { upload: true, dirty: true, ..CTIME };
    // From the early rule to a pinned path without it: the punched chunks
    // come back.
    rename_early_to_pinned_punched: Punched, rename_to_pinned, Allow { fetch: true, ..CTIME };

    // Real changes, for the record: a write of the bytes the file has is a
    // write, and so is an append that a truncation takes back.
    write_same_bytes_evicted: Evicted, write_same_bytes, REAL_WRITE;
    write_same_bytes_clean: Clean, write_same_bytes, REAL_WRITE;
    write_same_bytes_punched: Punched, write_same_bytes, REAL_WRITE;
    write_same_bytes_pinned_dirty: PinnedDirty, write_same_bytes, REAL_WRITE;
    write_same_bytes_fresh: Fresh, write_same_bytes, REAL_WRITE;
    append_truncate_back_clean: Clean, append_then_truncate_back, REAL_WRITE;
    append_truncate_back_punched: Punched, append_then_truncate_back, REAL_WRITE;
}

/// A clean file written with the bytes it has: the chunk is dirty, and the
/// next pass uploads it again (only that chunk).
#[test]
fn a_write_of_identical_bytes_uploads_its_chunk_again() {
    let (before, mid, after) = check(State::Clean, write_same_bytes, REAL_WRITE);
    assert_eq!(mid.dirty_bits, "100");
    assert_eq!(after.dirty_bits, "000");
    assert!(after.upload_bytes > before.upload_bytes);
    // Only that chunk, in place (the metrics count it as an upload of the
    // blob too).
    assert!(after.upload_bytes - before.upload_bytes <= CHUNK_SIZE);
}

/// The engine's state of the copy: both inodes use one blob, and nothing
/// was written to L1 for it.
#[test]
fn a_whole_file_copy_of_an_evicted_file_stays_in_l2() {
    let fx = setup(State::Evicted);
    let before = fx.snap();
    copy_whole(&fx);
    let after = fx.snap();
    assert_eq!(after.l1_bits, "000");
    assert!(after.l1.is_empty(), "{after:?}");
    assert_eq!(after.l2, before.l2);
}

/// The state of a new empty file (uploaded), and the open of it that
/// `apply` makes: the blob must stay as it is. Returns the inode's
/// attributes before and after.
fn o_trunc_empty(apply: impl Fn(&Fx, Ino)) -> (Attr, Attr) {
    let fx = setup(State::Clean);
    let ino = fx.empty("empty");
    let id = fx.meta.blob_of(ino).unwrap();
    fx.tier.test_upload_pass().unwrap();
    let st = fx.meta.blob(id).unwrap();
    let attr = fx.meta.getattr(ino).unwrap();
    let l2 = files_under(&fx.dir.path().join("l2"), id, true);
    let uploaded = counter(&fx.metrics, "tierfs_upload_bytes_total", "");
    std::thread::sleep(Duration::from_millis(2));
    apply(&fx, ino);
    fx.tier.test_upload_pass().unwrap();
    let st2 = fx.meta.blob(id).unwrap();
    let attr2 = fx.meta.getattr(ino).unwrap();
    assert_eq!(st2.last_write, st.last_write, "write time");
    assert_eq!((st2.dirty, st2.in_l2), (st.dirty, st.in_l2));
    assert_eq!(files_under(&fx.dir.path().join("l2"), id, true), l2);
    assert_eq!(
        counter(&fx.metrics, "tierfs_upload_bytes_total", ""),
        uploaded
    );
    (attr, attr2)
}

/// `open(O_TRUNC)` as the kernel sends it: `init` does not ask for
/// `FUSE_ATOMIC_O_TRUNC`, so the kernel opens without `O_TRUNC` and then
/// truncates to 0 with a setattr that carries no file handle (it passes
/// no file for `ATTR_OPEN`) and the mtime set to now.
fn o_trunc_as_the_kernel_sends_it(fx: &Fx, ino: Ino) {
    let fh = fx.fs.op_open(ino, RW).unwrap();
    let s = SetAttr {
        size: Some(0),
        mtime: Some(SystemTime::now()),
        ..SetAttr::default()
    };
    fx.fs.op_setattr(ino, &s, None).unwrap();
    fx.close(fh);
}

/// `open(O_TRUNC)` of an empty file changes no data. The mtime and ctime
/// move: POSIX asks for that on every `O_TRUNC` of an existing file, and
/// Linux does it.
#[test]
fn open_o_trunc_of_an_empty_file_as_the_kernel_sends_it_changes_no_data() {
    let (before, after) = o_trunc_empty(o_trunc_as_the_kernel_sends_it);
    assert!(after.mtime > before.mtime, "mtime");
    assert!(after.ctime > before.ctime, "ctime");
}

/// `open(O_TRUNC)` through `op_open` itself, as with
/// `FUSE_ATOMIC_O_TRUNC` (which `init` does not ask for): no data work
/// for an empty file either, and new times as POSIX asks for.
#[test]
fn open_o_trunc_of_an_empty_file_through_op_open_changes_no_data() {
    let (before, after) = o_trunc_empty(|fx, ino| {
        for flags in [RW | libc::O_TRUNC, libc::O_WRONLY | libc::O_TRUNC] {
            let fh = fx.fs.op_open(ino, flags).unwrap();
            fx.close(fh);
        }
    });
    assert!(after.mtime > before.mtime, "mtime");
    assert!(after.ctime > before.ctime, "ctime");
}

/// `open(O_TRUNC)` of a non-empty file as the kernel sends it truncates
/// the file and moves the mtime and ctime.
#[test]
fn open_o_trunc_of_a_non_empty_file_moves_the_times() {
    let fx = setup(State::Clean);
    let before = fx.meta.getattr(fx.ino).unwrap();
    std::thread::sleep(Duration::from_millis(2));
    o_trunc_as_the_kernel_sends_it(&fx, fx.ino);
    let after = fx.meta.getattr(fx.ino).unwrap();
    assert_eq!(after.size, 0);
    assert!(after.mtime > before.mtime, "mtime");
    assert!(after.ctime > before.ctime, "ctime");
    assert!(fx.content().is_empty());
}

/// A setattr that sets nothing (`chown(f, -1, -1)`) moves the ctime, as
/// on Linux. A truncation to the current size without a time
/// (`truncate(path)`) moves neither time, which POSIX allows.
#[test]
fn an_empty_setattr_moves_the_ctime_a_same_size_truncate_does_not() {
    let fx = setup(State::Clean);
    let before = fx.meta.getattr(fx.ino).unwrap();
    std::thread::sleep(Duration::from_millis(2));
    truncate_same(&fx);
    let mid = fx.meta.getattr(fx.ino).unwrap();
    assert_eq!((mid.mtime, mid.ctime), (before.mtime, before.ctime));
    set_nothing(&fx);
    let after = fx.meta.getattr(fx.ino).unwrap();
    assert_eq!(after.mtime, before.mtime);
    assert!(after.ctime > before.ctime, "ctime");
}
