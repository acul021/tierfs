//! Operations that change no file data must cause no data work.
//!
//! Each test puts one blob into one of five states, applies one operation
//! that leaves the file's bytes as they are, runs an upload pass, and
//! checks what moved: writes to L2 (uploads), reads from L2 beyond the
//! bytes the operation read (fetches and refills), writes to L1 (fetches,
//! refills, copies), the chunk bits and the write time of the blob.
//!
//! An operation may cause data work only where the expectation says so
//! (`Allow`). Cases that the design asks for are allowed explicitly with a
//! comment.

use super::*;
use tierfs_metrics::Metrics;

const C: u64 = tierfs_core::CHUNK_SIZE;
/// Three chunks, the last one partial.
const LEN: usize = 2 * C as usize + 1000;
const INO: Ino = 1;
const ID: BlobId = BlobId(0x51);
/// An empty file, the destination of a whole-file copy.
const DST_INO: Ino = 2;
const DST: BlobId = BlobId(0x52);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    /// Tiered, clean, only in L2 (evicted).
    Evicted,
    /// Tiered, clean, in L1 and L2.
    Clean,
    /// Pinned under an `upload_early` rule, every chunk uploaded, the first
    /// two punched out of L1.
    Punched,
    /// Pinned, only in L1, dirty (never uploaded).
    PinnedDirty,
    /// Tiered, written just now: dirty and inside `upload_delay`.
    Fresh,
}

/// What an operation may do besides reading the bytes it asks for.
#[derive(Clone, Copy, Debug, Default)]
struct Allow {
    /// Bring chunks from L2 into L1 (a fetch or a refill).
    fetch: bool,
    /// Write to L2.
    upload: bool,
    /// Mark chunks dirty.
    dirty: bool,
    /// Change the blob's write time (`last_write`, which also sets the
    /// mtime and delays the upload).
    write_time: bool,
}

const NONE: Allow = Allow {
    fetch: false,
    upload: false,
    dirty: false,
    write_time: false,
};

/// Chunks come from L2 into L1 (a fetch or a fill), nothing else.
const FETCH: Allow = Allow {
    fetch: true,
    ..NONE
};

const REAL_WRITE: Allow = Allow {
    fetch: true,
    upload: true,
    dirty: true,
    write_time: true,
};

struct Fx {
    e: Env,
    metrics: Arc<Metrics>,
    data: Vec<u8>,
    l1_writes: Arc<AtomicUsize>,
    l2_writes: Arc<AtomicUsize>,
    /// Handles an operation keeps open through the worker passes.
    held: Mutex<Vec<Handle>>,
}

fn pattern(n: usize) -> Vec<u8> {
    (0..n).map(|i| (i as u8).wrapping_mul(13) | 1).collect()
}

fn noop_cfg(state: State) -> TierConfig {
    TierConfig {
        // Reads of a blob that is not in L1 are never admitted: they are
        // served from L2 and leave nothing in L1. The admission tests
        // cover the other case.
        admit_bytes: u64::MAX,
        admit_window: Duration::ZERO,
        // The defaults of the daemon: no whole fetches on reads, and the
        // read cache on. One read of a chunk keeps nothing in L1.
        whole_fetch: false,
        read_cache: ReadCacheConfig::default(),
        upload_delay: if state == State::Fresh {
            Duration::from_secs(3600)
        } else {
            Duration::ZERO
        },
        ..cfg()
    }
}

/// Counts the data writes to a store.
fn count_writes(s: &MemStore) -> Arc<AtomicUsize> {
    let n = Arc::new(AtomicUsize::new(0));
    let n2 = Arc::clone(&n);
    *lock(&s.s.on_write) = Some(Box::new(move |_| {
        n2.fetch_add(1, Ordering::SeqCst);
    }));
    n
}

fn setup(state: State) -> Fx {
    let meta = Arc::new(FakeMeta::default());
    let l1 = MemStore::new(1 << 40);
    let l2 = MemStore::new(1 << 40);
    let metrics = Arc::new(Metrics::new());
    let tier = Tier::with_metrics(
        meta.clone() as Arc<dyn MetaStore>,
        l1.clone() as Arc<dyn BlobStore>,
        Some(l2.clone() as Arc<dyn BlobStore>),
        noop_cfg(state),
        Some(Arc::clone(&metrics)),
    );
    let e = Env { tier, meta, l1, l2 };
    let data = pattern(LEN);
    let len = LEN as u64;
    match state {
        State::Evicted => {
            e.l2.put(ID, &data);
            e.meta.add_blob(ID, len, false, true, false, 0);
            e.meta.add_inode(INO, ID, Policy::Tiered);
        }
        State::Clean => {
            e.l1.put(ID, &data);
            e.l2.put(ID, &data);
            e.meta.add_blob(ID, len, true, true, false, 0);
            e.meta.add_inode(INO, ID, Policy::Tiered);
        }
        State::Punched => {
            e.l1.put(ID, b"");
            e.meta.add_blob(ID, 0, true, false, true, 0);
            e.meta.add_inode(INO, ID, Policy::Pinned);
            e.meta.set_early(INO, true);
            let w = e.tier.open_ino(INO, true).expect("open");
            w.write_at(&data, 0).expect("write");
            drop(w);
            assert_eq!(e.tier.upload_pass().expect("upload"), 1);
            assert_eq!(e.tier.punch_pass(u64::MAX, 0).expect("punch"), 2);
            let map = e.meta.map(ID);
            assert_eq!(
                (0..3).map(|i| map.l1.get(i)).collect::<Vec<_>>(),
                vec![false, false, true]
            );
            assert!(map.l2.all() && !map.dirty.any());
        }
        State::PinnedDirty => {
            e.l1.put(ID, &data);
            e.meta.add_blob(ID, len, true, false, true, 0);
            e.meta.add_inode(INO, ID, Policy::Pinned);
        }
        State::Fresh => {
            e.l1.put(ID, b"");
            e.meta.add_blob(ID, 0, true, false, true, 0);
            e.meta.add_inode(INO, ID, Policy::Tiered);
            let w = e.tier.open_ino(INO, true).expect("open");
            w.write_at(&data, 0).expect("write");
            drop(w);
            let st = e.meta.state(ID);
            assert!(st.in_l1 && !st.in_l2 && st.dirty);
        }
    }
    // The state is stable: a pass of the workers does nothing.
    assert_eq!(e.tier.upload_pass().expect("upload"), 0);
    let l1_writes = count_writes(&e.l1);
    let l2_writes = count_writes(&e.l2);
    Fx {
        e,
        metrics,
        data,
        l1_writes,
        l2_writes,
        held: Mutex::new(Vec::new()),
    }
}

/// Sum of all series of counter `name` (with its `_total` suffix).
fn counter(m: &Metrics, name: &str) -> u64 {
    let text = m.encode().expect("encode");
    text.lines()
        .filter(|l| l.starts_with(name) && l[name.len()..].starts_with(['{', ' ']))
        .filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok())
        .sum::<f64>() as u64
}

#[derive(PartialEq)]
struct Snap {
    map: ChunkMap,
    last_write: SystemTime,
    /// Length and hash of the L2 blob.
    l2: Option<(usize, u64)>,
    l1_writes: usize,
    l2_writes: usize,
    l2_read_bytes: u64,
    l2_set_lens: usize,
    upload_bytes: u64,
    fetch_bytes: u64,
    refilled: u64,
    reuploaded: u64,
}

fn snap(fx: &Fx) -> Snap {
    let m = &fx.metrics;
    Snap {
        map: fx.e.meta.map(ID),
        last_write: fx.e.meta.state(ID).last_write,
        l2: fx.e.l2.get(ID).map(|d| {
            use std::hash::{Hash, Hasher};
            let mut h = std::collections::hash_map::DefaultHasher::new();
            d.hash(&mut h);
            (d.len(), h.finish())
        }),
        l1_writes: fx.l1_writes.load(Ordering::SeqCst),
        l2_writes: fx.l2_writes.load(Ordering::SeqCst),
        l2_read_bytes: fx.e.l2.read_bytes(),
        l2_set_lens: fx.e.l2.s.set_lens.load(Ordering::SeqCst),
        upload_bytes: counter(m, "tierfs_upload_bytes_total"),
        fetch_bytes: counter(m, "tierfs_fetch_bytes_total"),
        refilled: counter(m, "tierfs_chunks_refilled_total"),
        reuploaded: counter(m, "tierfs_chunks_reuploaded_total"),
    }
}

fn bit_string(b: &tierfs_core::Bits) -> String {
    (0..b.len())
        .map(|i| if b.get(i) { '1' } else { '0' })
        .collect()
}

impl std::fmt::Debug for Snap {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "size {} l1 {} l2 {} dirty {} last_write {:?} L2 blob {:?} \
             L1 writes {} L2 writes {} L2 read bytes {} L2 resizes {} \
             uploaded {} fetched {} refilled {} re-uploaded {}",
            self.map.size,
            bit_string(&self.map.l1),
            bit_string(&self.map.l2),
            bit_string(&self.map.dirty),
            self.last_write
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default(),
            self.l2,
            self.l1_writes,
            self.l2_writes,
            self.l2_read_bytes,
            self.l2_set_lens,
            self.upload_bytes,
            self.fetch_bytes,
            self.refilled,
            self.reuploaded
        )
    }
}

/// The content of the file through a fresh read handle.
fn content(fx: &Fx) -> Vec<u8> {
    let h = fx.e.tier.open_ino(INO, false).expect("open");
    let mut buf = vec![0u8; LEN + 10];
    let mut done = 0;
    loop {
        let n = h.read_at(&mut buf[done..], done as u64).expect("read");
        if n == 0 {
            break;
        }
        done += n;
    }
    buf.truncate(done);
    buf
}

/// An operation: returns the number of bytes it read through the file.
type Op = fn(&Fx) -> u64;

/// Applies `op` to a blob in `state`, runs an upload pass and checks that
/// nothing beyond `allow` happened. Returns the snapshots before the
/// operation, after it, and after the upload pass.
fn check(state: State, op: Op, allow: Allow) -> (Snap, Snap, Snap) {
    let fx = setup(state);
    let before = snap(&fx);
    let read = op(&fx);
    // The fetch workers' share: fills and fetches that the operation
    // queued.
    fx.e.tier.test_fetch_pass().expect("fetch pass");
    let mid = snap(&fx);
    fx.e.tier.upload_pass().expect("upload pass");
    let after = snap(&fx);
    let mut bad: Vec<String> = Vec::new();
    let mut want = |ok: bool, what: &str| {
        if !ok {
            bad.push(what.to_string());
        }
    };
    if !allow.upload {
        want(after.l2 == before.l2, "the L2 blob changed");
        want(after.l2_writes == before.l2_writes, "L2 was written");
        want(
            after.l2_set_lens == before.l2_set_lens,
            "the L2 blob was resized",
        );
        want(
            after.upload_bytes == before.upload_bytes,
            "bytes were uploaded",
        );
        want(
            after.reuploaded == before.reuploaded,
            "chunks were re-uploaded",
        );
        want(after.map.l2 == before.map.l2, "the l2 bits changed");
    }
    if !allow.dirty {
        want(
            mid.map.dirty == before.map.dirty,
            "chunks were marked dirty",
        );
        want(
            after.map.dirty == before.map.dirty,
            "the dirty bits changed",
        );
    }
    if !allow.write_time {
        want(
            after.last_write == before.last_write,
            "the write time changed",
        );
    }
    if !allow.fetch {
        want(after.l1_writes == before.l1_writes, "L1 was written");
        want(
            after.fetch_bytes == before.fetch_bytes,
            "bytes were fetched",
        );
        want(after.refilled == before.refilled, "chunks were refilled");
        want(after.map.l1 == before.map.l1, "the l1 bits changed");
        want(
            after.l2_read_bytes - before.l2_read_bytes <= read,
            "L2 was read beyond the bytes the operation read",
        );
    }
    want(after.map.size == LEN as u64, "the size changed");
    want(content(&fx) == fx.data, "the content changed");
    assert!(
        bad.is_empty(),
        "state {state:?}: {}\nbefore:    {before:?}\nafter op:  {mid:?}\nafter pass: {after:?}",
        bad.join(", ")
    );
    (before, mid, after)
}

// ---------------------------------------------------------------------------
// Operations
// ---------------------------------------------------------------------------

fn open_ro_close(fx: &Fx) -> u64 {
    drop(fx.e.tier.open_ino(INO, false).expect("open"));
    0
}

fn open_rw_close(fx: &Fx) -> u64 {
    drop(fx.e.tier.open_ino(INO, true).expect("open"));
    0
}

fn fsync_ro(fx: &Fx) -> u64 {
    let h = fx.e.tier.open_ino(INO, false).expect("open");
    h.sync().expect("sync");
    0
}

fn fsync_rw(fx: &Fx) -> u64 {
    let h = fx.e.tier.open_ino(INO, true).expect("open");
    h.sync().expect("sync");
    h.sync().expect("sync");
    0
}

fn empty_write(fx: &Fx) -> u64 {
    let h = fx.e.tier.open_ino(INO, true).expect("open");
    h.write_at(&[], 5).expect("write");
    0
}

fn truncate_same(fx: &Fx) -> u64 {
    let h = fx.e.tier.open_ino(INO, true).expect("open");
    h.set_len(LEN as u64).expect("set_len");
    0
}

fn read_small(fx: &Fx) -> u64 {
    let h = fx.e.tier.open_ino(INO, false).expect("open");
    let mut buf = vec![0u8; 4096];
    let n = h.read_at(&mut buf, C + 100).expect("read");
    assert_eq!(buf[..n], fx.data[(C + 100) as usize..][..n]);
    n as u64
}

fn read_all(fx: &Fx) -> u64 {
    let h = fx.e.tier.open_ino(INO, false).expect("open");
    let mut buf = vec![0u8; LEN];
    let mut done = 0;
    while done < LEN {
        let n = h.read_at(&mut buf[done..], done as u64).expect("read");
        assert!(n > 0);
        done += n;
    }
    assert_eq!(buf, fx.data);
    LEN as u64
}

fn read_through_rw_handle(fx: &Fx) -> u64 {
    let h = fx.e.tier.open_ino(INO, true).expect("open");
    let mut buf = vec![0u8; 4096];
    h.read_at(&mut buf, 10).expect("read") as u64
}

/// Opens the file for writing and keeps the handle open through the
/// worker passes without writing (some applications keep their files
/// open read-write).
fn open_rw_held(fx: &Fx) -> u64 {
    let h = fx.e.tier.open_ino(INO, true).expect("open");
    lock(&fx.held).push(h);
    0
}

/// Reads through a handle opened for writing and keeps it open.
fn read_rw_held(fx: &Fx) -> u64 {
    let h = fx.e.tier.open_ino(INO, true).expect("open");
    let mut buf = vec![0u8; 4096];
    let n = h.read_at(&mut buf, 10).expect("read") as u64;
    lock(&fx.held).push(h);
    n
}

fn many_open_close(fx: &Fx) -> u64 {
    for i in 0..50 {
        drop(fx.e.tier.open_ino(INO, i % 2 == 0).expect("open"));
    }
    0
}

fn many_open_close_ro(fx: &Fx) -> u64 {
    for _ in 0..50 {
        drop(fx.e.tier.open_ino(INO, false).expect("open"));
    }
    0
}

/// What `fallocate` does to the blob before it reserves: makes it private.
fn make_private(fx: &Fx) -> u64 {
    let h = fx.e.tier.open_ino(INO, true).expect("open");
    assert_eq!(h.make_private().expect("make_private"), ID);
    0
}

/// The reservation of `fallocate` inside the current size.
fn reserve_within(fx: &Fx) -> u64 {
    fx.e.tier.reserve(ID, LEN as u64).expect("reserve");
    fx.e.tier.reserve(ID, 4096).expect("reserve");
    0
}

/// A whole-file copy into an empty file of the same policy shares the
/// blob.
fn share_into_empty(fx: &Fx) -> u64 {
    let policy = lock(&fx.e.meta.s).inodes[&INO].1;
    fx.e.l1.put(DST, b"");
    fx.e.meta.add_blob(DST, 0, true, false, true, 0);
    fx.e.meta.add_inode(DST_INO, DST, policy);
    let rel = fx.e.tier.share(INO, DST_INO).expect("share");
    assert_eq!(rel.orphaned, vec![DST]);
    fx.e.tier.delete_blobs(&rel.orphaned);
    assert_eq!(fx.e.meta.blob_of(DST_INO).expect("blob"), ID);
    0
}

/// A rename to a pinned path (no `upload_early`): the retag pins the
/// inode, then the pin thread brings the blob into L1 (`ensure_l1`).
fn move_to_pinned(fx: &Fx) -> u64 {
    fx.e.meta.set_early(INO, false);
    fx.e.meta.set_policy(INO, Policy::Pinned);
    fx.e.tier.ensure_l1(ID).expect("ensure_l1");
    0
}

/// A rename to a tiered path without `upload_early`.
fn move_to_tiered(fx: &Fx) -> u64 {
    fx.e.meta.set_early(INO, false);
    fx.e.meta.set_policy(INO, Policy::Tiered);
    0
}

/// Writes the bytes the file already has (a real write per POSIX).
fn write_same_bytes(fx: &Fx) -> u64 {
    let h = fx.e.tier.open_ino(INO, true).expect("open");
    h.write_at(&fx.data[..4096], 0).expect("write");
    0
}

/// Appends and truncates back: the content ends as before, but the file
/// changed in between.
fn append_then_truncate_back(fx: &Fx) -> u64 {
    let h = fx.e.tier.open_ino(INO, true).expect("open");
    h.write_at(b"tail", LEN as u64).expect("write");
    h.set_len(LEN as u64).expect("set_len");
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

cases! {
    // open O_RDONLY, close
    open_ro_evicted: Evicted, open_ro_close, NONE;
    open_ro_clean: Clean, open_ro_close, NONE;
    open_ro_punched: Punched, open_ro_close, NONE;
    open_ro_pinned_dirty: PinnedDirty, open_ro_close, NONE;
    open_ro_fresh: Fresh, open_ro_close, NONE;

    // open O_RDWR or O_WRONLY (the same for the engine), close. The open
    // is lazy: the handle registers as a writer and the blob comes into
    // L1 on the first write.
    open_rw_evicted: Evicted, open_rw_close, NONE;
    open_rw_clean: Clean, open_rw_close, NONE;
    open_rw_punched: Punched, open_rw_close, NONE;
    open_rw_pinned_dirty: PinnedDirty, open_rw_close, NONE;
    open_rw_fresh: Fresh, open_rw_close, NONE;

    // fsync / fdatasync without a write
    fsync_ro_evicted: Evicted, fsync_ro, NONE;
    fsync_ro_clean: Clean, fsync_ro, NONE;
    fsync_ro_punched: Punched, fsync_ro, NONE;
    fsync_ro_pinned_dirty: PinnedDirty, fsync_ro, NONE;
    fsync_ro_fresh: Fresh, fsync_ro, NONE;
    fsync_rw_evicted: Evicted, fsync_rw, NONE;
    fsync_rw_clean: Clean, fsync_rw, NONE;
    fsync_rw_punched: Punched, fsync_rw, NONE;
    fsync_rw_pinned_dirty: PinnedDirty, fsync_rw, NONE;
    fsync_rw_fresh: Fresh, fsync_rw, NONE;

    // write of 0 bytes
    empty_write_evicted: Evicted, empty_write, NONE;
    empty_write_clean: Clean, empty_write, NONE;
    empty_write_punched: Punched, empty_write, NONE;
    empty_write_pinned_dirty: PinnedDirty, empty_write, NONE;
    empty_write_fresh: Fresh, empty_write, NONE;

    // ftruncate / truncate to the current size
    truncate_same_evicted: Evicted, truncate_same, NONE;
    truncate_same_clean: Clean, truncate_same, NONE;
    truncate_same_punched: Punched, truncate_same, NONE;
    truncate_same_pinned_dirty: PinnedDirty, truncate_same, NONE;
    truncate_same_fresh: Fresh, truncate_same, NONE;

    // reads: served from L1 where L1 has the chunk, else from L2 without
    // landing in L1 (the reads are not admitted in this config). A blob
    // that only `upload_early` inodes pin counts as not pinned for the
    // admission, like for the pin thread: a read of a punched chunk follows
    // the episode rule and refills nothing here.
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
    read_rw_handle_evicted: Evicted, read_through_rw_handle, NONE;
    read_rw_handle_punched: Punched, read_through_rw_handle, NONE;

    // a handle opened for writing stays open, idle or reading, through the
    // worker passes
    open_rw_held_evicted: Evicted, open_rw_held, NONE;
    open_rw_held_clean: Clean, open_rw_held, NONE;
    open_rw_held_punched: Punched, open_rw_held, NONE;
    open_rw_held_pinned_dirty: PinnedDirty, open_rw_held, NONE;
    open_rw_held_fresh: Fresh, open_rw_held, NONE;
    read_rw_held_evicted: Evicted, read_rw_held, NONE;
    read_rw_held_clean: Clean, read_rw_held, NONE;
    read_rw_held_punched: Punched, read_rw_held, NONE;

    // repeated open and close
    many_open_close_ro_evicted: Evicted, many_open_close_ro, NONE;
    many_open_close_ro_punched: Punched, many_open_close_ro, NONE;
    many_open_close_evicted: Evicted, many_open_close, NONE;
    many_open_close_clean: Clean, many_open_close, NONE;
    many_open_close_punched: Punched, many_open_close, NONE;
    many_open_close_pinned_dirty: PinnedDirty, many_open_close, NONE;
    many_open_close_fresh: Fresh, many_open_close, NONE;

    // fallocate within the size: make private, then reserve. A blob that
    // no other inode uses is private already, and a reservation within
    // the size of an evicted blob needs no space.
    make_private_evicted: Evicted, make_private, NONE;
    make_private_clean: Clean, make_private, NONE;
    make_private_punched: Punched, make_private, NONE;
    make_private_pinned_dirty: PinnedDirty, make_private, NONE;
    make_private_fresh: Fresh, make_private, NONE;
    reserve_evicted: Evicted, reserve_within, NONE;
    reserve_clean: Clean, reserve_within, NONE;
    reserve_punched: Punched, reserve_within, NONE;
    reserve_pinned_dirty: PinnedDirty, reserve_within, NONE;
    reserve_fresh: Fresh, reserve_within, NONE;

    // whole-file copy into an empty file: shares the blob
    share_evicted: Evicted, share_into_empty, NONE;
    share_clean: Clean, share_into_empty, NONE;
    share_punched: Punched, share_into_empty, NONE;
    share_pinned_dirty: PinnedDirty, share_into_empty, NONE;
    share_fresh: Fresh, share_into_empty, NONE;

    // rename to a pinned path: the blob comes into L1, nothing else
    move_to_pinned_evicted: Evicted, move_to_pinned, FETCH;
    move_to_pinned_clean: Clean, move_to_pinned, NONE;
    // The pin thread skips blobs that only `upload_early` paths pin; after
    // the move the path pins without the option, so the punched chunks
    // come back.
    move_to_pinned_punched: Punched, move_to_pinned, FETCH;
    move_to_pinned_fresh: Fresh, move_to_pinned, NONE;

    // rename to a tiered path
    move_to_tiered_evicted: Evicted, move_to_tiered, NONE;
    move_to_tiered_clean: Clean, move_to_tiered, NONE;
    move_to_tiered_punched: Punched, move_to_tiered, NONE;
    // Never uploaded: the first upload is due now and cleans the chunks
    // (no new write time).
    move_to_tiered_pinned_dirty: PinnedDirty, move_to_tiered, Allow { upload: true, dirty: true, ..NONE };
    move_to_tiered_fresh: Fresh, move_to_tiered, NONE;

    // real changes, for the record
    write_same_bytes_evicted: Evicted, write_same_bytes, REAL_WRITE;
    write_same_bytes_clean: Clean, write_same_bytes, REAL_WRITE;
    write_same_bytes_punched: Punched, write_same_bytes, REAL_WRITE;
    write_same_bytes_pinned_dirty: PinnedDirty, write_same_bytes, REAL_WRITE;
    write_same_bytes_fresh: Fresh, write_same_bytes, REAL_WRITE;
    append_truncate_evicted: Evicted, append_then_truncate_back, REAL_WRITE;
    append_truncate_clean: Clean, append_then_truncate_back, REAL_WRITE;
    append_truncate_punched: Punched, append_then_truncate_back, REAL_WRITE;
}

// ---------------------------------------------------------------------------
// Records of what real writes do
// ---------------------------------------------------------------------------

/// A write of the bytes a clean file already has is a write: the chunk
/// becomes dirty and is uploaded again (only that chunk, in place).
#[test]
fn a_write_of_identical_bytes_uploads_its_chunk_again() {
    let (before, _, after) = check(State::Clean, write_same_bytes, REAL_WRITE);
    assert!(!before.map.dirty.any());
    assert!(!after.map.dirty.any(), "uploaded again: {after:?}");
    assert!(after.last_write > before.last_write);
    assert_eq!(after.l1_writes - before.l1_writes, 1, "the write only");
    assert!(after.upload_bytes > before.upload_bytes);
    assert_eq!(after.l2, before.l2);
}

/// In a punched chunk, the write brings the chunk back from L2 first.
#[test]
fn a_write_of_identical_bytes_into_a_punched_chunk_refills_it() {
    let (before, _, after) = check(State::Punched, write_same_bytes, REAL_WRITE);
    assert_eq!(after.refilled - before.refilled, 1);
    assert!(after.map.l1.get(0));
    assert!(after.reuploaded > before.reuploaded || after.upload_bytes > before.upload_bytes);
}

// ---------------------------------------------------------------------------
// Handles opened for writing that do not write
// ---------------------------------------------------------------------------

/// A handle opened for writing that stays open and only reads is no
/// writer: the blob stays a candidate of the evictor, and a fetch that
/// its reads start does not keep the blob in L1 until the close.
#[test]
fn an_idle_rw_handle_held_open_keeps_nothing_in_l1() {
    let fx = setup(State::Clean);
    read_rw_held(&fx);
    assert_eq!(fx.e.tier.open_count(ID).writers, 0);
    assert_eq!(fx.e.tier.test_evict_all().expect("evict"), 1);
    assert!(!fx.e.meta.state(ID).in_l1);
    assert_eq!(content(&fx), fx.data);
}

/// A handle opened for writing that stays open does not hold back the
/// upload of what another handle wrote.
#[test]
fn an_idle_rw_handle_held_open_holds_back_no_upload() {
    let fx = setup(State::Clean);
    open_rw_held(&fx);
    let w = fx.e.tier.open_ino(INO, true).expect("open");
    w.write_at(b"new", 0).expect("write");
    drop(w);
    assert!(fx.e.meta.state(ID).dirty);
    fx.e.tier.upload_pass().expect("upload pass");
    let st = fx.e.meta.state(ID);
    assert!(!st.dirty && st.in_l2, "not uploaded: {st:?}");
}
