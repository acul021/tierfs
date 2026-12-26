//! Tests against the real engine (`tierfs-tier`), SQLite metadata and
//! directory blob stores in a temp dir. Built only with `real-tier`.

use std::ffi::OsStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use tierfs_core::*;
use tierfs_meta::SqliteMeta;
use tierfs_store::LocalDirStore;
use tierfs_tier::{ReadCacheConfig, Tier, TierConfig};

use crate::fakes::Prefixes;
use crate::TierFs;

const RW: i32 = libc::O_RDWR;

fn n(s: &str) -> &OsStr {
    OsStr::new(s)
}

/// An L2 store whose reads sleep while `slow` is set.
struct SlowStore {
    inner: LocalDirStore,
    slow: Arc<AtomicBool>,
    /// `space` hangs while this is set, like a dead network mount.
    hang_space: AtomicBool,
    space_calls: AtomicU64,
}

struct SlowFile {
    inner: Box<dyn BlobFile>,
    slow: Arc<AtomicBool>,
}

impl BlobFile for SlowFile {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        if self.slow.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(300));
        }
        self.inner.read_at(buf, offset)
    }
    fn write_at(&self, buf: &[u8], offset: u64) -> Result<()> {
        self.inner.write_at(buf, offset)
    }
    fn set_len(&self, len: u64) -> Result<()> {
        self.inner.set_len(len)
    }
    fn len(&self) -> Result<u64> {
        self.inner.len()
    }
    fn sync(&self) -> Result<()> {
        self.inner.sync()
    }
}

impl BlobStore for SlowStore {
    fn open(&self, id: BlobId, writable: bool) -> Result<Box<dyn BlobFile>> {
        Ok(Box::new(SlowFile {
            inner: self.inner.open(id, writable)?,
            slow: self.slow.clone(),
        }))
    }
    fn create(&self, id: BlobId) -> Result<Box<dyn BlobFile>> {
        self.inner.create(id)
    }
    fn commit(&self, id: BlobId) -> Result<()> {
        self.inner.commit(id)
    }
    fn abort(&self, id: BlobId) -> Result<()> {
        self.inner.abort(id)
    }
    fn delete(&self, id: BlobId) -> Result<()> {
        self.inner.delete(id)
    }
    fn exists(&self, id: BlobId) -> Result<bool> {
        self.inner.exists(id)
    }
    fn space(&self) -> Result<Space> {
        self.space_calls.fetch_add(1, Ordering::SeqCst);
        while self.hang_space.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(10));
        }
        self.inner.space()
    }
    fn list(&self) -> Result<Vec<BlobId>> {
        self.inner.list()
    }
}

/// Delegates to SQLite, but the first `getattr` of `delay_ino` after it is
/// set sleeps for 300 ms. `op_open` calls `getattr` after it registered the
/// open, so this holds an open in flight.
struct HookMeta {
    inner: Arc<SqliteMeta>,
    delay_ino: AtomicU64,
    /// If set, the delayed `getattr` fails after its sleep.
    fail_delayed: AtomicBool,
}

impl MetaStore for HookMeta {
    fn lookup(&self, parent: Ino, name: &OsStr) -> Result<Attr> {
        self.inner.lookup(parent, name)
    }
    fn getattr(&self, ino: Ino) -> Result<Attr> {
        let hit = ino != 0
            && self
                .delay_ino
                .compare_exchange(ino, 0, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok();
        if hit {
            std::thread::sleep(Duration::from_millis(300));
            if self.fail_delayed.swap(false, Ordering::SeqCst) {
                return Err(Error::Other("injected getattr failure".into()));
            }
        }
        self.inner.getattr(ino)
    }
    fn setattr(&self, ino: Ino, set: &SetAttr) -> Result<Attr> {
        self.inner.setattr(ino, set)
    }
    fn readdir(&self, dir: Ino, offset: u64) -> Result<Vec<DirEntry>> {
        self.inner.readdir(dir, offset)
    }
    fn create(&self, parent: Ino, name: &OsStr, node: &NewNode, policy: Policy) -> Result<Attr> {
        self.inner.create(parent, name, node, policy)
    }
    fn unlink(&self, parent: Ino, name: &OsStr) -> Result<Released> {
        self.inner.unlink(parent, name)
    }
    fn rmdir(&self, parent: Ino, name: &OsStr) -> Result<()> {
        self.inner.rmdir(parent, name)
    }
    fn rename(&self, p: Ino, n: &OsStr, np: Ino, nn: &OsStr) -> Result<Released> {
        self.inner.rename(p, n, np, nn)
    }
    fn link(&self, ino: Ino, new_parent: Ino, new_name: &OsStr) -> Result<Attr> {
        self.inner.link(ino, new_parent, new_name)
    }
    fn readlink(&self, ino: Ino) -> Result<std::path::PathBuf> {
        self.inner.readlink(ino)
    }
    fn paths(&self, ino: Ino) -> Result<Vec<std::path::PathBuf>> {
        self.inner.paths(ino)
    }
    fn retag(&self, ino: Ino, resolver: &dyn PolicyResolver) -> Result<()> {
        self.inner.retag(ino, resolver)
    }
    fn retag_changed(&self, ino: Ino, resolver: &dyn PolicyResolver) -> Result<Vec<BlobId>> {
        self.inner.retag_changed(ino, resolver)
    }
    fn blob_of(&self, ino: Ino) -> Result<BlobId> {
        self.inner.blob_of(ino)
    }
    fn blob(&self, id: BlobId) -> Result<BlobState> {
        self.inner.blob(id)
    }
    fn share_blob(&self, src: Ino, dst: Ino) -> Result<Released> {
        self.inner.share_blob(src, dst)
    }
    fn replace_blob(&self, ino: Ino, new: BlobId, size: u64) -> Result<Released> {
        self.inner.replace_blob(ino, new, size)
    }
    fn update_layers(&self, id: BlobId, update: LayerUpdate) -> Result<()> {
        self.inner.update_layers(id, update)
    }
    fn record_write(&self, id: BlobId, size: u64, now: std::time::SystemTime) -> Result<()> {
        self.inner.record_write(id, size, now)
    }
    fn record_access(&self, id: BlobId, now: std::time::SystemTime) -> Result<()> {
        self.inner.record_access(id, now)
    }
    fn upload_candidates(&self, q: std::time::SystemTime, limit: usize) -> Result<Vec<BlobState>> {
        self.inner.upload_candidates(q, limit)
    }
    fn eviction_candidates(
        &self,
        after: Option<(SystemTime, BlobId)>,
        limit: usize,
    ) -> Result<Vec<BlobState>> {
        self.inner.eviction_candidates(after, limit)
    }
    fn l1_bytes(&self) -> Result<u64> {
        self.inner.l1_bytes()
    }
    fn set_reservation(&self, id: BlobId, bytes: u64) -> Result<()> {
        self.inner.set_reservation(id, bytes)
    }
    fn set_reservation_if(&self, id: BlobId, expected: u64, new: u64) -> Result<bool> {
        self.inner.set_reservation_if(id, expected, new)
    }
    fn reservation(&self, id: BlobId) -> Result<u64> {
        self.inner.reservation(id)
    }
    fn reservations(&self) -> Result<Vec<(BlobId, u64)>> {
        self.inner.reservations()
    }
    fn chunks(&self, id: BlobId) -> Result<tierfs_core::ChunkMap> {
        self.inner.chunks(id)
    }
    fn write_chunks(
        &self,
        id: BlobId,
        map: &tierfs_core::ChunkMap,
        write: Option<std::time::SystemTime>,
    ) -> Result<()> {
        self.inner.write_chunks(id, map, write)
    }
    fn touch_write(&self, id: BlobId, now: std::time::SystemTime) -> Result<()> {
        self.inner.touch_write(id, now)
    }
    fn dirty_not_in_l1(&self) -> Result<Vec<BlobId>> {
        self.inner.dirty_not_in_l1()
    }
    fn early_upload_candidates(
        &self,
        after: Option<(std::time::SystemTime, BlobId)>,
        limit: usize,
    ) -> Result<Vec<BlobState>> {
        self.inner.early_upload_candidates(after, limit)
    }
    fn punch_candidates(&self, limit: usize) -> Result<Vec<(BlobState, u64)>> {
        self.inner.punch_candidates(limit)
    }
}

struct Env {
    fs: TierFs<Tier>,
    meta: Arc<SqliteMeta>,
    hook: Arc<HookMeta>,
    tier: Arc<Tier>,
    l1: Arc<LocalDirStore>,
    l2: Arc<SlowStore>,
    _dir: tempfile::TempDir,
}

fn env() -> Env {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("l1")).unwrap();
    std::fs::create_dir(dir.path().join("l2")).unwrap();
    let meta = Arc::new(SqliteMeta::open_in_memory(Policy::Tiered).unwrap());
    let l1 = Arc::new(LocalDirStore::new(dir.path().join("l1")).unwrap());
    let l2 = Arc::new(SlowStore {
        inner: LocalDirStore::new(dir.path().join("l2")).unwrap(),
        slow: Arc::new(AtomicBool::new(false)),
        hang_space: AtomicBool::new(false),
        space_calls: AtomicU64::new(0),
    });
    let cfg = TierConfig {
        min_free: 0,
        target_free: 0,
        // No upload or eviction behind the tests' back.
        upload_delay: Duration::from_secs(3600),
        upload_workers: 1,
        fetch_workers: 1,
        evict_interval: Duration::from_secs(3600),
        // Admit every read at once.
        episode_gap: Duration::from_secs(60),
        admit_window: Duration::from_secs(1800),
        admit_bytes: 0,
        max_fetch_fraction: 1.0,
        chunk_quiet: Duration::ZERO,
        sync_max_bytes: 1 << 30,
        sync_max_age: Duration::from_secs(600),
        write_wait_timeout: Duration::from_secs(5),
        whole_fetch: true,
        read_cache: ReadCacheConfig::OFF,
    };
    let tier = Tier::new(meta.clone(), l1.clone(), Some(l2.clone()), cfg);
    tier.start().unwrap();
    let hook = Arc::new(HookMeta {
        inner: meta.clone(),
        delay_ino: AtomicU64::new(0),
        fail_delayed: AtomicBool::new(false),
    });
    let fs = TierFs::new(hook.clone(), tier.clone(), Arc::new(Prefixes(vec!["/pin"])));
    Env {
        fs,
        meta,
        hook,
        tier,
        l1,
        l2,
        _dir: dir,
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        self.tier.shutdown();
    }
}

impl Env {
    fn mkdir(&self, parent: Ino, name: &str) -> Ino {
        self.fs
            .op_mkdir(parent, n(name), 0o755, 0, 0, 0)
            .unwrap()
            .ino
    }

    fn file(&self, parent: Ino, name: &str, data: &[u8]) -> Ino {
        let (attr, fh) = self
            .fs
            .op_create(parent, n(name), 0o644, 0, RW, 0, 0)
            .unwrap();
        self.fs.op_write(fh, 0, data).unwrap();
        self.fs.op_release(fh).unwrap();
        self.fs.wait_reaper();
        attr.ino
    }

    fn read_all(&self, ino: Ino) -> Vec<u8> {
        let fh = self.fs.op_open(ino, libc::O_RDONLY).unwrap();
        let data = self.fs.op_read(fh, 0, 64 << 20).unwrap();
        self.fs.op_release(fh).unwrap();
        self.fs.wait_reaper();
        data
    }
}

#[test]
fn share_with_open_dst_then_read_and_write_through_it() {
    let e = env();
    let pin = e.mkdir(ROOT_INO, "pin");
    let arch = e.mkdir(ROOT_INO, "archive");
    let src = e.file(pin, "src", b"shared bytes");
    let src_id = e.meta.blob_of(src).unwrap();
    let (dst, fh_out) = e.fs.op_create(arch, n("dst"), 0o644, 0, RW, 0, 0).unwrap();
    let old = e.meta.blob_of(dst.ino).unwrap();
    let fh_ro = e.fs.op_open(dst.ino, libc::O_RDONLY).unwrap();
    let fh_in = e.fs.op_open(src, libc::O_RDONLY).unwrap();

    let got =
        e.fs.op_copy_file_range(src, fh_in, 0, dst.ino, fh_out, 0, 1 << 20)
            .unwrap();
    assert_eq!(got, 12);
    assert_eq!(e.meta.blob_of(dst.ino).unwrap(), src_id);
    assert_eq!(e.fs.op_read(fh_out, 0, 100).unwrap(), b"shared bytes");
    assert_eq!(e.fs.op_read(fh_ro, 0, 100).unwrap(), b"shared bytes");

    e.fs.op_write(fh_out, 0, b"S").unwrap();
    assert_eq!(e.fs.op_read(fh_out, 0, 100).unwrap(), b"Shared bytes");
    assert_eq!(e.fs.op_read(fh_ro, 0, 100).unwrap(), b"Shared bytes");
    assert_eq!(e.fs.op_read(fh_in, 0, 100).unwrap(), b"shared bytes");
    assert_ne!(e.meta.blob_of(dst.ino).unwrap(), src_id);
    for fh in [fh_out, fh_ro, fh_in] {
        e.fs.op_release(fh).unwrap();
    }
    e.fs.wait_reaper();
    assert!(!e.l1.exists(old).unwrap());
    assert_eq!(e.read_all(dst.ino), b"Shared bytes");
    assert_eq!(e.read_all(src), b"shared bytes");
}

#[test]
fn unlink_while_open_then_keep_writing_and_reading() {
    let e = env();
    let f = e.file(ROOT_INO, "f", b"abc");
    let id = e.meta.blob_of(f).unwrap();
    let fh = e.fs.op_open(f, RW).unwrap();
    e.fs.op_unlink(ROOT_INO, n("f")).unwrap();
    assert_eq!(errno_of(e.fs.op_lookup(ROOT_INO, n("f"))), libc::ENOENT);

    e.fs.op_write(fh, 3, b"def").unwrap();
    assert_eq!(e.fs.op_read(fh, 0, 100).unwrap(), b"abcdef");
    assert_eq!(e.fs.op_getattr(f).unwrap().size, 6);
    e.fs.op_fsync(fh).unwrap();

    e.fs.op_release(fh).unwrap();
    e.fs.wait_reaper();
    assert_eq!(errno_of(e.fs.op_getattr(f)), libc::ENOENT);
    assert!(!e.l1.exists(id).unwrap());
    let dir = e.meta.lookup(ROOT_INO, n(crate::UNLINKED_DIR)).unwrap();
    assert!(e.meta.readdir(dir.ino, 0).unwrap().is_empty());
}

#[test]
fn hardlink_pinned_to_tiered_then_unlink_pinned_name() {
    let e = env();
    let pin = e.mkdir(ROOT_INO, "pin");
    let arch = e.mkdir(ROOT_INO, "archive");
    let f = e.file(pin, "f", b"payload");
    let id = e.meta.blob_of(f).unwrap();
    e.fs.op_link(f, arch, n("f")).unwrap();
    assert_eq!(e.fs.op_getattr(f).unwrap().policy, Policy::Pinned);
    assert_eq!(e.meta.blob(id).unwrap().pinned_refs, 1);

    e.fs.op_unlink(pin, n("f")).unwrap();
    assert_eq!(e.fs.op_getattr(f).unwrap().policy, Policy::Tiered);
    let b = e.meta.blob(id).unwrap();
    assert_eq!((b.refs, b.pinned_refs), (1, 0));
    // Now it is an upload candidate.
    let far = std::time::SystemTime::now() + Duration::from_secs(10);
    let cands = e.meta.upload_candidates(far, 10).unwrap();
    assert!(cands.iter().any(|c| c.id == id));
}

#[test]
fn unlink_during_a_slow_l2_fetch_returns_quickly() {
    let e = env();
    let data = vec![7u8; 4 << 20];
    let f = e.file(ROOT_INO, "f", &data);
    let id = e.meta.blob_of(f).unwrap();

    // Put the blob into L2 and evict it from L1 by hand.
    let w = e.l2.create(id).unwrap();
    w.write_at(&data, 0).unwrap();
    w.sync().unwrap();
    drop(w);
    e.l2.commit(id).unwrap();
    e.meta
        .update_layers(
            id,
            LayerUpdate {
                in_l1: Some(false),
                in_l2: Some(true),
                dirty: Some(false),
            },
        )
        .unwrap();
    e.l1.delete(id).unwrap();

    // A fetch of 4 MiB with 300 ms per read runs for a second or more.
    e.l2.slow.store(true, Ordering::SeqCst);
    let tier = e.tier.clone();
    let fetch = std::thread::spawn(move || tier.ensure_l1(id));
    std::thread::sleep(Duration::from_millis(100));

    let t0 = Instant::now();
    e.fs.op_unlink(ROOT_INO, n("f")).unwrap();
    let took = t0.elapsed();
    assert!(took < Duration::from_millis(250), "unlink took {took:?}");

    let _ = fetch.join().unwrap();
    e.fs.wait_reaper();
    e.l2.slow.store(false, Ordering::SeqCst);
    assert!(!e.l2.exists(id).unwrap());
    assert!(!e.l1.exists(id).unwrap());
}

fn errno_of<T: std::fmt::Debug>(r: Result<T>) -> i32 {
    r.unwrap_err().errno()
}

#[test]
fn unlink_racing_an_open_in_flight_keeps_the_file() {
    let e = env();
    let f = e.file(ROOT_INO, "f", b"abc");
    let id = e.meta.blob_of(f).unwrap();
    e.hook.delay_ino.store(f, Ordering::SeqCst);
    std::thread::scope(|s| {
        let opener = s.spawn(|| e.fs.op_open(f, RW));
        // The open is now registered and sleeping in getattr.
        std::thread::sleep(Duration::from_millis(100));
        e.fs.op_unlink(ROOT_INO, n("f")).unwrap();
        let fh = opener.join().unwrap().unwrap();

        e.fs.op_write(fh, 3, b"def").unwrap();
        assert_eq!(e.fs.op_read(fh, 0, 100).unwrap(), b"abcdef");
        assert_eq!(e.fs.op_getattr(f).unwrap().nlink, 0);
        e.fs.op_release(fh).unwrap();
    });
    e.fs.wait_reaper();
    assert_eq!(errno_of(e.fs.op_getattr(f)), libc::ENOENT);
    assert!(!e.l1.exists(id).unwrap());
}

#[test]
fn reopen_racing_the_last_release_keeps_the_file() {
    let e = env();
    let f = e.file(ROOT_INO, "f", b"abc");
    let id = e.meta.blob_of(f).unwrap();
    let fh1 = e.fs.op_open(f, RW).unwrap();
    e.fs.op_unlink(ROOT_INO, n("f")).unwrap();
    // A reopen through /proc/self/fd while fh1 is released.
    e.hook.delay_ino.store(f, Ordering::SeqCst);
    std::thread::scope(|s| {
        let opener = s.spawn(|| e.fs.op_open(f, RW));
        std::thread::sleep(Duration::from_millis(100));
        e.fs.op_release(fh1).unwrap();
        e.fs.wait_reaper();
        let fh2 = opener.join().unwrap().unwrap();

        e.fs.op_write(fh2, 0, b"A").unwrap();
        assert_eq!(e.fs.op_read(fh2, 0, 100).unwrap(), b"Abc");
        e.fs.op_release(fh2).unwrap();
    });
    e.fs.wait_reaper();
    assert_eq!(errno_of(e.fs.op_getattr(f)), libc::ENOENT);
    assert!(!e.l1.exists(id).unwrap());
}

fn assert_hidden_dir_empty(e: &Env) {
    if let Ok(dir) = e.meta.lookup(ROOT_INO, n(crate::UNLINKED_DIR)) {
        assert!(e.meta.readdir(dir.ino, 0).unwrap().is_empty());
    }
}

#[test]
fn failed_open_in_flight_does_not_leak_the_hidden_entry() {
    let e = env();
    let f = e.file(ROOT_INO, "f", b"lost");
    let id = e.meta.blob_of(f).unwrap();
    // Evicted, and no L2 copy exists: a write open fails.
    e.meta
        .update_layers(
            id,
            LayerUpdate {
                in_l1: Some(false),
                in_l2: Some(true),
                dirty: Some(false),
            },
        )
        .unwrap();
    e.l1.delete(id).unwrap();
    assert!(!e.l2.exists(id).unwrap());
    e.hook.delay_ino.store(f, Ordering::SeqCst);
    std::thread::scope(|s| {
        let opener = s.spawn(|| e.fs.op_open(f, RW));
        std::thread::sleep(Duration::from_millis(100));
        e.fs.op_unlink(ROOT_INO, n("f")).unwrap();
        assert!(opener.join().unwrap().is_err());
    });
    e.fs.wait_reaper();
    assert_eq!(errno_of(e.meta.getattr(f)), libc::ENOENT);
    assert_hidden_dir_empty(&e);
}

#[test]
fn failed_reopen_racing_the_last_release_does_not_leak() {
    let e = env();
    let f = e.file(ROOT_INO, "f", b"abc");
    let fh1 = e.fs.op_open(f, RW).unwrap();
    e.fs.op_unlink(ROOT_INO, n("f")).unwrap();
    e.hook.fail_delayed.store(true, Ordering::SeqCst);
    e.hook.delay_ino.store(f, Ordering::SeqCst);
    std::thread::scope(|s| {
        let opener = s.spawn(|| e.fs.op_open(f, RW));
        std::thread::sleep(Duration::from_millis(100));
        e.fs.op_release(fh1).unwrap();
        assert!(opener.join().unwrap().is_err());
    });
    e.fs.wait_reaper();
    assert_eq!(errno_of(e.meta.getattr(f)), libc::ENOENT);
    assert_hidden_dir_empty(&e);
}

#[test]
fn statfs_answers_while_l2_space_hangs() {
    let e = env();
    let before = e.fs.op_statfs().unwrap();
    // `start` asked L2 once already.
    assert_eq!(before.blocks, e.l2.inner.space().unwrap().total / 4096);
    e.l2.hang_space.store(true, Ordering::SeqCst);
    let calls = e.l2.space_calls.load(Ordering::SeqCst);
    // Wait until the background refresh hangs in L2.
    let deadline = Instant::now() + Duration::from_secs(10);
    while e.l2.space_calls.load(Ordering::SeqCst) == calls {
        assert!(Instant::now() < deadline, "no refresh of the L2 space");
        std::thread::sleep(Duration::from_millis(10));
    }
    // On its own thread, so a regression fails the test instead of hanging
    // it. On a timeout L2 is released first, so the scope can join.
    let s = std::thread::scope(|sc| {
        let (tx, rx) = std::sync::mpsc::channel();
        let fs = &e.fs;
        sc.spawn(move || tx.send(fs.op_statfs().unwrap()).unwrap());
        match rx.recv_timeout(Duration::from_millis(500)) {
            Ok(s) => s,
            Err(_) => {
                e.l2.hang_space.store(false, Ordering::SeqCst);
                panic!("statfs blocked on the hanging L2 for more than 500 ms");
            }
        }
    });
    // The last known L2 space.
    assert_eq!(s.blocks, before.blocks);
    e.l2.hang_space.store(false, Ordering::SeqCst);
}

#[test]
fn statfs_follows_reservations_through_fallocate_and_truncate() {
    let e = env();
    let ino = e.file(ROOT_INO, "f", b"");
    let fh = e.fs.op_open(ino, RW).unwrap();
    // The reservation lowers the L1-bound available space. L1 and L2 share
    // one filesystem here, so L2 does not bound it.
    let s = e.fs.op_statfs().unwrap();
    // Size from L2.
    assert_eq!(s.blocks, e.l2.inner.space().unwrap().total / 4096);
    let before = s.bavail;
    e.fs.op_fallocate(ino, fh, 0, 1 << 30, libc::FALLOC_FL_KEEP_SIZE)
        .unwrap();
    let during = e.fs.op_statfs().unwrap().bavail;
    // 1 GiB reserved (262144 blocks of 4 KiB), give or take other writers.
    assert!(before - during > 200_000, "{before} -> {during}");
    let zero = SetAttr {
        size: Some(0),
        ..SetAttr::default()
    };
    e.fs.op_setattr(ino, &zero, Some(fh)).unwrap();
    assert!(e.meta.reservations().unwrap().is_empty());
    let after = e.fs.op_statfs().unwrap().bavail;
    // The reservation is back. Compared with `during`, not `before`: tests
    // running in parallel write megabytes to the same filesystem.
    assert!(after > during + 200_000, "{before} -> {during} -> {after}");
    e.fs.op_release(fh).unwrap();
}

/// An L1 store that pretends its filesystem has `cap` bytes: the free space
/// is `cap` minus the bytes of the files under the store directory
/// (temporary blobs included).
struct CappedStore {
    inner: LocalDirStore,
    root: std::path::PathBuf,
    cap: u64,
    /// Held by `commit` and `space`, so the directory walk never misses a
    /// blob that moves from `tmp/` to `blobs/`.
    walk: std::sync::Mutex<()>,
}

/// Bytes of the files under `dir`, recursively.
fn dir_bytes(dir: &std::path::Path) -> u64 {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return 0;
    };
    rd.flatten()
        .map(|e| match e.file_type() {
            Ok(t) if t.is_dir() => dir_bytes(&e.path()),
            Ok(_) => e.metadata().map(|m| m.len()).unwrap_or(0),
            Err(_) => 0,
        })
        .sum()
}

impl BlobStore for CappedStore {
    fn open(&self, id: BlobId, writable: bool) -> Result<Box<dyn BlobFile>> {
        self.inner.open(id, writable)
    }
    fn create(&self, id: BlobId) -> Result<Box<dyn BlobFile>> {
        self.inner.create(id)
    }
    fn commit(&self, id: BlobId) -> Result<()> {
        let _walk = self.walk.lock().unwrap();
        self.inner.commit(id)
    }
    fn abort(&self, id: BlobId) -> Result<()> {
        self.inner.abort(id)
    }
    fn delete(&self, id: BlobId) -> Result<()> {
        self.inner.delete(id)
    }
    fn exists(&self, id: BlobId) -> Result<bool> {
        self.inner.exists(id)
    }
    fn space(&self) -> Result<Space> {
        let _walk = self.walk.lock().unwrap();
        Ok(Space {
            total: self.cap,
            free: self.cap.saturating_sub(dir_bytes(&self.root)),
        })
    }
    fn list(&self) -> Result<Vec<BlobId>> {
        self.inner.list()
    }
    fn allocated(&self, id: BlobId) -> Result<u64> {
        self.inner.allocated(id)
    }
}

/// Open file descriptors of this process that point at deleted files under
/// `dir`.
fn deleted_fds_under(dir: &std::path::Path) -> usize {
    let prefix = dir.to_string_lossy().into_owned();
    std::fs::read_dir("/proc/self/fd")
        .map(|rd| {
            rd.flatten()
                .filter_map(|e| std::fs::read_link(e.path()).ok())
                .map(|p| p.to_string_lossy().into_owned())
                .filter(|p| p.starts_with(&prefix) && p.ends_with(" (deleted)"))
                .count()
        })
        .unwrap_or(0)
}

/// Many tiered files stay open and are read in several episodes while L1
/// is small. Before admission control every read of an evicted file
/// fetched it into L1, and the evictor skipped open files, so L1 filled
/// up. Now L1 stays below `cap - min_free`, open files are evicted, and
/// their handles let go of the deleted L1 files.
#[test]
fn many_open_files_do_not_fill_a_small_l1() {
    const MIB: u64 = 1 << 20;
    let cap = 8 * MIB;
    let min_free = 2 * MIB;
    let files = 24u64;
    let dir = tempfile::tempdir().unwrap();
    let l1_root = dir.path().join("l1");
    std::fs::create_dir(&l1_root).unwrap();
    std::fs::create_dir(dir.path().join("l2")).unwrap();
    let meta = Arc::new(SqliteMeta::open_in_memory(Policy::Tiered).unwrap());
    let l1 = Arc::new(CappedStore {
        inner: LocalDirStore::new(&l1_root).unwrap(),
        root: l1_root.clone(),
        cap,
        walk: std::sync::Mutex::new(()),
    });
    let l2 = Arc::new(LocalDirStore::new(dir.path().join("l2")).unwrap());
    let cfg = TierConfig {
        min_free,
        target_free: 3 * MIB,
        upload_delay: Duration::ZERO,
        upload_workers: 2,
        fetch_workers: 2,
        evict_interval: Duration::from_millis(20),
        episode_gap: Duration::from_millis(50),
        admit_window: Duration::from_secs(10),
        admit_bytes: 64 * MIB,
        max_fetch_fraction: 0.25,
        chunk_quiet: Duration::ZERO,
        sync_max_bytes: 1 << 30,
        sync_max_age: Duration::from_secs(600),
        write_wait_timeout: Duration::from_secs(5),
        whole_fetch: true,
        read_cache: ReadCacheConfig::OFF,
    };
    let metrics = Arc::new(tierfs_metrics::Metrics::new());
    let tier = Tier::with_metrics(
        meta.clone(),
        l1.clone(),
        Some(l2.clone()),
        cfg,
        Some(metrics.clone()),
    );
    tier.start().unwrap();
    let fs = TierFs::new(meta.clone(), tier.clone(), Arc::new(Prefixes(vec!["/pin"])));
    let data_of = |i: u64| -> Vec<u8> { (0..MIB).map(|b| ((b + i * 7) % 253) as u8).collect() };

    // Write the files (L1 overflows the pretended cap for a while), then
    // wait until they are uploaded and evicted below the threshold.
    let mut inos = Vec::new();
    for i in 0..files {
        let (attr, fh) = fs
            .op_create(ROOT_INO, n(&format!("f{i}")), 0o644, 0, RW, 0, 0)
            .unwrap();
        fs.op_write(fh, 0, &data_of(i)).unwrap();
        fs.op_release(fh).unwrap();
        inos.push(attr.ino);
    }
    fs.wait_reaper();
    let deadline = Instant::now() + Duration::from_secs(30);
    while dir_bytes(&l1_root) > cap - min_free {
        assert!(Instant::now() < deadline, "setup: L1 never drained");
        std::thread::sleep(Duration::from_millis(20));
    }

    // Watch the L1 usage while every file is open and read.
    let stop = Arc::new(AtomicBool::new(false));
    let peak = Arc::new(AtomicU64::new(0));
    let watcher = {
        let (stop, peak, l1) = (stop.clone(), peak.clone(), l1.clone());
        std::thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                let used = cap - l1.space().unwrap().free;
                peak.fetch_max(used, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(1));
            }
        })
    };
    let fhs: Vec<u64> = inos
        .iter()
        .map(|&ino| fs.op_open(ino, libc::O_RDONLY).unwrap())
        .collect();
    for round in 0..4u64 {
        for (i, &fh) in fhs.iter().enumerate() {
            let off = round * 128 * 1024;
            let got = fs.op_read(fh, off, 64 * 1024).unwrap();
            let want = data_of(i as u64);
            assert_eq!(got, &want[off as usize..][..64 * 1024], "file {i}");
        }
        std::thread::sleep(Duration::from_millis(80));
    }
    // Let running fetches end.
    let deadline = Instant::now() + Duration::from_secs(10);
    while dir_bytes(&l1_root.join("tmp")) > 0 {
        assert!(Instant::now() < deadline, "fetches did not end");
        std::thread::sleep(Duration::from_millis(10));
    }
    stop.store(true, Ordering::SeqCst);
    watcher.join().unwrap();
    let peak = peak.load(Ordering::SeqCst);
    assert!(
        peak <= cap - min_free + 64 * 1024,
        "L1 used {peak} bytes of {cap} (min_free {min_free})"
    );
    let text = metrics.encode().unwrap();
    let count = |series: &str| -> u64 {
        text.lines()
            .find_map(|l| l.strip_prefix(series).map(|v| v.trim().parse().unwrap()))
            .unwrap_or(0)
    };
    assert!(
        count("tierfs_fetch_admissions_total{reason=\"episodes\",rule=\"default\"}") > 0,
        "{text}"
    );
    assert!(
        count("tierfs_fetch_admissions_total{reason=\"denied_space\",rule=\"default\"}") > 0
            || count("tierfs_evict_open_blobs_total{rule=\"default\"}") > 0,
        "{text}"
    );
    // Idle handles of evicted files hold no deleted L1 file.
    assert_eq!(deleted_fds_under(&l1_root), 0);
    // Every file still reads correctly through its open handle.
    for (i, &fh) in fhs.iter().enumerate() {
        let got = fs.op_read(fh, 900 * 1024, 4096).unwrap();
        assert_eq!(got, &data_of(i as u64)[900 * 1024..][..4096], "file {i}");
    }
    for fh in fhs {
        fs.op_release(fh).unwrap();
    }
    fs.wait_reaper();
    drop(fs);
    tier.shutdown();
}

/// `/in` is pinned with `upload_early`, `/arch` is tiered.
struct EarlyRules;

impl PolicyResolver for EarlyRules {
    fn policy_for(&self, path: &std::path::Path) -> Policy {
        if path.starts_with("/in") {
            Policy::Pinned
        } else {
            Policy::Tiered
        }
    }
    fn upload_early_for(&self, path: &std::path::Path) -> bool {
        path.starts_with("/in")
    }
}

/// A file under an `upload_early` rule is uploaded chunk by chunk while it
/// stays open for writing, through SQLite and directory stores. Moved to a
/// tiered path afterwards, it is clean at once, and the evictor takes it
/// whole.
#[test]
fn early_upload_while_open_then_move_to_a_tiered_path() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("l1")).unwrap();
    std::fs::create_dir(dir.path().join("l2")).unwrap();
    let meta = Arc::new(SqliteMeta::open_in_memory(Policy::Tiered).unwrap());
    let l1 = Arc::new(LocalDirStore::new(dir.path().join("l1")).unwrap());
    let l2 = Arc::new(LocalDirStore::new(dir.path().join("l2")).unwrap());
    let cfg = TierConfig {
        min_free: 0,
        target_free: 0,
        upload_delay: Duration::ZERO,
        upload_workers: 1,
        fetch_workers: 1,
        evict_interval: Duration::from_secs(3600),
        episode_gap: Duration::from_secs(60),
        admit_window: Duration::from_secs(1800),
        admit_bytes: 64 << 20,
        max_fetch_fraction: 1.0,
        chunk_quiet: Duration::ZERO,
        sync_max_bytes: 1 << 30,
        sync_max_age: Duration::from_secs(600),
        write_wait_timeout: Duration::from_secs(5),
        whole_fetch: true,
        read_cache: ReadCacheConfig::OFF,
    };
    let tier = Tier::new(meta.clone(), l1.clone(), Some(l2.clone()), cfg);
    tier.start().unwrap();
    let fs = TierFs::new(meta.clone(), tier.clone(), Arc::new(EarlyRules));
    let inbox = fs.op_mkdir(ROOT_INO, n("in"), 0o755, 0, 0, 0).unwrap().ino;
    let arch = fs
        .op_mkdir(ROOT_INO, n("arch"), 0o755, 0, 0, 0)
        .unwrap()
        .ino;
    let (attr, fh) = fs.op_create(inbox, n("f"), 0o644, 0, RW, 0, 0).unwrap();
    assert_eq!(attr.policy, Policy::Pinned);
    let data: Vec<u8> = (0..(2 * CHUNK_SIZE as usize + 4096))
        .map(|i| (i % 251) as u8)
        .collect();
    fs.op_write(fh, 0, &data).unwrap();
    let id = meta.blob_of(attr.ino).unwrap();
    // Uploaded while the file is still open for writing. The chunks stay
    // dirty until a sync point: the writer is still open.
    let l2_file = dir
        .path()
        .join("l2/blobs")
        .join(&id.to_hex()[..2])
        .join(id.to_hex());
    let start = Instant::now();
    while std::fs::read(&l2_file).ok().as_deref() != Some(&data[..]) {
        assert!(start.elapsed() < Duration::from_secs(20), "not uploaded");
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(meta.chunks(id).unwrap().dirty.any());
    // An fsync runs the sync point.
    fs.op_fsync(fh).unwrap();
    let map = meta.chunks(id).unwrap();
    assert!(map.l2.all() && !map.dirty.any(), "{map:?}");
    fs.op_release(fh).unwrap();
    fs.wait_reaper();
    // The move retags the file: tiered and clean, no upload needed.
    fs.op_rename(inbox, n("f"), arch, n("f"), 0).unwrap();
    let st = meta.blob(id).unwrap();
    assert!(st.in_l2 && !st.dirty && st.pinned_refs == 0, "{st:?}");
    assert!(meta.early_upload_candidates(None, 10).unwrap().is_empty());
    assert_eq!(
        meta.eviction_candidates(None, 10)
            .unwrap()
            .into_iter()
            .map(|b| b.id)
            .collect::<Vec<_>>(),
        vec![id]
    );
    tier.shutdown();
}

/// A rename between a pinned and a tiered path, and the unlink of the
/// pinned name of a hard link, record the new state of the blob in the
/// trace (`P` records), with no record for a rename that changes nothing.
#[test]
fn moves_that_change_the_policy_are_traced() {
    use tierfs_tier::{Trace, TraceConfig, TraceHeader};
    let e = env();
    let path = e._dir.path().join("trace.tsv");
    let header = TraceHeader {
        l1_total: 1 << 30,
        min_free: 0,
        target_free: 0,
        upload_delay: Duration::ZERO,
        chunk_quiet: Duration::ZERO,
        read_cache_max: 0,
        read_cache_window: Duration::from_secs(3600),
        prefetch_chunks: 0,
        whole_fetch: false,
        default_policy: Policy::Tiered,
        rules: Vec::new(),
    };
    let trace = Trace::start(
        TraceConfig {
            path: path.clone(),
            max_size: 1 << 30,
        },
        header,
        None,
    )
    .unwrap();
    assert!(e.tier.set_trace(trace).is_ok());
    let pin = e.mkdir(ROOT_INO, "pin");
    let arch = e.mkdir(ROOT_INO, "archive");
    let f = e.file(pin, "f", b"payload");
    let id = e.meta.blob_of(f).unwrap();
    e.fs.op_rename(pin, n("f"), arch, n("f"), 0).unwrap();
    e.fs.op_rename(arch, n("f"), arch, n("g"), 0).unwrap();
    e.fs.op_rename(arch, n("g"), pin, n("f"), 0).unwrap();
    e.fs.op_link(f, arch, n("f")).unwrap();
    e.fs.op_unlink(pin, n("f")).unwrap();
    e.tier.shutdown();
    let text = std::fs::read_to_string(&path).unwrap();
    let p: Vec<String> = text
        .lines()
        .filter(|l| l.starts_with("P\t"))
        .map(|l| {
            let mut f: Vec<&str> = l.split('\t').collect();
            f[1] = "t";
            f.join("\t")
        })
        .collect();
    assert_eq!(
        p,
        [
            format!("P\tt\t{id}\ttiered\t0\t-"),
            format!("P\tt\t{id}\tpinned\t0\t-"),
            format!("P\tt\t{id}\ttiered\t0\t-"),
        ],
        "{text}"
    );
}
