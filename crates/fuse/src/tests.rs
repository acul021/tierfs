use std::ffi::OsStr;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tierfs_core::*;

use crate::fakes::{FakeTier, MemMeta, MemStore, Prefixes};
use crate::{fetch_pinned, TierFs};

struct Env {
    fs: TierFs<FakeTier>,
    meta: Arc<MemMeta>,
    tier: Arc<FakeTier>,
    l1: Arc<MemStore>,
}

fn env() -> Env {
    let meta = Arc::new(MemMeta::new(Policy::Tiered));
    let l1 = Arc::new(MemStore::default());
    let tier = Arc::new(FakeTier::new(meta.clone(), l1.clone()));
    let fs = TierFs::new(meta.clone(), tier.clone(), Arc::new(Prefixes(vec!["/pin"])));
    Env { fs, meta, tier, l1 }
}

fn n(s: &str) -> &OsStr {
    OsStr::new(s)
}

const RW: i32 = libc::O_RDWR;

impl Env {
    fn mkdir(&self, parent: Ino, name: &str) -> Ino {
        self.fs
            .op_mkdir(parent, n(name), 0o755, 0o022, 1000, 1000)
            .unwrap()
            .ino
    }

    /// Creates a file with `data` and closes it.
    fn file(&self, parent: Ino, name: &str, data: &[u8]) -> Ino {
        let (attr, fh) = self
            .fs
            .op_create(parent, n(name), 0o644, 0o022, RW, 1000, 1000)
            .unwrap();
        self.fs.op_write(fh, 0, data).unwrap();
        self.fs.op_release(fh).unwrap();
        self.fs.wait_reaper();
        attr.ino
    }

    fn read_all(&self, ino: Ino) -> Vec<u8> {
        let fh = self.fs.op_open(ino, libc::O_RDONLY).unwrap();
        let data = self.fs.op_read(fh, 0, 1 << 20).unwrap();
        self.fs.op_release(fh).unwrap();
        self.fs.wait_reaper();
        data
    }

    fn deleted(&self) -> Vec<BlobId> {
        self.fs.wait_reaper();
        self.tier.deleted.lock().unwrap().clone()
    }

    fn wait_ensured(&self, id: BlobId) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !self.tier.ensured.lock().unwrap().contains(&id) {
            assert!(Instant::now() < deadline, "ensure_l1({id}) not called");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Simulates eviction: the blob lives only in L2.
    fn evict(&self, ino: Ino) -> BlobId {
        let id = self.meta.blob_of(ino).unwrap();
        let data = self.l1.contents(id).unwrap();
        self.tier.l2.put(id, &data);
        self.l1.delete(id).unwrap();
        self.meta.set_layers(id, false, true);
        id
    }
}

fn errno_of<T: std::fmt::Debug>(r: Result<T>) -> i32 {
    r.unwrap_err().errno()
}

#[test]
fn create_write_read_and_policy() {
    let e = env();
    let pin = e.mkdir(ROOT_INO, "pin");
    let arch = e.mkdir(ROOT_INO, "archive");

    let (attr, fh) =
        e.fs.op_create(pin, n("a"), 0o666, 0o022, RW, 1000, 100)
            .unwrap();
    assert_eq!(attr.policy, Policy::Pinned);
    assert_eq!(attr.perm, 0o644);
    assert_eq!((attr.uid, attr.gid), (1000, 100));
    // The engine created the empty blob in L1 when create opened it.
    let id = e.meta.blob_of(attr.ino).unwrap();
    assert!(e.l1.exists(id).unwrap());
    assert_eq!(
        *e.tier.opened.lock().unwrap().last().unwrap(),
        (attr.ino, true)
    );

    assert_eq!(e.fs.op_write(fh, 0, b"hello").unwrap(), 5);
    assert_eq!(e.fs.op_write(fh, 10, b"world").unwrap(), 5);
    e.fs.op_fsync(fh).unwrap();
    e.fs.op_flush(fh).unwrap();
    assert_eq!(e.fs.op_read(fh, 0, 100).unwrap(), b"hello\0\0\0\0\0world");
    assert_eq!(e.fs.op_read(fh, 12, 2).unwrap(), b"rl");
    assert!(e.fs.op_read(fh, 100, 10).unwrap().is_empty());
    e.fs.op_release(fh).unwrap();
    assert_eq!(e.fs.op_getattr(attr.ino).unwrap().size, 15);
    assert_eq!(errno_of(e.fs.op_read(fh, 0, 1)), libc::EBADF);

    let t = e.file(arch, "b", b"x");
    assert_eq!(e.fs.op_getattr(t).unwrap().policy, Policy::Tiered);
    assert_eq!(e.fs.op_lookup(arch, n("b")).unwrap().ino, t);
    assert_eq!(errno_of(e.fs.op_lookup(arch, n("zz"))), libc::ENOENT);
    assert_eq!(
        errno_of(e.fs.op_create(arch, n("b"), 0o644, 0, RW, 0, 0)),
        libc::EEXIST
    );
}

#[test]
fn write_on_read_only_handle_is_ebadf() {
    let e = env();
    let f = e.file(ROOT_INO, "f", b"abc");
    let fh = e.fs.op_open(f, libc::O_RDONLY).unwrap();
    assert_eq!(errno_of(e.fs.op_write(fh, 0, b"z")), libc::EBADF);
    e.fs.op_release(fh).unwrap();
}

#[test]
fn open_dir_and_trunc() {
    let e = env();
    let d = e.mkdir(ROOT_INO, "d");
    assert_eq!(errno_of(e.fs.op_open(d, RW)), libc::EISDIR);
    let f = e.file(d, "f", b"abcdef");
    let fh = e.fs.op_open(f, RW | libc::O_TRUNC).unwrap();
    assert_eq!(e.fs.op_getattr(f).unwrap().size, 0);
    e.fs.op_release(fh).unwrap();
    assert!(e.read_all(f).is_empty());
}

#[test]
fn readdir_has_dot_entries_and_resumes() {
    let e = env();
    let d = e.mkdir(ROOT_INO, "d");
    let sub = e.mkdir(d, "sub");
    e.file(d, "a", b"");
    e.file(d, "b", b"");

    let all = e.fs.op_readdir(sub, 0).unwrap();
    let names: Vec<_> = all.iter().map(|x| x.name.clone()).collect();
    assert_eq!(names, vec![".", ".."]);
    assert_eq!(all[0].ino, sub);
    assert_eq!(all[1].ino, d);

    let all = e.fs.op_readdir(d, 0).unwrap();
    let names: Vec<_> = all.iter().map(|x| x.name.to_str().unwrap()).collect();
    assert_eq!(names, vec![".", "..", "a", "b", "sub"]);
    assert_eq!(all[1].ino, ROOT_INO);
    let offs: Vec<_> = all.iter().map(|x| x.next_offset).collect();
    assert_eq!(offs, vec![1, 2, 3, 4, 5]);

    // Resuming after each entry yields the rest.
    for (i, entry) in all.iter().enumerate() {
        let rest = e.fs.op_readdir(d, entry.next_offset).unwrap();
        assert_eq!(rest, all[i + 1..].to_vec());
    }

    let root = e.fs.op_readdir(ROOT_INO, 0).unwrap();
    assert_eq!(root[1].ino, ROOT_INO);
    let f = e.fs.op_lookup(d, n("a")).unwrap().ino;
    assert_eq!(errno_of(e.fs.op_readdir(f, 0)), libc::ENOTDIR);
}

#[test]
fn mkdir_rmdir_unlink_errors() {
    let e = env();
    let d = e.mkdir(ROOT_INO, "d");
    let f = e.file(d, "f", b"data");
    let id = e.meta.blob_of(f).unwrap();
    assert_eq!(errno_of(e.fs.op_rmdir(ROOT_INO, n("d"))), libc::ENOTEMPTY);
    assert_eq!(errno_of(e.fs.op_unlink(ROOT_INO, n("d"))), libc::EISDIR);
    assert_eq!(errno_of(e.fs.op_rmdir(d, n("f"))), libc::ENOTDIR);
    e.fs.op_unlink(d, n("f")).unwrap();
    assert_eq!(e.deleted(), vec![id]);
    assert!(!e.l1.exists(id).unwrap());
    e.fs.op_rmdir(ROOT_INO, n("d")).unwrap();
    assert_eq!(errno_of(e.fs.op_getattr(d)), libc::ENOENT);
    assert_eq!(errno_of(e.fs.op_unlink(ROOT_INO, n("d"))), libc::ENOENT);
}

#[test]
fn unlink_while_open_defers_blob_deletion() {
    let e = env();
    let f = e.file(ROOT_INO, "f", b"still here");
    let id = e.meta.blob_of(f).unwrap();
    let fh = e.fs.op_open(f, libc::O_RDONLY).unwrap();
    e.fs.op_unlink(ROOT_INO, n("f")).unwrap();
    assert!(e.deleted().is_empty());
    assert_eq!(e.fs.op_read(fh, 0, 100).unwrap(), b"still here");
    e.fs.op_release(fh).unwrap();
    assert_eq!(e.deleted(), vec![id]);
}

#[test]
fn mknod_regular_only() {
    let e = env();
    let a =
        e.fs.op_mknod(ROOT_INO, n("reg"), libc::S_IFREG | 0o600, 0, 0, 0)
            .unwrap();
    assert_eq!(a.kind, FileKind::File);
    assert!(e.read_all(a.ino).is_empty());
    assert_eq!(
        errno_of(e.fs.op_mknod(ROOT_INO, n("fifo"), libc::S_IFIFO | 0o600, 0, 0, 0)),
        libc::EOPNOTSUPP
    );
    assert_eq!(errno_of(e.fs.op_lookup(ROOT_INO, n("fifo"))), libc::ENOENT);
}

#[test]
fn symlink_and_readlink() {
    let e = env();
    let a =
        e.fs.op_symlink(ROOT_INO, n("l"), Path::new("../target"), 1, 2)
            .unwrap();
    assert_eq!(a.kind, FileKind::Symlink);
    assert_eq!(a.size, 9);
    assert_eq!(e.fs.op_readlink(a.ino).unwrap(), Path::new("../target"));
}

#[test]
fn setattr_truncate_with_and_without_handle() {
    let e = env();
    let f = e.file(ROOT_INO, "f", b"0123456789");

    // Without a handle: a temporary writable handle.
    let set = SetAttr {
        size: Some(4),
        ..SetAttr::default()
    };
    assert_eq!(e.fs.op_setattr(f, &set, None).unwrap().size, 4);
    assert_eq!(e.read_all(f), b"0123");

    // Through an open handle: no extra open.
    let fh = e.fs.op_open(f, RW).unwrap();
    let opens = e.tier.opened.lock().unwrap().len();
    let set = SetAttr {
        size: Some(6),
        perm: Some(0o600),
        ..SetAttr::default()
    };
    let a = e.fs.op_setattr(f, &set, Some(fh)).unwrap();
    assert_eq!((a.size, a.perm), (6, 0o600));
    assert_eq!(e.tier.opened.lock().unwrap().len(), opens);
    e.fs.op_release(fh).unwrap();
    assert_eq!(e.read_all(f), b"0123\0\0");

    // Truncating an evicted file fetches it first (write open).
    let id = e.evict(f);
    let set = SetAttr {
        size: Some(2),
        ..SetAttr::default()
    };
    e.fs.op_setattr(f, &set, None).unwrap();
    assert!(e.tier.ensured.lock().unwrap().contains(&id));
    assert_eq!(e.read_all(f), b"01");

    // Metadata-only changes do not open the blob.
    let opens = e.tier.opened.lock().unwrap().len();
    let set = SetAttr {
        uid: Some(7),
        ..SetAttr::default()
    };
    assert_eq!(e.fs.op_setattr(f, &set, None).unwrap().uid, 7);
    assert_eq!(e.tier.opened.lock().unwrap().len(), opens);

    let d = e.mkdir(ROOT_INO, "d");
    let set = SetAttr {
        size: Some(0),
        ..SetAttr::default()
    };
    assert_eq!(errno_of(e.fs.op_setattr(d, &set, None)), libc::EISDIR);
}

#[test]
fn rename_rejects_flags() {
    let e = env();
    e.file(ROOT_INO, "a", b"");
    assert_eq!(
        errno_of(e.fs.op_rename(ROOT_INO, n("a"), ROOT_INO, n("b"), libc::RENAME_WHITEOUT)),
        libc::EINVAL
    );
    assert!(e.fs.op_lookup(ROOT_INO, n("a")).is_ok());
}

#[test]
fn rename_retags_and_fetches_newly_pinned_blobs() {
    let e = env();
    let pin = e.mkdir(ROOT_INO, "pin");
    let arch = e.mkdir(ROOT_INO, "archive");
    let f = e.file(arch, "f", b"payload");
    assert_eq!(e.fs.op_getattr(f).unwrap().policy, Policy::Tiered);
    let id = e.evict(f);

    e.fs.op_rename(arch, n("f"), pin, n("f"), 0).unwrap();
    assert_eq!(e.fs.op_getattr(f).unwrap().policy, Policy::Pinned);
    e.wait_ensured(id);
    assert!(e.meta.blob(id).unwrap().in_l1);
    assert_eq!(e.l1.contents(id).unwrap(), b"payload");

    // Back to a tiered path: retagged, nothing fetched.
    e.fs.op_rename(pin, n("f"), arch, n("g"), 0).unwrap();
    assert_eq!(e.fs.op_getattr(f).unwrap().policy, Policy::Tiered);
}

#[test]
fn rename_of_a_dir_fetches_pinned_files_below() {
    let e = env();
    let pin = e.mkdir(ROOT_INO, "pin");
    let d = e.mkdir(ROOT_INO, "d");
    let sub = e.mkdir(d, "sub");
    let f1 = e.file(d, "f1", b"one");
    let f2 = e.file(sub, "f2", b"two");
    let id1 = e.evict(f1);
    let id2 = e.evict(f2);

    e.fs.op_rename(ROOT_INO, n("d"), pin, n("d"), 0).unwrap();
    e.wait_ensured(id1);
    e.wait_ensured(id2);
    assert_eq!(e.fs.op_getattr(f2).unwrap().policy, Policy::Pinned);
}

#[test]
fn rename_over_a_file_deletes_its_blob() {
    let e = env();
    e.file(ROOT_INO, "a", b"a");
    let b = e.file(ROOT_INO, "b", b"b");
    let idb = e.meta.blob_of(b).unwrap();
    e.fs.op_rename(ROOT_INO, n("a"), ROOT_INO, n("b"), 0)
        .unwrap();
    assert_eq!(e.deleted(), vec![idb]);
    let now_b = e.fs.op_lookup(ROOT_INO, n("b")).unwrap().ino;
    assert_eq!(e.read_all(now_b), b"a");
}

#[test]
fn link_retags_and_fetches() {
    let e = env();
    let pin = e.mkdir(ROOT_INO, "pin");
    let f = e.file(ROOT_INO, "f", b"data");
    let id = e.evict(f);
    let a = e.fs.op_link(f, pin, n("f")).unwrap();
    assert_eq!(a.nlink, 2);
    assert_eq!(a.policy, Policy::Pinned);
    e.wait_ensured(id);
}

#[test]
fn copy_file_range_whole_file_shares_the_blob() {
    let e = env();
    let pin = e.mkdir(ROOT_INO, "pin");
    let src = e.file(pin, "src", b"payload data");
    let src_id = e.meta.blob_of(src).unwrap();

    let (dst, fh_out) =
        e.fs.op_create(ROOT_INO, n("dst"), 0o644, 0, libc::O_WRONLY, 0, 0)
            .unwrap();
    let old_dst = e.meta.blob_of(dst.ino).unwrap();
    let fh_in = e.fs.op_open(src, libc::O_RDONLY).unwrap();
    let l1_before = e.l1.ids();

    let got =
        e.fs.op_copy_file_range(src, fh_in, 0, dst.ino, fh_out, 0, 1 << 30)
            .unwrap();
    assert_eq!(got, 12);
    assert_eq!(e.meta.blob_of(dst.ino).unwrap(), src_id);
    assert_eq!(e.meta.blob(src_id).unwrap().refs, 2);
    assert_eq!(e.fs.op_getattr(dst.ino).unwrap().size, 12);
    // The old empty blob of dst was handed to the engine, which keeps it
    // while fh_out is open.
    assert!(e.deleted().is_empty());

    // cp asks for the rest: same blob, nothing to copy.
    let got =
        e.fs.op_copy_file_range(src, fh_in, 12, dst.ino, fh_out, 12, 1 << 30)
            .unwrap();
    assert_eq!(got, 0);

    // The open dst handle was moved to the shared blob.
    e.fs.op_release(fh_out).unwrap();
    e.fs.op_release(fh_in).unwrap();
    assert_eq!(e.read_all(dst.ino), b"payload data");
    // After the release the old blob is gone and no new blob was written.
    assert_eq!(e.deleted(), vec![old_dst]);
    let mut expect: Vec<_> = l1_before.into_iter().filter(|i| *i != old_dst).collect();
    expect.sort();
    assert_eq!(e.l1.ids(), expect);
}

#[test]
fn write_after_share_copies_on_write() {
    let e = env();
    let src = e.file(ROOT_INO, "src", b"original");
    let (dst, fh_out) =
        e.fs.op_create(ROOT_INO, n("dst"), 0o644, 0, RW, 0, 0)
            .unwrap();
    let fh_in = e.fs.op_open(src, libc::O_RDONLY).unwrap();
    e.fs.op_copy_file_range(src, fh_in, 0, dst.ino, fh_out, 0, 1 << 20)
        .unwrap();
    // The reopened dst handle goes through open_ino, so its first write
    // moves dst to a private blob and leaves src alone.
    e.fs.op_write(fh_out, 0, b"O").unwrap();
    assert_ne!(
        e.meta.blob_of(src).unwrap(),
        e.meta.blob_of(dst.ino).unwrap()
    );
    e.fs.op_release(fh_out).unwrap();
    e.fs.op_release(fh_in).unwrap();
    assert_eq!(e.read_all(src), b"original");
    assert_eq!(e.read_all(dst.ino), b"Original");
    // Truncating a shared file without a handle also goes through open_ino.
    let fh_in = e.fs.op_open(src, libc::O_RDONLY).unwrap();
    let (d2, fh2) =
        e.fs.op_create(ROOT_INO, n("d2"), 0o644, 0, RW, 0, 0)
            .unwrap();
    e.fs.op_copy_file_range(src, fh_in, 0, d2.ino, fh2, 0, 1 << 20)
        .unwrap();
    e.fs.op_release(fh2).unwrap();
    e.fs.op_release(fh_in).unwrap();
    let set = SetAttr {
        size: Some(4),
        ..SetAttr::default()
    };
    e.fs.op_setattr(d2.ino, &set, None).unwrap();
    assert_eq!(e.read_all(src), b"original");
    assert_eq!(e.read_all(d2.ino), b"orig");
}

#[test]
fn open_dst_handle_follows_the_shared_blob() {
    let e = env();
    let src = e.file(ROOT_INO, "src", b"shared bytes");
    let src_id = e.meta.blob_of(src).unwrap();
    let (dst, fh_out) =
        e.fs.op_create(ROOT_INO, n("dst"), 0o644, 0, RW, 0, 0)
            .unwrap();
    let old = e.meta.blob_of(dst.ino).unwrap();
    // A second handle on dst, opened before the copy.
    let fh_ro = e.fs.op_open(dst.ino, libc::O_RDONLY).unwrap();
    let fh_in = e.fs.op_open(src, libc::O_RDONLY).unwrap();
    e.fs.op_copy_file_range(src, fh_in, 0, dst.ino, fh_out, 0, 1 << 20)
        .unwrap();
    assert_eq!(e.meta.blob_of(dst.ino).unwrap(), src_id);

    // Both dst handles read the shared blob right after the share.
    assert_eq!(e.fs.op_read(fh_out, 0, 100).unwrap(), b"shared bytes");
    assert_eq!(e.fs.op_read(fh_ro, 0, 100).unwrap(), b"shared bytes");
    // The old blob had open handles, so the engine deletes it only once
    // they moved off it.
    assert!(e.deleted().contains(&old));
    assert!(!e.l1.exists(old).unwrap());

    // A write through fh_out copies on write; src keeps its bytes.
    e.fs.op_write(fh_out, 0, b"S").unwrap();
    assert_eq!(e.fs.op_read(fh_out, 0, 100).unwrap(), b"Shared bytes");
    assert_eq!(e.fs.op_read(fh_ro, 0, 100).unwrap(), b"Shared bytes");
    assert_eq!(e.fs.op_read(fh_in, 0, 100).unwrap(), b"shared bytes");
    for fh in [fh_out, fh_ro, fh_in] {
        e.fs.op_release(fh).unwrap();
    }
    assert_eq!(e.read_all(dst.ino), b"Shared bytes");
    assert_eq!(e.read_all(src), b"shared bytes");
}

#[test]
fn copy_of_evicted_file_into_pinned_path_is_fetched() {
    let e = env();
    let pin = e.mkdir(ROOT_INO, "pin");
    let src = e.file(ROOT_INO, "src", b"cold");
    let id = e.evict(src);
    let (dst, fh_out) = e.fs.op_create(pin, n("dst"), 0o644, 0, RW, 0, 0).unwrap();
    let fh_in = e.fs.op_open(src, libc::O_RDONLY).unwrap();
    e.fs.op_copy_file_range(src, fh_in, 0, dst.ino, fh_out, 0, 1 << 20)
        .unwrap();
    e.wait_ensured(id);
    e.fs.op_release(fh_in).unwrap();
    e.fs.op_release(fh_out).unwrap();
    assert_eq!(e.read_all(dst.ino), b"cold");
}

#[test]
fn drop_joins_the_pin_thread() {
    let e = env();
    e.fs.queue_pin(ROOT_INO);
    drop(e.fs);
}

#[test]
fn copy_file_range_clamped_length_shares_and_finishes() {
    let e = env();
    let src = e.file(ROOT_INO, "src", b"abcdefgh");
    let (dst, fh_out) =
        e.fs.op_create(ROOT_INO, n("dst"), 0o644, 0, RW, 0, 0)
            .unwrap();
    let fh_in = e.fs.op_open(src, libc::O_RDONLY).unwrap();
    // Pretend the source is bigger than one reply can report by asking for
    // exactly the clamp and checking that sharing still happens.
    let got =
        e.fs.op_copy_file_range(src, fh_in, 0, dst.ino, fh_out, 0, crate::MAX_COPY_REPLY)
            .unwrap();
    assert_eq!(got, 8);
    assert_eq!(
        e.meta.blob_of(dst.ino).unwrap(),
        e.meta.blob_of(src).unwrap()
    );
    // Mid-file call on the shared blob reports the remaining bytes.
    let got =
        e.fs.op_copy_file_range(src, fh_in, 3, dst.ino, fh_out, 3, 100)
            .unwrap();
    assert_eq!(got, 5);
    e.fs.op_release(fh_in).unwrap();
    e.fs.op_release(fh_out).unwrap();
}

#[test]
fn copy_file_range_partial_copies_data() {
    let e = env();
    let src = e.file(ROOT_INO, "src", b"0123456789");
    let dst = e.file(ROOT_INO, "dst", b"abcdefghij");
    let fh_in = e.fs.op_open(src, libc::O_RDONLY).unwrap();
    let fh_out = e.fs.op_open(dst, RW).unwrap();

    // Non-empty destination: copy through the handles.
    let got =
        e.fs.op_copy_file_range(src, fh_in, 2, dst, fh_out, 5, 3)
            .unwrap();
    assert_eq!(got, 3);
    assert_ne!(e.meta.blob_of(src).unwrap(), e.meta.blob_of(dst).unwrap());

    // Short source: stops at its end.
    let got =
        e.fs.op_copy_file_range(src, fh_in, 8, dst, fh_out, 0, 100)
            .unwrap();
    assert_eq!(got, 2);
    e.fs.op_release(fh_in).unwrap();
    e.fs.op_release(fh_out).unwrap();
    assert_eq!(e.read_all(dst), b"89cde234ij");

    // Empty destination but a partial length: copy, no share.
    let (d2, fh2) =
        e.fs.op_create(ROOT_INO, n("d2"), 0o644, 0, RW, 0, 0)
            .unwrap();
    let fh_in = e.fs.op_open(src, libc::O_RDONLY).unwrap();
    let got =
        e.fs.op_copy_file_range(src, fh_in, 0, d2.ino, fh2, 0, 4)
            .unwrap();
    assert_eq!(got, 4);
    assert_ne!(
        e.meta.blob_of(src).unwrap(),
        e.meta.blob_of(d2.ino).unwrap()
    );

    // Read-only destination handle.
    assert_eq!(
        errno_of(e.fs.op_copy_file_range(src, fh_in, 0, d2.ino, fh_in, 0, 4)),
        libc::EBADF
    );
    e.fs.op_release(fh_in).unwrap();
    e.fs.op_release(fh2).unwrap();
    assert_eq!(e.read_all(d2.ino), b"0123");
}

#[test]
fn statfs_reports_l1_space() {
    let e = env();
    *e.l1.space.lock().unwrap() = Some(Space {
        total: 100 * 4096,
        free: 40 * 4096 + 5,
    });
    let s = e.fs.op_statfs().unwrap();
    assert_eq!((s.blocks, s.bfree, s.bavail, s.bsize), (100, 40, 40, 4096));
}

#[test]
fn reads_of_evicted_blob_come_from_l2() {
    let e = env();
    let f = e.file(ROOT_INO, "f", b"remote");
    let id = e.evict(f);
    assert_eq!(e.read_all(f), b"remote");
    assert!(!e.tier.ensured.lock().unwrap().contains(&id));
    // A write open fetches the blob first.
    let fh = e.fs.op_open(f, RW).unwrap();
    assert!(e.tier.ensured.lock().unwrap().contains(&id));
    e.fs.op_write(fh, 0, b"R").unwrap();
    e.fs.op_release(fh).unwrap();
    assert_eq!(e.read_all(f), b"Remote");
}

/// Mounts the filesystem with the fakes and drives it through the kernel.
/// Needs /dev/fuse and fusermount3. Run with `cargo test -- --ignored`.
#[test]
#[ignore]
fn mount_roundtrip() {
    use std::fs;
    use std::io::{Read, Seek, SeekFrom, Write};

    let e = env();
    // The fake root belongs to uid 0; give it to the test user, since the
    // mount checks permissions in the kernel.
    let me = SetAttr {
        uid: Some(unsafe { libc::getuid() }),
        gid: Some(unsafe { libc::getgid() }),
        ..SetAttr::default()
    };
    e.meta.setattr(ROOT_INO, &me).unwrap();
    let meta = e.meta.clone();
    let dir = tempfile::tempdir().unwrap();
    let mnt = dir.path().to_path_buf();
    let session = fuser::spawn_mount(e.fs, &mnt, &crate::mount_config(false, 2)).unwrap();

    let run = || -> std::io::Result<()> {
        fs::create_dir(mnt.join("pin"))?;
        fs::create_dir(mnt.join("archive"))?;
        fs::write(mnt.join("pin/a"), b"hello world")?;
        assert_eq!(fs::read(mnt.join("pin/a"))?, b"hello world");

        // Random write in place.
        let mut f = fs::OpenOptions::new().write(true).open(mnt.join("pin/a"))?;
        f.seek(SeekFrom::Start(6))?;
        f.write_all(b"WORLD")?;
        f.sync_all()?;
        drop(f);
        assert_eq!(fs::read(mnt.join("pin/a"))?, b"hello WORLD");

        // Whole-file copy through copy_file_range (std::fs::copy uses it).
        fs::copy(mnt.join("pin/a"), mnt.join("archive/c"))?;
        assert_eq!(fs::read(mnt.join("archive/c"))?, b"hello WORLD");
        let blob_of = |dir: &str, name: &str| {
            let d = meta.lookup(ROOT_INO, OsStr::new(dir)).unwrap().ino;
            let f = meta.lookup(d, OsStr::new(name)).unwrap().ino;
            meta.blob_of(f).unwrap()
        };
        assert_eq!(
            blob_of("archive", "c"),
            blob_of("pin", "a"),
            "copy shared the blob"
        );

        fs::rename(mnt.join("pin/a"), mnt.join("archive/a"))?;
        let mut names: Vec<_> = fs::read_dir(mnt.join("archive"))?
            .map(|d| d.map(|d| d.file_name().into_string().unwrap_or_default()))
            .collect::<std::io::Result<_>>()?;
        names.sort();
        assert_eq!(names, vec!["a", "c"]);

        fs::OpenOptions::new()
            .write(true)
            .open(mnt.join("archive/a"))?
            .set_len(5)?;
        let mut s = String::new();
        fs::File::open(mnt.join("archive/a"))?.read_to_string(&mut s)?;
        assert_eq!(s, "hello");

        std::os::unix::fs::symlink("a", mnt.join("archive/l"))?;
        assert_eq!(fs::read_link(mnt.join("archive/l"))?, Path::new("a"));
        fs::hard_link(mnt.join("archive/a"), mnt.join("pin/h"))?;
        assert_eq!(fs::read(mnt.join("pin/h"))?, b"hello");

        // Unlink while open: the fd keeps working, the name is gone.
        let mut f = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(mnt.join("archive/a"))?;
        fs::remove_file(mnt.join("pin/h"))?;
        fs::remove_file(mnt.join("archive/a"))?;
        assert!(!mnt.join("archive/a").exists());
        f.seek(SeekFrom::End(0))?;
        f.write_all(b"!")?;
        assert_eq!(f.metadata()?.len(), 6);
        let mut back = String::new();
        f.seek(SeekFrom::Start(0))?;
        f.read_to_string(&mut back)?;
        assert_eq!(back, "hello!");
        drop(f);
        let root: Vec<_> = fs::read_dir(&mnt)?
            .map(|d| d.map(|d| d.file_name()))
            .collect::<std::io::Result<_>>()?;
        assert!(!root.iter().any(|n| n == crate::UNLINKED_DIR));
        assert!(fs::remove_dir(mnt.join("archive")).is_err());
        fs::remove_file(mnt.join("archive/c"))?;
        fs::remove_file(mnt.join("archive/l"))?;
        fs::remove_dir(mnt.join("archive"))?;
        Ok(())
    };
    let result = run();
    // Let the reaper finish the deletions before unmounting: at shutdown it
    // drops pending deletions instead of running them.
    let deadline = Instant::now() + Duration::from_secs(5);
    while !e.l1.ids().is_empty() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    session.umount_and_join().unwrap();
    result.unwrap();
    // Everything was removed again, so no blob is left.
    assert_eq!(e.meta.l1_bytes().unwrap(), 0);
    assert!(e.l1.ids().is_empty());
}

#[test]
fn unlink_while_open_keeps_the_file_usable() {
    let e = env();
    let f = e.file(ROOT_INO, "f", b"abc");
    let id = e.meta.blob_of(f).unwrap();
    let fh = e.fs.op_open(f, RW).unwrap();
    e.fs.op_unlink(ROOT_INO, n("f")).unwrap();
    assert_eq!(errno_of(e.fs.op_lookup(ROOT_INO, n("f"))), libc::ENOENT);

    // Writes, reads and fstat keep working.
    e.fs.op_write(fh, 3, b"def").unwrap();
    assert_eq!(e.fs.op_read(fh, 0, 100).unwrap(), b"abcdef");
    assert_eq!(e.fs.op_getattr(f).unwrap().size, 6);

    // The hidden dir is invisible and its name reserved.
    let names: Vec<_> =
        e.fs.op_readdir(ROOT_INO, 0)
            .unwrap()
            .into_iter()
            .map(|x| x.name)
            .collect();
    assert_eq!(names, vec![".", ".."]);
    let hidden = OsStr::new(crate::UNLINKED_DIR);
    assert_eq!(errno_of(e.fs.op_lookup(ROOT_INO, hidden)), libc::ENOENT);
    assert_eq!(
        errno_of(e.fs.op_mkdir(ROOT_INO, hidden, 0o755, 0, 0, 0)),
        libc::EINVAL
    );
    let dir = e.meta.lookup(ROOT_INO, hidden).unwrap().ino;
    assert_eq!(e.meta.readdir(dir, 0).unwrap().len(), 1);

    e.fs.op_release(fh).unwrap();
    assert_eq!(e.deleted(), vec![id]);
    assert!(e.meta.readdir(dir, 0).unwrap().is_empty());
    assert_eq!(errno_of(e.fs.op_getattr(f)), libc::ENOENT);
}

#[test]
fn rename_over_an_open_target_keeps_it_usable() {
    let e = env();
    e.file(ROOT_INO, "a", b"new");
    let b = e.file(ROOT_INO, "b", b"old");
    let idb = e.meta.blob_of(b).unwrap();
    let fh = e.fs.op_open(b, libc::O_RDONLY).unwrap();
    e.fs.op_rename(ROOT_INO, n("a"), ROOT_INO, n("b"), 0)
        .unwrap();
    assert_eq!(e.fs.op_read(fh, 0, 10).unwrap(), b"old");
    assert!(e.deleted().is_empty());
    e.fs.op_release(fh).unwrap();
    assert_eq!(e.deleted(), vec![idb]);
    let now_b = e.fs.op_lookup(ROOT_INO, n("b")).unwrap().ino;
    assert_eq!(e.read_all(now_b), b"new");
}

#[test]
fn startup_purges_the_hidden_dir() {
    let meta = Arc::new(MemMeta::new(Policy::Tiered));
    let l1 = Arc::new(MemStore::default());
    let tier = Arc::new(FakeTier::new(meta.clone(), l1.clone()));
    let resolver = Arc::new(Prefixes(vec![]));
    let fs = TierFs::new(meta.clone(), tier.clone(), resolver.clone());
    let (a, fh) = fs.op_create(ROOT_INO, n("f"), 0o644, 0, RW, 0, 0).unwrap();
    let id = meta.blob_of(a.ino).unwrap();
    fs.op_unlink(ROOT_INO, n("f")).unwrap();
    // Simulate a crash: the handle is never released.
    std::mem::forget(fs.handle(fh).unwrap());
    drop(fs);
    assert!(tier.deleted.lock().unwrap().is_empty());

    // A new process: a fresh engine without the leaked handle.
    let tier = Arc::new(FakeTier::new(meta.clone(), l1.clone()));
    let fs = TierFs::new(meta.clone(), tier.clone(), resolver);
    fs.wait_reaper();
    assert_eq!(*tier.deleted.lock().unwrap(), vec![id]);
    let dir = meta
        .lookup(ROOT_INO, OsStr::new(crate::UNLINKED_DIR))
        .unwrap();
    assert!(meta.readdir(dir.ino, 0).unwrap().is_empty());
}

#[test]
fn losing_the_last_pinned_name_makes_the_inode_tiered() {
    let e = env();
    let pin = e.mkdir(ROOT_INO, "pin");
    let arch = e.mkdir(ROOT_INO, "archive");
    let f = e.file(pin, "f", b"t");
    e.fs.op_link(f, arch, n("f")).unwrap();
    assert_eq!(e.fs.op_getattr(f).unwrap().policy, Policy::Pinned);
    e.fs.op_unlink(pin, n("f")).unwrap();
    assert_eq!(e.fs.op_getattr(f).unwrap().policy, Policy::Tiered);

    // Same through a rename that replaces the pinned name.
    e.fs.op_link(f, pin, n("g")).unwrap();
    e.file(pin, "other", b"o");
    e.fs.op_rename(pin, n("other"), pin, n("g"), 0).unwrap();
    assert_eq!(e.fs.op_getattr(f).unwrap().policy, Policy::Tiered);
}

#[test]
fn unlinked_open_file_reports_nlink_0_and_cannot_be_linked() {
    let e = env();
    let arch = e.mkdir(ROOT_INO, "archive");
    let root_nlink = e.fs.op_getattr(ROOT_INO).unwrap().nlink;
    let f = e.file(arch, "f", b"x");
    assert_eq!(e.fs.op_getattr(f).unwrap().policy, Policy::Tiered);
    let fh = e.fs.op_open(f, RW).unwrap();
    e.fs.op_unlink(arch, n("f")).unwrap();

    let a = e.fs.op_getattr(f).unwrap();
    assert_eq!(a.nlink, 0);
    // Pinned in the hidden dir, so it is never uploaded.
    assert_eq!(a.policy, Policy::Pinned);
    assert_eq!(errno_of(e.fs.op_link(f, arch, n("back"))), libc::ENOENT);
    // The hidden dir exists now but the root does not count it.
    assert_eq!(e.fs.op_getattr(ROOT_INO).unwrap().nlink, root_nlink);
    e.fs.op_release(fh).unwrap();
    e.fs.wait_reaper();
    assert_eq!(errno_of(e.fs.op_getattr(f)), libc::ENOENT);
}

#[test]
fn failed_rename_moves_an_open_target_back() {
    let e = env();
    e.file(ROOT_INO, "a", b"a");
    let b = e.file(ROOT_INO, "b", b"b");
    let fh = e.fs.op_open(b, libc::O_RDONLY).unwrap();
    *e.meta.fail_rename_to.lock().unwrap() = Some(("b".into(), 1, Duration::ZERO));
    assert_eq!(
        errno_of(e.fs.op_rename(ROOT_INO, n("a"), ROOT_INO, n("b"), 0)),
        libc::EIO
    );
    // b is back under its name with its link count and policy.
    let back = e.fs.op_lookup(ROOT_INO, n("b")).unwrap();
    assert_eq!((back.ino, back.nlink, back.policy), (b, 1, Policy::Tiered));
    e.fs.op_release(fh).unwrap();
    e.fs.wait_reaper();
    assert!(e.deleted().is_empty());
    assert_eq!(e.read_all(b), b"b");
}

#[test]
fn drop_does_not_wait_for_a_busy_pin_thread() {
    use crate::{Engine, EngineHandle};
    use std::sync::atomic::AtomicBool;
    use std::sync::Mutex;

    /// An engine whose ensure_l1 blocks until released.
    struct Stuck(Arc<AtomicBool>, Mutex<()>);
    struct NoHandle;
    impl EngineHandle for NoHandle {
        fn blob_id(&self) -> BlobId {
            BlobId(0)
        }
        fn make_private(&self) -> Result<BlobId> {
            Ok(BlobId(0))
        }
        fn read_at(&self, _: &mut [u8], _: u64) -> Result<usize> {
            Ok(0)
        }
        fn write_at(&self, _: &[u8], _: u64) -> Result<()> {
            Ok(())
        }
        fn set_len(&self, _: u64) -> Result<()> {
            Ok(())
        }
        fn sync(&self) -> Result<()> {
            Ok(())
        }
    }
    impl Engine for Stuck {
        type Handle = NoHandle;
        fn open_ino(&self, _: Ino, _: bool) -> Result<NoHandle> {
            Ok(NoHandle)
        }
        fn share(&self, _: Ino, _: Ino) -> Result<Released> {
            Ok(Released::default())
        }
        fn keep_len(&self, _: Ino, _: u64) -> Result<bool> {
            Ok(false)
        }
        fn delete_blobs(&self, _: &[BlobId]) {}
        fn reserve(&self, _: BlobId, _: u64) -> Result<u64> {
            Ok(0)
        }
        fn restore_reservation(&self, _: BlobId, _: u64, _: u64) {}
        fn layer_spaces(&self) -> Result<Vec<LayerSpace>> {
            Ok(Vec::new())
        }
        fn ensure_l1(&self, _: BlobId) -> Result<()> {
            let _g = self.1.lock().unwrap();
            while !self.0.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
            }
            Ok(())
        }
    }

    let meta = Arc::new(MemMeta::new(Policy::Tiered));
    let release = Arc::new(AtomicBool::new(false));
    let tier = Arc::new(Stuck(release.clone(), Mutex::new(())));
    let fs = TierFs::new(meta.clone(), tier.clone(), Arc::new(Prefixes(vec!["/pin"])));
    let pin = fs.op_mkdir(ROOT_INO, n("pin"), 0o755, 0, 0, 0).unwrap().ino;
    let f = fs
        .op_create(ROOT_INO, n("f"), 0o644, 0, RW, 0, 0)
        .unwrap()
        .0
        .ino;
    let id = meta.blob_of(f).unwrap();
    meta.set_layers(id, false, true);
    fs.op_rename(ROOT_INO, n("f"), pin, n("f"), 0).unwrap();
    // Wait until the pin thread is inside ensure_l1.
    let deadline = Instant::now() + Duration::from_secs(5);
    while tier.1.try_lock().is_ok() {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(5));
    }
    let done = fs.pin_thread_done();
    let t0 = Instant::now();
    drop(fs);
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "drop took {:?}",
        t0.elapsed()
    );
    assert!(!done.wait(Duration::from_millis(50)));
    // What Tier::shutdown() does to the fetch: it returns.
    release.store(true, Ordering::SeqCst);
    assert!(done.wait(Duration::from_secs(5)));
}

/// A release that runs while a rename has the open target hidden must not
/// reap it: the failed rename moves it back.
#[test]
fn release_during_a_failing_rename_keeps_the_target() {
    let e = env();
    e.file(ROOT_INO, "a", b"a");
    let b = e.file(ROOT_INO, "b", b"b");
    let idb = e.meta.blob_of(b).unwrap();
    let fh = e.fs.op_open(b, libc::O_RDONLY).unwrap();
    *e.meta.fail_rename_to.lock().unwrap() = Some(("b".into(), 1, Duration::from_millis(200)));
    std::thread::scope(|s| {
        let rename = s.spawn(|| e.fs.op_rename(ROOT_INO, n("a"), ROOT_INO, n("b"), 0));
        std::thread::sleep(Duration::from_millis(50));
        e.fs.op_release(fh).unwrap();
        e.fs.wait_reaper();
        assert!(rename.join().unwrap().is_err());
    });
    e.fs.wait_reaper();
    assert_eq!(e.fs.op_lookup(ROOT_INO, n("b")).unwrap().ino, b);
    assert!(!e.deleted().contains(&idb));
    assert_eq!(e.read_all(b), b"b");
}

/// Same, but the move back fails too: the file is then reaped once the
/// rename ends, although its last release ran earlier.
#[test]
fn failed_move_back_after_the_last_release_still_reaps() {
    let e = env();
    e.file(ROOT_INO, "a", b"a");
    let b = e.file(ROOT_INO, "b", b"b");
    let idb = e.meta.blob_of(b).unwrap();
    let fh = e.fs.op_open(b, libc::O_RDONLY).unwrap();
    *e.meta.fail_rename_to.lock().unwrap() = Some(("b".into(), 2, Duration::from_millis(200)));
    std::thread::scope(|s| {
        let rename = s.spawn(|| e.fs.op_rename(ROOT_INO, n("a"), ROOT_INO, n("b"), 0));
        std::thread::sleep(Duration::from_millis(50));
        e.fs.op_release(fh).unwrap();
        assert!(rename.join().unwrap().is_err());
    });
    assert!(e.deleted().contains(&idb));
    assert_eq!(errno_of(e.fs.op_getattr(b)), libc::ENOENT);
    let dir = e
        .meta
        .lookup(ROOT_INO, OsStr::new(crate::UNLINKED_DIR))
        .unwrap();
    assert!(e.meta.readdir(dir.ino, 0).unwrap().is_empty());
}

#[test]
fn concurrent_unlinks_of_two_links_of_an_open_file() {
    for _ in 0..20 {
        let e = env();
        let f = e.file(ROOT_INO, "a", b"data");
        e.fs.op_link(f, ROOT_INO, n("b")).unwrap();
        let fh = e.fs.op_open(f, libc::O_RDONLY).unwrap();
        std::thread::scope(|s| {
            let t1 = s.spawn(|| e.fs.op_unlink(ROOT_INO, n("a")));
            let t2 = s.spawn(|| e.fs.op_unlink(ROOT_INO, n("b")));
            t1.join().unwrap().unwrap();
            t2.join().unwrap().unwrap();
        });
        // The last name went through silly rename: still readable.
        assert_eq!(e.fs.op_read(fh, 0, 10).unwrap(), b"data");
        assert_eq!(e.fs.op_getattr(f).unwrap().nlink, 0);
        e.fs.op_release(fh).unwrap();
        e.fs.wait_reaper();
        assert_eq!(errno_of(e.fs.op_getattr(f)), libc::ENOENT);
    }
}

#[test]
fn truncate_of_an_unlinked_open_file_by_inode() {
    let e = env();
    let f = e.file(ROOT_INO, "f", b"abcdef");
    let id = e.meta.blob_of(f).unwrap();
    let fh = e.fs.op_open(f, libc::O_RDONLY).unwrap();
    e.fs.op_unlink(ROOT_INO, n("f")).unwrap();
    let set = SetAttr {
        size: Some(2),
        ..SetAttr::default()
    };
    // A temporary handle; its end must not reap the file while fh is open.
    e.fs.op_setattr(f, &set, None).unwrap();
    e.fs.wait_reaper();
    assert_eq!(e.fs.op_read(fh, 0, 10).unwrap(), b"ab");
    e.fs.op_release(fh).unwrap();
    assert!(e.deleted().contains(&id));
    // Once reaped, a truncate by inode fails instead of reviving it.
    assert!(e.fs.op_setattr(f, &set, None).is_err());
}

// ---------------------------------------------------------------------------
// fallocate, RENAME_NOREPLACE, metrics
// ---------------------------------------------------------------------------

#[test]
fn fallocate_mode_0_extends_size_and_reads_zeros() {
    let e = env();
    let ino = e.file(ROOT_INO, "f", b"abc");
    let fh = e.fs.op_open(ino, RW).unwrap();
    e.fs.op_fallocate(ino, fh, 0, 10, 0).unwrap();
    assert_eq!(e.fs.op_getattr(ino).unwrap().size, 10);
    assert_eq!(e.fs.op_read(fh, 0, 100).unwrap(), b"abc\0\0\0\0\0\0\0");
    let id = e.meta.blob_of(ino).unwrap();
    assert_eq!(e.meta.reservations().unwrap(), vec![(id, 10)]);
    // A range inside the file does not shrink it.
    e.fs.op_fallocate(ino, fh, 2, 3, 0).unwrap();
    assert_eq!(e.fs.op_getattr(ino).unwrap().size, 10);
    e.fs.op_release(fh).unwrap();
}

#[test]
fn fallocate_keep_size_only_reserves() {
    let e = env();
    let ino = e.file(ROOT_INO, "f", b"abc");
    let fh = e.fs.op_open(ino, RW).unwrap();
    e.fs.op_fallocate(ino, fh, 0, 1000, libc::FALLOC_FL_KEEP_SIZE)
        .unwrap();
    assert_eq!(e.fs.op_getattr(ino).unwrap().size, 3);
    let id = e.meta.blob_of(ino).unwrap();
    assert_eq!(e.meta.reservations().unwrap(), vec![(id, 1000)]);
    e.fs.op_release(fh).unwrap();
}

#[test]
fn fallocate_rejects_other_modes_and_read_only_handles() {
    let e = env();
    let ino = e.file(ROOT_INO, "f", b"abc");
    let fh = e.fs.op_open(ino, RW).unwrap();
    let punch = libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE;
    let err = e.fs.op_fallocate(ino, fh, 0, 2, punch).unwrap_err();
    assert_eq!(err.errno(), libc::EOPNOTSUPP);
    e.fs.op_release(fh).unwrap();
    let ro = e.fs.op_open(ino, libc::O_RDONLY).unwrap();
    let err = e.fs.op_fallocate(ino, ro, 0, 2, 0).unwrap_err();
    assert_eq!(err.errno(), libc::EBADF);
    e.fs.op_release(ro).unwrap();
}

#[test]
fn fallocate_enospc_changes_nothing() {
    let e = env();
    *e.tier.reserve_limit.lock().unwrap() = 100;
    let ino = e.file(ROOT_INO, "f", b"abc");
    let fh = e.fs.op_open(ino, RW).unwrap();
    let err = e.fs.op_fallocate(ino, fh, 0, 101, 0).unwrap_err();
    assert_eq!(err.errno(), libc::ENOSPC);
    assert_eq!(e.fs.op_getattr(ino).unwrap().size, 3);
    assert!(e.meta.reservations().unwrap().is_empty());
    e.fs.op_release(fh).unwrap();
}

#[test]
fn statfs_subtracts_outstanding_reservations() {
    let e = env();
    *e.l1.space.lock().unwrap() = Some(Space {
        total: 100 * 4096,
        free: 40 * 4096,
    });
    let ino = e.file(ROOT_INO, "f", b"");
    let fh = e.fs.op_open(ino, RW).unwrap();
    e.fs.op_fallocate(ino, fh, 0, 10 * 4096, libc::FALLOC_FL_KEEP_SIZE)
        .unwrap();
    let s = e.fs.op_statfs().unwrap();
    assert_eq!((s.blocks, s.bfree, s.bavail), (100, 30, 30));
    e.fs.op_release(fh).unwrap();
}

#[test]
fn statfs_with_l2_reports_l2_size_and_l1_bound_avail() {
    let e = env();
    e.tier.with_l2.store(true, Ordering::SeqCst);
    *e.l1.space.lock().unwrap() = Some(Space {
        total: 100 * 4096,
        free: 40 * 4096,
    });
    *e.tier.l2.space.lock().unwrap() = Some(Space {
        total: 1000 * 4096,
        free: 600 * 4096,
    });
    e.tier.evictable.store(30 * 4096, Ordering::SeqCst);
    e.tier.min_free.store(10 * 4096, Ordering::SeqCst);
    let ino = e.file(ROOT_INO, "f", b"");
    let fh = e.fs.op_open(ino, RW).unwrap();
    e.fs.op_fallocate(ino, fh, 0, 5 * 4096, libc::FALLOC_FL_KEEP_SIZE)
        .unwrap();
    // Size and free from L2; available: 40 + 30 - 5 - 10 blocks of L1.
    let s = e.fs.op_statfs().unwrap();
    assert_eq!(
        (s.blocks, s.bfree, s.bavail, s.bsize),
        (1000, 600, 55, 4096)
    );
    // L2 almost full: available follows the L2 free space.
    *e.tier.l2.space.lock().unwrap() = Some(Space {
        total: 1000 * 4096,
        free: 20 * 4096,
    });
    let s = e.fs.op_statfs().unwrap();
    assert_eq!((s.blocks, s.bfree, s.bavail), (1000, 20, 20));
    // min_free above everything L1 can offer: available is 0.
    *e.tier.l2.space.lock().unwrap() = None;
    e.tier.min_free.store(100 * 4096, Ordering::SeqCst);
    let s = e.fs.op_statfs().unwrap();
    assert_eq!(s.bavail, 0);
    assert!(s.bfree > 0);
    e.fs.op_release(fh).unwrap();
}

#[test]
fn rename_noreplace() {
    let e = env();
    e.file(ROOT_INO, "a", b"1");
    e.file(ROOT_INO, "b", b"2");
    let noreplace = libc::RENAME_NOREPLACE;
    let err =
        e.fs.op_rename(ROOT_INO, n("a"), ROOT_INO, n("b"), noreplace)
            .unwrap_err();
    assert_eq!(err.errno(), libc::EEXIST);
    assert_eq!(
        e.read_all(e.fs.op_lookup(ROOT_INO, n("b")).unwrap().ino),
        b"2"
    );
    e.fs.op_rename(ROOT_INO, n("a"), ROOT_INO, n("c"), noreplace)
        .unwrap();
    assert!(e.fs.op_lookup(ROOT_INO, n("a")).is_err());
    assert_eq!(
        e.read_all(e.fs.op_lookup(ROOT_INO, n("c")).unwrap().ino),
        b"1"
    );
    let err =
        e.fs.op_rename(ROOT_INO, n("c"), ROOT_INO, n("d"), libc::RENAME_EXCHANGE)
            .unwrap_err();
    assert_eq!(err.errno(), libc::EINVAL);
}

#[test]
fn write_metrics_by_policy() {
    let meta = Arc::new(MemMeta::new(Policy::Tiered));
    let l1 = Arc::new(MemStore::default());
    let tier = Arc::new(FakeTier::new(meta.clone(), l1.clone()));
    let m = Arc::new(tierfs_metrics::Metrics::new());
    let fs = TierFs::new(meta, tier, Arc::new(Prefixes(vec!["/pin"]))).with_metrics(m.clone());
    let pin = fs.op_mkdir(ROOT_INO, n("pin"), 0o755, 0, 0, 0).unwrap().ino;
    for (dir, data) in [(pin, &b"12345"[..]), (ROOT_INO, &b"12"[..])] {
        let (_, fh) = fs.op_create(dir, n("f"), 0o644, 0, RW, 0, 0).unwrap();
        fs.op_write(fh, 0, data).unwrap();
        fs.op_release(fh).unwrap();
    }
    let text = m.encode().unwrap();
    assert!(
        text.contains("tierfs_write_bytes_total{policy=\"pinned\"} 5"),
        "{text}"
    );
    assert!(
        text.contains("tierfs_write_bytes_total{policy=\"tiered\"} 2"),
        "{text}"
    );
}

#[test]
fn truncate_after_fallocate_cuts_the_reservation() {
    let e = env();
    let ino = e.file(ROOT_INO, "f", b"");
    let fh = e.fs.op_open(ino, RW).unwrap();
    e.fs.op_fallocate(ino, fh, 0, 1000, 0).unwrap();
    let id = e.meta.blob_of(ino).unwrap();
    assert_eq!(e.meta.reservations().unwrap(), vec![(id, 1000)]);
    let shrink = SetAttr {
        size: Some(100),
        ..SetAttr::default()
    };
    e.fs.op_setattr(ino, &shrink, Some(fh)).unwrap();
    assert_eq!(e.meta.reservations().unwrap(), vec![(id, 100)]);
    let zero = SetAttr {
        size: Some(0),
        ..SetAttr::default()
    };
    e.fs.op_setattr(ino, &zero, Some(fh)).unwrap();
    assert!(e.meta.reservations().unwrap().is_empty());
    e.fs.op_release(fh).unwrap();
}

/// Shares the blob of `src` with a new empty file `dst` (whole-file copy).
fn share_into(e: &Env, src: Ino, dst_name: &str) -> Ino {
    let (dst, fh_out) =
        e.fs.op_create(ROOT_INO, n(dst_name), 0o644, 0o022, RW, 1000, 1000)
            .unwrap();
    let fh_in = e.fs.op_open(src, libc::O_RDONLY).unwrap();
    e.fs.op_copy_file_range(src, fh_in, 0, dst.ino, fh_out, 0, 1 << 30)
        .unwrap();
    e.fs.op_release(fh_in).unwrap();
    e.fs.op_release(fh_out).unwrap();
    e.fs.wait_reaper();
    assert_eq!(
        e.meta.blob_of(src).unwrap(),
        e.meta.blob_of(dst.ino).unwrap()
    );
    dst.ino
}

#[test]
fn fallocate_on_a_shared_blob_reserves_on_a_private_copy() {
    for mode in [0, libc::FALLOC_FL_KEEP_SIZE] {
        let e = env();
        let a = e.file(ROOT_INO, "a", b"shared");
        let b = share_into(&e, a, "b");
        let shared = e.meta.blob_of(a).unwrap();
        let fh = e.fs.op_open(b, RW).unwrap();
        e.fs.op_fallocate(b, fh, 0, 4096, mode).unwrap();
        let own = e.meta.blob_of(b).unwrap();
        assert_ne!(own, shared, "mode {mode}");
        assert_eq!(e.meta.blob_of(a).unwrap(), shared);
        assert_eq!(e.meta.reservation(own).unwrap(), 4096);
        // Nothing was reserved on the shared blob before, so it has none.
        assert_eq!(e.meta.reservation(shared).unwrap(), 0);
        let want = if mode == 0 { 4096 } else { 6 };
        assert_eq!(e.fs.op_getattr(b).unwrap().size, want);
        assert_eq!(&e.fs.op_read(fh, 0, 6).unwrap()[..], b"shared");
        e.fs.op_release(fh).unwrap();
        assert_eq!(e.read_all(a), b"shared");
    }
}

/// Records the inodes passed to `inval_inode`.
#[derive(Clone, Default)]
struct Invalidations(Arc<std::sync::Mutex<Vec<Ino>>>);

impl crate::InvalidateInode for Invalidations {
    fn inval_inode(&self, ino: Ino) -> std::io::Result<()> {
        self.0.lock().unwrap().push(ino);
        Ok(())
    }
}

impl Invalidations {
    /// Waits until at least `n` invalidations arrived and returns them.
    fn wait_for(&self, n: usize) -> Vec<Ino> {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let got = self.0.lock().unwrap().clone();
            if got.len() >= n {
                return got;
            }
            assert!(Instant::now() < deadline, "only {got:?} invalidated");
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

#[test]
fn open_flags_follow_keep_cache() {
    use fuser::FopenFlags;
    assert_eq!(env().fs.open_flags(), FopenFlags::empty());
    let fs = env().fs.with_keep_cache(true);
    assert_eq!(fs.open_flags(), FopenFlags::FOPEN_KEEP_CACHE);
    assert_eq!(
        env().fs.with_keep_cache(false).open_flags(),
        FopenFlags::empty()
    );
}

/// Of all content changes, only the shared copy of `copy_file_range`
/// bypasses the kernel's write path, so it is the only one that
/// invalidates. The invalidation thread works in queue order: had an
/// earlier operation invalidated, it would come before the share's.
#[test]
fn only_a_shared_copy_invalidates_the_kernel_cache() {
    let e = env();
    let inval = Invalidations::default();
    e.fs.notifier_slot().set(inval.clone());

    let src = e.file(ROOT_INO, "src", b"0123456789");
    let dst = e.file(ROOT_INO, "dst", b"abcdef");
    let fh_in = e.fs.op_open(src, libc::O_RDONLY).unwrap();
    let fh = e.fs.op_open(dst, RW).unwrap();
    // Write, truncate, fallocate (mode 0 and keep-size), and a copy
    // through the handles: all requests the kernel itself accounts for.
    e.fs.op_write(fh, 0, b"ABC").unwrap();
    let size2 = SetAttr {
        size: Some(2),
        ..SetAttr::default()
    };
    e.fs.op_setattr(dst, &size2, Some(fh)).unwrap();
    e.fs.op_fallocate(dst, fh, 0, 16, 0).unwrap();
    e.fs.op_fallocate(dst, fh, 0, 32, libc::FALLOC_FL_KEEP_SIZE)
        .unwrap();
    assert_eq!(
        e.fs.op_copy_file_range(src, fh_in, 2, dst, fh, 0, 3)
            .unwrap(),
        3
    );
    // Rename, and unlink while open (silly rename): names only.
    e.fs.op_rename(ROOT_INO, n("dst"), ROOT_INO, n("dst2"), 0)
        .unwrap();
    e.fs.op_unlink(ROOT_INO, n("dst2")).unwrap();
    e.fs.op_release(fh).unwrap();
    // Copy on write of a shared blob keeps the content.
    let cow = e.file(ROOT_INO, "cow", b"");
    let fh_cow = e.fs.op_open(cow, RW).unwrap();
    e.fs.op_copy_file_range(src, fh_in, 0, cow, fh_cow, 0, 10)
        .unwrap();
    // That was a share: it is the first invalidation.
    assert_eq!(inval.wait_for(1), vec![cow]);
    e.fs.op_write(fh_cow, 0, b"X").unwrap();
    assert_ne!(e.meta.blob_of(cow).unwrap(), e.meta.blob_of(src).unwrap());
    e.fs.op_release(fh_cow).unwrap();

    // A whole-file copy into an empty file shares the blob and invalidates
    // the destination, not the source.
    let (d3, fh3) =
        e.fs.op_create(ROOT_INO, n("d3"), 0o644, 0, RW, 0, 0)
            .unwrap();
    assert_eq!(
        e.fs.op_copy_file_range(src, fh_in, 0, d3.ino, fh3, 0, 10)
            .unwrap(),
        10
    );
    assert_eq!(
        e.meta.blob_of(d3.ino).unwrap(),
        e.meta.blob_of(src).unwrap()
    );
    assert_eq!(inval.wait_for(2), vec![cow, d3.ino]);
    e.fs.op_release(fh3).unwrap();
    e.fs.op_release(fh_in).unwrap();
    e.fs.wait_reaper();
    assert_eq!(inval.0.lock().unwrap().len(), 2);
}

/// Forwards to the session's notifier and records the inodes the kernel
/// accepted an invalidation for.
struct Forward(fuser::Notifier, Invalidations);

impl crate::InvalidateInode for Forward {
    fn inval_inode(&self, ino: Ino) -> std::io::Result<()> {
        crate::InvalidateInode::inval_inode(&self.0, ino)?;
        self.1.inval_inode(ino)
    }
}

/// What `mount_with_cache` returns.
struct CacheMount {
    meta: Arc<MemMeta>,
    /// Engine reads, see `FakeTier::reads`.
    reads: Arc<std::sync::atomic::AtomicU64>,
    /// Invalidations the kernel accepted.
    inval: Invalidations,
    session: fuser::BackgroundSession,
    dir: tempfile::TempDir,
}

/// A mount with the fakes for the page-cache tests.
fn mount_with_cache(keep_cache: bool) -> CacheMount {
    let e = env();
    let me = SetAttr {
        uid: Some(unsafe { libc::getuid() }),
        gid: Some(unsafe { libc::getgid() }),
        ..SetAttr::default()
    };
    e.meta.setattr(ROOT_INO, &me).unwrap();
    let fs = e.fs.with_keep_cache(keep_cache);
    let slot = fs.notifier_slot();
    let dir = tempfile::tempdir().unwrap();
    let session = fuser::spawn_mount(fs, dir.path(), &crate::mount_config(false, 2)).unwrap();
    let inval = Invalidations::default();
    slot.set(Forward(session.notifier(), inval.clone()));
    CacheMount {
        meta: e.meta,
        reads: e.tier.reads.clone(),
        inval,
        session,
        dir,
    }
}

/// With `keep_cache`, a second open reads from the kernel page cache; a
/// shared copy (`cp` uses `copy_file_range`) over the file while a reader
/// keeps it open still shows the new content, through the old descriptor
/// and through a new one. Needs /dev/fuse, fusermount3 and a `cp` that uses
/// `copy_file_range` (GNU coreutils 9). Run with `cargo test -- --ignored`.
#[test]
#[ignore]
fn mount_keep_cache_and_shared_copy() {
    use std::fs;
    use std::io::{Read, Seek, SeekFrom};
    use std::sync::atomic::Ordering;

    let CacheMount {
        meta,
        reads,
        inval,
        session,
        dir,
    } = mount_with_cache(true);
    let mnt = dir.path().to_path_buf();
    let run = || -> std::io::Result<()> {
        let old = vec![b'o'; 3 * 4096 + 100];
        let new = b"new content after the shared copy".to_vec();
        fs::write(mnt.join("f"), &old)?;
        fs::write(mnt.join("src"), &new)?;
        assert_eq!(fs::read(mnt.join("f"))?, old);
        let before = reads.load(Ordering::SeqCst);
        assert_eq!(fs::read(mnt.join("f"))?, old);
        assert_eq!(
            reads.load(Ordering::SeqCst),
            before,
            "a reopen read from the page cache"
        );

        let mut reader = fs::File::open(mnt.join("f"))?;
        let mut buf = Vec::new();
        reader.read_to_end(&mut buf)?;
        assert_eq!(buf, old);

        let status = std::process::Command::new("cp")
            .arg(mnt.join("src"))
            .arg(mnt.join("f"))
            .status()?;
        assert!(status.success(), "cp failed: {status}");
        let blob = |name: &str| {
            let ino = meta.lookup(ROOT_INO, OsStr::new(name)).unwrap().ino;
            meta.blob_of(ino).unwrap()
        };
        assert_eq!(blob("f"), blob("src"), "cp shared the blob");
        // The content checks below would pass without the notification:
        // cp opens the target with O_TRUNC (a setattr that drops the
        // pages), and the kernel drops the copied range after the
        // copy_file_range reply. This test covers the wiring only: that the
        // kernel accepted the invalidation for the destination.
        let f = meta.lookup(ROOT_INO, OsStr::new("f")).unwrap().ino;
        assert_eq!(
            inval.wait_for(1),
            vec![f],
            "the kernel took the invalidation"
        );

        buf.clear();
        reader.seek(SeekFrom::Start(0))?;
        reader.read_to_end(&mut buf)?;
        assert_eq!(buf, new, "through the descriptor opened before cp");
        drop(reader);
        assert_eq!(fs::read(mnt.join("f"))?, new, "through a new open");
        Ok(())
    };
    let result = run();
    session.umount_and_join().unwrap();
    result.unwrap();
}

/// Without `keep_cache`, every open drops the page cache, so a second
/// open reads from the filesystem again. The counterpart of
/// `mount_keep_cache_and_shared_copy`, showing that its read count
/// measures the page cache. Run with `cargo test -- --ignored`.
#[test]
#[ignore]
fn mount_without_keep_cache_rereads() {
    use std::fs;
    use std::sync::atomic::Ordering;

    let CacheMount {
        reads,
        session,
        dir,
        ..
    } = mount_with_cache(false);
    let mnt = dir.path().to_path_buf();
    let run = || -> std::io::Result<()> {
        let data = vec![b'd'; 2 * 4096];
        fs::write(mnt.join("f"), &data)?;
        assert_eq!(fs::read(mnt.join("f"))?, data);
        let before = reads.load(Ordering::SeqCst);
        assert_eq!(fs::read(mnt.join("f"))?, data);
        assert!(reads.load(Ordering::SeqCst) > before, "reopen read again");
        Ok(())
    };
    let result = run();
    session.umount_and_join().unwrap();
    result.unwrap();
}

/// `/pin` is pinned, `/early` uploads early.
struct EarlyPrefixes;

impl PolicyResolver for EarlyPrefixes {
    fn policy_for(&self, path: &Path) -> Policy {
        Prefixes(vec!["/pin"]).policy_for(path)
    }
    fn upload_early_for(&self, path: &Path) -> bool {
        path.starts_with("/early")
    }
}

#[test]
fn create_on_an_early_path_retries_the_early_flag_or_fails_cleanly() {
    let meta = Arc::new(MemMeta::new(Policy::Tiered));
    let l1 = Arc::new(MemStore::default());
    let tier = Arc::new(FakeTier::new(meta.clone(), l1.clone()));
    let fs = TierFs::new(meta.clone(), tier.clone(), Arc::new(EarlyPrefixes));
    let dir = fs
        .op_mkdir(ROOT_INO, n("early"), 0o755, 0, 0, 0)
        .unwrap()
        .ino;
    // One failure: the retry sets the flag.
    meta.fail_retags.store(1, Ordering::SeqCst);
    let a = fs
        .op_mknod(dir, n("a"), libc::S_IFREG | 0o644, 0, 0, 0)
        .unwrap();
    assert!(meta.early.lock().unwrap().contains(&a.ino));
    // It keeps failing: the create fails and leaves no file behind.
    meta.fail_retags.store(100, Ordering::SeqCst);
    let r = fs.op_mknod(dir, n("b"), libc::S_IFREG | 0o644, 0, 0, 0);
    assert!(r.is_err());
    meta.fail_retags.store(0, Ordering::SeqCst);
    assert!(matches!(meta.lookup(dir, n("b")), Err(Error::NotFound)));
    // Elsewhere no retag runs.
    meta.fail_retags.store(100, Ordering::SeqCst);
    fs.op_mknod(ROOT_INO, n("c"), libc::S_IFREG | 0o644, 0, 0, 0)
        .unwrap();
}

/// Log records of all tests of this crate, from `capture_logs` on.
static LOGS: std::sync::Mutex<Vec<(log::Level, String)>> = std::sync::Mutex::new(Vec::new());

struct Capture;

impl log::Log for Capture {
    fn enabled(&self, m: &log::Metadata<'_>) -> bool {
        m.level() <= log::Level::Warn
    }
    fn log(&self, r: &log::Record<'_>) {
        if self.enabled(r.metadata()) {
            LOGS.lock().unwrap().push((r.level(), r.args().to_string()));
        }
    }
    fn flush(&self) {}
}

/// Sends the warnings and errors of every test to `LOGS`.
fn capture_logs() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        log::set_logger(&Capture).expect("no other logger");
        log::set_max_level(log::LevelFilter::Warn);
    });
}

#[test]
fn a_failed_cleanup_of_a_failed_create_is_logged_as_an_error_with_the_path() {
    capture_logs();
    let meta = Arc::new(MemMeta::new(Policy::Tiered));
    let l1 = Arc::new(MemStore::default());
    let tier = Arc::new(FakeTier::new(meta.clone(), l1.clone()));
    let fs = TierFs::new(meta.clone(), tier.clone(), Arc::new(EarlyPrefixes));
    let dir = fs
        .op_mkdir(ROOT_INO, n("early"), 0o755, 0, 0, 0)
        .unwrap()
        .ino;
    meta.fail_retags.store(100, Ordering::SeqCst);
    meta.fail_unlinks.store(1, Ordering::SeqCst);
    let name = "left-behind-by-a-failed-create";
    assert!(fs
        .op_mknod(dir, n(name), libc::S_IFREG | 0o644, 0, 0, 0)
        .is_err());
    meta.fail_retags.store(0, Ordering::SeqCst);
    let logs = LOGS.lock().unwrap();
    assert!(
        logs.iter()
            .any(|(l, m)| *l == log::Level::Error && m.contains(&format!("/early/{name}"))),
        "{logs:?}"
    );
}

/// A new file that another process unlinked between the retag tries of
/// its create leaves nothing to clean up: no error tells the operator to
/// remove it.
#[test]
fn a_failed_create_whose_file_was_unlinked_meanwhile_logs_no_cleanup() {
    capture_logs();
    let meta = Arc::new(MemMeta::new(Policy::Tiered));
    let l1 = Arc::new(MemStore::default());
    let tier = Arc::new(FakeTier::new(meta.clone(), l1.clone()));
    let fs = TierFs::new(meta.clone(), tier.clone(), Arc::new(EarlyPrefixes));
    let dir = fs
        .op_mkdir(ROOT_INO, n("early"), 0o755, 0, 0, 0)
        .unwrap()
        .ino;
    let name = "unlinked-during-a-failed-create";
    meta.fail_retags.store(100, Ordering::SeqCst);
    *meta.on_retag.lock().unwrap() = Some(Box::new(move |m: &MemMeta| {
        let _ = m.unlink(dir, n(name));
    }));
    assert!(fs
        .op_mknod(dir, n(name), libc::S_IFREG | 0o644, 0, 0, 0)
        .is_err());
    meta.fail_retags.store(0, Ordering::SeqCst);
    *meta.on_retag.lock().unwrap() = None;
    let logs = LOGS.lock().unwrap();
    assert!(
        !logs
            .iter()
            .any(|(l, m)| *l == log::Level::Error && m.contains(name)),
        "{logs:?}"
    );
}

#[test]
fn fsyncdir_makes_the_metadata_durable() {
    let e = env();
    let dir = e.fs.op_mkdir(ROOT_INO, n("d"), 0o755, 0, 0, 0).unwrap();
    e.fs.op_fsyncdir(dir.ino).unwrap();
    assert_eq!(e.meta.durable.load(Ordering::SeqCst), 1);
    assert_eq!(errno_of(e.fs.op_fsyncdir(9999)), libc::ENOENT);
}

/// The engine records the size of a truncation. `setattr` and `O_TRUNC`
/// must not set it in the metadata once more: a write that grew the file
/// in between would be cut off there.
#[test]
fn truncation_leaves_the_size_to_the_engine() {
    let e = env();
    let f = e.file(ROOT_INO, "f", b"0123456789");
    let id = e.meta.blob_of(f).unwrap();
    // A write that grows the file to 50 bytes lands between the engine's
    // truncation and the metadata update.
    *e.meta.on_setattr.lock().unwrap() = Some(Box::new(move |m: &MemMeta| {
        m.record_write(id, 50, std::time::SystemTime::now())
            .unwrap();
    }));
    let set = SetAttr {
        size: Some(4),
        perm: Some(0o640),
        ..SetAttr::default()
    };
    let a = e.fs.op_setattr(f, &set, None).unwrap();
    assert_eq!((a.size, a.perm), (50, 0o640));
    assert_eq!(e.meta.getattr(f).unwrap().size, 50);
    // O_TRUNC goes through the engine alone.
    let called = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let c2 = Arc::clone(&called);
    *e.meta.on_setattr.lock().unwrap() = Some(Box::new(move |_: &MemMeta| {
        c2.store(true, Ordering::SeqCst);
    }));
    let fh = e.fs.op_open(f, RW | libc::O_TRUNC).unwrap();
    e.fs.op_release(fh).unwrap();
    *e.meta.on_setattr.lock().unwrap() = None;
    assert!(!called.load(Ordering::SeqCst), "O_TRUNC set the size again");
    assert_eq!(e.meta.getattr(f).unwrap().size, 0);
}

/// A create on an early path waits between its tries to set the early
/// flag without holding the namespace lock: other namespace changes go on.
#[test]
fn create_waits_between_retag_tries_without_the_namespace_lock() {
    let meta = Arc::new(MemMeta::new(Policy::Tiered));
    let l1 = Arc::new(MemStore::default());
    let tier = Arc::new(FakeTier::new(meta.clone(), l1.clone()));
    let fs = Arc::new(TierFs::new(
        meta.clone(),
        tier.clone(),
        Arc::new(EarlyPrefixes),
    ));
    let dir = fs
        .op_mkdir(ROOT_INO, n("early"), 0o755, 0, 0, 0)
        .unwrap()
        .ino;
    // Three failures: waits of 10, 20 and 40 ms.
    meta.fail_retags.store(3, Ordering::SeqCst);
    let creator = {
        let fs = Arc::clone(&fs);
        std::thread::spawn(move || fs.op_mknod(dir, n("a"), libc::S_IFREG | 0o644, 0, 0, 0))
    };
    let t0 = Instant::now();
    while meta.fail_retags.load(Ordering::SeqCst) == 3 {
        assert!(t0.elapsed() < Duration::from_secs(10), "no retag ran");
        std::thread::yield_now();
    }
    fs.op_mkdir(ROOT_INO, n("other"), 0o755, 0, 0, 0).unwrap();
    assert!(
        meta.fail_retags.load(Ordering::SeqCst) > 0,
        "the mkdir waited for all tries of the create"
    );
    let a = creator.join().unwrap().unwrap();
    assert!(meta.early.lock().unwrap().contains(&a.ino));
}

/// Pins `/pin`, and uploads early below `/pin/early`.
struct EarlyPins;

impl PolicyResolver for EarlyPins {
    fn policy_for(&self, path: &Path) -> Policy {
        if path.starts_with("/pin") {
            Policy::Pinned
        } else {
            Policy::Tiered
        }
    }
    fn upload_early_for(&self, path: &Path) -> bool {
        path.starts_with("/pin/early")
    }
}

#[test]
fn pin_all_fetches_pinned_blobs_out_of_l1_but_not_early_ones() {
    let meta = Arc::new(MemMeta::new(Policy::Tiered));
    let l1 = Arc::new(MemStore::default());
    let tier = Arc::new(FakeTier::new(meta.clone(), l1.clone()));
    let fs = TierFs::new(meta.clone(), tier.clone(), Arc::new(EarlyPins));
    let e = Env { fs, meta, tier, l1 };
    let pin = e.mkdir(ROOT_INO, "pin");
    let early = e.mkdir(pin, "early");
    let f = e.file(pin, "f", b"strict");
    let g = e.file(early, "g", b"early");
    e.meta.retag(ROOT_INO, &EarlyPins).unwrap();
    // Out of L1 at the start: f by a rule change, g punched.
    let (fid, gid) = (e.evict(f), e.evict(g));
    e.fs.pin_all();
    e.wait_ensured(fid);
    std::thread::sleep(Duration::from_millis(100));
    assert!(
        !e.tier.ensured.lock().unwrap().contains(&gid),
        "the chunks of an early file may stay punched"
    );
}

#[test]
fn a_failing_entry_does_not_stop_the_fetch_of_pinned_blobs() {
    let e = env();
    let pin = e.mkdir(ROOT_INO, "pin");
    let a = e.file(pin, "a", b"a");
    let b = e.file(pin, "b", b"b");
    let (aid, _) = (e.evict(a), e.evict(b));
    // The walk takes `b` before `a`.
    e.meta.fail_blob_of.lock().unwrap().insert(b);
    fetch_pinned(&*e.meta, &*e.tier, ROOT_INO, &AtomicBool::new(false));
    assert!(e.tier.ensured.lock().unwrap().contains(&aid));
}

/// Some programs call ftruncate with the size the file has. That changes
/// no data: the file is not opened for writing (which would fetch an
/// evicted blob), the engine records no write, and the mtime stays unless
/// the caller set one. The other attributes still apply.
#[test]
fn a_truncation_to_the_current_size_changes_no_data() {
    let e = env();
    let f = e.file(ROOT_INO, "f", b"0123456789");
    let id = e.evict(f);
    e.meta
        .update_layers(
            id,
            LayerUpdate {
                dirty: Some(false),
                ..LayerUpdate::default()
            },
        )
        .unwrap();
    let before = e.meta.getattr(f).unwrap();
    let last_write = e.meta.blob(id).unwrap().last_write;
    e.tier.opened.lock().unwrap().clear();
    let set = SetAttr {
        size: Some(10),
        perm: Some(0o600),
        ..SetAttr::default()
    };
    let a = e.fs.op_setattr(f, &set, None).unwrap();
    assert_eq!((a.size, a.perm, a.mtime), (10, 0o600, before.mtime));
    // Through a read-only handle as well.
    let ro = e.fs.op_open(f, libc::O_RDONLY).unwrap();
    e.fs.op_setattr(f, &set, Some(ro)).unwrap();
    e.fs.op_release(ro).unwrap();
    e.fs.wait_reaper();
    assert!(
        !e.tier.opened.lock().unwrap().iter().any(|&(_, w)| w),
        "opened for writing"
    );
    assert!(e.tier.ensured.lock().unwrap().is_empty(), "fetched");
    let b = e.meta.blob(id).unwrap();
    assert!(!b.dirty && !b.in_l1 && b.in_l2);
    assert_eq!(b.last_write, last_write);
    // An mtime the caller sets applies.
    let t = std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
    let set = SetAttr {
        size: Some(10),
        mtime: Some(t),
        ..SetAttr::default()
    };
    assert_eq!(e.fs.op_setattr(f, &set, None).unwrap().mtime, t);
    assert!(!e.meta.blob(id).unwrap().dirty);
}

/// The same through the writable handle of an ftruncate.
#[test]
fn a_truncation_to_the_current_size_through_a_writable_handle_changes_no_data() {
    let e = env();
    let f = e.file(ROOT_INO, "f", b"0123456789");
    let id = e.meta.blob_of(f).unwrap();
    let old = SetAttr {
        mtime: Some(std::time::SystemTime::UNIX_EPOCH),
        ..SetAttr::default()
    };
    e.meta.setattr(f, &old).unwrap();
    let fh = e.fs.op_open(f, RW).unwrap();
    e.meta
        .update_layers(
            id,
            LayerUpdate {
                in_l2: Some(true),
                dirty: Some(false),
                ..LayerUpdate::default()
            },
        )
        .unwrap();
    let before = e.meta.getattr(f).unwrap();
    let set = SetAttr {
        size: Some(10),
        ..SetAttr::default()
    };
    let a = e.fs.op_setattr(f, &set, Some(fh)).unwrap();
    assert_eq!((a.size, a.mtime), (10, before.mtime));
    assert!(!e.meta.blob(id).unwrap().dirty, "recorded a write");
    // A real change still goes through the handle and sets the mtime.
    let set = SetAttr {
        size: Some(4),
        ..SetAttr::default()
    };
    let a = e.fs.op_setattr(f, &set, Some(fh)).unwrap();
    assert_eq!(a.size, 4);
    assert!(a.mtime > before.mtime);
    assert!(e.meta.blob(id).unwrap().dirty);
    e.fs.op_release(fh).unwrap();
    assert_eq!(e.read_all(f), b"0123");
}

/// `open(O_TRUNC)` of an empty file as the kernel sends it: tierfs does
/// not ask for `FUSE_ATOMIC_O_TRUNC`, so the kernel opens without `O_TRUNC`
/// and then sends a setattr with size 0, the handle and the mtime (now).
/// The blob changes nothing. The mtime and ctime move, as POSIX asks for
/// an `O_TRUNC` of an existing file.
#[test]
fn o_trunc_of_an_empty_file_changes_no_data() {
    let e = env();
    let f = e.file(ROOT_INO, "f", b"");
    let id = e.meta.blob_of(f).unwrap();
    e.meta
        .update_layers(
            id,
            LayerUpdate {
                in_l2: Some(true),
                dirty: Some(false),
                ..LayerUpdate::default()
            },
        )
        .unwrap();
    let old = SetAttr {
        mtime: Some(std::time::SystemTime::UNIX_EPOCH),
        ..SetAttr::default()
    };
    e.meta.setattr(f, &old).unwrap();
    let last_write = e.meta.blob(id).unwrap().last_write;
    let fh = e.fs.op_open(f, RW).unwrap();
    let now = std::time::SystemTime::now();
    let set = SetAttr {
        size: Some(0),
        mtime: Some(now),
        ..SetAttr::default()
    };
    let a = e.fs.op_setattr(f, &set, Some(fh)).unwrap();
    e.fs.op_release(fh).unwrap();
    e.fs.wait_reaper();
    assert_eq!((a.size, a.mtime), (0, now));
    let b = e.meta.blob(id).unwrap();
    assert!(!b.dirty && b.in_l2);
    assert_eq!(b.last_write, last_write);
}

/// truncate(path) to the size the file has: the kernel sends the size
/// alone, and nothing changes, not even the ctime.
#[test]
fn a_path_truncation_to_the_current_size_keeps_the_times() {
    let e = env();
    let f = e.file(ROOT_INO, "f", b"0123456789");
    let before = e.meta.getattr(f).unwrap();
    let set = SetAttr {
        size: Some(10),
        ..SetAttr::default()
    };
    let a = e.fs.op_setattr(f, &set, None).unwrap();
    assert_eq!((a.size, a.mtime, a.ctime), (10, before.mtime, before.ctime));
    assert_eq!(e.meta.getattr(f).unwrap().ctime, before.ctime);
}

/// A failing check of the length (the blob row may be gone after a
/// concurrent share) takes the full path of a truncation.
#[test]
fn a_failing_length_check_takes_the_full_path() {
    let e = env();
    let f = e.file(ROOT_INO, "f", b"0123456789");
    e.tier.keep_len_fails.store(true, Ordering::SeqCst);
    e.tier.opened.lock().unwrap().clear();
    let set = SetAttr {
        size: Some(4),
        ..SetAttr::default()
    };
    assert_eq!(e.fs.op_setattr(f, &set, None).unwrap().size, 4);
    e.fs.wait_reaper();
    assert_eq!(*e.tier.opened.lock().unwrap(), vec![(f, true)]);
    assert_eq!(e.read_all(f), b"0123");
}
