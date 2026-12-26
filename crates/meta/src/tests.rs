use super::*;
use std::sync::Arc;

/// Longest matching prefix wins (by path components), default otherwise.
struct Rules {
    rules: Vec<(PathBuf, Policy)>,
    default: Policy,
}

impl PolicyResolver for Rules {
    fn policy_for(&self, path: &Path) -> Policy {
        self.rules
            .iter()
            .filter(|(p, _)| path.starts_with(p))
            .max_by_key(|(p, _)| p.components().count())
            .map(|(_, pol)| *pol)
            .unwrap_or(self.default)
    }
}

fn rules() -> Rules {
    Rules {
        rules: vec![(PathBuf::from("/staging"), Policy::Pinned)],
        default: Policy::Tiered,
    }
}

fn meta() -> SqliteMeta {
    SqliteMeta::open_in_memory(Policy::Tiered).unwrap()
}

fn node(kind: FileKind) -> NewNode {
    NewNode {
        kind,
        perm: 0o644,
        uid: 1000,
        gid: 1000,
        symlink_target: None,
    }
}

fn os(s: &str) -> &OsStr {
    OsStr::new(s)
}

fn mkdir(m: &SqliteMeta, parent: Ino, name: &str) -> Ino {
    m.create(parent, os(name), &node(FileKind::Dir), Policy::Tiered)
        .unwrap()
        .ino
}

fn mkfile(m: &SqliteMeta, parent: Ino, name: &str, policy: Policy) -> Ino {
    m.create(parent, os(name), &node(FileKind::File), policy)
        .unwrap()
        .ino
}

fn t(secs: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(secs)
}

/// Marks a blob as uploaded and clean, so it can be evicted.
fn uploaded(m: &SqliteMeta, id: BlobId) {
    m.update_layers(
        id,
        LayerUpdate {
            in_l2: Some(true),
            dirty: Some(false),
            ..Default::default()
        },
    )
    .unwrap();
}

#[test]
fn root_exists_after_open() {
    let m = SqliteMeta::open_in_memory(Policy::Pinned).unwrap();
    let a = m.getattr(ROOT_INO).unwrap();
    assert_eq!(a.kind, FileKind::Dir);
    assert_eq!(a.perm, 0o755);
    assert_eq!(a.nlink, 2);
    assert_eq!(a.policy, Policy::Pinned);
    assert_eq!(m.paths(ROOT_INO).unwrap(), vec![PathBuf::from("/")]);
    assert!(m.readdir(ROOT_INO, 0).unwrap().is_empty());
}

#[test]
fn reopen_keeps_data_and_schema_version() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("meta.sqlite");
    let ino;
    let later = SystemTime::now() + Duration::from_secs(86_400);
    {
        let m = SqliteMeta::open(&path, Policy::Tiered).unwrap();
        ino = mkfile(&m, ROOT_INO, "a", Policy::Tiered);
        let id = m.blob_of(ino).unwrap();
        m.record_access(id, later).unwrap();
        // Dropped with a buffered access time: drop must write it.
    }
    let m = SqliteMeta::open(&path, Policy::Pinned).unwrap();
    assert_eq!(m.lookup(ROOT_INO, os("a")).unwrap().ino, ino);
    assert_eq!(m.getattr(ROOT_INO).unwrap().policy, Policy::Pinned);
    let c = m.conn().unwrap();
    let v: i64 = c
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(v, SCHEMA_VERSION);
    let mode: String = c
        .query_row("PRAGMA journal_mode", [], |r| r.get(0))
        .unwrap();
    assert_eq!(mode, "wal");
    let fk: i64 = c
        .query_row("PRAGMA foreign_keys", [], |r| r.get(0))
        .unwrap();
    assert_eq!(fk, 1);
    let la: i64 = c
        .query_row("SELECT last_access FROM blobs", [], |r| r.get(0))
        .unwrap();
    assert_eq!(la, to_ns(later));
}

#[test]
fn newer_schema_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("meta.sqlite");
    drop(SqliteMeta::open(&path, Policy::Tiered).unwrap());
    {
        let c = Connection::open(&path).unwrap();
        c.execute_batch("PRAGMA user_version = 99").unwrap();
    }
    assert!(matches!(
        SqliteMeta::open(&path, Policy::Tiered),
        Err(Error::Other(_))
    ));
}

#[test]
fn create_lookup_and_errors() {
    let m = meta();
    let d = mkdir(&m, ROOT_INO, "d");
    let f = mkfile(&m, d, "f", Policy::Pinned);
    let a = m.lookup(d, os("f")).unwrap();
    assert_eq!(a.ino, f);
    assert_eq!(a.kind, FileKind::File);
    assert_eq!(a.size, 0);
    assert_eq!(a.perm, 0o644);
    assert_eq!(a.uid, 1000);
    assert_eq!(a.policy, Policy::Pinned);
    assert_eq!(a.nlink, 1);

    let st = m.blob(m.blob_of(f).unwrap()).unwrap();
    assert!(st.in_l1 && st.dirty && !st.in_l2);
    assert_eq!((st.refs, st.pinned_refs), (1, 1));

    assert!(matches!(
        m.create(d, os("f"), &node(FileKind::File), Policy::Tiered),
        Err(Error::Exists)
    ));
    assert!(matches!(
        m.create(f, os("x"), &node(FileKind::File), Policy::Tiered),
        Err(Error::NotDir)
    ));
    assert!(matches!(
        m.create(999, os("x"), &node(FileKind::File), Policy::Tiered),
        Err(Error::NotFound)
    ));
    for bad in ["", ".", "..", "a/b"] {
        assert!(matches!(
            m.create(d, os(bad), &node(FileKind::File), Policy::Tiered),
            Err(Error::Invalid(_))
        ));
    }
    assert!(matches!(m.lookup(d, os("nope")), Err(Error::NotFound)));
    assert!(matches!(m.lookup(f, os("x")), Err(Error::NotDir)));
    assert!(matches!(m.getattr(999), Err(Error::NotFound)));
    assert!(matches!(m.blob_of(d), Err(Error::IsDir)));
    assert!(matches!(m.readdir(f, 0), Err(Error::NotDir)));
}

#[test]
fn readdir_is_sorted_and_honours_offset() {
    let m = meta();
    let b = mkfile(&m, ROOT_INO, "b", Policy::Tiered);
    let a = mkdir(&m, ROOT_INO, "a");
    let c = mkfile(&m, ROOT_INO, "c", Policy::Tiered);
    let all = m.readdir(ROOT_INO, 0).unwrap();
    let got: Vec<_> = all
        .iter()
        .map(|e| (e.name.clone(), e.ino, e.kind))
        .collect();
    assert_eq!(
        got,
        vec![
            ("a".into(), a, FileKind::Dir),
            ("b".into(), b, FileKind::File),
            ("c".into(), c, FileKind::File),
        ]
    );
    let rest = m.readdir(ROOT_INO, 2).unwrap();
    assert_eq!(rest.len(), 1);
    assert_eq!(rest[0].ino, c);
    assert!(m.readdir(ROOT_INO, 3).unwrap().is_empty());
    assert!(m.readdir(ROOT_INO, u64::MAX).unwrap().is_empty());
}

#[test]
fn nlink_counts() {
    let m = meta();
    let d = mkdir(&m, ROOT_INO, "d");
    mkdir(&m, d, "s1");
    mkdir(&m, d, "s2");
    let f = mkfile(&m, d, "f", Policy::Tiered);
    assert_eq!(m.getattr(ROOT_INO).unwrap().nlink, 3);
    assert_eq!(m.getattr(d).unwrap().nlink, 4);
    assert_eq!(m.getattr(f).unwrap().nlink, 1);
    m.link(f, ROOT_INO, os("f2")).unwrap();
    assert_eq!(m.getattr(f).unwrap().nlink, 2);
    // A file link does not count towards the directory's nlink.
    assert_eq!(m.getattr(ROOT_INO).unwrap().nlink, 3);
}

#[test]
fn unlink_and_rmdir() {
    let m = meta();
    let d = mkdir(&m, ROOT_INO, "d");
    let f = mkfile(&m, d, "f", Policy::Tiered);
    let id = m.blob_of(f).unwrap();

    assert!(matches!(m.unlink(ROOT_INO, os("d")), Err(Error::IsDir)));
    assert!(matches!(m.unlink(d, os("nope")), Err(Error::NotFound)));
    assert!(matches!(m.rmdir(ROOT_INO, os("d")), Err(Error::NotEmpty)));
    assert!(matches!(m.rmdir(d, os("f")), Err(Error::NotDir)));
    assert!(matches!(m.rmdir(d, os("nope")), Err(Error::NotFound)));

    let rel = m.unlink(d, os("f")).unwrap();
    assert_eq!(rel.orphaned, vec![id]);
    assert!(matches!(m.getattr(f), Err(Error::NotFound)));
    assert!(matches!(m.blob(id), Err(Error::NotFound)));

    m.rmdir(ROOT_INO, os("d")).unwrap();
    assert!(matches!(m.getattr(d), Err(Error::NotFound)));
    assert!(m.readdir(ROOT_INO, 0).unwrap().is_empty());
}

#[test]
fn hard_links() {
    let m = meta();
    let d = mkdir(&m, ROOT_INO, "d");
    let f = mkfile(&m, ROOT_INO, "f", Policy::Tiered);
    let id = m.blob_of(f).unwrap();
    let a = m.link(f, d, os("g")).unwrap();
    assert_eq!(a.ino, f);
    assert_eq!(a.nlink, 2);
    assert_eq!(m.lookup(d, os("g")).unwrap().ino, f);
    // Still one inode, so one blob reference.
    assert_eq!(m.blob(id).unwrap().refs, 1);

    let mut paths = m.paths(f).unwrap();
    paths.sort();
    assert_eq!(paths, vec![PathBuf::from("/d/g"), PathBuf::from("/f")]);

    assert!(matches!(m.link(f, d, os("g")), Err(Error::Exists)));
    assert!(matches!(m.link(d, ROOT_INO, os("d2")), Err(Error::IsDir)));
    assert!(matches!(m.link(f, f, os("x")), Err(Error::NotDir)));

    assert!(m.unlink(ROOT_INO, os("f")).unwrap().orphaned.is_empty());
    assert_eq!(m.getattr(f).unwrap().nlink, 1);
    assert_eq!(m.unlink(d, os("g")).unwrap().orphaned, vec![id]);
}

#[test]
fn symlinks() {
    let m = meta();
    let mut n = node(FileKind::Symlink);
    n.symlink_target = Some(PathBuf::from("../target/file"));
    let a = m.create(ROOT_INO, os("l"), &n, Policy::Tiered).unwrap();
    assert_eq!(a.kind, FileKind::Symlink);
    assert_eq!(a.size, 14);
    assert_eq!(m.readlink(a.ino).unwrap(), PathBuf::from("../target/file"));
    assert!(matches!(m.blob_of(a.ino), Err(Error::Invalid(_))));
    let f = mkfile(&m, ROOT_INO, "f", Policy::Tiered);
    assert!(matches!(m.readlink(f), Err(Error::Invalid(_))));
    assert!(matches!(
        m.create(
            ROOT_INO,
            os("bad"),
            &node(FileKind::Symlink),
            Policy::Tiered
        ),
        Err(Error::Invalid(_))
    ));
    assert!(m.unlink(ROOT_INO, os("l")).unwrap().orphaned.is_empty());
}

#[test]
fn rename_simple_and_noop() {
    let m = meta();
    let a = mkdir(&m, ROOT_INO, "a");
    let b = mkdir(&m, ROOT_INO, "b");
    let f = mkfile(&m, a, "f", Policy::Tiered);
    assert!(m
        .rename(a, os("f"), b, os("g"))
        .unwrap()
        .orphaned
        .is_empty());
    assert!(matches!(m.lookup(a, os("f")), Err(Error::NotFound)));
    assert_eq!(m.lookup(b, os("g")).unwrap().ino, f);
    assert_eq!(m.paths(f).unwrap(), vec![PathBuf::from("/b/g")]);

    // Onto itself.
    m.rename(b, os("g"), b, os("g")).unwrap();
    assert_eq!(m.lookup(b, os("g")).unwrap().ino, f);

    // Two hard links of the same inode: nothing happens.
    m.link(f, b, os("h")).unwrap();
    m.rename(b, os("g"), b, os("h")).unwrap();
    assert_eq!(m.lookup(b, os("g")).unwrap().ino, f);
    assert_eq!(m.lookup(b, os("h")).unwrap().ino, f);

    assert!(matches!(
        m.rename(a, os("nope"), b, os("x")),
        Err(Error::NotFound)
    ));
    assert!(matches!(
        m.rename(b, os("g"), b, os("a/b")),
        Err(Error::Invalid(_))
    ));

    // Moving a directory updates the paths below it.
    m.rename(ROOT_INO, os("b"), a, os("b2")).unwrap();
    let mut paths = m.paths(f).unwrap();
    paths.sort();
    assert_eq!(
        paths,
        vec![PathBuf::from("/a/b2/g"), PathBuf::from("/a/b2/h")]
    );
    assert_eq!(m.getattr(ROOT_INO).unwrap().nlink, 3);
    assert_eq!(m.getattr(a).unwrap().nlink, 3);
}

#[test]
fn rename_replaces_file_and_returns_orphan() {
    let m = meta();
    let src = mkfile(&m, ROOT_INO, "src", Policy::Tiered);
    let dst = mkfile(&m, ROOT_INO, "dst", Policy::Tiered);
    let dst_blob = m.blob_of(dst).unwrap();
    let rel = m.rename(ROOT_INO, os("src"), ROOT_INO, os("dst")).unwrap();
    assert_eq!(rel.orphaned, vec![dst_blob]);
    assert_eq!(m.lookup(ROOT_INO, os("dst")).unwrap().ino, src);
    assert!(matches!(m.getattr(dst), Err(Error::NotFound)));
    assert!(matches!(m.blob(dst_blob), Err(Error::NotFound)));
}

#[test]
fn rename_over_hard_linked_or_shared_target_keeps_blob() {
    let m = meta();
    let src = mkfile(&m, ROOT_INO, "src", Policy::Tiered);
    let dst = mkfile(&m, ROOT_INO, "dst", Policy::Tiered);
    m.link(dst, ROOT_INO, os("other")).unwrap();
    let rel = m.rename(ROOT_INO, os("src"), ROOT_INO, os("dst")).unwrap();
    assert!(rel.orphaned.is_empty());
    assert_eq!(m.lookup(ROOT_INO, os("other")).unwrap().nlink, 1);
    assert_eq!(m.lookup(ROOT_INO, os("dst")).unwrap().ino, src);

    // The target's inode goes away but its blob is shared with another inode.
    let x = mkfile(&m, ROOT_INO, "x", Policy::Tiered);
    m.share_blob(x, src).unwrap();
    let shared = m.blob_of(x).unwrap();
    mkfile(&m, ROOT_INO, "y", Policy::Tiered);
    let rel = m.rename(ROOT_INO, os("y"), ROOT_INO, os("dst")).unwrap();
    assert!(rel.orphaned.is_empty());
    assert_eq!(m.blob(shared).unwrap().refs, 1);
}

#[test]
fn rename_directory_rules() {
    let m = meta();
    let a = mkdir(&m, ROOT_INO, "a");
    let sub = mkdir(&m, a, "sub");
    let deep = mkdir(&m, sub, "deep");
    mkfile(&m, ROOT_INO, "file", Policy::Tiered);
    let empty = mkdir(&m, ROOT_INO, "empty");
    let full = mkdir(&m, ROOT_INO, "full");
    mkfile(&m, full, "x", Policy::Tiered);

    // Into its own subtree, or onto itself as a child.
    assert!(matches!(
        m.rename(ROOT_INO, os("a"), deep, os("a")),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        m.rename(ROOT_INO, os("a"), a, os("a")),
        Err(Error::Invalid(_))
    ));
    // Dir over file, file over dir.
    assert!(matches!(
        m.rename(ROOT_INO, os("a"), ROOT_INO, os("file")),
        Err(Error::NotDir)
    ));
    assert!(matches!(
        m.rename(ROOT_INO, os("file"), ROOT_INO, os("a")),
        Err(Error::IsDir)
    ));
    // Non-empty dir target.
    assert!(matches!(
        m.rename(ROOT_INO, os("a"), ROOT_INO, os("full")),
        Err(Error::NotEmpty)
    ));
    // Empty dir target is replaced.
    let rel = m.rename(ROOT_INO, os("a"), ROOT_INO, os("empty")).unwrap();
    assert!(rel.orphaned.is_empty());
    assert!(matches!(m.getattr(empty), Err(Error::NotFound)));
    assert_eq!(m.lookup(ROOT_INO, os("empty")).unwrap().ino, a);
    assert_eq!(
        m.paths(deep).unwrap(),
        vec![PathBuf::from("/empty/sub/deep")]
    );
    // Moving a subdir up out of its parent is fine.
    m.rename(a, os("sub"), ROOT_INO, os("sub")).unwrap();
    assert_eq!(m.paths(sub).unwrap(), vec![PathBuf::from("/sub")]);
}

#[test]
fn share_and_replace_blob() {
    let m = meta();
    let src = mkfile(&m, ROOT_INO, "src", Policy::Pinned);
    let dst = mkfile(&m, ROOT_INO, "dst", Policy::Tiered);
    let sb = m.blob_of(src).unwrap();
    let db = m.blob_of(dst).unwrap();
    m.record_write(sb, 1234, t(100)).unwrap();

    let rel = m.share_blob(src, dst).unwrap();
    assert_eq!(rel.orphaned, vec![db]);
    assert_eq!(m.blob_of(dst).unwrap(), sb);
    assert_eq!(m.getattr(dst).unwrap().size, 1234);
    let st = m.blob(sb).unwrap();
    assert_eq!((st.refs, st.pinned_refs), (2, 1));
    // Sharing again is a no-op.
    assert!(m.share_blob(src, dst).unwrap().orphaned.is_empty());

    // A write through either inode changes the size of both.
    m.record_write(sb, 2000, t(110)).unwrap();
    assert_eq!(m.getattr(src).unwrap().size, 2000);
    assert_eq!(m.getattr(dst).unwrap().size, 2000);

    // Copy on write: dst gets its own blob, the shared one stays.
    let fresh = BlobId(42);
    let rel = m.replace_blob(dst, fresh, 2000).unwrap();
    assert!(rel.orphaned.is_empty());
    let st = m.blob(sb).unwrap();
    assert_eq!((st.refs, st.pinned_refs), (1, 1));
    let st = m.blob(fresh).unwrap();
    assert!(st.in_l1 && st.dirty && !st.in_l2);
    assert_eq!((st.size, st.refs, st.pinned_refs), (2000, 1, 0));

    // Replacing an unshared blob orphans it.
    let rel = m.replace_blob(dst, BlobId(43), 5).unwrap();
    assert_eq!(rel.orphaned, vec![fresh]);
    assert_eq!(m.getattr(dst).unwrap().size, 5);
    assert!(matches!(m.replace_blob(dst, sb, 5), Err(Error::Exists)));

    // Share, then unlink both: only the last one orphans.
    m.share_blob(src, dst).unwrap();
    assert!(m.unlink(ROOT_INO, os("src")).unwrap().orphaned.is_empty());
    assert_eq!(m.blob(sb).unwrap().pinned_refs, 0);
    assert_eq!(m.unlink(ROOT_INO, os("dst")).unwrap().orphaned, vec![sb]);

    let d = mkdir(&m, ROOT_INO, "d");
    let f = mkfile(&m, ROOT_INO, "f", Policy::Tiered);
    assert!(matches!(m.share_blob(d, f), Err(Error::IsDir)));
    assert!(matches!(m.share_blob(f, d), Err(Error::IsDir)));
}

#[test]
fn setattr_changes_fields_and_shared_sizes() {
    let m = meta();
    let a = mkfile(&m, ROOT_INO, "a", Policy::Tiered);
    let b = mkfile(&m, ROOT_INO, "b", Policy::Tiered);
    m.share_blob(a, b).unwrap();
    let id = m.blob_of(a).unwrap();
    m.update_layers(
        id,
        LayerUpdate {
            dirty: Some(false),
            ..Default::default()
        },
    )
    .unwrap();
    let attr = m
        .setattr(
            a,
            &SetAttr {
                size: Some(77),
                perm: Some(0o600),
                uid: Some(5),
                gid: Some(6),
                atime: Some(t(10)),
                mtime: Some(t(20)),
            },
        )
        .unwrap();
    assert_eq!(attr.size, 77);
    assert_eq!(attr.perm, 0o600);
    assert_eq!((attr.uid, attr.gid), (5, 6));
    assert_eq!(attr.atime, t(10));
    assert_eq!(attr.mtime, t(20));
    assert_eq!(m.getattr(b).unwrap().size, 77);
    let st = m.blob(id).unwrap();
    assert_eq!(st.size, 77);
    assert!(st.dirty);

    // Only perm: size and times stay.
    let attr = m
        .setattr(
            a,
            &SetAttr {
                perm: Some(0o640),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(attr.size, 77);
    assert_eq!(attr.mtime, t(20));

    let d = mkdir(&m, ROOT_INO, "d");
    assert!(matches!(
        m.setattr(
            d,
            &SetAttr {
                size: Some(1),
                ..Default::default()
            }
        ),
        Err(Error::IsDir)
    ));
    assert!(matches!(
        m.setattr(999, &SetAttr::default()),
        Err(Error::NotFound)
    ));
}

/// A setattr that sets nothing (`chown(f, -1, -1)` arrives so) moves the
/// ctime and nothing else, as on Linux.
#[test]
fn an_empty_setattr_moves_the_ctime() {
    let m = meta();
    let f = mkfile(&m, ROOT_INO, "f", Policy::Tiered);
    let before = m.getattr(f).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(2));
    let attr = m.setattr(f, &SetAttr::default()).unwrap();
    assert_eq!(attr.mtime, before.mtime);
    assert!(attr.ctime > before.ctime);
    assert_eq!(m.getattr(f).unwrap().ctime, attr.ctime);
}

#[test]
fn record_write_and_l1_bytes() {
    let m = meta();
    let f = mkfile(&m, ROOT_INO, "f", Policy::Tiered);
    let g = mkfile(&m, ROOT_INO, "g", Policy::Tiered);
    let fid = m.blob_of(f).unwrap();
    let gid = m.blob_of(g).unwrap();
    m.record_write(fid, 100, t(50)).unwrap();
    m.record_write(gid, 30, t(60)).unwrap();
    let a = m.getattr(f).unwrap();
    assert_eq!(a.size, 100);
    assert_eq!(a.mtime, t(50));
    assert_eq!(m.blob(fid).unwrap().last_write, t(50));
    assert_eq!(m.l1_bytes().unwrap(), 130);
    m.update_layers(
        gid,
        LayerUpdate {
            in_l1: Some(false),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(m.l1_bytes().unwrap(), 100);
    assert!(matches!(
        m.record_write(BlobId(7), 1, t(1)),
        Err(Error::NotFound)
    ));
    assert!(matches!(
        m.update_layers(BlobId(7), LayerUpdate::default()),
        Err(Error::NotFound)
    ));
}

#[test]
fn retag_after_moving_dir_from_pinned_to_tiered() {
    let m = meta();
    let r = rules();
    let stg = mkdir(&m, ROOT_INO, "staging");
    let arch = mkdir(&m, ROOT_INO, "archive");
    let t1 = m
        .create(
            stg,
            os("t1"),
            &node(FileKind::Dir),
            r.policy_for(Path::new("/staging/t1")),
        )
        .unwrap()
        .ino;
    let f = mkfile(&m, t1, "f", Policy::Pinned);
    let sub = m
        .create(t1, os("s"), &node(FileKind::Dir), Policy::Pinned)
        .unwrap()
        .ino;
    let g = mkfile(&m, sub, "g", Policy::Pinned);
    m.retag(ROOT_INO, &r).unwrap();
    assert_eq!(m.getattr(stg).unwrap().policy, Policy::Pinned);
    assert_eq!(m.getattr(arch).unwrap().policy, Policy::Tiered);
    let fid = m.blob_of(f).unwrap();
    assert_eq!(m.blob(fid).unwrap().pinned_refs, 1);

    m.rename(stg, os("t1"), arch, os("t1")).unwrap();
    // rename does not change policies.
    assert_eq!(m.getattr(f).unwrap().policy, Policy::Pinned);
    m.retag(t1, &r).unwrap();
    for ino in [t1, f, sub, g] {
        assert_eq!(m.getattr(ino).unwrap().policy, Policy::Tiered, "ino {ino}");
    }
    assert_eq!(m.blob(fid).unwrap().pinned_refs, 0);
    assert_eq!(m.blob(m.blob_of(g).unwrap()).unwrap().pinned_refs, 0);
    // A sibling outside the moved subtree is untouched.
    assert_eq!(m.getattr(stg).unwrap().policy, Policy::Pinned);

    // And back.
    m.rename(arch, os("t1"), stg, os("t1")).unwrap();
    m.retag(t1, &r).unwrap();
    assert_eq!(m.getattr(g).unwrap().policy, Policy::Pinned);
}

#[test]
fn retag_hard_link_is_pinned_if_any_path_is() {
    let m = meta();
    let r = rules();
    let stg = mkdir(&m, ROOT_INO, "staging");
    let arch = mkdir(&m, ROOT_INO, "archive");
    let f = mkfile(&m, stg, "f", Policy::Pinned);
    m.link(f, arch, os("f")).unwrap();
    m.retag(arch, &r).unwrap();
    assert_eq!(m.getattr(f).unwrap().policy, Policy::Pinned);
    m.unlink(stg, os("f")).unwrap();
    m.retag(arch, &r).unwrap();
    assert_eq!(m.getattr(f).unwrap().policy, Policy::Tiered);
}

#[test]
fn upload_candidates_query() {
    let m = meta();
    let pinned = mkfile(&m, ROOT_INO, "p", Policy::Pinned);
    let tiered_old = mkfile(&m, ROOT_INO, "t1", Policy::Tiered);
    let tiered_new = mkfile(&m, ROOT_INO, "t2", Policy::Tiered);
    let tiered_recent = mkfile(&m, ROOT_INO, "t3", Policy::Tiered);
    let copy = mkfile(&m, ROOT_INO, "copy", Policy::Tiered);
    let pid = m.blob_of(pinned).unwrap();
    let old = m.blob_of(tiered_old).unwrap();
    let new = m.blob_of(tiered_new).unwrap();
    let recent = m.blob_of(tiered_recent).unwrap();
    m.record_write(pid, 10, t(10)).unwrap();
    m.record_write(old, 10, t(20)).unwrap();
    m.record_write(new, 10, t(30)).unwrap();
    m.record_write(recent, 10, t(1000)).unwrap();

    let ids = |v: Vec<BlobState>| v.into_iter().map(|b| b.id).collect::<Vec<_>>();
    // Pinned-only blobs are never uploaded; recent writes wait.
    assert_eq!(
        ids(m.upload_candidates(t(100), 10).unwrap()),
        vec![old, new]
    );
    assert_eq!(ids(m.upload_candidates(t(100), 1).unwrap()), vec![old]);

    // A pinned blob shared into a tiered path gets uploaded.
    m.share_blob(pinned, copy).unwrap();
    let c = m.upload_candidates(t(100), 10).unwrap();
    assert_eq!(c[0].id, pid);
    assert_eq!((c[0].refs, c[0].pinned_refs), (2, 1));
    assert_eq!(ids(c), vec![pid, old, new]);

    // Clean or L1-less blobs are skipped.
    uploaded(&m, old);
    m.update_layers(
        new,
        LayerUpdate {
            in_l1: Some(false),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(ids(m.upload_candidates(t(100), 10).unwrap()), vec![pid]);
}

#[test]
fn eviction_candidates_query() {
    let m = meta();
    let a = mkfile(&m, ROOT_INO, "a", Policy::Tiered);
    let b = mkfile(&m, ROOT_INO, "b", Policy::Tiered);
    let dirty = mkfile(&m, ROOT_INO, "dirty", Policy::Tiered);
    let pinned = mkfile(&m, ROOT_INO, "p", Policy::Pinned);
    let copy = mkfile(&m, ROOT_INO, "copy", Policy::Tiered);
    let (aid, bid, did, pid) = (
        m.blob_of(a).unwrap(),
        m.blob_of(b).unwrap(),
        m.blob_of(dirty).unwrap(),
        m.blob_of(pinned).unwrap(),
    );
    for id in [aid, bid, pid] {
        uploaded(&m, id);
    }
    m.update_layers(
        did,
        LayerUpdate {
            in_l2: Some(true),
            ..Default::default()
        },
    )
    .unwrap();
    // Shared between a pinned and a tiered inode: stays in L1.
    m.share_blob(pinned, copy).unwrap();

    {
        // Put the creation times in the past so that record_access wins.
        let c = m.conn().unwrap();
        c.execute("UPDATE blobs SET last_access = 0", []).unwrap();
    }
    m.record_access(aid, t(200)).unwrap();
    m.record_access(bid, t(100)).unwrap();
    // Buffered access time is visible through blob().
    assert_eq!(m.blob(aid).unwrap().last_access, t(200));

    let ids = |v: Vec<BlobState>| v.into_iter().map(|b| b.id).collect::<Vec<_>>();
    assert_eq!(
        ids(m.eviction_candidates(None, 10).unwrap()),
        vec![bid, aid]
    );
    assert_eq!(ids(m.eviction_candidates(None, 1).unwrap()), vec![bid]);

    m.record_access(bid, t(300)).unwrap();
    assert_eq!(
        ids(m.eviction_candidates(None, 10).unwrap()),
        vec![aid, bid]
    );
    // An older access does not move last_access back.
    m.record_access(bid, t(50)).unwrap();
    assert_eq!(
        ids(m.eviction_candidates(None, 10).unwrap()),
        vec![aid, bid]
    );

    // Once the pinned original is gone, the shared blob can be evicted.
    m.unlink(ROOT_INO, os("p")).unwrap();
    assert_eq!(
        ids(m.eviction_candidates(None, 10).unwrap()),
        vec![pid, aid, bid]
    );
    // A page after a candidate starts with the next one.
    let all = m.eviction_candidates(None, 10).unwrap();
    let after = |i: usize| Some((all[i].last_access, all[i].id));
    assert_eq!(ids(m.eviction_candidates(after(0), 1).unwrap()), vec![aid]);
    assert_eq!(ids(m.eviction_candidates(after(1), 10).unwrap()), vec![bid]);
    assert!(m.eviction_candidates(after(2), 10).unwrap().is_empty());
    {
        // The same access time: the id orders them.
        let c = m.conn().unwrap();
        c.execute("UPDATE blobs SET last_access = 0", []).unwrap();
    }
    let mut sorted = vec![pid, aid, bid];
    sorted.sort();
    let all = m.eviction_candidates(None, 10).unwrap();
    assert_eq!(ids(all.clone()), sorted);
    let after = |i: usize| Some((all[i].last_access, all[i].id));
    assert_eq!(
        ids(m.eviction_candidates(after(0), 10).unwrap()),
        sorted[1..]
    );
    assert_eq!(
        ids(m.eviction_candidates(after(1), 1).unwrap()),
        sorted[2..]
    );
    m.record_access(aid, t(200)).unwrap();
    m.record_access(bid, t(300)).unwrap();
    m.record_access(pid, t(10)).unwrap();

    // Evicted blobs are no longer candidates.
    m.update_layers(
        aid,
        LayerUpdate {
            in_l1: Some(false),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(
        ids(m.eviction_candidates(None, 10).unwrap()),
        vec![pid, bid]
    );

    // A blob with punched chunks and the rest in L1 is evicted whole.
    m.record_write(aid, 2 * MB4 + 1, t(1)).unwrap();
    uploaded(&m, aid);
    let mut map = m.chunks(aid).unwrap();
    map.l1.set(0, false);
    m.write_chunks(aid, &map, None).unwrap();
    assert!(!m.blob(aid).unwrap().in_l1);
    assert_eq!(
        ids(m.eviction_candidates(None, 10).unwrap()),
        vec![pid, aid, bid]
    );
    // Not while a chunk is dirty.
    map.dirty.set(2, true);
    m.write_chunks(aid, &map, None).unwrap();
    assert_eq!(
        ids(m.eviction_candidates(None, 10).unwrap()),
        vec![pid, bid]
    );
    // The query uses the partial index.
    let c = m.conn().unwrap();
    // Pages after a cursor seek in it, the first one too.
    for (at, id) in [(i64::MIN, Vec::new()), (5, vec![7u8; 16])] {
        let mut stmt = c
            .prepare(&format!(
                "EXPLAIN QUERY PLAN SELECT b.id FROM blobs b {EVICTION_WHERE} LIMIT ?1"
            ))
            .unwrap();
        let plan: Vec<String> = stmt
            .query_map(rusqlite::params![10i64, at, id], |r| r.get(3))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        let blobs = plan
            .iter()
            .find(|l| l.contains("blobs_evict"))
            .unwrap_or_else(|| panic!("{plan:?}"));
        assert!(blobs.starts_with("SEARCH"), "{plan:?}");
    }
}

#[test]
fn concurrent_creates() {
    let m = Arc::new(meta());
    let handles: Vec<_> = (0..8)
        .map(|i| {
            let m = Arc::clone(&m);
            std::thread::spawn(move || {
                let d = mkdir(&m, ROOT_INO, &format!("d{i}"));
                for j in 0..20 {
                    let f = mkfile(&m, d, &format!("f{j}"), Policy::Tiered);
                    let id = m.blob_of(f).unwrap();
                    m.record_write(id, j, SystemTime::now()).unwrap();
                    m.record_access(id, SystemTime::now()).unwrap();
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(m.readdir(ROOT_INO, 0).unwrap().len(), 8);
    assert_eq!(m.getattr(ROOT_INO).unwrap().nlink, 10);
    let total: u64 = (0..20).sum::<u64>() * 8;
    assert_eq!(m.l1_bytes().unwrap(), total);
    m.flush().unwrap();
}

/// Reads last_access straight from the table, bypassing the buffer.
fn stored_access(m: &SqliteMeta, id: BlobId) -> i64 {
    let c = m.conn().unwrap();
    c.query_row(
        "SELECT last_access FROM blobs WHERE id = ?1",
        [&id_bytes(id)[..]],
        |r| r.get(0),
    )
    .unwrap()
}

#[test]
fn record_access_flushes_after_interval() {
    let m = meta();
    let f = mkfile(&m, ROOT_INO, "f", Policy::Tiered);
    let id = m.blob_of(f).unwrap();
    let later = SystemTime::now() + Duration::from_secs(3600);
    let before = stored_access(&m, id);

    // Within the interval the time stays in memory.
    m.record_access(id, later).unwrap();
    assert_eq!(stored_access(&m, id), before);
    assert_eq!(m.blob(id).unwrap().last_access, later);

    // Pretend the last flush was longer ago than the interval.
    let past = Instant::now()
        .checked_sub(ACCESS_FLUSH_INTERVAL + Duration::from_secs(1))
        .unwrap();
    m.access_log().unwrap().last_flush = past;
    let latest = later + Duration::from_secs(1);
    m.record_access(id, latest).unwrap();
    assert_eq!(stored_access(&m, id), to_ns(latest));
    let log = m.access_log().unwrap();
    assert!(log.pending.is_empty());
    assert!(log.last_flush > past);
}

#[test]
fn reservations_are_set_listed_and_dropped_with_the_blob() {
    let m = meta();
    let a = mkfile(&m, ROOT_INO, "a", Policy::Pinned);
    let b = mkfile(&m, ROOT_INO, "b", Policy::Tiered);
    let (ia, ib) = (m.blob_of(a).unwrap(), m.blob_of(b).unwrap());
    assert!(m.reservations().unwrap().is_empty());
    m.set_reservation(ia, 1000).unwrap();
    m.set_reservation(ib, 5).unwrap();
    let mut want = vec![(ia, 1000), (ib, 5)];
    want.sort();
    assert_eq!(m.reservations().unwrap(), want);
    // 0 clears.
    m.set_reservation(ib, 0).unwrap();
    assert_eq!(m.reservations().unwrap(), vec![(ia, 1000)]);
    // The reservation goes away with the blob.
    let rel = m.unlink(ROOT_INO, os("a")).unwrap();
    assert_eq!(rel.orphaned, vec![ia]);
    assert!(m.reservations().unwrap().is_empty());
    assert!(matches!(m.set_reservation(ia, 1), Err(Error::NotFound)));
    assert!(!m.set_reservation_if(ia, 0, 1).unwrap());
}

#[test]
fn read_only_open_reads_and_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("meta.sqlite");
    assert!(SqliteMeta::open_read_only(&path).is_err());
    assert!(!path.exists(), "read-only open must not create the db");
    {
        let m = SqliteMeta::open(&path, Policy::Tiered).unwrap();
        mkfile(&m, ROOT_INO, "f", Policy::Tiered);
    }
    let before = std::fs::read(&path).unwrap();
    let ro = SqliteMeta::open_read_only(&path).unwrap();
    assert_eq!(ro.lookup(ROOT_INO, os("f")).unwrap().kind, FileKind::File);
    assert!(ro
        .create(ROOT_INO, os("g"), &node(FileKind::File), Policy::Tiered)
        .is_err());
    drop(ro);
    assert_eq!(std::fs::read(&path).unwrap(), before);
}

#[test]
fn set_reservation_if_is_compare_and_set() {
    let m = meta();
    let f = mkfile(&m, ROOT_INO, "f", Policy::Pinned);
    let id = m.blob_of(f).unwrap();
    m.set_reservation(id, 100).unwrap();
    assert!(!m.set_reservation_if(id, 50, 0).unwrap());
    assert_eq!(m.reservations().unwrap(), vec![(id, 100)]);
    assert_eq!(m.reservation(id).unwrap(), 100);
    assert!(m.set_reservation_if(id, 100, 40).unwrap());
    assert_eq!(m.reservation(id).unwrap(), 40);
    assert!(matches!(m.reservation(BlobId(12345)), Err(Error::NotFound)));
    assert_eq!(m.reservations().unwrap(), vec![(id, 40)]);
    assert!(m.set_reservation_if(id, 40, 0).unwrap());
    assert!(m.reservations().unwrap().is_empty());
}

#[test]
fn blob_paths_lists_every_name_of_every_sharing_inode() {
    let m = meta();
    let d = mkdir(&m, ROOT_INO, "d");
    let a = mkfile(&m, d, "a", Policy::Tiered);
    let b = mkfile(&m, ROOT_INO, "b", Policy::Tiered);
    m.link(a, ROOT_INO, os("a2")).unwrap();
    let id = m.blob_of(a).unwrap();
    assert_eq!(
        m.blob_paths(id).unwrap(),
        vec![PathBuf::from("/a2"), PathBuf::from("/d/a")]
    );
    m.share_blob(a, b).unwrap();
    let mut paths = m.blob_paths(id).unwrap();
    paths.sort();
    assert_eq!(
        paths,
        vec![
            PathBuf::from("/a2"),
            PathBuf::from("/b"),
            PathBuf::from("/d/a")
        ]
    );
    assert!(m.blob_paths(BlobId(12345)).unwrap().is_empty());
}

// ---------------------------------------------------------------------------
// Chunk state (schema version 2)
// ---------------------------------------------------------------------------

const MB4: u64 = tierfs_core::CHUNK_SIZE;

/// Rules with an `upload_early` prefix.
struct EarlyRules;

impl PolicyResolver for EarlyRules {
    fn policy_for(&self, path: &Path) -> Policy {
        if path.starts_with("/in") || path.starts_with("/hold") {
            Policy::Pinned
        } else {
            Policy::Tiered
        }
    }
    fn upload_early_for(&self, path: &Path) -> bool {
        path.starts_with("/in")
    }
}

/// `retag_changed` returns the blob of every file whose policy or early
/// flag changed, once, and nothing when nothing changed.
#[test]
fn retag_changed_returns_each_changed_blob_once() {
    let m = meta();
    let r = EarlyRules;
    let inbox = mkdir(&m, ROOT_INO, "in");
    let hold = mkdir(&m, ROOT_INO, "hold");
    let out = mkdir(&m, ROOT_INO, "out");
    let d = mkdir(&m, hold, "d");
    let a = mkfile(&m, d, "a", Policy::Pinned);
    let b = mkfile(&m, d, "b", Policy::Pinned);
    // c shares the blob of a: the blob is reported once.
    let c = mkfile(&m, d, "c", Policy::Pinned);
    m.share_blob(a, c).unwrap();
    let f = mkfile(&m, hold, "f", Policy::Pinned);
    m.retag(ROOT_INO, &r).unwrap();
    // Nothing changed since.
    assert!(m.retag_changed(ROOT_INO, &r).unwrap().is_empty());

    // A directory moves from a pinned to a tiered path.
    m.rename(hold, os("d"), out, os("d")).unwrap();
    let mut got = m.retag_changed(d, &r).unwrap();
    got.sort();
    let mut want = vec![m.blob_of(a).unwrap(), m.blob_of(b).unwrap()];
    want.sort();
    assert_eq!(got, want);
    assert!(m.retag_changed(d, &r).unwrap().is_empty());

    // Pinned to pinned with upload_early: only the early flag changes.
    m.rename(hold, os("f"), inbox, os("f")).unwrap();
    assert_eq!(m.retag_changed(f, &r).unwrap(), vec![m.blob_of(f).unwrap()]);
    assert_eq!(m.getattr(f).unwrap().policy, Policy::Pinned);
    assert!(m.punch_allowed(m.blob_of(f).unwrap()).unwrap());
}

#[test]
fn new_blob_has_one_dirty_chunk_in_l1() {
    let m = meta();
    let f = mkfile(&m, ROOT_INO, "f", Policy::Tiered);
    let id = m.blob_of(f).unwrap();
    let map = m.chunks(id).unwrap();
    assert_eq!(map.count(), 1);
    assert_eq!(map.geometry, Geometry::DEFAULT);
    assert!(map.l1.all() && map.dirty.all() && !map.l2.any());
    assert!(matches!(m.chunks(BlobId(7)), Err(Error::NotFound)));
}

#[test]
fn write_chunks_stores_bits_and_derives_flags() {
    let m = meta();
    let f = mkfile(&m, ROOT_INO, "f", Policy::Tiered);
    let id = m.blob_of(f).unwrap();
    m.record_write(id, 3 * MB4 + 1, t(5)).unwrap();
    let mut map = m.chunks(id).unwrap();
    assert_eq!(map.count(), 4);
    assert!(map.dirty.all());
    // Chunks 0 and 1 uploaded, chunk 0 punched.
    for i in 0..2 {
        map.l2.set(i, true);
        map.dirty.set(i, false);
    }
    map.l1.set(0, false);
    m.write_chunks(id, &map, None).unwrap();
    assert_eq!(m.chunks(id).unwrap(), map);
    let st = m.blob(id).unwrap();
    assert!(!st.in_l1 && !st.in_l2 && st.dirty);
    assert_eq!(st.last_write, t(5));
    assert_eq!(
        m.l1_bytes().unwrap(),
        2 * MB4 + 1,
        "partial blobs count without their punched chunks"
    );

    // All uploaded: clean and in L2, but not in L1.
    for i in 0..4 {
        map.l2.set(i, true);
        map.dirty.set(i, false);
    }
    map.resize(3 * MB4 + 10);
    map.dirty.set(3, false);
    m.write_chunks(id, &map, Some(t(9))).unwrap();
    let st = m.blob(id).unwrap();
    assert!(!st.in_l1 && st.in_l2 && !st.dirty);
    assert_eq!(st.size, 3 * MB4 + 10);
    assert_eq!(st.last_write, t(9));
    assert_eq!(m.getattr(f).unwrap().size, 3 * MB4 + 10);
    assert_eq!(m.getattr(f).unwrap().mtime, t(9));

    // A map that does not fit its size is refused.
    let mut bad = map.clone();
    bad.size = 9 * MB4;
    assert!(matches!(
        m.write_chunks(id, &bad, None),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        m.write_chunks(BlobId(7), &map, None),
        Err(Error::NotFound)
    ));
}

#[test]
fn whole_blob_updates_set_every_chunk() {
    let m = meta();
    let f = mkfile(&m, ROOT_INO, "f", Policy::Tiered);
    let id = m.blob_of(f).unwrap();
    m.record_write(id, 2 * MB4 + 1, t(5)).unwrap();
    uploaded(&m, id);
    let map = m.chunks(id).unwrap();
    assert!(map.l2.all() && !map.dirty.any() && map.l1.all());
    m.update_layers(
        id,
        LayerUpdate {
            in_l1: Some(false),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(!m.chunks(id).unwrap().l1.any());
    m.update_layers(
        id,
        LayerUpdate {
            in_l1: Some(true),
            ..Default::default()
        },
    )
    .unwrap();
    // A write of the whole blob marks every chunk in L1 dirty; growth adds
    // dirty chunks.
    m.record_write(id, 3 * MB4 + 1, t(6)).unwrap();
    let map = m.chunks(id).unwrap();
    assert_eq!(map.count(), 4);
    assert!(map.dirty.all());
    assert!(map.l2.get(2) && !map.l2.get(3));
    // A truncation through setattr marks only the chunk at the new end.
    uploaded(&m, id);
    m.setattr(
        f,
        &SetAttr {
            size: Some(MB4 + 5),
            ..Default::default()
        },
    )
    .unwrap();
    let map = m.chunks(id).unwrap();
    assert_eq!(map.count(), 2);
    assert!(!map.dirty.get(0) && map.dirty.get(1));
}

#[test]
fn early_candidates_come_in_batches_after_a_cursor() {
    let m = meta();
    let inbox = mkdir(&m, ROOT_INO, "in");
    let mut want = Vec::new();
    for k in 0..5u64 {
        let f = mkfile(&m, inbox, &format!("f{k}"), Policy::Pinned);
        m.retag(f, &EarlyRules).unwrap();
        let id = m.blob_of(f).unwrap();
        // Two blobs share each write time: the id decides between them.
        m.record_write(id, 10, t(100 + k / 2)).unwrap();
        want.push((t(100 + k / 2), id));
    }
    want.sort();
    let mut got = Vec::new();
    let mut after = None;
    loop {
        let batch = m.early_upload_candidates(after, 2).unwrap();
        let Some(last) = batch.last() else { break };
        after = Some((last.last_write, last.id));
        got.extend(batch.iter().map(|b| (b.last_write, b.id)));
    }
    assert_eq!(got, want);
    let ids = |v: Vec<BlobState>| v.into_iter().map(|b| b.id).collect::<Vec<_>>();
    assert_eq!(
        ids(m.early_upload_candidates(Some(want[1]), 10).unwrap()),
        want[2..].iter().map(|w| w.1).collect::<Vec<_>>()
    );
}

#[test]
fn early_flag_and_candidates() {
    let m = meta();
    let r = EarlyRules;
    let inbox = mkdir(&m, ROOT_INO, "in");
    let hold = mkdir(&m, ROOT_INO, "hold");
    let arch = mkdir(&m, ROOT_INO, "arch");
    let a = mkfile(&m, inbox, "a", Policy::Pinned);
    let h = mkfile(&m, hold, "h", Policy::Pinned);
    let t1 = mkfile(&m, arch, "t", Policy::Tiered);
    m.retag(ROOT_INO, &r).unwrap();
    let (aid, hid, tid) = (
        m.blob_of(a).unwrap(),
        m.blob_of(h).unwrap(),
        m.blob_of(t1).unwrap(),
    );
    let ids = |v: Vec<BlobState>| v.into_iter().map(|b| b.id).collect::<Vec<_>>();
    // Only the blob of the early path; pinned or not.
    assert_eq!(ids(m.early_upload_candidates(None, 10).unwrap()), vec![aid]);

    // Make chunk 0 of each blob punchable: two chunks, chunk 0 clean in L2.
    for id in [aid, hid, tid] {
        m.record_write(id, MB4 + 1, t(1)).unwrap();
        let mut map = m.chunks(id).unwrap();
        map.l2.set(0, true);
        map.dirty.set(0, false);
        m.write_chunks(id, &map, None).unwrap();
    }
    {
        let c = m.conn().unwrap();
        c.execute("UPDATE blobs SET last_access = 0", []).unwrap();
    }
    m.record_access(tid, t(100)).unwrap();
    m.record_access(aid, t(200)).unwrap();
    let p = m.punch_candidates(10).unwrap();
    // Only the blob of the early file: the pinned blob without the early
    // option stays whole, and so does the plain tiered one.
    assert_eq!(
        p.iter().map(|(b, n)| (b.id, *n)).collect::<Vec<_>>(),
        vec![(aid, MB4)]
    );
    assert!(m.punch_allowed(aid).unwrap());
    assert!(!m.punch_allowed(hid).unwrap());
    assert!(!m.punch_allowed(tid).unwrap());
    assert!(matches!(m.punch_allowed(BlobId(7)), Err(Error::NotFound)));

    // Moving the early file under a plain pinned path ends both.
    m.rename(inbox, os("a"), hold, os("a")).unwrap();
    m.retag(a, &r).unwrap();
    assert!(m.early_upload_candidates(None, 10).unwrap().is_empty());
    assert!(m.punch_candidates(10).unwrap().is_empty());
    assert!(!m.punch_allowed(aid).unwrap());
    // A hard link into the early path does not bring it back: the plain
    // pinned path keeps the file whole.
    m.link(a, inbox, os("a2")).unwrap();
    m.retag(a, &r).unwrap();
    assert!(m.early_upload_candidates(None, 10).unwrap().is_empty());
    assert!(m.punch_candidates(10).unwrap().is_empty());
    assert!(!m.punch_allowed(aid).unwrap());
    // Without the plain pinned path it is early again.
    m.unlink(hold, os("a")).unwrap();
    m.retag(a, &r).unwrap();
    assert_eq!(ids(m.early_upload_candidates(None, 10).unwrap()), vec![aid]);
    assert!(m.punch_allowed(aid).unwrap());
}

/// Schema of version 1, before the chunk state.
const SCHEMA_V1: &str = "
CREATE TABLE blobs (
    id          BLOB PRIMARY KEY NOT NULL CHECK (length(id) = 16),
    size        INTEGER NOT NULL,
    in_l1       INTEGER NOT NULL,
    in_l2       INTEGER NOT NULL,
    dirty       INTEGER NOT NULL,
    last_access INTEGER NOT NULL,
    last_write  INTEGER NOT NULL,
    reserved    INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID;
CREATE TABLE inodes (
    ino    INTEGER PRIMARY KEY AUTOINCREMENT,
    kind   INTEGER NOT NULL,
    perm   INTEGER NOT NULL,
    uid    INTEGER NOT NULL,
    gid    INTEGER NOT NULL,
    size   INTEGER NOT NULL,
    atime  INTEGER NOT NULL,
    mtime  INTEGER NOT NULL,
    ctime  INTEGER NOT NULL,
    policy INTEGER NOT NULL,
    blob   BLOB REFERENCES blobs(id),
    target BLOB
);
CREATE INDEX inodes_blob ON inodes(blob, policy) WHERE blob IS NOT NULL;
CREATE TABLE dentries (
    parent INTEGER NOT NULL REFERENCES inodes(ino),
    name   BLOB NOT NULL,
    ino    INTEGER NOT NULL REFERENCES inodes(ino),
    PRIMARY KEY (parent, name)
) WITHOUT ROWID;
CREATE INDEX dentries_ino ON dentries(ino);
CREATE INDEX blobs_upload ON blobs(last_write) WHERE dirty = 1 AND in_l1 = 1;
CREATE INDEX blobs_evict ON blobs(last_access) WHERE in_l1 = 1 AND in_l2 = 1 AND dirty = 0;
CREATE INDEX blobs_l1 ON blobs(size) WHERE in_l1 = 1;
CREATE INDEX blobs_reserved ON blobs(reserved) WHERE reserved > 0;
";

#[test]
fn migrates_a_version_1_database() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("old.sqlite");
    // (name, size, in_l1, in_l2, dirty)
    let files: [(&str, u64, bool, bool, bool); 4] = [
        ("dirty", 2 * MB4 + 1, true, false, true),
        ("clean", 3 * MB4, true, true, false),
        ("evicted", MB4 + 1, false, true, false),
        ("stale", 10, true, true, true),
    ];
    {
        let c = Connection::open(&path).unwrap();
        c.execute_batch(SCHEMA_V1).unwrap();
        c.execute(
            "INSERT INTO inodes (ino, kind, perm, uid, gid, size, atime, mtime, ctime, policy)
             VALUES (1, 1, 493, 0, 0, 0, 0, 0, 0, 1)",
            [],
        )
        .unwrap();
        for (i, (name, size, l1, l2, dirty)) in files.iter().enumerate() {
            let id = id_bytes(BlobId(100 + i as u128));
            c.execute(
                "INSERT INTO blobs (id, size, in_l1, in_l2, dirty, last_access, last_write)
                 VALUES (?1, ?2, ?3, ?4, ?5, 0, 0)",
                params![&id[..], *size as i64, l1, l2, dirty],
            )
            .unwrap();
            c.execute(
                "INSERT INTO inodes (kind, perm, uid, gid, size, atime, mtime, ctime, policy, blob)
                 VALUES (0, 420, 0, 0, ?1, 0, 0, 0, 1, ?2)",
                params![*size as i64, &id[..]],
            )
            .unwrap();
            let ino = c.last_insert_rowid();
            c.execute(
                "INSERT INTO dentries (parent, name, ino) VALUES (1, ?1, ?2)",
                params![name.as_bytes(), ino],
            )
            .unwrap();
        }
        c.execute_batch("PRAGMA user_version = 1").unwrap();
    }
    // fsck reads a version 1 database without changing it; its chunk
    // bits follow the flags.
    {
        let ro = SqliteMeta::open_read_only(&path).unwrap();
        let map = ro.chunks(BlobId(100)).unwrap();
        assert_eq!(
            map,
            ChunkMap::uniform(2 * MB4 + 1, Geometry::DEFAULT, true, false, true)
        );
        assert!(matches!(ro.chunks(BlobId(7)), Err(Error::NotFound)));
    }

    let m = SqliteMeta::open(&path, Policy::Tiered).unwrap();
    {
        let c = m.conn().unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, SCHEMA_VERSION);
    }
    // The migration left a copy of the version 1 database behind, and no
    // copy of a version 2 one: it went through version 2 in one step.
    assert!(!backup_path(&path, 2).exists());
    {
        let bak = v1_backup_path(&path);
        assert_eq!(bak, dir.path().join("old.sqlite.v1.bak"));
        let ro = SqliteMeta::open_read_only(&bak).unwrap();
        assert_eq!(ro.version, 1);
        assert_eq!(ro.blob(BlobId(101)).unwrap().size, 3 * MB4);
        assert_eq!(ro.lookup(ROOT_INO, os("dirty")).unwrap().size, 2 * MB4 + 1);
        let c = ro.conn().unwrap();
        let has_chunks: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('blobs') WHERE name = 'chunk_l1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(has_chunks, 0, "the copy has the schema of version 1");
    }
    for (i, (name, size, l1, l2, dirty)) in files.iter().enumerate() {
        let id = BlobId(100 + i as u128);
        let st = m.blob(id).unwrap();
        assert_eq!(
            (st.size, st.in_l1, st.in_l2, st.dirty),
            (*size, *l1, *l2, *dirty),
            "{name}"
        );
        let map = m.chunks(id).unwrap();
        assert_eq!(map.count(), Geometry::DEFAULT.count(*size), "{name}");
        assert_eq!(map.l1.all(), *l1, "{name}");
        assert_eq!(map.l1.any(), *l1, "{name}");
        assert_eq!(map.l2.all(), *l2, "{name}");
        assert_eq!(map.dirty.all(), *dirty, "{name}");
        assert_eq!(m.lookup(ROOT_INO, os(name)).unwrap().size, *size);
    }
    // The queries of version 2 work on the migrated rows.
    let ids = |v: Vec<BlobState>| v.into_iter().map(|b| b.id).collect::<Vec<_>>();
    let all = SystemTime::now() + Duration::from_secs(3600);
    assert_eq!(
        ids(m.upload_candidates(all, 10).unwrap()),
        vec![BlobId(100), BlobId(103)]
    );
    assert_eq!(
        ids(m.eviction_candidates(None, 10).unwrap()),
        vec![BlobId(101)]
    );
    {
        // The eviction index of version 1 was replaced.
        let c = m.conn().unwrap();
        let sql: String = c
            .query_row(
                "SELECT sql FROM sqlite_master WHERE name = 'blobs_evict'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(sql.contains("l1_part"), "{sql}");
    }
    // The blobs in L2 have unchecked chunks (nothing says which slots of
    // them hold data), the others none, and no slot has a data bit.
    for (i, (name, _, _, l2, _)) in files.iter().enumerate() {
        let map = m.chunks(BlobId(100 + i as u128)).unwrap();
        assert_eq!(map.unchecked.all(), *l2, "{name}");
        assert_eq!(map.unchecked.any(), *l2, "{name}");
        assert!(!map.data.any(), "{name}");
    }
    {
        // Version 3 tables exist, the digests of version 2 are gone.
        let c = m.conn().unwrap();
        let n: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE name IN ('chunk_slots', 'geometry_hints')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(n, 2);
        let n: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE name = 'chunk_hashes'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(n, 0);
    }
    // A tiered clean blob with three chunks has chunks 0 and 1 punchable,
    // but only files under an `upload_early` rule lose chunks.
    assert!(m.punch_candidates(10).unwrap().is_empty());
    {
        let c = m.conn().unwrap();
        c.execute(
            "UPDATE inodes SET early = 1 WHERE blob = ?1",
            [&id_bytes(BlobId(101))[..]],
        )
        .unwrap();
    }
    assert_eq!(
        m.punch_candidates(10)
            .unwrap()
            .into_iter()
            .map(|(b, n)| (b.id, n))
            .collect::<Vec<_>>(),
        vec![(BlobId(101), 2 * MB4)]
    );
    // A new file in the migrated database works as usual.
    let f = mkfile(&m, ROOT_INO, "new", Policy::Tiered);
    assert!(m.chunks(m.blob_of(f).unwrap()).unwrap().dirty.all());
    drop(m);
    // Reopening does not migrate again.
    let m = SqliteMeta::open(&path, Policy::Tiered).unwrap();
    assert!(m.blob(BlobId(100)).unwrap().dirty);
}

/// Writes a version 2 database at `path` with three files: a dirty blob
/// in L1 only, a clean blob in both layers with a digest, and a blob in L2
/// only. Returns their ids.
fn v2_db(path: &Path) -> [BlobId; 3] {
    let c = Connection::open(path).unwrap();
    c.execute_batch(SCHEMA_V1).unwrap();
    c.execute_batch(MIGRATE_V1).unwrap();
    c.execute_batch(SCHEMA_V2_INDEXES).unwrap();
    c.execute(
        "INSERT INTO inodes (ino, kind, perm, uid, gid, size, atime, mtime, ctime, policy)
         VALUES (1, 1, 493, 0, 0, 0, 0, 0, 0, 1)",
        [],
    )
    .unwrap();
    let ids = [BlobId(200), BlobId(201), BlobId(202)];
    // (size, l1, l2, dirty) of each blob; two chunks each.
    let rows = [
        (2 * MB4, 3u8, 0u8, 3u8),
        (2 * MB4, 3, 3, 0),
        (MB4 + 1, 0, 3, 0),
    ];
    for (i, (size, l1, l2, dirty)) in rows.iter().enumerate() {
        let id = id_bytes(ids[i]);
        let flag = |b: u8| b == 3;
        c.execute(
            "INSERT INTO blobs (id, size, in_l1, in_l2, dirty, last_access, last_write,
                                chunk_l1, chunk_l2, chunk_dirty)
             VALUES (?1, ?2, ?3, ?4, ?5, 0, 0, ?6, ?7, ?8)",
            params![
                &id[..],
                *size as i64,
                flag(*l1),
                flag(*l2),
                flag(*dirty),
                vec![*l1],
                vec![*l2],
                vec![*dirty]
            ],
        )
        .unwrap();
        c.execute(
            "INSERT INTO inodes (kind, perm, uid, gid, size, atime, mtime, ctime, policy, blob)
             VALUES (0, 420, 0, 0, ?1, 0, 0, 0, 1, ?2)",
            params![*size as i64, &id[..]],
        )
        .unwrap();
        let ino = c.last_insert_rowid();
        c.execute(
            "INSERT INTO dentries (parent, name, ino) VALUES (1, ?1, ?2)",
            params![format!("f{i}").as_bytes(), ino],
        )
        .unwrap();
    }
    c.execute(
        "INSERT INTO chunk_hashes (blob, idx, hash) VALUES (?1, 0, ?2)",
        params![&id_bytes(ids[1])[..], &[7u8; 16][..]],
    )
    .unwrap();
    c.execute_batch("PRAGMA user_version = 2").unwrap();
    ids
}

#[test]
fn migrates_a_version_2_database() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v2.sqlite");
    let ids = v2_db(&path);
    // fsck reads a version 2 database without changing it: chunks in L2
    // count as unchecked.
    let before: Vec<ChunkMap> = {
        let ro = SqliteMeta::open_read_only(&path).unwrap();
        assert_eq!(ro.version, 2);
        ids.iter().map(|id| ro.chunks(*id).unwrap()).collect()
    };
    let m = SqliteMeta::open(&path, Policy::Tiered).unwrap();
    assert_eq!(m.version, SCHEMA_VERSION);
    for (id, then) in ids.iter().zip(&before) {
        let map = m.chunks(*id).unwrap();
        assert_eq!(&map, then, "{id:?}");
        assert_eq!(map.unchecked, map.l2, "{id:?}");
        assert!(!map.data.any());
    }
    {
        let c = m.conn().unwrap();
        let n: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE name = 'chunk_hashes'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(n, 0, "the digests are gone");
    }
    // The copy of version 2 is next to it, and reads as before.
    let bak = backup_path(&path, 2);
    assert_eq!(bak, dir.path().join("v2.sqlite.v2.bak"));
    let ro = SqliteMeta::open_read_only(&bak).unwrap();
    assert_eq!(ro.version, 2);
    for (id, then) in ids.iter().zip(&before) {
        assert_eq!(&ro.chunks(*id).unwrap(), then);
    }
    // A chunk uploaded since gets slot bits and is checked.
    let mut map = m.chunks(ids[0]).unwrap();
    map.dirty.set(0, false);
    map.l2.set(0, true);
    map.data.set(3, true);
    m.write_chunks_slots(ids[0], &map, &[0]).unwrap();
    assert_eq!(m.chunks(ids[0]).unwrap(), map);
    drop(m);
    // Reopening does not migrate again, and keeps the copy.
    let m = SqliteMeta::open(&path, Policy::Tiered).unwrap();
    assert!(m.chunks(ids[0]).unwrap().data.get(3));
    assert_eq!(SqliteMeta::open_read_only(&bak).unwrap().version, 2);
}

#[test]
fn touch_write_sets_only_the_times() {
    let m = meta();
    let f = mkfile(&m, ROOT_INO, "f", Policy::Tiered);
    let id = m.blob_of(f).unwrap();
    m.record_write(id, 10, t(5)).unwrap();
    uploaded(&m, id);
    let map = m.chunks(id).unwrap();
    m.touch_write(id, t(9)).unwrap();
    assert_eq!(m.chunks(id).unwrap(), map);
    let st = m.blob(id).unwrap();
    assert_eq!((st.size, st.dirty, st.last_write), (10, false, t(9)));
    assert_eq!(m.getattr(f).unwrap().mtime, t(9));
    assert!(matches!(
        m.touch_write(BlobId(7), t(1)),
        Err(Error::NotFound)
    ));
}

#[test]
fn sizes_beyond_the_largest_file_size_are_refused() {
    let m = meta();
    let f = mkfile(&m, ROOT_INO, "f", Policy::Tiered);
    let id = m.blob_of(f).unwrap();
    let huge = SetAttr {
        size: Some(MAX_FILE_SIZE + 1),
        ..Default::default()
    };
    assert!(matches!(m.setattr(f, &huge), Err(Error::FileTooBig)));
    assert!(matches!(
        m.record_write(id, u64::MAX / 2, t(1)),
        Err(Error::FileTooBig)
    ));
    assert_eq!(m.blob(id).unwrap().size, 0);
    // The largest size itself is fine.
    m.record_write(id, MAX_FILE_SIZE, t(2)).unwrap();
    assert_eq!(m.chunks(id).unwrap().count(), MAX_FILE_SIZE / MB4);
}

#[test]
fn write_chunks_checks_the_length_of_every_bitmap() {
    let m = meta();
    let f = mkfile(&m, ROOT_INO, "f", Policy::Tiered);
    let id = m.blob_of(f).unwrap();
    m.record_write(id, 2 * MB4, t(1)).unwrap();
    let good = m.chunks(id).unwrap();
    for which in 0..3 {
        let mut bad = good.clone();
        let b = match which {
            0 => &mut bad.l1,
            1 => &mut bad.l2,
            _ => &mut bad.dirty,
        };
        b.resize(1, false);
        assert!(
            matches!(m.write_chunks(id, &bad, None), Err(Error::Invalid(_))),
            "bitmap {which}"
        );
    }
    assert_eq!(m.chunks(id).unwrap(), good);
}

/// The `data` rows of blob `id`: (chunk, value as stored).
fn slot_rows(m: &SqliteMeta, id: BlobId) -> Vec<(i64, rusqlite::types::Value)> {
    let c = m.conn().unwrap();
    let mut st = c
        .prepare("SELECT idx, data_mask FROM chunk_slots WHERE blob = ?1 ORDER BY idx")
        .unwrap();
    st.query_map([&id_bytes(id)[..]], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
}

#[test]
fn slot_bits_are_stored_with_a_sync_and_go_with_the_chunks() {
    use rusqlite::types::Value;
    let m = meta();
    let f = mkfile(&m, ROOT_INO, "f", Policy::Tiered);
    let id = m.blob_of(f).unwrap();
    m.record_write(id, 3 * MB4, t(1)).unwrap();
    let mut map = m.chunks(id).unwrap();
    assert!(!map.data.any() && !map.unchecked.any());
    assert_eq!(map.data.len(), 3 * 64);
    // Chunk 2 becomes clean with slots 0 and 63 of it.
    map.l2.set(2, true);
    map.dirty.set(2, false);
    map.data.set(128, true);
    map.data.set(191, true);
    // `write_chunks` does not store slot bits.
    m.write_chunks(id, &map, None).unwrap();
    assert!(!m.chunks(id).unwrap().data.any());
    m.write_chunks_slots(id, &map, &[2]).unwrap();
    assert_eq!(m.chunks(id).unwrap(), map);
    assert_eq!(slot_rows(&m, id), vec![(2, Value::Integer(1 | (1 << 63)))]);
    // A chunk without data bits has no row.
    m.write_chunks_slots(id, &map, &[0, 1]).unwrap();
    assert_eq!(slot_rows(&m, id).len(), 1);
    map.data.set(5, true);
    m.write_chunks_slots(id, &map, &[0]).unwrap();
    assert_eq!(slot_rows(&m, id).len(), 2);
    map.data.set(5, false);
    m.write_chunks_slots(id, &map, &[0]).unwrap();
    assert_eq!(slot_rows(&m, id).len(), 1);
    assert!(matches!(
        m.write_chunks_slots(id, &map, &[3]),
        Err(Error::Invalid(_))
    ));
    // A shrink drops the rows of the chunks it removes, and the bits past
    // the end.
    m.setattr(
        f,
        &SetAttr {
            size: Some(2 * MB4 + 1),
            ..Default::default()
        },
    )
    .unwrap();
    let got = m.chunks(id).unwrap();
    assert_eq!(got.data.len(), 2 * 64 + 1);
    assert!(got.data.get(128) && got.data.count_ones() == 1);
    // The row of the boundary chunk lost the bit of slot 191 too: a
    // growth back does not bring it back.
    assert_eq!(slot_rows(&m, id), vec![(2, Value::Integer(1))]);
    m.record_write(id, 3 * MB4, t(2)).unwrap();
    let got = m.chunks(id).unwrap();
    assert!(got.data.get(128) && got.data.count_ones() == 1);
    m.setattr(
        f,
        &SetAttr {
            size: Some(2 * MB4 + 1),
            ..Default::default()
        },
    )
    .unwrap();
    m.setattr(
        f,
        &SetAttr {
            size: Some(MB4),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(slot_rows(&m, id).is_empty());
    // The rows go with the blob.
    m.record_write(id, 2 * MB4, t(2)).unwrap();
    let mut map = m.chunks(id).unwrap();
    map.data.set(70, true);
    m.write_chunks_slots(id, &map, &[1]).unwrap();
    let rel = m.unlink(ROOT_INO, os("f")).unwrap();
    assert_eq!(rel.orphaned, vec![id]);
    let c = m.conn().unwrap();
    let n: i64 = c
        .query_row("SELECT COUNT(*) FROM chunk_slots", [], |r| r.get(0))
        .unwrap();
    assert_eq!(n, 0);
}

#[test]
fn slot_bits_of_chunks_with_more_than_64_slots_are_bytes() {
    use rusqlite::types::Value;
    let m = meta();
    let f = mkfile(&m, ROOT_INO, "f", Policy::Tiered);
    let id = m.blob_of(f).unwrap();
    m.record_write(id, 4 * MB4, t(1)).unwrap();
    let mut map = m.chunks(id).unwrap();
    for s in [0, 64, 65, 200] {
        map.data.set(s, true);
    }
    m.write_chunks_slots(id, &map, &[0, 1, 2, 3]).unwrap();
    assert_eq!(slot_rows(&m, id).len(), 3);
    // Twice the chunk size: the bits stay, under the new chunk indices,
    // and are stored as 16 bytes per chunk.
    let g8 = Geometry {
        size: 2 * MB4,
        offset: 0,
    };
    // The map passed in has no data bits (as for a caller that loads the
    // map without them): the stored ones move to the new indices anyway.
    let mut wide = ChunkMap::uniform(4 * MB4, g8, true, false, true);
    m.write_chunks(id, &wide, None).unwrap();
    wide.data = map.data.clone();
    assert_eq!(m.chunks(id).unwrap(), wide);
    let rows = slot_rows(&m, id);
    assert_eq!(rows.len(), 2);
    assert!(matches!(&rows[0], (0, Value::Blob(b)) if b.len() == 16));
    assert!(matches!(&rows[1], (1, Value::Blob(b)) if b.len() == 16));
}

#[test]
fn dirty_chunk_counts_of_uploaded_blobs() {
    let m = meta();
    let r = EarlyRules;
    let inbox = mkdir(&m, ROOT_INO, "in");
    let hold = mkdir(&m, ROOT_INO, "hold");
    let a = mkfile(&m, inbox, "a", Policy::Pinned);
    let h = mkfile(&m, hold, "h", Policy::Pinned);
    let t1 = mkfile(&m, ROOT_INO, "t", Policy::Tiered);
    m.retag(ROOT_INO, &r).unwrap();
    let (aid, hid, tid) = (
        m.blob_of(a).unwrap(),
        m.blob_of(h).unwrap(),
        m.blob_of(t1).unwrap(),
    );
    m.record_write(aid, 3 * MB4, t(1)).unwrap();
    m.record_write(hid, 3 * MB4, t(2)).unwrap();
    m.record_write(tid, 2 * MB4, t(3)).unwrap();
    let mut map = m.chunks(aid).unwrap();
    map.l2.set(0, true);
    map.dirty.set(0, false);
    m.write_chunks(aid, &map, None).unwrap();
    // The pinned blob without the early option is never uploaded.
    assert_eq!(m.dirty_chunk_counts(10).unwrap(), vec![(aid, 2), (tid, 2)]);
    assert_eq!(m.dirty_chunk_counts(1).unwrap(), vec![(aid, 2)]);
    uploaded(&m, tid);
    assert_eq!(m.dirty_chunk_counts(10).unwrap(), vec![(aid, 2)]);
}

#[test]
fn restore_l1_sets_only_the_saved_bits() {
    let m = meta();
    let f = mkfile(&m, ROOT_INO, "f", Policy::Tiered);
    let id = m.blob_of(f).unwrap();
    m.record_write(id, 3 * MB4 + 1, t(5)).unwrap();
    let mut map = m.chunks(id).unwrap();
    for i in 0..4 {
        map.l2.set(i, true);
        map.dirty.set(i, false);
    }
    map.l1.set(0, false);
    map.l1.set(2, false);
    m.write_chunks(id, &map, None).unwrap();
    let saved = map.l1.clone();
    m.update_layers(
        id,
        LayerUpdate {
            in_l1: Some(false),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(!m.chunks(id).unwrap().l1.any());
    m.restore_l1(id, &saved).unwrap();
    assert_eq!(m.chunks(id).unwrap().l1, saved);
    assert!(!m.blob(id).unwrap().in_l1);
    assert!(matches!(
        m.restore_l1(BlobId(7), &saved),
        Err(Error::NotFound)
    ));
}

#[test]
fn chunk_transitions_commit_durably_and_growth_does_not() {
    use std::sync::atomic::Ordering;
    let dir = tempfile::tempdir().unwrap();
    let m = SqliteMeta::open(&dir.path().join("meta.db"), Policy::Tiered).unwrap();
    let durable = || m.durable_commits.load(Ordering::SeqCst);
    let f = mkfile(&m, ROOT_INO, "f", Policy::Tiered);
    let id = m.blob_of(f).unwrap();
    let mut map = m.chunks(id).unwrap();
    // Growth of a dirty file: new dirty holes only.
    map.resize(2 * MB4 + 1);
    m.write_chunks(id, &map, Some(t(1))).unwrap();
    assert_eq!(durable(), 0);
    // A sync point marks a chunk clean with its slot bits.
    map.l2.set(0, true);
    map.dirty.set(0, false);
    map.data.set(0, true);
    m.write_chunks_slots(id, &map, &[0]).unwrap();
    assert_eq!(durable(), 1);
    // A chunk leaves L1 (punch).
    map.l1.set(0, false);
    m.write_chunks(id, &map, None).unwrap();
    assert_eq!(durable(), 2);
    // It comes back: not durable.
    map.l1.set(0, true);
    m.write_chunks(id, &map, None).unwrap();
    assert_eq!(durable(), 2);
    // A write marks it dirty before its data reaches L1.
    map.dirty.set(0, true);
    m.write_chunks(id, &map, None).unwrap();
    assert_eq!(durable(), 3);
    // Whole-blob changes: an upload's flip to clean, an eviction.
    m.update_layers(
        id,
        LayerUpdate {
            in_l2: Some(true),
            dirty: Some(false),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(durable(), 4);
    m.update_layers(
        id,
        LayerUpdate {
            in_l1: Some(false),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(durable(), 5);
    // A write time alone is not.
    m.touch_write(id, t(2)).unwrap();
    assert_eq!(durable(), 5);
    // The undo of the eviction: clean chunks back in L1 are not durable,
    // a dirty one is (a write overlapped the eviction).
    let mut map = m.chunks(id).unwrap();
    assert!(!map.l1.any() && !map.dirty.any());
    m.restore_l1(id, &Bits::new(map.count(), true)).unwrap();
    assert_eq!(durable(), 5);
    map.l1 = Bits::new(map.count(), false);
    m.write_chunks(id, &map, None).unwrap();
    assert_eq!(durable(), 6);
    map.dirty.set(1, true);
    m.write_chunks(id, &map, None).unwrap();
    assert_eq!(durable(), 7);
    m.restore_l1(id, &Bits::new(map.count(), true)).unwrap();
    assert_eq!(durable(), 8);
    // Shrinks: inside the last chunk, and by whole chunks.
    let mut map = m.chunks(id).unwrap();
    map.resize(2 * MB4);
    m.write_chunks(id, &map, Some(t(3))).unwrap();
    assert_eq!(durable(), 9);
    map.resize(10);
    m.write_chunks(id, &map, Some(t(4))).unwrap();
    assert_eq!(durable(), 10);
    // The connection is back at NORMAL for the cheap commits.
    let sync: i64 = m
        .conn()
        .unwrap()
        .query_row("PRAGMA synchronous", [], |r| r.get(0))
        .unwrap();
    assert_eq!(sync, 1);
}

#[test]
fn a_version_1_blob_above_the_size_limit_stops_the_migration() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("old.sqlite");
    let big = BlobId(200);
    {
        let c = Connection::open(&path).unwrap();
        c.execute_batch(SCHEMA_V1).unwrap();
        c.execute(
            "INSERT INTO inodes (ino, kind, perm, uid, gid, size, atime, mtime, ctime, policy)
             VALUES (1, 1, 493, 0, 0, 0, 0, 0, 0, 1)",
            [],
        )
        .unwrap();
        // An exabyte: its chunk bits alone would take 32 GiB per bitmap.
        let size = 1i64 << 60;
        c.execute(
            "INSERT INTO blobs (id, size, in_l1, in_l2, dirty, last_access, last_write)
             VALUES (?1, ?2, 0, 1, 0, 0, 0)",
            params![&id_bytes(big)[..], size],
        )
        .unwrap();
        c.execute(
            "INSERT INTO inodes (kind, perm, uid, gid, size, atime, mtime, ctime, policy, blob)
             VALUES (0, 420, 0, 0, ?1, 0, 0, 0, 1, ?2)",
            params![size, &id_bytes(big)[..]],
        )
        .unwrap();
        let ino = c.last_insert_rowid();
        c.execute(
            "INSERT INTO dentries (parent, name, ino) VALUES (1, ?1, ?2)",
            params![&b"huge.img"[..], ino],
        )
        .unwrap();
        c.execute_batch("PRAGMA user_version = 1").unwrap();
    }
    let err = match SqliteMeta::open(&path, Policy::Tiered) {
        Err(e) => e.to_string(),
        Ok(_) => panic!("migrated a blob above the size limit"),
    };
    assert!(err.contains(&big.to_string()), "{err}");
    assert!(err.contains("/huge.img"), "{err}");
    assert!(err.contains("largest file size"), "{err}");
    // Nothing changed: still version 1, and fsck can read it.
    let ro = SqliteMeta::open_read_only(&path).unwrap();
    {
        let c = ro.conn().unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, 1);
    }
    assert!(matches!(ro.chunks(big), Err(Error::Corrupt(_))));
}

#[test]
fn punch_candidates_start_from_the_early_inodes() {
    let m = meta();
    let c = m.conn().unwrap();
    let plan: Vec<String> = c
        .prepare(&format!("EXPLAIN QUERY PLAN {PUNCH_CANDIDATES}"))
        .unwrap()
        .query_map([10], |r| r.get::<_, String>(3))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let plan = plan.join("\n");
    assert!(plan.contains("inodes_early"), "{plan}");
    assert!(
        !plan.lines().any(|l| l.starts_with("SCAN b")),
        "a scan of every blob: {plan}"
    );
}

#[test]
fn make_durable_syncs_the_wal_only_after_cheap_commits() {
    use std::sync::atomic::Ordering;
    let dir = tempfile::tempdir().unwrap();
    let m = SqliteMeta::open(&dir.path().join("meta.db"), Policy::Tiered).unwrap();
    let syncs = || m.wal_syncs.load(Ordering::SeqCst);
    // The setup committed.
    m.make_durable().unwrap();
    assert_eq!(syncs(), 1);
    m.make_durable().unwrap();
    assert_eq!(syncs(), 1, "nothing committed since");
    let f = mkfile(&m, ROOT_INO, "f", Policy::Tiered);
    let id = m.blob_of(f).unwrap();
    m.make_durable().unwrap();
    assert_eq!(syncs(), 2);
    // A growth commits cheaply: the next sync syncs the WAL.
    let mut map = m.chunks(id).unwrap();
    map.resize(MB4 + 1);
    m.write_chunks(id, &map, Some(t(1))).unwrap();
    m.make_durable().unwrap();
    assert_eq!(syncs(), 3);
    // A durable commit leaves nothing to sync.
    map.dirty.set(0, false);
    map.l2.set(0, true);
    m.write_chunks_slots(id, &map, &[0]).unwrap();
    m.make_durable().unwrap();
    assert_eq!(syncs(), 3);
    // Buffered access times count once they are written.
    m.record_access(id, t(5)).unwrap();
    m.flush().unwrap();
    m.make_durable().unwrap();
    assert_eq!(syncs(), 4);
}

#[test]
fn a_failed_commit_leaves_the_metadata_undurable() {
    use std::sync::atomic::Ordering;
    let dir = tempfile::tempdir().unwrap();
    let m = SqliteMeta::open(&dir.path().join("meta.db"), Policy::Tiered).unwrap();
    let syncs = || m.wal_syncs.load(Ordering::SeqCst);
    let f = mkfile(&m, ROOT_INO, "f", Policy::Tiered);
    let id = m.blob_of(f).unwrap();
    m.make_durable().unwrap();
    let base = syncs();
    // A plain write whose commit fails.
    m.fail_commits.store(true, Ordering::SeqCst);
    assert!(m.record_write(id, 10, t(1)).is_err());
    m.fail_commits.store(false, Ordering::SeqCst);
    m.make_durable().unwrap();
    assert_eq!(syncs(), base + 1, "a failed commit counts as undurable");
    // A cheap write of the chunk bits whose commit fails.
    let mut map = m.chunks(id).unwrap();
    map.resize(MB4 + 1);
    m.write_chunks(id, &map, Some(t(1))).unwrap();
    m.make_durable().unwrap();
    let base = syncs();
    map.resize(MB4 + 2);
    m.fail_commits.store(true, Ordering::SeqCst);
    assert!(m.write_chunks(id, &map, Some(t(2))).is_err());
    m.fail_commits.store(false, Ordering::SeqCst);
    m.make_durable().unwrap();
    assert_eq!(
        syncs(),
        base + 1,
        "a failed commit of the bits counts as undurable"
    );
}

#[test]
fn make_durable_syncs_the_directory_of_a_new_wal_once() {
    use std::sync::atomic::Ordering;
    let dir = tempfile::tempdir().unwrap();
    let m = SqliteMeta::open(&dir.path().join("meta.db"), Policy::Tiered).unwrap();
    let dir_syncs = || m.dir_syncs.load(Ordering::SeqCst);
    m.make_durable().unwrap();
    assert_eq!(dir_syncs(), 1);
    mkfile(&m, ROOT_INO, "f", Policy::Tiered);
    m.make_durable().unwrap();
    assert_eq!(dir_syncs(), 1);
    drop(m);
    // A new open may create the WAL file again.
    let m = SqliteMeta::open(&dir.path().join("meta.db"), Policy::Tiered).unwrap();
    m.make_durable().unwrap();
    assert_eq!(m.dir_syncs.load(Ordering::SeqCst), 1);
}

/// With a symbolic link as the database path, SQLite writes the WAL file
/// next to the link's target: that is the file `make_durable` syncs, with
/// its directory.
#[test]
fn make_durable_syncs_the_wal_next_to_the_target_of_a_symlinked_path() {
    use std::sync::atomic::Ordering;
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("real")).unwrap();
    let target = dir.path().join("real").join("meta.db");
    let link = dir.path().join("link.db");
    // Created through the target, so the link points at a file.
    drop(SqliteMeta::open(&target, Policy::Tiered).unwrap());
    std::os::unix::fs::symlink(&target, &link).unwrap();
    let m = SqliteMeta::open(&link, Policy::Tiered).unwrap();
    mkfile(&m, ROOT_INO, "f", Policy::Tiered);
    assert!(target.with_file_name("meta.db-wal").exists());
    assert!(!dir.path().join("link.db-wal").exists());
    m.make_durable().unwrap();
    assert_eq!(m.wal_syncs.load(Ordering::SeqCst), 1);
    assert_eq!(m.dir_syncs.load(Ordering::SeqCst), 1);
    assert_eq!(
        m.wal.as_deref(),
        Some(
            &*std::fs::canonicalize(dir.path())
                .unwrap()
                .join("real/meta.db-wal")
        )
    );
}

/// A size change through `setattr` is durable when it returns, like a
/// shrink by the engine.
#[test]
fn setattr_with_a_size_makes_the_metadata_durable() {
    use std::sync::atomic::Ordering;
    let dir = tempfile::tempdir().unwrap();
    let m = SqliteMeta::open(&dir.path().join("meta.db"), Policy::Tiered).unwrap();
    let f = mkfile(&m, ROOT_INO, "f", Policy::Tiered);
    let id = m.blob_of(f).unwrap();
    m.record_write(id, MB4 + 5, t(1)).unwrap();
    m.make_durable().unwrap();
    let base = m.wal_syncs.load(Ordering::SeqCst);
    m.setattr(
        f,
        &SetAttr {
            size: Some(1),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(m.wal_syncs.load(Ordering::SeqCst), base + 1);
    // Nothing is left to sync.
    m.make_durable().unwrap();
    assert_eq!(m.wal_syncs.load(Ordering::SeqCst), base + 1);
}

#[test]
fn a_change_of_the_chunk_geometry_is_durable() {
    let g4 = tierfs_core::Geometry::DEFAULT;
    let g8 = tierfs_core::Geometry {
        size: 2 * g4.size,
        offset: 0,
    };
    let old = ChunkMap::uniform(4 * MB4, g4, true, true, false);
    let same = ChunkMap::uniform(4 * MB4, g4, true, true, false);
    let new = ChunkMap::uniform(4 * MB4, g8, true, true, false);
    assert!(!durable_change(&old, &same));
    assert!(durable_change(&old, &new));
}

#[test]
fn a_version_1_database_without_one_of_its_indexes_migrates() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("old.sqlite");
    {
        let c = Connection::open(&path).unwrap();
        c.execute_batch(SCHEMA_V1).unwrap();
        // Dropped by hand, or never created by an early build.
        c.execute_batch("DROP INDEX blobs_l1").unwrap();
        c.execute(
            "INSERT INTO inodes (ino, kind, perm, uid, gid, size, atime, mtime, ctime, policy)
             VALUES (1, 1, 493, 0, 0, 0, 0, 0, 0, 1)",
            [],
        )
        .unwrap();
        c.execute_batch("PRAGMA user_version = 1").unwrap();
    }
    let m = SqliteMeta::open(&path, Policy::Tiered).expect("migrate");
    let c = m.conn().unwrap();
    let v: i64 = c
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(v, SCHEMA_VERSION);
    let n: i64 = c
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE name = 'blobs_l1'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(n, 1, "the index of version 2 exists");
}

#[test]
fn every_size_change_of_a_blob_reaches_its_inodes() {
    use std::sync::atomic::Ordering;
    let m = meta();
    let f = mkfile(&m, ROOT_INO, "f", Policy::Tiered);
    let id = m.blob_of(f).unwrap();
    m.record_write(id, 100, t(1)).unwrap();
    let g = mkfile(&m, ROOT_INO, "g", Policy::Tiered);
    m.share_blob(f, g).unwrap();
    // The write record of a growth fails; a later persist of the bits
    // carries the size without a write time.
    let mut map = m.chunks(id).unwrap();
    map.resize(200);
    m.fail_commits.store(true, Ordering::SeqCst);
    assert!(m.write_chunks(id, &map, Some(t(2))).is_err());
    m.fail_commits.store(false, Ordering::SeqCst);
    assert_eq!(m.getattr(f).unwrap().size, 100);
    m.write_chunks(id, &map, None).unwrap();
    assert_eq!(m.blob(id).unwrap().size, 200);
    assert_eq!(m.getattr(f).unwrap().size, 200);
    assert_eq!(m.getattr(g).unwrap().size, 200);
    // A shrink the same way, and a whole-blob change that only keeps it.
    map.resize(50);
    m.write_chunks(id, &map, None).unwrap();
    uploaded(&m, id);
    assert_eq!(m.getattr(f).unwrap().size, 50);
    assert_eq!(m.getattr(g).unwrap().size, 50);
}

#[test]
fn a_failed_backup_stops_the_migration() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("old.sqlite");
    {
        let c = Connection::open(&path).unwrap();
        c.execute_batch(SCHEMA_V1).unwrap();
        c.execute(
            "INSERT INTO inodes (ino, kind, perm, uid, gid, size, atime, mtime, ctime, policy)
             VALUES (1, 1, 493, 0, 0, 0, 0, 0, 0, 1)",
            [],
        )
        .unwrap();
        c.execute_batch("PRAGMA user_version = 1").unwrap();
    }
    // A directory with an entry where the copy goes: the rename fails.
    let bak = v1_backup_path(&path);
    std::fs::create_dir(&bak).unwrap();
    std::fs::write(bak.join("x"), b"x").unwrap();
    let err = match SqliteMeta::open(&path, Policy::Tiered) {
        Err(e) => e.to_string(),
        Ok(_) => panic!("migrated without a backup"),
    };
    assert!(err.contains("back up"), "{err}");
    let ro = SqliteMeta::open_read_only(&path).unwrap();
    assert_eq!(ro.version, 1, "not migrated");
    drop(ro);
    // With the way clear, the next open backs up and migrates; an old
    // temporary copy is replaced.
    std::fs::remove_dir_all(&bak).unwrap();
    let mut tmp = bak.clone().into_os_string();
    tmp.push(".tmp");
    std::fs::write(&tmp, b"stale").unwrap();
    let m = SqliteMeta::open(&path, Policy::Tiered).unwrap();
    assert_eq!(m.version, SCHEMA_VERSION);
    assert_eq!(SqliteMeta::open_read_only(&bak).unwrap().version, 1);
    assert!(!Path::new(&tmp).exists());
}

#[test]
fn a_bitmap_of_the_wrong_length_is_corrupt() {
    let m = meta();
    let f = mkfile(&m, ROOT_INO, "f", Policy::Tiered);
    let id = m.blob_of(f).unwrap();
    // Nine chunks: two bytes per bitmap.
    m.record_write(id, 9 * MB4, t(1)).unwrap();
    let good = m.chunks(id).unwrap();
    for (col, bytes) in [
        ("chunk_l1", vec![0xffu8]),
        ("chunk_l2", vec![0u8; 3]),
        ("chunk_dirty", vec![]),
    ] {
        let old: Vec<u8> = {
            let c = m.conn().unwrap();
            let old = c
                .query_row(
                    &format!("SELECT {col} FROM blobs WHERE id = ?1"),
                    [&id_bytes(id)[..]],
                    |r| r.get(0),
                )
                .unwrap();
            c.execute(
                &format!("UPDATE blobs SET {col} = ?2 WHERE id = ?1"),
                params![&id_bytes(id)[..], bytes],
            )
            .unwrap();
            old
        };
        assert!(
            matches!(m.chunks(id), Err(Error::Corrupt(_))),
            "{col} of {} bytes",
            bytes.len()
        );
        let c = m.conn().unwrap();
        c.execute(
            &format!("UPDATE blobs SET {col} = ?2 WHERE id = ?1"),
            params![&id_bytes(id)[..], old],
        )
        .unwrap();
    }
    assert_eq!(m.chunks(id).unwrap(), good);
}

/// Writes an empty version 1 database (root directory only) at `path`.
fn empty_v1_db(path: &Path) {
    let c = Connection::open(path).unwrap();
    c.execute_batch(SCHEMA_V1).unwrap();
    c.execute(
        "INSERT INTO inodes (ino, kind, perm, uid, gid, size, atime, mtime, ctime, policy)
         VALUES (1, 1, 493, 0, 0, 0, 0, 0, 0, 1)",
        [],
    )
    .unwrap();
    c.execute_batch("PRAGMA user_version = 1").unwrap();
}

#[test]
fn the_backup_has_the_mode_of_the_database() {
    use std::os::unix::fs::PermissionsExt;
    for mode in [0o600, 0o640] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("old.sqlite");
        empty_v1_db(&path);
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
        let m = SqliteMeta::open(&path, Policy::Tiered).unwrap();
        assert_eq!(m.version, SCHEMA_VERSION);
        let bak = std::fs::metadata(v1_backup_path(&path)).unwrap();
        assert_eq!(bak.permissions().mode() & 0o7777, mode);
    }
}

#[test]
fn migrates_a_database_whose_path_is_not_utf8() {
    use std::os::unix::ffi::OsStrExt;
    let dir = tempfile::tempdir().unwrap();
    let sub = dir.path().join(OsStr::from_bytes(b"d\xff"));
    std::fs::create_dir(&sub).unwrap();
    let path = sub.join(OsStr::from_bytes(b"old\xfe.sqlite"));
    empty_v1_db(&path);
    let m = SqliteMeta::open(&path, Policy::Tiered).unwrap();
    assert_eq!(m.version, SCHEMA_VERSION);
    let bak = v1_backup_path(&path);
    assert_eq!(SqliteMeta::open_read_only(&bak).unwrap().version, 1);
    // Nothing else came into the directories (no copy under another name).
    let mut names: Vec<_> = std::fs::read_dir(&sub)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .filter(|n| !n.as_bytes().ends_with(b"-wal") && !n.as_bytes().ends_with(b"-shm"))
        .collect();
    names.sort();
    assert_eq!(
        names,
        vec![
            OsStr::from_bytes(b"old\xfe.sqlite").to_owned(),
            OsStr::from_bytes(b"old\xfe.sqlite.v1.bak").to_owned()
        ]
    );
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[test]
fn a_failed_migration_says_what_failed_and_the_space_it_needs() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("old.sqlite");
    empty_v1_db(&path);
    {
        // A table that the migration creates: it fails in SQLite.
        let c = Connection::open(&path).unwrap();
        c.execute_batch("CREATE TABLE chunk_hashes (x INTEGER)")
            .unwrap();
    }
    let err = match SqliteMeta::open(&path, Policy::Tiered) {
        Err(e) => e.to_string(),
        Ok(_) => panic!("migrated"),
    };
    assert!(err.contains("migrating the metadata database"), "{err}");
    assert!(err.contains("chunk_hashes"), "{err}");
    assert!(err.contains("bytes) next"), "{err}");
    assert_eq!(SqliteMeta::open_read_only(&path).unwrap().version, 1);
}
