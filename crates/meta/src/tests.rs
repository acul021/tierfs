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
    assert_eq!(ids(m.eviction_candidates(10).unwrap()), vec![bid, aid]);
    assert_eq!(ids(m.eviction_candidates(1).unwrap()), vec![bid]);

    m.record_access(bid, t(300)).unwrap();
    assert_eq!(ids(m.eviction_candidates(10).unwrap()), vec![aid, bid]);
    // An older access does not move last_access back.
    m.record_access(bid, t(50)).unwrap();
    assert_eq!(ids(m.eviction_candidates(10).unwrap()), vec![aid, bid]);

    // Once the pinned original is gone, the shared blob can be evicted.
    m.unlink(ROOT_INO, os("p")).unwrap();
    assert_eq!(ids(m.eviction_candidates(10).unwrap()), vec![pid, aid, bid]);

    // Evicted blobs are no longer candidates.
    m.update_layers(
        aid,
        LayerUpdate {
            in_l1: Some(false),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(ids(m.eviction_candidates(10).unwrap()), vec![pid, bid]);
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
