//! `tierfs fsck`: compares the blob stores with the metadata.
//!
//! The metadata has no list of all blobs, but every blob row belongs to at
//! least one file (the metadata deletes a blob row with its last
//! reference). So fsck walks the namespace from the root, collects the blob
//! of every file, and compares that set with what each store lists.
//!
//! A blob counts as present in a layer if any of its chunks is (see
//! `tierfs_core::ChunkMap`): a blob whose uploaded chunks were punched out
//! of L1 has an L1 file with the rest. It has no copy if some chunk is in
//! neither layer.
//!
//! It opens the database read-only and changes nothing, so it is safe to
//! run while the filesystem is mounted. Its results are only exact while it
//! is not: uploads, fetches, evictions and deletions in progress show up as
//! transient differences.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use tierfs_core::{
    BlobId, BlobState, BlobStore, ChunkMap, Error, FileKind, Geometry, Ino, MetaStore, Result,
    ROOT_INO,
};

/// What fsck found. Every list is sorted.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Report {
    /// Blobs known to the metadata.
    pub known: usize,
    /// In the L1 store but unknown to the metadata.
    pub l1_unknown: Vec<BlobId>,
    /// In the L2 store but unknown to the metadata.
    pub l2_unknown: Vec<BlobId>,
    /// The metadata says L1 has them (or some of their chunks), the L1
    /// store does not. Empty blobs are left out: the engine creates their
    /// L1 file on first open.
    pub l1_missing: Vec<BlobId>,
    /// The metadata says L2 has them (or some of their chunks), the L2
    /// store does not (or there is no L2 store).
    pub l2_missing: Vec<BlobId>,
    /// Non-empty blobs with a chunk that the metadata places in neither
    /// layer.
    pub no_copy: Vec<BlobId>,
    /// In the L1 store and known, but the metadata does not mark them as in
    /// L1 (for example an L1 delete after eviction that failed). Wasted
    /// space, not lost data.
    pub l1_unmarked: Vec<BlobId>,
    /// In the L2 store and known, but not marked as in L2 (an upload whose
    /// flag update was lost). Wasted space, not lost data.
    pub l2_unmarked: Vec<BlobId>,
}

impl Report {
    /// True if fsck found nothing wrong.
    pub fn is_clean(&self) -> bool {
        self.l1_unknown.is_empty()
            && self.l2_unknown.is_empty()
            && self.l1_missing.is_empty()
            && self.l2_missing.is_empty()
            && self.no_copy.is_empty()
            && self.l1_unmarked.is_empty()
            && self.l2_unmarked.is_empty()
    }

    /// Writes the report as text, one problem per line.
    pub fn print(&self, out: &mut impl std::io::Write) -> std::io::Result<()> {
        writeln!(out, "{} blobs known to the metadata", self.known)?;
        let sections = [
            ("in L1 but unknown to the metadata", &self.l1_unknown),
            ("in L2 but unknown to the metadata", &self.l2_unknown),
            ("marked in L1 but missing from L1", &self.l1_missing),
            ("marked in L2 but missing from L2", &self.l2_missing),
            ("in neither layer", &self.no_copy),
            (
                "in L1 but not marked in L1 (wasted space)",
                &self.l1_unmarked,
            ),
            (
                "in L2 but not marked in L2 (wasted space)",
                &self.l2_unmarked,
            ),
        ];
        for (what, ids) in sections {
            if ids.is_empty() {
                continue;
            }
            writeln!(out, "{} blobs {what}:", ids.len())?;
            for id in ids {
                writeln!(out, "  {id}")?;
            }
        }
        if self.is_clean() {
            writeln!(out, "no problems found")?;
        }
        Ok(())
    }
}

/// Collects the blob of every file reachable from the root, with its chunk
/// state. A database of schema version 1 has no chunk state: the bits are
/// derived from the blob's flags then.
fn known_blobs(meta: &dyn MetaStore) -> Result<BTreeMap<BlobId, ChunkMap>> {
    let mut blobs = BTreeMap::new();
    let mut seen: HashSet<Ino> = HashSet::new();
    let mut stack = vec![ROOT_INO];
    while let Some(dir) = stack.pop() {
        for e in meta.readdir(dir, 0)? {
            if !seen.insert(e.ino) {
                continue;
            }
            match e.kind {
                FileKind::Dir => stack.push(e.ino),
                FileKind::File => {
                    let id = meta.blob_of(e.ino)?;
                    if let std::collections::btree_map::Entry::Vacant(v) = blobs.entry(id) {
                        let st = meta.blob(id)?;
                        v.insert(meta.chunks(id).unwrap_or_else(|_| uniform(&st)));
                    }
                }
                FileKind::Symlink => {}
            }
        }
    }
    Ok(blobs)
}

fn uniform(st: &BlobState) -> ChunkMap {
    ChunkMap::uniform(st.size, Geometry::DEFAULT, st.in_l1, st.in_l2, st.dirty)
}

fn listed(store: &dyn BlobStore) -> Result<BTreeSet<BlobId>> {
    Ok(store.list()?.into_iter().collect())
}

/// Compares the stores with the metadata. `l2` is `None` without an L2.
pub fn fsck(
    meta: &dyn MetaStore,
    l1: &dyn BlobStore,
    l2: Option<&dyn BlobStore>,
) -> Result<Report> {
    let known = known_blobs(meta)?;
    let in_l1 = listed(l1)?;
    let in_l2 = match l2 {
        Some(s) => listed(s)?,
        None => BTreeSet::new(),
    };
    let mut r = Report {
        known: known.len(),
        ..Report::default()
    };
    r.l1_unknown = in_l1
        .iter()
        .filter(|id| !known.contains_key(id))
        .copied()
        .collect();
    r.l2_unknown = in_l2
        .iter()
        .filter(|id| !known.contains_key(id))
        .copied()
        .collect();
    for (id, map) in &known {
        let (l1_any, l2_any) = (map.l1.any(), map.l2.any());
        if l1_any && map.size > 0 && !in_l1.contains(id) {
            r.l1_missing.push(*id);
        }
        if l2_any && !in_l2.contains(id) {
            r.l2_missing.push(*id);
        }
        if map.size > 0 && (0..map.count()).any(|i| !map.l1.get(i) && !map.l2.get(i)) {
            r.no_copy.push(*id);
        }
        if !l1_any && in_l1.contains(id) {
            r.l1_unmarked.push(*id);
        }
        if !l2_any && in_l2.contains(id) {
            r.l2_unmarked.push(*id);
        }
    }
    Ok(r)
}

/// Maps a store error on a missing root to a clearer message.
pub fn open_hint(what: &str, e: Error) -> Error {
    match e {
        Error::NotFound => Error::Other(format!("{what}: directory does not exist (not mounted?)")),
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsStr;
    use tierfs_core::{LayerUpdate, NewNode, Policy};
    use tierfs_meta::SqliteMeta;
    use tierfs_store::LocalDirStore;

    fn put(s: &LocalDirStore, id: BlobId, data: &[u8]) {
        let f = s.create(id).unwrap();
        f.write_at(data, 0).unwrap();
        f.sync().unwrap();
        drop(f);
        s.commit(id).unwrap();
    }

    fn file(m: &SqliteMeta, parent: Ino, name: &str) -> Ino {
        let node = NewNode {
            kind: FileKind::File,
            perm: 0o644,
            uid: 0,
            gid: 0,
            symlink_target: None,
        };
        m.create(parent, OsStr::new(name), &node, Policy::Tiered)
            .unwrap()
            .ino
    }

    #[test]
    fn finds_unknown_and_missing_blobs() {
        let d1 = tempfile::tempdir().unwrap();
        let d2 = tempfile::tempdir().unwrap();
        let l1 = LocalDirStore::new(d1.path()).unwrap();
        let l2 = LocalDirStore::new(d2.path()).unwrap();
        let m = SqliteMeta::open_in_memory(Policy::Tiered).unwrap();
        let dir = m
            .create(
                ROOT_INO,
                OsStr::new("d"),
                &NewNode {
                    kind: FileKind::Dir,
                    perm: 0o755,
                    uid: 0,
                    gid: 0,
                    symlink_target: None,
                },
                Policy::Tiered,
            )
            .unwrap()
            .ino;

        // ok: in L1 with data, metadata agrees.
        let ok = file(&m, dir, "ok");
        let ok_id = m.blob_of(ok).unwrap();
        put(&l1, ok_id, b"data");
        m.record_write(ok_id, 4, std::time::SystemTime::now())
            .unwrap();
        // A hard link must not count twice.
        m.link(ok, ROOT_INO, OsStr::new("ok2")).unwrap();

        // empty: in_l1 but never opened, so no L1 file. Not a problem.
        file(&m, ROOT_INO, "empty");

        // lost: says L1 and L2, but neither store has it.
        let lost = file(&m, ROOT_INO, "lost");
        let lost_id = m.blob_of(lost).unwrap();
        m.record_write(lost_id, 10, std::time::SystemTime::now())
            .unwrap();
        m.update_layers(
            lost_id,
            LayerUpdate {
                in_l2: Some(true),
                ..Default::default()
            },
        )
        .unwrap();

        // gone: in neither layer.
        let gone = file(&m, ROOT_INO, "gone");
        let gone_id = m.blob_of(gone).unwrap();
        m.record_write(gone_id, 3, std::time::SystemTime::now())
            .unwrap();
        m.update_layers(
            gone_id,
            LayerUpdate {
                in_l1: Some(false),
                ..Default::default()
            },
        )
        .unwrap();

        // wasted: in L2 per store, but metadata says not uploaded.
        let wasted = file(&m, ROOT_INO, "wasted");
        let wasted_id = m.blob_of(wasted).unwrap();
        put(&l1, wasted_id, b"w");
        put(&l2, wasted_id, b"w");
        m.record_write(wasted_id, 1, std::time::SystemTime::now())
            .unwrap();

        // Leftovers unknown to the metadata.
        let stray1 = BlobId(0xdead);
        let stray2 = BlobId(0xbeef);
        put(&l1, stray1, b"x");
        put(&l2, stray2, b"y");

        let r = fsck(&m, &l1, Some(&l2)).unwrap();
        assert_eq!(r.known, 5);
        assert_eq!(r.l2_unmarked, vec![wasted_id]);
        assert!(r.l1_unmarked.is_empty());
        assert_eq!(r.l1_unknown, vec![stray1]);
        assert_eq!(r.l2_unknown, vec![stray2]);
        assert_eq!(r.l1_missing, vec![lost_id]);
        assert_eq!(r.l2_missing, vec![lost_id]);
        assert_eq!(r.no_copy, vec![gone_id]);
        assert!(!r.is_clean());
        let mut out = Vec::new();
        r.print(&mut out).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains(&stray1.to_hex()));
    }

    #[test]
    fn partly_punched_blobs_count_in_both_layers() {
        let d1 = tempfile::tempdir().unwrap();
        let d2 = tempfile::tempdir().unwrap();
        let l1 = LocalDirStore::new(d1.path()).unwrap();
        let l2 = LocalDirStore::new(d2.path()).unwrap();
        let m = SqliteMeta::open_in_memory(Policy::Tiered).unwrap();
        let chunk = tierfs_core::CHUNK_SIZE;
        // Chunk 0 only in L2, chunk 1 in both: fine.
        let f = file(&m, ROOT_INO, "f");
        let id = m.blob_of(f).unwrap();
        m.record_write(id, 2 * chunk, std::time::SystemTime::now())
            .unwrap();
        let mut map = m.chunks(id).unwrap();
        map.l2.fill(true);
        map.dirty.fill(false);
        map.l1.set(0, false);
        m.write_chunks(id, &map, None).unwrap();
        put(&l1, id, b"sparse");
        put(&l2, id, b"full");
        // Chunk 0 only in L2, chunk 1 dirty in L1 and never uploaded: a
        // partial L2 blob is fine too.
        let g = file(&m, ROOT_INO, "g");
        let gid = m.blob_of(g).unwrap();
        m.record_write(gid, 2 * chunk, std::time::SystemTime::now())
            .unwrap();
        let mut map = m.chunks(gid).unwrap();
        map.l2.set(0, true);
        map.dirty.set(0, false);
        map.l1.set(0, false);
        m.write_chunks(gid, &map, None).unwrap();
        put(&l1, gid, b"sparse");
        put(&l2, gid, b"part");
        let r = fsck(&m, &l1, Some(&l2)).unwrap();
        assert!(r.is_clean(), "{r:?}");
        // A chunk in neither layer is lost data.
        map.l2.set(0, false);
        m.write_chunks(gid, &map, None).unwrap();
        let r = fsck(&m, &l1, Some(&l2)).unwrap();
        assert_eq!(r.no_copy, vec![gid]);
        assert_eq!(r.l2_unmarked, vec![gid]);
    }

    #[test]
    fn clean_store_and_no_l2() {
        let d1 = tempfile::tempdir().unwrap();
        let l1 = LocalDirStore::new(d1.path()).unwrap();
        let m = SqliteMeta::open_in_memory(Policy::Pinned).unwrap();
        let f = file(&m, ROOT_INO, "f");
        let id = m.blob_of(f).unwrap();
        put(&l1, id, b"abc");
        m.record_write(id, 3, std::time::SystemTime::now()).unwrap();
        let r = fsck(&m, &l1, None).unwrap();
        assert!(r.is_clean(), "{r:?}");
        assert_eq!(r.known, 1);
    }
}
