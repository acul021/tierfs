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
//! transient differences. A copy listed as wasted space may be one that a
//! fetch or upload in progress is about to mark, so the report says so on
//! those lines, and warns at the top when the filesystem is mounted.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use tierfs_core::{BlobId, BlobStore, ChunkMap, Error, FileKind, Ino, MetaStore, Result, ROOT_INO};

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
    /// layer. A dirty chunk of a blob whose L1 file exists does not count:
    /// the L1 file has it (`dirty_unmarked`).
    pub no_copy: Vec<BlobId>,
    /// Blobs with a dirty chunk that the metadata does not place in L1, and
    /// no L1 file: the only current copy of the chunk is gone. (While
    /// mounted, an eviction that a write is about to undo shows like this
    /// for a moment.)
    pub dirty_lost: Vec<BlobId>,
    /// Blobs with a dirty chunk that the metadata does not place in L1,
    /// while the L1 store has the blob: the L1 file holds the newest bytes
    /// of the chunk (a crash lost the commit that marked it in L1). The
    /// next mount marks the chunks in L1 again. Do not delete the L1 file.
    pub dirty_unmarked: Vec<BlobId>,
    /// In the L1 store and known, but the metadata places no chunk in L1
    /// and none is dirty (for example an L1 delete after eviction that
    /// failed), while L2 holds every chunk. Wasted space, not lost data.
    pub l1_unmarked: Vec<BlobId>,
    /// In the L2 store and known, but not marked as in L2 (an upload whose
    /// flag update was lost), while L1 holds every chunk. Wasted space, not
    /// lost data.
    pub l2_unmarked: Vec<BlobId>,
    /// Like `l1_unmarked`, but L2 does not hold every chunk (some chunk is
    /// not marked in L2, or the L2 store lacks the blob): the L1 file may
    /// hold the only copy of some chunk. Keep it.
    pub l1_unmarked_keep: Vec<BlobId>,
    /// Like `l2_unmarked`, but L1 does not hold every chunk (some chunk is
    /// neither marked in L1 nor dirty, or the L1 store lacks the blob): the
    /// L2 blob may hold the only copy of some chunk. Keep it.
    pub l2_unmarked_keep: Vec<BlobId>,
    /// Known blobs whose chunk state the metadata reports as corrupt (for
    /// example a blob larger than the largest file size, from a database
    /// of version 1). Not compared with the stores.
    pub corrupt: Vec<BlobId>,
}

impl Report {
    /// True if fsck found nothing wrong.
    pub fn is_clean(&self) -> bool {
        self.l1_unknown.is_empty()
            && self.l2_unknown.is_empty()
            && self.l1_missing.is_empty()
            && self.l2_missing.is_empty()
            && self.no_copy.is_empty()
            && self.dirty_lost.is_empty()
            && self.dirty_unmarked.is_empty()
            && self.l1_unmarked.is_empty()
            && self.l2_unmarked.is_empty()
            && self.l1_unmarked_keep.is_empty()
            && self.l2_unmarked_keep.is_empty()
            && self.corrupt.is_empty()
    }

    /// Writes the report as text, one problem per line: the blob id and,
    /// with `meta`, the paths of the files that use it
    /// (`MetaStore::blob_paths`; blobs unknown to the metadata have none).
    /// `mounted`: a tierfs instance may serve the database right now.
    pub fn print(
        &self,
        out: &mut impl std::io::Write,
        mounted: bool,
        meta: Option<&dyn MetaStore>,
    ) -> std::io::Result<()> {
        if mounted {
            writeln!(
                out,
                "WARNING: the filesystem is mounted. Uploads, fetches, evictions and \
                 deletes in progress show up as differences below. Delete nothing \
                 based on this report; run fsck again after the unmount."
            )?;
        }
        let wasted = if mounted {
            "wasted space only if found again while unmounted; do not delete it now"
        } else {
            "wasted space; only valid while the filesystem is not mounted"
        };
        let l1_unmarked = format!("in L1 but not marked in L1 ({wasted})");
        let l2_unmarked = format!("in L2 but not marked in L2 ({wasted})");
        writeln!(out, "{} blobs known to the metadata", self.known)?;
        let sections = [
            ("in L1 but unknown to the metadata", &self.l1_unknown),
            ("in L2 but unknown to the metadata", &self.l2_unknown),
            ("marked in L1 but missing from L1", &self.l1_missing),
            ("marked in L2 but missing from L2", &self.l2_missing),
            ("in neither layer", &self.no_copy),
            (
                "with a dirty chunk that is not in L1 and no L1 file (data lost)",
                &self.dirty_lost,
            ),
            (
                "with a dirty chunk not marked in L1 whose L1 file has the newest data \
                 (the next mount marks it; do not delete the L1 file)",
                &self.dirty_unmarked,
            ),
            (l1_unmarked.as_str(), &self.l1_unmarked),
            (l2_unmarked.as_str(), &self.l2_unmarked),
            (
                "in L1 but not marked in L1, and L2 lacks some chunk \
                 (the L1 file may hold the only copy; keep it)",
                &self.l1_unmarked_keep,
            ),
            (
                "in L2 but not marked in L2, and L1 lacks some chunk \
                 (the L2 blob may hold the only copy; keep it)",
                &self.l2_unmarked_keep,
            ),
            (
                "with a corrupt chunk state (not compared with the stores)",
                &self.corrupt,
            ),
        ];
        for (what, ids) in sections {
            if ids.is_empty() {
                continue;
            }
            writeln!(out, "{} blobs {what}:", ids.len())?;
            for id in ids {
                let paths = meta
                    .and_then(|m| m.blob_paths(*id).ok())
                    .unwrap_or_default();
                if paths.is_empty() {
                    writeln!(out, "  {id}")?;
                } else {
                    let paths: Vec<String> =
                        paths.iter().map(|p| p.display().to_string()).collect();
                    writeln!(out, "  {id}  {}", paths.join(", "))?;
                }
            }
        }
        if self.is_clean() {
            writeln!(out, "no problems found")?;
        }
        Ok(())
    }
}

/// The blobs of the files reachable from the root.
struct Known {
    /// With their chunk state.
    maps: BTreeMap<BlobId, ChunkMap>,
    /// Those whose chunk state is corrupt.
    corrupt: BTreeSet<BlobId>,
}

impl Known {
    fn contains(&self, id: &BlobId) -> bool {
        self.maps.contains_key(id) || self.corrupt.contains(id)
    }
}

/// Collects the blob of every file reachable from the root, with its chunk
/// state. A database of schema version 1 has no chunk state: the metadata
/// derives the bits from the blob's flags then. A blob whose chunk state is
/// corrupt is noted and fsck goes on; any other error ends it.
fn known_blobs(meta: &dyn MetaStore) -> Result<Known> {
    let mut blobs = BTreeMap::new();
    let mut corrupt = BTreeSet::new();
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
                    if blobs.contains_key(&id) || corrupt.contains(&id) {
                        continue;
                    }
                    match meta.chunks(id) {
                        Ok(map) => {
                            blobs.insert(id, map);
                        }
                        Err(Error::Corrupt(_)) => {
                            corrupt.insert(id);
                        }
                        Err(e) => return Err(e),
                    }
                }
                FileKind::Symlink => {}
            }
        }
    }
    Ok(Known {
        maps: blobs,
        corrupt,
    })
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
        known: known.maps.len() + known.corrupt.len(),
        corrupt: known.corrupt.iter().copied().collect(),
        ..Report::default()
    };
    r.l1_unknown = in_l1
        .iter()
        .filter(|id| !known.contains(id))
        .copied()
        .collect();
    r.l2_unknown = in_l2
        .iter()
        .filter(|id| !known.contains(id))
        .copied()
        .collect();
    for (id, map) in &known.maps {
        let (l1_any, l2_any) = (map.l1.any(), map.l2.any());
        if l1_any && map.size > 0 && !in_l1.contains(id) {
            r.l1_missing.push(*id);
        }
        if l2_any && !in_l2.contains(id) {
            r.l2_missing.push(*id);
        }
        let in_l1_file = |i: u64| map.dirty.get(i) && in_l1.contains(id);
        if map.size > 0
            && (0..map.count()).any(|i| !map.l1.get(i) && !map.l2.get(i) && !in_l1_file(i))
        {
            r.no_copy.push(*id);
        }
        if (0..map.count()).any(|i| map.dirty.get(i) && !map.l1.get(i)) {
            if in_l1.contains(id) {
                r.dirty_unmarked.push(*id);
            } else {
                r.dirty_lost.push(*id);
            }
        }
        // An unmarked copy in one layer is wasted space only if the other
        // layer verifiably holds every chunk: by the bits and in its store.
        let all = |f: &dyn Fn(u64) -> bool| (0..map.count()).all(f);
        let l2_holds_all =
            map.size == 0 || (in_l2.contains(id) && all(&|i| map.l2.get(i) && !map.dirty.get(i)));
        let l1_holds_all =
            map.size == 0 || (in_l1.contains(id) && all(&|i| map.l1.get(i) || map.dirty.get(i)));
        if !l1_any && !map.dirty.any() && in_l1.contains(id) {
            if l2_holds_all {
                r.l1_unmarked.push(*id);
            } else {
                r.l1_unmarked_keep.push(*id);
            }
        }
        if !l2_any && in_l2.contains(id) {
            if l1_holds_all {
                r.l2_unmarked.push(*id);
            } else {
                r.l2_unmarked_keep.push(*id);
            }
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
        // Written and never uploaded, and no longer in L1.
        assert_eq!(r.dirty_lost, vec![gone_id]);
        assert!(!r.is_clean());
        let mut out = Vec::new();
        r.print(&mut out, false, Some(&m)).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains(&stray1.to_hex()));
        // Known blobs show the paths of their files.
        let line = text
            .lines()
            .find(|l| l.contains(&gone_id.to_hex()))
            .expect("a line of the blob without a copy");
        assert!(line.ends_with("  /gone"), "{line}");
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
        // The L2 blob may still have chunk 0: not wasted space.
        assert_eq!(r.l2_unmarked_keep, vec![gid]);
        assert!(r.l2_unmarked.is_empty());
    }

    #[test]
    fn a_dirty_chunk_out_of_l1_is_lost_data() {
        let d1 = tempfile::tempdir().unwrap();
        let d2 = tempfile::tempdir().unwrap();
        let l1 = LocalDirStore::new(d1.path()).unwrap();
        let l2 = LocalDirStore::new(d2.path()).unwrap();
        let m = SqliteMeta::open_in_memory(Policy::Tiered).unwrap();
        let chunk = tierfs_core::CHUNK_SIZE;
        let f = file(&m, ROOT_INO, "f");
        let id = m.blob_of(f).unwrap();
        m.record_write(id, 2 * chunk, std::time::SystemTime::now())
            .unwrap();
        // Chunk 0 has a copy in L2 but is dirty and out of L1: its current
        // bytes are gone, although some layer has the chunk.
        let mut map = m.chunks(id).unwrap();
        map.l2.fill(true);
        map.dirty.set(1, false);
        map.l1.set(0, false);
        m.write_chunks(id, &map, None).unwrap();
        put(&l2, id, b"full");
        let r = fsck(&m, &l1, Some(&l2)).unwrap();
        assert!(r.no_copy.is_empty());
        assert_eq!(r.dirty_lost, vec![id]);
        assert!(!r.is_clean());
    }

    #[test]
    fn a_dirty_chunk_out_of_l1_with_an_l1_file_is_not_wasted_space() {
        let d1 = tempfile::tempdir().unwrap();
        let d2 = tempfile::tempdir().unwrap();
        let l1 = LocalDirStore::new(d1.path()).unwrap();
        let l2 = LocalDirStore::new(d2.path()).unwrap();
        let m = SqliteMeta::open_in_memory(Policy::Tiered).unwrap();
        let chunk = tierfs_core::CHUNK_SIZE;
        let f = file(&m, ROOT_INO, "f");
        let id = m.blob_of(f).unwrap();
        m.record_write(id, 2 * chunk, std::time::SystemTime::now())
            .unwrap();
        // Out of L1 by its bits, dirty in chunk 1, and the L1 file is
        // there: a lost commit of the undo of an eviction. The L1 file has
        // the newest bytes of chunk 1.
        let mut map = m.chunks(id).unwrap();
        map.l2.fill(true);
        map.dirty.set(0, false);
        map.l1.fill(false);
        m.write_chunks(id, &map, None).unwrap();
        put(&l1, id, b"newest");
        put(&l2, id, b"older");
        let r = fsck(&m, &l1, Some(&l2)).unwrap();
        assert_eq!(r.dirty_unmarked, vec![id]);
        assert!(r.dirty_lost.is_empty());
        assert!(r.l1_unmarked.is_empty(), "not wasted space");
        assert!(!r.is_clean());
        let mut out = Vec::new();
        r.print(&mut out, false, None).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("do not delete the L1 file"), "{text}");
    }

    #[test]
    fn a_dirty_chunk_only_in_the_l1_file_is_not_in_neither_layer() {
        let d1 = tempfile::tempdir().unwrap();
        let d2 = tempfile::tempdir().unwrap();
        let l1 = LocalDirStore::new(d1.path()).unwrap();
        let l2 = LocalDirStore::new(d2.path()).unwrap();
        let m = SqliteMeta::open_in_memory(Policy::Tiered).unwrap();
        let chunk = tierfs_core::CHUNK_SIZE;
        let f = file(&m, ROOT_INO, "f");
        let id = m.blob_of(f).unwrap();
        m.record_write(id, 2 * chunk, std::time::SystemTime::now())
            .unwrap();
        // Chunk 1 was never uploaded, is dirty and lost its l1 bit; the L1
        // file has it.
        let mut map = m.chunks(id).unwrap();
        map.l2.set(0, true);
        map.dirty.set(0, false);
        map.l1.fill(false);
        m.write_chunks(id, &map, None).unwrap();
        put(&l1, id, b"newest");
        put(&l2, id, b"older");
        let r = fsck(&m, &l1, Some(&l2)).unwrap();
        assert_eq!(r.dirty_unmarked, vec![id]);
        assert!(r.no_copy.is_empty(), "{r:?}");
        // Without the L1 file the chunk is gone.
        l1.delete(id).unwrap();
        let r = fsck(&m, &l1, Some(&l2)).unwrap();
        assert_eq!(r.no_copy, vec![id]);
        assert_eq!(r.dirty_lost, vec![id]);
    }

    #[test]
    fn wasted_space_is_reported_as_valid_only_while_unmounted() {
        let r = Report {
            known: 2,
            l1_unmarked: vec![BlobId(1)],
            l2_unmarked: vec![BlobId(2)],
            ..Report::default()
        };
        let text = |mounted: bool| {
            let mut out = Vec::new();
            r.print(&mut out, mounted, None).unwrap();
            String::from_utf8(out).unwrap()
        };
        let unmounted = text(false);
        assert!(!unmounted.contains("WARNING"), "{unmounted}");
        for l in unmounted.lines().filter(|l| l.contains("wasted space")) {
            assert!(
                l.contains("only valid while the filesystem is not mounted"),
                "{l}"
            );
        }
        assert_eq!(unmounted.matches("only valid while").count(), 2);
        let mounted = text(true);
        assert!(
            mounted.starts_with("WARNING: the filesystem is mounted"),
            "{mounted}"
        );
        assert_eq!(mounted.matches("do not delete it now").count(), 2);
    }

    #[test]
    fn an_unmarked_copy_is_wasted_space_only_if_the_other_layer_has_every_chunk() {
        let d1 = tempfile::tempdir().unwrap();
        let d2 = tempfile::tempdir().unwrap();
        let l1 = LocalDirStore::new(d1.path()).unwrap();
        let l2 = LocalDirStore::new(d2.path()).unwrap();
        let m = SqliteMeta::open_in_memory(Policy::Tiered).unwrap();
        let clean = LayerUpdate {
            in_l1: Some(false),
            in_l2: Some(true),
            dirty: Some(false),
        };
        // Marked only in L2, but the L2 store lacks it: the unmarked L1
        // file is the only copy.
        let a = file(&m, ROOT_INO, "a");
        let a_id = m.blob_of(a).unwrap();
        m.record_write(a_id, 5, std::time::SystemTime::now())
            .unwrap();
        m.update_layers(a_id, clean).unwrap();
        put(&l1, a_id, b"aaaaa");
        // Marked only in L1, but the L1 store lacks it: the unmarked L2
        // blob is the only copy.
        let b = file(&m, ROOT_INO, "b");
        let b_id = m.blob_of(b).unwrap();
        m.record_write(b_id, 5, std::time::SystemTime::now())
            .unwrap();
        put(&l2, b_id, b"bbbbb");
        let r = fsck(&m, &l1, Some(&l2)).unwrap();
        assert_eq!(r.l2_missing, vec![a_id]);
        assert_eq!(r.l1_unmarked_keep, vec![a_id]);
        assert!(r.l1_unmarked.is_empty(), "{r:?}");
        assert_eq!(r.l1_missing, vec![b_id]);
        assert_eq!(r.l2_unmarked_keep, vec![b_id]);
        assert!(r.l2_unmarked.is_empty(), "{r:?}");
        let mut out = Vec::new();
        r.print(&mut out, false, None).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("may hold the only copy"), "{text}");
        // With the other layer complete, the unmarked copies are wasted.
        put(&l2, a_id, b"aaaaa");
        put(&l1, b_id, b"bbbbb");
        let r = fsck(&m, &l1, Some(&l2)).unwrap();
        assert_eq!(r.l1_unmarked, vec![a_id]);
        assert_eq!(r.l2_unmarked, vec![b_id]);
        assert!(r.l1_unmarked_keep.is_empty() && r.l2_unmarked_keep.is_empty());
    }

    /// Fails `chunks` of one blob with the error the function makes,
    /// delegates the rest that fsck uses.
    struct FailingChunks(SqliteMeta, BlobId, fn() -> Error);

    impl MetaStore for FailingChunks {
        fn readdir(&self, dir: Ino, offset: u64) -> Result<Vec<tierfs_core::DirEntry>> {
            self.0.readdir(dir, offset)
        }
        fn blob_of(&self, ino: Ino) -> Result<BlobId> {
            self.0.blob_of(ino)
        }
        fn blob(&self, id: BlobId) -> Result<tierfs_core::BlobState> {
            self.0.blob(id)
        }
        fn chunks(&self, id: BlobId) -> Result<ChunkMap> {
            if id == self.1 {
                return Err((self.2)());
            }
            self.0.chunks(id)
        }
        fn lookup(&self, _: Ino, _: &OsStr) -> Result<tierfs_core::Attr> {
            unimplemented!()
        }
        fn getattr(&self, _: Ino) -> Result<tierfs_core::Attr> {
            unimplemented!()
        }
        fn setattr(&self, _: Ino, _: &tierfs_core::SetAttr) -> Result<tierfs_core::Attr> {
            unimplemented!()
        }
        fn create(&self, _: Ino, _: &OsStr, _: &NewNode, _: Policy) -> Result<tierfs_core::Attr> {
            unimplemented!()
        }
        fn unlink(&self, _: Ino, _: &OsStr) -> Result<tierfs_core::Released> {
            unimplemented!()
        }
        fn rmdir(&self, _: Ino, _: &OsStr) -> Result<()> {
            unimplemented!()
        }
        fn rename(&self, _: Ino, _: &OsStr, _: Ino, _: &OsStr) -> Result<tierfs_core::Released> {
            unimplemented!()
        }
        fn link(&self, _: Ino, _: Ino, _: &OsStr) -> Result<tierfs_core::Attr> {
            unimplemented!()
        }
        fn readlink(&self, _: Ino) -> Result<std::path::PathBuf> {
            unimplemented!()
        }
        fn paths(&self, _: Ino) -> Result<Vec<std::path::PathBuf>> {
            unimplemented!()
        }
        fn retag(&self, _: Ino, _: &dyn tierfs_core::PolicyResolver) -> Result<()> {
            unimplemented!()
        }
        fn share_blob(&self, _: Ino, _: Ino) -> Result<tierfs_core::Released> {
            unimplemented!()
        }
        fn replace_blob(&self, _: Ino, _: BlobId, _: u64) -> Result<tierfs_core::Released> {
            unimplemented!()
        }
        fn update_layers(&self, _: BlobId, _: LayerUpdate) -> Result<()> {
            unimplemented!()
        }
        fn record_write(&self, _: BlobId, _: u64, _: std::time::SystemTime) -> Result<()> {
            unimplemented!()
        }
        fn record_access(&self, _: BlobId, _: std::time::SystemTime) -> Result<()> {
            unimplemented!()
        }
        fn upload_candidates(
            &self,
            _: std::time::SystemTime,
            _: usize,
        ) -> Result<Vec<tierfs_core::BlobState>> {
            unimplemented!()
        }
        fn eviction_candidates(&self, _: usize) -> Result<Vec<tierfs_core::BlobState>> {
            unimplemented!()
        }
        fn l1_bytes(&self) -> Result<u64> {
            unimplemented!()
        }
        fn set_reservation(&self, _: BlobId, _: u64) -> Result<()> {
            unimplemented!()
        }
        fn set_reservation_if(&self, _: BlobId, _: u64, _: u64) -> Result<bool> {
            unimplemented!()
        }
        fn reservation(&self, _: BlobId) -> Result<u64> {
            unimplemented!()
        }
        fn reservations(&self) -> Result<Vec<(BlobId, u64)>> {
            unimplemented!()
        }
    }

    #[test]
    fn an_error_reading_the_chunk_state_ends_fsck() {
        let d1 = tempfile::tempdir().unwrap();
        let l1 = LocalDirStore::new(d1.path()).unwrap();
        let m = SqliteMeta::open_in_memory(Policy::Tiered).unwrap();
        let f = file(&m, ROOT_INO, "f");
        let id = m.blob_of(f).unwrap();
        let r = fsck(
            &FailingChunks(m, id, || Error::Other("injected".into())),
            &l1,
            None,
        );
        assert!(matches!(r, Err(Error::Other(_))), "{r:?}");
    }

    #[test]
    fn a_corrupt_chunk_state_is_reported_and_fsck_goes_on() {
        let d1 = tempfile::tempdir().unwrap();
        let l1 = LocalDirStore::new(d1.path()).unwrap();
        let m = SqliteMeta::open_in_memory(Policy::Tiered).unwrap();
        let bad = m.blob_of(file(&m, ROOT_INO, "bad")).unwrap();
        let ok = m.blob_of(file(&m, ROOT_INO, "ok")).unwrap();
        put(&l1, bad, b"x");
        put(&l1, ok, b"y");
        m.record_write(ok, 1, std::time::SystemTime::now()).unwrap();
        let r = fsck(
            &FailingChunks(m, bad, || Error::Corrupt("too large".into())),
            &l1,
            None,
        )
        .unwrap();
        assert_eq!(r.known, 2);
        assert_eq!(r.corrupt, vec![bad]);
        assert!(r.l1_unknown.is_empty(), "a corrupt blob is still known");
        assert!(!r.is_clean());
        let mut out = Vec::new();
        r.print(&mut out, false, None).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("corrupt chunk state"), "{text}");
        assert!(text.contains(&bad.to_string()), "{text}");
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
