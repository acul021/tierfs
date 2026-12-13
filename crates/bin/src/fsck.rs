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
//! For the clean chunks of a blob in L2, it also checks that the L2 file
//! holds every slot that the metadata says was uploaded with data (the
//! `data` bits of `tierfs_core::ChunkMap`): a hole there means L2 lost
//! data that it had confirmed with a sync. The check asks the filesystem
//! of L2 for holes (`SEEK_HOLE`), one call per run of such slots, and reads
//! nothing. A filesystem that does not report holes shows none. In the
//! plain layout a filesystem may also store blocks of zeros inside a slot
//! with data as holes (ZFS with compression and a record size below
//! 64 KiB does): a run with a hole is then checked slot by slot, and only
//! a slot that is a hole from end to end (or past the end of the file)
//! counts. It finds no stale or foreign bytes in L2, only holes: the
//! metadata keeps no digest of the chunks since schema 3, and tierfs is
//! the only writer of L2.
//!
//! It opens the database read-only and changes nothing, so it is safe to
//! run while the filesystem is mounted. Its results are only exact while it
//! is not: uploads, fetches, evictions and deletions in progress show up as
//! transient differences. A copy listed as wasted space may be one that a
//! fetch or upload in progress is about to mark, so the report says so on
//! those lines, and warns at the top when the filesystem is mounted.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use tierfs_core::{
    BlobFile, BlobId, BlobStore, ChunkMap, Error, FileKind, Ino, MetaStore, Result, ROOT_INO,
    SLOT_SIZE,
};
use tierfs_store::LocalDirStore;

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
    /// of version 1, or a chunk bitmap whose length does not match the
    /// blob's size). Not compared with the stores.
    pub corrupt: Vec<BlobId>,
    /// Blobs with a clean chunk whose `data` bits say a slot was uploaded
    /// with data, while the L2 file has a hole there or ends before it.
    /// Reads of the slot from L2 fail with `EIO`. L2 lost data it had
    /// confirmed with a sync; the L1 copy, if the chunk is still there,
    /// may be the only one.
    pub l2_data_holes: Vec<BlobId>,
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
            && self.l2_data_holes.is_empty()
    }

    /// Writes the report as text, one problem per line: the blob id and,
    /// with `meta`, the paths of the files that use it
    /// (`MetaStore::blob_paths`; blobs unknown to the metadata have none).
    /// `mounted`: a tierfs instance may serve the database right now.
    /// `files` gives the path of a blob's file in a store: the lines of
    /// blobs whose store copy is unknown or surplus show it, so that the
    /// store file, not a file of the filesystem, is what a cleanup removes.
    pub fn print(
        &self,
        out: &mut impl std::io::Write,
        mounted: bool,
        meta: Option<&dyn MetaStore>,
        files: Option<&StoreFiles<'_>>,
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
        let surplus = |layer: &str| {
            format!(
                "in {layer} but not marked in {layer}: the {layer} blob file shown is a \
                 surplus copy ({wasted}). The files of the filesystem that use the blob \
                 are fine; do not delete them"
            )
        };
        let l1_unmarked = surplus("L1");
        let l2_unmarked = surplus("L2");
        writeln!(out, "{} blobs known to the metadata", self.known)?;
        use Show::{Paths, StoreFile, Surplus};
        let sections = [
            (
                "in L1 but unknown to the metadata",
                &self.l1_unknown,
                StoreFile(Layer::L1),
            ),
            (
                "in L2 but unknown to the metadata",
                &self.l2_unknown,
                StoreFile(Layer::L2),
            ),
            ("marked in L1 but missing from L1", &self.l1_missing, Paths),
            ("marked in L2 but missing from L2", &self.l2_missing, Paths),
            ("in neither layer", &self.no_copy, Paths),
            (
                "with a dirty chunk that is not in L1 and no L1 file (data lost)",
                &self.dirty_lost,
                Paths,
            ),
            (
                "with a dirty chunk not marked in L1 whose L1 file has the newest data \
                 (the next mount marks it; do not delete the L1 file)",
                &self.dirty_unmarked,
                Paths,
            ),
            (l1_unmarked.as_str(), &self.l1_unmarked, Surplus(Layer::L1)),
            (l2_unmarked.as_str(), &self.l2_unmarked, Surplus(Layer::L2)),
            (
                "in L1 but not marked in L1, and L2 lacks some chunk \
                 (the L1 file may hold the only copy; keep it)",
                &self.l1_unmarked_keep,
                Paths,
            ),
            (
                "in L2 but not marked in L2, and L1 lacks some chunk \
                 (the L2 blob may hold the only copy; keep it)",
                &self.l2_unmarked_keep,
                Paths,
            ),
            (
                "with a corrupt chunk state (not compared with the stores)",
                &self.corrupt,
                Paths,
            ),
            (
                "with slots uploaded with data that the L2 file lacks \
                 (L2 lost data; reads of them fail with EIO)",
                &self.l2_data_holes,
                Paths,
            ),
        ];
        for (what, ids, show) in sections {
            if ids.is_empty() {
                continue;
            }
            writeln!(out, "{} blobs {what}:", ids.len())?;
            for id in ids {
                let paths: Vec<String> = meta
                    .and_then(|m| m.blob_paths(*id).ok())
                    .unwrap_or_default()
                    .iter()
                    .map(|p| p.display().to_string())
                    .collect();
                let file = |layer| {
                    files
                        .and_then(|f| f.path(layer, *id))
                        .map(|p| p.display().to_string())
                };
                let line = match (show, paths.is_empty()) {
                    (Paths, true) => format!("  {id}"),
                    (Paths, false) => format!("  {id}  {}", paths.join(", ")),
                    (StoreFile(layer) | Surplus(layer), _) => {
                        let mut line = format!("  {id}");
                        if let Some(f) = file(layer) {
                            let kind = if matches!(show, Surplus(_)) {
                                "surplus blob file"
                            } else {
                                "blob file"
                            };
                            line.push_str(&format!("  {kind} {f}"));
                        }
                        if !paths.is_empty() {
                            line.push_str(&format!(
                                "  (used by {}; keep these files)",
                                paths.join(", ")
                            ));
                        }
                        line
                    }
                };
                writeln!(out, "{line}")?;
            }
        }
        if self.is_clean() {
            writeln!(out, "no problems found")?;
        }
        Ok(())
    }
}

/// A layer of the stores.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Layer {
    L1,
    L2,
}

/// What a line of `Report::print` shows after the blob id.
#[derive(Clone, Copy)]
enum Show {
    /// The paths of the files that use the blob.
    Paths,
    /// The blob's file in the store of the layer.
    StoreFile(Layer),
    /// The blob's file in the store of the layer, a surplus copy, and the
    /// paths of the files that use the blob.
    Surplus(Layer),
}

/// The stores, for the paths of their blob files in `Report::print`.
pub struct StoreFiles<'a> {
    pub l1: &'a LocalDirStore,
    pub l2: Option<&'a LocalDirStore>,
}

impl StoreFiles<'_> {
    fn path(&self, layer: Layer, id: BlobId) -> Option<std::path::PathBuf> {
        match layer {
            Layer::L1 => Some(self.l1.blob_path(id)),
            Layer::L2 => self.l2.map(|s| s.blob_path(id)),
        }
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

/// How the files of a store lay out the slots of a blob, for the check of
/// the `data` bits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format {
    /// Slot `s` at byte `s * 64 KiB`.
    Plain,
    /// The format of `tierfs_crypt`: a header, then one frame per slot.
    Encrypted,
}

/// The byte range of the slots `a..b` of a blob of `size` bytes in its
/// store file of `format`.
fn slot_bytes(format: Format, a: u64, b: u64, size: u64) -> (u64, u64) {
    use tierfs_crypt::{HEADER_SIZE, OVERHEAD, SLOT_SIZE as FRAME};
    let plain_end = |s: u64| ((s + 1) * SLOT_SIZE).min(size);
    match format {
        Format::Plain => (a * SLOT_SIZE, plain_end(b - 1)),
        Format::Encrypted => {
            let last = b - 1;
            let stored = plain_end(last) - last * SLOT_SIZE + OVERHEAD;
            (HEADER_SIZE + a * FRAME, HEADER_SIZE + last * FRAME + stored)
        }
    }
}

/// True if the L2 file of the blob with chunk map `map` has a hole in (or
/// ends before the end of) a run of slots that the map says hold data.
///
/// In the plain layout a slot counts as lost only if all of it is a hole:
/// a filesystem may store blocks of zeros inside a slot with data as holes
/// (ZFS with compression and records smaller than a slot does). The
/// encrypted layout has no runs of zeros inside a stored slot.
fn lacks_data(file: &dyn BlobFile, map: &ChunkMap, format: Format) -> Result<bool> {
    let n = map.data.len();
    let mut s = 0;
    while s < n {
        if !map.expects_data(s) {
            s += 1;
            continue;
        }
        let a = s;
        while s < n && map.expects_data(s) {
            s += 1;
        }
        let (start, end) = slot_bytes(format, a, s, map.size);
        if !file.has_hole(start, end - start)? {
            continue;
        }
        if format == Format::Encrypted || file.len()? < end {
            return Ok(true);
        }
        // Some slot of the run must be a hole from end to end.
        for t in a..s {
            let (x, y) = slot_bytes(format, t, t + 1, map.size);
            if !file.has_data(x, y - x)? {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// Compares the stores with the metadata. `l2` is `None` without an L2;
/// `format` is the layout of its files.
pub fn fsck(
    meta: &dyn MetaStore,
    l1: &dyn BlobStore,
    l2: Option<(&dyn BlobStore, Format)>,
) -> Result<Report> {
    let known = known_blobs(meta)?;
    let in_l1 = listed(l1)?;
    let in_l2 = match l2 {
        Some((s, _)) => listed(s)?,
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
        if let (Some((store, format)), true) = (l2, in_l2.contains(id) && map.data.any()) {
            // A blob deleted since the listing is gone, not lacking data.
            match store.open(*id, false) {
                Ok(f) => {
                    if lacks_data(&*f, map, format)? {
                        r.l2_data_holes.push(*id);
                    }
                }
                Err(Error::NotFound) => {}
                Err(e) => return Err(e),
            }
        }
    }
    Ok(r)
}

/// How the database compares with the copy of its older version that the
/// last migration made (`<db>.v2.bak` or `<db>.v1.bak`). A rollback to the
/// copy is safe only if every blob has the same size and chunk state in
/// both, and every inode reachable from the root the same entries and
/// attributes: an older binary takes a punched chunk for data in L1 (a
/// version 1 one), lacks the slot bits of uploads since (a version 2
/// one), takes a blob written since for clean, and so on; and the copy
/// lacks every file, directory and link created, renamed or changed since.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Rollback {
    /// Blobs whose size or chunk state differs from the copy (written,
    /// uploaded, evicted or punched since the upgrade), or is corrupt in
    /// either.
    pub changed: Vec<BlobId>,
    /// Blobs the copy does not have: files created since the upgrade.
    /// After a rollback their store files would hold the only copy of
    /// their data.
    pub added: Vec<BlobId>,
    /// Blobs of the copy the database no longer has: files deleted since
    /// the upgrade, whose data may be gone.
    pub removed: Vec<BlobId>,
    /// Inodes reachable from the root in one of the two but not the other,
    /// or with other directory entries, kind, size, mode, owner, mtime,
    /// link target or blob: files, directories and links created,
    /// removed, renamed or changed since the upgrade. A rename counts the
    /// directories whose entries changed.
    pub inodes: Vec<Ino>,
}

impl Rollback {
    /// True if restoring the copy loses nothing and misleads nothing: no
    /// blob and no inode differs from the copy.
    pub fn is_safe(&self) -> bool {
        self.changed.is_empty()
            && self.added.is_empty()
            && self.removed.is_empty()
            && self.inodes.is_empty()
    }

    /// Writes one paragraph about a rollback to `copy`.
    pub fn print(
        &self,
        out: &mut impl std::io::Write,
        copy: &std::path::Path,
        mounted: bool,
    ) -> std::io::Result<()> {
        let when = if mounted {
            " (only valid while the filesystem is not mounted)"
        } else {
            ""
        };
        if self.is_safe() {
            writeln!(
                out,
                "rollback of the database to {}: safe now{when}. Every blob has the size \
                 and chunk state of the copy, and every file, directory and link its \
                 entries and attributes. Check again right before a rollback.",
                copy.display()
            )
        } else {
            writeln!(
                out,
                "rollback of the database to {}: NOT safe{when}. Since the upgrade {} blobs \
                 changed (written, uploaded, evicted or chunks punched), {} are new (files \
                 created since, whose store files would hold the only copy of their data) \
                 and {} are gone; {} inodes differ (files, directories or links created, \
                 removed, renamed or with other attributes). Keep the migrated database; \
                 see Rollback in the README.",
                copy.display(),
                self.changed.len(),
                self.added.len(),
                self.removed.len(),
                self.inodes.len()
            )
        }
    }
}

/// Compares the blobs and the inodes of `meta` with those of `copy`, the
/// copy of the database from before its last migration. A blob uploaded
/// before the migration has no slot bits in either (its chunks are
/// unchecked), so it compares equal while nothing changed it.
pub fn rollback_check(meta: &dyn MetaStore, copy: &dyn MetaStore) -> Result<Rollback> {
    let now = known_blobs(meta)?;
    let then = known_blobs(copy)?;
    let ids = |k: &Known| -> BTreeSet<BlobId> {
        k.maps.keys().chain(k.corrupt.iter()).copied().collect()
    };
    let (now_ids, then_ids) = (ids(&now), ids(&then));
    let mut r = Rollback::default();
    for id in &now_ids {
        if !then_ids.contains(id) {
            r.added.push(*id);
        } else if !now.maps.contains_key(id) || now.maps.get(id) != then.maps.get(id) {
            r.changed.push(*id);
        }
    }
    r.removed = then_ids.difference(&now_ids).copied().collect();
    let (now, then) = (inodes(meta)?, inodes(copy)?);
    let all: BTreeSet<Ino> = now.keys().chain(then.keys()).copied().collect();
    r.inodes = all
        .into_iter()
        .filter(|ino| now.get(ino) != then.get(ino))
        .collect();
    Ok(r)
}

/// What a rollback check compares of an inode. Leaves out the access and
/// change times, which reads and the compared changes themselves move,
/// and the policy, which the daemon sets from its configuration.
#[derive(Debug, PartialEq, Eq)]
struct InodeState {
    kind: FileKind,
    size: u64,
    perm: u16,
    uid: u32,
    gid: u32,
    mtime: std::time::SystemTime,
    target: Option<std::path::PathBuf>,
    blob: Option<BlobId>,
    /// The entries of a directory, by name.
    entries: Vec<(std::ffi::OsString, Ino)>,
}

/// The state of every inode reachable from the root.
fn inodes(meta: &dyn MetaStore) -> Result<BTreeMap<Ino, InodeState>> {
    let mut out = BTreeMap::new();
    let mut stack = vec![ROOT_INO];
    while let Some(ino) = stack.pop() {
        if out.contains_key(&ino) {
            continue;
        }
        let a = meta.getattr(ino)?;
        let mut entries = Vec::new();
        let (mut target, mut blob) = (None, None);
        match a.kind {
            FileKind::Dir => {
                for e in meta.readdir(ino, 0)? {
                    stack.push(e.ino);
                    entries.push((e.name, e.ino));
                }
            }
            FileKind::File => blob = Some(meta.blob_of(ino)?),
            FileKind::Symlink => target = Some(meta.readlink(ino)?),
        }
        out.insert(
            ino,
            InodeState {
                kind: a.kind,
                size: a.size,
                perm: a.perm,
                uid: a.uid,
                gid: a.gid,
                mtime: a.mtime,
                target,
                blob,
                entries,
            },
        );
    }
    Ok(out)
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

        let r = fsck(&m, &l1, Some((&l2, Format::Plain))).unwrap();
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
        r.print(&mut out, false, Some(&m), None).unwrap();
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
        let r = fsck(&m, &l1, Some((&l2, Format::Plain))).unwrap();
        assert!(r.is_clean(), "{r:?}");
        // A chunk in neither layer is lost data.
        map.l2.set(0, false);
        m.write_chunks(gid, &map, None).unwrap();
        let r = fsck(&m, &l1, Some((&l2, Format::Plain))).unwrap();
        assert_eq!(r.no_copy, vec![gid]);
        // The L2 blob may still have chunk 0: not wasted space.
        assert_eq!(r.l2_unmarked_keep, vec![gid]);
        assert!(r.l2_unmarked.is_empty());
    }

    /// Clean chunks whose slot bits claim data that the L2 file lacks: a
    /// hole in it, or an end before the slot. Plain and encrypted layouts.
    #[test]
    fn slots_with_data_that_l2_lacks_are_reported() {
        let slot = SLOT_SIZE as usize;
        for format in [Format::Plain, Format::Encrypted] {
            let d1 = tempfile::tempdir().unwrap();
            let d2 = tempfile::tempdir().unwrap();
            let l1 = LocalDirStore::new(d1.path()).unwrap();
            let l2 = LocalDirStore::new(d2.path()).unwrap();
            let m = SqliteMeta::open_in_memory(Policy::Tiered).unwrap();
            let f = file(&m, ROOT_INO, "f");
            let id = m.blob_of(f).unwrap();
            let size = 4 * SLOT_SIZE + 100;
            m.record_write(id, size, std::time::SystemTime::now())
                .unwrap();
            let mut map = m.chunks(id).unwrap();
            map.l2.fill(true);
            map.dirty.fill(false);
            // Slots 0, 1 and the short last slot 4 hold data; 2 and 3 not.
            for s in [0, 1, 4] {
                map.data.set(s, true);
            }
            m.write_chunks_slots(id, &map, &[0]).unwrap();
            put(&l1, id, b"x");
            // The file of the store, with data where the bits say.
            let (a, b) = slot_bytes(format, 0, 2, size);
            let (c, d) = slot_bytes(format, 4, 5, size);
            let mut good = vec![0u8; d as usize];
            good[a as usize..b as usize].fill(1);
            good[c as usize..d as usize].fill(1);
            let sparse = |data: &[u8]| {
                // Only the runs of non-zero bytes are written: the rest
                // stays a hole.
                let f = l2.create(id).unwrap();
                f.set_len(data.len() as u64).unwrap();
                for (off, piece) in data.chunks(slot).enumerate() {
                    if piece.iter().any(|&x| x != 0) {
                        f.write_at(piece, (off * slot) as u64).unwrap();
                    }
                }
                f.sync().unwrap();
                drop(f);
                l2.commit(id).unwrap();
            };
            sparse(&good);
            let r = fsck(&m, &l1, Some((&l2, format))).unwrap();
            assert!(r.l2_data_holes.is_empty(), "{format:?}: {r:?}");
            // The file ends before the last slot.
            sparse(&good[..c as usize]);
            let r = fsck(&m, &l1, Some((&l2, format))).unwrap();
            assert_eq!(r.l2_data_holes, vec![id], "{format:?}");
            // A hole in slot 1, if the filesystem reports holes.
            let mut lost = good.clone();
            lost[(b as usize - slot)..b as usize].fill(0);
            sparse(&lost);
            let f = l2.open(id, false).unwrap();
            if f.has_hole(0, d).unwrap() && !f.has_hole(d, 0).unwrap() {
                let r = fsck(&m, &l1, Some((&l2, format))).unwrap();
                assert_eq!(r.l2_data_holes, vec![id], "{format:?}");
            }
            drop(f);
            if format == Format::Encrypted {
                continue;
            }
            // Slot 1 with data only in its first and last 4 KiB, the rest
            // a hole: the filesystem made holes of zero blocks, the slot
            // is not lost.
            let blk = 4096;
            let mut partial = good.clone();
            partial[(a as usize + slot + blk)..(a as usize + 2 * slot - blk)].fill(0);
            let f = l2.create(id).unwrap();
            f.set_len(partial.len() as u64).unwrap();
            for (off, piece) in partial.chunks(blk).enumerate() {
                if piece.iter().any(|&x| x != 0) {
                    f.write_at(piece, (off * blk) as u64).unwrap();
                }
            }
            f.sync().unwrap();
            drop(f);
            l2.commit(id).unwrap();
            let f = l2.open(id, false).unwrap();
            let inner = (a as usize + slot + blk) as u64;
            if f.has_hole(inner, (slot - 2 * blk) as u64).unwrap() {
                let r = fsck(&m, &l1, Some((&l2, format))).unwrap();
                assert!(r.l2_data_holes.is_empty(), "{r:?}");
            }
        }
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
        let r = fsck(&m, &l1, Some((&l2, Format::Plain))).unwrap();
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
        let r = fsck(&m, &l1, Some((&l2, Format::Plain))).unwrap();
        assert_eq!(r.dirty_unmarked, vec![id]);
        assert!(r.dirty_lost.is_empty());
        assert!(r.l1_unmarked.is_empty(), "not wasted space");
        assert!(!r.is_clean());
        let mut out = Vec::new();
        r.print(&mut out, false, None, None).unwrap();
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
        let r = fsck(&m, &l1, Some((&l2, Format::Plain))).unwrap();
        assert_eq!(r.dirty_unmarked, vec![id]);
        assert!(r.no_copy.is_empty(), "{r:?}");
        // Without the L1 file the chunk is gone.
        l1.delete(id).unwrap();
        let r = fsck(&m, &l1, Some((&l2, Format::Plain))).unwrap();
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
            r.print(&mut out, mounted, None, None).unwrap();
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
        let r = fsck(&m, &l1, Some((&l2, Format::Plain))).unwrap();
        assert_eq!(r.l2_missing, vec![a_id]);
        assert_eq!(r.l1_unmarked_keep, vec![a_id]);
        assert!(r.l1_unmarked.is_empty(), "{r:?}");
        assert_eq!(r.l1_missing, vec![b_id]);
        assert_eq!(r.l2_unmarked_keep, vec![b_id]);
        assert!(r.l2_unmarked.is_empty(), "{r:?}");
        let mut out = Vec::new();
        r.print(&mut out, false, None, None).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("may hold the only copy"), "{text}");
        // With the other layer complete, the unmarked copies are wasted.
        put(&l2, a_id, b"aaaaa");
        put(&l1, b_id, b"bbbbb");
        let r = fsck(&m, &l1, Some((&l2, Format::Plain))).unwrap();
        assert_eq!(r.l1_unmarked, vec![a_id]);
        assert_eq!(r.l2_unmarked, vec![b_id]);
        assert!(r.l1_unmarked_keep.is_empty() && r.l2_unmarked_keep.is_empty());
        // The lines name the surplus store file, and the files of the
        // filesystem only as ones to keep.
        let files = StoreFiles {
            l1: &l1,
            l2: Some(&l2),
        };
        let mut out = Vec::new();
        r.print(&mut out, false, Some(&m), Some(&files)).unwrap();
        let text = String::from_utf8(out).unwrap();
        let line = |id: BlobId| {
            text.lines()
                .find(|l| l.starts_with(&format!("  {id}")))
                .unwrap_or_else(|| panic!("no line of {id}: {text}"))
                .to_string()
        };
        let a_file = l1.blob_path(a_id).display().to_string();
        let b_file = l2.blob_path(b_id).display().to_string();
        assert!(a_file.starts_with(&d1.path().display().to_string()));
        assert_eq!(
            line(a_id),
            format!("  {a_id}  surplus blob file {a_file}  (used by /a; keep these files)")
        );
        assert_eq!(
            line(b_id),
            format!("  {b_id}  surplus blob file {b_file}  (used by /b; keep these files)")
        );
        assert_eq!(
            text.matches("are fine; do not delete them").count(),
            2,
            "{text}"
        );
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
        fn eviction_candidates(
            &self,
            _: Option<(std::time::SystemTime, BlobId)>,
            _: usize,
        ) -> Result<Vec<tierfs_core::BlobState>> {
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
        r.print(&mut out, false, None, None).unwrap();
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

    #[test]
    fn a_rollback_is_safe_only_while_every_blob_matches_the_copy() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.sqlite");
        let chunk = tierfs_core::CHUNK_SIZE;
        let (a, b) = {
            let m = SqliteMeta::open(&db, Policy::Tiered).unwrap();
            // a: clean, in both layers, three chunks.
            let a = m.blob_of(file(&m, ROOT_INO, "a")).unwrap();
            m.record_write(a, 3 * chunk, std::time::SystemTime::now())
                .unwrap();
            let mut map = m.chunks(a).unwrap();
            map.l2.fill(true);
            map.dirty.fill(false);
            m.write_chunks(a, &map, None).unwrap();
            let b = m.blob_of(file(&m, ROOT_INO, "b")).unwrap();
            m.record_write(b, 5, std::time::SystemTime::now()).unwrap();
            (a, b)
        };
        let copy_path = dir.path().join("copy.sqlite");
        std::fs::copy(&db, &copy_path).unwrap();
        let copy = SqliteMeta::open_read_only(&copy_path).unwrap();
        let m = SqliteMeta::open(&db, Policy::Tiered).unwrap();
        let r = rollback_check(&m, &copy).unwrap();
        assert!(r.is_safe(), "{r:?}");
        let mut out = Vec::new();
        r.print(&mut out, &copy_path, false).unwrap();
        assert!(String::from_utf8(out).unwrap().contains(": safe now"));

        // A punched chunk, a new file and a deleted one.
        let mut map = m.chunks(a).unwrap();
        map.l1.set(0, false);
        m.write_chunks(a, &map, None).unwrap();
        let c_ino = file(&m, ROOT_INO, "c");
        let c = m.blob_of(c_ino).unwrap();
        let b_ino = m.lookup(ROOT_INO, OsStr::new("b")).unwrap().ino;
        m.unlink(ROOT_INO, OsStr::new("b")).unwrap();
        let r = rollback_check(&m, &copy).unwrap();
        assert_eq!(
            r,
            Rollback {
                changed: vec![a],
                added: vec![c],
                removed: vec![b],
                // The root, whose entries changed, and the two files.
                inodes: vec![ROOT_INO, b_ino, c_ino],
            }
        );
        assert!(!r.is_safe());
        let mut out = Vec::new();
        r.print(&mut out, &copy_path, true).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("NOT safe (only valid while"), "{text}");
        assert!(text.contains("1 blobs changed"), "{text}");

        // Brought back into L1, a is as it was; written, it is not.
        map.l1.set(0, true);
        m.write_chunks(a, &map, None).unwrap();
        assert!(rollback_check(&m, &copy).unwrap().changed.is_empty());
        m.record_write(a, 3 * chunk, std::time::SystemTime::now())
            .unwrap();
        assert_eq!(rollback_check(&m, &copy).unwrap().changed, vec![a]);
    }
}
