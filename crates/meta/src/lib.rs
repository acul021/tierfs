//! SQLite implementation of [`MetaStore`].
//!
//! One SQLite database holds three tables:
//!
//! - `inodes`: one row per file, directory or symlink, with its attributes,
//!   its effective policy, and for files the id of its blob.
//! - `dentries`: one row per name, `(parent, name) -> ino`. A file with hard
//!   links has several rows; a directory has exactly one (the root has none).
//! - `blobs`: one row per blob with its size, layer flags, timestamps, and
//!   the bytes a `fallocate` reserved for it (`reserved`, see
//!   [`MetaStore::set_reservation`]). The reservation is deleted with the row.
//!   The row also holds the chunk state ([`ChunkMap`]): the geometry
//!   (`chunk_size`, `chunk_offset`) and one bitmap each for `l1`, `l2` and
//!   `dirty` (`chunk_l1`, `chunk_l2`, `chunk_dirty`, little-endian bytes).
//!   One more bitmap, `chunk_unchecked`, marks the chunks whose slot bits
//!   are unknown (uploaded before schema version 3).
//!   The table `chunk_slots` holds per chunk the `data` bits of its 64 KiB
//!   slots (see [`ChunkMap`] and [`MetaStore::write_chunks_slots`]): an
//!   integer for chunks of at most 64 slots, a little-endian blob for
//!   larger ones. A chunk without a row has no `data` bit. Its rows go with
//!   the blob row. A size change drops the rows of chunks past the end and
//!   the bits of the boundary chunk past the shorter length, and a change
//!   of the geometry moves the stored bits to the new chunk indices; both
//!   work from the stored rows, not from the map being written. A separate table, so
//!   the frequent updates of the bits do not rewrite the slot bits, and a
//!   sync point updates one small row per chunk.
//!   The table `geometry_hints` is empty: it is reserved for chunk
//!   geometries that a later version takes from hints by path.
//!   The layer flags `in_l1`, `in_l2` and `dirty`, and the helper columns
//!   `l1_part` (some but not all chunks in L1), `punchable` (bytes of
//!   chunks that may be punched out of L1), `l1_size` (bytes the L1 file
//!   holds: the chunks with the `l1` bit and the dirty ones, see
//!   `ChunkMap::l1_bytes`) and `dirty_chunks` (number of dirty chunks), are
//!   derived from
//!   the bitmaps
//!   whenever they change, so the queries stay plain column filters.
//!
//! Every change of the bits goes through one function (`store_map`) and
//! the transitions of [`ChunkMap`]: `update_layers` applies a whole-blob
//! change to every chunk, `record_write` and `setattr` resize the bitmaps
//! (and `record_write` marks every chunk in L1 dirty), and `write_chunks`
//! stores the bits the tier engine computed. `store_map` also gives the
//! inodes of the blob its size, so they follow every size change of the
//! blob, also one that a later persist of the bits carries.
//!
//! Inodes carry an `early` flag next to their policy: an inode with a path
//! under a rule with `upload_early` (`PolicyResolver::upload_early_for`)
//! and no path that is pinned without the option (hard links). `retag`
//! maintains it like the policy.
//!
//! `refs` and `pinned_refs` of a blob are not stored. They are computed from
//! `inodes` with an index on `(blob, policy)`, so no counter can drift.
//! A blob row is deleted in the same transaction that drops its last
//! reference, and its id is returned in [`Released::orphaned`].
//!
//! All access goes through one `Mutex<Connection>`. Every trait method is one
//! transaction.
//!
//! Durability. The database runs in WAL mode with `synchronous = NORMAL`: a
//! commit is atomic and survives a crash of the process, but the last
//! commits before a power failure may be lost. That is fine for most
//! changes (a lost access time, a lost write record of a file that is
//! dirty anyway). It is not for the chunk transitions that the stores act
//! on right after the commit: a chunk that becomes dirty (the data write
//! into L1 follows), a chunk that becomes clean (it may be punched or
//! evicted next, and its slot bits describe the new L2 bytes), and a chunk
//! that leaves L1 (the hole punch or the delete of the L1 file follows).
//! Two more: a dirty chunk that comes back into L1 (`restore_l1`, the undo
//! of an eviction that a write overlapped: lost, it would leave the only
//! current copy of the chunk unmarked), and a shrink (a chunk upload may
//! cut the L2 blob to the new length right after, and clean chunks past it
//! must not survive in the metadata). A write of the chunk bits with such a
//! transition (`durable_change`) commits with `synchronous = FULL`, so it
//! is on disk before the call returns. A growth that marks the chunk at the
//! old end dirty is durable for that reason. Writes that only grow the file
//! inside dirty chunks, touch times or bring clean chunks back into L1 keep
//! the cheap commit, and so does `record_write`. A chunk transition happens
//! at most three times per chunk and upload cycle (dirty, clean, punched),
//! not per write. Each
//! costs one sync of the WAL file: on an NVMe SSD with ext4 a commit of the
//! bits took about 1 ms with FULL against 0.1 ms with NORMAL, so a file
//! written at 100 MB/s spends about 25 ms per second of writing on the
//! dirty marks (one per 4 MiB chunk), and the upload workers and the
//! evictor about as much each on theirs. [`MetaStore::make_durable`] (the
//! `fsync` of a file) syncs the WAL file if a commit with `NORMAL` came
//! after the last durable commit or WAL sync (about 0.5 ms), and does
//! nothing otherwise. Namespace changes (`unlink`, `rename`, `share_blob`,
//! `replace_blob`) commit with `NORMAL` as well. The engine calls
//! `make_durable` before it deletes the files of a blob they orphaned
//! (`Released::orphaned`): otherwise a power failure could undo the change
//! and leave a name pointing at a deleted blob. `fsyncdir` calls it too.
//!
//! `record_access` buffers timestamps in memory and writes them at most
//! every [`ACCESS_FLUSH_INTERVAL`], before the eviction query, on [`SqliteMeta::flush`], and on drop. A crash loses at
//! most that interval of access times, which only affects LRU order.
//!
//! Known gap: an inode is deleted when its last name is unlinked, even if the
//! kernel still has it open. POSIX keeps such an inode alive until release.
//! The draft does not track open handles here, so a caller that keeps reading
//! an unlinked file through an open handle must hold on to the blob itself.

use std::collections::{HashMap, HashSet, VecDeque};
use std::ffi::{OsStr, OsString};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rusqlite::{params, Connection, ErrorCode, OpenFlags, OptionalExtension, TransactionBehavior};
use tierfs_core::{
    slot_count, Attr, Bits, BlobId, BlobState, ChunkMap, DirEntry, Error, FileKind, Geometry, Ino,
    LayerUpdate, MetaStore, NewNode, Policy, PolicyResolver, Released, Result, SetAttr,
    MAX_FILE_SIZE, ROOT_INO,
};

#[cfg(test)]
mod tests;

/// Value of `PRAGMA user_version` for the schema this code writes.
///
/// Every schema change needs a new version and a migration from the
/// previous one in `setup`. Version 2 added the chunk state of blobs and
/// the `early` flag of inodes (`migrate_v1`). Version 3 replaced the chunk
/// digests with the `data` bits of the slots (`chunk_slots`) and the
/// `unchecked` bits of the chunks, and added the empty table
/// `geometry_hints` (`MIGRATE_V2`).
pub const SCHEMA_VERSION: i64 = 3;

/// How long `record_access` may buffer access times before writing them.
pub const ACCESS_FLUSH_INTERVAL: Duration = Duration::from_secs(5);

const KIND_FILE: i64 = 0;
const KIND_DIR: i64 = 1;
const KIND_SYMLINK: i64 = 2;

const POLICY_PINNED: i64 = 0;
const POLICY_TIERED: i64 = 1;

/// Longest name accepted for a directory entry, as on Linux.
const NAME_MAX: usize = 255;

const SCHEMA: &str = "
CREATE TABLE blobs (
    id          BLOB PRIMARY KEY NOT NULL CHECK (length(id) = 16),
    size        INTEGER NOT NULL,
    in_l1       INTEGER NOT NULL,
    in_l2       INTEGER NOT NULL,
    dirty       INTEGER NOT NULL,
    last_access INTEGER NOT NULL,
    last_write  INTEGER NOT NULL,
    reserved    INTEGER NOT NULL DEFAULT 0,
    chunk_size   INTEGER NOT NULL DEFAULT 4194304,
    chunk_offset INTEGER NOT NULL DEFAULT 0,
    chunk_l1     BLOB NOT NULL DEFAULT x'',
    chunk_l2     BLOB NOT NULL DEFAULT x'',
    chunk_dirty  BLOB NOT NULL DEFAULT x'',
    l1_part      INTEGER NOT NULL DEFAULT 0,
    punchable    INTEGER NOT NULL DEFAULT 0,
    l1_size      INTEGER NOT NULL DEFAULT 0,
    dirty_chunks INTEGER NOT NULL DEFAULT 0,
    chunk_unchecked BLOB NOT NULL DEFAULT x''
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
    target BLOB,
    early  INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX inodes_blob ON inodes(blob, policy) WHERE blob IS NOT NULL;

CREATE TABLE dentries (
    parent INTEGER NOT NULL REFERENCES inodes(ino),
    name   BLOB NOT NULL,
    ino    INTEGER NOT NULL REFERENCES inodes(ino),
    PRIMARY KEY (parent, name)
) WITHOUT ROWID;
CREATE INDEX dentries_ino ON dentries(ino);

CREATE INDEX blobs_reserved ON blobs(reserved) WHERE reserved > 0;
";

/// Tables of version 3 (also created by the migration from version 2).
const SCHEMA_V3_TABLES: &str = "
CREATE TABLE chunk_slots (
    blob      BLOB NOT NULL REFERENCES blobs(id) ON DELETE CASCADE,
    idx       INTEGER NOT NULL,
    data_mask NOT NULL,
    PRIMARY KEY (blob, idx)
) WITHOUT ROWID;
CREATE TABLE geometry_hints (
    path         BLOB PRIMARY KEY NOT NULL,
    chunk_size   INTEGER NOT NULL,
    chunk_offset INTEGER NOT NULL,
    created      INTEGER NOT NULL
) WITHOUT ROWID;
";

/// Migration from version 2: the `unchecked` bits (every chunk with an L2
/// copy, whose slots nobody knows), the slot table instead of the chunk
/// digests, and the hint table. A database of version 1 runs it after
/// `MIGRATE_V1`, with no chunk in L2 yet; its bits are filled in after.
const MIGRATE_V2: &str = "
ALTER TABLE blobs ADD COLUMN chunk_unchecked BLOB NOT NULL DEFAULT x'';
UPDATE blobs SET chunk_unchecked = chunk_l2;
DROP TABLE IF EXISTS chunk_hashes;
";

/// Indexes of version 2 (also created by the migration from version 1).
const SCHEMA_V2_INDEXES: &str = "
CREATE INDEX blobs_upload ON blobs(last_write) WHERE dirty = 1;
CREATE INDEX blobs_evict ON blobs(last_access)
    WHERE (in_l1 = 1 OR l1_part = 1) AND in_l2 = 1 AND dirty = 0;
CREATE INDEX blobs_l1 ON blobs(l1_size) WHERE in_l1 = 1 OR l1_part = 1;
CREATE INDEX inodes_early ON inodes(blob) WHERE early = 1;
";

/// Migration from version 1: chunk columns, the `early` flag, and the
/// indexes that changed. The bits are filled in by `migrate_v1`.
const MIGRATE_V1: &str = "
ALTER TABLE blobs ADD COLUMN chunk_size INTEGER NOT NULL DEFAULT 4194304;
ALTER TABLE blobs ADD COLUMN chunk_offset INTEGER NOT NULL DEFAULT 0;
ALTER TABLE blobs ADD COLUMN chunk_l1 BLOB NOT NULL DEFAULT x'';
ALTER TABLE blobs ADD COLUMN chunk_l2 BLOB NOT NULL DEFAULT x'';
ALTER TABLE blobs ADD COLUMN chunk_dirty BLOB NOT NULL DEFAULT x'';
ALTER TABLE blobs ADD COLUMN l1_part INTEGER NOT NULL DEFAULT 0;
ALTER TABLE blobs ADD COLUMN punchable INTEGER NOT NULL DEFAULT 0;
ALTER TABLE blobs ADD COLUMN l1_size INTEGER NOT NULL DEFAULT 0;
ALTER TABLE blobs ADD COLUMN dirty_chunks INTEGER NOT NULL DEFAULT 0;
ALTER TABLE inodes ADD COLUMN early INTEGER NOT NULL DEFAULT 0;
CREATE TABLE chunk_hashes (
    blob BLOB NOT NULL REFERENCES blobs(id) ON DELETE CASCADE,
    idx  INTEGER NOT NULL,
    hash BLOB NOT NULL CHECK (length(hash) = 16),
    PRIMARY KEY (blob, idx)
) WITHOUT ROWID;
DROP INDEX IF EXISTS blobs_upload;
DROP INDEX IF EXISTS blobs_evict;
DROP INDEX IF EXISTS blobs_l1;
";

/// Columns of a blob row plus its computed reference counts. Used with
/// `FROM blobs b`.
macro_rules! blob_columns {
    () => {
        "
SELECT b.id, b.size, b.in_l1, b.in_l2, b.dirty, b.last_access, b.last_write,
       (SELECT COUNT(*) FROM inodes i WHERE i.blob = b.id),
       (SELECT COUNT(*) FROM inodes i WHERE i.blob = b.id AND i.policy = 0)"
    };
}
const BLOB_SELECT: &str = concat!(blob_columns!(), "\nFROM blobs b");

/// The condition and order of `eviction_candidates`, after `BLOB_SELECT`:
/// `?2` and `?3` are the `(last_access, id)` the page starts after. The
/// bound on `last_access` alone lets the query seek in `blobs_evict`.
const EVICTION_WHERE: &str = "
WHERE (b.in_l1 = 1 OR b.l1_part = 1) AND b.in_l2 = 1 AND b.dirty = 0
  AND NOT EXISTS (SELECT 1 FROM inodes i WHERE i.blob = b.id AND i.policy = 0)
  AND b.last_access >= ?2 AND (b.last_access, b.id) > (?2, ?3)
ORDER BY b.last_access, b.id";
/// Blobs with punchable chunks that an early inode uses and no pinned
/// inode without the option does, least recently accessed first, with the
/// punchable bytes as column 9. It starts from the early inodes
/// (`inodes_early`) and looks their blobs up by id, so it reads only blobs
/// of early files, not every clean blob with several chunks.
const PUNCH_CANDIDATES: &str = concat!(
    blob_columns!(),
    ", b.punchable
FROM blobs b
WHERE b.id IN (SELECT blob FROM inodes WHERE early = 1)
  AND b.punchable > 0
  AND NOT EXISTS (SELECT 1 FROM inodes i
                  WHERE i.blob = b.id AND i.policy = 0 AND i.early = 0)
ORDER BY b.last_access, b.id LIMIT ?1"
);

const INODE_SELECT: &str = "
SELECT ino, kind, perm, uid, gid, size, atime, mtime, ctime, policy, blob, target
FROM inodes";

// ---------------------------------------------------------------------------
// Internal error type
// ---------------------------------------------------------------------------

/// Internal error so that `?` works on both SQLite and filesystem errors.
/// Converted to [`Error`] at the trait boundary.
enum Fail {
    Fs(Error),
    Db(rusqlite::Error),
}

impl From<rusqlite::Error> for Fail {
    fn from(e: rusqlite::Error) -> Self {
        Fail::Db(e)
    }
}

impl From<Error> for Fail {
    fn from(e: Error) -> Self {
        Fail::Fs(e)
    }
}

impl From<Fail> for Error {
    fn from(f: Fail) -> Self {
        match f {
            Fail::Fs(e) => e,
            Fail::Db(rusqlite::Error::SqliteFailure(code, _))
                if code.code == ErrorCode::DiskFull =>
            {
                Error::NoSpace
            }
            Fail::Db(e) => Error::Other(format!("sqlite: {e}")),
        }
    }
}

type R<T> = std::result::Result<T, Fail>;

fn fail<T>(e: Error) -> R<T> {
    Err(Fail::Fs(e))
}

// ---------------------------------------------------------------------------
// Conversions
// ---------------------------------------------------------------------------

fn to_ns(t: SystemTime) -> i64 {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_nanos()).unwrap_or(i64::MAX),
        Err(e) => i64::try_from(e.duration().as_nanos())
            .map(|n| -n)
            .unwrap_or(i64::MIN),
    }
}

fn from_ns(ns: i64) -> SystemTime {
    if ns >= 0 {
        UNIX_EPOCH + Duration::from_nanos(ns.unsigned_abs())
    } else {
        UNIX_EPOCH
            .checked_sub(Duration::from_nanos(ns.unsigned_abs()))
            .unwrap_or(UNIX_EPOCH)
    }
}

fn now_ns() -> i64 {
    to_ns(SystemTime::now())
}

fn id_bytes(id: BlobId) -> [u8; 16] {
    id.0.to_be_bytes()
}

fn id_from(b: [u8; 16]) -> BlobId {
    BlobId(u128::from_be_bytes(b))
}

fn size_i64(size: u64) -> R<i64> {
    i64::try_from(size).map_err(|_| Fail::Fs(Error::Invalid(format!("size {size} too large"))))
}

fn i64_u64(v: i64) -> u64 {
    u64::try_from(v).unwrap_or(0)
}

fn i64_u32(v: i64) -> u32 {
    u32::try_from(v).unwrap_or(u32::MAX)
}

fn kind_from(k: i64) -> R<FileKind> {
    match k {
        KIND_FILE => Ok(FileKind::File),
        KIND_DIR => Ok(FileKind::Dir),
        KIND_SYMLINK => Ok(FileKind::Symlink),
        _ => fail(Error::Corrupt(format!("unknown inode kind {k}"))),
    }
}

fn kind_code(k: FileKind) -> i64 {
    match k {
        FileKind::File => KIND_FILE,
        FileKind::Dir => KIND_DIR,
        FileKind::Symlink => KIND_SYMLINK,
    }
}

fn policy_from(p: i64) -> R<Policy> {
    match p {
        POLICY_PINNED => Ok(Policy::Pinned),
        POLICY_TIERED => Ok(Policy::Tiered),
        _ => fail(Error::Corrupt(format!("unknown policy {p}"))),
    }
}

fn policy_code(p: Policy) -> i64 {
    match p {
        Policy::Pinned => POLICY_PINNED,
        Policy::Tiered => POLICY_TIERED,
    }
}

/// Checks a name for a new directory entry.
fn check_name(name: &OsStr) -> R<&[u8]> {
    let b = name.as_bytes();
    if b.is_empty() || b == b"." || b == b".." || b.contains(&b'/') || b.contains(&0) {
        return fail(Error::Invalid(format!("bad name {name:?}")));
    }
    if b.len() > NAME_MAX {
        return fail(Error::Invalid(format!("name longer than {NAME_MAX} bytes")));
    }
    Ok(b)
}

// ---------------------------------------------------------------------------
// Row access helpers. They take `&Connection`, which a `Transaction` derefs to.
// ---------------------------------------------------------------------------

struct Inode {
    ino: Ino,
    kind: FileKind,
    perm: u16,
    uid: u32,
    gid: u32,
    size: u64,
    atime: i64,
    mtime: i64,
    ctime: i64,
    policy: Policy,
    blob: Option<BlobId>,
    target: Option<Vec<u8>>,
}

impl Inode {
    fn is_dir(&self) -> bool {
        self.kind == FileKind::Dir
    }

    /// The blob of a file; `IsDir` for a directory, `Invalid` for a symlink.
    fn file_blob(&self) -> R<BlobId> {
        match (self.kind, self.blob) {
            (FileKind::File, Some(id)) => Ok(id),
            (FileKind::File, None) => {
                fail(Error::Corrupt(format!("file {} has no blob", self.ino)))
            }
            (FileKind::Dir, _) => fail(Error::IsDir),
            (FileKind::Symlink, _) => {
                fail(Error::Invalid(format!("inode {} is a symlink", self.ino)))
            }
        }
    }
}

type InodeRow = (
    i64,
    i64,
    i64,
    i64,
    i64,
    i64,
    i64,
    i64,
    i64,
    i64,
    Option<[u8; 16]>,
    Option<Vec<u8>>,
);

fn load_inode(c: &Connection, ino: Ino) -> R<Inode> {
    let ino_i = size_i64(ino)?;
    let row: Option<InodeRow> = c
        .prepare_cached(&format!("{INODE_SELECT} WHERE ino = ?1"))?
        .query_row([ino_i], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
                r.get(7)?,
                r.get(8)?,
                r.get(9)?,
                r.get(10)?,
                r.get(11)?,
            ))
        })
        .optional()?;
    let Some(r) = row else {
        return fail(Error::NotFound);
    };
    Ok(Inode {
        ino: i64_u64(r.0),
        kind: kind_from(r.1)?,
        perm: u16::try_from(r.2).unwrap_or(0) & 0o7777,
        uid: i64_u32(r.3),
        gid: i64_u32(r.4),
        size: i64_u64(r.5),
        atime: r.6,
        mtime: r.7,
        ctime: r.8,
        policy: policy_from(r.9)?,
        blob: r.10.map(id_from),
        target: r.11,
    })
}

fn require_dir(c: &Connection, ino: Ino) -> R<Inode> {
    let node = load_inode(c, ino)?;
    if !node.is_dir() {
        return fail(Error::NotDir);
    }
    Ok(node)
}

fn find_dentry(c: &Connection, parent: Ino, name: &[u8]) -> R<Option<Ino>> {
    let v: Option<i64> = c
        .prepare_cached("SELECT ino FROM dentries WHERE parent = ?1 AND name = ?2")?
        .query_row(params![size_i64(parent)?, name], |r| r.get(0))
        .optional()?;
    Ok(v.map(i64_u64))
}

fn link_count(c: &Connection, ino: Ino) -> R<u32> {
    let n: i64 = c
        .prepare_cached("SELECT COUNT(*) FROM dentries WHERE ino = ?1")?
        .query_row([size_i64(ino)?], |r| r.get(0))?;
    Ok(i64_u32(n))
}

fn subdir_count(c: &Connection, dir: Ino) -> R<u32> {
    let n: i64 = c
        .prepare_cached(
            "SELECT COUNT(*) FROM dentries d JOIN inodes i ON i.ino = d.ino
             WHERE d.parent = ?1 AND i.kind = 1",
        )?
        .query_row([size_i64(dir)?], |r| r.get(0))?;
    Ok(i64_u32(n))
}

fn has_children(c: &Connection, dir: Ino) -> R<bool> {
    let v: Option<i64> = c
        .prepare_cached("SELECT 1 FROM dentries WHERE parent = ?1 LIMIT 1")?
        .query_row([size_i64(dir)?], |r| r.get(0))
        .optional()?;
    Ok(v.is_some())
}

fn attr_of(c: &Connection, n: &Inode) -> R<Attr> {
    let nlink = match n.kind {
        FileKind::Dir => 2u32.saturating_add(subdir_count(c, n.ino)?),
        _ => link_count(c, n.ino)?,
    };
    Ok(Attr {
        ino: n.ino,
        kind: n.kind,
        size: if n.is_dir() { 0 } else { n.size },
        perm: n.perm,
        uid: n.uid,
        gid: n.gid,
        nlink,
        atime: from_ns(n.atime),
        mtime: from_ns(n.mtime),
        ctime: from_ns(n.ctime),
        policy: n.policy,
    })
}

fn getattr_c(c: &Connection, ino: Ino) -> R<Attr> {
    let n = load_inode(c, ino)?;
    attr_of(c, &n)
}

/// Sets mtime and ctime of a directory whose entries changed.
fn touch_dir(c: &Connection, dir: Ino, now: i64) -> R<()> {
    c.prepare_cached("UPDATE inodes SET mtime = ?2, ctime = ?2 WHERE ino = ?1")?
        .execute(params![size_i64(dir)?, now])?;
    Ok(())
}

fn touch_ctime(c: &Connection, ino: Ino, now: i64) -> R<()> {
    c.prepare_cached("UPDATE inodes SET ctime = ?2 WHERE ino = ?1")?
        .execute(params![size_i64(ino)?, now])?;
    Ok(())
}

fn blob_exists(c: &Connection, id: BlobId) -> R<bool> {
    let v: Option<i64> = c
        .prepare_cached("SELECT 1 FROM blobs WHERE id = ?1")?
        .query_row([&id_bytes(id)[..]], |r| r.get(0))
        .optional()?;
    Ok(v.is_some())
}

/// Inserts a new blob: every chunk in L1 and dirty, nothing in L2.
fn insert_blob(c: &Connection, id: BlobId, size: u64, now: i64) -> R<()> {
    if size > MAX_FILE_SIZE {
        return fail(Error::FileTooBig);
    }
    c.prepare_cached(
        "INSERT INTO blobs (id, size, in_l1, in_l2, dirty, last_access, last_write)
         VALUES (?1, ?2, 1, 0, 1, ?3, ?3)",
    )?
    .execute(params![&id_bytes(id)[..], size_i64(size)?, now])?;
    let map = ChunkMap::uniform(size, Geometry::DEFAULT, true, false, true);
    store_map(c, id, &map)?;
    Ok(())
}

/// The chunk state of a blob. `NotFound` if there is no such blob. With
/// `slots`, the `data` bits come from `chunk_slots`; without, they are all
/// clear (for callers that only change the other bits).
fn load_map(c: &Connection, id: BlobId, slots: bool) -> R<ChunkMap> {
    type Row = (i64, i64, i64, Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>);
    let row: Option<Row> = c
        .prepare_cached(
            "SELECT size, chunk_size, chunk_offset, chunk_l1, chunk_l2, chunk_dirty,
                    chunk_unchecked
             FROM blobs WHERE id = ?1",
        )?
        .query_row([&id_bytes(id)[..]], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
            ))
        })
        .optional()?;
    let Some((size, csize, coff, l1, l2, dirty, unchecked)) = row else {
        return fail(Error::NotFound);
    };
    let mut map = map_from_row(id, (size, csize, coff, l1, l2, dirty), Some(&unchecked))?;
    if slots {
        load_slots(c, id, &mut map)?;
    }
    Ok(map)
}

/// The chunk map of a blob row of version 2 or 3: size, geometry and the
/// three bitmaps, checked, and the `unchecked` bits (`None` for a database
/// of version 2, whose chunks with an L2 copy all count as unchecked). An
/// empty `unchecked` bitmap means none. No `data` bit is set.
fn map_from_row(
    id: BlobId,
    (size, csize, coff, l1, l2, dirty): (i64, i64, i64, Vec<u8>, Vec<u8>, Vec<u8>),
    unchecked: Option<&[u8]>,
) -> R<ChunkMap> {
    let geometry = Geometry {
        size: i64_u64(csize),
        offset: i64_u64(coff),
    };
    if !geometry.is_valid() {
        return fail(Error::Corrupt(format!(
            "blob {id} has an invalid chunk geometry ({csize}, {coff})"
        )));
    }
    let size = i64_u64(size);
    if size > MAX_FILE_SIZE {
        return fail(Error::Corrupt(format!(
            "blob {id} is larger than the largest file size ({size} bytes)"
        )));
    }
    let n = geometry.count(size);
    // `store_map` writes exactly the bytes of `n` bits: any other length
    // would be padded or cut silently.
    let want = n.div_ceil(8);
    for (name, bits) in [("l1", &l1), ("l2", &l2), ("dirty", &dirty)] {
        if bits.len() as u64 != want {
            return fail(Error::Corrupt(format!(
                "blob {id} has a {name} bitmap of {} bytes, its {n} chunks need {want}",
                bits.len()
            )));
        }
    }
    let l2 = Bits::from_bytes(&l2, n);
    let unchecked = match unchecked {
        None => l2.clone(),
        Some([]) => Bits::new(n, false),
        Some(b) if b.len() as u64 == want => Bits::from_bytes(b, n),
        Some(b) => {
            return fail(Error::Corrupt(format!(
                "blob {id} has an unchecked bitmap of {} bytes, its {n} chunks need {want}",
                b.len()
            )))
        }
    };
    Ok(ChunkMap {
        geometry,
        size,
        l1: Bits::from_bytes(&l1, n),
        l2,
        dirty: Bits::from_bytes(&dirty, n),
        unchecked,
        data: Bits::new(slot_count(size), false),
    })
}

/// The chunk map of a blob of a database of version 2 (a read-only open
/// for fsck before the migration).
fn load_map_v2(c: &Connection, id: BlobId) -> R<ChunkMap> {
    type Row = (i64, i64, i64, Vec<u8>, Vec<u8>, Vec<u8>);
    let row: Option<Row> = c
        .prepare_cached(
            "SELECT size, chunk_size, chunk_offset, chunk_l1, chunk_l2, chunk_dirty
             FROM blobs WHERE id = ?1",
        )?
        .query_row([&id_bytes(id)[..]], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
            ))
        })
        .optional()?;
    let Some(row) = row else {
        return fail(Error::NotFound);
    };
    map_from_row(id, row, None)
}

/// Reads the `data` bits of `map` from `chunk_slots`. Rows of chunks the
/// blob no longer has are ignored, and so are bits past its end.
fn load_slots(c: &Connection, id: BlobId, map: &mut ChunkMap) -> R<()> {
    let rows = c
        .prepare_cached("SELECT idx, data_mask FROM chunk_slots WHERE blob = ?1")?
        .query_map([&id_bytes(id)[..]], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, rusqlite::types::Value>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let count = map.count();
    let per = map.geometry.slots_per_chunk();
    for (idx, v) in rows {
        let i = i64_u64(idx);
        if i >= count {
            continue;
        }
        let bits = slot_mask(id, i, v, per)?;
        map.set_chunk_data(i, &bits);
    }
    Ok(())
}

/// The stored `data` bits of chunk `i` (clear if it has no row), one per
/// slot of a chunk of `geometry`.
fn load_chunk_slots(c: &Connection, id: BlobId, geometry: Geometry, i: u64) -> R<Bits> {
    let per = geometry.slots_per_chunk();
    let v: Option<rusqlite::types::Value> = c
        .prepare_cached("SELECT data_mask FROM chunk_slots WHERE blob = ?1 AND idx = ?2")?
        .query_row(params![&id_bytes(id)[..], size_i64(i)?], |r| r.get(0))
        .optional()?;
    match v {
        Some(v) => slot_mask(id, i, v, per),
        None => Ok(Bits::new(per, false)),
    }
}

/// The `data` bits of a `chunk_slots` row of chunk `i`, `per` of them.
fn slot_mask(id: BlobId, i: u64, v: rusqlite::types::Value, per: u64) -> R<Bits> {
    use rusqlite::types::Value;
    match v {
        Value::Integer(m) => Ok(Bits::from_bytes(&m.to_le_bytes(), per)),
        Value::Blob(b) => Ok(Bits::from_bytes(&b, per)),
        _ => fail(Error::Corrupt(format!(
            "blob {id} has a slot mask of chunk {i} that is neither a number nor bytes"
        ))),
    }
}

/// Stores the `data` bits of chunk `i` of `map`: a row with the mask (an
/// integer for chunks of at most 64 slots, bytes otherwise), or no row if
/// no bit is set.
fn store_slots(c: &Connection, id: BlobId, map: &ChunkMap, i: u64) -> R<()> {
    put_slots(c, id, i, &map.chunk_data(i))
}

/// Stores `bits` as the `data` bits of chunk `i` (see `store_slots`).
fn put_slots(c: &Connection, id: BlobId, i: u64, bits: &Bits) -> R<()> {
    use rusqlite::types::Value;
    if !bits.any() {
        c.prepare_cached("DELETE FROM chunk_slots WHERE blob = ?1 AND idx = ?2")?
            .execute(params![&id_bytes(id)[..], size_i64(i)?])?;
        return Ok(());
    }
    let bytes = bits.to_bytes();
    let v = if bits.len() <= 64 {
        let mut b = [0u8; 8];
        b[..bytes.len()].copy_from_slice(&bytes);
        Value::Integer(i64::from_le_bytes(b))
    } else {
        Value::Blob(bytes)
    };
    c.prepare_cached(
        "INSERT OR REPLACE INTO chunk_slots (blob, idx, data_mask) VALUES (?1, ?2, ?3)",
    )?
    .execute(params![&id_bytes(id)[..], size_i64(i)?, v])?;
    Ok(())
}

/// Writes the chunk state and size of a blob and the flags derived from
/// them, and the size to every inode of the blob whose size differs.
/// Returns the number of rows changed (0 if there is no such blob).
///
/// It does not store the `data` bits of `map` (`write_chunks_slots` writes
/// those of the chunks it is given), so a caller may pass a map loaded
/// without them. It keeps the stored ones in step with the size and the
/// geometry (`resize_slots`): the rows of chunks past the end go, the
/// bits of the boundary chunk past the shorter of the two lengths are
/// cleared, and a change of the geometry moves the bits to the new chunk
/// indices (they belong to slots, which do not depend on it).
fn store_map(c: &Connection, id: BlobId, map: &ChunkMap) -> R<usize> {
    let old: Option<(i64, i64, i64)> = c
        .prepare_cached("SELECT size, chunk_size, chunk_offset FROM blobs WHERE id = ?1")?
        .query_row([&id_bytes(id)[..]], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })
        .optional()?;
    let n = c
        .prepare_cached(
            "UPDATE blobs SET size = ?2, chunk_size = ?3, chunk_offset = ?4,
                chunk_l1 = ?5, chunk_l2 = ?6, chunk_dirty = ?7,
                in_l1 = ?8, in_l2 = ?9, dirty = ?10, l1_part = ?11, punchable = ?12,
                l1_size = ?13, dirty_chunks = ?14, chunk_unchecked = ?15
             WHERE id = ?1",
        )?
        .execute(params![
            &id_bytes(id)[..],
            size_i64(map.size)?,
            size_i64(map.geometry.size)?,
            size_i64(map.geometry.offset)?,
            map.l1.to_bytes(),
            map.l2.to_bytes(),
            map.dirty.to_bytes(),
            map.in_l1(),
            map.in_l2(),
            map.is_dirty(),
            map.l1_partial(),
            size_i64(map.punchable_bytes())?,
            size_i64(map.l1_bytes())?,
            size_i64(map.dirty_chunks())?,
            map.unchecked.to_bytes(),
        ])?;
    if let Some((size, csize, coff)) = old {
        let geometry = Geometry {
            size: i64_u64(csize),
            offset: i64_u64(coff),
        };
        resize_slots(c, id, i64_u64(size), geometry, map)?;
    }
    // The inodes of the blob have its size, whichever call changed it: a
    // persist without a write record (a retry after a failed one) must
    // not leave them at the old size.
    c.prepare_cached("UPDATE inodes SET size = ?2, ctime = ?3 WHERE blob = ?1 AND size != ?2")?
        .execute(params![&id_bytes(id)[..], size_i64(map.size)?, now_ns()])?;
    Ok(n)
}

/// Keeps the stored `data` bits of a blob in step with a change of its
/// size from `old_size` and its geometry from `old_geometry` to those of
/// `map` (see `store_map`). Reads only the row of the boundary chunk for a
/// size change; a geometry change rewrites every row.
fn resize_slots(
    c: &Connection,
    id: BlobId,
    old_size: u64,
    old_geometry: Geometry,
    map: &ChunkMap,
) -> R<()> {
    if old_geometry != map.geometry {
        // The bits of a row of an invalid geometry say nothing: they go.
        let mut data = Bits::new(slot_count(map.size), false);
        if old_geometry.is_valid() {
            let mut was = ChunkMap::uniform(old_size, old_geometry, false, false, false);
            load_slots(c, id, &mut was)?;
            data = was.data;
            data.resize(slot_count(map.size), false);
        }
        let mut now = ChunkMap::uniform(map.size, map.geometry, false, false, false);
        now.data = data;
        c.prepare_cached("DELETE FROM chunk_slots WHERE blob = ?1")?
            .execute([&id_bytes(id)[..]])?;
        for i in 0..now.count() {
            store_slots(c, id, &now, i)?;
        }
        return Ok(());
    }
    if old_size == map.size {
        return Ok(());
    }
    // Rows of chunks that a shrink removed.
    c.prepare_cached("DELETE FROM chunk_slots WHERE blob = ?1 AND idx >= ?2")?
        .execute(params![&id_bytes(id)[..], size_i64(map.count())?])?;
    // Bits of the boundary chunk past the shorter length: after a shrink
    // they lie past the end, and a later growth must not bring them back.
    let short = old_size.min(map.size);
    let b = ChunkMap::boundary(map.geometry, old_size, map.size);
    let (first, _) = map.geometry.slots(b);
    let keep = slot_count(short).saturating_sub(first);
    let mut bits = load_chunk_slots(c, id, map.geometry, b)?;
    if (keep..bits.len()).any(|s| bits.get(s)) {
        bits.set_range(keep, bits.len(), false);
        put_slots(c, id, b, &bits)?;
    }
    Ok(())
}

/// True if storing `new` over `old` makes a chunk dirty, clean, or leave
/// L1, brings a dirty chunk back into L1, or shrinks the blob: a change
/// that must be on disk before the stores act on it (see the module docs
/// on durability). Chunks that only one of the maps has do not count
/// otherwise: new chunks of a growth are holes nobody has read from L2.
/// A change of the geometry counts as durable: its chunk indices do not
/// compare.
fn durable_change(old: &ChunkMap, new: &ChunkMap) -> bool {
    old.geometry != new.geometry
        || new.size < old.size
        || (0..old.count().min(new.count())).any(|i| {
            old.dirty.get(i) != new.dirty.get(i)
                || (old.l1.get(i) && !new.l1.get(i))
                || (!old.l1.get(i) && new.l1.get(i) && new.dirty.get(i))
        })
}

/// Checks a chunk map from the tier engine before it is stored.
fn check_map(id: BlobId, map: &ChunkMap) -> Result<()> {
    if map.size > MAX_FILE_SIZE {
        return Err(Error::FileTooBig);
    }
    let n = map.count();
    if !map.geometry.is_valid()
        || map.l1.len() != n
        || map.l2.len() != n
        || map.dirty.len() != n
        || map.unchecked.len() != n
        || map.data.len() != slot_count(map.size)
    {
        return Err(Error::Invalid(format!(
            "chunk map of blob {id} does not match its size"
        )));
    }
    Ok(())
}

/// Sets the size of a blob as a write or truncation does: resizes the
/// chunk bits, and with `dirty_all` marks every chunk in L1 dirty.
fn resize_blob(c: &Connection, id: BlobId, size: u64, dirty_all: bool) -> R<()> {
    if size > MAX_FILE_SIZE {
        return fail(Error::FileTooBig);
    }
    let mut map = load_map(c, id, false)?;
    map.resize(size);
    if dirty_all {
        for i in 0..map.count() {
            if map.l1.get(i) {
                map.dirty.set(i, true);
            }
        }
    }
    store_map(c, id, &map)?;
    Ok(())
}

/// Adds the columns of version 2 to a version 1 database. Refuses (and the
/// caller's transaction leaves the database at version 1) if a blob is
/// larger than `MAX_FILE_SIZE`: version 2 cannot hold its chunk bits. The
/// error names the blobs and their paths. `fill_v1_bits` fills in the bits
/// after `MIGRATE_V2`.
fn migrate_v1(c: &Connection) -> R<()> {
    let big: Vec<([u8; 16], i64)> = c
        .prepare("SELECT id, size FROM blobs WHERE size > ?1 ORDER BY id")?
        .query_map([size_i64(MAX_FILE_SIZE)?], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    if !big.is_empty() {
        let mut list: Vec<String> = Vec::new();
        for (id, size) in big.iter().take(20) {
            let inos: Vec<i64> = c
                .prepare("SELECT ino FROM inodes WHERE blob = ?1 ORDER BY ino")?
                .query_map([&id[..]], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            let mut paths: Vec<String> = Vec::new();
            for ino in inos {
                paths.extend(
                    paths_c(c, i64_u64(ino))?
                        .iter()
                        .map(|p| p.display().to_string()),
                );
            }
            let paths = if paths.is_empty() {
                "no path".to_string()
            } else {
                paths.join(", ")
            };
            list.push(format!("{} ({size} bytes: {paths})", id_from(*id)));
        }
        let more = big.len().saturating_sub(list.len());
        let more = if more > 0 {
            format!(" and {more} more")
        } else {
            String::new()
        };
        return fail(Error::Other(format!(
            "cannot migrate the metadata to schema version {SCHEMA_VERSION}: {} blobs are \
             larger than the largest file size of {MAX_FILE_SIZE} bytes: {}{more}. \
             Remove or truncate these files with the previous version first; \
             `tierfs fsck` lists them",
            big.len(),
            list.join(", ")
        )));
    }
    c.execute_batch(MIGRATE_V1)?;
    Ok(())
}

/// Fills in the chunk bits of the blobs of a version 1 database from their
/// layer flags: every chunk gets the flags of its blob, and the chunks of
/// a blob in L2 are unchecked (it was uploaded whole, before the slot
/// bits).
fn fill_v1_bits(c: &Connection) -> R<()> {
    let rows: Vec<([u8; 16], i64, bool, bool, bool)> = c
        .prepare("SELECT id, size, in_l1, in_l2, dirty FROM blobs")?
        .query_map([], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })?
        .collect::<rusqlite::Result<_>>()?;
    for (id, size, in_l1, in_l2, dirty) in rows {
        let map = ChunkMap::uniform(i64_u64(size), Geometry::DEFAULT, in_l1, in_l2, dirty);
        store_map(c, id_from(id), &map)?;
    }
    Ok(())
}

/// Names the migration from version `from` in a database error of it (a
/// full disk is the usual one), with the space it needs. Errors of the
/// filesystem kind (`migrate_v1` refusing large blobs) say what they are
/// already.
fn migration_failed(c: &Connection, from: i64, f: Fail) -> Fail {
    match f {
        Fail::Db(e) => {
            let need = db_bytes(c).map_or_else(|_| "?".to_string(), |n| n.to_string());
            Fail::Fs(Error::Other(format!(
                "migrating the metadata database from schema version {from} to \
                 {SCHEMA_VERSION} failed: {e}. The migration rewrites every blob row and \
                 needs free space of about the size of the database ({need} bytes) next \
                 to it, besides the copy of the database in <database>.v{from}.bak; the \
                 database stays at version {from}"
            )))
        }
        f => f,
    }
}

/// The path of the copy that `backup` makes of the database at `db`
/// before it migrates from schema version `version`:
/// `<db>.v<version>.bak`.
pub fn backup_path(db: &Path, version: i64) -> PathBuf {
    let mut p = db.as_os_str().to_owned();
    p.push(format!(".v{version}.bak"));
    PathBuf::from(p)
}

/// The path of the copy of a version 1 database (`backup_path(db, 1)`).
pub fn v1_backup_path(db: &Path) -> PathBuf {
    backup_path(db, 1)
}

/// The bytes of the database pages in use, about the size of a copy of
/// the database (`VACUUM INTO` leaves out the free pages).
fn db_bytes(c: &Connection) -> R<u64> {
    let pages: i64 = c.query_row("PRAGMA page_count", [], |r| r.get(0))?;
    let free: i64 = c.query_row("PRAGMA freelist_count", [], |r| r.get(0))?;
    let size: i64 = c.query_row("PRAGMA page_size", [], |r| r.get(0))?;
    Ok(i64_u64(pages.saturating_sub(free)).saturating_mul(i64_u64(size)))
}

/// Copies the database at `db`, of schema version `version`, to
/// `backup_path(db, version)` before the migration, for a rollback to the
/// previous binary. `VACUUM INTO`
/// writes a consistent copy (with what the WAL holds) into a temporary
/// file, created first with the mode of the database file (the copy holds
/// every file name), which is synced and then renamed over an older copy;
/// the directory is synced last. Any error stops the migration; a failed
/// copy is removed, so it takes no space.
fn backup(c: &Connection, db: &Path, version: i64) -> R<()> {
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    let bak = backup_path(db, version);
    let mut tmp = bak.clone().into_os_string();
    tmp.push(".tmp");
    let tmp = PathBuf::from(tmp);
    let need = db_bytes(c)?;
    let msg = |what: String| {
        Error::Other(format!(
            "cannot back up the metadata database to {} before its migration to schema \
             version {SCHEMA_VERSION}: {what}. The copy needs about {need} bytes (the size \
             of the database) free next to the database",
            bak.display()
        ))
    };
    let io = |what: &str, p: &Path, e: std::io::Error| msg(format!("{what} {}: {e}", p.display()));
    match std::fs::remove_file(&tmp) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return fail(io("removing", &tmp, e)),
        _ => {}
    }
    let mode = std::fs::metadata(db)
        .map_err(|e| io("reading the mode of", db, e))?
        .permissions()
        .mode()
        & 0o7777;
    // `VACUUM INTO` writes into an empty file that exists. The umask may
    // have taken bits off the mode at the creation: set it again.
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(&tmp)
        .map_err(|e| io("creating", &tmp, e))?;
    if let Err(e) = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(mode)) {
        let _ = std::fs::remove_file(&tmp);
        return fail(io("setting the mode of", &tmp, e));
    }
    let copied = (|| -> R<()> {
        // The name as bytes: SQLite takes file names as bytes, and the
        // path need not be UTF-8.
        c.execute("VACUUM INTO CAST(?1 AS TEXT)", [tmp.as_os_str().as_bytes()])
            .map_err(|e| msg(format!("copying it to {}: {e}", tmp.display())))?;
        std::fs::File::open(&tmp)
            .and_then(|f| f.sync_all())
            .map_err(|e| io("syncing", &tmp, e))?;
        std::fs::rename(&tmp, &bak).map_err(|e| io("renaming to", &bak, e))?;
        Ok(())
    })();
    if copied.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    copied?;
    let dir = match bak.parent() {
        Some(d) if !d.as_os_str().is_empty() => d,
        _ => Path::new("."),
    };
    std::fs::File::open(dir)
        .and_then(|d| d.sync_all())
        .map_err(|e| io("syncing", dir, e))?;
    Ok(())
}

/// Deletes the blob row if no inode references it any more, and records it
/// as orphaned.
fn drop_blob_if_unreferenced(c: &Connection, id: BlobId, rel: &mut Released) -> R<()> {
    let used: Option<i64> = c
        .prepare_cached("SELECT 1 FROM inodes WHERE blob = ?1 LIMIT 1")?
        .query_row([&id_bytes(id)[..]], |r| r.get(0))
        .optional()?;
    if used.is_none() {
        c.prepare_cached("DELETE FROM blobs WHERE id = ?1")?
            .execute([&id_bytes(id)[..]])?;
        rel.orphaned.push(id);
    }
    Ok(())
}

/// Deletes a non-directory inode that has no names left, and its blob if
/// that was the last reference.
fn drop_inode_if_unlinked(c: &Connection, ino: Ino, rel: &mut Released) -> R<()> {
    if link_count(c, ino)? > 0 {
        return Ok(());
    }
    let node = load_inode(c, ino)?;
    delete_inode(c, ino)?;
    if let Some(id) = node.blob {
        drop_blob_if_unreferenced(c, id, rel)?;
    }
    Ok(())
}

fn delete_dentry(c: &Connection, parent: Ino, name: &[u8]) -> R<()> {
    c.prepare_cached("DELETE FROM dentries WHERE parent = ?1 AND name = ?2")?
        .execute(params![size_i64(parent)?, name])?;
    Ok(())
}

fn delete_inode(c: &Connection, ino: Ino) -> R<()> {
    c.prepare_cached("DELETE FROM inodes WHERE ino = ?1")?
        .execute([size_i64(ino)?])?;
    Ok(())
}

/// Path of a directory, walking up its single dentry chain to the root.
fn dir_path(c: &Connection, dir: Ino) -> R<PathBuf> {
    let mut parts: Vec<Vec<u8>> = Vec::new();
    let mut cur = dir;
    while cur != ROOT_INO {
        let row: Option<(i64, Vec<u8>)> = c
            .prepare_cached("SELECT parent, name FROM dentries WHERE ino = ?1 LIMIT 1")?
            .query_row([size_i64(cur)?], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?;
        let Some((parent, name)) = row else {
            return fail(Error::NotFound);
        };
        parts.push(name);
        cur = i64_u64(parent);
        if parts.len() > 1_000_000 {
            return fail(Error::Corrupt(format!("directory cycle above inode {dir}")));
        }
    }
    let mut p = PathBuf::from("/");
    for name in parts.into_iter().rev() {
        p.push(OsString::from_vec(name));
    }
    Ok(p)
}

fn paths_c(c: &Connection, ino: Ino) -> R<Vec<PathBuf>> {
    if ino == ROOT_INO {
        return Ok(vec![PathBuf::from("/")]);
    }
    load_inode(c, ino)?;
    let names: Vec<(i64, Vec<u8>)> = c
        .prepare_cached("SELECT parent, name FROM dentries WHERE ino = ?1 ORDER BY parent, name")?
        .query_map([size_i64(ino)?], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    let mut out = Vec::with_capacity(names.len());
    for (parent, name) in names {
        let mut p = dir_path(c, i64_u64(parent))?;
        p.push(OsString::from_vec(name));
        out.push(p);
    }
    Ok(out)
}

/// True if `dir` is `top` or lies below it.
fn is_in_subtree(c: &Connection, dir: Ino, top: Ino) -> R<bool> {
    let mut cur = dir;
    let mut steps = 0u32;
    loop {
        if cur == top {
            return Ok(true);
        }
        if cur == ROOT_INO {
            return Ok(false);
        }
        let parent: Option<i64> = c
            .prepare_cached("SELECT parent FROM dentries WHERE ino = ?1 LIMIT 1")?
            .query_row([size_i64(cur)?], |r| r.get(0))
            .optional()?;
        let Some(parent) = parent else {
            return Ok(false);
        };
        cur = i64_u64(parent);
        steps += 1;
        if steps > 1_000_000 {
            return fail(Error::Corrupt(format!("directory cycle above inode {dir}")));
        }
    }
}

fn new_blob_id(c: &Connection) -> R<BlobId> {
    loop {
        let mut buf = [0u8; 16];
        getrandom::fill(&mut buf).map_err(|e| Fail::Fs(Error::Other(format!("getrandom: {e}"))))?;
        let id = id_from(buf);
        if id.0 != 0 && !blob_exists(c, id)? {
            return Ok(id);
        }
    }
}

type BlobRow = ([u8; 16], i64, bool, bool, bool, i64, i64, i64, i64);

fn blob_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<BlobRow> {
    Ok((
        r.get(0)?,
        r.get(1)?,
        r.get(2)?,
        r.get(3)?,
        r.get(4)?,
        r.get(5)?,
        r.get(6)?,
        r.get(7)?,
        r.get(8)?,
    ))
}

fn blob_state(r: BlobRow) -> BlobState {
    BlobState {
        id: id_from(r.0),
        size: i64_u64(r.1),
        in_l1: r.2,
        in_l2: r.3,
        dirty: r.4,
        last_access: from_ns(r.5),
        last_write: from_ns(r.6),
        refs: i64_u32(r.7),
        pinned_refs: i64_u32(r.8),
    }
}

/// Writes access times in one transaction. A time never moves backwards.
fn write_access_times(c: &mut Connection, pending: &HashMap<BlobId, i64>) -> R<()> {
    let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
    {
        let mut st =
            tx.prepare_cached("UPDATE blobs SET last_access = MAX(last_access, ?2) WHERE id = ?1")?;
        for (id, ns) in pending {
            st.execute(params![&id_bytes(*id)[..], ns])?;
        }
    }
    tx.commit()?;
    Ok(())
}

fn limit_i64(limit: usize) -> i64 {
    i64::try_from(limit).unwrap_or(i64::MAX)
}

// ---------------------------------------------------------------------------
// SqliteMeta
// ---------------------------------------------------------------------------

/// Buffered `record_access` calls.
struct AccessLog {
    pending: HashMap<BlobId, i64>,
    last_flush: Instant,
}

/// [`MetaStore`] on a SQLite database.
///
/// Lock order: `conn` before `access`. `record_access` releases `access`
/// before it takes `conn`.
pub struct SqliteMeta {
    conn: Mutex<Connection>,
    access: Mutex<AccessLog>,
    /// Schema version of the database: `SCHEMA_VERSION`, or 1 or 2 for a
    /// database that `open_read_only` opened before its migration.
    version: i64,
    /// The WAL file of a file-backed database, for `make_durable`: next to
    /// the database file SQLite opened, with symbolic links resolved.
    wal: Option<PathBuf>,
    /// A commit with `synchronous = NORMAL` was attempted, or a commit
    /// failed, since the last successful durable commit or WAL sync: what a
    /// power failure may lose. Set before the commit, cleared only after a
    /// durable commit or WAL sync succeeded. Changed under the connection
    /// lock.
    undurable: AtomicBool,
    /// `make_durable` synced the directory of the database since it was
    /// opened. SQLite creates the WAL file on the first write after the
    /// open; its directory entry is durable only after a sync of the
    /// directory. Changed under the connection lock.
    wal_dir_synced: AtomicBool,
    /// Commits made with `synchronous = FULL` (tests only).
    #[cfg(test)]
    durable_commits: std::sync::atomic::AtomicU64,
    /// WAL syncs by `make_durable` (tests only).
    #[cfg(test)]
    wal_syncs: std::sync::atomic::AtomicU64,
    /// Syncs of the database directory by `make_durable` (tests only).
    #[cfg(test)]
    dir_syncs: std::sync::atomic::AtomicU64,
    /// Every commit fails (after its changes, which are rolled back) while
    /// set (tests only).
    #[cfg(test)]
    fail_commits: AtomicBool,
}

impl SqliteMeta {
    /// The schema version of the database: `SCHEMA_VERSION`, or 1 or 2 for
    /// a database that `open_read_only` opened before its migration.
    pub fn schema_version(&self) -> i64 {
        self.version
    }

    /// Opens or creates the database at `path`. On first open it creates the
    /// schema and the root directory. `root_policy` is the policy of "/"; it
    /// is written to the root inode on every open. After a config change,
    /// call `retag(ROOT_INO, ..)` to update the rest of the tree.
    pub fn open(path: &Path, root_policy: Policy) -> Result<Self> {
        let conn = Connection::open(path).map_err(Fail::from)?;
        // The WAL file lies next to the database file that SQLite opened,
        // after it resolved symbolic links: take its name from SQLite.
        let db = match conn.path() {
            Some(p) if !p.is_empty() => PathBuf::from(p),
            _ => std::fs::canonicalize(path).map_err(Error::Io)?,
        };
        Self::init(conn, root_policy, Some(db))
    }

    /// Opens an existing database read-only, for inspection (`tierfs
    /// fsck`). Creates nothing, changes nothing: no schema setup, no journal
    /// mode change, no root policy update. Fails if the file is missing or
    /// has another schema version. Every write method fails.
    pub fn open_read_only(path: &Path) -> Result<Self> {
        if !path.is_file() {
            return Err(Error::Other(format!(
                "metadata database {} does not exist",
                path.display()
            )));
        }
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let conn = Connection::open_with_flags(path, flags).map_err(Fail::from)?;
        conn.busy_timeout(Duration::from_secs(10))
            .map_err(Fail::from)?;
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .map_err(Fail::from)?;
        // fsck reads versions 1 and 2 too (only the columns they have), so
        // it can check a database that the daemon has not migrated yet, and
        // the copy of one from before a migration.
        if version != SCHEMA_VERSION && version != 1 && version != 2 {
            return Err(Error::Other(format!(
                "metadata schema version {version} is not supported (expected {SCHEMA_VERSION})"
            )));
        }
        Ok(SqliteMeta {
            conn: Mutex::new(conn),
            access: Mutex::new(AccessLog {
                pending: HashMap::new(),
                last_flush: Instant::now(),
            }),
            version,
            wal: None,
            undurable: AtomicBool::new(false),
            wal_dir_synced: AtomicBool::new(false),
            #[cfg(test)]
            durable_commits: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            wal_syncs: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            dir_syncs: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            fail_commits: AtomicBool::new(false),
        })
    }

    /// An in-memory database, for tests.
    pub fn open_in_memory(root_policy: Policy) -> Result<Self> {
        let conn = Connection::open_in_memory().map_err(Fail::from)?;
        Self::init(conn, root_policy, None)
    }

    /// `db` is the path of the database file, `None` for one in memory.
    fn init(mut conn: Connection, root_policy: Policy, db: Option<PathBuf>) -> Result<Self> {
        Self::setup(&mut conn, root_policy, db.as_deref())?;
        let wal = db.map(|db| {
            let mut wal = db.into_os_string();
            wal.push("-wal");
            PathBuf::from(wal)
        });
        Ok(SqliteMeta {
            conn: Mutex::new(conn),
            access: Mutex::new(AccessLog {
                pending: HashMap::new(),
                last_flush: Instant::now(),
            }),
            version: SCHEMA_VERSION,
            wal,
            // The setup's commit, and whatever an earlier run left.
            undurable: AtomicBool::new(true),
            wal_dir_synced: AtomicBool::new(false),
            #[cfg(test)]
            durable_commits: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            wal_syncs: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            dir_syncs: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            fail_commits: AtomicBool::new(false),
        })
    }

    fn setup(conn: &mut Connection, root_policy: Policy, db: Option<&Path>) -> R<()> {
        conn.busy_timeout(Duration::from_secs(10))?;
        conn.set_prepared_statement_cache_capacity(64);
        // Returns the resulting mode as a row ("memory" for in-memory dbs).
        let mode: String = conn.query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))?;
        if db.is_some() && !mode.eq_ignore_ascii_case("wal") {
            return fail(Error::Other(format!(
                "could not switch the metadata database to WAL mode (got {mode:?})"
            )));
        }
        conn.execute_batch("PRAGMA synchronous = NORMAL; PRAGMA foreign_keys = ON;")?;

        // A migration is one-way: the previous binary refuses the new
        // version. Keep a copy of the database at its old version first.
        let mut backed_up = None;
        if let Some(db) = db {
            let version: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
            if version == 1 || version == 2 {
                backup(conn, db, version)?;
                backed_up = Some(version);
            }
        }

        let mut migrating = None;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let version: i64 = tx.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        match version {
            0 => {
                tx.execute_batch(SCHEMA)?;
                tx.execute_batch(SCHEMA_V2_INDEXES)?;
                tx.execute_batch(SCHEMA_V3_TABLES)?;
                let now = now_ns();
                tx.execute(
                    "INSERT INTO inodes (ino, kind, perm, uid, gid, size, atime, mtime, ctime, policy)
                     VALUES (?1, ?2, ?3, 0, 0, 0, ?4, ?4, ?4, ?5)",
                    params![
                        size_i64(ROOT_INO)?,
                        KIND_DIR,
                        0o755,
                        now,
                        policy_code(root_policy)
                    ],
                )?;
                tx.execute_batch(&format!("PRAGMA user_version = {SCHEMA_VERSION}"))?;
            }
            1 | 2 | SCHEMA_VERSION => {
                if version != SCHEMA_VERSION {
                    if db.is_some() && backed_up != Some(version) {
                        return fail(Error::Other(format!(
                            "the metadata database changed to version {version} while it \
                             was opened; open it again"
                        )));
                    }
                    // Version 1 goes through version 2 in the same
                    // transaction.
                    let migrated = (|| -> R<()> {
                        if version == 1 {
                            migrate_v1(&tx)?;
                        }
                        tx.execute_batch(MIGRATE_V2)?;
                        tx.execute_batch(SCHEMA_V3_TABLES)?;
                        if version == 1 {
                            fill_v1_bits(&tx)?;
                            tx.execute_batch(SCHEMA_V2_INDEXES)?;
                        }
                        tx.execute_batch(&format!("PRAGMA user_version = {SCHEMA_VERSION}"))?;
                        Ok(())
                    })();
                    migrated.map_err(|f| migration_failed(&tx, version, f))?;
                    migrating = Some(version);
                }
                let n = tx.execute(
                    "UPDATE inodes SET policy = ?2 WHERE ino = ?1 AND kind = ?3",
                    params![size_i64(ROOT_INO)?, policy_code(root_policy), KIND_DIR],
                )?;
                if n != 1 {
                    return fail(Error::Corrupt("root inode missing".into()));
                }
            }
            v => {
                return fail(Error::Other(format!(
                    "metadata schema version {v} is not supported (expected {SCHEMA_VERSION})"
                )))
            }
        }
        if let Some(from) = migrating {
            let commit = tx.commit();
            commit.map_err(|e| migration_failed(conn, from, Fail::Db(e)))?;
        } else {
            tx.commit()?;
        }
        Ok(())
    }

    fn conn(&self) -> Result<MutexGuard<'_, Connection>> {
        self.conn
            .lock()
            .map_err(|_| Error::Other("metadata connection lock poisoned".into()))
    }

    fn access_log(&self) -> Result<MutexGuard<'_, AccessLog>> {
        self.access
            .lock()
            .map_err(|_| Error::Other("access log lock poisoned".into()))
    }

    /// Runs `f` in a deferred transaction, so that its statements see one
    /// snapshot even if another process (e.g. fsck) writes to the database.
    fn read<T>(&self, f: impl FnOnce(&Connection) -> R<T>) -> Result<T> {
        let mut c = self.conn()?;
        Self::read_tx(&mut c, f)
    }

    fn read_tx<T>(c: &mut Connection, f: impl FnOnce(&Connection) -> R<T>) -> Result<T> {
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .map_err(Fail::from)?;
        let v = f(&tx)?;
        tx.commit().map_err(Fail::from)?;
        Ok(v)
    }

    /// Like `write` for a change of the chunk bits of `id`: `new` computes
    /// the new map from the stored one (whose `data` bits are all clear),
    /// and the commit is durable (`synchronous = FULL`) if `durable` is
    /// set or the change is a `durable_change`. `extra`
    /// runs in the same transaction after the map is stored. Takes the
    /// connection lock before it reads the stored map, so nothing changes
    /// it in between.
    fn write_map<T>(
        &self,
        id: BlobId,
        durable: bool,
        new: impl FnOnce(&ChunkMap) -> Result<ChunkMap>,
        extra: impl FnOnce(&Connection, &ChunkMap) -> R<T>,
    ) -> Result<T> {
        let mut c = self.conn()?;
        // Without the `data` bits: nothing here compares or keeps them.
        let old = load_map(&c, id, false)?;
        let map = new(&old)?;
        let full = durable || durable_change(&old, &map);
        if full {
            c.execute_batch("PRAGMA synchronous = FULL")
                .map_err(Fail::from)?;
        }
        if !full {
            self.undurable.store(true, Ordering::SeqCst);
        }
        let r = (|| {
            let tx = c
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(Fail::from)?;
            if store_map(&tx, id, &map)? == 0 {
                return Err(Error::NotFound);
            }
            let v = extra(&tx, &map)?;
            self.commit(tx)?;
            // A durable commit syncs the WAL with every frame before it.
            if full {
                self.undurable.store(false, Ordering::SeqCst);
            }
            #[cfg(test)]
            if full {
                let sync: i64 = c
                    .query_row("PRAGMA synchronous", [], |r| r.get(0))
                    .map_err(Fail::from)?;
                assert_eq!(sync, 2, "a durable commit runs with synchronous = FULL");
                self.durable_commits.fetch_add(1, Ordering::SeqCst);
            }
            Ok(v)
        })();
        if r.is_err() {
            // It may have committed, or committed a part of the WAL.
            self.undurable.store(true, Ordering::SeqCst);
        }
        if full {
            // The commit is done either way; a connection left at FULL is
            // only slower.
            let _ = c.execute_batch("PRAGMA synchronous = NORMAL");
        }
        r
    }

    /// Commits `tx`. Tests can make it fail (`fail_commits`).
    fn commit(&self, tx: rusqlite::Transaction<'_>) -> Result<()> {
        #[cfg(test)]
        if self.fail_commits.load(Ordering::SeqCst) {
            drop(tx);
            return Err(Error::Other("injected commit failure".into()));
        }
        tx.commit().map_err(Fail::from)?;
        Ok(())
    }

    /// Runs `f` in an immediate write transaction and commits if it succeeds.
    fn write<T>(&self, f: impl FnOnce(&Connection) -> R<T>) -> Result<T> {
        let mut c = self.conn()?;
        // Before the commit: a failed one may have committed too.
        self.undurable.store(true, Ordering::SeqCst);
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(Fail::from)?;
        let v = f(&tx)?;
        self.commit(tx)?;
        Ok(v)
    }

    /// Writes buffered access times. The caller holds the connection lock.
    fn flush_access(&self, c: &mut Connection) -> Result<()> {
        let pending = {
            let mut log = self.access_log()?;
            log.last_flush = Instant::now();
            std::mem::take(&mut log.pending)
        };
        if pending.is_empty() {
            return Ok(());
        }
        // Before the commit: even a failed one may have committed.
        self.undurable.store(true, Ordering::SeqCst);
        let r = write_access_times(c, &pending);
        if let Err(e) = r {
            // Keep the times for the next attempt, merged with newer ones.
            let mut log = self.access_log()?;
            for (id, ns) in pending {
                let slot = log.pending.entry(id).or_insert(ns);
                if ns > *slot {
                    *slot = ns;
                }
            }
            return Err(e.into());
        }
        Ok(())
    }

    /// Writes buffered `record_access` times to the database now.
    pub fn flush(&self) -> Result<()> {
        let mut c = self.conn()?;
        self.flush_access(&mut c)
    }
}

impl Drop for SqliteMeta {
    fn drop(&mut self) {
        let pending = match self.access.get_mut() {
            Ok(log) => std::mem::take(&mut log.pending),
            Err(_) => return,
        };
        if pending.is_empty() {
            return;
        }
        if let Ok(c) = self.conn.get_mut() {
            // Best effort: nothing useful to do with an error in drop.
            let _ = write_access_times(c, &pending);
        }
    }
}

impl MetaStore for SqliteMeta {
    fn lookup(&self, parent: Ino, name: &OsStr) -> Result<Attr> {
        self.read(|c| {
            require_dir(c, parent)?;
            match find_dentry(c, parent, name.as_bytes())? {
                Some(ino) => getattr_c(c, ino),
                None => fail(Error::NotFound),
            }
        })
    }

    fn getattr(&self, ino: Ino) -> Result<Attr> {
        self.read(|c| getattr_c(c, ino))
    }

    fn setattr(&self, ino: Ino, set: &SetAttr) -> Result<Attr> {
        let attr = self.write(|c| {
            let node = load_inode(c, ino)?;
            let now = now_ns();
            let mut mtime = set.mtime.map(to_ns);
            if let Some(size) = set.size {
                let id = node.file_blob()?;
                // The blob and every inode sharing it change size. The
                // chunk at the new end changed, so it needs a new upload
                // (`ChunkMap::resize`). The file system layer does not
                // pass a size here: the engine records truncations itself,
                // durably and in step with its chunk state. A size here is
                // made durable after the commit, like a shrink of the
                // engine (see the module docs on durability).
                resize_blob(c, id, size, false)?;
                let size = size_i64(size)?;
                c.prepare_cached("UPDATE blobs SET last_write = ?2 WHERE id = ?1")?
                    .execute(params![&id_bytes(id)[..], now])?;
                c.prepare_cached("UPDATE inodes SET size = ?2, ctime = ?3 WHERE blob = ?1")?
                    .execute(params![&id_bytes(id)[..], size, now])?;
                mtime = mtime.or(Some(now));
            }
            c.prepare_cached(
                "UPDATE inodes SET
                    perm  = COALESCE(?2, perm),
                    uid   = COALESCE(?3, uid),
                    gid   = COALESCE(?4, gid),
                    atime = COALESCE(?5, atime),
                    mtime = COALESCE(?6, mtime),
                    ctime = ?7
                 WHERE ino = ?1",
            )?
            .execute(params![
                size_i64(ino)?,
                set.perm.map(|p| i64::from(p & 0o7777)),
                set.uid.map(i64::from),
                set.gid.map(i64::from),
                set.atime.map(to_ns),
                mtime,
                now
            ])?;
            getattr_c(c, ino)
        })?;
        if set.size.is_some() {
            self.make_durable()?;
        }
        Ok(attr)
    }

    fn readdir(&self, dir: Ino, offset: u64) -> Result<Vec<DirEntry>> {
        self.read(|c| {
            require_dir(c, dir)?;
            let offset = i64::try_from(offset).unwrap_or(i64::MAX);
            let rows: Vec<(i64, Vec<u8>, i64)> = c
                .prepare_cached(
                    "SELECT d.ino, d.name, i.kind FROM dentries d JOIN inodes i ON i.ino = d.ino
                     WHERE d.parent = ?1 ORDER BY d.name LIMIT -1 OFFSET ?2",
                )?
                .query_map(params![size_i64(dir)?, offset], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                })?
                .collect::<rusqlite::Result<_>>()?;
            rows.into_iter()
                .map(|(ino, name, kind)| {
                    Ok(DirEntry {
                        ino: i64_u64(ino),
                        name: OsString::from_vec(name),
                        kind: kind_from(kind)?,
                    })
                })
                .collect()
        })
    }

    fn create(&self, parent: Ino, name: &OsStr, node: &NewNode, policy: Policy) -> Result<Attr> {
        self.write(|c| {
            let name = check_name(name)?;
            require_dir(c, parent)?;
            if find_dentry(c, parent, name)?.is_some() {
                return fail(Error::Exists);
            }
            let now = now_ns();
            let (blob, size, target) = match node.kind {
                FileKind::File => {
                    let id = new_blob_id(c)?;
                    insert_blob(c, id, 0, now)?;
                    (Some(id), 0u64, None)
                }
                FileKind::Dir => (None, 0, None),
                FileKind::Symlink => {
                    let Some(t) = &node.symlink_target else {
                        return fail(Error::Invalid("symlink without target".into()));
                    };
                    let t = t.as_os_str().as_bytes().to_vec();
                    if t.is_empty() {
                        return fail(Error::Invalid("empty symlink target".into()));
                    }
                    (None, t.len() as u64, Some(t))
                }
            };
            c.prepare_cached(
                "INSERT INTO inodes (kind, perm, uid, gid, size, atime, mtime, ctime, policy, blob, target)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6, ?6, ?7, ?8, ?9)",
            )?
            .execute(params![
                kind_code(node.kind),
                i64::from(node.perm & 0o7777),
                i64::from(node.uid),
                i64::from(node.gid),
                size_i64(size)?,
                now,
                policy_code(policy),
                blob.map(|id| id_bytes(id).to_vec()),
                target
            ])?;
            let ino = i64_u64(c.last_insert_rowid());
            c.prepare_cached("INSERT INTO dentries (parent, name, ino) VALUES (?1, ?2, ?3)")?
                .execute(params![size_i64(parent)?, name, size_i64(ino)?])?;
            touch_dir(c, parent, now)?;
            getattr_c(c, ino)
        })
    }

    fn unlink(&self, parent: Ino, name: &OsStr) -> Result<Released> {
        self.write(|c| {
            let name = name.as_bytes();
            require_dir(c, parent)?;
            let Some(ino) = find_dentry(c, parent, name)? else {
                return fail(Error::NotFound);
            };
            if load_inode(c, ino)?.is_dir() {
                return fail(Error::IsDir);
            }
            let now = now_ns();
            delete_dentry(c, parent, name)?;
            touch_dir(c, parent, now)?;
            touch_ctime(c, ino, now)?;
            let mut rel = Released::default();
            drop_inode_if_unlinked(c, ino, &mut rel)?;
            Ok(rel)
        })
    }

    fn rmdir(&self, parent: Ino, name: &OsStr) -> Result<()> {
        self.write(|c| {
            let name = name.as_bytes();
            require_dir(c, parent)?;
            let Some(ino) = find_dentry(c, parent, name)? else {
                return fail(Error::NotFound);
            };
            if !load_inode(c, ino)?.is_dir() {
                return fail(Error::NotDir);
            }
            if has_children(c, ino)? {
                return fail(Error::NotEmpty);
            }
            delete_dentry(c, parent, name)?;
            delete_inode(c, ino)?;
            touch_dir(c, parent, now_ns())?;
            Ok(())
        })
    }

    fn rename(
        &self,
        parent: Ino,
        name: &OsStr,
        new_parent: Ino,
        new_name: &OsStr,
    ) -> Result<Released> {
        self.write(|c| {
            let name = name.as_bytes();
            let new_name = check_name(new_name)?;
            require_dir(c, parent)?;
            require_dir(c, new_parent)?;
            let Some(src) = find_dentry(c, parent, name)? else {
                return fail(Error::NotFound);
            };
            if parent == new_parent && name == new_name {
                return Ok(Released::default());
            }
            let snode = load_inode(c, src)?;
            if snode.is_dir() && is_in_subtree(c, new_parent, src)? {
                return fail(Error::Invalid("cannot move a directory into itself".into()));
            }
            let now = now_ns();
            let mut rel = Released::default();
            if let Some(dst) = find_dentry(c, new_parent, new_name)? {
                if dst == src {
                    // Both names are hard links to the same inode: POSIX says
                    // rename does nothing.
                    return Ok(rel);
                }
                let dnode = load_inode(c, dst)?;
                match (snode.is_dir(), dnode.is_dir()) {
                    (true, false) => return fail(Error::NotDir),
                    (false, true) => return fail(Error::IsDir),
                    (true, true) => {
                        if has_children(c, dst)? {
                            return fail(Error::NotEmpty);
                        }
                        delete_dentry(c, new_parent, new_name)?;
                        delete_inode(c, dst)?;
                    }
                    (false, false) => {
                        delete_dentry(c, new_parent, new_name)?;
                        touch_ctime(c, dst, now)?;
                        drop_inode_if_unlinked(c, dst, &mut rel)?;
                    }
                }
            }
            c.prepare_cached(
                "UPDATE dentries SET parent = ?3, name = ?4 WHERE parent = ?1 AND name = ?2",
            )?
            .execute(params![
                size_i64(parent)?,
                name,
                size_i64(new_parent)?,
                new_name
            ])?;
            touch_dir(c, parent, now)?;
            if new_parent != parent {
                touch_dir(c, new_parent, now)?;
            }
            touch_ctime(c, src, now)?;
            Ok(rel)
        })
    }

    fn link(&self, ino: Ino, new_parent: Ino, new_name: &OsStr) -> Result<Attr> {
        self.write(|c| {
            let new_name = check_name(new_name)?;
            if load_inode(c, ino)?.is_dir() {
                return fail(Error::IsDir);
            }
            require_dir(c, new_parent)?;
            if find_dentry(c, new_parent, new_name)?.is_some() {
                return fail(Error::Exists);
            }
            c.prepare_cached("INSERT INTO dentries (parent, name, ino) VALUES (?1, ?2, ?3)")?
                .execute(params![size_i64(new_parent)?, new_name, size_i64(ino)?])?;
            let now = now_ns();
            touch_dir(c, new_parent, now)?;
            touch_ctime(c, ino, now)?;
            getattr_c(c, ino)
        })
    }

    fn readlink(&self, ino: Ino) -> Result<PathBuf> {
        self.read(|c| {
            let node = load_inode(c, ino)?;
            match (node.kind, node.target) {
                (FileKind::Symlink, Some(t)) => Ok(PathBuf::from(OsString::from_vec(t))),
                _ => fail(Error::Invalid(format!("inode {ino} is not a symlink"))),
            }
        })
    }

    fn paths(&self, ino: Ino) -> Result<Vec<PathBuf>> {
        self.read(|c| paths_c(c, ino))
    }

    fn blob_paths(&self, id: BlobId) -> Result<Vec<PathBuf>> {
        self.read(|c| {
            let inos: Vec<i64> = c
                .prepare_cached("SELECT ino FROM inodes WHERE blob = ?1 ORDER BY ino")?
                .query_map([&id_bytes(id)[..]], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            let mut out = Vec::new();
            for ino in inos {
                out.extend(paths_c(c, i64_u64(ino))?);
            }
            Ok(out)
        })
    }

    fn retag(&self, ino: Ino, resolver: &dyn PolicyResolver) -> Result<()> {
        self.retag_changed(ino, resolver).map(|_| ())
    }

    fn retag_changed(&self, ino: Ino, resolver: &dyn PolicyResolver) -> Result<Vec<BlobId>> {
        self.write(|c| {
            // In the order found; the set keeps each blob once.
            let mut changed: Vec<BlobId> = Vec::new();
            let mut seen: HashSet<BlobId> = HashSet::new();
            let mut queue: VecDeque<(Ino, Vec<PathBuf>)> = VecDeque::new();
            queue.push_back((ino, paths_c(c, ino)?));
            let mut update =
                c.prepare_cached("UPDATE inodes SET policy = ?2, early = ?3 WHERE ino = ?1")?;
            let mut early_of = c.prepare_cached("SELECT early FROM inodes WHERE ino = ?1")?;
            let mut children = c.prepare_cached(
                "SELECT d.name, d.ino, i.kind, (SELECT COUNT(*) FROM dentries d2 WHERE d2.ino = d.ino)
                 FROM dentries d JOIN inodes i ON i.ino = d.ino WHERE d.parent = ?1",
            )?;
            while let Some((cur, paths)) = queue.pop_front() {
                let node = load_inode(c, cur)?;
                let policy = if paths.is_empty() {
                    node.policy
                } else if paths.iter().any(|p| resolver.policy_for(p) == Policy::Pinned) {
                    Policy::Pinned
                } else {
                    Policy::Tiered
                };
                // A path pinned without the option wins over the option of
                // another path (hard links): that file stays whole in L1.
                let early = if paths.is_empty() {
                    None
                } else {
                    Some(
                        paths.iter().any(|p| resolver.upload_early_for(p))
                            && !paths.iter().any(|p| {
                                resolver.policy_for(p) == Policy::Pinned
                                    && !resolver.upload_early_for(p)
                            }),
                    )
                };
                let was_early: bool = early_of.query_row([size_i64(cur)?], |r| r.get(0))?;
                let early = early.unwrap_or(was_early);
                if policy != node.policy || early != was_early {
                    update.execute(params![size_i64(cur)?, policy_code(policy), early])?;
                    if let (FileKind::File, Some(id)) = (node.kind, node.blob) {
                        if seen.insert(id) {
                            changed.push(id);
                        }
                    }
                }
                if !node.is_dir() {
                    continue;
                }
                // A directory has exactly one path.
                let Some(base) = paths.first() else {
                    continue;
                };
                let rows: Vec<(Vec<u8>, i64, i64, i64)> = children
                    .query_map([size_i64(cur)?], |r| {
                        Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
                    })?
                    .collect::<rusqlite::Result<_>>()?;
                for (name, child, kind, links) in rows {
                    let child = i64_u64(child);
                    let child_paths = if kind == KIND_DIR || links == 1 {
                        vec![base.join(OsStr::from_bytes(&name))]
                    } else {
                        // A hard-linked file can have names outside this subtree.
                        paths_c(c, child)?
                    };
                    queue.push_back((child, child_paths));
                }
            }
            Ok(changed)
        })
    }

    fn blob_of(&self, ino: Ino) -> Result<BlobId> {
        self.read(|c| load_inode(c, ino)?.file_blob())
    }

    fn blob(&self, id: BlobId) -> Result<BlobState> {
        let c = self.conn()?;
        let row = c
            .prepare_cached(&format!("{BLOB_SELECT} WHERE b.id = ?1"))
            .map_err(Fail::from)?
            .query_row([&id_bytes(id)[..]], blob_from_row)
            .optional()
            .map_err(Fail::from)?;
        let Some(row) = row else {
            return Err(Error::NotFound);
        };
        let mut st = blob_state(row);
        // Include an access time that is still buffered.
        if let Some(ns) = self.access_log()?.pending.get(&id) {
            let t = from_ns(*ns);
            if t > st.last_access {
                st.last_access = t;
            }
        }
        Ok(st)
    }

    fn share_blob(&self, src: Ino, dst: Ino) -> Result<Released> {
        self.write(|c| {
            let s = load_inode(c, src)?;
            let d = load_inode(c, dst)?;
            let sid = s.file_blob()?;
            let did = d.file_blob()?;
            let mut rel = Released::default();
            if sid == did {
                return Ok(rel);
            }
            let size: i64 = c
                .prepare_cached("SELECT size FROM blobs WHERE id = ?1")?
                .query_row([&id_bytes(sid)[..]], |r| r.get(0))?;
            let now = now_ns();
            c.prepare_cached(
                "UPDATE inodes SET blob = ?2, size = ?3, mtime = ?4, ctime = ?4 WHERE ino = ?1",
            )?
            .execute(params![size_i64(dst)?, &id_bytes(sid)[..], size, now])?;
            drop_blob_if_unreferenced(c, did, &mut rel)?;
            Ok(rel)
        })
    }

    fn replace_blob(&self, ino: Ino, new: BlobId, size: u64) -> Result<Released> {
        self.write(|c| {
            let node = load_inode(c, ino)?;
            let old = node.file_blob()?;
            let mut rel = Released::default();
            if old == new {
                return fail(Error::Invalid(format!(
                    "inode {ino} already uses blob {new}"
                )));
            }
            if blob_exists(c, new)? {
                return fail(Error::Exists);
            }
            let now = now_ns();
            insert_blob(c, new, size, now)?;
            c.prepare_cached("UPDATE inodes SET blob = ?2, size = ?3, ctime = ?4 WHERE ino = ?1")?
                .execute(params![
                    size_i64(ino)?,
                    &id_bytes(new)[..],
                    size_i64(size)?,
                    now
                ])?;
            drop_blob_if_unreferenced(c, old, &mut rel)?;
            Ok(rel)
        })
    }

    fn update_layers(&self, id: BlobId, update: LayerUpdate) -> Result<()> {
        self.write_map(
            id,
            false,
            |old| {
                let mut map = old.clone();
                map.apply(update);
                Ok(map)
            },
            |_, _| Ok(()),
        )
    }

    fn record_write(&self, id: BlobId, size: u64, now: SystemTime) -> Result<()> {
        self.write(|c| {
            resize_blob(c, id, size, true)?;
            let size = size_i64(size)?;
            let now = to_ns(now);
            c.prepare_cached("UPDATE blobs SET last_write = ?2 WHERE id = ?1")?
                .execute(params![&id_bytes(id)[..], now])?;
            c.prepare_cached(
                "UPDATE inodes SET size = ?2, mtime = ?3, ctime = ?3 WHERE blob = ?1",
            )?
            .execute(params![&id_bytes(id)[..], size, now])?;
            Ok(())
        })
    }

    fn record_access(&self, id: BlobId, now: SystemTime) -> Result<()> {
        let ns = to_ns(now);
        let due = {
            let mut log = self.access_log()?;
            let e = log.pending.entry(id).or_insert(ns);
            if ns > *e {
                *e = ns;
            }
            log.last_flush.elapsed() >= ACCESS_FLUSH_INTERVAL
        };
        if due {
            let mut c = self.conn()?;
            self.flush_access(&mut c)?;
        }
        Ok(())
    }

    fn upload_candidates(&self, quiet_since: SystemTime, limit: usize) -> Result<Vec<BlobState>> {
        self.read(|c| {
            let rows = c
                .prepare_cached(&format!(
                    "{BLOB_SELECT}
                     WHERE b.dirty = 1 AND (b.in_l1 = 1 OR b.l1_part = 1) AND b.last_write <= ?1
                       AND EXISTS (SELECT 1 FROM inodes i WHERE i.blob = b.id AND i.policy = 1)
                     ORDER BY b.last_write, b.id LIMIT ?2"
                ))?
                .query_map(params![to_ns(quiet_since), limit_i64(limit)], blob_from_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows.into_iter().map(blob_state).collect())
        })
    }

    fn eviction_candidates(
        &self,
        after: Option<(SystemTime, BlobId)>,
        limit: usize,
    ) -> Result<Vec<BlobState>> {
        let mut c = self.conn()?;
        // LRU order needs the buffered access times.
        self.flush_access(&mut c)?;
        // The first page starts after the smallest key: one predicate, so
        // every page seeks in the index.
        let (at, id) = match after {
            Some((t, id)) => (to_ns(t), id_bytes(id).to_vec()),
            None => (i64::MIN, Vec::new()),
        };
        Self::read_tx(&mut c, |c| {
            let rows = c
                .prepare_cached(&format!("{BLOB_SELECT} {EVICTION_WHERE} LIMIT ?1"))?
                .query_map(params![limit_i64(limit), at, id], blob_from_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows.into_iter().map(blob_state).collect())
        })
    }

    fn l1_bytes(&self) -> Result<u64> {
        self.read(|c| {
            let n: i64 = c
                .prepare_cached(
                    "SELECT COALESCE(SUM(l1_size), 0) FROM blobs WHERE in_l1 = 1 OR l1_part = 1",
                )?
                .query_row([], |r| r.get(0))?;
            Ok(i64_u64(n))
        })
    }

    fn chunks(&self, id: BlobId) -> Result<ChunkMap> {
        if self.version == 1 {
            // Not migrated yet (a read-only open for fsck): no chunk
            // columns, every chunk has the bits of the blob's flags.
            let b = self.blob(id)?;
            if b.size > MAX_FILE_SIZE {
                return Err(Error::Corrupt(format!(
                    "blob {id} is larger than the largest file size ({} bytes)",
                    b.size
                )));
            }
            return Ok(ChunkMap::uniform(
                b.size,
                Geometry::DEFAULT,
                b.in_l1,
                b.in_l2,
                b.dirty,
            ));
        }
        if self.version == 2 {
            return self.read(|c| load_map_v2(c, id));
        }
        self.read(|c| load_map(c, id, true))
    }

    fn write_chunks(&self, id: BlobId, map: &ChunkMap, write: Option<SystemTime>) -> Result<()> {
        check_map(id, map)?;
        self.write_map(
            id,
            false,
            |_| Ok(map.clone()),
            |c, map| {
                if let Some(now) = write {
                    let now = to_ns(now);
                    c.prepare_cached("UPDATE blobs SET last_write = ?2 WHERE id = ?1")?
                        .execute(params![&id_bytes(id)[..], now])?;
                    c.prepare_cached(
                        "UPDATE inodes SET size = ?2, mtime = ?3, ctime = ?3 WHERE blob = ?1",
                    )?
                    .execute(params![
                        &id_bytes(id)[..],
                        size_i64(map.size)?,
                        now
                    ])?;
                }
                Ok(())
            },
        )
    }

    fn restore_l1(&self, id: BlobId, l1: &Bits) -> Result<()> {
        self.write_map(
            id,
            false,
            |old| {
                let mut map = old.clone();
                map.restore_l1(l1);
                Ok(map)
            },
            |_, _| Ok(()),
        )
    }

    fn write_chunks_slots(&self, id: BlobId, map: &ChunkMap, chunks: &[u64]) -> Result<()> {
        check_map(id, map)?;
        if chunks.iter().any(|i| *i >= map.count()) {
            return Err(Error::Invalid(format!(
                "slot bits of blob {id} past its last chunk"
            )));
        }
        self.write_map(
            id,
            true,
            |_| Ok(map.clone()),
            |c, map| {
                for &i in chunks {
                    store_slots(c, id, map, i)?;
                }
                Ok(())
            },
        )
    }

    fn touch_write(&self, id: BlobId, now: SystemTime) -> Result<()> {
        self.write(|c| {
            let now = to_ns(now);
            let n = c
                .prepare_cached("UPDATE blobs SET last_write = ?2 WHERE id = ?1")?
                .execute(params![&id_bytes(id)[..], now])?;
            if n == 0 {
                return fail(Error::NotFound);
            }
            c.prepare_cached("UPDATE inodes SET mtime = ?2, ctime = ?2 WHERE blob = ?1")?
                .execute(params![&id_bytes(id)[..], now])?;
            Ok(())
        })
    }

    fn dirty_chunk_counts(&self, limit: usize) -> Result<Vec<(BlobId, u64)>> {
        self.read(|c| {
            let rows = c
                .prepare_cached(
                    "SELECT b.id, b.dirty_chunks FROM blobs b
                     WHERE b.dirty = 1
                       AND EXISTS (SELECT 1 FROM inodes i
                                   WHERE i.blob = b.id AND (i.policy = 1 OR i.early = 1))
                     ORDER BY b.last_write, b.id LIMIT ?1",
                )?
                .query_map([limit_i64(limit)], |r| {
                    Ok((r.get::<_, [u8; 16]>(0)?, r.get::<_, i64>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows
                .into_iter()
                .map(|(id, n)| (id_from(id), i64_u64(n)))
                .collect())
        })
    }

    fn early_upload_candidates(
        &self,
        after: Option<(SystemTime, BlobId)>,
        limit: usize,
    ) -> Result<Vec<BlobState>> {
        // Without `after`, a cursor before every blob: no time is below
        // i64::MIN, and the all-zero id is the smallest.
        let (t, id) = match after {
            Some((t, id)) => (to_ns(t), id_bytes(id)),
            None => (i64::MIN, [0u8; 16]),
        };
        let strict = after.is_some();
        self.read(|c| {
            let rows = c
                .prepare_cached(&format!(
                    "{BLOB_SELECT}
                     WHERE b.id IN (SELECT blob FROM inodes WHERE early = 1) AND b.dirty = 1
                       AND (b.last_write > ?2 OR (b.last_write = ?2 AND (b.id > ?3 OR NOT ?4)))
                     ORDER BY b.last_write, b.id LIMIT ?1"
                ))?
                .query_map(params![limit_i64(limit), t, id, strict], blob_from_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows.into_iter().map(blob_state).collect())
        })
    }

    fn punch_candidates(&self, limit: usize) -> Result<Vec<(BlobState, u64)>> {
        let mut c = self.conn()?;
        // The order needs the buffered access times.
        self.flush_access(&mut c)?;
        Self::read_tx(&mut c, |c| {
            let rows = c
                .prepare_cached(PUNCH_CANDIDATES)?
                .query_map([limit_i64(limit)], |r| {
                    Ok((blob_from_row(r)?, r.get::<_, i64>(9)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows
                .into_iter()
                .map(|(b, n)| (blob_state(b), i64_u64(n)))
                .collect())
        })
    }

    fn make_durable(&self) -> Result<()> {
        // Under the connection lock: no commit runs while the WAL syncs.
        let c = self.conn()?;
        if !self.undurable.load(Ordering::SeqCst) {
            return Ok(());
        }
        if let Some(wal) = &self.wal {
            // The WAL holds every commit since the last checkpoint, and a
            // checkpoint syncs the database file. SQLite keeps the WAL file
            // while the connection is open, so a missing one means this is
            // the wrong file, and nothing would be synced.
            let f = std::fs::File::open(wal).map_err(|e| {
                Error::Other(format!(
                    "opening the WAL file {} to sync it: {e}",
                    wal.display()
                ))
            })?;
            f.sync_data().map_err(Error::Io)?;
            #[cfg(test)]
            self.wal_syncs.fetch_add(1, Ordering::SeqCst);
            // The WAL file was created after the open: its directory entry
            // needs a sync of the directory, once.
            if !self.wal_dir_synced.load(Ordering::SeqCst) {
                let dir = match wal.parent() {
                    Some(d) if !d.as_os_str().is_empty() => d,
                    _ => Path::new("."),
                };
                std::fs::File::open(dir)
                    .and_then(|d| d.sync_all())
                    .map_err(Error::Io)?;
                self.wal_dir_synced.store(true, Ordering::SeqCst);
                #[cfg(test)]
                self.dir_syncs.fetch_add(1, Ordering::SeqCst);
            }
        }
        self.undurable.store(false, Ordering::SeqCst);
        drop(c);
        Ok(())
    }

    fn dirty_not_in_l1(&self) -> Result<Vec<BlobId>> {
        if self.version == 1 {
            return Ok(Vec::new());
        }
        self.read(|c| {
            let rows = c
                .prepare_cached("SELECT id FROM blobs WHERE dirty = 1 AND in_l1 = 0 ORDER BY id")?
                .query_map([], |r| r.get::<_, [u8; 16]>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows.into_iter().map(id_from).collect())
        })
    }

    fn punch_allowed(&self, id: BlobId) -> Result<bool> {
        self.read(|c| {
            if !blob_exists(c, id)? {
                return fail(Error::NotFound);
            }
            let ok: bool = c
                .prepare_cached(
                    "SELECT EXISTS (SELECT 1 FROM inodes WHERE blob = ?1 AND early = 1)
                        AND NOT EXISTS (SELECT 1 FROM inodes
                                        WHERE blob = ?1 AND policy = 0 AND early = 0)",
                )?
                .query_row([&id_bytes(id)[..]], |r| r.get(0))?;
            Ok(ok)
        })
    }

    fn set_reservation(&self, id: BlobId, bytes: u64) -> Result<()> {
        self.write(|c| {
            let n = c
                .prepare_cached("UPDATE blobs SET reserved = ?2 WHERE id = ?1")?
                .execute(params![&id_bytes(id)[..], size_i64(bytes)?])?;
            if n == 0 {
                return fail(Error::NotFound);
            }
            Ok(())
        })
    }

    fn set_reservation_if(&self, id: BlobId, expected: u64, new: u64) -> Result<bool> {
        self.write(|c| {
            let n = c
                .prepare_cached("UPDATE blobs SET reserved = ?3 WHERE id = ?1 AND reserved = ?2")?
                .execute(params![
                    &id_bytes(id)[..],
                    size_i64(expected)?,
                    size_i64(new)?
                ])?;
            Ok(n == 1)
        })
    }

    fn reservation(&self, id: BlobId) -> Result<u64> {
        self.read(|c| {
            let n: Option<i64> = c
                .prepare_cached("SELECT reserved FROM blobs WHERE id = ?1")?
                .query_row([&id_bytes(id)[..]], |r| r.get(0))
                .optional()?;
            match n {
                Some(n) => Ok(i64_u64(n)),
                None => fail(Error::NotFound),
            }
        })
    }

    fn reservations(&self) -> Result<Vec<(BlobId, u64)>> {
        self.read(|c| {
            let rows = c
                .prepare_cached("SELECT id, reserved FROM blobs WHERE reserved > 0 ORDER BY id")?
                .query_map([], |r| {
                    let id: [u8; 16] = r.get(0)?;
                    let n: i64 = r.get(1)?;
                    Ok((id_from(id), i64_u64(n)))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
    }
}
