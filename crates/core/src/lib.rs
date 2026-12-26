//! Shared types and traits of tierfs. This crate is the contract between the
//! other crates, so a change here touches all of them.
//!
//! Model: the filesystem namespace (directories, names, inodes, attributes)
//! lives in a [`MetaStore`]. File contents live in blobs, addressed by
//! [`BlobId`], in one or two [`BlobStore`]s (L1 = local disk, L2 = remote,
//! e.g. a CIFS mount). Names never reach a blob store, so renames and moves are
//! metadata operations, and a whole-file copy can share one blob.
//!
//! Each inode has a [`Policy`]:
//! - `Pinned`: L1 is the storage. The blob is never uploaded and never evicted.
//! - `Tiered`: L2 is the storage and L1 is a cache. The blob is uploaded after
//!   it was written, and its L1 copy may be evicted once L2 has it.
//!
//! A blob can be shared by several inodes (whole-file copy). It is uploaded
//! if at least one referencing inode is Tiered (refs > pinned_refs), and its
//! L1 copy may be evicted only if no referencing inode is Pinned
//! (pinned_refs == 0). So copying a pinned file into a tiered directory costs
//! no data copy: the shared blob gets uploaded and stays in L1 until the
//! pinned original is gone.

use std::ffi::{OsStr, OsString};
use std::fmt;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

mod chunks;
mod space;
pub use chunks::{
    slot_count, Bits, ChunkMap, Geometry, CHUNK_ALIGN, CHUNK_SIZE, MAX_FILE_SIZE, SLOT_SIZE,
};
pub use space::{fs_space, FsSpace, LayerRole, LayerSpace};

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub enum Error {
    NotFound,
    Exists,
    NotEmpty,
    NotDir,
    IsDir,
    /// Operation not supported (e.g. a rename flag we do not implement).
    Unsupported,
    /// Bad argument from the caller.
    Invalid(String),
    /// Authentication failure or malformed data in a blob store.
    Corrupt(String),
    /// Not enough space in a layer.
    NoSpace,
    /// A file would grow beyond [`MAX_FILE_SIZE`].
    FileTooBig,
    Io(std::io::Error),
    Other(String),
}

impl Error {
    /// The errno FUSE should return for this error.
    pub fn errno(&self) -> i32 {
        match self {
            Error::NotFound => libc::ENOENT,
            Error::Exists => libc::EEXIST,
            Error::NotEmpty => libc::ENOTEMPTY,
            Error::NotDir => libc::ENOTDIR,
            Error::IsDir => libc::EISDIR,
            Error::Unsupported => libc::EOPNOTSUPP,
            Error::Invalid(_) => libc::EINVAL,
            Error::Corrupt(_) => libc::EIO,
            Error::NoSpace => libc::ENOSPC,
            Error::FileTooBig => libc::EFBIG,
            Error::Io(e) => e.raw_os_error().unwrap_or(libc::EIO),
            Error::Other(_) => libc::EIO,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::NotFound => write!(f, "not found"),
            Error::Exists => write!(f, "already exists"),
            Error::NotEmpty => write!(f, "directory not empty"),
            Error::NotDir => write!(f, "not a directory"),
            Error::IsDir => write!(f, "is a directory"),
            Error::Unsupported => write!(f, "operation not supported"),
            Error::Invalid(m) => write!(f, "invalid argument: {m}"),
            Error::Corrupt(m) => write!(f, "corrupt data: {m}"),
            Error::NoSpace => write!(f, "no space left"),
            Error::FileTooBig => write!(f, "file too large"),
            Error::Io(e) => write!(f, "io: {e}"),
            Error::Other(m) => write!(f, "{m}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        match e.kind() {
            std::io::ErrorKind::NotFound => Error::NotFound,
            std::io::ErrorKind::AlreadyExists => Error::Exists,
            _ => Error::Io(e),
        }
    }
}

pub type Result<T> = std::result::Result<T, Error>;

// ---------------------------------------------------------------------------
// Ids, layers, policy
// ---------------------------------------------------------------------------

/// Random 128-bit id of a blob. Rendered as 32 lowercase hex chars.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct BlobId(pub u128);

impl BlobId {
    pub fn to_hex(&self) -> String {
        format!("{:032x}", self.0)
    }
    pub fn from_hex(s: &str) -> Result<Self> {
        if s.len() != 32 {
            return Err(Error::Invalid(format!("blob id {s:?}")));
        }
        u128::from_str_radix(s, 16)
            .map(BlobId)
            .map_err(|_| Error::Invalid(format!("blob id {s:?}")))
    }
}

impl fmt::Debug for BlobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "BlobId({})", self.to_hex())
    }
}

impl fmt::Display for BlobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Layer {
    L1,
    L2,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Policy {
    /// L1 is the storage; never uploaded, never evicted.
    Pinned,
    /// L2 is the storage; L1 is an evictable cache.
    Tiered,
}

/// Maps a path inside the mount (absolute, starting at "/") to its policy.
/// Implemented by `tierfs-config`.
pub trait PolicyResolver: Send + Sync {
    fn policy_for(&self, path: &Path) -> Policy;
    /// True if blobs written under `path` are uploaded chunk by chunk while
    /// they are still being written (the `upload_early` rule option). The
    /// default is false.
    fn upload_early_for(&self, path: &Path) -> bool {
        let _ = path;
        false
    }
}

// ---------------------------------------------------------------------------
// Blob stores
// ---------------------------------------------------------------------------

/// Free and total bytes of the filesystem a store lives on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Space {
    pub total: u64,
    pub free: u64,
}

/// An open blob. Offsets and lengths are plaintext bytes: an encrypting
/// wrapper hides its chunk format behind this trait.
///
/// Holes: bytes never written read as zeros (like a sparse file).
#[allow(clippy::len_without_is_empty)]
pub trait BlobFile: Send + Sync {
    /// Reads up to `buf.len()` bytes at `offset`. Returns fewer only at end of
    /// blob; returns 0 at or past the end.
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize>;
    /// Writes all of `buf` at `offset`, growing the blob if needed.
    fn write_at(&self, buf: &[u8], offset: u64) -> Result<()>;
    /// Truncates or extends (with zeros) to `len`.
    fn set_len(&self, len: u64) -> Result<()>;
    /// Plaintext length.
    fn len(&self) -> Result<u64>;
    /// Flushes data and metadata to stable storage.
    fn sync(&self) -> Result<()>;
    /// Frees the storage of the plaintext bytes `offset..offset + len`
    /// without changing the length. An implementation may free less than
    /// the range (only whole blocks, or for the encrypted store only whole
    /// 64 KiB chunks, [`CHUNK_ALIGN`]) but never anything outside it. The
    /// bytes it freed read as zeros afterwards; the others keep their data.
    /// A range that starts and ends on multiples of [`CHUNK_ALIGN`], or ends
    /// at the end of the blob, reads as zeros as a whole (chunk geometries
    /// are aligned so, see [`Geometry::is_valid`]). The default returns
    /// `Error::Unsupported`.
    fn punch_hole(&self, offset: u64, len: u64) -> Result<()> {
        let _ = (offset, len);
        Err(Error::Unsupported)
    }
    /// False if the bytes `offset..offset + len` are known to hold no data:
    /// a hole of a sparse file (never written, or punched), which reads as
    /// zeros and takes no space. True if they may hold data. The default
    /// returns true.
    fn has_data(&self, offset: u64, len: u64) -> Result<bool> {
        let _ = (offset, len);
        Ok(true)
    }
    /// True if some part of the bytes `offset..offset + len` is known to be
    /// a hole: never written or punched, or past the end of the blob. False
    /// if the store knows of no hole there. Only a hint: a store may miss
    /// holes, or report freshly written data as a hole on a buggy
    /// filesystem. The default returns false.
    fn has_hole(&self, offset: u64, len: u64) -> Result<bool> {
        let _ = (offset, len);
        Ok(false)
    }
}

/// A flat store of blobs keyed by [`BlobId`]. One instance per layer.
///
/// Writes to a new blob go to a temporary object first: `create` opens it,
/// `commit` makes it visible under its id atomically (replacing an existing
/// blob with that id), `abort` drops it. `open(id, true)` edits a committed
/// blob in place; L1 uses that for random writes by applications.
pub trait BlobStore: Send + Sync {
    /// Opens a committed blob. Error::NotFound if absent.
    fn open(&self, id: BlobId, writable: bool) -> Result<Box<dyn BlobFile>>;
    /// Opens a committed blob for reading at scattered offsets, in reads
    /// that the caller sizes itself: a store may turn off the kernel's
    /// readahead for it. Copies that read a blob in order use `open`. The
    /// default is `open(id, false)`.
    fn open_random(&self, id: BlobId) -> Result<Box<dyn BlobFile>> {
        self.open(id, false)
    }
    /// Creates an empty temporary blob for `id`, replacing an earlier
    /// uncommitted one.
    fn create(&self, id: BlobId) -> Result<Box<dyn BlobFile>>;
    /// Atomically publishes the temporary blob of `id`. The caller has called
    /// `sync` on it and dropped its handle.
    fn commit(&self, id: BlobId) -> Result<()>;
    /// Deletes the temporary blob of `id` if there is one.
    fn abort(&self, id: BlobId) -> Result<()>;
    /// Deletes the committed blob. Ok if already absent.
    fn delete(&self, id: BlobId) -> Result<()>;
    fn exists(&self, id: BlobId) -> Result<bool>;
    /// Space of the underlying filesystem.
    fn space(&self) -> Result<Space>;
    /// All committed blob ids (for garbage collection and fsck). May be slow.
    fn list(&self) -> Result<Vec<BlobId>>;
    /// Plaintext bytes of the committed blob `id` that are physically
    /// allocated (holes excluded). Used to tell how much of a `fallocate`
    /// reservation is still outstanding, so an approximation is fine. The
    /// default is the blob length, which treats every blob as fully
    /// allocated.
    fn allocated(&self, id: BlobId) -> Result<u64> {
        self.open(id, false)?.len()
    }
}

// ---------------------------------------------------------------------------
// Metadata
// ---------------------------------------------------------------------------

pub type Ino = u64;
pub const ROOT_INO: Ino = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileKind {
    File,
    Dir,
    Symlink,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Attr {
    pub ino: Ino,
    pub kind: FileKind,
    /// Plaintext size for files, target length for symlinks, 0 for dirs.
    pub size: u64,
    /// Permission bits only (no file type bits).
    pub perm: u16,
    pub uid: u32,
    pub gid: u32,
    pub nlink: u32,
    pub atime: SystemTime,
    pub mtime: SystemTime,
    pub ctime: SystemTime,
    /// Effective policy of this inode (meaningful for files).
    pub policy: Policy,
}

/// Fields to change in `setattr`; `None` leaves a field alone.
/// A size change only updates metadata: the caller resizes the blob. The
/// tier engine records the size of its truncations itself (a handle's
/// `set_len`), so callers that truncate through it pass no size.
#[derive(Clone, Debug, Default)]
pub struct SetAttr {
    pub size: Option<u64>,
    pub perm: Option<u16>,
    pub uid: Option<u32>,
    pub gid: Option<u32>,
    pub atime: Option<SystemTime>,
    pub mtime: Option<SystemTime>,
}

impl SetAttr {
    /// True if no field is set. A `setattr` with it still moves the
    /// ctime (Linux does so for `chown(f, -1, -1)`).
    pub fn is_empty(&self) -> bool {
        self.size.is_none()
            && self.perm.is_none()
            && self.uid.is_none()
            && self.gid.is_none()
            && self.atime.is_none()
            && self.mtime.is_none()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirEntry {
    pub ino: Ino,
    pub name: OsString,
    pub kind: FileKind,
}

/// Parameters for creating an inode.
#[derive(Clone, Debug)]
pub struct NewNode {
    pub kind: FileKind,
    pub perm: u16,
    pub uid: u32,
    pub gid: u32,
    /// For symlinks: the target. Ignored otherwise.
    pub symlink_target: Option<PathBuf>,
}

/// Where a blob's bytes are, as far as metadata knows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlobState {
    pub id: BlobId,
    /// Plaintext size.
    pub size: u64,
    /// L1 holds every chunk (see [`ChunkMap`]): a complete, current copy.
    pub in_l1: bool,
    /// L2 holds a copy of every chunk (current where the chunk is not dirty).
    pub in_l2: bool,
    /// Some chunk was modified in L1 after its last upload (or was never
    /// uploaded).
    pub dirty: bool,
    /// Number of inodes referencing this blob.
    pub refs: u32,
    /// Number of referencing inodes whose policy is Pinned.
    pub pinned_refs: u32,
    /// Last open or read through the filesystem, for LRU eviction.
    pub last_access: SystemTime,
    /// Last write, for the upload delay.
    pub last_write: SystemTime,
}

impl BlobState {
    pub fn is_pinned(&self) -> bool {
        self.pinned_refs > 0
    }
}

/// What the caller has to do after a namespace change.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Released {
    /// Blobs whose last reference went away: delete them from L1 and L2,
    /// after [`MetaStore::make_durable`] (the change may not be durable
    /// yet).
    pub orphaned: Vec<BlobId>,
}

/// Change of a blob's layer flags. `None` leaves a flag alone. A given flag
/// sets the bit of every chunk ([`ChunkMap::apply`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LayerUpdate {
    pub in_l1: Option<bool>,
    pub in_l2: Option<bool>,
    pub dirty: Option<bool>,
}

/// Persistent namespace and blob bookkeeping. All methods are atomic
/// (one transaction each) and safe to call from many threads.
///
/// Files get a fresh blob at creation. Hard links share the inode; a
/// whole-file clone shares the blob between two inodes (copy on write is the
/// caller's job, see `replace_blob`).
pub trait MetaStore: Send + Sync {
    // -- namespace --
    fn lookup(&self, parent: Ino, name: &OsStr) -> Result<Attr>;
    fn getattr(&self, ino: Ino) -> Result<Attr>;
    fn setattr(&self, ino: Ino, set: &SetAttr) -> Result<Attr>;
    /// Entries of a directory, without "." and "..", in a stable order.
    /// `offset` is the number of entries to skip.
    fn readdir(&self, dir: Ino, offset: u64) -> Result<Vec<DirEntry>>;
    /// Creates a file, dir or symlink. `policy` is the policy of the new
    /// path, resolved by the caller. A file gets a new empty blob
    /// (in_l1 = true, dirty = true; the caller creates it in L1).
    fn create(&self, parent: Ino, name: &OsStr, node: &NewNode, policy: Policy) -> Result<Attr>;
    fn unlink(&self, parent: Ino, name: &OsStr) -> Result<Released>;
    fn rmdir(&self, parent: Ino, name: &OsStr) -> Result<()>;
    /// Moves `name` to `new_name`, replacing a non-directory target or an
    /// empty directory target. Does not change policies; call `retag`.
    fn rename(
        &self,
        parent: Ino,
        name: &OsStr,
        new_parent: Ino,
        new_name: &OsStr,
    ) -> Result<Released>;
    fn link(&self, ino: Ino, new_parent: Ino, new_name: &OsStr) -> Result<Attr>;
    fn readlink(&self, ino: Ino) -> Result<PathBuf>;
    /// Paths of an inode (several with hard links), absolute from the mount root.
    fn paths(&self, ino: Ino) -> Result<Vec<PathBuf>>;
    /// Paths of every inode that references blob `id` (several with hard
    /// links or whole-file copies), absolute from the mount root, in a
    /// stable order. Used to label metrics by config rule, so it is called
    /// when a blob starts being tracked, not on every read.
    ///
    /// The default returns `Error::Unsupported`; callers then fall back to
    /// the default label. Implementations that cannot answer may keep the
    /// default.
    fn blob_paths(&self, id: BlobId) -> Result<Vec<PathBuf>> {
        let _ = id;
        Err(Error::Unsupported)
    }
    /// Recomputes the policy of `ino` and everything below it with
    /// `resolver` (an inode is Pinned if any of its paths is). The
    /// `pinned_refs` of a blob are computed from the policies of its
    /// inodes, so they follow. It also recomputes whether each
    /// inode uploads early: some path of it is under `upload_early`
    /// (`PolicyResolver::upload_early_for`), and none is pinned without
    /// it.
    fn retag(&self, ino: Ino, resolver: &dyn PolicyResolver) -> Result<()>;
    /// `retag`, returning the blobs of the files whose policy or early
    /// flag it changed, each once. The engine's trace records their new
    /// state. The default retags and returns none.
    fn retag_changed(&self, ino: Ino, resolver: &dyn PolicyResolver) -> Result<Vec<BlobId>> {
        self.retag(ino, resolver).map(|()| Vec::new())
    }

    // -- blobs --
    fn blob_of(&self, ino: Ino) -> Result<BlobId>;
    fn blob(&self, id: BlobId) -> Result<BlobState>;
    /// Points `dst` (a file) at the blob of `src` (a file), dropping the old
    /// blob of `dst`. Used for whole-file copies. Updates size of `dst`.
    fn share_blob(&self, src: Ino, dst: Ino) -> Result<Released>;
    /// Points `ino` at a new blob `new` (already present in L1, dirty) with
    /// the given size. Used for copy on write when a shared blob is written.
    fn replace_blob(&self, ino: Ino, new: BlobId, size: u64) -> Result<Released>;
    fn update_layers(&self, id: BlobId, update: LayerUpdate) -> Result<()>;
    /// Records a write of the whole blob: sets the blob size (also the size
    /// of every inode referencing it, with the chunk bits resized as in
    /// [`ChunkMap::resize`]), marks every chunk in L1 dirty, and sets
    /// last_write = now. The tier engine uses `write_chunks`, which marks
    /// only the chunks a write touched.
    fn record_write(&self, id: BlobId, size: u64, now: SystemTime) -> Result<()>;
    fn record_access(&self, id: BlobId, now: SystemTime) -> Result<()>;
    /// refs > pinned_refs (at least one Tiered reference), dirty, in L1,
    /// last_write <= `quiet_since`; oldest write first.
    fn upload_candidates(&self, quiet_since: SystemTime, limit: usize) -> Result<Vec<BlobState>>;
    /// pinned_refs == 0, with every chunk or some chunks in L1 (a blob
    /// whose uploaded chunks were punched counts), in L2, not dirty; least
    /// recently accessed first (by `last_access`, then id). With `after`,
    /// only the candidates that come after that `(last_access, id)` in
    /// this order: the next page.
    fn eviction_candidates(
        &self,
        after: Option<(SystemTime, BlobId)>,
        limit: usize,
    ) -> Result<Vec<BlobState>>;
    /// Bytes of blobs in L1: the whole size of a blob in L1, and for a blob
    /// with punched chunks the bytes its L1 file still holds, which are the
    /// chunks with the `l1` bit and the dirty ones
    /// ([`ChunkMap::l1_bytes`]). A blob with no `l1` bit at all does not
    /// count.
    fn l1_bytes(&self) -> Result<u64>;

    // -- chunks --
    /// The chunk bits of blob `id` (see [`ChunkMap`]). The default derives
    /// uniform bits from the blob-level flags, for stores that keep no
    /// chunk state.
    fn chunks(&self, id: BlobId) -> Result<ChunkMap> {
        let b = self.blob(id)?;
        Ok(ChunkMap::uniform(
            b.size,
            Geometry::DEFAULT,
            b.in_l1,
            b.in_l2,
            b.dirty,
        ))
    }
    /// Replaces the chunk bits and the size of blob `id` with `map` and
    /// derives `in_l1`, `in_l2` and `dirty` from them, in one transaction.
    /// Every inode that uses the blob gets its size, also without `write`.
    /// With `write`, it also records a write at that time: `last_write` of
    /// the blob, and mtime and ctime of every inode that uses it.
    /// The `unchecked` bits are stored, the `data` bits of `map` are not
    /// (`write_chunks_slots` stores them), so `map` may lack them. The
    /// stored ones follow the size and the geometry: a size change drops
    /// the bits past the shorter of the two lengths, and a change of the
    /// geometry keeps every bit under its new chunk index.
    /// The default maps this onto `record_write` and `update_layers`.
    fn write_chunks(&self, id: BlobId, map: &ChunkMap, write: Option<SystemTime>) -> Result<()> {
        if let Some(now) = write {
            self.record_write(id, map.size, now)?;
        }
        self.update_layers(id, map.layers())
    }
    /// Sets the `l1` bit of the chunks of blob `id` whose bit is set in
    /// `l1`, and of its dirty chunks ([`ChunkMap::restore_l1`]), and
    /// derives the flags, in one
    /// transaction: the undo of a whole-blob eviction, which must not mark
    /// chunks in L1 that were punched before it. The default reads the bits
    /// and writes them back with `write_chunks`.
    fn restore_l1(&self, id: BlobId, l1: &Bits) -> Result<()> {
        let mut map = self.chunks(id)?;
        map.restore_l1(l1);
        self.write_chunks(id, &map, None)
    }
    /// Like `write_chunks(id, map, None)`, and stores the `data` bits of
    /// the given chunks (taken from `map.data`, see [`ChunkMap`]) in the
    /// same transaction, which is durable: what a sync point of the tier
    /// engine commits, or a whole-blob upload, for chunks that become
    /// clean. `write_chunks` never stores the `data` bits of its map; it
    /// only keeps the stored ones in step with the size and the geometry.
    /// The `data` bits of a chunk are only
    /// used while it is clean, so a chunk becomes clean only through this
    /// call. The default stores no `data` bits.
    fn write_chunks_slots(&self, id: BlobId, map: &ChunkMap, chunks: &[u64]) -> Result<()> {
        let _ = chunks;
        self.write_chunks(id, map, None)
    }
    /// Records a write that changed neither the size nor the chunk bits of
    /// blob `id`: sets `last_write`, and mtime and ctime of every inode that
    /// uses it, to `now`. The default rewrites the chunk bits as they are
    /// with `write_chunks`.
    fn touch_write(&self, id: BlobId, now: SystemTime) -> Result<()> {
        let map = self.chunks(id)?;
        self.write_chunks(id, &map, Some(now))
    }
    /// Dirty blobs that are uploaded (a tiered inode or one with the
    /// `upload_early` option uses them), oldest write first, each with its
    /// number of dirty chunks: for the `chunks_dirty` gauge. The default
    /// reads the chunk bits of every upload candidate.
    fn dirty_chunk_counts(&self, limit: usize) -> Result<Vec<(BlobId, u64)>> {
        let all = SystemTime::now() + std::time::Duration::from_secs(100 * 365 * 24 * 3600);
        let mut ids: Vec<BlobId> = self
            .upload_candidates(all, limit)?
            .into_iter()
            .chain(self.early_upload_candidates(None, limit)?)
            .map(|b| b.id)
            .collect();
        ids.sort_unstable();
        ids.dedup();
        ids.truncate(limit);
        Ok(ids
            .into_iter()
            .filter_map(|id| Some((id, self.chunks(id).ok()?.dirty_chunks())))
            .collect())
    }
    /// Dirty blobs that an inode with the `upload_early` option uses,
    /// oldest write first (by `last_write`, then by id). Their chunks are
    /// uploaded while the blob is still written. With `after` (the
    /// `last_write` and id of the last blob of the previous batch), only
    /// the blobs that come after it in that order, so a caller can walk
    /// through all of them in batches. The default has none.
    fn early_upload_candidates(
        &self,
        after: Option<(SystemTime, BlobId)>,
        limit: usize,
    ) -> Result<Vec<BlobState>> {
        let _ = (after, limit);
        Ok(Vec::new())
    }
    /// Blobs with chunks that may be punched out of L1 (in L1 and L2, not
    /// dirty, not the last chunk, see [`ChunkMap::punchable`]) that
    /// [`MetaStore::punch_allowed`] allows, least recently accessed first,
    /// each with the bytes of those chunks. The default has none.
    fn punch_candidates(&self, limit: usize) -> Result<Vec<(BlobState, u64)>> {
        let _ = limit;
        Ok(Vec::new())
    }
    /// Makes every change committed so far survive a power failure: what
    /// `fsync` of a file asks for after its data. Cheap when nothing was
    /// committed since the last durable commit. The default does nothing.
    fn make_durable(&self) -> Result<()> {
        Ok(())
    }
    /// Blobs that are dirty and not wholly in L1: those that may have a
    /// dirty chunk without its `l1` bit, which the engine repairs at its
    /// start. The default has none.
    fn dirty_not_in_l1(&self) -> Result<Vec<BlobId>> {
        Ok(Vec::new())
    }
    /// True if the second eviction stage may punch chunks of blob `id`:
    /// an inode with the `upload_early` option uses it, and no pinned inode
    /// without the option does. `Error::NotFound` if the blob does not
    /// exist. The default allows none.
    fn punch_allowed(&self, id: BlobId) -> Result<bool> {
        self.blob(id)?;
        Ok(false)
    }

    // -- reservations (fallocate) --
    /// Sets the reservation of blob `id` to `bytes`: the L1 space a
    /// `fallocate` promised to the file. 0 clears it. The reservation goes
    /// away with the blob. `Error::NotFound` if the blob does not exist.
    fn set_reservation(&self, id: BlobId, bytes: u64) -> Result<()>;
    /// Sets the reservation of blob `id` to `new` only if it is `expected`
    /// now (compare and set). Returns false, changing nothing, if the
    /// reservation differs or the blob does not exist. Every change other
    /// than a fresh reservation uses this, so it cannot undo a concurrent
    /// enlargement.
    fn set_reservation_if(&self, id: BlobId, expected: u64, new: u64) -> Result<bool>;
    /// The reservation of blob `id` (0 if it has none). `Error::NotFound`
    /// if the blob does not exist.
    fn reservation(&self, id: BlobId) -> Result<u64>;
    /// All blobs with a reservation above 0, with their reserved bytes.
    fn reservations(&self) -> Result<Vec<(BlobId, u64)>>;
}
