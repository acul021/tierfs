//! The part of the tier engine (`tierfs-tier`) that the FUSE layer uses.
//!
//! `TierFs` is generic over [`Engine`] so that this crate builds and tests
//! without `tierfs-tier`. The unit tests use a fake engine. With the cargo
//! feature `real-tier`, this module implements both traits for
//! `tierfs_tier::Tier` and `tierfs_tier::Handle` by forwarding to the methods
//! of the same names.

use tierfs_core::{BlobId, Ino, LayerSpace, Released, Result};

/// The tier engine as seen by the filesystem.
pub trait Engine: Send + Sync + 'static {
    type Handle: EngineHandle;

    /// Opens the blob of file `ino`. With `write = true` the handle may
    /// write; the open itself fetches nothing (lazy), and the handle keeps
    /// the blob neither in L1 nor from upload until its first write. That
    /// write brings the whole blob into L1 (failing with `NoSpace` if it
    /// does not fit) and copies it on write if it is shared. The engine also creates
    /// the empty L1 blob of a file that `MetaStore::create` just made.
    fn open_ino(&self, ino: Ino, write: bool) -> Result<Self::Handle>;

    /// Points file `dst` at the blob of file `src` (`MetaStore::share_blob`)
    /// and repoints the open handles of `dst`, atomically with respect to
    /// writes through them. Returns the orphaned old blob of `dst`.
    fn share(&self, src: Ino, dst: Ino) -> Result<Released>;

    /// A truncation of file `ino` to `len` that changes nothing: if the file
    /// has that length already, cuts the reservation of its blob down to
    /// `len` and returns true, without opening the file, fetching it or
    /// recording a write. False if the length differs or another length
    /// change runs: the caller then truncates through a writable handle.
    fn keep_len(&self, ino: Ino, len: u64) -> Result<bool>;

    /// Deletes blobs whose last reference went away. Best effort. Blobs
    /// with open handles are deleted when their last handle is released.
    fn delete_blobs(&self, ids: &[BlobId]);

    /// Blocks until the whole blob is in L1.
    fn ensure_l1(&self, id: BlobId) -> Result<()>;

    /// Reserves L1 space for the first `bytes` bytes of blob `id` without
    /// allocating anything (`fallocate`). May evict to make room.
    /// `Error::NoSpace` if it cannot fit. Returns the reservation the blob
    /// had before. A blob without an L1 copy needs nothing inside its size;
    /// past it, the blob is fetched first.
    fn reserve(&self, id: BlobId, bytes: u64) -> Result<u64>;

    /// Undoes `reserve(id, reserved)` that returned `previous`, unless the
    /// reservation changed since.
    fn restore_reservation(&self, id: BlobId, reserved: u64, previous: u64);

    /// The space of each layer, hottest first. `statfs` combines them with
    /// `tierfs_core::fs_space`.
    fn layer_spaces(&self) -> Result<Vec<LayerSpace>>;

    /// A retag changed the policy or the early flag of files that use
    /// these blobs (`MetaStore::retag_changed`). The engine's trace records
    /// their new state. The default does nothing.
    fn policy_changed(&self, ids: &[BlobId]) {
        let _ = ids;
    }
}

/// An open blob. Dropping it is the release.
pub trait EngineHandle: Send + Sync + 'static {
    /// The blob the handle currently points at (it changes on copy on write).
    fn blob_id(&self) -> BlobId;
    /// Makes the file private (copy on write if the blob is shared) without
    /// writing. Returns the blob backing the file afterwards. Needs a
    /// writable handle, which counts as a writer from here on (the blob
    /// stays in L1 while it is open). Only a copy brings the blob into
    /// L1.
    fn make_private(&self) -> Result<BlobId>;
    fn read_at(&self, buf: &mut [u8], off: u64) -> Result<usize>;
    fn write_at(&self, buf: &[u8], off: u64) -> Result<()>;
    fn set_len(&self, len: u64) -> Result<()>;
    fn sync(&self) -> Result<()>;
}

#[cfg(feature = "real-tier")]
mod real {
    use super::{Engine, EngineHandle};
    use tierfs_core::{BlobId, Ino, LayerSpace, Released, Result};
    use tierfs_tier::{Handle, Tier};

    impl Engine for Tier {
        type Handle = Handle;

        fn open_ino(&self, ino: Ino, write: bool) -> Result<Handle> {
            Tier::open_ino(self, ino, write)
        }

        fn share(&self, src: Ino, dst: Ino) -> Result<Released> {
            Tier::share(self, src, dst)
        }

        fn keep_len(&self, ino: Ino, len: u64) -> Result<bool> {
            Tier::keep_len(self, ino, len)
        }

        fn delete_blobs(&self, ids: &[BlobId]) {
            Tier::delete_blobs(self, ids)
        }

        fn ensure_l1(&self, id: BlobId) -> Result<()> {
            Tier::ensure_l1(self, id)
        }

        fn reserve(&self, id: BlobId, bytes: u64) -> Result<u64> {
            Tier::reserve(self, id, bytes)
        }

        fn restore_reservation(&self, id: BlobId, reserved: u64, previous: u64) {
            Tier::restore_reservation(self, id, reserved, previous)
        }

        fn layer_spaces(&self) -> Result<Vec<LayerSpace>> {
            Tier::layer_spaces(self)
        }

        fn policy_changed(&self, ids: &[BlobId]) {
            Tier::policy_changed(self, ids)
        }
    }

    impl EngineHandle for Handle {
        fn blob_id(&self) -> BlobId {
            Handle::blob_id(self)
        }

        fn make_private(&self) -> Result<BlobId> {
            Handle::make_private(self)
        }

        fn read_at(&self, buf: &mut [u8], off: u64) -> Result<usize> {
            Handle::read_at(self, buf, off)
        }

        fn write_at(&self, buf: &[u8], off: u64) -> Result<()> {
            Handle::write_at(self, buf, off)
        }

        fn set_len(&self, len: u64) -> Result<()> {
            Handle::set_len(self, len)
        }

        fn sync(&self) -> Result<()> {
            Handle::sync(self)
        }
    }
}
