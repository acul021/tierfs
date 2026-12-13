//! `LocalDirStore`: a [`BlobStore`] on a directory of a local or network
//! filesystem. tierfs uses it for L1 (a local filesystem such as ext4) and
//! for L2 (typically a kernel network filesystem mount such as CIFS or NFS).
//!
//! Layout under the root:
//!
//! ```text
//! <root>/blobs/<hex[0..2]>/<hex>   committed blobs
//! <root>/tmp/<hex>                 uncommitted blobs
//! ```
//!
//! `<hex>` is the 32-char lowercase hex form of the [`BlobId`]. The two-char
//! fan-out directories keep each directory at a few thousand entries even
//! with millions of blobs. All directories are created on first use.
//!
//! # Unmounted roots
//!
//! The store never creates its root. If L2 points at a directory on a CIFS
//! mount that is not mounted, [`LocalDirStore::new`] fails instead of writing
//! blobs onto the local disk below the mountpoint.
//!
//! The mount can also disappear while the daemon runs. `new` records the
//! device id (`st_dev`) of the root. `create`, `commit` and the creation of
//! the top-level directories check that the root still has that device id
//! and fail with `Error::Other` (EIO to FUSE) if it changed. When the root
//! is the mountpoint itself, the local directory below it has a different
//! device id. When the root is a subdirectory of the mount, it usually does
//! not exist after an unmount, and the check fails with `Error::NotFound`.
//!
//! # Readahead
//!
//! [`LocalDirStore::with_random_reads`] makes `open_random` advise
//! `POSIX_FADV_RANDOM` on the file: the kernel then reads only the bytes a
//! read asks for. The tier engine opens L2 blobs that way for handles that
//! read them directly, since a network filesystem client may read several
//! MiB ahead of each scattered read. `open` gives no advice, so a copy
//! that reads a blob in order keeps the client's readahead.
//!
//! # CIFS caveats
//!
//! SMB servers may refuse to replace, rename or unlink a file that some
//! client still has open (`EBUSY`, `EACCES`, or a "delete pending" state that
//! keeps the name busy until the last handle closes). Callers must drop every
//! L2 handle on a blob before they re-upload it with `create` and `commit`,
//! and before they `delete` it.

use std::ffi::CString;
use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, FileExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use tierfs_core::{BlobFile, BlobId, BlobStore, Error, Result, Space};

/// Mode of blob files. L1 holds plaintext, so keep it private to the daemon.
const FILE_MODE: u32 = 0o600;
/// Mode of the directories the store creates.
const DIR_MODE: u32 = 0o700;

/// A blob store on a directory. See the crate docs for the layout.
#[derive(Debug, Clone)]
pub struct LocalDirStore {
    root: PathBuf,
    /// Device id of the root when the store was opened.
    root_dev: u64,
    /// `open_random` advises the kernel against readahead (see the crate
    /// docs, "Readahead").
    random_reads: bool,
}

impl LocalDirStore {
    /// Opens the store at `root`. The root must exist and be a directory.
    /// Returns `Error::NotFound` if it does not exist and `Error::NotDir` if it
    /// is something else.
    pub fn new(root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        let meta = fs::metadata(&root).map_err(io_err)?;
        if !meta.is_dir() {
            return Err(Error::NotDir);
        }
        Ok(LocalDirStore {
            root,
            root_dev: meta.dev(),
            random_reads: false,
        })
    }

    /// With `on`, blobs opened with `open_random` get
    /// `posix_fadvise(POSIX_FADV_RANDOM)`, which turns off the kernel's
    /// readahead for them. `open` advises nothing, so copies that read a
    /// blob in order keep the readahead of a network filesystem client.
    pub fn with_random_reads(mut self, on: bool) -> Self {
        self.random_reads = on;
        self
    }

    /// The root directory of the store.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Removes all leftover temporary blobs in `tmp/` and returns how many it
    /// removed. Call it at daemon startup, before any `create`: it also
    /// removes temporary blobs that are still being written.
    pub fn clean_tmp(&self) -> Result<usize> {
        self.check_root()?;
        let entries = match fs::read_dir(self.tmp_dir()) {
            Ok(it) => it,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
            Err(e) => return Err(io_err(e)),
        };
        let mut removed = 0;
        for entry in entries {
            let entry = entry.map_err(io_err)?;
            if !entry.file_type().map_err(io_err)?.is_file() {
                continue;
            }
            match fs::remove_file(entry.path()) {
                Ok(()) => removed += 1,
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(io_err(e)),
            }
        }
        Ok(removed)
    }

    /// Fails unless the root still exists with the device id seen by `new`.
    /// Returns `Error::Other` if the device changed, which means the
    /// filesystem holding the root was unmounted or replaced.
    fn check_root(&self) -> Result<()> {
        let meta = fs::metadata(&self.root).map_err(io_err)?;
        if meta.dev() != self.root_dev {
            return Err(Error::Other(format!(
                "store root {} is on a different device than at startup (unmounted?)",
                self.root.display()
            )));
        }
        Ok(())
    }

    fn blobs_dir(&self) -> PathBuf {
        self.root.join("blobs")
    }

    fn tmp_dir(&self) -> PathBuf {
        self.root.join("tmp")
    }

    fn shard_dir(&self, id: BlobId) -> PathBuf {
        let hex = id.to_hex();
        self.blobs_dir().join(&hex[..2])
    }

    /// The path of the file of blob `id` (committed blobs).
    pub fn blob_path(&self, id: BlobId) -> PathBuf {
        self.shard_dir(id).join(id.to_hex())
    }

    fn tmp_path(&self, id: BlobId) -> PathBuf {
        self.tmp_dir().join(id.to_hex())
    }

    /// Creates `dir` and its missing parents below the root. If this call
    /// created a directory, fsyncs its parent so the new entry survives a
    /// crash. Before it creates a directory directly under the root, it
    /// checks that the root is still on its original device.
    fn ensure_dir(&self, dir: &Path) -> Result<()> {
        if is_existing_dir(dir)? {
            return Ok(());
        }
        let parent = dir.parent();
        match parent {
            Some(p) if p != self.root => self.ensure_dir(p)?,
            _ => self.check_root()?,
        }
        match DirBuilder::new().mode(DIR_MODE).create(dir) {
            Ok(()) => {
                if let Some(p) = parent {
                    sync_dir(p)?;
                }
                Ok(())
            }
            // Another thread created it first.
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists && is_existing_dir(dir)? => Ok(()),
            Err(e) => Err(io_err(e)),
        }
    }
}

/// Tells the kernel that `file` is read at random offsets: no readahead.
/// Advice only, so a failure is ignored (the reads work as before).
fn advise_random(file: &File) {
    use std::os::fd::AsRawFd;
    // SAFETY: fadvise on a file descriptor that `file` owns; it changes no
    // memory.
    let _ = unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_RANDOM) };
}

/// Returns true if `path` is a directory, false if it does not exist, and
/// an error for anything else (a non-directory, or a failed stat such as
/// EIO or EACCES).
fn is_existing_dir(path: &Path) -> Result<bool> {
    match fs::metadata(path) {
        Ok(m) if m.is_dir() => Ok(true),
        Ok(_) => Err(Error::NotDir),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(io_err(e)),
    }
}

/// Fsyncs a directory so renames and new entries in it are durable.
///
/// The Linux CIFS client returns EINVAL or ENOTSUP for fsync on a directory.
/// Those errors are ignored: on CIFS the server decides when metadata is
/// durable, and the client cannot do better.
fn sync_dir(dir: &Path) -> Result<()> {
    let f = File::open(dir).map_err(io_err)?;
    match f.sync_all() {
        Ok(()) => Ok(()),
        Err(e) if is_unsupported_dir_sync(&e) => Ok(()),
        Err(e) => Err(io_err(e)),
    }
}

fn is_unsupported_dir_sync(e: &io::Error) -> bool {
    matches!(
        e.raw_os_error(),
        Some(code) if code == libc::EINVAL || code == libc::ENOTSUP || code == libc::EOPNOTSUPP
    )
}

/// Removes a file. Ok if it was already absent.
fn remove_if_exists(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(io_err(e)),
    }
}

impl BlobStore for LocalDirStore {
    fn open(&self, id: BlobId, writable: bool) -> Result<Box<dyn BlobFile>> {
        let file = OpenOptions::new()
            .read(true)
            .write(writable)
            .open(self.blob_path(id))
            .map_err(io_err)?;
        Ok(Box::new(LocalBlobFile { file }))
    }

    fn open_random(&self, id: BlobId) -> Result<Box<dyn BlobFile>> {
        let file = File::open(self.blob_path(id)).map_err(io_err)?;
        if self.random_reads {
            advise_random(&file);
        }
        Ok(Box::new(LocalBlobFile { file }))
    }

    /// Unlinks an earlier temporary blob of `id` before it creates the new
    /// one, so a handle still open on the old file keeps its own inode and
    /// cannot write into the new one. On CIFS the unlink of a file that is
    /// still open may fail or leave the name busy; see the crate docs.
    fn create(&self, id: BlobId) -> Result<Box<dyn BlobFile>> {
        self.check_root()?;
        self.ensure_dir(&self.tmp_dir())?;
        let path = self.tmp_path(id);
        remove_if_exists(&path)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(FILE_MODE)
            .open(&path)
            .map_err(io_err)?;
        Ok(Box::new(LocalBlobFile { file }))
    }

    /// Fsyncs the temporary blob, renames it over the committed path, and
    /// fsyncs the shard directory. rename(2) replaces an existing blob
    /// atomically; the Linux CIFS client maps it to an SMB rename with
    /// replace-if-exists, which the server may refuse while the old blob is
    /// still open. See the crate docs.
    fn commit(&self, id: BlobId) -> Result<()> {
        self.check_root()?;
        let tmp = self.tmp_path(id);
        // The caller synced the blob already. Syncing again here is cheap
        // when nothing is dirty and makes commit durable on its own.
        File::open(&tmp)
            .and_then(|f| f.sync_all())
            .map_err(io_err)?;
        let shard = self.shard_dir(id);
        self.ensure_dir(&shard)?;
        fs::rename(&tmp, self.blob_path(id)).map_err(io_err)?;
        sync_dir(&shard)?;
        Ok(())
    }

    fn abort(&self, id: BlobId) -> Result<()> {
        remove_if_exists(&self.tmp_path(id))
    }

    fn delete(&self, id: BlobId) -> Result<()> {
        remove_if_exists(&self.blob_path(id))
    }

    fn exists(&self, id: BlobId) -> Result<bool> {
        match fs::metadata(self.blob_path(id)) {
            Ok(m) => Ok(m.is_file()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(io_err(e)),
        }
    }

    fn space(&self) -> Result<Space> {
        statvfs_space(&self.root)
    }

    /// `st_blocks * 512` of the blob file, capped at its length: the bytes
    /// the filesystem has allocated, holes excluded.
    fn allocated(&self, id: BlobId) -> Result<u64> {
        let m = fs::metadata(self.blob_path(id)).map_err(io_err)?;
        Ok(m.blocks().saturating_mul(512).min(m.len()))
    }

    fn list(&self) -> Result<Vec<BlobId>> {
        let blobs = self.blobs_dir();
        let shards = match fs::read_dir(&blobs) {
            Ok(it) => it,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(io_err(e)),
        };
        let mut ids = Vec::new();
        for shard in shards {
            let shard = shard.map_err(io_err)?;
            if !shard.file_type().map_err(io_err)?.is_dir() {
                continue;
            }
            let shard_name = shard.file_name();
            let Some(shard_name) = shard_name.to_str() else {
                continue;
            };
            for entry in fs::read_dir(shard.path()).map_err(io_err)? {
                let entry = entry.map_err(io_err)?;
                if !entry.file_type().map_err(io_err)?.is_file() {
                    continue;
                }
                let name = entry.file_name();
                let Some(name) = name.to_str() else {
                    continue;
                };
                // Accept only the canonical form: lowercase hex in the
                // shard named after its first two chars.
                let Ok(id) = BlobId::from_hex(name) else {
                    continue;
                };
                if id.to_hex() != name || shard_name.len() != 2 || !name.starts_with(shard_name) {
                    continue;
                }
                ids.push(id);
            }
        }
        ids.sort();
        Ok(ids)
    }
}

/// Free and total bytes of the filesystem holding `path`. `free` counts the
/// blocks available to unprivileged users, as `df` shows them.
///
/// The statvfs field types differ between targets (u32 on some 32-bit ones),
/// so the casts to u64 are needed there even though they are no-ops on x86_64.
#[allow(clippy::unnecessary_cast)]
fn statvfs_space(path: &Path) -> Result<Space> {
    let c_path = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| Error::Invalid(format!("path contains NUL: {}", path.display())))?;
    let mut st = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: c_path is a valid NUL-terminated string, and st points to
    // writable memory of the right size. statvfs fills it on success.
    let rc = unsafe { libc::statvfs(c_path.as_ptr(), st.as_mut_ptr()) };
    if rc != 0 {
        return Err(io_err(io::Error::last_os_error()));
    }
    // SAFETY: statvfs returned 0, so it initialized st.
    let st = unsafe { st.assume_init() };
    let frsize = st.f_frsize as u64;
    Ok(Space {
        total: (st.f_blocks as u64).saturating_mul(frsize),
        free: (st.f_bavail as u64).saturating_mul(frsize),
    })
}

/// An open blob file. Uses positioned I/O (`pread`/`pwrite`), so one handle
/// can serve several threads without a shared cursor.
#[derive(Debug)]
pub struct LocalBlobFile {
    file: File,
}

impl BlobFile for LocalBlobFile {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        // pread may return short counts before EOF (signals, network
        // filesystems), so loop until the buffer is full or EOF.
        // Reject a range that ends past u64::MAX up front, so the offset
        // arithmetic in the loop cannot overflow.
        if offset.checked_add(buf.len() as u64).is_none() {
            return Err(Error::Invalid(format!(
                "read of {} bytes at offset {offset} overflows",
                buf.len()
            )));
        }
        let mut done = 0;
        while done < buf.len() {
            match self.file.read_at(&mut buf[done..], offset + done as u64) {
                Ok(0) => break,
                Ok(n) => done += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(io_err(e)),
            }
        }
        Ok(done)
    }

    fn write_at(&self, buf: &[u8], offset: u64) -> Result<()> {
        // Writing past the end leaves a hole, which the filesystem keeps
        // sparse and reads back as zeros.
        self.file.write_all_at(buf, offset).map_err(io_err)
    }

    fn set_len(&self, len: u64) -> Result<()> {
        self.file.set_len(len).map_err(io_err)
    }

    fn len(&self) -> Result<u64> {
        Ok(self.file.metadata().map_err(io_err)?.len())
    }

    fn sync(&self) -> Result<()> {
        self.file.sync_all().map_err(io_err)
    }

    /// `fallocate(FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE)`: the range
    /// reads as zeros and its whole blocks are freed. Filesystems without
    /// hole punching return `EOPNOTSUPP` (`Error::Unsupported` here).
    fn punch_hole(&self, offset: u64, len: u64) -> Result<()> {
        use std::os::fd::AsRawFd;
        if len == 0 {
            return Ok(());
        }
        let (Ok(off), Ok(n)) = (libc::off_t::try_from(offset), libc::off_t::try_from(len)) else {
            return Err(Error::Invalid(format!(
                "punch of {len} bytes at offset {offset} is out of range"
            )));
        };
        loop {
            // SAFETY: fallocate on a descriptor this file owns.
            let rc = unsafe {
                libc::fallocate(
                    self.file.as_raw_fd(),
                    libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
                    off,
                    n,
                )
            };
            if rc == 0 {
                return Ok(());
            }
            let e = io::Error::last_os_error();
            match e.raw_os_error() {
                Some(libc::EINTR) => continue,
                Some(code) if code == libc::EOPNOTSUPP || code == libc::ENOSYS => {
                    return Err(Error::Unsupported)
                }
                _ => return Err(io_err(e)),
            }
        }
    }

    /// `lseek` with `SEEK_DATA`: the range has data if the next data at or
    /// after `offset` starts inside it. A filesystem without support for
    /// holes reports the whole file as data.
    fn has_data(&self, offset: u64, len: u64) -> Result<bool> {
        use std::os::fd::AsRawFd;
        if len == 0 {
            return Ok(false);
        }
        let Ok(off) = libc::off_t::try_from(offset) else {
            return Ok(false);
        };
        // SAFETY: lseek on a descriptor this file owns. Positioned I/O
        // does not use the file offset it moves.
        let rc = unsafe { libc::lseek(self.file.as_raw_fd(), off, libc::SEEK_DATA) };
        if rc < 0 {
            let e = io::Error::last_os_error();
            return match e.raw_os_error() {
                // No data at or after `offset`.
                Some(libc::ENXIO) => Ok(false),
                Some(code) if code == libc::EINVAL || code == libc::EOPNOTSUPP => Ok(true),
                _ => Err(io_err(e)),
            };
        }
        Ok((rc as u64) < offset.saturating_add(len))
    }

    /// `lseek` with `SEEK_HOLE`: the range has a hole if the next hole at
    /// or after `offset` starts inside it. The end of the file counts as a
    /// hole, so a range past it has one. A filesystem without support for
    /// holes knows only that one.
    fn has_hole(&self, offset: u64, len: u64) -> Result<bool> {
        use std::os::fd::AsRawFd;
        if len == 0 {
            return Ok(false);
        }
        let Ok(off) = libc::off_t::try_from(offset) else {
            return Ok(true);
        };
        // SAFETY: lseek on a descriptor this file owns. Positioned I/O
        // does not use the file offset it moves.
        let rc = unsafe { libc::lseek(self.file.as_raw_fd(), off, libc::SEEK_HOLE) };
        if rc < 0 {
            let e = io::Error::last_os_error();
            return match e.raw_os_error() {
                // `offset` is at or past the end of the file.
                Some(libc::ENXIO) => Ok(true),
                Some(code) if code == libc::EINVAL || code == libc::EOPNOTSUPP => Ok(false),
                _ => Err(io_err(e)),
            };
        }
        Ok((rc as u64) < offset.saturating_add(len))
    }
}

/// Converts an I/O error. ENOSPC and EDQUOT become `Error::NoSpace`, so the
/// tier engine can react to a full layer; everything else goes through the
/// `From<io::Error>` mapping of core.
fn io_err(e: io::Error) -> Error {
    match e.raw_os_error() {
        Some(code) if code == libc::ENOSPC || code == libc::EDQUOT => Error::NoSpace,
        _ => e.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn store() -> (TempDir, LocalDirStore) {
        let dir = tempfile::tempdir().unwrap();
        let s = LocalDirStore::new(dir.path()).unwrap();
        (dir, s)
    }

    fn id(n: u128) -> BlobId {
        BlobId(n)
    }

    fn read_all(f: &dyn BlobFile) -> Vec<u8> {
        let len = f.len().unwrap() as usize;
        let mut buf = vec![0u8; len];
        assert_eq!(f.read_at(&mut buf, 0).unwrap(), len);
        buf
    }

    fn put(s: &LocalDirStore, id: BlobId, data: &[u8]) {
        let f = s.create(id).unwrap();
        f.write_at(data, 0).unwrap();
        f.sync().unwrap();
        drop(f);
        s.commit(id).unwrap();
    }

    #[test]
    fn new_requires_existing_dir() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing");
        assert!(matches!(LocalDirStore::new(&missing), Err(Error::NotFound)));
        assert!(!missing.exists(), "new must not create the root");

        let file = dir.path().join("file");
        fs::write(&file, b"x").unwrap();
        assert!(matches!(LocalDirStore::new(&file), Err(Error::NotDir)));
    }

    #[test]
    fn allocated_excludes_holes() {
        let (_dir, s) = store();
        let b = id(7);
        put(&s, b, &[1u8; 8192]);
        assert_eq!(s.allocated(b).unwrap(), 8192);
        // A large sparse extension adds length but (almost) no blocks.
        let f = s.open(b, true).unwrap();
        f.set_len(64 << 20).unwrap();
        drop(f);
        let a = s.allocated(b).unwrap();
        assert!(a < 1 << 20, "sparse tail counted as allocated: {a}");
        assert!(matches!(s.allocated(id(8)), Err(Error::NotFound)));
    }

    #[test]
    fn punch_hole_frees_blocks_and_keeps_length() {
        let (_dir, s) = store();
        let b = id(77);
        put(&s, b, &vec![7u8; 4 << 20]);
        let f = s.open(b, true).unwrap();
        f.punch_hole(1 << 20, 2 << 20).unwrap();
        assert_eq!(f.len().unwrap(), 4 << 20);
        let data = read_all(&*f);
        assert!(data[..1 << 20].iter().all(|&x| x == 7));
        assert!(data[1 << 20..3 << 20].iter().all(|&x| x == 0));
        assert!(data[3 << 20..].iter().all(|&x| x == 7));
        f.punch_hole(0, 0).unwrap();
        drop(f);
        let a = s.allocated(b).unwrap();
        assert!(a <= (2 << 20) + 65536, "punched range still allocated: {a}");
    }

    #[test]
    fn has_data_sees_holes_of_sparse_files() {
        let (_dir, s) = store();
        let b = id(78);
        put(&s, b, &vec![7u8; 1 << 20]);
        let f = s.open(b, true).unwrap();
        f.set_len(16 << 20).unwrap();
        f.write_at(b"x", 12 << 20).unwrap();
        assert!(f.has_data(0, 1 << 20).unwrap());
        assert!(f.has_data(8 << 20, 8 << 20).unwrap());
        // Filesystems without hole support report data everywhere.
        let sparse = !f.has_data(4 << 20, 4 << 20).unwrap();
        if sparse {
            f.punch_hole(0, 1 << 20).unwrap();
            assert!(!f.has_data(0, 1 << 20).unwrap());
            assert!(!f.has_data(13 << 20, 3 << 20).unwrap());
        } else {
            eprintln!("filesystem without SEEK_DATA support, holes not checked");
        }
        assert!(!f.has_data(0, 0).unwrap());
    }

    #[test]
    fn has_hole_sees_holes_and_the_end_of_the_file() {
        let (_dir, s) = store();
        let b = id(79);
        put(&s, b, &vec![7u8; 1 << 20]);
        let f = s.open(b, true).unwrap();
        // Written without preallocation: 4..5 MiB, then 8..9 MiB.
        f.write_at(&vec![1u8; 1 << 20], 4 << 20).unwrap();
        f.write_at(&vec![2u8; 1 << 20], 8 << 20).unwrap();
        assert!(!f.has_hole(0, 1 << 20).unwrap());
        assert!(!f.has_hole(4 << 20, 1 << 20).unwrap());
        assert!(!f.has_hole(0, 0).unwrap());
        // Past the end of the file there is always a hole.
        assert!(f.has_hole(8 << 20, (1 << 20) + 1).unwrap());
        assert!(f.has_hole(10 << 20, 1).unwrap());
        // Filesystems without hole support report the end of the file only.
        if f.has_hole(1 << 20, 3 << 20).unwrap() {
            assert!(f.has_hole(3 << 20, 2 << 20).unwrap());
            assert!(f.has_hole(4 << 20, 4 << 20).unwrap());
            f.write_at(&vec![3u8; 3 << 20], 1 << 20).unwrap();
            assert!(!f.has_hole(0, 5 << 20).unwrap());
            f.punch_hole(2 << 20, 1 << 20).unwrap();
            assert!(f.has_hole(0, 5 << 20).unwrap());
        } else {
            eprintln!("filesystem without SEEK_HOLE support, holes not checked");
        }
    }

    #[test]
    fn directories_are_created_lazily() {
        let (dir, s) = store();
        assert!(!dir.path().join("blobs").exists());
        assert!(!dir.path().join("tmp").exists());
        assert!(s.list().unwrap().is_empty());
        put(&s, id(0xab << 120), b"x");
        let hex = id(0xab << 120).to_hex();
        assert!(dir.path().join("blobs").join("ab").join(&hex).is_file());
        assert!(!dir.path().join("tmp").join(&hex).exists());
    }

    #[test]
    fn create_write_commit_reopen() {
        let (_dir, s) = store();
        let b = id(42);
        let f = s.create(b).unwrap();
        f.write_at(b"hello world", 0).unwrap();
        f.sync().unwrap();
        drop(f);
        assert!(!s.exists(b).unwrap(), "not visible before commit");
        assert!(matches!(s.open(b, false), Err(Error::NotFound)));
        s.commit(b).unwrap();
        assert!(s.exists(b).unwrap());

        let f = s.open(b, false).unwrap();
        assert_eq!(f.len().unwrap(), 11);
        assert_eq!(read_all(&*f), b"hello world");
        // Read-only handles refuse writes.
        assert!(f.write_at(b"x", 0).is_err());
    }

    #[test]
    fn short_read_at_end_and_past_end() {
        let (_dir, s) = store();
        let b = id(1);
        put(&s, b, b"abcdef");
        let f = s.open(b, false).unwrap();
        let mut buf = [0u8; 4];
        assert_eq!(f.read_at(&mut buf, 4).unwrap(), 2);
        assert_eq!(&buf[..2], b"ef");
        assert_eq!(f.read_at(&mut buf, 6).unwrap(), 0);
        assert_eq!(f.read_at(&mut buf, 100).unwrap(), 0);
    }

    #[test]
    fn random_writes_in_place_with_holes() {
        let (_dir, s) = store();
        let b = id(7);
        put(&s, b, b"0123456789");
        let f = s.open(b, true).unwrap();
        f.write_at(b"AB", 3).unwrap();
        // Write past the end: bytes 10..20 become a hole.
        f.write_at(b"XYZ", 20).unwrap();
        assert_eq!(f.len().unwrap(), 23);
        f.sync().unwrap();
        drop(f);

        let f = s.open(b, false).unwrap();
        let mut expected = b"012AB56789".to_vec();
        expected.extend_from_slice(&[0u8; 10]);
        expected.extend_from_slice(b"XYZ");
        assert_eq!(read_all(&*f), expected);
    }

    #[test]
    fn set_len_truncates_and_extends() {
        let (_dir, s) = store();
        let b = id(8);
        put(&s, b, b"0123456789");
        let f = s.open(b, true).unwrap();
        f.set_len(4).unwrap();
        assert_eq!(read_all(&*f), b"0123");
        f.set_len(8).unwrap();
        assert_eq!(read_all(&*f), b"0123\0\0\0\0");
    }

    #[test]
    fn random_reads_read_the_same_bytes() {
        let (_d, s) = store();
        let s = s.with_random_reads(true);
        put(&s, id(7), b"random access");
        let f = s.open_random(id(7)).unwrap();
        let mut buf = [0u8; 6];
        assert_eq!(f.read_at(&mut buf, 7).unwrap(), 6);
        assert_eq!(&buf, b"access");
        assert!(matches!(s.open_random(id(8)), Err(Error::NotFound)));
        // Opened for writing, nothing is advised and writes work.
        let w = s.open(id(7), true).unwrap();
        w.write_at(b"R", 0).unwrap();
        assert_eq!(read_all(&*s.open(id(7), false).unwrap()), b"Random access");
    }

    #[test]
    fn delete_is_idempotent() {
        let (_dir, s) = store();
        let b = id(9);
        put(&s, b, b"data");
        s.delete(b).unwrap();
        assert!(!s.exists(b).unwrap());
        assert!(matches!(s.open(b, false), Err(Error::NotFound)));
        s.delete(b).unwrap();
    }

    #[test]
    fn abort_drops_temp_blob() {
        let (dir, s) = store();
        let b = id(10);
        let f = s.create(b).unwrap();
        f.write_at(b"partial", 0).unwrap();
        drop(f);
        s.abort(b).unwrap();
        assert!(!dir.path().join("tmp").join(b.to_hex()).exists());
        assert!(matches!(s.commit(b), Err(Error::NotFound)));
        assert!(!s.exists(b).unwrap());
        // Abort without a temp blob is fine.
        s.abort(b).unwrap();
    }

    #[test]
    fn abort_keeps_committed_blob() {
        let (_dir, s) = store();
        let b = id(11);
        put(&s, b, b"committed");
        let f = s.create(b).unwrap();
        f.write_at(b"other", 0).unwrap();
        drop(f);
        s.abort(b).unwrap();
        assert_eq!(read_all(&*s.open(b, false).unwrap()), b"committed");
    }

    #[test]
    fn commit_replaces_existing_blob() {
        let (_dir, s) = store();
        let b = id(12);
        put(&s, b, b"old contents, longer");
        let old_reader = s.open(b, false).unwrap();
        put(&s, b, b"new");
        assert_eq!(read_all(&*s.open(b, false).unwrap()), b"new");
        // A handle opened before the commit still sees the old file.
        assert_eq!(read_all(&*old_reader), b"old contents, longer");
        assert_eq!(s.list().unwrap(), vec![b]);
    }

    #[test]
    fn create_replaces_earlier_uncommitted_blob() {
        let (_dir, s) = store();
        let b = id(13);
        let stale = s.create(b).unwrap();
        stale.write_at(b"stale data", 0).unwrap();
        let fresh = s.create(b).unwrap();
        assert_eq!(fresh.len().unwrap(), 0);
        fresh.write_at(b"fresh", 0).unwrap();
        // The stale handle writes into its own unlinked inode.
        stale.write_at(b"ZZZZZZZZZZZZ", 0).unwrap();
        fresh.sync().unwrap();
        drop(fresh);
        s.commit(b).unwrap();
        assert_eq!(read_all(&*s.open(b, false).unwrap()), b"fresh");
    }

    #[test]
    fn list_returns_committed_ids_and_skips_junk() {
        let (dir, s) = store();
        let ids = [
            id(1),
            id(u128::MAX),
            id(0xab << 120 | 5),
            id(0xab << 120 | 6),
        ];
        for b in ids {
            put(&s, b, b"x");
        }
        // Uncommitted blobs are not listed.
        drop(s.create(id(99)).unwrap());

        let blobs = dir.path().join("blobs");
        fs::write(blobs.join("ab").join("not-a-blob"), b"").unwrap();
        fs::write(
            blobs.join("ab").join("ABAB0000000000000000000000000005"),
            b"",
        )
        .unwrap();
        // A valid id in the wrong shard.
        fs::write(blobs.join("ab").join(id(2).to_hex()), b"").unwrap();
        fs::create_dir(blobs.join("ab").join(id(3).to_hex())).unwrap();
        fs::write(blobs.join("stray-file"), b"").unwrap();
        fs::create_dir(blobs.join("zz")).unwrap();

        let mut expected = ids.to_vec();
        expected.sort();
        assert_eq!(s.list().unwrap(), expected);
    }

    #[test]
    fn space_reports_filesystem() {
        let (_dir, s) = store();
        let sp = s.space().unwrap();
        assert!(sp.total > 0);
        assert!(sp.free <= sp.total);
    }

    #[test]
    fn concurrent_positioned_writes() {
        let (_dir, s) = store();
        let b = id(14);
        put(&s, b, b"");
        let f: std::sync::Arc<dyn BlobFile> = s.open(b, true).unwrap().into();
        let threads: Vec<_> = (0..8u8)
            .map(|i| {
                let f = f.clone();
                std::thread::spawn(move || {
                    f.write_at(&[i; 4096], u64::from(i) * 4096).unwrap();
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        let data = read_all(&*f);
        assert_eq!(data.len(), 8 * 4096);
        for (i, chunk) in data.chunks(4096).enumerate() {
            assert!(chunk.iter().all(|&x| x == i as u8));
        }
    }

    #[test]
    fn dir_sync_error_filter() {
        assert!(is_unsupported_dir_sync(&io::Error::from_raw_os_error(
            libc::EINVAL
        )));
        assert!(is_unsupported_dir_sync(&io::Error::from_raw_os_error(
            libc::ENOTSUP
        )));
        assert!(!is_unsupported_dir_sync(&io::Error::from_raw_os_error(
            libc::EIO
        )));
    }

    #[test]
    fn fresh_store_on_same_root_sees_blobs() {
        let (dir, s) = store();
        put(&s, id(20), b"persisted");
        put(&s, id(21), b"other");
        drop(s);
        let s2 = LocalDirStore::new(dir.path()).unwrap();
        assert_eq!(s2.list().unwrap(), vec![id(20), id(21)]);
        assert_eq!(read_all(&*s2.open(id(20), false).unwrap()), b"persisted");
        let f = s2.open(id(21), true).unwrap();
        f.write_at(b"O", 0).unwrap();
        assert_eq!(read_all(&*f), b"Other");
    }

    #[test]
    fn root_on_other_device_refuses_writes() {
        let (dir, good) = store();
        let pending = good.create(id(30)).unwrap();
        pending.write_at(b"x", 0).unwrap();
        drop(pending);

        // Pretend the root was a different filesystem at startup, as when
        // a CIFS mountpoint got unmounted while the daemon runs.
        let mut moved = good.clone();
        moved.root_dev ^= 1;
        assert!(matches!(moved.create(id(31)), Err(Error::Other(_))));
        assert!(matches!(moved.commit(id(30)), Err(Error::Other(_))));
        assert!(matches!(moved.clean_tmp(), Err(Error::Other(_))));
        assert!(
            !dir.path().join("blobs").exists(),
            "no dirs on the wrong device"
        );
        assert!(!dir.path().join("tmp").join(id(31).to_hex()).exists());
        // The temp blob is untouched and commits through the good store.
        good.commit(id(30)).unwrap();
        assert!(good.exists(id(30)).unwrap());
    }

    #[test]
    fn root_on_other_device_blocks_top_level_dirs() {
        let (dir, s) = store();
        let mut moved = s.clone();
        moved.root_dev ^= 1;
        assert!(matches!(
            moved.ensure_dir(&moved.tmp_dir()),
            Err(Error::Other(_))
        ));
        assert!(!dir.path().join("tmp").exists());
    }

    #[test]
    fn removed_root_is_not_recreated() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("store");
        fs::create_dir(&root).unwrap();
        let s = LocalDirStore::new(&root).unwrap();
        fs::remove_dir(&root).unwrap();
        assert!(matches!(s.create(id(32)), Err(Error::NotFound)));
        assert!(!root.exists());
    }

    #[test]
    fn non_dir_in_place_of_tmp_is_not_dir() {
        let (dir, s) = store();
        fs::write(dir.path().join("tmp"), b"").unwrap();
        assert!(matches!(s.create(id(33)), Err(Error::NotDir)));
    }

    #[test]
    fn clean_tmp_removes_leftovers_only() {
        let (dir, s) = store();
        assert_eq!(s.clean_tmp().unwrap(), 0);
        put(&s, id(40), b"committed");
        drop(s.create(id(41)).unwrap());
        drop(s.create(id(42)).unwrap());
        fs::create_dir(dir.path().join("tmp").join("subdir")).unwrap();
        assert_eq!(s.clean_tmp().unwrap(), 2);
        assert!(matches!(s.commit(id(41)), Err(Error::NotFound)));
        assert_eq!(read_all(&*s.open(id(40), false).unwrap()), b"committed");
        assert_eq!(s.clean_tmp().unwrap(), 0);
    }

    #[test]
    fn read_range_overflow_is_invalid() {
        let (_dir, s) = store();
        put(&s, id(50), b"abc");
        let f = s.open(id(50), false).unwrap();
        let mut buf = [0u8; 4];
        assert!(matches!(
            f.read_at(&mut buf, u64::MAX - 1),
            Err(Error::Invalid(_))
        ));
    }

    #[test]
    fn no_space_errors_map_to_no_space() {
        assert!(matches!(
            io_err(io::Error::from_raw_os_error(libc::ENOSPC)),
            Error::NoSpace
        ));
        assert!(matches!(
            io_err(io::Error::from_raw_os_error(libc::EDQUOT)),
            Error::NoSpace
        ));
        assert!(matches!(
            io_err(io::Error::from_raw_os_error(libc::ENOENT)),
            Error::NotFound
        ));
    }
}
