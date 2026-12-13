//! Encryption layer for tierfs blob stores.
//!
//! [`EncryptedStore`] wraps any [`BlobStore`] and stores every blob in a
//! chunked AEAD format that supports random-access reads and writes. Callers
//! see plaintext offsets and lengths only.
//!
//! # On-disk format (version 2)
//!
//! ```text
//! offset 0     header, 144 bytes
//!   0..8       magic "TIERFSC\0"
//!   8..12      version, u32 little endian (2)
//!   12..16     reserved, zero
//!   16..32     file salt, 16 random bytes drawn by `create`
//!   32..88     header slot 0
//!   88..144    header slot 1
//! offset 144   chunk 0, chunk 1, ... chunk i at 144 + i * 65576
//! ```
//!
//! A header slot is `nonce (24 B) || ciphertext (16 B) || tag (16 B)`. The
//! plaintext is a sequence number and the plaintext length of the blob, both
//! u64 little endian. A header update increments the sequence number and
//! writes slot `seq % 2`, so it is a single 56-byte write and the other slot
//! still holds the previous state. On read, the valid slot with the highest
//! sequence number wins. An all-zero slot is unused.
//!
//! Plaintext is split into chunks of 64 KiB. Chunk `i` is stored at a fixed
//! position as `nonce (24 B) || ciphertext || tag (16 B)`, encrypted with
//! XChaCha20-Poly1305 under a fresh random nonce on every write. The
//! associated data of a chunk is the format version, the file salt, the blob
//! id and the chunk index. A header slot binds the version, the salt, the
//! blob id and the slot number. So a chunk moved to another position, copied
//! from another blob, or copied from another upload of the same blob id (a
//! different salt) fails authentication. Changing the salt in the header
//! makes every chunk and both header slots fail.
//!
//! Every chunk is stored full (64 KiB of plaintext) except the chunk that is
//! physically last in the inner file. That one may be shorter, so small files
//! stay small. Its stored size follows from the inner file length. It holds
//! at least the plaintext bytes the header length requires, and possibly more.
//!
//! A chunk area that is entirely zero on disk is a hole and reads as zeros.
//! Growing a blob with `set_len` extends the inner file with zeros, which
//! creates holes. A write into a hole encrypts a whole chunk.
//!
//! # Bytes beyond the plaintext length
//!
//! Reads never return bytes at or beyond the header length. Stored bytes past
//! that length (the tail of the last chunk, or whole chunks after it) are
//! garbage. Every operation that grows the blob first cleans them up: it
//! truncates the inner file after the last chunk that the old length covers,
//! and it re-encrypts the partial last chunk with zeros past the old length.
//! A shrink therefore only writes the header and truncates whole chunks. It
//! never re-encrypts anything.
//!
//! # Crash behaviour
//!
//! A write or a growing `set_len` writes the chunks first and the header
//! last. A shrink writes the header first and truncates afterwards. There is
//! no sync between the chunk writes and the header write (that would cost a
//! round trip per write on CIFS), so the inner store may persist them in any
//! order. Only `sync` orders anything. After a crash:
//!
//! - a chunk write that was lost or torn can read as `Error::Corrupt` (a
//!   partly written chunk, or a last chunk whose size no longer matches the
//!   inner file length), as the previous contents of that chunk, or as zeros
//!   (the chunk area was never written). Other chunks are unaffected.
//! - a lost header update keeps the old length. Bytes written past it are
//!   garbage and the next growth discards them. A header update that
//!   persisted while its chunk writes did not exposes the cases above.
//! - a torn header slot write fails authentication and the other slot gives
//!   the previous length.
//!
//! # Concurrency and caching
//!
//! Handles of the same file opened through the same `EncryptedStore` share a
//! reader-writer lock and a cached copy of the parsed header and the inner
//! file length. Reads therefore cost no header read or `stat` on the inner
//! store, and a read-modify-write of a chunk cannot lose a concurrent write
//! to another part of the same chunk. After a failed operation the cache is
//! dropped and reloaded from disk on the next one.
//!
//! The store relies on the inner store giving a replaced or deleted blob a
//! new identity, as `LocalDirStore` does with rename and unlink: a handle
//! keeps the file it opened. On top of that:
//!
//! - `create`, `commit`, `abort` and `delete` of the same id run one at a
//!   time (a second `create` of an id waits for the first).
//! - `open` waits while a `commit` or `delete` of the same id runs, and
//!   retries if one started while it opened the inner file. So a new handle
//!   shares state only with handles of the same file. After 1000 retries it
//!   fails with `Error::Other`.
//! - `open` attaches only to state with the salt it read from its own file.
//!   If the registered state has another salt (a 128-bit random salt that
//!   differs proves a different file, e.g. after a `commit` that replaced
//!   the file and then failed on the directory fsync), `open` registers new
//!   state for its file. Handles of the old state keep their old file.
//! - `commit` and `delete` detach the registered state only after the inner
//!   operation succeeded. If it fails with the file unchanged, existing and
//!   new handles keep sharing one state.
//! - `open` takes only the salt from its own header read. New shared state
//!   starts empty and loads the header and inner length under its write lock
//!   on first use, so it never caches a snapshot taken while another handle
//!   was writing.
//! - committed handles opened before a `commit` or `delete` keep their own
//!   state and keep reading and writing the file they opened. Handles opened
//!   afterwards get the new file and new state.
//! - temporary handles fail every operation with `Error::Other` once a later
//!   `create`, `abort` or successful `commit` of the same id has replaced or
//!   published their file. `create` and `abort` retire old temporary handles
//!   even when the inner operation fails. Drop temporary handles before
//!   `commit`, as the `BlobStore` contract says: an operation that was
//!   already waiting for the handle's write lock when `commit` ran still
//!   writes to the file, which is now the committed one.
//!
//! Handles from different store instances or processes are not coordinated
//! and would see a stale cache.
//!
//! # Writing a blob in pieces
//!
//! The tier engine uploads a blob to L2 chunk by chunk (4 MiB of plaintext,
//! 64 encrypted chunks), in any order and while the source still grows. It
//! writes into the committed blob in place: `create` and `commit` once,
//! then for each piece `set_len` to the current source length and
//! `write_at` of the piece, then `sync`. The format needs nothing extra for
//! this:
//!
//! - The salt stays the same for the life of the committed blob, and the
//!   associated data binds the chunk index, so a piece can be written at
//!   any time and position.
//! - Chunks never written read as holes (zeros). The engine never reads a
//!   piece it has not marked as uploaded, so a hole is never mistaken for
//!   data.
//! - Every chunk except the physically last one is stored full. Growing
//!   the blob re-encrypts only the partial chunk at the old length, with
//!   the same plaintext. The engine keeps the piece that holds that length
//!   dirty (and in L1) until it is uploaded again, so a crash in the middle
//!   of that rewrite never hits a piece it reads from L2.
//! - A piece is marked as uploaded only after `sync` returned, so after a
//!   crash a marked piece holds complete chunks and the header covers it.
//!
//! [`BlobFile::punch_hole`] of an encrypted file punches the slots of the
//! chunks that lie entirely inside the range: they become holes.
//!
//! # Integrity limits
//!
//! The format detects forged, moved and spliced data, with these exceptions:
//!
//! - in-place rollback of a chunk: a blob edited in place (L1 random writes,
//!   and L2 blobs uploaded or re-uploaded piece by piece) keeps its salt, so
//!   an older ciphertext of chunk `i` from the same file still authenticates
//!   at position `i`.
//! - whole-file rollback: an entire older version of the file (header and
//!   chunks together) is accepted.
//! - header slot rollback: damaging the newer header slot rolls the length
//!   back to the value in the other slot.
//! - holes: zeroing a whole chunk area on disk is not detected, it reads as
//!   zeros.

use std::collections::HashMap;
use std::fs;
use std::io::Read;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock, Weak};

use chacha20poly1305::aead::{AeadInPlace, KeyInit};
use chacha20poly1305::{Key, Tag, XChaCha20Poly1305, XNonce};
use rand::RngCore;
use tierfs_core::{BlobFile, BlobId, BlobStore, Error, Result, Space};
use zeroize::{Zeroize, Zeroizing};

/// Plaintext bytes per chunk.
pub const CHUNK_SIZE: u64 = 64 * 1024;
const NONCE_LEN: usize = 24;
const TAG_LEN: usize = 16;
/// Bytes a chunk or header slot adds to its plaintext: nonce and tag.
pub const OVERHEAD: u64 = (NONCE_LEN + TAG_LEN) as u64;
/// On-disk size of a full chunk.
pub const SLOT_SIZE: u64 = CHUNK_SIZE + OVERHEAD;
/// Size of the file header at offset 0.
pub const HEADER_SIZE: u64 = 144;
/// `has_hole` ignores this many bytes at both edges of a slot: the
/// filesystem block they lie in may belong to the neighbouring slot too.
const HOLE_MARGIN: u64 = 4096;

const MAGIC: &[u8; 8] = b"TIERFSC\0";
const VERSION: u32 = 2;
const SALT_OFF: usize = 16;
const SALT_LEN: usize = 16;
const HDR_SLOT_OFF: u64 = 32;
const HDR_SLOT_LEN: usize = NONCE_LEN + 16 + TAG_LEN;
const CHUNK: usize = CHUNK_SIZE as usize;
/// Most chunks one read of the inner file covers: a read of plaintext
/// reads the ciphertext of up to this many chunks with one call (4 MiB),
/// so a store on a network filesystem gets one request, not one per chunk.
const READ_BATCH: u64 = 64;

/// A 256-bit XChaCha20-Poly1305 key.
pub type KeyBytes = [u8; 32];

type Salt = [u8; SALT_LEN];

/// Reads a key file: either exactly 32 raw bytes, or 64 hex characters
/// (surrounding whitespace allowed). Refuses files that the group or others
/// can read. The permission check uses the opened file, so it applies to the
/// bytes that are read.
pub fn load_key(path: impl AsRef<Path>) -> Result<Zeroizing<KeyBytes>> {
    let path = path.as_ref();
    let mut file = fs::File::open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(Error::Invalid(format!(
            "key file {} is not a regular file",
            path.display()
        )));
    }
    let mode = meta.permissions().mode() & 0o777;
    if mode & 0o044 != 0 {
        return Err(Error::Invalid(format!(
            "key file {} is readable by group or others (mode {mode:o}), chmod it to 600",
            path.display()
        )));
    }
    // Room for the longest valid file, so the buffer does not reallocate and
    // leave copies of the key behind.
    let mut data = Zeroizing::new(Vec::with_capacity(512));
    file.by_ref().take(257).read_to_end(&mut data)?;
    let mut key = Zeroizing::new([0u8; 32]);
    if data.len() > 256 {
        return Err(Error::Invalid(format!(
            "key file {} is too long",
            path.display()
        )));
    }
    if data.len() == 32 {
        key.copy_from_slice(&data);
        return Ok(key);
    }
    let text = std::str::from_utf8(&data).map(str::trim).unwrap_or("");
    if text.len() == 64 && text.bytes().all(|b| b.is_ascii_hexdigit()) {
        for (i, byte) in key.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&text[2 * i..2 * i + 2], 16)
                .map_err(|_| Error::Invalid("bad hex in key file".into()))?;
        }
        return Ok(key);
    }
    Err(Error::Invalid(format!(
        "key file {} must hold 32 raw bytes or 64 hex characters",
        path.display()
    )))
}

fn poisoned<T>(_: T) -> Error {
    Error::Other("crypt: lock poisoned".into())
}

/// Seals and opens `nonce || ciphertext || tag` frames.
struct Codec {
    cipher: XChaCha20Poly1305,
}

impl Codec {
    fn seal(&self, aad: &[u8], plain: &[u8]) -> Result<Vec<u8>> {
        let mut out = vec![0u8; plain.len() + OVERHEAD as usize];
        let (nonce, rest) = out.split_at_mut(NONCE_LEN);
        rand::thread_rng().fill_bytes(nonce);
        let (body, tag_out) = rest.split_at_mut(plain.len());
        body.copy_from_slice(plain);
        let tag = self
            .cipher
            .encrypt_in_place_detached(XNonce::from_slice(nonce), aad, body)
            .map_err(|_| Error::Other("crypt: encryption failed".into()))?;
        tag_out.copy_from_slice(&tag);
        Ok(out)
    }

    /// Decrypts `frame` in place and returns its plaintext part. `None` means
    /// authentication failed.
    fn open<'a>(&self, aad: &[u8], frame: &'a mut [u8]) -> Option<&'a [u8]> {
        if frame.len() < OVERHEAD as usize {
            return None;
        }
        let (nonce, rest) = frame.split_at_mut(NONCE_LEN);
        let body_len = rest.len() - TAG_LEN;
        let (body, tag) = rest.split_at_mut(body_len);
        self.cipher
            .decrypt_in_place_detached(XNonce::from_slice(nonce), aad, body, Tag::from_slice(tag))
            .ok()?;
        Some(body)
    }
}

/// Associated data prefix shared by chunks and header slots: a domain tag,
/// the format version, the file salt and the blob id.
fn aad_prefix(tag: &[u8; 4], salt: &Salt, id: BlobId) -> [u8; 40] {
    let mut aad = [0u8; 40];
    aad[..4].copy_from_slice(tag);
    aad[4..8].copy_from_slice(&VERSION.to_le_bytes());
    aad[8..24].copy_from_slice(salt);
    aad[24..40].copy_from_slice(&id.0.to_le_bytes());
    aad
}

fn chunk_aad(salt: &Salt, id: BlobId, index: u64) -> [u8; 48] {
    let mut aad = [0u8; 48];
    aad[..40].copy_from_slice(&aad_prefix(b"tfsc", salt, id));
    aad[40..].copy_from_slice(&index.to_le_bytes());
    aad
}

fn header_aad(salt: &Salt, id: BlobId, slot: usize) -> [u8; 41] {
    let mut aad = [0u8; 41];
    aad[..40].copy_from_slice(&aad_prefix(b"tfsh", salt, id));
    aad[40] = slot as u8;
    aad
}

/// Offset of chunk `i` in the inner file. Fails if the chunk would end past
/// `u64::MAX`.
fn slot_off(i: u64) -> Result<u64> {
    i.checked_add(1)
        .and_then(|n| n.checked_mul(SLOT_SIZE))
        .and_then(|n| n.checked_add(HEADER_SIZE))
        .map(|end| end - SLOT_SIZE)
        .ok_or_else(|| Error::Invalid("offset too large for the encrypted format".into()))
}

/// Number of chunks a plaintext length covers.
fn chunk_count(len: u64) -> u64 {
    len.div_ceil(CHUNK_SIZE)
}

/// Plaintext bytes of chunk `i` that lie inside `len`.
fn bytes_in_chunk(i: u64, len: u64) -> u64 {
    len.saturating_sub(i * CHUNK_SIZE).min(CHUNK_SIZE)
}

/// Plaintext bytes stored for chunk `i`, judged from the inner file length.
/// A chunk followed by more data counts as full.
fn stored_plain(i: u64, inner_len: u64) -> Result<u64> {
    let off = slot_off(i)?;
    Ok(inner_len
        .saturating_sub(off)
        .min(SLOT_SIZE)
        .saturating_sub(OVERHEAD))
}

/// Inner file length right after a clean growth to `len`.
fn grown_inner_len(len: u64) -> Result<u64> {
    let count = chunk_count(len);
    if count == 0 {
        return Ok(HEADER_SIZE);
    }
    let last = count - 1;
    Ok(slot_off(last)? + OVERHEAD + bytes_in_chunk(last, len))
}

/// Plaintext size to store for chunk `i` of a blob of length `len`: full for
/// all but the last chunk. The last chunk keeps at least its current stored
/// size, so no stale ciphertext stays behind it.
fn target_size(i: u64, len: u64, inner_len: u64) -> Result<usize> {
    if i + 1 < chunk_count(len) {
        return Ok(CHUNK);
    }
    Ok(bytes_in_chunk(i, len).max(stored_plain(i, inner_len)?) as usize)
}

/// Reads until `buf` is full or the inner file ends.
fn read_full(f: &dyn BlobFile, buf: &mut [u8], offset: u64) -> Result<usize> {
    let mut done = 0;
    while done < buf.len() {
        let n = f.read_at(&mut buf[done..], offset + done as u64)?;
        if n == 0 {
            break;
        }
        done += n;
    }
    Ok(done)
}

#[derive(Clone, Copy, Debug)]
struct Header {
    salt: Salt,
    seq: u64,
    len: u64,
}

impl Header {
    /// The header after a change of the plaintext length.
    fn next(&self, len: u64) -> Result<Header> {
        let seq = self
            .seq
            .checked_add(1)
            .ok_or_else(|| Error::Corrupt("header sequence number overflow".into()))?;
        Ok(Header { seq, len, ..*self })
    }
}

/// What the open handles of one file know about it.
#[derive(Clone, Copy, Debug)]
struct State {
    hdr: Header,
    inner_len: u64,
}

/// Lock and cache shared by the open handles of one file.
struct Shared {
    /// Salt of the file. It never changes, so it identifies the file.
    salt: Salt,
    /// Cached header and inner length. `None` means unknown: the next
    /// operation loads it from disk under the write lock. It is `None` until
    /// the first operation and again after a failed one.
    state: RwLock<Option<State>>,
    /// Set when a later `create`, `abort` or `commit` of the same id replaced
    /// the temporary file this state belongs to.
    retired: AtomicBool,
}

impl Shared {
    fn new(salt: Salt) -> Arc<Shared> {
        Arc::new(Shared {
            salt,
            state: RwLock::new(None),
            retired: AtomicBool::new(false),
        })
    }
}

/// Registry entry of one (id, temporary) key.
struct Entry {
    /// Value of the registry counter at the last replacement of this file.
    bumped: u64,
    /// Number of replacing operations (`create`, `commit`, `abort`,
    /// `delete`) of this key in progress: 0 or 1.
    inflight: u32,
    /// State shared by handles of the current file.
    shared: Weak<Shared>,
}

/// Registry key: blob id and whether the file is temporary.
type RegKey = (BlobId, bool);

/// Tracks the shared state of open files and the replacements of each key.
///
/// Replacing operations of one key run one at a time. `open` notes the
/// counter while no replacement of its key runs, opens the inner file, and
/// then attaches only if no replacement started in between. Entries without
/// handles or operations are pruned now and then. `watermark` is the highest
/// `bumped` value pruned, and stands in for the `bumped` value of every key
/// without an entry, so pruning cannot hide a replacement.
struct Registry {
    counter: u64,
    watermark: u64,
    prune_at: usize,
    entries: HashMap<RegKey, Entry>,
    /// How many times a thread started waiting for a replacement to end.
    /// Lets tests check that an operation really waited.
    #[cfg(test)]
    waits: u64,
}

impl Registry {
    fn entry(&mut self, key: RegKey) -> &mut Entry {
        let watermark = self.watermark;
        self.entries.entry(key).or_insert(Entry {
            bumped: watermark,
            inflight: 0,
            shared: Weak::new(),
        })
    }

    fn bumped(&self, key: RegKey) -> u64 {
        self.entries.get(&key).map_or(self.watermark, |e| e.bumped)
    }

    fn inflight(&self, key: RegKey) -> bool {
        self.entries.get(&key).is_some_and(|e| e.inflight > 0)
    }

    /// Records a replacement of the file of `key`.
    fn bump(&mut self, key: RegKey) {
        self.counter += 1;
        let counter = self.counter;
        self.entry(key).bumped = counter;
    }

    /// Detaches the shared state of `key` and returns it.
    fn detach(&mut self, key: RegKey) -> Option<Arc<Shared>> {
        std::mem::take(&mut self.entry(key).shared).upgrade()
    }

    fn attach(&mut self, key: RegKey, shared: &Arc<Shared>) {
        self.entry(key).shared = Arc::downgrade(shared);
        self.prune();
    }

    fn prune(&mut self) {
        if self.entries.len() < self.prune_at {
            return;
        }
        let mut watermark = self.watermark;
        self.entries.retain(|_, e| {
            let keep = e.inflight > 0 || e.shared.strong_count() > 0;
            if !keep {
                watermark = watermark.max(e.bumped);
            }
            keep
        });
        self.watermark = watermark;
        self.prune_at = (self.entries.len() * 2).max(64);
    }
}

/// How often `open` retries before it gives up. A retry happens when a
/// `commit` or `delete` of the id overlapped the inner open.
const OPEN_TRIES: usize = 1000;

/// Marks keys as being replaced. Dropping it ends the replacement, also on
/// an early return or a panic.
struct Replacing<'a> {
    registry: &'a Mutex<Registry>,
    idle: &'a Condvar,
    keys: Vec<RegKey>,
}

impl Drop for Replacing<'_> {
    fn drop(&mut self) {
        // A poisoned lock still holds consistent counters: every update
        // under it is a few integer writes.
        let mut reg = self
            .registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for &key in &self.keys {
            reg.bump(key);
            let entry = reg.entry(key);
            entry.inflight = entry.inflight.saturating_sub(1);
        }
        self.idle.notify_all();
    }
}

/// A [`BlobStore`] that encrypts every blob of the inner store.
///
/// The inner store must give a replaced or deleted blob a new identity:
/// handles opened before `commit`, `create` or `delete` keep the file they
/// opened, and later opens get the new one. `LocalDirStore` does this
/// through rename and unlink.
pub struct EncryptedStore<S: BlobStore> {
    inner: S,
    codec: Arc<Codec>,
    registry: Mutex<Registry>,
    /// Signalled when a replacing operation ends.
    idle: Condvar,
}

impl<S: BlobStore> EncryptedStore<S> {
    /// Wraps `inner`. The local copy of `key` is zeroed after use; the
    /// cipher zeroes its own copy on drop.
    pub fn new(inner: S, mut key: KeyBytes) -> Self {
        let store = Self::with_key(inner, &key);
        key.zeroize();
        store
    }

    /// Like [`EncryptedStore::new`], but borrows the key, so a caller that
    /// keeps it in a zeroizing buffer (as [`load_key`] returns it) leaves no
    /// copy behind.
    pub fn with_key(inner: S, key: &KeyBytes) -> Self {
        let cipher = XChaCha20Poly1305::new(Key::from_slice(key));
        EncryptedStore {
            inner,
            codec: Arc::new(Codec { cipher }),
            registry: Mutex::new(Registry {
                counter: 0,
                watermark: 0,
                prune_at: 64,
                entries: HashMap::new(),
                #[cfg(test)]
                waits: 0,
            }),
            idle: Condvar::new(),
        }
    }

    /// The wrapped store.
    pub fn inner(&self) -> &S {
        &self.inner
    }

    fn lock(&self) -> Result<MutexGuard<'_, Registry>> {
        self.registry.lock().map_err(poisoned)
    }

    /// Waits until no replacement of any of `keys` runs.
    fn wait_idle<'a>(
        &'a self,
        mut reg: MutexGuard<'a, Registry>,
        keys: &[RegKey],
    ) -> Result<MutexGuard<'a, Registry>> {
        while keys.iter().any(|&k| reg.inflight(k)) {
            #[cfg(test)]
            {
                reg.waits += 1;
            }
            reg = self.idle.wait(reg).map_err(poisoned)?;
        }
        Ok(reg)
    }

    /// Starts a replacement of `keys`, after earlier ones have ended. The
    /// registry lock is not held while the caller runs the inner operation.
    fn begin(&self, keys: &[RegKey]) -> Result<Replacing<'_>> {
        let mut reg = self.wait_idle(self.lock()?, keys)?;
        for &key in keys {
            reg.entry(key).inflight += 1;
            reg.bump(key);
        }
        Ok(Replacing {
            registry: &self.registry,
            idle: &self.idle,
            keys: keys.to_vec(),
        })
    }

    /// Detaches the shared state of `key` and, for a temporary file, makes
    /// its remaining handles fail.
    fn detach(&self, key: RegKey, retire: bool) -> Result<()> {
        let old = self.lock()?.detach(key);
        if let (true, Some(old)) = (retire, old) {
            old.retired.store(true, Ordering::SeqCst);
        }
        Ok(())
    }
}

impl<S: BlobStore> EncryptedStore<S> {
    /// Opens committed blob `id` with the inner file that `open_inner`
    /// opens.
    fn open_with(
        &self,
        id: BlobId,
        open_inner: impl Fn() -> Result<Box<dyn BlobFile>>,
    ) -> Result<Box<dyn BlobFile>> {
        let key = (id, false);
        for attempt in 0..OPEN_TRIES {
            let start = self.wait_idle(self.lock()?, &[key])?.counter;
            let inner = open_inner()?;
            // Only the salt is taken from this read. The length is loaded
            // later under the shared write lock, so a writer that is busy on
            // another handle right now cannot leave a stale cache behind.
            // This also fails early on a wrong key or a foreign file.
            let salt = read_header(&*inner, &self.codec, id)?.salt;
            let shared = {
                let mut reg = self.lock()?;
                if reg.inflight(key) || reg.bumped(key) > start {
                    // A commit or delete overlapped the inner open.
                    None
                } else {
                    match reg.entries.get(&key).and_then(|e| e.shared.upgrade()) {
                        Some(existing) if existing.salt == salt => Some(existing),
                        // No state, or state of another file (another salt):
                        // register new state for this file. Handles of the
                        // other state keep their file.
                        _ => {
                            let shared = Shared::new(salt);
                            reg.attach(key, &shared);
                            Some(shared)
                        }
                    }
                }
            };
            if let Some(shared) = shared {
                return Ok(Box::new(EncryptedFile {
                    inner,
                    codec: Arc::clone(&self.codec),
                    id,
                    shared,
                }));
            }
            log::debug!(
                "crypt: open of blob {id} raced a replacement, retry {}",
                attempt + 1
            );
        }
        log::warn!("crypt: open of blob {id} gave up after {OPEN_TRIES} retries");
        Err(Error::Other(format!(
            "blob {id}: open kept racing with replacements of the blob"
        )))
    }
}

impl<S: BlobStore> BlobStore for EncryptedStore<S> {
    fn open(&self, id: BlobId, writable: bool) -> Result<Box<dyn BlobFile>> {
        self.open_with(id, || self.inner.open(id, writable))
    }

    /// The inner file comes from `inner.open_random`: the plaintext reads
    /// of the caller, each one read of the inner file, are what the inner
    /// store sees.
    fn open_random(&self, id: BlobId) -> Result<Box<dyn BlobFile>> {
        self.open_with(id, || self.inner.open_random(id))
    }

    fn create(&self, id: BlobId) -> Result<Box<dyn BlobFile>> {
        let key = (id, true);
        let _replacing = self.begin(&[key])?;
        self.detach(key, true)?;
        let inner = self.inner.create(id)?;
        let mut salt = [0u8; SALT_LEN];
        rand::thread_rng().fill_bytes(&mut salt);
        let file = EncryptedFile {
            inner,
            codec: Arc::clone(&self.codec),
            id,
            shared: Shared::new(salt),
        };
        file.init_header()?;
        self.lock()?.attach(key, &file.shared);
        Ok(Box::new(file))
    }

    fn commit(&self, id: BlobId) -> Result<()> {
        let _replacing = self.begin(&[(id, false), (id, true)])?;
        // Detach only after success: if the commit fails with the file
        // unchanged, its handles must keep sharing one state. The in-flight
        // marker blocks opens meanwhile.
        self.inner.commit(id)?;
        // Handles of the old committed file keep their state.
        self.detach((id, false), false)?;
        // The temporary file is now the committed one; its handles stop.
        self.detach((id, true), true)
    }

    fn abort(&self, id: BlobId) -> Result<()> {
        let key = (id, true);
        let _replacing = self.begin(&[key])?;
        let result = self.inner.abort(id);
        self.detach(key, true)?;
        result
    }

    fn delete(&self, id: BlobId) -> Result<()> {
        let key = (id, false);
        let _replacing = self.begin(&[key])?;
        self.inner.delete(id)?;
        self.detach(key, false)
    }

    fn exists(&self, id: BlobId) -> Result<bool> {
        self.inner.exists(id)
    }

    fn space(&self) -> Result<Space> {
        self.inner.space()
    }

    fn list(&self) -> Result<Vec<BlobId>> {
        self.inner.list()
    }

    /// An approximation from the inner store's allocation: the header is
    /// taken off, and each stored chunk slot counts as its plaintext share.
    /// The inner store counts whole filesystem blocks, so the result can be
    /// off by up to a block per allocated extent. Holes (chunk areas never
    /// written) are not allocated in the inner file and so do not count.
    fn allocated(&self, id: BlobId) -> Result<u64> {
        let raw = self.inner.allocated(id)?.saturating_sub(HEADER_SIZE);
        let full = raw / SLOT_SIZE;
        let rest = (raw % SLOT_SIZE).saturating_sub(OVERHEAD);
        Ok(full * CHUNK_SIZE + rest)
    }
}

/// Reads and authenticates the header of an inner file.
fn read_header(inner: &dyn BlobFile, codec: &Codec, id: BlobId) -> Result<Header> {
    let mut buf = [0u8; HEADER_SIZE as usize];
    if read_full(inner, &mut buf, 0)? < buf.len() {
        return Err(corrupt(id, "header is truncated"));
    }
    if &buf[..8] != MAGIC {
        return Err(corrupt(id, "bad magic, not an encrypted blob"));
    }
    let mut version = [0u8; 4];
    version.copy_from_slice(&buf[8..12]);
    let version = u32::from_le_bytes(version);
    if version != VERSION {
        return Err(corrupt(
            id,
            &format!("unsupported format version {version}"),
        ));
    }
    if buf[12..16] != [0u8; 4] {
        return Err(corrupt(id, "reserved header bytes are not zero"));
    }
    let mut salt = [0u8; SALT_LEN];
    salt.copy_from_slice(&buf[SALT_OFF..SALT_OFF + SALT_LEN]);
    let mut best: Option<Header> = None;
    for slot in 0..2 {
        let start = HDR_SLOT_OFF as usize + slot * HDR_SLOT_LEN;
        let frame = &mut buf[start..start + HDR_SLOT_LEN];
        if frame.iter().all(|&b| b == 0) {
            continue;
        }
        let Some(plain) = codec.open(&header_aad(&salt, id, slot), frame) else {
            continue;
        };
        let mut seq = [0u8; 8];
        let mut len = [0u8; 8];
        seq.copy_from_slice(&plain[..8]);
        len.copy_from_slice(&plain[8..16]);
        let hdr = Header {
            salt,
            seq: u64::from_le_bytes(seq),
            len: u64::from_le_bytes(len),
        };
        if best.is_none_or(|b| hdr.seq > b.seq) {
            best = Some(hdr);
        }
    }
    best.ok_or_else(|| corrupt(id, "no valid header slot (wrong key or damaged header)"))
}

fn corrupt(id: BlobId, msg: &str) -> Error {
    Error::Corrupt(format!("blob {id}: {msg}"))
}

/// What a chunk area holds.
#[derive(Debug, PartialEq, Eq)]
enum Stored {
    /// All zeros on disk.
    Hole,
    /// Authenticated ciphertext.
    Data,
}

struct EncryptedFile {
    inner: Box<dyn BlobFile>,
    codec: Arc<Codec>,
    id: BlobId,
    shared: Arc<Shared>,
}

impl EncryptedFile {
    /// Runs `f` with the shared read lock and a known state.
    fn with_state<T>(&self, f: impl FnOnce(&State) -> Result<T>) -> Result<T> {
        self.check_retired()?;
        {
            let guard = self.shared.state.read().map_err(poisoned)?;
            if let Some(state) = guard.as_ref() {
                return f(state);
            }
        }
        // Unknown state: load it under the write lock and run `f` there.
        let mut guard = self.shared.state.write().map_err(poisoned)?;
        let state = match *guard {
            Some(state) => state,
            None => {
                let state = self.load_state()?;
                *guard = Some(state);
                state
            }
        };
        f(&state)
    }

    /// Runs `f` with the shared write lock. Keeps the state `f` leaves on
    /// success; on failure the disk may be anywhere in between, so the cache
    /// is dropped.
    fn with_state_mut<T>(&self, f: impl FnOnce(&mut State) -> Result<T>) -> Result<T> {
        self.check_retired()?;
        let mut guard = self.shared.state.write().map_err(poisoned)?;
        let mut state = match *guard {
            Some(state) => state,
            None => self.load_state()?,
        };
        let result = f(&mut state);
        *guard = if result.is_ok() { Some(state) } else { None };
        result
    }

    fn check_retired(&self) -> Result<()> {
        if self.shared.retired.load(Ordering::SeqCst) {
            return Err(Error::Other(format!(
                "blob {}: temporary blob was replaced or published by a later create, abort or commit",
                self.id
            )));
        }
        Ok(())
    }

    fn load_state(&self) -> Result<State> {
        let hdr = read_header(&*self.inner, &self.codec, self.id)?;
        if hdr.salt != self.shared.salt {
            return Err(self.corrupt("salt differs from the one seen at open"));
        }
        Ok(State {
            hdr,
            inner_len: self.inner.len()?,
        })
    }

    fn init_header(&self) -> Result<()> {
        let salt = self.shared.salt;
        let hdr = Header {
            salt,
            seq: 1,
            len: 0,
        };
        let mut buf = [0u8; HEADER_SIZE as usize];
        buf[..8].copy_from_slice(MAGIC);
        buf[8..12].copy_from_slice(&VERSION.to_le_bytes());
        buf[SALT_OFF..SALT_OFF + SALT_LEN].copy_from_slice(&salt);
        let start = HDR_SLOT_OFF as usize + (hdr.seq % 2) as usize * HDR_SLOT_LEN;
        buf[start..start + HDR_SLOT_LEN].copy_from_slice(&self.seal_header(&hdr)?);
        let mut guard = self.shared.state.write().map_err(poisoned)?;
        *guard = None;
        self.inner.write_at(&buf, 0)?;
        *guard = Some(State {
            hdr,
            inner_len: HEADER_SIZE,
        });
        Ok(())
    }

    fn seal_header(&self, hdr: &Header) -> Result<Vec<u8>> {
        let mut plain = [0u8; 16];
        plain[..8].copy_from_slice(&hdr.seq.to_le_bytes());
        plain[8..].copy_from_slice(&hdr.len.to_le_bytes());
        let slot = (hdr.seq % 2) as usize;
        self.codec
            .seal(&header_aad(&hdr.salt, self.id, slot), &plain)
    }

    fn write_header(&self, hdr: &Header) -> Result<()> {
        let sealed = self.seal_header(hdr)?;
        self.inner
            .write_at(&sealed, HDR_SLOT_OFF + (hdr.seq % 2) * HDR_SLOT_LEN as u64)
    }

    fn corrupt(&self, msg: &str) -> Error {
        corrupt(self.id, msg)
    }

    /// Decrypts chunk `i` into `out` (CHUNK_SIZE bytes, zero beyond the stored
    /// plaintext). Only valid for chunks inside `st.hdr.len`.
    fn read_chunk(&self, i: u64, st: &State, out: &mut [u8]) -> Result<Stored> {
        out.fill(0);
        let stored = self.stored_frame(i, st)?;
        let mut frame = vec![0u8; stored];
        if read_full(&*self.inner, &mut frame, slot_off(i)?)? < stored {
            return Err(self.corrupt(&format!("chunk {i} is truncated")));
        }
        if let Some(plain) = self.open_frame(i, st, &mut frame)? {
            out[..plain.len()].copy_from_slice(plain);
            return Ok(Stored::Data);
        }
        Ok(Stored::Hole)
    }

    /// The bytes stored for chunk `i` (a whole slot, or less for the chunk
    /// that is physically last). Fails if the inner file ends before it.
    fn stored_frame(&self, i: u64, st: &State) -> Result<usize> {
        let off = slot_off(i)?;
        if off >= st.inner_len {
            return Err(self.corrupt(&format!("chunk {i} is missing")));
        }
        Ok((st.inner_len - off).min(SLOT_SIZE) as usize)
    }

    /// Decrypts the stored `frame` of chunk `i` in place. `None` for a
    /// hole (all zeros), else the plaintext, which covers at least the
    /// bytes of the chunk inside the blob length.
    fn open_frame<'a>(&self, i: u64, st: &State, frame: &'a mut [u8]) -> Result<Option<&'a [u8]>> {
        if frame.iter().all(|&b| b == 0) {
            return Ok(None);
        }
        let plain = self
            .codec
            .open(&chunk_aad(&st.hdr.salt, self.id, i), frame)
            .ok_or_else(|| self.corrupt(&format!("chunk {i} failed authentication")))?;
        if (plain.len() as u64) < bytes_in_chunk(i, st.hdr.len) {
            return Err(self.corrupt(&format!("chunk {i} is shorter than the blob length")));
        }
        Ok(Some(plain))
    }

    /// Encrypts and writes chunk `i`, and records the new inner length.
    fn write_chunk(&self, i: u64, st: &mut State, plain: &[u8]) -> Result<()> {
        let off = slot_off(i)?;
        let sealed = self
            .codec
            .seal(&chunk_aad(&st.hdr.salt, self.id, i), plain)?;
        self.inner.write_at(&sealed, off)?;
        st.inner_len = st.inner_len.max(off + sealed.len() as u64);
        Ok(())
    }

    fn truncate_inner(&self, st: &mut State, len: u64) -> Result<()> {
        if st.inner_len > len {
            self.inner.set_len(len)?;
            st.inner_len = len;
        }
        Ok(())
    }

    /// Removes garbage past the current length before the blob grows to
    /// `new_len`. Truncates whole chunks past the length and, unless the
    /// caller rewrites it anyway (`skip_partial`), re-encrypts the partial
    /// last chunk with zeros past the length.
    fn prepare_growth(&self, st: &mut State, new_len: u64, skip_partial: bool) -> Result<()> {
        let len = st.hdr.len;
        self.truncate_inner(st, HEADER_SIZE + chunk_count(len) * SLOT_SIZE)?;
        let tail = (len % CHUNK_SIZE) as usize;
        if tail == 0 || skip_partial {
            return Ok(());
        }
        let k = len / CHUNK_SIZE;
        let mut chunk = vec![0u8; CHUNK];
        if self.read_chunk(k, st, &mut chunk)? == Stored::Data {
            chunk[tail..].fill(0);
            let size = target_size(k, new_len, st.inner_len)?;
            self.write_chunk(k, st, &chunk[..size])?;
        }
        Ok(())
    }
}

impl BlobFile for EncryptedFile {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        self.with_state(|st| {
            let len = st.hdr.len;
            if offset >= len || buf.is_empty() {
                return Ok(0);
            }
            let want = (buf.len() as u64).min(len - offset) as usize;
            let last = (offset + want as u64 - 1) / CHUNK_SIZE;
            // The ciphertext of up to `READ_BATCH` chunks in one read, then
            // chunk by chunk out of it.
            let mut frames = Vec::new();
            let mut done = 0;
            let mut first = offset / CHUNK_SIZE;
            while first <= last {
                let count = (last - first + 1).min(READ_BATCH);
                let start = slot_off(first)?;
                let end = start
                    + (count - 1) * SLOT_SIZE
                    + self.stored_frame(first + count - 1, st)? as u64;
                frames.resize((end - start) as usize, 0);
                let got = read_full(&*self.inner, &mut frames, start)?;
                for i in first..first + count {
                    let at = ((i - first) * SLOT_SIZE) as usize;
                    let stored = self.stored_frame(i, st)?;
                    if got < at + stored {
                        return Err(self.corrupt(&format!("chunk {i} is truncated")));
                    }
                    let pos = offset + done as u64;
                    let within = (pos % CHUNK_SIZE) as usize;
                    let n = (want - done).min(CHUNK - within);
                    let out = &mut buf[done..done + n];
                    match self.open_frame(i, st, &mut frames[at..at + stored])? {
                        Some(plain) => out.copy_from_slice(&plain[within..within + n]),
                        None => out.fill(0),
                    }
                    done += n;
                }
                first += count;
            }
            Ok(want)
        })
    }

    fn write_at(&self, buf: &[u8], offset: u64) -> Result<()> {
        if buf.is_empty() {
            return Ok(());
        }
        let end = offset
            .checked_add(buf.len() as u64)
            .ok_or_else(|| Error::Invalid("write past the maximum offset".into()))?;
        let first = offset / CHUNK_SIZE;
        let last = (end - 1) / CHUNK_SIZE;
        slot_off(last)?;

        self.with_state_mut(|st| {
            let old = *st;
            let len = old.hdr.len;
            let new_len = len.max(end);
            let next = if new_len > len {
                Some(old.hdr.next(new_len)?)
            } else {
                None
            };
            if next.is_some() {
                // The loop below rewrites the partial chunk if the write
                // touches it.
                let touches_partial = first <= len / CHUNK_SIZE;
                self.prepare_growth(st, new_len, touches_partial)?;
            }

            let old_count = chunk_count(len);
            let mut chunk = vec![0u8; CHUNK];
            for i in first..=last {
                let cstart = i * CHUNK_SIZE;
                let ws = (offset.max(cstart) - cstart) as usize;
                let we = (end.min(cstart + CHUNK_SIZE) - cstart) as usize;
                // At least `we`, because `end <= new_len`.
                let size = target_size(i, new_len, st.inner_len)?;
                let covered = ws == 0 && we >= size;
                if i < old_count && !covered {
                    self.read_chunk(i, st, &mut chunk)?;
                    // Bytes past the old length are garbage: zero them.
                    let valid = bytes_in_chunk(i, len) as usize;
                    chunk[valid..].fill(0);
                } else {
                    chunk.fill(0);
                }
                let src = (cstart + ws as u64 - offset) as usize;
                chunk[ws..we].copy_from_slice(&buf[src..src + (we - ws)]);
                self.write_chunk(i, st, &chunk[..size])?;
            }

            if let Some(next) = next {
                self.write_header(&next)?;
                st.hdr = next;
            }
            Ok(())
        })
    }

    fn set_len(&self, new_len: u64) -> Result<()> {
        if new_len > 0 {
            slot_off((new_len - 1) / CHUNK_SIZE)?;
        }
        self.with_state_mut(|st| {
            if new_len == st.hdr.len {
                return Ok(());
            }
            let next = st.hdr.next(new_len)?;
            if new_len > st.hdr.len {
                self.prepare_growth(st, new_len, false)?;
                let want = grown_inner_len(new_len)?;
                if st.inner_len < want {
                    // The zeros this adds on disk are holes.
                    self.inner.set_len(want)?;
                    st.inner_len = want;
                }
                self.write_header(&next)?;
                st.hdr = next;
            } else {
                self.write_header(&next)?;
                st.hdr = next;
                self.truncate_inner(st, HEADER_SIZE + chunk_count(new_len) * SLOT_SIZE)?;
            }
            Ok(())
        })
    }

    fn len(&self) -> Result<u64> {
        self.with_state(|st| Ok(st.hdr.len))
    }

    fn sync(&self) -> Result<()> {
        self.inner.sync()
    }

    /// Asks the inner file about the slots of the chunks the range touches:
    /// a slot that was never written or was punched is a hole.
    fn has_data(&self, offset: u64, len: u64) -> Result<bool> {
        if len == 0 {
            return Ok(false);
        }
        let first = offset / CHUNK_SIZE;
        let last = (offset.saturating_add(len) - 1) / CHUNK_SIZE;
        let start = slot_off(first)?;
        let stop = slot_off(last)?.saturating_add(SLOT_SIZE);
        self.inner.has_data(start, stop - start)
    }

    /// A chunk whose slot was never written or was punched is a hole: the
    /// inner file has no data in the slot. Slots do not start on block
    /// boundaries, so the edges of a slot may share a block with the
    /// neighbouring slots; only the bytes `HOLE_MARGIN` away from both
    /// edges are asked about. The range past the plaintext length is a
    /// hole too, as in a sparse file.
    fn has_hole(&self, offset: u64, len: u64) -> Result<bool> {
        if len == 0 {
            return Ok(false);
        }
        let (plain_len, inner_len) = self.with_state(|st| Ok((st.hdr.len, st.inner_len)))?;
        let end = offset.saturating_add(len);
        if end > plain_len {
            return Ok(true);
        }
        for i in offset / CHUNK_SIZE..=(end - 1) / CHUNK_SIZE {
            let off = slot_off(i)?;
            let stop = off.saturating_add(SLOT_SIZE).min(inner_len);
            if stop <= off {
                return Ok(true);
            }
            let (a, b) = (off + HOLE_MARGIN, stop.saturating_sub(HOLE_MARGIN));
            if a < b && !self.inner.has_data(a, b - a)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Punches the slots of the chunks that lie entirely inside the range
    /// and inside the plaintext length. A punched slot is all zeros on
    /// disk, a hole, and reads as zeros. Partly covered chunks at the edges
    /// are left alone.
    fn punch_hole(&self, offset: u64, len: u64) -> Result<()> {
        let end = offset.saturating_add(len);
        self.with_state_mut(|st| {
            let first = offset.div_ceil(CHUNK_SIZE);
            let mut last = end.min(st.hdr.len) / CHUNK_SIZE;
            // Chunk `last` is fully covered only if the range reaches its
            // end, or the blob ends inside it and the range reaches that.
            if end >= st.hdr.len && st.hdr.len % CHUNK_SIZE != 0 {
                last += 1;
            }
            if first >= last {
                return Ok(());
            }
            let start = slot_off(first)?;
            let stop = slot_off(last - 1)?
                .saturating_add(SLOT_SIZE)
                .min(st.inner_len);
            if stop > start {
                self.inner.punch_hole(start, stop - start)?;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests;
