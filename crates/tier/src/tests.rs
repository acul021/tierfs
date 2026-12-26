//! Tests of the tier engine against in-memory fakes of `BlobStore` and
//! `MetaStore`.

use super::*;
use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::path::PathBuf;
use std::sync::atomic::AtomicUsize;
use std::sync::mpsc;
use std::time::Instant;
use tierfs_core::{
    Attr, BlobState, ChunkMap, DirEntry, Geometry, NewNode, Policy, PolicyResolver, Released,
    SetAttr, Space,
};

// ---------------------------------------------------------------------------
// Fake blob store
// ---------------------------------------------------------------------------

type Data = Arc<Mutex<Vec<u8>>>;

/// Blocks the first read of one blob after it is armed until the test
/// lets it go.
struct Gate {
    id: BlobId,
    started: mpsc::Sender<()>,
    resume: mpsc::Receiver<()>,
}

struct Shared {
    committed: Mutex<HashMap<BlobId, Data>>,
    tmp: Mutex<HashMap<BlobId, Data>>,
    total: u64,
    reads: AtomicUsize,
    /// Bytes returned by all reads.
    read_bytes: AtomicU64,
    gate: Mutex<Option<Gate>>,
    /// Called before every data write, with the blob id.
    on_write: Mutex<Option<WriteHook>>,
    /// Sleep in every read after the gate.
    read_delay: Mutex<Duration>,
    /// Number of upcoming `delete` calls that fail.
    fail_deletes: AtomicUsize,
    /// Data writes fail while set.
    fail_writes: AtomicBool,
    /// The next data write at exactly this offset fails (once).
    fail_write_at: Mutex<Option<u64>>,
    /// The next read at exactly this offset fails (once), after the gate.
    fail_read_at: Mutex<Option<u64>>,
    /// Every read fails with this errno while set, after the gate.
    read_errno: Mutex<Option<i32>>,
    /// `space` fails while set.
    fail_space: AtomicBool,
    /// Runs at the start of every `space` while set.
    on_space: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    /// Punched ranges `start -> end` per data buffer (by address). They
    /// take no space; a write into one allocates it again.
    punched: Mutex<HashMap<usize, BTreeMap<u64, u64>>>,
    /// `sync` fails while set.
    fail_sync: AtomicBool,
    /// Called at every `sync`, with the blob id.
    on_sync: Mutex<Option<WriteHook>>,
    /// `has_data` reports holes everywhere while set (a filesystem whose
    /// `SEEK_DATA` misses fresh data).
    no_data: AtomicBool,
    /// Number of `set_len` calls.
    set_lens: AtomicUsize,
    /// `set_len` growth leaves a hole (in `punched`), like a sparse file.
    sparse: AtomicBool,
    /// The next read-only `open` fails (once).
    fail_ro_open: AtomicBool,
    /// Opens with `open_random`, and plain read-only opens.
    random_opens: AtomicUsize,
    plain_opens: AtomicUsize,
}

/// Removes `a..b` from the holes `m`, splitting the ones it cuts.
fn carve(m: &mut BTreeMap<u64, u64>, a: u64, b: u64) {
    let hit: Vec<(u64, u64)> = m
        .iter()
        .filter(|&(&s, &e)| s < b && e > a)
        .map(|(&s, &e)| (s, e))
        .collect();
    for (s, e) in hit {
        m.remove(&s);
        if s < a {
            m.insert(s, a);
        }
        if e > b {
            m.insert(b, e);
        }
    }
}

type WriteHook = Box<dyn Fn(BlobId) + Send + Sync>;

struct MemStore {
    s: Arc<Shared>,
}

struct MemFile {
    id: BlobId,
    data: Data,
    s: Arc<Shared>,
    writable: bool,
}

impl MemStore {
    fn new(total: u64) -> Arc<Self> {
        Arc::new(MemStore {
            s: Arc::new(Shared {
                committed: Mutex::new(HashMap::new()),
                tmp: Mutex::new(HashMap::new()),
                total,
                reads: AtomicUsize::new(0),
                read_bytes: AtomicU64::new(0),
                gate: Mutex::new(None),
                on_write: Mutex::new(None),
                read_delay: Mutex::new(Duration::ZERO),
                fail_deletes: AtomicUsize::new(0),
                fail_writes: AtomicBool::new(false),
                fail_write_at: Mutex::new(None),
                fail_read_at: Mutex::new(None),
                read_errno: Mutex::new(None),
                fail_space: AtomicBool::new(false),
                on_space: Mutex::new(None),
                punched: Mutex::new(HashMap::new()),
                fail_sync: AtomicBool::new(false),
                on_sync: Mutex::new(None),
                no_data: AtomicBool::new(false),
                set_lens: AtomicUsize::new(0),
                sparse: AtomicBool::new(false),
                fail_ro_open: AtomicBool::new(false),
                random_opens: AtomicUsize::new(0),
                plain_opens: AtomicUsize::new(0),
            }),
        })
    }
    fn put(&self, id: BlobId, bytes: &[u8]) {
        lock(&self.s.committed).insert(id, Arc::new(Mutex::new(bytes.to_vec())));
    }
    fn get(&self, id: BlobId) -> Option<Vec<u8>> {
        lock(&self.s.committed).get(&id).map(|d| lock(d).clone())
    }
    fn has(&self, id: BlobId) -> bool {
        lock(&self.s.committed).contains_key(&id)
    }
    /// Punched bytes of the committed blob `id`.
    fn punched(&self, id: BlobId) -> u64 {
        let Some(d) = lock(&self.s.committed).get(&id).cloned() else {
            return 0;
        };
        lock(&self.s.punched)
            .get(&(Arc::as_ptr(&d) as usize))
            .map_or(0, |m| m.iter().map(|(a, b)| b - a).sum())
    }
    fn reads(&self) -> usize {
        self.s.reads.load(Ordering::SeqCst)
    }
    fn read_bytes(&self) -> u64 {
        self.s.read_bytes.load(Ordering::SeqCst)
    }
    /// Arms the gate. Returns (started receiver, resume sender).
    fn arm_gate(&self, id: BlobId) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (started_tx, started_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel();
        *lock(&self.s.gate) = Some(Gate {
            id,
            started: started_tx,
            resume: resume_rx,
        });
        (started_rx, resume_tx)
    }
}

impl BlobFile for MemFile {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        self.s.reads.fetch_add(1, Ordering::SeqCst);
        let gate = {
            let mut g = lock(&self.s.gate);
            if g.as_ref().is_some_and(|g| g.id == self.id) {
                g.take()
            } else {
                None
            }
        };
        if let Some(g) = gate {
            g.started.send(()).ok();
            g.resume.recv().ok();
        }
        {
            let mut at = lock(&self.s.fail_read_at);
            if *at == Some(offset) {
                *at = None;
                return Err(Error::Other("injected read failure at offset".into()));
            }
        }
        if let Some(n) = *lock(&self.s.read_errno) {
            return Err(Error::Io(std::io::Error::from_raw_os_error(n)));
        }
        let delay = *lock(&self.s.read_delay);
        if !delay.is_zero() {
            std::thread::sleep(delay);
        }
        let d = lock(&self.data);
        let off = offset as usize;
        if off >= d.len() {
            return Ok(0);
        }
        let n = buf.len().min(d.len() - off);
        buf[..n].copy_from_slice(&d[off..off + n]);
        self.s.read_bytes.fetch_add(n as u64, Ordering::SeqCst);
        Ok(n)
    }
    fn write_at(&self, buf: &[u8], offset: u64) -> Result<()> {
        if !self.writable {
            return Err(Error::Invalid("read-only".into()));
        }
        if let Some(hook) = lock(&self.s.on_write).as_ref() {
            hook(self.id);
        }
        {
            let mut at = lock(&self.s.fail_write_at);
            if *at == Some(offset) {
                *at = None;
                return Err(Error::Other("injected write failure at offset".into()));
            }
        }
        if self.s.fail_writes.load(Ordering::SeqCst) {
            return Err(Error::Other("injected write failure".into()));
        }
        let mut d = lock(&self.data);
        let old = d.len() as u64;
        let end = offset as usize + buf.len();
        if d.len() < end {
            d.resize(end, 0);
        }
        d[offset as usize..end].copy_from_slice(buf);
        drop(d);
        let mut punched = lock(&self.s.punched);
        let key = Arc::as_ptr(&self.data) as usize;
        if offset > old && self.s.sparse.load(Ordering::SeqCst) {
            // A write past the end leaves a hole up to it.
            punched.entry(key).or_default().insert(old, offset);
        }
        if let Some(m) = punched.get_mut(&key) {
            carve(m, offset, end as u64);
        }
        Ok(())
    }
    fn set_len(&self, len: u64) -> Result<()> {
        self.s.set_lens.fetch_add(1, Ordering::SeqCst);
        let mut d = lock(&self.data);
        let old = d.len() as u64;
        d.resize(len as usize, 0);
        drop(d);
        let mut punched = lock(&self.s.punched);
        let key = Arc::as_ptr(&self.data) as usize;
        if len < old {
            if let Some(m) = punched.get_mut(&key) {
                carve(m, len, u64::MAX);
            }
        } else if len > old && self.s.sparse.load(Ordering::SeqCst) {
            punched.entry(key).or_default().insert(old, len);
        }
        Ok(())
    }
    fn has_data(&self, offset: u64, len: u64) -> Result<bool> {
        if self.s.no_data.load(Ordering::SeqCst) {
            return Ok(false);
        }
        let size = lock(&self.data).len() as u64;
        let (a, b) = (offset.min(size), offset.saturating_add(len).min(size));
        let mut holes = BTreeMap::new();
        if let Some(m) = lock(&self.s.punched).get(&(Arc::as_ptr(&self.data) as usize)) {
            holes = m.clone();
        }
        // Data is what the holes leave of a..b.
        let mut pos = a;
        for (&s, &e) in holes.range(..b) {
            if e <= pos {
                continue;
            }
            if s > pos {
                return Ok(true);
            }
            pos = e;
            if pos >= b {
                return Ok(false);
            }
        }
        Ok(pos < b)
    }
    /// A hole of `punched`, or the range past the end.
    fn has_hole(&self, offset: u64, len: u64) -> Result<bool> {
        if len == 0 {
            return Ok(false);
        }
        let end = offset.saturating_add(len);
        if end > lock(&self.data).len() as u64 {
            return Ok(true);
        }
        let punched = lock(&self.s.punched);
        Ok(punched
            .get(&(Arc::as_ptr(&self.data) as usize))
            .is_some_and(|m| m.iter().any(|(&s, &e)| s < end && e > offset)))
    }
    fn len(&self) -> Result<u64> {
        Ok(lock(&self.data).len() as u64)
    }
    fn sync(&self) -> Result<()> {
        if self.s.fail_sync.load(Ordering::SeqCst) {
            return Err(Error::Other("injected sync failure".into()));
        }
        if let Some(hook) = lock(&self.s.on_sync).as_ref() {
            hook(self.id);
        }
        Ok(())
    }
    fn punch_hole(&self, offset: u64, len: u64) -> Result<()> {
        let mut d = lock(&self.data);
        let a = (offset as usize).min(d.len());
        let b = (offset.saturating_add(len) as usize).min(d.len());
        d[a..b].fill(0);
        drop(d);
        let mut punched = lock(&self.s.punched);
        let m = punched.entry(Arc::as_ptr(&self.data) as usize).or_default();
        carve(m, a as u64, b as u64);
        if a < b {
            m.insert(a as u64, b as u64);
        }
        Ok(())
    }
}

impl BlobStore for MemStore {
    fn open(&self, id: BlobId, writable: bool) -> Result<Box<dyn BlobFile>> {
        if !writable && self.s.fail_ro_open.swap(false, Ordering::SeqCst) {
            return Err(Error::Other("injected open failure".into()));
        }
        if !writable {
            self.s.plain_opens.fetch_add(1, Ordering::SeqCst);
        }
        let data = lock(&self.s.committed)
            .get(&id)
            .cloned()
            .ok_or(Error::NotFound)?;
        Ok(Box::new(MemFile {
            id,
            data,
            s: Arc::clone(&self.s),
            writable,
        }))
    }
    fn open_random(&self, id: BlobId) -> Result<Box<dyn BlobFile>> {
        let f = self.open(id, false)?;
        self.s.plain_opens.fetch_sub(1, Ordering::SeqCst);
        self.s.random_opens.fetch_add(1, Ordering::SeqCst);
        Ok(f)
    }
    fn create(&self, id: BlobId) -> Result<Box<dyn BlobFile>> {
        let data: Data = Arc::new(Mutex::new(Vec::new()));
        lock(&self.s.tmp).insert(id, Arc::clone(&data));
        Ok(Box::new(MemFile {
            id,
            data,
            s: Arc::clone(&self.s),
            writable: true,
        }))
    }
    fn commit(&self, id: BlobId) -> Result<()> {
        // Atomic with respect to `space`, like a rename.
        let mut committed = lock(&self.s.committed);
        let d = lock(&self.s.tmp).remove(&id).ok_or(Error::NotFound)?;
        committed.insert(id, d);
        Ok(())
    }
    fn abort(&self, id: BlobId) -> Result<()> {
        lock(&self.s.tmp).remove(&id);
        Ok(())
    }
    fn delete(&self, id: BlobId) -> Result<()> {
        if self
            .s
            .fail_deletes
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            return Err(Error::Other("injected delete failure".into()));
        }
        lock(&self.s.committed).remove(&id);
        Ok(())
    }
    fn exists(&self, id: BlobId) -> Result<bool> {
        Ok(self.has(id))
    }
    fn space(&self) -> Result<Space> {
        let hook = lock(&self.s.on_space).clone();
        if let Some(h) = hook {
            h();
        }
        if self.s.fail_space.load(Ordering::SeqCst) {
            return Err(Error::Other("injected space failure".into()));
        }
        // Temporary blobs take space too, like files in a real `tmp/`.
        let committed = lock(&self.s.committed);
        let tmp = lock(&self.s.tmp);
        let punched = lock(&self.s.punched);
        let used: u64 = committed
            .values()
            .chain(tmp.values())
            .map(|d| {
                let holes: u64 = punched
                    .get(&(Arc::as_ptr(d) as usize))
                    .map_or(0, |m| m.iter().map(|(a, b)| b - a).sum());
                (lock(d).len() as u64).saturating_sub(holes)
            })
            .sum();
        drop(punched);
        drop(tmp);
        drop(committed);
        Ok(Space {
            total: self.s.total,
            free: self.s.total.saturating_sub(used),
        })
    }
    fn list(&self) -> Result<Vec<BlobId>> {
        Ok(lock(&self.s.committed).keys().copied().collect())
    }
    fn allocated(&self, id: BlobId) -> Result<u64> {
        let d = lock(&self.s.committed)
            .get(&id)
            .cloned()
            .ok_or(Error::NotFound)?;
        let len = lock(&d).len() as u64;
        Ok(len.saturating_sub(self.punched(id)))
    }
}

// ---------------------------------------------------------------------------
// Fake metadata store (blob part only)
// ---------------------------------------------------------------------------

#[derive(Default)]
struct MetaInner {
    blobs: HashMap<BlobId, BlobState>,
    inodes: HashMap<Ino, (BlobId, Policy)>,
    /// Paths of inodes, for `blob_paths`.
    names: HashMap<Ino, PathBuf>,
    /// Reservations; entries of deleted blobs are ignored.
    reserved: HashMap<BlobId, u64>,
    /// Chunk bits of the blobs. The flags in `blobs` follow from them.
    maps: HashMap<BlobId, ChunkMap>,
    /// Inodes under an `upload_early` rule.
    early: HashSet<Ino>,
}

impl MetaInner {
    /// The chunk map of `id`, uniform from the flags if it has none yet.
    fn map_mut(&mut self, id: BlobId) -> Option<&mut ChunkMap> {
        let b = self.blobs.get(&id)?;
        let fresh = ChunkMap::uniform(b.size, Geometry::DEFAULT, b.in_l1, b.in_l2, b.dirty);
        Some(self.maps.entry(id).or_insert(fresh))
    }

    /// Sets the flags and size of `id` from its chunk map.
    fn sync(&mut self, id: BlobId) {
        let Some(map) = self.maps.get(&id) else {
            return;
        };
        let (size, l1, l2, dirty) = (map.size, map.in_l1(), map.in_l2(), map.is_dirty());
        if let Some(b) = self.blobs.get_mut(&id) {
            b.size = size;
            b.in_l1 = l1;
            b.in_l2 = l2;
            b.dirty = dirty;
        }
    }

    /// Some inode that uses `id` is under an `upload_early` rule.
    fn early_blob(&self, id: BlobId) -> bool {
        self.inodes
            .iter()
            .any(|(ino, (b, _))| *b == id && self.early.contains(ino))
    }

    /// Some inode pins `id` without the `upload_early` option.
    fn strictly_pinned(&self, id: BlobId) -> bool {
        self.inodes
            .iter()
            .any(|(ino, (b, p))| *b == id && *p == Policy::Pinned && !self.early.contains(ino))
    }

    fn recount(&mut self) {
        for b in self.blobs.values_mut() {
            b.refs = 0;
            b.pinned_refs = 0;
        }
        for (id, pol) in self.inodes.values() {
            if let Some(b) = self.blobs.get_mut(id) {
                b.refs += 1;
                if *pol == Policy::Pinned {
                    b.pinned_refs += 1;
                }
            }
        }
    }
}

#[derive(Default)]
struct FakeMeta {
    s: Mutex<MetaInner>,
    fail_replace: AtomicBool,
    /// Called after a successful `replace_blob`, outside the fake's lock.
    after_replace: Mutex<Option<Hook>>,
    accesses: AtomicUsize,
    /// `blob()` fails with `Error::Other` while set.
    fail_blob: AtomicBool,
    /// Runs once, inside the next `reservations()` after it read the list.
    after_reservations: Mutex<Option<Hook>>,
    /// Runs once, after the next `blob()` of this id read the state and
    /// released the fake's lock (the caller gets the state from before).
    after_blob: Mutex<Option<(BlobId, Hook)>>,
    /// Like `after_blob`, but only on the thread with this name.
    after_blob_on: Mutex<Option<(BlobId, String, Hook)>>,
    /// `write_chunks` fails without a change while set.
    fail_write_chunks: AtomicBool,
    /// `write_chunks` makes its change and then fails while set (a commit
    /// whose outcome the caller cannot tell).
    fail_after_write_chunks: AtomicBool,
    /// Called after every change of a chunk map (`write_chunks`,
    /// `update_layers`, `restore_l1`) with the new map, outside the fake's
    /// lock.
    after_map_write: Mutex<Option<MapHook>>,
    /// Runs once, at the end of the next `punch_candidates`.
    after_punch_candidates: Mutex<Option<Hook>>,
    /// Runs at the end of every `early_upload_candidates`, outside the
    /// fake's lock (the caller gets the blobs from before).
    after_early_candidates: Mutex<Option<Hook>>,
    /// Calls of `punch_allowed`.
    punch_checks: AtomicUsize,
    /// Runs once, after the `punch_allowed` call with this number (from 1)
    /// computed its answer and released the fake's lock (the caller gets
    /// the answer from before).
    after_punch_allowed: Mutex<Option<(usize, Hook)>>,
    /// Calls of `make_durable`.
    durable: AtomicUsize,
    /// Chunks whose slot bits `write_chunks_slots` stored.
    slot_commits: AtomicUsize,
    /// `write_chunks_slots` fails without a change while set.
    fail_slot_commits: AtomicBool,
    /// `make_durable` fails while set.
    fail_durable: AtomicBool,
}

type Hook = Box<dyn Fn() + Send + Sync>;

type MapHook = Arc<dyn Fn(BlobId, &ChunkMap) + Send + Sync>;

fn t(secs: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(1_000_000 + secs)
}

impl FakeMeta {
    /// Runs `after_map_write` for the map of `id`.
    fn map_written(&self, id: BlobId) {
        let hook = lock(&self.after_map_write).clone();
        if let Some(h) = hook {
            let map = self.map(id);
            h(id, &map);
        }
    }
    fn add_blob(&self, id: BlobId, size: u64, in_l1: bool, in_l2: bool, dirty: bool, access: u64) {
        let mut s = lock(&self.s);
        s.blobs.insert(
            id,
            BlobState {
                id,
                size,
                in_l1,
                in_l2,
                dirty,
                refs: 0,
                pinned_refs: 0,
                last_access: t(access),
                last_write: t(0),
            },
        );
        s.maps.remove(&id);
        s.recount();
    }
    /// Marks inode `ino` as under an `upload_early` rule.
    fn set_early(&self, ino: Ino, early: bool) {
        let mut s = lock(&self.s);
        if early {
            s.early.insert(ino);
        } else {
            s.early.remove(&ino);
        }
    }
    /// The chunk map of `id`.
    fn map(&self, id: BlobId) -> ChunkMap {
        lock(&self.s).map_mut(id).expect("blob").clone()
    }
    /// Changes the policy of inode `ino`, as a rename does.
    fn set_policy(&self, ino: Ino, policy: Policy) {
        let mut s = lock(&self.s);
        s.inodes.get_mut(&ino).expect("inode").1 = policy;
        s.recount();
    }
    fn add_inode(&self, ino: Ino, id: BlobId, policy: Policy) {
        let mut s = lock(&self.s);
        s.inodes.insert(ino, (id, policy));
        s.recount();
    }
    /// Simulates the unlink of the last name: the inode and its blob go
    /// away. Returns the orphan.
    fn remove_inode(&self, ino: Ino) -> BlobId {
        let mut s = lock(&self.s);
        let (id, _) = s.inodes.remove(&ino).expect("inode");
        s.blobs.remove(&id);
        id
    }
    fn state(&self, id: BlobId) -> BlobState {
        lock(&self.s).blobs[&id].clone()
    }
}

fn unsupported<T>() -> Result<T> {
    Err(Error::Unsupported)
}

impl MetaStore for FakeMeta {
    fn lookup(&self, _: Ino, _: &OsStr) -> Result<Attr> {
        unsupported()
    }
    fn getattr(&self, _: Ino) -> Result<Attr> {
        unsupported()
    }
    fn setattr(&self, _: Ino, _: &SetAttr) -> Result<Attr> {
        unsupported()
    }
    fn readdir(&self, _: Ino, _: u64) -> Result<Vec<DirEntry>> {
        unsupported()
    }
    fn create(&self, _: Ino, _: &OsStr, _: &NewNode, _: Policy) -> Result<Attr> {
        unsupported()
    }
    fn unlink(&self, _: Ino, _: &OsStr) -> Result<Released> {
        unsupported()
    }
    fn rmdir(&self, _: Ino, _: &OsStr) -> Result<()> {
        unsupported()
    }
    fn rename(&self, _: Ino, _: &OsStr, _: Ino, _: &OsStr) -> Result<Released> {
        unsupported()
    }
    fn link(&self, _: Ino, _: Ino, _: &OsStr) -> Result<Attr> {
        unsupported()
    }
    fn readlink(&self, _: Ino) -> Result<PathBuf> {
        unsupported()
    }
    fn paths(&self, _: Ino) -> Result<Vec<PathBuf>> {
        unsupported()
    }
    fn blob_paths(&self, id: BlobId) -> Result<Vec<PathBuf>> {
        let s = lock(&self.s);
        let mut inos: Vec<Ino> = s
            .inodes
            .iter()
            .filter(|(_, (b, _))| *b == id)
            .map(|(ino, _)| *ino)
            .collect();
        inos.sort_unstable();
        Ok(inos
            .iter()
            .filter_map(|i| s.names.get(i).cloned())
            .collect())
    }
    fn retag(&self, _: Ino, _: &dyn PolicyResolver) -> Result<()> {
        unsupported()
    }
    fn blob_of(&self, ino: Ino) -> Result<BlobId> {
        lock(&self.s)
            .inodes
            .get(&ino)
            .map(|x| x.0)
            .ok_or(Error::NotFound)
    }
    fn blob(&self, id: BlobId) -> Result<BlobState> {
        if self.fail_blob.load(Ordering::SeqCst) {
            return Err(Error::Other("injected blob failure".into()));
        }
        let r = lock(&self.s).blobs.get(&id).cloned().ok_or(Error::NotFound);
        let hook = {
            let mut h = lock(&self.after_blob);
            match h.as_ref() {
                Some((hid, _)) if *hid == id => h.take(),
                _ => None,
            }
        };
        if let Some((_, f)) = hook {
            f();
        }
        let hook = {
            let mut h = lock(&self.after_blob_on);
            let here = std::thread::current().name().map(str::to_string);
            match h.as_ref() {
                Some((hid, name, _)) if *hid == id && here.as_deref() == Some(name) => h.take(),
                _ => None,
            }
        };
        if let Some((_, _, f)) = hook {
            f();
        }
        r
    }
    fn share_blob(&self, src: Ino, dst: Ino) -> Result<Released> {
        let mut s = lock(&self.s);
        let id = s.inodes.get(&src).ok_or(Error::NotFound)?.0;
        let e = s.inodes.get_mut(&dst).ok_or(Error::NotFound)?;
        let old = e.0;
        e.0 = id;
        s.recount();
        let mut r = Released::default();
        if old != id && s.blobs.get(&old).is_some_and(|b| b.refs == 0) {
            s.blobs.remove(&old);
            r.orphaned.push(old);
        }
        Ok(r)
    }
    fn replace_blob(&self, ino: Ino, new: BlobId, size: u64) -> Result<Released> {
        if self.fail_replace.load(Ordering::SeqCst) {
            return Err(Error::Other("injected replace_blob failure".into()));
        }
        let mut s = lock(&self.s);
        let now = SystemTime::now();
        s.blobs.insert(
            new,
            BlobState {
                id: new,
                size,
                in_l1: true,
                in_l2: false,
                dirty: true,
                refs: 0,
                pinned_refs: 0,
                last_access: now,
                last_write: now,
            },
        );
        s.maps.remove(&new);
        let e = s.inodes.get_mut(&ino).ok_or(Error::NotFound)?;
        let old = e.0;
        e.0 = new;
        s.recount();
        let mut r = Released::default();
        if s.blobs.get(&old).is_some_and(|b| b.refs == 0) {
            s.blobs.remove(&old);
            r.orphaned.push(old);
        }
        drop(s);
        if let Some(hook) = lock(&self.after_replace).as_ref() {
            hook();
        }
        Ok(r)
    }
    fn update_layers(&self, id: BlobId, u: LayerUpdate) -> Result<()> {
        {
            let mut s = lock(&self.s);
            s.map_mut(id).ok_or(Error::NotFound)?.apply(u);
            s.sync(id);
        }
        self.map_written(id);
        Ok(())
    }
    fn record_write(&self, id: BlobId, size: u64, now: SystemTime) -> Result<()> {
        let mut s = lock(&self.s);
        let map = s.map_mut(id).ok_or(Error::NotFound)?;
        map.resize(size);
        for i in 0..map.count() {
            if map.l1.get(i) {
                map.dirty.set(i, true);
            }
        }
        s.sync(id);
        s.blobs.get_mut(&id).ok_or(Error::NotFound)?.last_write = now;
        Ok(())
    }
    fn chunks(&self, id: BlobId) -> Result<ChunkMap> {
        if self.fail_blob.load(Ordering::SeqCst) {
            return Err(Error::Other("injected blob failure".into()));
        }
        lock(&self.s).map_mut(id).cloned().ok_or(Error::NotFound)
    }
    fn write_chunks(&self, id: BlobId, map: &ChunkMap, write: Option<SystemTime>) -> Result<()> {
        if self.fail_write_chunks.load(Ordering::SeqCst) {
            return Err(Error::Other("injected write_chunks failure".into()));
        }
        let mut s = lock(&self.s);
        if !s.blobs.contains_key(&id) {
            return Err(Error::NotFound);
        }
        s.maps.insert(id, map.clone());
        s.sync(id);
        if let Some(now) = write {
            s.blobs.get_mut(&id).ok_or(Error::NotFound)?.last_write = now;
        }
        drop(s);
        self.map_written(id);
        if self.fail_after_write_chunks.load(Ordering::SeqCst) {
            return Err(Error::Other("injected failure after write_chunks".into()));
        }
        Ok(())
    }
    fn write_chunks_slots(&self, id: BlobId, map: &ChunkMap, chunks: &[u64]) -> Result<()> {
        if self.fail_slot_commits.load(Ordering::SeqCst) {
            return Err(Error::Other("injected write_chunks_slots failure".into()));
        }
        self.write_chunks(id, map, None)?;
        self.slot_commits.fetch_add(chunks.len(), Ordering::SeqCst);
        Ok(())
    }
    fn early_upload_candidates(
        &self,
        after: Option<(SystemTime, BlobId)>,
        limit: usize,
    ) -> Result<Vec<BlobState>> {
        let s = lock(&self.s);
        let mut v: Vec<_> = s
            .blobs
            .values()
            .filter(|b| b.dirty && s.early_blob(b.id))
            .filter(|b| after.is_none_or(|a| (b.last_write, b.id) > a))
            .cloned()
            .collect();
        drop(s);
        v.sort_by_key(|b| (b.last_write, b.id));
        v.truncate(limit);
        if let Some(hook) = lock(&self.after_early_candidates).as_ref() {
            hook();
        }
        Ok(v)
    }
    fn punch_candidates(&self, limit: usize) -> Result<Vec<(BlobState, u64)>> {
        let s = lock(&self.s);
        let mut v: Vec<_> = s
            .blobs
            .values()
            .filter(|b| s.early_blob(b.id) && !s.strictly_pinned(b.id))
            .filter_map(|b| {
                let n = s.maps.get(&b.id)?.punchable_bytes();
                (n > 0).then(|| (b.clone(), n))
            })
            .collect();
        v.sort_by_key(|(b, _)| b.last_access);
        v.truncate(limit);
        drop(s);
        let hook = lock(&self.after_punch_candidates).take();
        if let Some(h) = hook {
            h();
        }
        Ok(v)
    }
    fn make_durable(&self) -> Result<()> {
        if self.fail_durable.load(Ordering::SeqCst) {
            return Err(Error::Other("injected make_durable failure".into()));
        }
        self.durable.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    fn dirty_not_in_l1(&self) -> Result<Vec<BlobId>> {
        let s = lock(&self.s);
        Ok(s.blobs
            .values()
            .filter(|b| b.dirty && !b.in_l1)
            .map(|b| b.id)
            .collect())
    }
    fn punch_allowed(&self, id: BlobId) -> Result<bool> {
        let r = {
            let s = lock(&self.s);
            if !s.blobs.contains_key(&id) {
                return Err(Error::NotFound);
            }
            s.early_blob(id) && !s.strictly_pinned(id)
        };
        let n = self.punch_checks.fetch_add(1, Ordering::SeqCst) + 1;
        let hook = {
            let mut h = lock(&self.after_punch_allowed);
            match h.as_ref() {
                Some((at, _)) if *at == n => h.take(),
                _ => None,
            }
        };
        if let Some((_, h)) = hook {
            h();
        }
        Ok(r)
    }
    fn record_access(&self, id: BlobId, now: SystemTime) -> Result<()> {
        self.accesses.fetch_add(1, Ordering::SeqCst);
        let mut s = lock(&self.s);
        let b = s.blobs.get_mut(&id).ok_or(Error::NotFound)?;
        b.last_access = now;
        Ok(())
    }
    fn upload_candidates(&self, quiet_since: SystemTime, limit: usize) -> Result<Vec<BlobState>> {
        let s = lock(&self.s);
        let mut v: Vec<_> = s
            .blobs
            .values()
            .filter(|b| {
                let l1 = b.in_l1 || s.maps.get(&b.id).is_some_and(|m| m.l1.any());
                b.refs > b.pinned_refs && b.dirty && l1 && b.last_write <= quiet_since
            })
            .cloned()
            .collect();
        v.sort_by_key(|b| b.last_write);
        v.truncate(limit);
        Ok(v)
    }
    fn eviction_candidates(
        &self,
        after: Option<(SystemTime, BlobId)>,
        limit: usize,
    ) -> Result<Vec<BlobState>> {
        let s = lock(&self.s);
        let mut v: Vec<_> = s
            .blobs
            .values()
            .filter(|b| {
                let l1 = b.in_l1 || s.maps.get(&b.id).is_some_and(|m| m.l1.any());
                b.pinned_refs == 0 && l1 && b.in_l2 && !b.dirty
            })
            .filter(|b| after.is_none_or(|a| (b.last_access, b.id) > a))
            .cloned()
            .collect();
        v.sort_by_key(|b| (b.last_access, b.id));
        v.truncate(limit);
        Ok(v)
    }
    fn l1_bytes(&self) -> Result<u64> {
        let s = lock(&self.s);
        Ok(s.blobs
            .values()
            .map(|b| match s.maps.get(&b.id) {
                Some(m) => m.l1_bytes(),
                None if b.in_l1 => b.size,
                None => 0,
            })
            .sum())
    }
    fn set_reservation(&self, id: BlobId, bytes: u64) -> Result<()> {
        let mut s = lock(&self.s);
        if !s.blobs.contains_key(&id) {
            return Err(Error::NotFound);
        }
        s.reserved.insert(id, bytes);
        Ok(())
    }
    fn set_reservation_if(&self, id: BlobId, expected: u64, new: u64) -> Result<bool> {
        let mut s = lock(&self.s);
        if !s.blobs.contains_key(&id) {
            return Ok(false);
        }
        let cur = s.reserved.get(&id).copied().unwrap_or(0);
        if cur != expected {
            return Ok(false);
        }
        s.reserved.insert(id, new);
        Ok(true)
    }
    fn reservation(&self, id: BlobId) -> Result<u64> {
        let s = lock(&self.s);
        if !s.blobs.contains_key(&id) {
            return Err(Error::NotFound);
        }
        Ok(s.reserved.get(&id).copied().unwrap_or(0))
    }
    fn reservations(&self) -> Result<Vec<(BlobId, u64)>> {
        let mut v: Vec<_> = {
            let s = lock(&self.s);
            s.reserved
                .iter()
                .filter(|(id, n)| **n > 0 && s.blobs.contains_key(id))
                .map(|(id, n)| (*id, *n))
                .collect()
        };
        v.sort();
        let hook = lock(&self.after_reservations).take();
        if let Some(h) = hook {
            h();
        }
        Ok(v)
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

struct Env {
    tier: Arc<Tier>,
    meta: Arc<FakeMeta>,
    l1: Arc<MemStore>,
    l2: Arc<MemStore>,
}

fn cfg() -> TierConfig {
    TierConfig {
        min_free: 0,
        target_free: 0,
        upload_delay: Duration::ZERO,
        upload_workers: 2,
        fetch_workers: 2,
        evict_interval: Duration::from_secs(3600),
        // Admit every read at once, like before admission control. The
        // admission tests set their own thresholds.
        episode_gap: Duration::from_secs(60),
        admit_window: Duration::from_secs(1800),
        admit_bytes: 0,
        max_fetch_fraction: 1.0,
        chunk_quiet: Duration::ZERO,
        sync_max_bytes: 1 << 30,
        sync_max_age: Duration::from_secs(600),
        write_wait_timeout: Duration::from_secs(5),
        // Whole fetches as before the read cache; the read cache tests
        // turn the cache on.
        whole_fetch: true,
        read_cache: ReadCacheConfig::OFF,
    }
}

fn env_with(cfg: TierConfig, with_l2: bool, l1_total: u64) -> Env {
    let meta = Arc::new(FakeMeta::default());
    let l1 = MemStore::new(l1_total);
    let l2 = MemStore::new(1 << 40);
    let l2_dyn: Option<Arc<dyn BlobStore>> = if with_l2 {
        Some(l2.clone() as Arc<dyn BlobStore>)
    } else {
        None
    };
    let tier = Tier::new(
        meta.clone() as Arc<dyn MetaStore>,
        l1.clone() as Arc<dyn BlobStore>,
        l2_dyn,
        cfg,
    );
    Env { tier, meta, l1, l2 }
}

fn env() -> Env {
    env_with(cfg(), true, 1 << 40)
}

fn wait_until(what: &str, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !f() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn read_all(h: &Handle, len: usize) -> Vec<u8> {
    let mut buf = vec![0u8; len];
    let n = h.read_at(&mut buf, 0).expect("read");
    buf.truncate(n);
    buf
}

const A: BlobId = BlobId(0xa);
const B: BlobId = BlobId(0xb);

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[test]
fn read_from_l1() {
    let e = env();
    e.l1.put(A, b"hello world");
    e.meta.add_blob(A, 11, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Pinned);

    let h = e.tier.open(A, false).expect("open");
    let mut buf = [0u8; 5];
    assert_eq!(h.read_at(&mut buf, 6).expect("read"), 5);
    assert_eq!(&buf, b"world");

    let h2 = e.tier.open_ino(2, false).expect("open_ino");
    assert_eq!(read_all(&h2, 64), b"hello world");
    assert_eq!(e.l2.reads(), 0);
    assert!(
        e.meta.state(A).last_access > t(0),
        "record_access was called"
    );
}

#[test]
fn read_through_l2_then_background_promotion() {
    let e = env();
    let data: Vec<u8> = (0..3_000_000u32).map(|i| (i % 251) as u8).collect();
    e.l2.put(A, &data);
    e.meta.add_blob(A, data.len() as u64, false, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    e.tier.start().expect("start");

    let h = e.tier.open_ino(2, false).expect("open");
    let mut buf = vec![0u8; 100];
    assert_eq!(h.read_at(&mut buf, 1000).expect("read"), 100);
    assert_eq!(&buf[..], &data[1000..1100]);
    assert!(e.l2.reads() >= 1);

    wait_until("promotion to L1", || e.meta.state(A).in_l1);
    assert_eq!(e.l1.get(A).as_deref(), Some(&data[..]));

    // The handle switches to L1: further reads do not touch L2.
    let l2_reads = e.l2.reads();
    assert_eq!(h.read_at(&mut buf, 2_999_950).expect("read"), 50);
    assert_eq!(&buf[..50], &data[2_999_950..]);
    assert_eq!(e.l2.reads(), l2_reads);
    e.tier.shutdown();
}

#[test]
fn without_l2_missing_blob_is_not_found() {
    let e = env_with(cfg(), false, 1 << 40);
    e.meta.add_blob(A, 10, false, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    assert!(matches!(e.tier.open(A, false), Err(Error::NotFound)));
    assert!(matches!(e.tier.open_ino(2, true), Err(Error::NotFound)));
    assert!(matches!(e.tier.ensure_l1(A), Err(Error::NotFound)));
    e.tier.start().expect("start");
    assert!(lock(&e.tier.workers).is_empty());
    // No upload and no eviction without L2.
    assert_eq!(e.tier.upload_pass().expect("upload"), 0);
    assert_eq!(e.tier.evict_pass().expect("evict"), 0);
    // The failed opens left no registration behind.
    assert!(lock(&e.tier.counts).open.is_empty());
    assert!(lock(&e.tier.files).is_empty());
    e.tier.shutdown();
}

#[test]
fn write_to_evicted_blob_fetches_first() {
    let e = env();
    e.l2.put(A, b"0123456789");
    e.meta.add_blob(A, 10, false, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);

    let h = e.tier.open_ino(2, true).expect("open");
    assert!(!e.meta.state(A).in_l1, "the open alone fetched the blob");
    assert_eq!(e.l2.reads(), 0);
    h.write_at(b"XY", 4).expect("write");
    assert!(e.meta.state(A).in_l1, "the write fetched the blob");
    h.write_at(b"end", 10).expect("write past the end");
    assert_eq!(read_all(&h, 64), b"0123XY6789end");
    assert_eq!(e.l1.get(A).as_deref(), Some(&b"0123XY6789end"[..]));
    assert_eq!(e.l2.get(A).as_deref(), Some(&b"0123456789"[..]));
    let st = e.meta.state(A);
    assert_eq!(st.size, 13);
    assert!(st.dirty);

    h.set_len(3).expect("truncate");
    assert_eq!(e.meta.state(A).size, 3);
    assert_eq!(read_all(&h, 64), b"012");
}

/// An engine whose reads of a blob in L2 are never admitted: they leave
/// nothing in L1.
fn no_admit_env() -> Env {
    let cfg = TierConfig {
        admit_bytes: u64::MAX,
        admit_window: Duration::ZERO,
        ..cfg()
    };
    env_with(cfg, true, 1 << 40)
}

/// An open for writing is lazy: the handle reads like a reader until it
/// writes, moves to L1 when something else brings the blob there, and
/// writes in place then without another fetch.
#[test]
fn a_writer_follows_its_blob_into_l1_before_its_first_write() {
    let e = no_admit_env();
    e.l2.put(A, b"0123456789");
    e.meta.add_blob(A, 10, false, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    let w = e.tier.open_ino(2, true).expect("open");
    assert_eq!(read_all(&w, 64), b"0123456789");
    assert!(!e.meta.state(A).in_l1, "a read through the writer fetched");
    // Something else (the pin thread, an admitted reader) fetches it.
    e.tier.ensure_l1(A).expect("ensure_l1");
    let reads = e.l2.reads();
    assert_eq!(read_all(&w, 64), b"0123456789");
    w.write_at(b"XY", 4).expect("write");
    assert_eq!(e.l2.reads(), reads, "read L2 after the blob came into L1");
    assert_eq!(e.l1.get(A).as_deref(), Some(&b"0123XY6789"[..]));
    assert_eq!(e.l2.get(A).as_deref(), Some(&b"0123456789"[..]));
}

/// A handle opened for writing counts as a writer only from its first
/// operation that needs write access. Until then it does not keep its
/// blob in L1: the evictor takes the blob, and the handle reads on from
/// L2 like a reader.
#[test]
fn an_idle_writer_does_not_keep_its_blob_in_l1() {
    let e = no_admit_env();
    e.l1.put(A, b"0123456789");
    e.l2.put(A, b"0123456789");
    e.meta.add_blob(A, 10, true, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    let w = e.tier.open_ino(2, true).expect("open");
    assert_eq!(read_all(&w, 64), b"0123456789");
    assert_eq!(e.tier.open_count(A).handles, 1);
    assert_eq!(e.tier.open_count(A).writers, 0);
    assert_eq!(e.tier.test_evict_all().expect("evict"), 1);
    assert!(!e.meta.state(A).in_l1);
    assert!(!e.l1.has(A));
    assert_eq!(read_all(&w, 64), b"0123456789");
    assert!(!e.meta.state(A).in_l1, "the read fetched");
    drop(w);
    assert_eq!(e.tier.open_count(A).handles, 0);
}

/// The first write of a lazy writer whose blob was evicted after the open
/// fetches the blob, writes into the L1 copy, and keeps the blob in L1
/// from then on. Its writes reach L2 after the close.
#[test]
fn a_lazy_writer_fetches_its_evicted_blob_on_its_first_write() {
    let e = no_admit_env();
    e.l1.put(A, b"0123456789");
    e.l2.put(A, b"0123456789");
    e.meta.add_blob(A, 10, true, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    let w = e.tier.open_ino(2, true).expect("open");
    // The state has the L1 file open (read-only) when the eviction comes.
    assert_eq!(read_all(&w, 4), b"0123");
    assert_eq!(e.tier.test_evict_all().expect("evict"), 1);
    assert!(!e.l1.has(A));
    w.write_at(b"XY", 4).expect("write");
    assert_eq!(e.tier.open_count(A).writers, 1);
    assert!(e.meta.state(A).in_l1);
    assert_eq!(e.l1.get(A).as_deref(), Some(&b"0123XY6789"[..]));
    assert_eq!(read_all(&w, 64), b"0123XY6789");
    // A writer now: neither evicted nor uploaded while open.
    assert_eq!(e.tier.test_evict_all().expect("evict"), 0);
    assert_eq!(e.tier.upload_pass().expect("upload"), 0);
    drop(w);
    assert_eq!(e.tier.open_count(A).writers, 0);
    assert_eq!(e.tier.upload_pass().expect("upload"), 1);
    assert_eq!(e.l2.get(A).as_deref(), Some(&b"0123XY6789"[..]));
}

/// An idle handle opened for writing does not hold back the upload of a
/// blob that another handle wrote and closed.
#[test]
fn an_idle_writer_does_not_hold_back_the_upload() {
    let e = env();
    e.l1.put(A, b"0123456789");
    e.meta.add_blob(A, 10, true, false, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    let idle = e.tier.open_ino(2, true).expect("open");
    let w = e.tier.open_ino(2, true).expect("open");
    w.write_at(b"XY", 4).expect("write");
    drop(w);
    assert!(e.meta.state(A).dirty);
    assert_eq!(e.tier.upload_pass().expect("upload"), 1);
    let st = e.meta.state(A);
    assert!(st.in_l2 && !st.dirty);
    assert_eq!(e.l2.get(A).as_deref(), Some(&b"0123XY6789"[..]));
    assert_eq!(read_all(&idle, 64), b"0123XY6789");
    drop(idle);
}

/// A read through a handle opened for writing that admits a fetch does not
/// keep the fetched blob in L1 until the close: the handle is no writer.
#[test]
fn a_read_through_an_idle_writer_does_not_pin_the_fetched_blob() {
    let e = env();
    e.l2.put(A, b"0123456789");
    e.meta.add_blob(A, 10, false, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    let w = e.tier.open_ino(2, true).expect("open");
    assert_eq!(read_all(&w, 64), b"0123456789");
    e.tier.test_fetch_pass().expect("fetch pass");
    wait_until("fetch into L1", || e.meta.state(A).in_l1);
    assert_eq!(e.tier.open_count(A).writers, 0);
    assert_eq!(e.tier.test_evict_all().expect("evict"), 1);
    assert!(!e.meta.state(A).in_l1);
    assert_eq!(read_all(&w, 64), b"0123456789");
}

/// A blob deleted while only never-registered write handles have it open
/// is deleted at their release.
#[test]
fn an_idle_writer_releases_a_blob_waiting_for_deletion() {
    let e = env();
    e.l1.put(A, b"0123456789");
    e.l2.put(A, b"0123456789");
    e.meta.add_blob(A, 10, true, true, false, 0);
    let w = e.tier.open(A, true).expect("open");
    let w2 = e.tier.open(A, true).expect("open");
    w2.make_private().expect("make_private");
    assert_eq!(e.tier.open_count(A).writers, 1);
    e.tier.delete_blobs(&[A]);
    assert!(e.l1.has(A), "deleted under an open handle");
    drop(w2);
    assert!(e.l1.has(A), "deleted under an open handle");
    assert_eq!(e.tier.open_count(A).writers, 0);
    drop(w);
    assert!(!e.l1.has(A) && !e.l2.has(A));
}

/// A writer opened on an evicted blob follows a `share` that repoints its
/// inode, and its first write copies the shared blob on write: the source
/// keeps its bytes in both layers.
#[test]
fn an_idle_writer_follows_a_share_and_copies_on_its_first_write() {
    let e = no_admit_env();
    e.l2.put(A, b"aaaa");
    e.meta.add_blob(A, 4, false, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    e.l2.put(B, b"bbbb");
    e.meta.add_blob(B, 4, false, true, false, 0);
    e.meta.add_inode(3, B, Policy::Tiered);
    let w = e.tier.open_ino(3, true).expect("open");
    assert_eq!(read_all(&w, 64), b"bbbb");
    let rel = e.tier.share(2, 3).expect("share");
    e.tier.delete_blobs(&rel.orphaned);
    assert_eq!(w.blob_id(), A);
    assert_eq!(read_all(&w, 64), b"aaaa");
    w.write_at(b"X", 0).expect("write");
    let new = w.blob_id();
    assert_ne!(new, A, "wrote into the shared blob");
    assert_eq!(read_all(&w, 64), b"Xaaa");
    let r = e.tier.open_ino(2, false).expect("open");
    assert_eq!(read_all(&r, 64), b"aaaa");
    assert_eq!(e.l2.get(A).as_deref(), Some(&b"aaaa"[..]));
    assert!(!e.meta.state(A).dirty);
}

/// `make_private` of a blob that no other inode uses changes nothing and
/// fetches nothing; of a shared blob, it fetches and copies.
#[test]
fn make_private_fetches_only_to_copy() {
    let e = no_admit_env();
    e.l2.put(A, b"aaaa");
    e.meta.add_blob(A, 4, false, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    let w = e.tier.open_ino(2, true).expect("open");
    assert_eq!(w.make_private().expect("private"), A);
    assert_eq!(e.l2.reads(), 0);
    assert!(!e.meta.state(A).in_l1);
    e.meta.add_inode(3, A, Policy::Tiered);
    let new = w.make_private().expect("private");
    assert_ne!(new, A);
    assert_eq!(e.l1.get(new).as_deref(), Some(&b"aaaa"[..]));
    assert_eq!(read_all(&w, 64), b"aaaa");
}

/// A reservation within the size of an evicted blob needs no L1 space:
/// nothing is fetched or recorded. One beyond the size fetches the blob,
/// so the reservation holds for the bytes past its end.
#[test]
fn a_reservation_of_an_evicted_blob_fetches_only_beyond_its_size() {
    let e = no_admit_env();
    e.l2.put(A, b"0123456789");
    e.meta.add_blob(A, 10, false, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    assert_eq!(e.tier.reserve(A, 10).expect("reserve"), 0);
    assert_eq!(e.tier.reserve(A, 4).expect("reserve"), 0);
    assert_eq!(e.l2.reads(), 0);
    assert!(!e.meta.state(A).in_l1);
    assert!(e.meta.reservations().unwrap().is_empty());
    assert_eq!(e.tier.reserve(A, 100).expect("reserve"), 0);
    assert!(e.meta.state(A).in_l1);
    assert_eq!(e.meta.reservations().unwrap(), vec![(A, 100)]);
}

/// The same for an evicted blob whose L1 file is still there (its delete
/// after the eviction failed): the chunk bits decide, not the L1 store.
#[test]
fn a_reservation_of_an_evicted_blob_with_a_stale_l1_file_needs_no_space() {
    let e = no_admit_env();
    e.l1.put(A, b"0123456789");
    e.l2.put(A, b"0123456789");
    e.meta.add_blob(A, 10, false, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    assert!(!e.meta.map(A).l1.any());
    assert_eq!(e.tier.reserve(A, 10).expect("reserve"), 0);
    assert!(e.meta.reservations().unwrap().is_empty());
    assert!(!e.meta.state(A).in_l1);
    assert_eq!(e.tier.reserve(A, 100).expect("reserve"), 0);
    assert!(e.meta.state(A).in_l1);
    assert_eq!(e.meta.reservations().unwrap(), vec![(A, 100)]);
}

/// A truncation to the current length cuts the reservation of a private
/// blob down, but leaves the reservation of a shared blob alone, as copy
/// on write does.
#[test]
fn a_truncation_to_the_current_length_keeps_the_reservation_of_a_shared_blob() {
    let e = env();
    e.l1.put(A, b"0123456789");
    e.meta.add_blob(A, 10, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    e.meta.add_inode(3, A, Policy::Tiered);
    e.meta.set_reservation(A, 1000).unwrap();
    assert!(e.tier.keep_len(2, 10).expect("same length"));
    let w = e.tier.open_ino(2, true).expect("open");
    w.set_len(10).expect("same length");
    assert_eq!(w.blob_id(), A, "copied on write");
    assert_eq!(e.meta.reservations().unwrap(), vec![(A, 1000)]);
    drop(w);
    // Private again: the reservation is cut down.
    {
        let mut s = lock(&e.meta.s);
        s.inodes.remove(&3);
        s.recount();
    }
    assert!(e.tier.keep_len(2, 10).expect("same length"));
    assert_eq!(e.meta.reservations().unwrap(), vec![(A, 10)]);
}

#[test]
fn read_only_handle_refuses_writes() {
    let e = env();
    e.l1.put(A, b"abc");
    e.meta.add_blob(A, 3, true, false, true, 0);
    let h = e.tier.open(A, false).expect("open");
    assert!(matches!(h.write_at(b"x", 0), Err(Error::Invalid(_))));
    assert!(matches!(h.set_len(0), Err(Error::Invalid(_))));
}

#[test]
fn new_empty_blob_is_created_in_l1() {
    let e = env();
    e.meta.add_blob(A, 0, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Pinned);
    let h = e.tier.open_ino(2, true).expect("open");
    h.write_at(b"new", 0).expect("write");
    assert_eq!(e.l1.get(A).as_deref(), Some(&b"new"[..]));
    assert_eq!(e.meta.state(A).size, 3);
}

#[test]
fn copy_on_write_of_shared_blob() {
    let e = env();
    e.l1.put(A, b"shared data");
    e.meta.add_blob(A, 11, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Pinned);
    e.meta.add_inode(3, A, Policy::Tiered);

    let w = e.tier.open_ino(2, true).expect("open");
    let r = e
        .tier
        .open_ino(2, false)
        .expect("open reader of the same inode");
    // No copy on open.
    assert_eq!(e.meta.blob_of(2).expect("blob_of"), A);
    assert_eq!(e.l1.list().expect("list").len(), 1);

    w.write_at(b"S", 0).expect("write");
    let new = e.meta.blob_of(2).expect("blob_of");
    assert_ne!(new, A);
    assert_eq!(w.blob_id(), new);
    assert_eq!(r.blob_id(), new, "handles of one inode share the new blob");
    assert_eq!(e.l1.get(A).as_deref(), Some(&b"shared data"[..]));
    assert_eq!(e.l1.get(new).as_deref(), Some(&b"Shared data"[..]));
    assert_eq!(read_all(&r, 64), b"Shared data");
    assert_eq!(e.meta.state(A).refs, 1);
    assert_eq!(e.meta.state(new).size, 11);
    // Open counts moved to the new blob.
    assert_eq!(e.tier.open_count(A).handles, 0);
    assert_eq!(e.tier.open_count(new).handles, 2);
    assert_eq!(e.tier.open_count(new).writers, 1);

    // The other inode is now the only user of A and writes in place.
    let w3 = e.tier.open_ino(3, true).expect("open");
    w3.write_at(b"!", 11).expect("write");
    assert_eq!(e.meta.blob_of(3).expect("blob_of"), A);
    assert_eq!(e.l1.get(A).as_deref(), Some(&b"shared data!"[..]));
    assert_eq!(e.l1.get(new).as_deref(), Some(&b"Shared data"[..]));

    drop((w, r, w3));
    assert!(lock(&e.tier.counts).open.is_empty());
    assert!(lock(&e.tier.files).is_empty());
}

#[test]
fn shared_blob_through_blob_handle_is_unsupported() {
    let e = env();
    e.l1.put(A, b"x");
    e.meta.add_blob(A, 1, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Pinned);
    e.meta.add_inode(3, A, Policy::Pinned);
    let h = e.tier.open(A, true).expect("open");
    assert!(matches!(h.write_at(b"y", 0), Err(Error::Unsupported)));
    assert_eq!(e.l1.get(A).as_deref(), Some(&b"x"[..]));
}

#[test]
fn upload_skips_open_writers() {
    let e = env();
    e.l1.put(A, b"payload");
    e.meta.add_blob(A, 7, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);

    let w = e.tier.open_ino(2, true).expect("open");
    // An idle handle opened for writing does not count as a writer yet.
    w.write_at(b"p", 0).expect("write");
    assert_eq!(e.tier.upload_pass().expect("upload"), 0);
    assert!(!e.l2.has(A));
    assert!(e.meta.state(A).dirty);

    drop(w);
    assert_eq!(e.tier.upload_pass().expect("upload"), 1);
    assert_eq!(e.l2.get(A).as_deref(), Some(&b"payload"[..]));
    let st = e.meta.state(A);
    assert!(st.in_l2 && !st.dirty && st.in_l1);
    // Nothing left to upload.
    assert_eq!(e.tier.upload_pass().expect("upload"), 0);
}

#[test]
fn upload_skips_pinned_and_recent_blobs() {
    let mut c = cfg();
    c.upload_delay = Duration::from_secs(3600);
    let e = env_with(c, true, 1 << 40);
    e.l1.put(A, b"pinned");
    e.meta.add_blob(A, 6, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Pinned);
    e.l1.put(B, b"recent");
    e.meta.add_blob(B, 6, true, false, true, 0);
    e.meta.add_inode(3, B, Policy::Tiered);
    e.meta
        .record_write(B, 6, SystemTime::now())
        .expect("record_write");
    assert_eq!(e.tier.upload_pass().expect("upload"), 0);
    assert!(!e.l2.has(A) && !e.l2.has(B));
}

#[test]
fn upload_racing_a_write_stays_dirty() {
    let e = env();
    e.l1.put(A, b"version 1");
    e.meta.add_blob(A, 9, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);

    let (started, resume) = e.l1.arm_gate(A);
    let tier = Arc::clone(&e.tier);
    let uploader = std::thread::spawn(move || tier.upload_pass().expect("upload"));
    started.recv().expect("upload started reading L1");

    // A writer opens, writes and closes while the upload streams.
    let w = e.tier.open_ino(2, true).expect("open");
    w.write_at(b"2", 8).expect("write");
    drop(w);
    resume.send(()).expect("resume");

    assert_eq!(uploader.join().expect("join"), 0);
    let st = e.meta.state(A);
    assert!(st.dirty, "the blob stays dirty");
    assert!(!st.in_l2);

    // The next round uploads the new content.
    assert_eq!(e.tier.upload_pass().expect("upload"), 1);
    assert_eq!(e.l2.get(A).as_deref(), Some(&b"version 2"[..]));
    assert!(!e.meta.state(A).dirty);
}

/// L1 of 1000 bytes with one pinned blob (oldest) and five clean tiered
/// blobs of 100 bytes each, accessed in order 1..=5.
fn eviction_env(min_free: u64, target_free: u64) -> (Env, Vec<BlobId>) {
    let mut c = cfg();
    c.min_free = min_free;
    c.target_free = target_free;
    let e = env_with(c, true, 1000);
    let pinned = BlobId(0x100);
    e.l1.put(pinned, &[0u8; 100]);
    e.meta.add_blob(pinned, 100, true, true, false, 0);
    e.meta.add_inode(100, pinned, Policy::Pinned);
    let mut ids = Vec::new();
    for i in 1..=5u64 {
        let id = BlobId(u128::from(i));
        e.l1.put(id, &[i as u8; 100]);
        e.l2.put(id, &[i as u8; 100]);
        e.meta.add_blob(id, 100, true, true, false, i);
        e.meta.add_inode(i + 1, id, Policy::Tiered);
        ids.push(id);
    }
    (e, ids)
}

#[test]
fn eviction_order_and_target() {
    // Used 600 of 1000: free 400 < 600, evict until 700 is free.
    let (e, ids) = eviction_env(600, 700);
    assert_eq!(e.tier.evict_pass().expect("evict"), 3);
    for (i, id) in ids.iter().enumerate() {
        let evicted = i < 3;
        assert_eq!(e.l1.has(*id), !evicted, "blob {i}");
        assert_eq!(e.meta.state(*id).in_l1, !evicted, "blob {i}");
        assert!(e.l2.has(*id));
    }
    assert!(e.l1.has(BlobId(0x100)), "pinned blob stays");
    assert_eq!(e.l1.space().expect("space").free, 700);
    // Enough free space now: nothing more to do.
    assert_eq!(e.tier.evict_pass().expect("evict"), 0);
}

#[test]
fn eviction_not_needed_above_min_free() {
    let (e, ids) = eviction_env(400, 900);
    assert_eq!(e.tier.evict_pass().expect("evict"), 0);
    assert!(ids.iter().all(|id| e.l1.has(*id)));
}

/// Makes `id` the least recently used blob again (an open records an
/// access).
fn make_oldest(e: &Env, id: BlobId) {
    lock(&e.meta.s)
        .blobs
        .get_mut(&id)
        .expect("blob")
        .last_access = t(0);
}

#[test]
fn eviction_skips_blobs_open_for_writing() {
    let (e, ids) = eviction_env(600, 700);
    let w = e.tier.open_ino(2, true).expect("open");
    // A writer from its first operation that needs write access, here the
    // one `fallocate` starts with; a write would make the blob dirty.
    w.make_private().expect("make_private");
    make_oldest(&e, ids[0]);
    assert_eq!(e.tier.evict_pass().expect("evict"), 3);
    assert!(e.l1.has(ids[0]), "blob with a writer stays");
    assert!(e.meta.state(ids[0]).in_l1);
    assert!(!e.l1.has(ids[1]) && !e.l1.has(ids[2]) && !e.l1.has(ids[3]));
    assert!(e.l1.has(ids[4]));
    // The writer still reads and writes L1.
    w.write_at(b"x", 0).expect("write");
    let mut want = vec![1u8; 100];
    want[0] = b'x';
    assert_eq!(read_all(&w, 200), want);
    assert_eq!(e.l1.get(ids[0]).as_deref(), Some(&want[..]));
}

#[test]
fn eviction_drops_blobs_with_open_readers() {
    let (e, ids) = eviction_env(600, 700);
    let r = e.tier.open_ino(2, false).expect("open");
    let by_id = e.tier.open(ids[0], false).expect("open by id");
    assert_eq!(read_all(&r, 200), vec![1u8; 100]);
    assert_eq!(read_all(&by_id, 200), vec![1u8; 100]);
    make_oldest(&e, ids[0]);
    let l2_reads = e.l2.reads();
    assert_eq!(e.tier.evict_pass().expect("evict"), 3);
    assert!(!e.l1.has(ids[0]), "open blob evicted");
    assert!(!e.meta.state(ids[0]).in_l1);
    assert!(!e.l1.has(ids[1]) && !e.l1.has(ids[2]));
    assert!(e.l1.has(ids[3]) && e.l1.has(ids[4]));
    assert_eq!(e.l1.space().expect("space").free, 700, "space comes back");
    // The inode state dropped its L1 file at once; the handle opened by
    // blob id drops it at its next read.
    {
        let st = lock(&r.state.st);
        assert!(st.file.is_none(), "idle handle released the deleted file");
    }
    assert!(lock(&by_id.state.st).l1_evicted());
    // Both go on from L2 with the same data.
    assert_eq!(read_all(&r, 200), vec![1u8; 100]);
    assert_eq!(read_all(&by_id, 200), vec![1u8; 100]);
    assert!(e.l2.reads() > l2_reads, "served from L2");
    assert_eq!(lock(&r.state.st).layer, Layer::L2);
    assert_eq!(lock(&by_id.state.st).layer, Layer::L2);
}

#[test]
fn reader_holding_an_evicted_file_sees_no_stale_data_after_a_refetch() {
    let mut c = cfg();
    c.min_free = 0;
    let e = env_with(c, true, 1 << 40);
    e.l1.put(A, b"version one");
    e.l2.put(A, b"version one");
    e.meta.add_blob(A, 11, true, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    // A reader opened by blob id: no inode state, so the evictor cannot
    // drop its file; only the eviction counter tells it.
    let r = e.tier.open(A, false).expect("open");
    assert_eq!(read_all(&r, 64), b"version one");
    let claim = e.tier.try_claim(A).expect("claim");
    assert!(e.tier.evict_one(&claim).expect("evict"));
    drop(claim);
    assert!(!e.l1.has(A));
    // A writer fetches the blob back into a new L1 file and changes it.
    let w = e.tier.open_ino(2, true).expect("open writer");
    w.write_at(b"VERSION", 0).expect("write");
    assert!(e.meta.state(A).in_l1);
    // The reader must not keep reading its old (deleted) L1 file.
    assert_eq!(read_all(&r, 64), b"VERSION one");
}

#[test]
fn evicted_blob_reads_from_l2() {
    let (e, ids) = eviction_env(600, 700);
    e.tier.evict_pass().expect("evict");
    let h = e.tier.open(ids[0], false).expect("open");
    assert_eq!(read_all(&h, 200), vec![1u8; 100]);
    assert!(e.l2.reads() >= 1);
}

#[test]
fn delete_waits_for_open_handles() {
    let e = env();
    e.l1.put(A, b"bye");
    e.l2.put(A, b"bye");
    e.meta.add_blob(A, 3, true, true, false, 0);
    let h = e.tier.open(A, false).expect("open");
    e.tier.delete_blobs(&[A]);
    assert!(e.l1.has(A));
    assert_eq!(read_all(&h, 8), b"bye");
    drop(h);
    assert!(!e.l1.has(A) && !e.l2.has(A));

    e.l1.put(B, b"now");
    e.tier.delete_blobs(&[B]);
    assert!(!e.l1.has(B));
}

#[test]
fn workers_upload_in_background() {
    let e = env();
    e.l1.put(A, b"background");
    e.meta.add_blob(A, 10, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    e.tier.start().expect("start");
    assert!(matches!(e.tier.start(), Err(Error::Invalid(_))));
    wait_until("upload", || !e.meta.state(A).dirty);
    assert_eq!(e.l2.get(A).as_deref(), Some(&b"background"[..]));
    e.tier.shutdown();
}

#[test]
fn shutdown_joins_threads() {
    let mut c = cfg();
    c.upload_delay = Duration::from_secs(3600);
    c.evict_interval = Duration::from_secs(3600);
    let e = env_with(c, true, 1 << 40);
    e.tier.start().expect("start");
    assert_eq!(lock(&e.tier.workers).len(), 2 + 2 + 1 + 1);
    // Each joined worker holds a reference to the engine. The L2 space
    // thread holds one only while it refreshes, so wait for it to settle.
    wait_until("strong count settles", || {
        Arc::strong_count(&e.tier) == 1 + 6
    });

    let t0 = Instant::now();
    e.tier.shutdown();
    assert!(t0.elapsed() < Duration::from_secs(2), "shutdown is prompt");
    assert!(lock(&e.tier.workers).is_empty());
    assert_eq!(Arc::strong_count(&e.tier), 1, "all workers exited");

    // Stopped workers do not upload anymore.
    e.l1.put(A, b"late");
    e.meta.add_blob(A, 4, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    std::thread::sleep(Duration::from_millis(50));
    assert!(e.meta.state(A).dirty);

    // The engine can be started again.
    e.tier.start().expect("restart");
    e.tier.shutdown();
}

/// 64 MiB blob: with a 30 ms delay per 1 MiB read, a full copy takes about
/// two seconds, a cancelled one about one chunk.
const BIG: usize = 64 << 20;

/// An orphaned blob is deleted only after the metadata change that
/// orphaned it is durable.
#[test]
fn delete_makes_the_metadata_durable_first() {
    let e = env();
    e.l1.put(A, b"bye");
    e.l2.put(A, b"bye");
    e.meta.fail_durable.store(true, Ordering::SeqCst);
    e.tier.delete_blobs(&[A]);
    assert!(
        e.l1.has(A) && e.l2.has(A),
        "deleted without a durable commit"
    );
    e.meta.fail_durable.store(false, Ordering::SeqCst);
    let before = e.meta.durable.load(Ordering::SeqCst);
    e.tier.delete_blobs(&[A]);
    assert!(!e.l1.has(A) && !e.l2.has(A));
    assert_eq!(e.meta.durable.load(Ordering::SeqCst), before + 1);
}

/// A delete that could not make the metadata durable is retried by the
/// next eviction pass.
#[test]
fn a_delete_without_a_durable_commit_is_retried_by_the_evictor() {
    let e = env();
    e.l1.put(A, b"bye");
    e.l2.put(A, b"bye");
    e.meta.fail_durable.store(true, Ordering::SeqCst);
    e.tier.delete_blobs(&[A]);
    e.tier.evict_pass().expect("evict");
    assert!(e.l1.has(A) && e.l2.has(A));
    e.meta.fail_durable.store(false, Ordering::SeqCst);
    e.tier.evict_pass().expect("evict");
    assert!(!e.l1.has(A) && !e.l2.has(A));
    assert!(lock(&e.tier.delete_retry).is_empty());
}

/// Waits until a delete has cancelled the claim of `id`.
fn wait_cancelled(e: &Env, id: BlobId) {
    wait_until("the claim is cancelled", || {
        lock(&e.tier.busy)
            .get(&id)
            .is_some_and(|h| h.cancel.load(Ordering::SeqCst))
    });
}

#[test]
fn delete_cancels_upload_promptly() {
    let e = env();
    e.l1.put(A, &vec![1u8; BIG]);
    e.meta.add_blob(A, BIG as u64, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    *lock(&e.l1.s.read_delay) = Duration::from_millis(30);

    let (started, resume) = e.l1.arm_gate(A);
    let tier = Arc::clone(&e.tier);
    let uploader = std::thread::spawn(move || tier.upload_pass().expect("upload"));
    started.recv().expect("upload started");

    let orphan = e.meta.remove_inode(2);
    let tier = Arc::clone(&e.tier);
    let deleter = std::thread::spawn(move || tier.delete_blobs(&[orphan]));
    wait_cancelled(&e, A);
    assert!(
        !deleter.is_finished(),
        "delete waits for the upload to give up"
    );

    let before = e.l1.read_bytes();
    resume.send(()).expect("resume");
    deleter.join().expect("join");
    // The copy stops at its next piece, not after all 64 MiB.
    let read = e.l1.read_bytes() - before;
    assert!(
        read <= 4 << 20,
        "the upload read {read} bytes after the delete"
    );
    assert_eq!(uploader.join().expect("join"), 0);
    assert!(!e.l1.has(A));
    assert!(!e.l2.has(A), "no L2 leak");
    assert!(lock(&e.l2.s.tmp).is_empty(), "L2 temp blob aborted");
}

#[test]
fn upload_drops_copy_of_vanished_blob() {
    let e = env();
    e.l1.put(A, b"doomed");
    e.meta.add_blob(A, 6, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);

    let (started, resume) = e.l1.arm_gate(A);
    let tier = Arc::clone(&e.tier);
    let uploader = std::thread::spawn(move || tier.upload_pass().expect("upload"));
    started.recv().expect("upload started");
    // The metadata forgets the blob, but nobody calls delete_blobs.
    e.meta.remove_inode(2);
    resume.send(()).expect("resume");
    assert_eq!(uploader.join().expect("join"), 0);
    assert!(!e.l2.has(A), "the upload removed its own copy");
}

#[test]
fn delete_cancels_fetch_promptly() {
    let e = env();
    e.l2.put(A, &vec![2u8; BIG]);
    e.meta.add_blob(A, BIG as u64, false, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    *lock(&e.l2.s.read_delay) = Duration::from_millis(30);

    let (started, resume) = e.l2.arm_gate(A);
    let tier = Arc::clone(&e.tier);
    let fetcher = std::thread::spawn(move || tier.ensure_l1(A));
    started.recv().expect("fetch started");

    let orphan = e.meta.remove_inode(2);
    let tier = Arc::clone(&e.tier);
    let deleter = std::thread::spawn(move || tier.delete_blobs(&[orphan]));
    wait_cancelled(&e, A);
    assert!(
        !deleter.is_finished(),
        "delete waits for the fetch to give up"
    );

    let before = e.l2.read_bytes();
    resume.send(()).expect("resume");
    let fetched = fetcher.join().expect("join");
    assert!(matches!(fetched, Err(Error::NotFound)), "{fetched:?}");
    deleter.join().expect("join");
    // The copy stops at its next piece, not after all 64 MiB.
    let read = e.l2.read_bytes() - before;
    assert!(
        read <= 4 << 20,
        "the fetch read {read} bytes after the delete"
    );
    assert!(!e.l1.has(A), "no L1 leak");
    assert!(lock(&e.l1.s.tmp).is_empty(), "L1 temp blob aborted");
    assert!(!e.l2.has(A));
}

#[test]
fn reused_state_after_eviction_reopens_the_blob() {
    let mut c = cfg();
    c.min_free = 1000;
    c.target_free = 1000;
    let e = env_with(c, true, 2000);
    // Space taken by someone else, so the eviction pass runs.
    let junk = BlobId(0x7777);
    e.l1.put(junk, &[0u8; 1000]);
    e.l1.put(A, b"cached");
    e.l2.put(A, b"cached");
    e.meta.add_blob(A, 6, true, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);

    // A writer that never writes leaves the blob clean, so it can be
    // evicted, but its state holds a writable L1 file.
    let h1 = e.tier.open_ino(2, true).expect("open");
    assert_eq!(read_all(&h1, 16), b"cached");
    // Run the first half of h1's release, as Drop does, and stop in the
    // window before the per-inode state leaves the map.
    assert!(h1.release_state().is_none());
    assert_eq!(e.tier.evict_pass().expect("evict"), 1);
    assert!(!e.l1.has(A));
    // The other user frees its space, so the writer's fetch fits.
    lock(&e.l1.s.committed).remove(&junk);

    let w = e.tier.open_ino(2, true).expect("open");
    assert!(Arc::ptr_eq(&w.state, &h1.state), "the state is reused");
    w.write_at(b"C", 0).expect("write");
    assert_eq!(
        e.l1.get(A).as_deref(),
        Some(&b"Cached"[..]),
        "write is not lost"
    );
    assert!(e.meta.state(A).in_l1 && e.meta.state(A).dirty);

    // Second half of h1's release.
    e.tier.release_file(2);
    std::mem::forget(h1);
    drop(w);
    assert!(lock(&e.tier.files).is_empty());
    assert!(lock(&e.tier.counts).open.is_empty());
}

#[test]
fn copy_on_write_failure_cleans_up() {
    let e = env();
    e.l1.put(A, b"shared");
    e.meta.add_blob(A, 6, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    e.meta.add_inode(3, A, Policy::Tiered);

    let w = e.tier.open_ino(2, true).expect("open");
    e.meta.fail_replace.store(true, Ordering::SeqCst);
    assert!(w.write_at(b"S", 0).is_err());
    assert_eq!(e.l1.list().expect("list"), vec![A], "the copy was deleted");
    assert_eq!(e.l1.get(A).as_deref(), Some(&b"shared"[..]));
    assert_eq!(e.meta.blob_of(2).expect("blob_of"), A);
    assert_eq!(w.blob_id(), A);
    assert_eq!(e.tier.open_count(A).writers, 1);

    e.meta.fail_replace.store(false, Ordering::SeqCst);
    w.write_at(b"S", 0).expect("write");
    let new = e.meta.blob_of(2).expect("blob_of");
    assert_ne!(new, A);
    assert_eq!(e.l1.get(new).as_deref(), Some(&b"Shared"[..]));
    assert_eq!(e.l1.get(A).as_deref(), Some(&b"shared"[..]));
}

#[test]
fn refresh_ino_after_share_blob_with_open_writer() {
    let e = env();
    e.l1.put(A, b"aaaa");
    e.meta.add_blob(A, 4, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    e.l1.put(B, b"bbbb");
    e.meta.add_blob(B, 4, true, false, true, 0);
    e.meta.add_inode(3, B, Policy::Tiered);

    let w = e.tier.open_ino(2, true).expect("open");
    let r = e.tier.open_ino(2, false).expect("open");
    w.write_at(b"A", 0).expect("write");

    // cp of inode 3 over inode 2, as the FUSE layer does it.
    let released = e.meta.share_blob(3, 2).expect("share_blob");
    assert_eq!(released.orphaned, vec![A]);
    e.tier.delete_blobs(&released.orphaned);
    assert!(e.l1.has(A), "still open, delete deferred");

    e.tier.refresh_ino(2).expect("refresh");
    assert!(!e.l1.has(A), "deferred delete ran once no handle used it");
    assert_eq!(w.blob_id(), B);
    assert_eq!(r.blob_id(), B);
    assert_eq!(e.tier.open_count(A).handles, 0);
    assert_eq!(e.tier.open_count(B).handles, 2);
    assert_eq!(e.tier.open_count(B).writers, 1);
    assert_eq!(read_all(&r, 16), b"bbbb");

    // B is shared by inodes 2 and 3 now: the writer copies on write.
    w.write_at(b"X", 0).expect("write");
    let c = e.meta.blob_of(2).expect("blob_of");
    assert_ne!(c, B);
    assert_eq!(e.l1.get(B).as_deref(), Some(&b"bbbb"[..]));
    assert_eq!(e.l1.get(c).as_deref(), Some(&b"Xbbb"[..]));
    assert_eq!(read_all(&r, 16), b"Xbbb");

    // Without open handles refresh_ino is a no-op.
    e.tier.refresh_ino(3).expect("refresh");
}

#[test]
fn upload_with_writer_opened_during_upload_stays_dirty() {
    let e = env();
    e.l1.put(A, b"data");
    e.meta.add_blob(A, 4, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);

    let (started, resume) = e.l1.arm_gate(A);
    let tier = Arc::clone(&e.tier);
    let uploader = std::thread::spawn(move || tier.upload_pass().expect("upload"));
    started.recv().expect("upload started");
    let w = e.tier.open_ino(2, true).expect("open");
    w.make_private().expect("make_private");
    resume.send(()).expect("resume");
    assert_eq!(uploader.join().expect("join"), 0);
    let st = e.meta.state(A);
    assert!(st.dirty && !st.in_l2);

    drop(w);
    assert_eq!(e.tier.upload_pass().expect("upload"), 1);
}

#[test]
fn blob_is_marked_dirty_before_data_reaches_l1() {
    let e = env();
    e.l1.put(A, b"clean");
    e.l2.put(A, b"clean");
    e.meta.add_blob(A, 5, true, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);

    let seen_clean = Arc::new(AtomicBool::new(false));
    {
        let meta = Arc::clone(&e.meta);
        let seen = Arc::clone(&seen_clean);
        *lock(&e.l1.s.on_write) = Some(Box::new(move |id| {
            if !meta.state(id).dirty {
                seen.store(true, Ordering::SeqCst);
            }
        }));
    }
    for _ in 0..2 {
        let w = e.tier.open_ino(2, true).expect("open");
        w.write_at(b"C", 0).expect("write");
        w.write_at(b"!", 5).expect("write");
        drop(w);
        // An upload in between cleans the blob again.
        e.tier
            .apply_layers(
                A,
                LayerUpdate {
                    dirty: Some(false),
                    ..Default::default()
                },
            )
            .expect("update");
    }
    assert!(!seen_clean.load(Ordering::SeqCst), "L1 changed while clean");
}

#[test]
fn size_follows_file_length_across_states() {
    let e = env();
    e.l1.put(A, b"");
    e.meta.add_blob(A, 0, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Pinned);
    let by_ino = e.tier.open_ino(2, true).expect("open");
    let by_id = e.tier.open(A, true).expect("open");
    by_id.write_at(b"0123456789", 0).expect("write");
    by_ino.write_at(b"x", 0).expect("write");
    assert_eq!(e.meta.state(A).size, 10);
}

#[test]
fn copy_gives_up_on_shutdown() {
    let src = MemStore::new(1 << 40);
    src.put(A, &vec![7u8; 3 << 20]);
    let dst = MemStore::new(1 << 40);
    let f = src.open(A, false).expect("open");
    let stop = AtomicBool::new(true);
    let check = || -> Result<()> {
        if stop.load(Ordering::SeqCst) {
            Err(Error::Other("stop".into()))
        } else {
            Ok(())
        }
    };
    assert!(copy_into(&*f, &*dst, A, &check).is_err());
    assert!(!dst.has(A));
    assert!(lock(&dst.s.tmp).is_empty(), "temp blob aborted");
    stop.store(false, Ordering::SeqCst);
    assert_eq!(copy_into(&*f, &*dst, A, &check).expect("copy"), 3 << 20);
    assert!(dst.has(A));
}

#[test]
fn foreground_fetch_observes_shutdown() {
    let e = env();
    e.l2.put(A, b"remote");
    e.meta.add_blob(A, 6, false, true, false, 0);
    e.tier.shutdown();
    assert!(e.tier.ensure_l1(A).is_err());
    assert!(!e.l1.has(A));
    assert!(lock(&e.l1.s.tmp).is_empty());
}

#[test]
fn copy_on_write_copies_without_the_state_lock_and_only_once() {
    let e = env();
    e.l1.put(A, b"abcd");
    e.meta.add_blob(A, 4, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    e.meta.add_inode(3, A, Policy::Tiered);

    let w1 = Arc::new(e.tier.open_ino(2, true).expect("open"));
    let w2 = Arc::new(e.tier.open_ino(2, true).expect("open"));
    let r = e.tier.open_ino(2, false).expect("open");

    // w1's copy on write blocks while reading A.
    let (started, resume) = e.l1.arm_gate(A);
    let w1c = Arc::clone(&w1);
    let first = std::thread::spawn(move || w1c.write_at(b"X", 0));
    started.recv().expect("copy started");

    // The state lock is free: a read goes through.
    assert_eq!(read_all(&r, 16), b"abcd");
    // A second writer waits for the running copy instead of copying again.
    let w2c = Arc::clone(&w2);
    let second = std::thread::spawn(move || w2c.write_at(b"Y", 1));
    std::thread::sleep(Duration::from_millis(50));
    assert!(!second.is_finished(), "second writer waits for the copy");
    assert_eq!(e.meta.blob_of(2).expect("blob_of"), A);

    resume.send(()).expect("resume");
    first.join().expect("join").expect("write");
    second.join().expect("join").expect("write");
    let c1 = e.meta.blob_of(2).expect("blob_of");
    assert_ne!(c1, A);
    assert_eq!(e.l1.get(c1).as_deref(), Some(&b"XYcd"[..]));
    assert_eq!(e.l1.get(A).as_deref(), Some(&b"abcd"[..]));
    let mut ids = e.l1.list().expect("list");
    ids.sort();
    let mut want = vec![A, c1];
    want.sort();
    assert_eq!(ids, want, "exactly one copy was made");
}

#[test]
fn upload_and_eviction_racing_copy_on_write_leave_new_blob_alone() {
    let e = env();
    e.l1.put(A, b"shared");
    e.l2.put(A, b"shared");
    e.meta.add_blob(A, 6, true, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    e.meta.add_inode(3, A, Policy::Tiered);

    let results = Arc::new(Mutex::new(Vec::new()));
    {
        let tier = Arc::downgrade(&e.tier);
        let results = Arc::clone(&results);
        *lock(&e.meta.after_replace) = Some(Box::new(move || {
            let tier = tier.upgrade().expect("tier");
            let up = tier.upload_pass().expect("upload");
            // An eviction pass that wants everything out (the config's
            // min_free must leave room for the copy itself).
            let ev = tier.evict_to(u64::MAX, u64::MAX, 0).expect("evict");
            lock(&results).push((up, ev));
        }));
    }
    let w = e.tier.open_ino(2, true).expect("open");
    w.write_at(b"S", 0).expect("write");
    let new = e.meta.blob_of(2).expect("blob_of");
    assert_ne!(new, A);
    // Right after replace_blob: the new blob is a dirty tiered candidate,
    // but it is registered as open for writing; A is still open too.
    assert_eq!(*lock(&results), vec![(0, 0)]);
    assert!(!e.l2.has(new));
    assert!(e.l1.has(new) && e.l1.has(A));
    assert_eq!(e.l1.get(new).as_deref(), Some(&b"Shared"[..]));
}

#[test]
fn share_repoints_dst_and_src_writer_copies_on_write() {
    let e = env();
    e.l1.put(A, b"aaaa");
    e.meta.add_blob(A, 4, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    e.l1.put(B, b"bbbb");
    e.meta.add_blob(B, 4, true, false, true, 0);
    e.meta.add_inode(3, B, Policy::Tiered);

    let ws = e.tier.open_ino(2, true).expect("open");
    let wd = e.tier.open_ino(3, true).expect("open");
    let released = e.tier.share(2, 3).expect("share");
    assert_eq!(released.orphaned, vec![B]);
    assert_eq!(wd.blob_id(), A);
    assert_eq!(e.tier.open_count(A).handles, 2);
    assert_eq!(e.tier.open_count(B).handles, 0);
    e.tier.delete_blobs(&released.orphaned);
    assert!(!e.l1.has(B), "dst's old blob is deleted at once");
    assert_eq!(read_all(&wd, 16), b"aaaa");

    // The src writer sees refs = 2 and copies on write.
    ws.write_at(b"X", 0).expect("write");
    let c = e.meta.blob_of(2).expect("blob_of");
    assert_ne!(c, A);
    assert_eq!(e.l1.get(c).as_deref(), Some(&b"Xaaa"[..]));
    assert_eq!(read_all(&wd, 16), b"aaaa");
    // Now dst is the only user of A and writes in place.
    wd.write_at(b"Z", 0).expect("write");
    assert_eq!(e.meta.blob_of(3).expect("blob_of"), A);
    assert_eq!(e.l1.get(A).as_deref(), Some(&b"Zaaa"[..]));
    assert_eq!(e.l1.get(c).as_deref(), Some(&b"Xaaa"[..]));
}

#[test]
fn share_waits_for_a_src_write_in_progress() {
    let e = env();
    e.l1.put(A, b"aaaa");
    e.meta.add_blob(A, 4, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    e.l1.put(B, b"bbbb");
    e.meta.add_blob(B, 4, true, false, true, 0);
    e.meta.add_inode(3, B, Policy::Tiered);

    let ws = Arc::new(e.tier.open_ino(2, true).expect("open"));
    let (started_tx, started_rx) = mpsc::channel::<()>();
    let (resume_tx, resume_rx) = mpsc::channel::<()>();
    let gate = Mutex::new(Some((started_tx, resume_rx)));
    *lock(&e.l1.s.on_write) = Some(Box::new(move |id| {
        if id == A {
            if let Some((s, r)) = lock(&gate).take() {
                s.send(()).ok();
                r.recv().ok();
            }
        }
    }));

    // The src write passed its refs check and is inside the data write.
    let wsc = Arc::clone(&ws);
    let writer = std::thread::spawn(move || wsc.write_at(b"1", 0));
    started_rx.recv().expect("write started");
    let tier = Arc::clone(&e.tier);
    let sharer = std::thread::spawn(move || tier.share(2, 3));
    std::thread::sleep(Duration::from_millis(50));
    assert!(!sharer.is_finished(), "share waits for the src write");
    resume_tx.send(()).expect("resume");
    writer.join().expect("join").expect("write");
    let released = sharer.join().expect("join").expect("share");
    e.tier.delete_blobs(&released.orphaned);

    // The write landed before the share: both files see it.
    assert_eq!(e.l1.get(A).as_deref(), Some(&b"1aaa"[..]));
    // The next src write copies on write and leaves dst alone.
    ws.write_at(b"2", 0).expect("write");
    assert_eq!(e.l1.get(A).as_deref(), Some(&b"1aaa"[..]));
    let c = e.meta.blob_of(2).expect("blob_of");
    assert_eq!(e.l1.get(c).as_deref(), Some(&b"2aaa"[..]));
}

#[test]
fn concurrent_shares_do_not_deadlock() {
    let e = env();
    e.l1.put(A, b"aaaa");
    e.meta.add_blob(A, 4, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    e.l1.put(B, b"bbbb");
    e.meta.add_blob(B, 4, true, false, true, 0);
    e.meta.add_inode(3, B, Policy::Tiered);
    let _h2 = e.tier.open_ino(2, false).expect("open");
    let _h3 = e.tier.open_ino(3, false).expect("open");
    let threads: Vec<_> = [(2, 3), (3, 2)]
        .into_iter()
        .map(|(s, d)| {
            let tier = Arc::clone(&e.tier);
            std::thread::spawn(move || {
                for _ in 0..200 {
                    let r = tier.share(s, d).expect("share");
                    tier.delete_blobs(&r.orphaned);
                }
            })
        })
        .collect();
    let deadline = Instant::now() + Duration::from_secs(5);
    for t in threads {
        while !t.is_finished() {
            assert!(Instant::now() < deadline, "shares deadlocked");
            std::thread::sleep(Duration::from_millis(5));
        }
        t.join().expect("join");
    }
}

#[test]
fn failed_evict_delete_is_retried() {
    let (e, ids) = eviction_env(600, 700);
    e.l1.s.fail_deletes.store(1, Ordering::SeqCst);
    e.tier.evict_pass().expect("evict");
    assert!(e.l1.has(ids[0]), "the first delete failed");
    assert!(!e.meta.state(ids[0]).in_l1);
    assert!(lock(&e.tier.evict_retry).contains(&ids[0]));
    e.tier.evict_pass().expect("evict");
    assert!(!e.l1.has(ids[0]), "retried");
    assert!(lock(&e.tier.evict_retry).is_empty());
}

#[test]
fn failed_write_fixes_up_size() {
    let e = env();
    e.l1.put(A, b"12345");
    e.meta.add_blob(A, 5, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    let w = e.tier.open_ino(2, true).expect("open");
    // Metadata believes something else; the failing write corrects it.
    e.meta.record_write(A, 99, t(1)).expect("record_write");
    e.l1.s.fail_writes.store(true, Ordering::SeqCst);
    assert!(w.write_at(b"x", 100).is_err());
    assert_eq!(e.meta.state(A).size, 5);
    assert!(e.meta.state(A).dirty);
}

#[test]
fn record_access_is_throttled_per_handle() {
    let e = env();
    e.l1.put(A, b"data");
    e.meta.add_blob(A, 4, true, false, true, 0);
    let h = e.tier.open(A, false).expect("open");
    let mut buf = [0u8; 4];
    for _ in 0..50 {
        h.read_at(&mut buf, 0).expect("read");
    }
    assert_eq!(e.meta.accesses.load(Ordering::SeqCst), 1, "only the open");
    *lock(&h.last_access) -= Duration::from_secs(2);
    h.read_at(&mut buf, 0).expect("read");
    assert_eq!(e.meta.accesses.load(Ordering::SeqCst), 2);
}

fn set_layers_hook(
    e: &Env,
    f: impl Fn(&Arc<Tier>, BlobId, LayerUpdate, Phase) -> Result<()> + Send + Sync + 'static,
) {
    let tier = Arc::downgrade(&e.tier);
    *lock(&e.tier.layers_hook) = Some(Arc::new(move |id, u, phase| {
        let tier = tier.upgrade().expect("tier");
        f(&tier, id, u, phase)
    }));
}

const CLEAN: LayerUpdate = LayerUpdate {
    in_l1: None,
    in_l2: Some(true),
    dirty: Some(false),
};
const DIRTY_AGAIN: LayerUpdate = LayerUpdate {
    in_l1: None,
    in_l2: None,
    dirty: Some(true),
};
const L1_OFF: LayerUpdate = LayerUpdate {
    in_l1: Some(false),
    in_l2: None,
    dirty: None,
};

fn upload_env() -> Env {
    let e = env();
    e.l1.put(A, b"v1");
    e.meta.add_blob(A, 2, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    e
}

#[test]
fn upload_undo_when_writer_runs_inside_the_window() {
    let e = upload_env();
    let fired = AtomicBool::new(false);
    set_layers_hook(&e, move |tier, _, u, phase| {
        if phase == Phase::After && u == CLEAN && !fired.swap(true, Ordering::SeqCst) {
            // Right after the flip to clean: open, write, close.
            let w = tier.open_ino(2, true).expect("open");
            w.write_at(b"2", 1).expect("write");
        }
        Ok(())
    });
    assert_eq!(e.tier.upload_pass().expect("upload"), 0);
    assert!(e.meta.state(A).dirty, "re-marked dirty");
    assert_eq!(e.l1.get(A).as_deref(), Some(&b"v2"[..]));
    assert_eq!(e.tier.upload_pass().expect("upload"), 1);
    assert_eq!(e.l2.get(A).as_deref(), Some(&b"v2"[..]));
}

/// A write between the copy of a whole-blob upload and its flip to clean
/// whose record failed (`last_write` unchanged), with the bits saved again
/// by another thread (`save`) or not.
fn upload_with_an_unrecorded_write_in_the_window(save: bool) {
    let e = upload_env();
    let meta = Arc::clone(&e.meta);
    let fired = AtomicBool::new(false);
    set_layers_hook(&e, move |tier, _, u, phase| {
        if phase == Phase::Before && u == CLEAN && !fired.swap(true, Ordering::SeqCst) {
            let w = tier.open_ino(2, true).expect("open");
            meta.fail_write_chunks.store(true, Ordering::SeqCst);
            assert!(w.write_at(b"2", 1).is_err(), "the write record fails");
            meta.fail_write_chunks.store(false, Ordering::SeqCst);
            drop(w);
            if save {
                tier.save_unsaved();
            }
        }
        Ok(())
    });
    let before = e.meta.state(A).last_write;
    assert_eq!(e.tier.upload_pass().expect("upload"), 0);
    assert_eq!(e.meta.state(A).last_write, before);
    assert!(e.meta.state(A).dirty, "the blob stays dirty");
    assert_eq!(e.l1.get(A).as_deref(), Some(&b"v2"[..]));
    assert_eq!(e.tier.upload_pass().expect("upload"), 1);
    assert_eq!(e.l2.get(A).as_deref(), Some(&b"v2"[..]));
}

#[test]
fn upload_with_an_unrecorded_write_after_the_copy_stays_dirty() {
    upload_with_an_unrecorded_write_in_the_window(false);
}

#[test]
fn upload_with_an_unrecorded_write_saved_since_stays_dirty() {
    upload_with_an_unrecorded_write_in_the_window(true);
}

#[test]
fn a_failed_write_record_leaves_the_cell_unsaved() {
    let e = upload_env();
    let w = e.tier.open_ino(2, true).expect("open");
    e.meta.fail_write_chunks.store(true, Ordering::SeqCst);
    assert!(w.write_at(b"2", 1).is_err());
    e.meta.fail_write_chunks.store(false, Ordering::SeqCst);
    let cell = e.tier.chunk_cell(A).unwrap();
    assert!(cell.unsaved.load(Ordering::SeqCst));
}

#[test]
fn upload_undo_when_the_check_fails() {
    let e = upload_env();
    let meta = Arc::clone(&e.meta);
    set_layers_hook(&e, move |_, _, u, phase| {
        if phase == Phase::After && u == CLEAN {
            meta.fail_blob.store(true, Ordering::SeqCst);
        }
        if phase == Phase::Before && u == DIRTY_AGAIN {
            meta.fail_blob.store(false, Ordering::SeqCst);
        }
        Ok(())
    });
    assert_eq!(e.tier.upload_pass().expect("upload"), 0);
    assert!(e.meta.state(A).dirty, "doubt counts as a change");
}

#[test]
fn upload_undo_failure_is_retried() {
    let e = upload_env();
    let failures = AtomicUsize::new(3);
    set_layers_hook(&e, move |tier, _, u, phase| {
        if phase == Phase::After && u == CLEAN {
            let w = tier.open_ino(2, true).expect("open");
            w.write_at(b"2", 1).expect("write");
        }
        if phase == Phase::Before
            && u == DIRTY_AGAIN
            && failures
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
        {
            return Err(Error::Other("injected undo failure".into()));
        }
        Ok(())
    });
    assert_eq!(e.tier.upload_pass().expect("upload"), 0);
    assert!(e.meta.state(A).dirty, "undo succeeded after retries");
    assert!(lock(&e.tier.repair).is_empty());
}

#[test]
fn upload_undo_failing_until_shutdown_is_repaired() {
    let e = upload_env();
    let broken = Arc::new(AtomicBool::new(true));
    let b = Arc::clone(&broken);
    let meta = Arc::clone(&e.meta);
    set_layers_hook(&e, move |tier, _, u, phase| {
        if phase == Phase::After && u == CLEAN {
            // The check after the flip fails: doubt counts as a change.
            meta.fail_blob.store(true, Ordering::SeqCst);
        }
        if phase == Phase::Before && u == DIRTY_AGAIN {
            meta.fail_blob.store(false, Ordering::SeqCst);
            if b.load(Ordering::SeqCst) {
                tier.stop.store(true, Ordering::SeqCst);
                return Err(Error::Other("injected undo failure".into()));
            }
        }
        Ok(())
    });
    assert_eq!(e.tier.upload_pass().expect("upload"), 0);
    // The undo is pending.
    assert_eq!(lock(&e.tier.repair).get(&A), Some(&DIRTY_AGAIN.into()));
    e.tier.stop.store(false, Ordering::SeqCst);

    // While the repair keeps failing, eviction leaves the blob alone.
    {
        let claim = e.tier.try_claim(A).expect("claim");
        assert!(!e.tier.evict_one(&claim).expect("evict"));
    }
    assert!(e.l1.has(A) && e.meta.state(A).in_l1);

    // Once metadata works again, the next pass repairs first. (The failing
    // hook above stopped the engine again.)
    e.tier.stop.store(false, Ordering::SeqCst);
    broken.store(false, Ordering::SeqCst);
    *lock(&e.tier.layers_hook) = None;
    e.tier.upload_pass().expect("upload");
    assert!(lock(&e.tier.repair).is_empty());
    assert!(!e.meta.state(A).dirty, "uploaded again after the repair");
    assert_eq!(e.l2.get(A).as_deref(), Some(&b"v1"[..]));
}

fn evict_env() -> Env {
    let mut c = cfg();
    c.min_free = u64::MAX;
    c.target_free = u64::MAX;
    let e = env_with(c, true, 1 << 40);
    e.l1.put(A, b"cached");
    e.l2.put(A, b"cached");
    e.meta.add_blob(A, 6, true, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    e
}

#[test]
fn eviction_goes_on_with_a_reader_inside_the_window() {
    let e = evict_env();
    let held = Arc::new(Mutex::new(Vec::new()));
    let h = Arc::clone(&held);
    set_layers_hook(&e, move |tier, _, u, phase| {
        if phase == Phase::After && u == L1_OFF {
            // On another thread (this one is the evictor's): the reader
            // sees in_l1 = false, waits for the eviction to end and then
            // reads from L2.
            let tier = Arc::clone(tier);
            let h = Arc::clone(&h);
            lock(&h).push(std::thread::spawn(move || {
                let r = tier.open_ino(2, false).expect("open");
                assert_eq!(read_all(&r, 16), b"cached");
                r
            }));
            std::thread::sleep(Duration::from_millis(20));
        }
        Ok(())
    });
    assert_eq!(e.tier.evict_pass().expect("evict"), 1);
    assert!(!e.meta.state(A).in_l1, "flip stays");
    assert!(!e.l1.has(A), "L1 copy deleted");
    let t = lock(&held).pop().expect("reader thread");
    let r = t.join().expect("join");
    assert_eq!(read_all(&r, 16), b"cached");
    assert_eq!(lock(&r.state.st).layer, Layer::L2);
}

/// Registers an open writer of `A` behind the engine's back, as a writer
/// that registers inside the eviction window would.
fn fake_writer(tier: &Tier) {
    tier.register(A, 1, 1);
}

#[test]
fn evict_undo_with_writer_inside_the_window() {
    let e = evict_env();
    // Opened before the eviction, idle: not a writer yet, so the evictor
    // takes the blob. Its first write comes inside the window.
    let handle = Arc::new(e.tier.open_ino(2, true).expect("open"));
    let writer = Arc::new(Mutex::new(None));
    let wslot = Arc::clone(&writer);
    set_layers_hook(&e, move |tier, _, u, phase| {
        if phase == Phase::After && u == L1_OFF {
            // The writer runs on its own thread: its fetch waits for the
            // eviction's claim. Return once it has registered.
            let w = Arc::clone(&handle);
            let j = std::thread::spawn(move || w.write_at(b"C", 0));
            wait_until("writer registered", || tier.open_count(A).writers > 0);
            *lock(&wslot) = Some(j);
        }
        Ok(())
    });
    assert_eq!(e.tier.evict_pass().expect("evict"), 0);
    let j = lock(&writer).take().expect("writer thread");
    j.join().expect("join").expect("write");
    assert!(e.meta.state(A).in_l1);
    assert_eq!(
        e.l1.get(A).as_deref(),
        Some(&b"Cached"[..]),
        "write survives"
    );
    assert!(e.meta.state(A).dirty);
    *lock(&e.tier.layers_hook) = None;
    assert_eq!(e.tier.upload_pass().expect("upload"), 1);
    assert_eq!(e.l2.get(A).as_deref(), Some(&b"Cached"[..]));
}

#[test]
fn evict_undo_failure_is_retried_and_l1_kept() {
    let e = evict_env();
    let held = Arc::new(Mutex::new(Vec::new()));
    let h = Arc::clone(&held);
    let failures = AtomicUsize::new(3);
    set_layers_hook(&e, move |tier, _, u, phase| {
        if phase == Phase::After && u == L1_OFF {
            fake_writer(tier);
            lock(&h).push(());
        }
        if phase == Phase::Before
            && u == L1_BACK
            && failures
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
        {
            return Err(Error::Other("injected undo failure".into()));
        }
        Ok(())
    });
    assert_eq!(e.tier.evict_pass().expect("evict"), 0);
    assert!(e.meta.state(A).in_l1);
    assert!(e.l1.has(A));
    assert!(lock(&e.tier.repair).is_empty());
}

#[test]
fn evict_undo_failing_until_shutdown_is_repaired() {
    let e = evict_env();
    let held = Arc::new(Mutex::new(Vec::new()));
    let h = Arc::clone(&held);
    let broken = Arc::new(AtomicBool::new(true));
    let b = Arc::clone(&broken);
    set_layers_hook(&e, move |tier, _, u, phase| {
        if phase == Phase::After && u == L1_OFF {
            fake_writer(tier);
            lock(&h).push(());
        }
        if phase == Phase::Before && u == L1_BACK && b.load(Ordering::SeqCst) {
            tier.stop.store(true, Ordering::SeqCst);
            return Err(Error::Other("injected undo failure".into()));
        }
        Ok(())
    });
    assert_eq!(e.tier.evict_pass().expect("evict"), 0);
    assert!(e.l1.has(A), "L1 copy kept");
    assert!(!e.meta.state(A).in_l1, "metadata is wrong for now");
    assert_eq!(
        lock(&e.tier.repair).get(&A),
        Some(&Repair::l1_back(tierfs_core::Bits::new(1, true)))
    );

    // Opening the blob repairs first and then reads from L1.
    e.tier.stop.store(false, Ordering::SeqCst);
    broken.store(false, Ordering::SeqCst);
    let r = e.tier.open_ino(2, false).expect("open");
    assert!(e.meta.state(A).in_l1);
    assert!(lock(&e.tier.repair).is_empty());
    let l2_reads = e.l2.reads();
    assert_eq!(read_all(&r, 16), b"cached");
    assert_eq!(e.l2.reads(), l2_reads, "served from L1");
}

#[test]
fn share_during_copy_on_write_discards_the_stale_copy() {
    let e = env();
    e.l1.put(A, b"aaaa");
    e.meta.add_blob(A, 4, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    e.meta.add_inode(3, A, Policy::Tiered);
    e.l1.put(B, b"bbbb");
    e.meta.add_blob(B, 4, true, false, true, 0);
    e.meta.add_inode(4, B, Policy::Tiered);

    let w = Arc::new(e.tier.open_ino(2, true).expect("open"));
    let (started, resume) = e.l1.arm_gate(A);
    let wc = Arc::clone(&w);
    let writer = std::thread::spawn(move || wc.write_at(b"X", 0));
    started.recv().expect("copy started");
    let released = e.tier.share(4, 2).expect("share");
    assert!(released.orphaned.is_empty());
    resume.send(()).expect("resume");
    writer.join().expect("join").expect("write");

    let c = e.meta.blob_of(2).expect("blob_of");
    assert!(c != A && c != B);
    assert_eq!(e.l1.get(c).as_deref(), Some(&b"Xbbb"[..]));
    assert_eq!(e.l1.get(A).as_deref(), Some(&b"aaaa"[..]));
    assert_eq!(e.l1.get(B).as_deref(), Some(&b"bbbb"[..]));
    let mut ids = e.l1.list().expect("list");
    ids.sort();
    let mut want = vec![A, B, c];
    want.sort();
    assert_eq!(ids, want, "the stale copy of A is gone");
}

#[test]
fn ready_retries_after_repoint_when_fetch_fails() {
    let e = env();
    // Inode 2 starts on A, which only L2 has; L2 then loses it.
    e.meta.add_blob(A, 4, false, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    e.l1.put(B, b"bbbb");
    e.meta.add_blob(B, 4, true, false, true, 0);
    e.meta.add_inode(3, B, Policy::Tiered);
    let r = e.tier.open_ino(2, false);
    assert!(r.is_err(), "A is missing in L2");
    // A reader keeps the state open; share repoints it before the writer's
    // fetch of A fails.
    e.l2.put(A, b"aaaa");
    let r = e.tier.open_ino(2, false).expect("open");
    let (started, resume) = e.l2.arm_gate(A);
    let tier = Arc::clone(&e.tier);
    let opener = std::thread::spawn(move || {
        let w = tier.open_ino(2, true)?;
        w.write_at(b"W", 0)?;
        Ok::<BlobId, Error>(w.blob_id())
    });
    started.recv().expect("fetch started");
    let released = e.tier.share(3, 2).expect("share");
    resume.send(()).expect("resume");
    let id = opener
        .join()
        .expect("join")
        .expect("writer follows the repoint");
    e.tier.delete_blobs(&released.orphaned);
    assert!(!e.l1.has(A), "the fetched copy of the orphan is gone");
    assert!(id != A && id != B, "wrote into a copy of B");
    assert_eq!(e.l1.get(id).as_deref(), Some(&b"Wbbb"[..]));
    drop(r);
}

#[test]
fn upload_creates_missing_empty_blob_quietly() {
    let e = env();
    e.meta.add_blob(A, 0, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    assert_eq!(e.tier.upload_pass().expect("upload"), 1);
    assert_eq!(e.l1.get(A).as_deref(), Some(&b""[..]));
    assert_eq!(e.l2.get(A).as_deref(), Some(&b""[..]));
}

#[test]
fn l2_reads_check_metadata_only_after_a_fetch() {
    let e = env();
    e.l2.put(A, b"remote");
    e.meta.add_blob(A, 6, false, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    let r = e.tier.open_ino(2, false).expect("open");
    let gen = e.tier.fetch_gen.load(Ordering::SeqCst);
    for _ in 0..10 {
        assert_eq!(read_all(&r, 16), b"remote");
    }
    assert_eq!(lock(&r.state.st).l2_seen_gen, gen, "no metadata check");
    e.tier.ensure_l1(A).expect("fetch");
    let l2_reads = e.l2.reads();
    assert_eq!(read_all(&r, 16), b"remote");
    assert_eq!(e.l2.reads(), l2_reads, "switched to L1 after the fetch");
}

#[test]
fn ensure_l1_refuses_while_a_repair_is_pending() {
    let e = env();
    e.l1.put(A, b"newer");
    e.l2.put(A, b"older");
    e.meta.add_blob(A, 5, false, true, false, 0);
    lock(&e.tier.repair).insert(A, L1_BACK.into());
    let broken = Arc::new(AtomicBool::new(true));
    let b = Arc::clone(&broken);
    set_layers_hook(&e, move |_, _, _, phase| {
        if phase == Phase::Before && b.load(Ordering::SeqCst) {
            return Err(Error::Other("injected failure".into()));
        }
        Ok(())
    });
    assert!(e.tier.ensure_l1(A).is_err());
    assert_eq!(
        e.l1.get(A).as_deref(),
        Some(&b"newer"[..]),
        "L1 not overwritten"
    );

    broken.store(false, Ordering::SeqCst);
    let gen = e.tier.fetch_gen.load(Ordering::SeqCst);
    e.tier.ensure_l1(A).expect("repaired");
    assert!(e.meta.state(A).in_l1);
    assert_eq!(
        e.l1.get(A).as_deref(),
        Some(&b"newer"[..]),
        "no fetch needed"
    );
    assert!(
        e.tier.fetch_gen.load(Ordering::SeqCst) > gen,
        "repair bumps fetch_gen"
    );
}

#[test]
fn evict_delete_retry_waits_for_a_pending_repair() {
    let (e, ids) = eviction_env(600, 700);
    let id = ids[0];
    // An eviction whose L1 delete failed, then a repair that says L1 is
    // valid after all.
    e.tier.apply_layers(id, L1_OFF).expect("update");
    lock(&e.tier.evict_retry).insert(id);
    lock(&e.tier.repair).insert(id, L1_BACK.into());
    let broken = Arc::new(AtomicBool::new(true));
    let b = Arc::clone(&broken);
    set_layers_hook(&e, move |_, _, _, phase| {
        if phase == Phase::Before && b.load(Ordering::SeqCst) {
            return Err(Error::Other("injected failure".into()));
        }
        Ok(())
    });
    e.tier.retry_evict_deletes();
    assert!(e.l1.has(id), "kept while the repair fails");
    assert!(lock(&e.tier.evict_retry).contains(&id));

    broken.store(false, Ordering::SeqCst);
    e.tier.retry_evict_deletes();
    assert!(e.l1.has(id), "the repair made the L1 copy valid again");
    assert!(e.meta.state(id).in_l1);
    assert!(lock(&e.tier.evict_retry).is_empty());
}

#[test]
fn panic_in_copy_on_write_does_not_hang_other_writers() {
    let e = env();
    e.l1.put(A, b"abcd");
    e.meta.add_blob(A, 4, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    e.meta.add_inode(3, A, Policy::Tiered);
    let armed = Arc::new(AtomicBool::new(true));
    let a = Arc::clone(&armed);
    *lock(&e.l1.s.on_write) = Some(Box::new(move |id| {
        if id != A && a.swap(false, Ordering::SeqCst) {
            panic!("injected panic in the copy");
        }
    }));
    let w1 = Arc::new(e.tier.open_ino(2, true).expect("open"));
    let w1c = Arc::clone(&w1);
    let r = std::thread::spawn(move || w1c.write_at(b"X", 0)).join();
    assert!(r.is_err(), "the first copy panicked");
    assert!(!lock(&w1.state.st).cow_running);

    let w2 = Arc::new(e.tier.open_ino(2, true).expect("open"));
    let w2c = Arc::clone(&w2);
    let t = std::thread::spawn(move || w2c.write_at(b"Y", 0));
    wait_until("second write", || t.is_finished());
    t.join().expect("join").expect("write");
    let c = e.meta.blob_of(2).expect("blob_of");
    assert_ne!(c, A);
    assert_eq!(e.l1.get(c).as_deref(), Some(&b"Ybcd"[..]));
}

#[test]
fn shutdown_finishes_pending_repairs() {
    let e = env();
    e.l1.put(A, b"x");
    e.meta.add_blob(A, 1, true, true, false, 0);
    lock(&e.tier.repair).insert(A, DIRTY_AGAIN.into());
    e.tier.shutdown();
    assert!(lock(&e.tier.repair).is_empty());
    assert!(e.meta.state(A).dirty);
}

#[test]
fn finish_repairs_gives_up_after_the_grace_time() {
    let e = env();
    e.meta.add_blob(A, 1, true, true, false, 0);
    lock(&e.tier.repair).insert(A, DIRTY_AGAIN.into());
    set_layers_hook(&e, |_, _, _, phase| {
        if phase == Phase::Before {
            return Err(Error::Other("injected failure".into()));
        }
        Ok(())
    });
    let t0 = Instant::now();
    e.tier.finish_repairs(Duration::from_millis(100));
    assert!(t0.elapsed() < Duration::from_secs(2));
    assert!(lock(&e.tier.repair).contains_key(&A), "abandoned, logged");
}

// ---------------------------------------------------------------------------
// Reservations
// ---------------------------------------------------------------------------

#[test]
fn evictor_counts_outstanding_reservations_as_used() {
    // Raw free 400 >= min_free 300: no eviction without reservations.
    let (e, ids) = eviction_env(300, 400);
    assert_eq!(e.tier.evict_pass().expect("evict"), 0);
    // The pinned blob (100 bytes allocated) reserves 400: 300 outstanding,
    // so the effective free space is 100.
    e.meta.set_reservation(BlobId(0x100), 400).unwrap();
    e.tier.invalidate_outstanding();
    assert_eq!(e.tier.outstanding_reservations(), 300);
    // Evicts until free - 300 >= 400, i.e. raw free 700: three blobs.
    assert_eq!(e.tier.evict_pass().expect("evict"), 3);
    assert!(!e.l1.has(ids[2]) && e.l1.has(ids[3]));
    assert_eq!(e.l1.space().unwrap().free, 700);
}

#[test]
fn reserve_evicts_to_make_room_and_fails_when_it_cannot() {
    let (e, ids) = eviction_env(100, 200);
    let x = BlobId(0x200);
    e.l1.put(x, b"");
    e.meta.add_blob(x, 0, true, false, true, 10);
    e.meta.add_inode(200, x, Policy::Pinned);
    // Even with all five tiered blobs evicted, free is at most 900.
    assert!(matches!(e.tier.reserve(x, 2000), Err(Error::NoSpace)));
    assert!(e.meta.reservations().unwrap().is_empty());
    // 600 fits after evicting until free - 600 >= 200: four blobs.
    e.tier.reserve(x, 600).expect("reserve");
    assert_eq!(e.meta.reservations().unwrap(), vec![(x, 600)]);
    assert!(ids[..4].iter().all(|id| !e.l1.has(*id)));
    assert!(e.l1.has(ids[4]));
    assert_eq!(e.tier.outstanding_reservations(), 600);
    // A smaller reservation is a no-op.
    e.tier.reserve(x, 10).expect("reserve");
    assert_eq!(e.meta.reservations().unwrap(), vec![(x, 600)]);
}

#[test]
fn reserve_without_l2_only_checks_space() {
    let mut c = cfg();
    c.min_free = 100;
    c.target_free = 100;
    let e = env_with(c, false, 1000);
    e.l1.put(A, b"");
    e.meta.add_blob(A, 0, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Pinned);
    e.tier.reserve(A, 900).expect("fits exactly");
    assert!(matches!(e.tier.reserve(A, 901), Err(Error::NoSpace)));
    assert_eq!(e.tier.outstanding_reservations(), 900);
}

// ---------------------------------------------------------------------------
// Layer spaces (statfs)
// ---------------------------------------------------------------------------

#[test]
fn layer_spaces_with_l2() {
    // L1 1000 bytes, 600 used: free 400, five clean blobs of 100 evictable.
    let (e, ids) = eviction_env(50, 50);
    // The pinned blob (100 allocated) reserves 400: 300 outstanding.
    e.meta.set_reservation(BlobId(0x100), 400).unwrap();
    e.tier.invalidate_outstanding();
    e.tier.refresh_spaces();
    e.tier.refresh_l2_space();
    let v = e.tier.layer_spaces().expect("spaces");
    assert_eq!(v.len(), 2);
    assert_eq!(
        v[0],
        LayerSpace {
            role: LayerRole::Cache,
            total: 1000,
            free: 400,
            evictable: 500,
            min_free: 50,
            pending: 300,
        }
    );
    let l2 = e.l2.space().unwrap();
    assert_eq!(
        v[1],
        LayerSpace {
            role: LayerRole::Storage,
            total: l2.total,
            free: l2.free,
            evictable: 0,
            min_free: 0,
            pending: 0,
        }
    );
    let s = tierfs_core::fs_space(&v);
    assert_eq!((s.total, s.free), (l2.total, l2.free));
    // 400 + 500 - 300 - 50.
    assert_eq!(s.avail, 550);

    // A writer keeps its blob in L1. `layer_spaces` reads the cache; the
    // next refresh sees the writer.
    let h = e.tier.open(ids[0], true).expect("open");
    h.make_private().expect("make_private");
    assert_eq!(e.tier.layer_spaces().unwrap()[0].evictable, 500);
    e.tier.refresh_spaces();
    assert_eq!(e.tier.layer_spaces().unwrap()[0].evictable, 400);
    drop(h);
    // Readers do not keep a blob in L1.
    let r = e.tier.open(ids[1], false).expect("open");
    e.tier.refresh_spaces();
    assert_eq!(e.tier.layer_spaces().unwrap()[0].evictable, 500);
    drop(r);
}

#[test]
fn layer_spaces_count_dirty_bytes_as_l2_pending() {
    let e = env();
    e.l1.put(A, &[1u8; 300]);
    e.meta.add_blob(A, 300, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    e.tier.refresh_spaces();
    e.tier.refresh_l2_space();
    let v = e.tier.layer_spaces().expect("spaces");
    assert_eq!(v[1].pending, 300);
    assert_eq!(tierfs_core::fs_space(&v).free, v[1].free - 300);
}

#[test]
fn layer_spaces_without_l2_is_l1_storage() {
    let mut c = cfg();
    c.min_free = 100;
    c.target_free = 100;
    let e = env_with(c, false, 1000);
    e.l1.put(A, b"");
    e.meta.add_blob(A, 0, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Pinned);
    e.tier.reserve(A, 850).expect("fits");
    let v = e.tier.layer_spaces().expect("spaces");
    assert_eq!(
        v,
        vec![LayerSpace {
            role: LayerRole::Storage,
            total: 1000,
            free: 1000,
            evictable: 0,
            min_free: 100,
            pending: 850,
        }]
    );
    let s = tierfs_core::fs_space(&v);
    assert_eq!((s.total, s.free, s.avail), (1000, 150, 50));
}

#[test]
fn layer_spaces_keep_last_known_l2_space_on_error() {
    let e = env();
    // L2 never answered: L1 alone, as storage.
    let v = e.tier.layer_spaces().expect("spaces");
    assert_eq!(v.len(), 1);
    assert_eq!(v[0].role, LayerRole::Storage);
    e.tier.refresh_l2_space();
    let first = e.tier.layer_spaces().expect("spaces")[1];
    e.l2.s.fail_space.store(true, Ordering::SeqCst);
    e.tier.refresh_l2_space();
    assert!(lock(&e.tier.space_cache).l2_failing);
    assert_eq!(e.tier.layer_spaces().expect("last known")[1], first);
    e.l2.s.fail_space.store(false, Ordering::SeqCst);
    e.tier.refresh_l2_space();
    assert!(!lock(&e.tier.space_cache).l2_failing);
}

#[test]
fn l2_up_follows_the_statfs_of_l2() {
    let (e, m) = metrics_env();
    assert!(has_line(&m, "tierfs_l2_up 0"), "0 before the first answer");
    assert!(has_line(&m, "tierfs_l2_last_ok_timestamp_seconds 0"));
    let before = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    e.tier.refresh_l2_space();
    assert!(has_line(&m, "tierfs_l2_up 1"));
    let last_ok = || -> u64 {
        let t = m.encode().expect("encode");
        let line = t
            .lines()
            .find(|l| l.starts_with("tierfs_l2_last_ok_timestamp_seconds "))
            .expect("the gauge")
            .to_string();
        line.rsplit(' ').next().unwrap().parse().unwrap()
    };
    let ok_at = last_ok();
    assert!(
        ok_at >= before && ok_at <= before + 60,
        "{ok_at} vs {before}"
    );
    e.l2.s.fail_space.store(true, Ordering::SeqCst);
    e.tier.refresh_l2_space();
    e.tier.refresh_l2_space();
    assert!(has_line(&m, "tierfs_l2_up 0"));
    assert_eq!(last_ok(), ok_at, "a failed statfs keeps the time");
    // The fake fails with `Error::Other`, which readers see as EIO.
    assert!(has_line(
        &m,
        "tierfs_l2_errors_total{op=\"statfs\",errno=\"EIO\"} 2"
    ));
    e.l2.s.fail_space.store(false, Ordering::SeqCst);
    e.tier.refresh_l2_space();
    assert!(has_line(&m, "tierfs_l2_up 1"));
    assert!(has_line(
        &m,
        "tierfs_l2_errors_total{op=\"statfs\",errno=\"EIO\"} 2"
    ));
}

#[test]
fn layer_spaces_do_not_wait_for_a_hanging_l2() {
    let e = env();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Mutex::new(release_rx);
    let calls = Arc::new(AtomicUsize::new(0));
    let c = calls.clone();
    *lock(&e.l2.s.on_space) = Some(Arc::new(move || {
        c.fetch_add(1, Ordering::SeqCst);
        // Blocks until the test releases it (or drops the sender).
        let _ = lock(&release_rx).recv();
    }));
    // Runs `f` on its own thread and fails the test, instead of hanging it,
    // if `f` does not return within `limit`. On a timeout the hanging L2
    // call is released first.
    let within = |what: &str, limit: Duration, f: Box<dyn FnOnce() + Send>| {
        let (tx, rx) = mpsc::channel::<()>();
        std::thread::spawn(move || {
            f();
            let _ = tx.send(());
        });
        if rx.recv_timeout(limit).is_err() {
            *lock(&e.l2.s.on_space) = None;
            let _ = release_tx.send(());
            panic!("{what} blocked on the hanging L2 for more than {limit:?}");
        }
    };
    let tier = e.tier.clone();
    // `start` waits for the first answer at most SPACE_SEED_WAIT.
    within(
        "start",
        SPACE_SEED_WAIT + Duration::from_secs(2),
        Box::new(move || tier.start().expect("start")),
    );
    wait_until("L2 space call", || calls.load(Ordering::SeqCst) == 1);
    // L2 hangs: statfs answers at once and reports L1 alone.
    let tier = e.tier.clone();
    let (vtx, vrx) = mpsc::channel();
    // Without the fix the call hangs until L2 answers: any bound tells.
    within(
        "layer_spaces",
        Duration::from_secs(10),
        Box::new(move || vtx.send(tier.layer_spaces().expect("spaces")).unwrap()),
    );
    let v = vrx.recv().unwrap();
    assert_eq!(v.len(), 1);
    // Once L2 answers, L2 is the storage.
    *lock(&e.l2.s.on_space) = None;
    release_tx.send(()).unwrap();
    wait_until("L2 space known", || {
        e.tier.layer_spaces().is_ok_and(|v| v.len() == 2)
    });
    e.tier.shutdown();
}

#[test]
fn allocated_reservations_are_dropped() {
    let e = env();
    e.l1.put(A, &[1u8; 100]);
    e.meta.add_blob(A, 100, true, false, true, 0);
    // Already allocated: nothing is stored.
    e.tier.reserve(A, 100).expect("reserve");
    assert!(e.meta.reservations().unwrap().is_empty());
    // A reservation below the allocation is dropped on the next recompute.
    e.meta.set_reservation(A, 50).unwrap();
    e.tier.invalidate_outstanding();
    assert_eq!(e.tier.outstanding_reservations(), 0);
    assert!(e.meta.reservations().unwrap().is_empty());
}

#[test]
fn writer_release_refreshes_outstanding_reservations() {
    let e = env();
    e.meta.add_blob(A, 0, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Pinned);
    let h = e.tier.open_ino(2, true).expect("open");
    e.tier.reserve(A, 1000).expect("reserve");
    assert_eq!(e.tier.outstanding_reservations(), 1000);
    h.write_at(&[7u8; 400], 0).expect("write");
    drop(h);
    assert_eq!(e.tier.outstanding_reservations(), 600);
}

// ---------------------------------------------------------------------------
// Metrics
// ---------------------------------------------------------------------------

fn metrics_env() -> (Env, Arc<Metrics>) {
    metrics_env_with(cfg(), 1 << 40)
}

fn metrics_env_with(cfg: TierConfig, l1_total: u64) -> (Env, Arc<Metrics>) {
    let m = Arc::new(Metrics::new().with_l2());
    let meta = Arc::new(FakeMeta::default());
    let l1 = MemStore::new(l1_total);
    let l2 = MemStore::new(1 << 40);
    let tier = Tier::with_metrics(
        meta.clone() as Arc<dyn MetaStore>,
        l1.clone() as Arc<dyn BlobStore>,
        Some(l2.clone() as Arc<dyn BlobStore>),
        cfg,
        Some(m.clone()),
    );
    (Env { tier, meta, l1, l2 }, m)
}

fn has_line(m: &Metrics, line: &str) -> bool {
    m.encode().expect("encode").lines().any(|l| l == line)
}

#[test]
fn metrics_for_reads_fetch_upload_and_evict() {
    let (e, m) = metrics_env();
    // A blob in L2 only: the read is served from L2 and fetched.
    e.l2.put(A, &[5u8; 1000]);
    e.meta.add_blob(A, 1000, false, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    let h = e.tier.open_ino(2, false).expect("open");
    assert_eq!(read_all(&h, 100).len(), 100);
    assert!(has_line(
        &m,
        "tierfs_read_bytes_total{source=\"l2\",rule=\"default\"} 100"
    ));
    e.tier.ensure_l1(A).expect("fetch");
    assert!(has_line(&m, "tierfs_fetch_blobs_total{rule=\"default\"} 1"));
    assert!(has_line(
        &m,
        "tierfs_fetch_bytes_total{rule=\"default\"} 1000"
    ));
    // Already in L1: no second fetch is counted.
    e.tier.ensure_l1(A).expect("fetch");
    assert!(has_line(&m, "tierfs_fetch_blobs_total{rule=\"default\"} 1"));
    drop(h);

    // A dirty tiered blob is uploaded.
    e.l1.put(B, b"0123456789");
    e.meta.add_blob(B, 10, true, false, true, 0);
    e.meta.add_inode(3, B, Policy::Tiered);
    assert_eq!(e.tier.upload_pass().expect("upload"), 1);
    assert!(has_line(
        &m,
        "tierfs_upload_blobs_total{rule=\"untracked\"} 1"
    ));
    assert!(has_line(
        &m,
        "tierfs_upload_bytes_total{rule=\"untracked\"} 10"
    ));

    // Evict both under pressure (min_free above the total).
    let tier2 = Tier::with_metrics(
        e.meta.clone() as Arc<dyn MetaStore>,
        e.l1.clone() as Arc<dyn BlobStore>,
        Some(e.l2.clone() as Arc<dyn BlobStore>),
        TierConfig {
            min_free: u64::MAX,
            target_free: u64::MAX,
            ..cfg()
        },
        Some(m.clone()),
    );
    assert_eq!(tier2.evict_pass().expect("evict"), 2);
    // A was fetched (tracked as "default"), B was put into L1 behind the
    // engine's back (untracked).
    assert!(has_line(&m, "tierfs_evict_blobs_total{rule=\"default\"} 1"));
    assert!(has_line(
        &m,
        "tierfs_evict_bytes_total{rule=\"default\"} 1000"
    ));
    assert!(has_line(
        &m,
        "tierfs_evict_bytes_total{rule=\"untracked\"} 10"
    ));

    // Deleting a blob forgets its coverage entry.
    e.tier.delete_blobs(&[A]);
    assert!(m.coverage().is_empty() || m.coverage().len() <= 1);
}

#[test]
fn metrics_gauges() {
    let (e, m) = metrics_env();
    e.l1.put(A, &[1u8; 30]);
    e.meta.add_blob(A, 30, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    let _h = e.tier.open_ino(2, false).expect("open");
    e.tier.update_gauges();
    assert!(has_line(&m, "tierfs_l1_used_bytes 30"));
    assert!(has_line(&m, "tierfs_l1_blobs 1"));
    assert!(has_line(&m, "tierfs_dirty_blobs 1"));
    assert!(has_line(&m, "tierfs_dirty_bytes 30"));
    assert!(has_line(&m, "tierfs_open_handles 1"));
}

#[test]
fn truncate_cuts_the_reservation() {
    let e = env();
    e.meta.add_blob(A, 0, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Pinned);
    let h = e.tier.open_ino(2, true).expect("open");
    assert_eq!(e.tier.reserve(A, 1000).expect("reserve"), 0);
    h.set_len(1000).expect("grow");
    h.set_len(300).expect("shrink");
    assert_eq!(e.meta.reservations().unwrap(), vec![(A, 300)]);
    h.set_len(0).expect("truncate");
    assert!(e.meta.reservations().unwrap().is_empty());
    assert_eq!(e.tier.outstanding_reservations(), 0);
}

#[test]
fn eviction_drops_the_reservation() {
    let (e, ids) = eviction_env(600, 700);
    e.meta.set_reservation(ids[0], 500).unwrap();
    e.tier.invalidate_outstanding();
    assert_eq!(e.tier.outstanding_reservations(), 400);
    // Effective free 0: evicts the oldest blobs, the reserved one first.
    assert!(e.tier.evict_pass().expect("evict") >= 1);
    assert!(!e.l1.has(ids[0]));
    assert!(e.meta.reservations().unwrap().is_empty());
    assert_eq!(e.tier.outstanding_reservations(), 0);
}

#[test]
fn oversized_reservation_fails_with_min_free_zero() {
    // min_free = 0, no L2: free is 1000 bytes.
    let e = env_with(cfg(), false, 1000);
    e.l1.put(A, b"");
    e.meta.add_blob(A, 0, true, false, true, 0);
    assert!(matches!(e.tier.reserve(A, 1001), Err(Error::NoSpace)));
    assert!(e.meta.reservations().unwrap().is_empty());
    // With L2 and nothing evictable it fails the same way.
    let e = env_with(cfg(), true, 1000);
    e.l1.put(A, b"");
    e.meta.add_blob(A, 0, true, false, true, 0);
    assert!(matches!(e.tier.reserve(A, 5000), Err(Error::NoSpace)));
    assert!(e.meta.reservations().unwrap().is_empty());
    e.tier.reserve(A, 1000).expect("exactly fits");
}

#[test]
fn reservation_of_a_blob_not_in_l1_is_dropped() {
    let e = env();
    e.l2.put(A, &[1u8; 100]);
    e.meta.add_blob(A, 100, false, true, false, 0);
    e.meta.set_reservation(A, 1000).unwrap();
    assert_eq!(e.tier.outstanding_reservations(), 0);
    assert!(e.meta.reservations().unwrap().is_empty());
}

#[test]
fn dropping_a_fulfilled_reservation_keeps_a_concurrent_enlargement() {
    let e = env();
    e.l1.put(A, &[1u8; 100]);
    e.meta.add_blob(A, 100, true, false, true, 0);
    // Fully allocated, so the recompute wants to drop it...
    e.meta.set_reservation(A, 50).unwrap();
    // ...but a reserve enlarges it right after the list was read.
    let meta = Arc::clone(&e.meta);
    *lock(&e.meta.after_reservations) = Some(Box::new(move || {
        meta.set_reservation(A, 5000).unwrap();
    }));
    e.tier.invalidate_outstanding();
    e.tier.outstanding_reservations();
    assert_eq!(e.meta.reservations().unwrap(), vec![(A, 5000)]);
    e.tier.invalidate_outstanding();
    assert_eq!(e.tier.outstanding_reservations(), 4900);
}

#[test]
fn copy_on_write_moves_the_reservation() {
    let e = env();
    e.l1.put(A, b"shared");
    e.meta.add_blob(A, 6, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Pinned);
    e.meta.add_inode(3, A, Policy::Pinned);
    e.meta.set_reservation(A, 1000).unwrap();
    let h = e.tier.open_ino(3, true).expect("open");
    h.write_at(b"X", 0).expect("write");
    let new = h.blob_id();
    assert_ne!(new, A);
    // Copied: inode 2 still uses A, which keeps its reservation.
    assert_eq!(e.meta.reservation(new).unwrap(), 1000);
    assert_eq!(e.meta.reservation(A).unwrap(), 1000);
}

#[test]
fn make_private_copies_a_shared_blob_without_writing() {
    let e = env();
    e.l1.put(A, b"shared");
    e.meta.add_blob(A, 6, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Pinned);
    e.meta.add_inode(3, A, Policy::Pinned);
    let h = e.tier.open_ino(3, true).expect("open");
    let new = h.make_private().expect("private");
    assert_ne!(new, A);
    assert_eq!(e.meta.blob_of(3).unwrap(), new);
    assert_eq!(e.l1.get(new).as_deref(), Some(&b"shared"[..]));
    // Already private: no second copy.
    assert_eq!(h.make_private().expect("private"), new);
    let ro = e.tier.open_ino(2, false).expect("open");
    assert!(ro.make_private().is_err());
}

#[test]
fn restore_reservation_rolls_back_only_an_unchanged_reservation() {
    let e = env();
    e.meta.add_blob(A, 0, true, false, true, 0);
    let prev = e.tier.reserve(A, 1000).expect("reserve");
    e.tier.restore_reservation(A, 1000, prev);
    assert!(e.meta.reservations().unwrap().is_empty());
    e.tier.reserve(A, 1000).expect("reserve");
    e.meta.set_reservation(A, 2000).unwrap();
    e.tier.restore_reservation(A, 1000, 0);
    assert_eq!(e.meta.reservations().unwrap(), vec![(A, 2000)]);
}

// ---------------------------------------------------------------------------
// Shared temp blob of read-through fetches
// ---------------------------------------------------------------------------

const CHUNK: usize = FETCH_CHUNK as usize;

fn pattern(len: usize) -> Vec<u8> {
    (0..len as u32).map(|i| (i % 251) as u8).collect()
}

/// An evicted tiered blob A of inode 2 with `data`.
fn evicted(e: &Env, data: &[u8]) {
    e.l2.put(A, data);
    e.meta.add_blob(A, data.len() as u64, false, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
}

fn read_range(h: &Handle, off: usize, len: usize) -> Vec<u8> {
    let mut buf = vec![0u8; len];
    let n = h.read_at(&mut buf, off as u64).expect("read");
    buf.truncate(n);
    buf
}

#[test]
fn read_during_fetch_is_served_from_l2_once_then_from_l1() {
    let e = env();
    let data = pattern(3_000_000);
    evicted(&e, &data);
    let h = e.tier.open_ino(2, false).expect("open");

    assert_eq!(read_range(&h, 1000, 100), &data[1000..1100]);
    assert_eq!(e.l2.read_bytes(), CHUNK as u64, "one whole chunk from L2");
    assert!(lock(&e.l1.s.tmp).contains_key(&A), "the temp blob exists");
    assert!(!e.l1.has(A) && !e.meta.state(A).in_l1, "not committed yet");

    // Same chunk again: from the temp blob in L1.
    assert_eq!(read_range(&h, 2000, 100), &data[2000..2100]);
    assert_eq!(e.l2.read_bytes(), CHUNK as u64);
    // Across a chunk boundary: only the second chunk is new.
    assert_eq!(
        read_range(&h, CHUNK - 50, 100),
        &data[CHUNK - 50..CHUNK + 50]
    );
    assert_eq!(e.l2.read_bytes(), 2 * CHUNK as u64);
    // The last, partial chunk.
    let end = data.len();
    assert_eq!(read_range(&h, end - 10, 100), &data[end - 10..]);

    // The fetch skips the chunks the reads filled: every byte crossed L2
    // once.
    e.tier.ensure_l1(A).expect("fetch");
    assert_eq!(e.l2.read_bytes(), data.len() as u64);
    assert_eq!(e.l1.get(A).as_deref(), Some(&data[..]));
    assert!(e.meta.state(A).in_l1);
    assert!(lock(&e.l1.s.tmp).is_empty());
    assert!(lock(&e.tier.busy).is_empty(), "claim released");

    let before = e.l2.reads();
    assert_eq!(read_range(&h, 5000, 10), &data[5000..5010]);
    assert_eq!(e.l2.reads(), before, "switched to L1");
}

#[test]
fn commit_waits_for_a_chunk_a_reader_is_copying() {
    let e = env();
    let data = pattern(40 * CHUNK + 123);
    evicted(&e, &data);
    let (started, resume) = e.l2.arm_gate(A);
    let tier = Arc::clone(&e.tier);
    let reader = std::thread::spawn(move || {
        let h = tier.open_ino(2, false).expect("open");
        read_range(&h, 7 * CHUNK + 5, 10)
    });
    started.recv().expect("reader copies chunk 7");

    let tier = Arc::clone(&e.tier);
    let fetcher = std::thread::spawn(move || tier.ensure_l1(A));
    wait_until("the fetch copied everything else", || {
        e.l2.read_bytes() >= (data.len() - CHUNK) as u64
    });
    std::thread::sleep(Duration::from_millis(50));
    assert!(!fetcher.is_finished(), "the fetch waits for chunk 7");
    assert!(
        !e.l1.has(A) && !e.meta.state(A).in_l1,
        "no commit while incomplete"
    );

    resume.send(()).expect("resume");
    assert_eq!(
        reader.join().expect("join"),
        &data[7 * CHUNK + 5..7 * CHUNK + 15]
    );
    fetcher.join().expect("join").expect("fetch");
    assert_eq!(e.l1.get(A).as_deref(), Some(&data[..]));
    assert_eq!(e.l2.read_bytes(), data.len() as u64, "chunk 7 copied once");
}

#[test]
fn concurrent_readers_share_one_fetch() {
    let e = env();
    let data = Arc::new(pattern(4 << 20));
    evicted(&e, &data);
    *lock(&e.l2.s.read_delay) = Duration::from_millis(1);
    e.tier.start().expect("start");
    let mut threads = Vec::new();
    for t in 0..8usize {
        let tier = Arc::clone(&e.tier);
        let data = Arc::clone(&data);
        threads.push(std::thread::spawn(move || {
            // Half share the inode state, half open by blob id.
            let h = if t % 2 == 0 {
                tier.open_ino(2, false)
            } else {
                tier.open(A, false)
            }
            .expect("open");
            let mut x = (t as u64 + 1) * 7919;
            for _ in 0..50 {
                x = x
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                let off = (x >> 16) as usize % data.len();
                let len = 1 + (x >> 40) as usize % (200 << 10);
                let end = (off + len).min(data.len());
                assert_eq!(read_range(&h, off, len), &data[off..end]);
            }
        }));
    }
    for t in threads {
        t.join().expect("reader");
    }
    wait_until("the fetch committed", || e.meta.state(A).in_l1);
    assert_eq!(e.l1.get(A).as_deref(), Some(&data[..]));
    assert_eq!(
        e.l2.read_bytes(),
        data.len() as u64,
        "every byte crossed L2 once"
    );
    e.tier.shutdown();
}

#[test]
fn delete_discards_a_fetch_nobody_runs() {
    let e = env();
    let data = pattern(10 * CHUNK);
    evicted(&e, &data);
    let h = e.tier.open_ino(2, false).expect("open");
    assert_eq!(read_range(&h, 0, 10), &data[..10]);
    assert!(lock(&e.l1.s.tmp).contains_key(&A));
    drop(h);
    // No worker runs: the delete itself must discard the fetch.
    let orphan = e.meta.remove_inode(2);
    let tier = Arc::clone(&e.tier);
    let deleter = std::thread::spawn(move || tier.delete_blobs(&[orphan]));
    wait_until("the delete returns", || deleter.is_finished());
    deleter.join().expect("join");
    assert!(lock(&e.l1.s.tmp).is_empty(), "temp blob aborted");
    assert!(!e.l1.has(A) && !e.l2.has(A));
    assert!(lock(&e.tier.busy).is_empty());
}

#[test]
fn failed_fetch_discards_the_temp_blob_and_readers_fall_back() {
    let e = env();
    let data = pattern(10 * CHUNK);
    evicted(&e, &data);
    let h = e.tier.open_ino(2, false).expect("open");
    assert_eq!(read_range(&h, 0, 10), &data[..10]);

    e.l1.s.fail_writes.store(true, Ordering::SeqCst);
    // The chunk cannot land in L1: the read is served from L2 directly.
    assert_eq!(
        read_range(&h, 5 * CHUNK, 10),
        &data[5 * CHUNK..5 * CHUNK + 10]
    );
    assert!(e.tier.ensure_l1(A).is_err());
    assert!(lock(&e.l1.s.tmp).is_empty(), "temp blob aborted");
    assert!(!e.l1.has(A) && !e.meta.state(A).in_l1);
    assert!(lock(&e.tier.busy).is_empty());
    // The reader falls back to L2 once the fetch is gone.
    assert_eq!(
        read_range(&h, 9 * CHUNK, 10),
        &data[9 * CHUNK..9 * CHUNK + 10]
    );

    // A new fetch starts from scratch with a fresh range record.
    e.l1.s.fail_writes.store(false, Ordering::SeqCst);
    e.tier.ensure_l1(A).expect("fetch");
    assert_eq!(e.l1.get(A).as_deref(), Some(&data[..]));
}

#[test]
fn shutdown_discards_an_idle_fetch() {
    let e = env();
    let data = pattern(3 * CHUNK);
    evicted(&e, &data);
    let h = e.tier.open_ino(2, false).expect("open");
    assert_eq!(read_range(&h, CHUNK, 10), &data[CHUNK..CHUNK + 10]);
    e.tier.shutdown();
    assert!(lock(&e.l1.s.tmp).is_empty(), "temp blob aborted");
    assert!(lock(&e.tier.busy).is_empty());
    // Reads still work, straight from L2.
    assert_eq!(
        read_range(&h, 2 * CHUNK, 10),
        &data[2 * CHUNK..2 * CHUNK + 10]
    );
    assert!(lock(&e.l1.s.tmp).is_empty(), "no fetch after shutdown");
}

#[test]
fn eviction_skips_a_blob_with_a_fetch_in_progress() {
    let e = env();
    let data = pattern(3 * CHUNK);
    evicted(&e, &data);
    let h = e.tier.open_ino(2, false).expect("open");
    assert_eq!(read_range(&h, 0, 10), &data[..10]);
    // Even with metadata claiming the blob is evictable, the fetch's claim
    // keeps the evictor away.
    e.meta
        .update_layers(
            A,
            LayerUpdate {
                in_l1: Some(true),
                ..Default::default()
            },
        )
        .expect("flags");
    drop(h);
    assert!(e.tier.try_claim(A).is_none(), "the fetch holds the claim");
    assert_eq!(e.tier.evict_to(u64::MAX, u64::MAX, 0).expect("evict"), 0);
    assert!(lock(&e.l1.s.tmp).contains_key(&A), "temp blob untouched");
}

struct PrefixRules(Vec<&'static str>);

impl tierfs_metrics::RuleMatcher for PrefixRules {
    fn rule_index(&self, path: &std::path::Path) -> Option<usize> {
        self.0.iter().position(|p| path.starts_with(p))
    }
}

#[test]
fn metrics_carry_the_rule_of_the_blob() {
    let m = Arc::new(Metrics::with_rules(
        tierfs_metrics::MetricsConfig::default(),
        vec!["bulk".into()],
        Arc::new(PrefixRules(vec!["/bulk"])),
    ));
    let meta = Arc::new(FakeMeta::default());
    let l1 = MemStore::new(1 << 40);
    let l2 = MemStore::new(1 << 40);
    let mk = |c: TierConfig| {
        Tier::with_metrics(
            meta.clone() as Arc<dyn MetaStore>,
            l1.clone() as Arc<dyn BlobStore>,
            Some(l2.clone() as Arc<dyn BlobStore>),
            c,
            Some(m.clone()),
        )
    };
    let tier = mk(cfg());
    let e = Env {
        tier: Arc::clone(&tier),
        meta: meta.clone(),
        l1: l1.clone(),
        l2: l2.clone(),
    };
    let data = pattern(2 * CHUNK);
    evicted(&e, &data);
    lock(&meta.s).names.insert(2, PathBuf::from("/bulk/a"));
    let h = tier.open_ino(2, false).expect("open");
    assert_eq!(read_range(&h, 0, 100), &data[..100]);
    assert_eq!(read_range(&h, 10, 100), &data[10..110]);
    tier.ensure_l1(A).expect("fetch");
    drop(h);
    assert!(has_line(
        &m,
        "tierfs_read_bytes_total{source=\"l2\",rule=\"bulk\"} 100"
    ));
    assert!(has_line(
        &m,
        "tierfs_read_bytes_total{source=\"l1\",rule=\"bulk\"} 100"
    ));
    assert!(has_line(&m, "tierfs_fetch_blobs_total{rule=\"bulk\"} 1"));

    let evictor = mk(TierConfig {
        min_free: u64::MAX,
        target_free: u64::MAX,
        ..cfg()
    });
    assert_eq!(evictor.evict_pass().expect("evict"), 1);
    assert!(has_line(&m, "tierfs_evict_blobs_total{rule=\"bulk\"} 1"));
    assert!(has_line(
        &m,
        "tierfs_evict_idle_seconds_count{rule=\"bulk\"} 1"
    ));
    assert!(has_line(
        &m,
        "tierfs_evict_residency_seconds_count{rule=\"bulk\"} 1"
    ));
}

#[test]
fn upload_and_eviction_count_under_the_current_rule() {
    let m = Arc::new(Metrics::with_rules(
        tierfs_metrics::MetricsConfig::default(),
        vec!["scratch".into(), "bulk".into()],
        Arc::new(PrefixRules(vec!["/scratch", "/bulk"])),
    ));
    let meta = Arc::new(FakeMeta::default());
    let l1 = MemStore::new(1 << 40);
    let l2 = MemStore::new(1 << 40);
    let mk = |c: TierConfig| {
        Tier::with_metrics(
            meta.clone() as Arc<dyn MetaStore>,
            l1.clone() as Arc<dyn BlobStore>,
            Some(l2.clone() as Arc<dyn BlobStore>),
            c,
            Some(m.clone()),
        )
    };
    let tier = mk(cfg());
    // A new file written under /scratch.
    meta.add_blob(A, 0, true, false, true, 0);
    meta.add_inode(2, A, Policy::Tiered);
    lock(&meta.s).names.insert(2, PathBuf::from("/scratch/f"));
    let w = tier.open_ino(2, true).expect("open");
    w.write_at(b"hello", 0).expect("write");
    drop(w);
    m.update_resident_gauges();
    assert!(has_line(&m, "tierfs_l1_resident_blobs{rule=\"scratch\"} 1"));

    // Moved under /bulk before the upload.
    lock(&meta.s).names.insert(2, PathBuf::from("/bulk/f"));
    assert_eq!(tier.upload_pass().expect("upload"), 1);
    assert!(has_line(&m, "tierfs_upload_blobs_total{rule=\"bulk\"} 1"));
    assert!(has_line(
        &m,
        "tierfs_upload_blobs_total{rule=\"scratch\"} 0"
    ));

    let evictor = mk(TierConfig {
        min_free: u64::MAX,
        target_free: u64::MAX,
        ..cfg()
    });
    assert_eq!(evictor.evict_pass().expect("evict"), 1);
    assert!(has_line(&m, "tierfs_evict_blobs_total{rule=\"bulk\"} 1"));
    assert!(has_line(
        &m,
        "tierfs_evict_coverage_ratio_count{origin=\"written\",size=\"le4m\",rule=\"bulk\"} 1"
    ));
}

#[test]
fn reader_write_failure_fails_the_fetch_and_ensure_l1_fetches_again() {
    let e = env();
    let data = pattern(40 * CHUNK + 123);
    evicted(&e, &data);
    *lock(&e.l1.s.fail_write_at) = Some(7 * CHUNK as u64);
    let (started, resume) = e.l2.arm_gate(A);
    let tier = Arc::clone(&e.tier);
    let reader = std::thread::spawn(move || {
        let h = tier.open_ino(2, false).expect("open");
        read_range(&h, 7 * CHUNK + 5, 10)
    });
    started.recv().expect("reader copies chunk 7");
    // The sequential pass skips chunk 7 as in flight and copies the rest.
    let tier = Arc::clone(&e.tier);
    let fetcher = std::thread::spawn(move || tier.ensure_l1(A));
    wait_until("the fetch copied everything else", || {
        e.l2.read_bytes() >= (data.len() - CHUNK) as u64
    });
    // The reader's L1 write of chunk 7 fails: it is served from L2 and the
    // fetch is discarded, then ensure_l1 fetches again from scratch.
    resume.send(()).expect("resume");
    assert_eq!(
        reader.join().expect("join"),
        &data[7 * CHUNK + 5..7 * CHUNK + 15]
    );
    fetcher.join().expect("join").expect("ensure_l1 retried");
    assert_eq!(e.l1.get(A).as_deref(), Some(&data[..]));
    assert!(e.meta.state(A).in_l1);
    assert!(lock(&e.l1.s.tmp).is_empty());
    assert!(lock(&e.tier.busy).is_empty());
}

#[test]
fn reader_l2_failure_inside_the_pass_is_copied_again() {
    let e = env();
    let data = pattern(40 * CHUNK + 123);
    evicted(&e, &data);
    let (started, resume) = e.l2.arm_gate(A);
    let tier = Arc::clone(&e.tier);
    let reader = std::thread::spawn(move || {
        let h = tier.open_ino(2, false).expect("open");
        read_range(&h, 7 * CHUNK + 5, 10)
    });
    started.recv().expect("reader copies chunk 7");
    let tier = Arc::clone(&e.tier);
    let fetcher = std::thread::spawn(move || tier.ensure_l1(A));
    wait_until("the fetch copied everything else", || {
        e.l2.read_bytes() >= (data.len() - CHUNK) as u64
    });
    // The reader's L2 read of chunk 7 fails: it gives the chunk back (and
    // reads L2 directly), and the fetch itself must copy it before the
    // commit.
    *lock(&e.l2.s.fail_read_at) = Some(7 * CHUNK as u64);
    resume.send(()).expect("resume");
    assert_eq!(
        reader.join().expect("join"),
        &data[7 * CHUNK + 5..7 * CHUNK + 15]
    );
    fetcher.join().expect("join").expect("fetch");
    assert_eq!(e.l1.get(A).as_deref(), Some(&data[..]));
    assert!(e.meta.state(A).in_l1);
}

#[test]
fn panic_in_a_readers_copy_releases_its_chunks() {
    let e = env();
    let data = pattern(10 * CHUNK);
    evicted(&e, &data);
    let armed = Arc::new(AtomicBool::new(true));
    let a = Arc::clone(&armed);
    *lock(&e.l1.s.on_write) = Some(Box::new(move |id| {
        if id == A && a.swap(false, Ordering::SeqCst) {
            panic!("injected panic in a reader's copy");
        }
    }));
    let tier = Arc::clone(&e.tier);
    let reader = std::thread::spawn(move || {
        let h = tier.open_ino(2, false).expect("open");
        read_range(&h, 3 * CHUNK, 10)
    });
    assert!(reader.join().is_err(), "the reader panicked");
    assert!(!armed.load(Ordering::SeqCst));
    let tier = Arc::clone(&e.tier);
    let fetcher = std::thread::spawn(move || tier.ensure_l1(A));
    wait_until("the fetch completes", || fetcher.is_finished());
    fetcher.join().expect("join").expect("fetch");
    assert_eq!(e.l1.get(A).as_deref(), Some(&data[..]));
}

// ---------------------------------------------------------------------------
// Admission of whole-blob fetches on reads
// ---------------------------------------------------------------------------

const MIB: u64 = 1 << 20;
/// The admission tests move the episode clock forward
/// (`advance_episode_clock`) instead of sleeping, so the gap can be long
/// and no test depends on how fast the machine is.
const GAP: Duration = Duration::from_secs(60);

fn advance_episode_clock(tier: &Tier, d: Duration) {
    tier.clock_skew
        .fetch_add(d.as_nanos() as u64, Ordering::SeqCst);
}

fn pat(len: u64) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

/// Admission with a 60 s episode gap, a 10 min window, 300 kB per episode
/// and at most a quarter of L1 per fetch.
fn admit_cfg() -> TierConfig {
    let mut c = cfg();
    c.episode_gap = GAP;
    c.admit_window = Duration::from_secs(600);
    c.admit_bytes = 300_000;
    c.max_fetch_fraction = 0.25;
    c
}

/// A 1 MiB tiered blob `A` (inode 2) in L2 only.
fn admit_env(cfg: TierConfig, l1_total: u64) -> (Env, Arc<Metrics>, Vec<u8>) {
    let (e, m) = metrics_env_with(cfg, l1_total);
    let data = pat(MIB);
    e.l2.put(A, &data);
    e.meta.add_blob(A, MIB, false, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    (e, m, data)
}

/// The `tierfs_l2_errors_total` lines of `m` with a count above 0.
fn l2_error_lines(m: &Metrics) -> Vec<String> {
    let t = m.encode().expect("encode");
    t.lines()
        .filter(|l| l.starts_with("tierfs_l2_errors_total") && !l.ends_with(" 0"))
        .map(String::from)
        .collect()
}

#[test]
fn failed_upload_write_counts_as_write() {
    let (e, m) = metrics_env();
    e.l1.put(B, b"0123456789");
    e.meta.add_blob(B, 10, true, false, true, 0);
    e.meta.add_inode(3, B, Policy::Tiered);
    e.l2.s.fail_writes.store(true, Ordering::SeqCst);
    assert_eq!(e.tier.upload_pass().expect("upload pass"), 0);
    assert_eq!(
        l2_error_lines(&m),
        ["tierfs_l2_errors_total{op=\"write\",errno=\"EIO\"} 1"]
    );
    let lines = lock(&e.tier.l2_health.as_ref().unwrap().lines).clone();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(
        lines[0]
            .1
            .contains(&format!("L2 write of blob {B} at offset 0 failed")),
        "{lines:?}"
    );
}

#[test]
fn l2_failures_log_first_summary_and_recovery() {
    let (e, _m, data) = admit_env(admit_cfg(), 1 << 40);
    let health = Arc::clone(e.tier.l2_health.as_ref().unwrap());
    let skew = |s: u64| health.skew_secs.store(s, Ordering::SeqCst);
    let lines = || lock(&health.lines).clone();
    let h = e.tier.open_ino(2, false).expect("open");
    *lock(&e.l2.s.read_errno) = Some(libc::EHOSTDOWN);
    let mut buf = vec![0u8; 100];
    h.read_at(&mut buf, 4096).expect_err("L2 is down");
    h.read_at(&mut buf, 8192).expect_err("L2 is down");
    e.tier.refresh_l2_space();
    let l = lines();
    assert_eq!(l.len(), 1, "the second failure waits: {l:?}");
    assert_eq!(l[0].0, log::Level::Warn);
    assert!(
        l[0].1
            .contains(&format!("L2 read of blob {A} at offset 4096 failed")),
        "{l:?}"
    );
    assert!(l[0].1.contains("os error 112"), "{l:?}");
    // A minute later the next failure brings the summary.
    skew(61);
    h.read_at(&mut buf, 0).expect_err("L2 is down");
    let l = lines();
    assert_eq!(l.len(), 2, "{l:?}");
    assert_eq!(l[1].0, log::Level::Warn);
    assert!(
        l[1].1
            .starts_with("tier: L2 still failing, 2 more failures on 1 blob in the last 61s"),
        "{l:?}"
    );
    // L2 answers again; the recovery line comes a quiet minute later,
    // from the thread `tier-l2-space`.
    *lock(&e.l2.s.read_errno) = None;
    assert_eq!(read_off(&h, 4096, 100), &data[4096..4196]);
    skew(100);
    e.tier.refresh_l2_space();
    assert_eq!(lines().len(), 2);
    skew(121);
    e.tier.refresh_l2_space();
    let l = lines();
    assert_eq!(l.len(), 3, "{l:?}");
    assert_eq!(l[2].0, log::Level::Info);
    assert_eq!(
        l[2].1,
        "tier: L2 errors stopped after 3 failures on 1 blob within 61s"
    );
}

#[test]
fn failed_l2_read_counts_once_and_keeps_its_errno() {
    // The thresholds keep the read on L2: no fetch, no read cache.
    let (e, m, data) = admit_env(admit_cfg(), 1 << 40);
    let h = e.tier.open_ino(2, false).expect("open");
    *lock(&e.l2.s.read_errno) = Some(libc::EHOSTDOWN);
    let mut buf = vec![0u8; 100];
    let err = h.read_at(&mut buf, 4096).expect_err("L2 is down");
    assert_eq!(err.errno(), libc::EHOSTDOWN, "the reader gets the errno");
    assert_eq!(
        l2_error_lines(&m),
        ["tierfs_l2_errors_total{op=\"read\",errno=\"EHOSTDOWN\"} 1"]
    );
    *lock(&e.l2.s.read_errno) = None;
    assert_eq!(read_off(&h, 4096, 100), &data[4096..4196]);
    assert_eq!(
        l2_error_lines(&m),
        ["tierfs_l2_errors_total{op=\"read\",errno=\"EHOSTDOWN\"} 1"]
    );
}

#[test]
fn expected_l2_outcomes_do_not_count() {
    let (e, m) = metrics_env();
    // An L2 blob that is not there: the engine asks for it as a matter of
    // course (an empty blob has no L2 file).
    assert!(matches!(
        e.tier.l2.as_ref().unwrap().open(A, false),
        Err(Error::NotFound)
    ));
    e.tier
        .l2
        .as_ref()
        .unwrap()
        .delete(A)
        .expect("absent is fine");
    assert!(l2_error_lines(&m).is_empty());
}

fn read_off(h: &Handle, off: u64, len: usize) -> Vec<u8> {
    let mut buf = vec![0u8; len];
    let n = h.read_at(&mut buf, off).expect("read");
    buf.truncate(n);
    buf
}

fn admissions(m: &Metrics, reason: &str, n: u64) -> bool {
    has_line(
        m,
        &format!("tierfs_fetch_admissions_total{{reason=\"{reason}\",rule=\"default\"}} {n}"),
    )
}

/// Nothing of `id` is in L1 or on its way there.
fn not_fetched(e: &Env, id: BlobId) -> bool {
    e.tier.current_fetch(id).is_none()
        && !e.l1.has(id)
        && lock(&e.l1.s.tmp).is_empty()
        && !e.meta.state(id).in_l1
}

#[test]
fn admission_single_small_episode_reads_through() {
    let (e, m, data) = admit_env(admit_cfg(), 1 << 40);
    e.tier.start().expect("start");
    let h = e.tier.open_ino(2, false).expect("open");
    for i in 0..3u64 {
        let off = i * 4096;
        assert_eq!(read_off(&h, off, 4096), &data[off as usize..][..4096]);
    }
    std::thread::sleep(Duration::from_millis(50));
    assert!(not_fetched(&e, A), "no fetch for a small episode");
    assert!(lock(&e.tier.episodes).contains(A));
    assert!(has_line(
        &m,
        "tierfs_read_bytes_total{source=\"l2\",rule=\"default\"} 12288"
    ));
    for r in ["episodes", "bytes", "pinned", "denied_space", "denied_size"] {
        assert!(admissions(&m, r, 0), "{r}");
    }
    e.tier.shutdown();
}

#[test]
fn admission_reads_within_the_gap_are_one_episode() {
    let (e, m, data) = admit_env(admit_cfg(), 1 << 40);
    let h = e.tier.open_ino(2, false).expect("open");
    // Reads for longer than the gap, but never a gap apart.
    for i in 0..10u64 {
        let off = i * 4096;
        assert_eq!(read_off(&h, off, 4096), &data[off as usize..][..4096]);
        advance_episode_clock(&e.tier, GAP / 8);
    }
    assert!(not_fetched(&e, A));
    assert!(admissions(&m, "episodes", 0));
}

#[test]
fn admission_second_episode_within_the_window_fetches() {
    let (e, m, data) = admit_env(admit_cfg(), 1 << 40);
    e.tier.start().expect("start");
    let h = e.tier.open_ino(2, false).expect("open");
    assert_eq!(read_off(&h, 0, 4096), &data[..4096]);
    assert!(not_fetched(&e, A));
    advance_episode_clock(&e.tier, GAP + GAP / 2);
    // Opens and closes are no boundary; a second handle continues.
    let h2 = e.tier.open_ino(2, false).expect("open");
    assert_eq!(read_off(&h2, 8192, 4096), &data[8192..][..4096]);
    wait_until("fetch into L1", || e.meta.state(A).in_l1);
    assert_eq!(e.l1.get(A).as_deref(), Some(&data[..]));
    assert!(admissions(&m, "episodes", 1));
    assert!(
        !lock(&e.tier.episodes).contains(A),
        "admitted blobs are forgotten"
    );
    // Both handles go on from L1.
    let l2_reads = e.l2.reads();
    assert_eq!(read_off(&h, 100_000, 10), &data[100_000..][..10]);
    assert_eq!(read_off(&h2, 200_000, 10), &data[200_000..][..10]);
    assert_eq!(e.l2.reads(), l2_reads);
    e.tier.shutdown();
}

#[test]
fn admission_long_episode_over_the_byte_limit_fetches() {
    let (e, m, data) = admit_env(admit_cfg(), 1 << 40);
    e.tier.start().expect("start");
    let h = e.tier.open_ino(2, false).expect("open");
    let chunk = 128 << 10;
    // 256 KiB are not more than 300 kB.
    for i in 0..2u64 {
        let off = i * chunk;
        assert_eq!(
            read_off(&h, off, chunk as usize),
            &data[off as usize..][..chunk as usize]
        );
    }
    assert!(not_fetched(&e, A));
    // 384 KiB are: this read already goes through the fetch.
    assert_eq!(
        read_off(&h, 2 * chunk, chunk as usize),
        &data[2 * chunk as usize..][..chunk as usize]
    );
    assert!(admissions(&m, "bytes", 1));
    wait_until("fetch into L1", || e.meta.state(A).in_l1);
    assert_eq!(e.l1.get(A).as_deref(), Some(&data[..]));
    e.tier.shutdown();
}

#[test]
fn admission_denied_by_size_fraction() {
    // A quarter of 2 MiB is less than the 1 MiB blob.
    let (e, m, data) = admit_env(admit_cfg(), 2 * MIB);
    let h = e.tier.open_ino(2, false).expect("open");
    assert_eq!(read_off(&h, 0, 400_000), &data[..400_000]);
    assert!(admissions(&m, "denied_size", 1));
    assert!(not_fetched(&e, A));
    // A denial is not checked again within the gap.
    assert_eq!(read_off(&h, 400_000, 400_000), &data[400_000..800_000]);
    assert!(admissions(&m, "denied_size", 1));
    // After the gap the blob is asked about again (and denied again).
    advance_episode_clock(&e.tier, GAP + GAP / 2);
    assert_eq!(read_off(&h, 0, 10), &data[..10]);
    assert!(admissions(&m, "denied_size", 2));
    assert!(not_fetched(&e, A));
    assert!(has_line(
        &m,
        "tierfs_read_bytes_total{source=\"l2\",rule=\"default\"} 800010"
    ));
}

#[test]
fn admission_denied_by_space() {
    let mut c = admit_cfg();
    c.max_fetch_fraction = 1.0;
    // 4 MiB free, but a 1 MiB fetch would leave 3 MiB < min_free.
    c.min_free = 3 * MIB + MIB / 2;
    c.target_free = c.min_free;
    let (e, m, data) = admit_env(c, 4 * MIB);
    let h = e.tier.open_ino(2, false).expect("open");
    assert_eq!(read_off(&h, 0, 400_000), &data[..400_000]);
    assert!(admissions(&m, "denied_space", 1));
    assert!(not_fetched(&e, A));
}

#[test]
fn admission_evicts_to_make_room() {
    let mut c = admit_cfg();
    c.max_fetch_fraction = 1.0;
    c.min_free = 2 * MIB + MIB / 2;
    c.target_free = c.min_free;
    let (e, m, data) = admit_env(c, 4 * MIB);
    // A clean 1 MiB blob in L1: 3 MiB free, a fetch of A would leave 2.
    e.l1.put(B, &pat(MIB));
    e.l2.put(B, &pat(MIB));
    e.meta.add_blob(B, MIB, true, true, false, 0);
    e.meta.add_inode(3, B, Policy::Tiered);
    e.tier.start().expect("start");
    let h = e.tier.open_ino(2, false).expect("open");
    assert_eq!(read_off(&h, 0, 400_000), &data[..400_000]);
    assert!(admissions(&m, "bytes", 1));
    assert!(!e.l1.has(B), "B evicted for A");
    wait_until("fetch into L1", || e.meta.state(A).in_l1);
    assert_eq!(e.l1.get(A).as_deref(), Some(&data[..]));
    e.tier.shutdown();
}

#[test]
fn admission_counts_the_bytes_running_fetches_still_copy() {
    let mut c = cfg();
    c.max_fetch_fraction = 1.0;
    let (e, m) = metrics_env_with(c, 3 * MIB);
    let (a, b) = (pat(2 * MIB), pat(2 * MIB));
    e.l2.put(A, &a);
    e.meta.add_blob(A, 2 * MIB, false, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    e.l2.put(B, &b);
    e.meta.add_blob(B, 2 * MIB, false, true, false, 0);
    e.meta.add_inode(3, B, Policy::Tiered);
    // No workers: the fetch of A stays where its reader leaves it.
    let (started, resume) = e.l2.arm_gate(A);
    let ha = e.tier.open_ino(2, false).expect("open");
    let t = std::thread::spawn(move || read_off(&ha, 0, 4096));
    started.recv().expect("A's reader in L2");
    assert!(e.tier.current_fetch(A).is_some());
    assert_eq!(e.tier.fetch_outstanding(), 2 * MIB);
    // 3 MiB free, but A still copies 2 MiB: B does not fit.
    let hb = e.tier.open_ino(3, false).expect("open");
    assert_eq!(read_off(&hb, 0, 4096), &b[..4096]);
    assert!(admissions(&m, "denied_space", 1));
    assert!(e.tier.current_fetch(B).is_none());
    resume.send(()).expect("resume");
    assert_eq!(t.join().expect("join"), &a[..4096]);
    e.tier.ensure_l1(A).expect("finish A");
    assert_eq!(e.l1.get(A).as_deref(), Some(&a[..]));
    assert_eq!(e.tier.fetch_outstanding(), 0);
}

#[test]
fn admission_admits_pinned_blobs_on_the_first_read() {
    let mut c = admit_cfg();
    c.admit_bytes = u64::MAX;
    let (e, m, data) = admit_env(c, 1 << 40);
    e.meta.add_inode(3, A, Policy::Pinned);
    e.tier.start().expect("start");
    let h = e.tier.open_ino(2, false).expect("open");
    assert_eq!(read_off(&h, 0, 10), &data[..10]);
    assert!(admissions(&m, "pinned", 1));
    wait_until("fetch into L1", || e.meta.state(A).in_l1);
    e.tier.shutdown();
}

#[test]
fn l1_reads_do_not_touch_the_episodes() {
    let (e, _m, data) = admit_env(admit_cfg(), 1 << 40);
    e.l1.put(A, &data);
    e.meta
        .update_layers(
            A,
            LayerUpdate {
                in_l1: Some(true),
                ..Default::default()
            },
        )
        .expect("flags");
    let h = e.tier.open_ino(2, false).expect("open");
    for i in 0..20u64 {
        assert_eq!(
            read_off(&h, i * 1000, 1000),
            &data[(i * 1000) as usize..][..1000]
        );
    }
    assert_eq!(e.l2.reads(), 0);
    assert_eq!(lock(&e.tier.episodes).len(), 0);
}

#[test]
fn ensure_l1_fails_with_no_space_for_a_blob_larger_than_l1() {
    let (e, _m, _data) = admit_env(cfg(), MIB / 2);
    assert!(matches!(e.tier.ensure_l1(A), Err(Error::NoSpace)));
    // The open for writing fetches nothing; the first write needs the
    // blob in L1 and fails.
    let w = e.tier.open_ino(2, true).expect("open for writing");
    assert!(matches!(w.write_at(b"x", 0), Err(Error::NoSpace)));
    assert!(matches!(w.set_len(1), Err(Error::NoSpace)));
    drop(w);
    assert!(not_fetched(&e, A));
    assert!(lock(&e.tier.busy).is_empty());
    // Reads still work, from L2 (the fetch is denied).
    let h = e.tier.open_ino(2, false).expect("open");
    assert_eq!(read_off(&h, 0, 10), &pat(10)[..]);
    assert!(not_fetched(&e, A));
}

#[test]
fn evicted_open_blob_reads_from_l2_and_is_admitted_again() {
    let (e, m, data) = admit_env(admit_cfg(), 1 << 40);
    e.l1.put(A, &data);
    e.meta
        .update_layers(
            A,
            LayerUpdate {
                in_l1: Some(true),
                ..Default::default()
            },
        )
        .expect("flags");
    m.l1_restored(A, MIB, RuleLabel::DEFAULT);
    e.tier.start().expect("start");
    let h = e.tier.open_ino(2, false).expect("open");
    assert_eq!(read_off(&h, 0, 4096), &data[..4096]);
    assert_eq!(e.l2.reads(), 0);

    // A reader thread keeps reading while the blob is evicted.
    let stop = Arc::new(AtomicBool::new(false));
    let h = Arc::new(h);
    let reader = {
        let (h, stop, data) = (Arc::clone(&h), Arc::clone(&stop), data.clone());
        std::thread::spawn(move || {
            let mut n = 0u64;
            while !stop.load(Ordering::SeqCst) {
                let off = (n * 4096) % (MIB - 4096);
                assert_eq!(read_off(&h, off, 4096), &data[off as usize..][..4096]);
                n += 1;
                // Slow enough to stay below the byte limit.
                std::thread::sleep(Duration::from_millis(2));
            }
            n
        })
    };
    std::thread::sleep(Duration::from_millis(20));
    let claim = e.tier.try_claim(A).expect("claim");
    assert!(e.tier.evict_one(&claim).expect("evict"));
    drop(claim);
    assert!(!e.l1.has(A), "L1 file deleted at once");
    assert!(has_line(
        &m,
        "tierfs_evict_open_blobs_total{rule=\"default\"} 1"
    ));
    // Reads within the gap stay one small episode: no fetch yet.
    std::thread::sleep(Duration::from_millis(30));
    stop.store(true, Ordering::SeqCst);
    assert!(reader.join().expect("reader") > 0);
    assert_eq!(lock(&h.state.st).layer, Layer::L2);
    assert!(e.l2.reads() > 0);
    assert!(e.tier.current_fetch(A).is_none() && !e.meta.state(A).in_l1);

    // A second episode admits the blob again; the handle follows it to L1.
    advance_episode_clock(&e.tier, GAP + GAP / 2);
    assert_eq!(read_off(&h, 4096, 4096), &data[4096..8192]);
    assert!(admissions(&m, "episodes", 1));
    wait_until("fetch into L1", || e.meta.state(A).in_l1);
    let l2_reads = e.l2.reads();
    assert_eq!(read_off(&h, 500_000, 4096), &data[500_000..504_096]);
    assert_eq!(e.l2.reads(), l2_reads, "served from L1 again");
    assert_eq!(lock(&h.state.st).layer, Layer::L1);
    e.tier.shutdown();
}

#[test]
fn many_open_readers_do_not_fill_l1() {
    // 40 blobs of 256 KiB in L2, all opened and read in two episodes, with
    // an L1 of 4 MiB: before admission control every read fetched its
    // blob and nothing could be evicted while it was open.
    let mut c = admit_cfg();
    c.min_free = MIB;
    c.target_free = 2 * MIB;
    c.evict_interval = Duration::from_millis(10);
    let size = 256 << 10;
    let l1_total = 4 * MIB;
    let (e, m) = metrics_env_with(c, l1_total);
    let mut handles = Vec::new();
    for i in 0..40u64 {
        let id = BlobId(0x1000 + u128::from(i));
        e.l2.put(id, &pat(size));
        e.meta.add_blob(id, size, false, true, false, 0);
        e.meta.add_inode(100 + i, id, Policy::Tiered);
        handles.push(e.tier.open_ino(100 + i, false).expect("open"));
    }
    e.tier.start().expect("start");
    // Committed and temporary blobs.
    let used = |e: &Env| l1_total - e.l1.space().expect("space").free;
    let mut peak = 0;
    for round in 0..3 {
        for h in &handles {
            assert_eq!(read_off(h, 0, 8192), &pat(8192)[..]);
            peak = peak.max(used(&e));
        }
        if round < 2 {
            advance_episode_clock(&e.tier, GAP + GAP / 2);
        }
    }
    wait_until("fetches settle", || {
        lock(&e.tier.busy).values().all(|b| b.fetch.is_none())
    });
    peak = peak.max(used(&e));
    // At most min_free short of full, plus one fetch chunk of slack for
    // a fetch that a reader fills while the check runs.
    assert!(
        peak <= l1_total - MIB + FETCH_CHUNK,
        "L1 used {peak} of {l1_total}"
    );
    assert!(!admissions(&m, "episodes", 0), "some blobs were admitted");
    e.tier.shutdown();
}

// ---------------------------------------------------------------------------
// Guards of the eviction of open blobs
// ---------------------------------------------------------------------------

#[test]
fn reader_sharing_a_writers_state_waits_out_the_eviction_window() {
    let e = evict_env();
    // A reader of inode 2 with the L1 file open, before the eviction.
    let r = Arc::new(e.tier.open_ino(2, false).expect("open reader"));
    assert_eq!(read_all(&r, 16), b"cached");
    let writer = Arc::new(Mutex::new(None));
    let read = Arc::new(Mutex::new(None));
    let (wslot, rslot, r2) = (Arc::clone(&writer), Arc::clone(&read), Arc::clone(&r));
    set_layers_hook(&e, move |tier, _, u, phase| {
        if phase == Phase::Before && u == L1_OFF {
            // After the evictor's first checks: a writer opens the same
            // inode (sharing the reader's state), sees in_l1 = true and
            // writes into the L1 copy.
            let w = tier.open_ino(2, true).expect("open writer");
            w.write_at(b"NEW", 0).expect("write");
            *lock(&wslot) = Some(w);
        }
        if phase == Phase::Before && u == L1_BACK {
            // Inside the window, before the undo: the reader reads on
            // another thread (this one is the evictor's).
            let r = Arc::clone(&r2);
            *lock(&rslot) = Some(std::thread::spawn(move || read_all(&r, 16)));
            std::thread::sleep(Duration::from_millis(100));
        }
        Ok(())
    });
    assert_eq!(e.tier.evict_pass().expect("evict"), 0);
    let t = lock(&read).take().expect("reader thread");
    assert_eq!(t.join().expect("join"), b"NEWhed", "no stale L2 bytes");
    assert!(e.meta.state(A).in_l1);
    assert_eq!(e.l1.get(A).as_deref(), Some(&b"NEWhed"[..]));
    drop(lock(&writer).take());
}

#[test]
fn eviction_undoes_after_a_write_that_ended_before_the_flip() {
    let e = evict_env();
    set_layers_hook(&e, move |tier, _, u, phase| {
        if phase == Phase::Before && u == L1_OFF {
            // Opens, writes and closes between the evictor's first read of
            // the blob and its flip: no writer is open at the re-check.
            let w = tier.open_ino(2, true).expect("open writer");
            w.write_at(b"C", 0).expect("write");
            drop(w);
        }
        Ok(())
    });
    assert_eq!(e.tier.evict_pass().expect("evict"), 0);
    let st = e.meta.state(A);
    assert!(st.in_l1 && st.dirty, "dirty blob kept in L1");
    assert_eq!(e.l1.get(A).as_deref(), Some(&b"Cached"[..]), "write kept");
}

#[test]
fn a_state_takes_its_eviction_watch_before_the_layer_check() {
    let e = env();
    e.l1.put(A, b"version one");
    e.l2.put(A, b"version one");
    e.meta.add_blob(A, 11, true, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    let r = e.tier.open(A, false).expect("open");
    lock(&r.state.st).drop_l1_file();
    // An eviction (flip and bump, delete later) right after the reader's
    // layer check saw in_l1 = true.
    let tier = Arc::downgrade(&e.tier);
    *lock(&e.meta.after_blob) = Some((
        A,
        Box::new(move || {
            let tier = tier.upgrade().expect("tier");
            tier.apply_layers(A, L1_OFF).expect("flip");
            tier.bump_evicted(A);
        }),
    ));
    // Opens the L1 file, which still exists.
    assert_eq!(read_all(&r, 64), b"version one");
    lock(&e.l1.s.committed).remove(&A);
    // A writer fetches the blob back and changes it.
    let w = e.tier.open_ino(2, true).expect("open writer");
    w.write_at(b"VERSION", 0).expect("write");
    // The reader noticed the eviction and does not keep the old file.
    assert_eq!(read_all(&r, 64), b"VERSION one");
}

#[test]
fn an_evicted_empty_blob_is_not_created_again() {
    let e = env();
    e.l1.put(A, b"");
    e.l2.put(A, b"");
    e.meta.add_blob(A, 0, true, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    let r = e.tier.open(A, false).expect("open");
    lock(&r.state.st).drop_l1_file();
    // The empty blob is evicted right after the reader's layer check.
    let (tier, l1) = (Arc::downgrade(&e.tier), Arc::clone(&e.l1));
    *lock(&e.meta.after_blob) = Some((
        A,
        Box::new(move || {
            let tier = tier.upgrade().expect("tier");
            tier.apply_layers(A, L1_OFF).expect("flip");
            l1.delete(A).expect("delete");
        }),
    ));
    assert_eq!(read_all(&r, 64), b"");
    assert!(!e.l1.has(A), "no empty L1 blob behind the metadata's back");
    assert_eq!(lock(&r.state.st).layer, Layer::L2);
}

#[test]
fn reserve_counts_the_bytes_running_fetches_still_copy() {
    let mut c = cfg();
    c.max_fetch_fraction = 1.0;
    let e = env_with(c, true, 3 * MIB);
    let a = pat(2 * MIB);
    e.l2.put(A, &a);
    e.meta.add_blob(A, 2 * MIB, false, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    e.l1.put(B, b"");
    e.meta.add_blob(B, 0, true, false, true, 0);
    e.meta.add_inode(3, B, Policy::Pinned);
    let (started, resume) = e.l2.arm_gate(A);
    let ha = e.tier.open_ino(2, false).expect("open");
    let t = std::thread::spawn(move || read_off(&ha, 0, 4096));
    started.recv().expect("A's reader in L2");
    assert_eq!(e.tier.fetch_outstanding(), 2 * MIB);
    // 3 MiB free, 2 MiB of it promised to the fetch of A.
    assert!(matches!(e.tier.reserve(B, 2 * MIB), Err(Error::NoSpace)));
    assert!(e.tier.reserve(B, MIB / 2).is_ok());
    resume.send(()).expect("resume");
    assert_eq!(t.join().expect("join"), &a[..4096]);
}

#[test]
fn copy_on_write_checks_the_space() {
    let e = env_with(cfg(), true, MIB);
    let data = pat(MIB / 2 + 1);
    e.l1.put(A, &data);
    e.meta.add_blob(A, data.len() as u64, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Pinned);
    e.meta.add_inode(3, A, Policy::Pinned);
    let w = e.tier.open_ino(2, true).expect("open");
    assert!(matches!(w.write_at(b"x", 0), Err(Error::NoSpace)));
    assert_eq!(
        e.l1.get(A).as_deref(),
        Some(&data[..]),
        "shared blob untouched"
    );
    assert_eq!(lock(&e.l1.s.committed).len(), 1, "no copy left behind");
}

#[test]
fn a_committed_fetch_clears_the_episodes() {
    let (e, _m, _data) = admit_env(admit_cfg(), 1 << 40);
    let h = e.tier.open_ino(2, false).expect("open");
    read_off(&h, 0, 10);
    assert!(lock(&e.tier.episodes).contains(A));
    e.tier.ensure_l1(A).expect("fetch");
    assert!(!lock(&e.tier.episodes).contains(A));
}

#[test]
fn reader_waits_out_an_eviction_undone_for_a_closed_writer() {
    let e = evict_env();
    let r = Arc::new(e.tier.open_ino(2, false).expect("open reader"));
    assert_eq!(read_all(&r, 16), b"cached");
    let read = Arc::new(Mutex::new(None));
    let (rslot, r2) = (Arc::clone(&read), Arc::clone(&r));
    set_layers_hook(&e, move |tier, _, u, phase| {
        if phase == Phase::Before && u == L1_OFF {
            // Opens, writes and closes before the flip: no writer is open
            // when the reader comes, but the eviction will be undone.
            let w = tier.open_ino(2, true).expect("open writer");
            w.write_at(b"NEW", 0).expect("write");
            drop(w);
        }
        if phase == Phase::Before && u == L1_BACK {
            let r = Arc::clone(&r2);
            *lock(&rslot) = Some(std::thread::spawn(move || read_all(&r, 16)));
            std::thread::sleep(Duration::from_millis(100));
        }
        Ok(())
    });
    assert_eq!(e.tier.evict_pass().expect("evict"), 0);
    let t = lock(&read).take().expect("reader thread");
    assert_eq!(t.join().expect("join"), b"NEWhed", "no stale L2 bytes");
}

#[test]
fn reader_on_l2_with_a_stale_generation_waits_out_the_eviction() {
    let e = env();
    e.l1.put(A, b"cached");
    e.l2.put(A, b"cached");
    e.meta.add_blob(A, 6, true, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    // A reader by blob id (its own state) moves to L2 by an eviction.
    let r = Arc::new(e.tier.open(A, false).expect("open reader"));
    assert_eq!(read_all(&r, 16), b"cached");
    let claim = e.tier.try_claim(A).expect("claim");
    assert!(e.tier.evict_one(&claim).expect("evict"));
    drop(claim);
    assert_eq!(read_all(&r, 16), b"cached");
    assert_eq!(lock(&r.state.st).layer, Layer::L2);
    // The blob comes back to L1; the reader has not looked since.
    e.tier.ensure_l1(A).expect("refetch");
    let writer = Arc::new(Mutex::new(None));
    let read = Arc::new(Mutex::new(None));
    let (wslot, rslot, r2) = (Arc::clone(&writer), Arc::clone(&read), Arc::clone(&r));
    set_layers_hook(&e, move |tier, _, u, phase| {
        if phase == Phase::Before && u == L1_OFF {
            let w = tier.open_ino(2, true).expect("open writer");
            w.write_at(b"NEW", 0).expect("write");
            *lock(&wslot) = Some(w);
        }
        if phase == Phase::Before && u == L1_BACK {
            let r = Arc::clone(&r2);
            *lock(&rslot) = Some(std::thread::spawn(move || read_all(&r, 16)));
            std::thread::sleep(Duration::from_millis(100));
        }
        Ok(())
    });
    let claim = e.tier.try_claim(A).expect("claim");
    assert!(!e.tier.evict_one(&claim).expect("evict"), "undone");
    drop(claim);
    let t = lock(&read).take().expect("reader thread");
    assert_eq!(t.join().expect("join"), b"NEWhed", "no stale L2 bytes");
    drop(lock(&writer).take());
}

#[test]
fn copy_on_write_in_flight_counts_against_a_fetch_admission() {
    // 8 MiB shared blob in L1 and 10 MiB free, min_free 1 MiB: a copy on
    // write of it and a fetch of another 8 MiB blob cannot both fit.
    let mut c = cfg();
    c.max_fetch_fraction = 1.0;
    c.min_free = MIB;
    c.target_free = MIB;
    let (e, m) = metrics_env_with(c, 18 * MIB);
    let a = pat(8 * MIB);
    e.l1.put(A, &a);
    e.meta.add_blob(A, 8 * MIB, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Pinned);
    e.meta.add_inode(3, A, Policy::Pinned);
    let b = pat(8 * MIB);
    e.l2.put(B, &b);
    e.meta.add_blob(B, 8 * MIB, false, true, false, 0);
    e.meta.add_inode(4, B, Policy::Tiered);
    let hb = e.tier.open_ino(4, false).expect("open B");
    // The copy on write stops in its first read of A.
    let (started, resume) = e.l1.arm_gate(A);
    let tier = Arc::clone(&e.tier);
    let t = std::thread::spawn(move || {
        let w = tier.open_ino(2, true).expect("open A");
        w.write_at(b"x", 0)
    });
    started.recv().expect("copy on write running");
    assert_eq!(e.tier.cow_inflight.load(Ordering::SeqCst), 8 * MIB);
    assert_eq!(read_off(&hb, 0, 4096), &b[..4096]);
    assert!(admissions(&m, "denied_space", 1));
    assert!(e.tier.current_fetch(B).is_none());
    resume.send(()).expect("resume");
    t.join().expect("join").expect("write");
    assert_eq!(e.tier.cow_inflight.load(Ordering::SeqCst), 0);
    assert_ne!(e.meta.blob_of(2).expect("blob"), A, "copied");
}

#[test]
fn copy_on_write_in_flight_is_taken_back_on_failure() {
    let e = env();
    e.l1.put(A, b"shared");
    e.meta.add_blob(A, 6, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    e.meta.add_inode(3, A, Policy::Tiered);
    e.meta.fail_replace.store(true, Ordering::SeqCst);
    let w = e.tier.open_ino(2, true).expect("open");
    assert!(w.write_at(b"S", 0).is_err());
    assert_eq!(e.tier.cow_inflight.load(Ordering::SeqCst), 0);
}

#[test]
fn admission_holds_back_after_a_busy_claim() {
    let (e, m, data) = admit_env(admit_cfg(), 1 << 40);
    let h = e.tier.open_ino(2, false).expect("open");
    // Another job (say a delete in its first steps) holds the claim when
    // the read admits the blob.
    let claim = e.tier.try_claim(A).expect("claim");
    assert_eq!(read_off(&h, 0, 400_000), &data[..400_000]);
    drop(claim);
    assert!(admissions(&m, "bytes", 0));
    // Held back for one gap: the next reads do not try again.
    assert_eq!(read_off(&h, 0, 400_000), &data[..400_000]);
    assert!(not_fetched(&e, A));
    // A second episode admits it now.
    advance_episode_clock(&e.tier, GAP + GAP / 2);
    assert_eq!(read_off(&h, 0, 400_000), &data[..400_000]);
    assert!(admissions(&m, "episodes", 1));
    assert!(e.tier.current_fetch(A).is_some() || e.meta.state(A).in_l1);
}

#[test]
fn admission_holds_back_after_a_failed_space_check() {
    let (e, m, data) = admit_env(admit_cfg(), 1 << 40);
    let h = e.tier.open_ino(2, false).expect("open");
    e.l1.s.fail_space.store(true, Ordering::SeqCst);
    assert_eq!(read_off(&h, 0, 400_000), &data[..400_000]);
    e.l1.s.fail_space.store(false, Ordering::SeqCst);
    assert!(not_fetched(&e, A));
    for r in ["bytes", "denied_space", "denied_size"] {
        assert!(admissions(&m, r, 0), "{r}");
    }
    assert_eq!(read_off(&h, 0, 400_000), &data[..400_000]);
    assert!(not_fetched(&e, A), "held back");
    // A second episode admits it now.
    advance_episode_clock(&e.tier, GAP + GAP / 2);
    assert_eq!(read_off(&h, 0, 400_000), &data[..400_000]);
    assert!(admissions(&m, "episodes", 1));
}

#[test]
fn reader_on_l2_reopens_after_the_blob_was_rewritten_and_uploaded() {
    let e = env_with(admit_cfg(), true, 1 << 40);
    e.l1.put(A, b"cached");
    e.l2.put(A, b"cached");
    e.meta.add_blob(A, 6, true, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    let evict = |e: &Env| {
        let claim = e.tier.try_claim(A).expect("claim");
        assert!(e.tier.evict_one(&claim).expect("evict"));
    };
    // A reader by blob id moves to L2 with the old L2 object open.
    let r = e.tier.open(A, false).expect("open");
    assert_eq!(read_all(&r, 16), b"cached");
    evict(&e);
    assert_eq!(read_all(&r, 16), b"cached");
    assert_eq!(lock(&r.state.st).layer, Layer::L2);
    // Fetched back by a writer, changed, uploaded (a new L2 object) and
    // evicted again.
    let w = e.tier.open_ino(2, true).expect("open writer");
    w.write_at(b"NEW", 0).expect("write");
    drop(w);
    assert_eq!(e.tier.upload_pass().expect("upload"), 1);
    evict(&e);
    let fresh = e.tier.open(A, false).expect("open");
    assert_eq!(read_all(&fresh, 16), b"NEWhed");
    assert_eq!(read_all(&r, 16), b"NEWhed", "no pre-upload bytes");
}

#[test]
fn reader_in_the_window_of_an_undone_eviction_moves_to_l1() {
    let e = evict_env();
    let reader = Arc::new(Mutex::new(None));
    let (rslot, meta) = (Arc::clone(&reader), Arc::clone(&e.meta));
    set_layers_hook(&e, move |tier, _, u, phase| {
        if phase == Phase::Before && u == L1_OFF {
            // Written and closed before the flip: the eviction is undone.
            let w = tier.open_ino(2, true).expect("open writer");
            w.write_at(b"NEW", 0).expect("write");
            drop(w);
        }
        if phase == Phase::After && u == L1_OFF {
            // A new reader reads in_l1 = false and stays in `blob()` until
            // the eviction (and its undo) released the claim.
            let weak = Arc::downgrade(tier);
            *lock(&meta.after_blob_on) = Some((
                A,
                "late-reader".into(),
                Box::new(move || {
                    let tier = weak.upgrade().expect("tier");
                    wait_until("eviction ends", || !tier.non_fetch_claim_held(A));
                }),
            ));
            let t = Arc::clone(tier);
            let j = std::thread::Builder::new()
                .name("late-reader".into())
                .spawn(move || {
                    let r = t.open(A, false).expect("open");
                    read_all(&r, 16)
                })
                .expect("spawn");
            *lock(&rslot) = Some(j);
            wait_until("reader in blob()", || lock(&meta.after_blob_on).is_none());
        }
        Ok(())
    });
    assert_eq!(e.tier.evict_pass().expect("evict"), 0);
    let j = lock(&reader).take().expect("reader");
    assert_eq!(j.join().expect("join"), b"NEWhed", "reader moved to L1");
}

#[test]
fn concurrent_admissions_cannot_share_free_bytes() {
    let mut c = cfg();
    c.max_fetch_fraction = 1.0;
    let (e, m) = metrics_env_with(c, 3 * MIB);
    for (id, ino) in [(A, 2), (B, 3)] {
        e.l2.put(id, &pat(2 * MIB));
        e.meta.add_blob(id, 2 * MIB, false, true, false, 0);
        e.meta.add_inode(ino, id, Policy::Tiered);
    }
    let ha = e.tier.open_ino(2, false).expect("open A");
    let hb = e.tier.open_ino(3, false).expect("open B");
    // A's admission stops in its second look at the space: the one in
    // `fits`, after it counted the running fetches (the first is the size
    // check). Every other call passes.
    let (in_tx, in_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel::<()>();
    let (in_tx, resume_rx) = (Mutex::new(in_tx), Mutex::new(resume_rx));
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_seen = Arc::clone(&calls);
    *lock(&e.l1.s.on_space) = Some(Arc::new(move || {
        if calls.fetch_add(1, Ordering::SeqCst) == 1 {
            lock(&in_tx).send(()).ok();
            lock(&resume_rx).recv().ok();
        }
    }));
    let ta = std::thread::spawn(move || read_off(&ha, 0, 4096));
    in_rx.recv().expect("A in its space check");
    // B's admission runs meanwhile, or waits for A's with `reserving`.
    // Either way it gets that far before A goes on.
    let tb = std::thread::spawn(move || read_off(&hb, 0, 4096));
    wait_until("B waits for reserving or checks the space", || {
        e.tier.reserving_waiters.load(Ordering::SeqCst) > 0 || calls_seen.load(Ordering::SeqCst) > 2
    });
    resume_tx.send(()).expect("resume");
    assert_eq!(ta.join().expect("A"), &pat(4096)[..]);
    assert_eq!(tb.join().expect("B"), &pat(4096)[..]);
    // 3 MiB fit one 2 MiB fetch, not two.
    assert!(admissions(&m, "bytes", 1), "one admitted");
    assert!(admissions(&m, "denied_space", 1), "one denied");
}

/// A by-id reader moved to L2 by an eviction of `A` (in L1 and L2 as
/// "cached", inode 2).
fn by_id_reader_on_l2(e: &Env) -> Handle {
    e.l1.put(A, b"cached");
    e.l2.put(A, b"cached");
    e.meta.add_blob(A, 6, true, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    let r = e.tier.open(A, false).expect("open");
    assert_eq!(read_all(&r, 16), b"cached");
    evict_now(e);
    assert_eq!(read_all(&r, 16), b"cached");
    assert_eq!(lock(&r.state.st).layer, Layer::L2);
    r
}

fn evict_now(e: &Env) {
    let claim = e.tier.try_claim(A).expect("claim");
    assert!(e.tier.evict_one(&claim).expect("evict"));
}

/// Writes "NEW" through inode 2, uploads and evicts `A` again.
fn rewrite_upload_evict(e: &Env) {
    let w = e.tier.open_ino(2, true).expect("open writer");
    w.write_at(b"NEW", 0).expect("write");
    drop(w);
    assert_eq!(e.tier.upload_pass().expect("upload"), 1);
    evict_now(e);
}

#[test]
fn failed_l1_open_does_not_consume_the_generation() {
    let e = env_with(admit_cfg(), true, 1 << 40);
    let r = by_id_reader_on_l2(&e);
    e.tier.ensure_l1(A).expect("fetch back");
    // The reader's switch to L1 fails once.
    let saved = lock(&e.l1.s.committed).remove(&A).expect("L1 copy");
    assert_eq!(read_all(&r, 16), b"cached");
    assert_eq!(lock(&r.state.st).layer, Layer::L2);
    lock(&e.l1.s.committed).insert(A, saved);
    // No fetch from here on, so no new generation.
    rewrite_upload_evict(&e);
    assert_eq!(read_all(&r, 16), b"NEWhed", "no pre-upload bytes");
}

#[test]
fn failed_l2_reopen_fails_the_read_instead_of_serving_old_bytes() {
    let e = env_with(admit_cfg(), true, 1 << 40);
    let r = by_id_reader_on_l2(&e);
    e.tier.ensure_l1(A).expect("fetch back");
    rewrite_upload_evict(&e);
    let saved = lock(&e.l2.s.committed).remove(&A).expect("L2 copy");
    let mut buf = [0u8; 16];
    assert!(r.read_at(&mut buf, 0).is_err(), "no stale bytes");
    lock(&e.l2.s.committed).insert(A, saved);
    assert_eq!(read_all(&r, 16), b"NEWhed");
}

mod chunks;
mod noop;
mod readcache;
mod slots;
mod sync;
mod trace;

#[test]
fn an_eviction_with_open_readers_does_not_wait_for_the_table_of_states() {
    let e = evict_env();
    let r = e.tier.open_ino(2, false).expect("open");
    assert_eq!(read_all(&r, 16), b"cached");
    // A share holds the table while it waits for a state lock, whose
    // holder may wait for the eviction's claim.
    let files = lock(&e.tier.files);
    let (tx, done) = mpsc::channel();
    let evictor = {
        let tier = Arc::clone(&e.tier);
        std::thread::spawn(move || {
            let r = tier.evict_pass();
            tx.send(()).ok();
            r
        })
    };
    let quick = done.recv_timeout(Duration::from_secs(2)).is_ok();
    drop(files);
    assert_eq!(evictor.join().unwrap().expect("evict"), 1);
    assert!(quick, "the eviction waited for the table of states");
    // The state notices the eviction at its next read.
    assert_eq!(read_all(&r, 16), b"cached");
    assert_eq!(lock(&r.state.st).layer, Layer::L2);
}
