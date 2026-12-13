use super::*;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::HashMap;
use std::sync::mpsc;
use std::time::Duration;

type Hook = Box<dyn FnOnce() + Send>;

/// In-memory blob store with raw access to the stored bytes. A commit puts
/// the temporary buffer in place, so handles of the old blob keep the old
/// buffer, like a rename on a local filesystem. The hooks run once, inside
/// the next `open` (after it picked its buffer) or `commit` (after the swap).
#[derive(Clone, Default)]
struct MemStore {
    state: Arc<Mutex<MemState>>,
    open_hook: Arc<Mutex<Option<Hook>>>,
    commit_hook: Arc<Mutex<Option<Hook>>>,
    create_hook: Arc<Mutex<Option<Hook>>>,
    /// When set, the next commit swaps the file and then returns an error,
    /// like a rename that worked followed by a failed directory fsync.
    fail_after_swap: Arc<std::sync::atomic::AtomicBool>,
    /// When set, the next delete fails and leaves the blob in place.
    fail_delete: Arc<std::sync::atomic::AtomicBool>,
    /// Reads of committed files opened with `open_random`.
    random_reads: Arc<std::sync::atomic::AtomicUsize>,
}

fn run_hook(slot: &Mutex<Option<Hook>>) {
    let hook = slot.lock().unwrap().take();
    if let Some(hook) = hook {
        hook();
    }
}

/// Waits until `n` threads in total have started waiting in the registry.
fn wait_for_waits<S: BlobStore>(enc: &EncryptedStore<S>, n: u64) {
    for _ in 0..5000 {
        if enc.registry.lock().unwrap().waits >= n {
            return;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    panic!("no thread started waiting");
}

/// A hook that signals `paused` and then waits for `resume`.
fn pause_hook() -> (Hook, mpsc::Receiver<()>, mpsc::Sender<()>) {
    let (paused_tx, paused_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel::<()>();
    let hook: Hook = Box::new(move || {
        paused_tx.send(()).unwrap();
        resume_rx.recv().unwrap();
    });
    (hook, paused_rx, resume_tx)
}

#[derive(Default)]
struct MemState {
    committed: HashMap<BlobId, Arc<Mutex<Vec<u8>>>>,
    temp: HashMap<BlobId, Arc<Mutex<Vec<u8>>>>,
}

struct MemFile {
    data: Arc<Mutex<Vec<u8>>>,
    writable: bool,
    /// Counts the reads (a file opened with `open_random`).
    reads: Option<Arc<std::sync::atomic::AtomicUsize>>,
}

impl BlobFile for MemFile {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        if let Some(r) = &self.reads {
            r.fetch_add(1, Ordering::SeqCst);
        }
        let data = self.data.lock().unwrap();
        let off = offset as usize;
        if off >= data.len() {
            return Ok(0);
        }
        let n = buf.len().min(data.len() - off);
        buf[..n].copy_from_slice(&data[off..off + n]);
        Ok(n)
    }
    fn write_at(&self, buf: &[u8], offset: u64) -> Result<()> {
        if !self.writable {
            return Err(Error::Invalid("read-only".into()));
        }
        let mut data = self.data.lock().unwrap();
        let end = offset as usize + buf.len();
        if data.len() < end {
            data.resize(end, 0);
        }
        data[offset as usize..end].copy_from_slice(buf);
        Ok(())
    }
    fn set_len(&self, len: u64) -> Result<()> {
        self.data.lock().unwrap().resize(len as usize, 0);
        Ok(())
    }
    fn len(&self) -> Result<u64> {
        Ok(self.data.lock().unwrap().len() as u64)
    }
    fn sync(&self) -> Result<()> {
        Ok(())
    }
    fn punch_hole(&self, offset: u64, len: u64) -> Result<()> {
        let mut data = self.data.lock().unwrap();
        let start = (offset as usize).min(data.len());
        let end = (offset.saturating_add(len) as usize).min(data.len());
        data[start..end].fill(0);
        Ok(())
    }
    /// Zeros count as a hole.
    fn has_data(&self, offset: u64, len: u64) -> Result<bool> {
        let data = self.data.lock().unwrap();
        let start = (offset as usize).min(data.len());
        let end = (offset.saturating_add(len) as usize).min(data.len());
        Ok(data[start..end].iter().any(|&b| b != 0))
    }
}

impl MemStore {
    fn raw(&self, id: BlobId) -> Vec<u8> {
        self.state.lock().unwrap().committed[&id]
            .lock()
            .unwrap()
            .clone()
    }
    fn set_raw(&self, id: BlobId, bytes: Vec<u8>) {
        *self.state.lock().unwrap().committed[&id].lock().unwrap() = bytes;
    }
    fn put_raw(&self, id: BlobId, bytes: Vec<u8>) {
        self.state
            .lock()
            .unwrap()
            .committed
            .insert(id, Arc::new(Mutex::new(bytes)));
    }
}

impl BlobStore for MemStore {
    fn open(&self, id: BlobId, writable: bool) -> Result<Box<dyn BlobFile>> {
        let data = self
            .state
            .lock()
            .unwrap()
            .committed
            .get(&id)
            .cloned()
            .ok_or(Error::NotFound)?;
        let hook = self.open_hook.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
        Ok(Box::new(MemFile {
            data,
            writable,
            reads: None,
        }))
    }
    fn open_random(&self, id: BlobId) -> Result<Box<dyn BlobFile>> {
        let data = self
            .state
            .lock()
            .unwrap()
            .committed
            .get(&id)
            .cloned()
            .ok_or(Error::NotFound)?;
        Ok(Box::new(MemFile {
            data,
            writable: false,
            reads: Some(Arc::clone(&self.random_reads)),
        }))
    }
    fn create(&self, id: BlobId) -> Result<Box<dyn BlobFile>> {
        let data = Arc::new(Mutex::new(Vec::new()));
        self.state.lock().unwrap().temp.insert(id, data.clone());
        run_hook(&self.create_hook);
        Ok(Box::new(MemFile {
            data,
            writable: true,
            reads: None,
        }))
    }
    fn commit(&self, id: BlobId) -> Result<()> {
        {
            let mut st = self.state.lock().unwrap();
            let data = st.temp.remove(&id).ok_or(Error::NotFound)?;
            st.committed.insert(id, data);
        }
        if self.fail_after_swap.swap(false, Ordering::SeqCst) {
            return Err(Error::Other("directory fsync failed".into()));
        }
        let hook = self.commit_hook.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
        Ok(())
    }
    fn abort(&self, id: BlobId) -> Result<()> {
        self.state.lock().unwrap().temp.remove(&id);
        Ok(())
    }
    fn delete(&self, id: BlobId) -> Result<()> {
        if self.fail_delete.swap(false, Ordering::SeqCst) {
            return Err(Error::Other("delete failed".into()));
        }
        self.state.lock().unwrap().committed.remove(&id);
        Ok(())
    }
    fn exists(&self, id: BlobId) -> Result<bool> {
        Ok(self.state.lock().unwrap().committed.contains_key(&id))
    }
    fn space(&self) -> Result<Space> {
        Ok(Space {
            total: 1000,
            free: 400,
        })
    }
    fn list(&self) -> Result<Vec<BlobId>> {
        let mut ids: Vec<_> = self
            .state
            .lock()
            .unwrap()
            .committed
            .keys()
            .copied()
            .collect();
        ids.sort();
        Ok(ids)
    }
}

const KEY: KeyBytes = [7u8; 32];
const C: usize = CHUNK;

fn setup() -> (MemStore, EncryptedStore<MemStore>) {
    let mem = MemStore::default();
    let enc = EncryptedStore::new(mem.clone(), KEY);
    (mem, enc)
}

fn make_blob(enc: &EncryptedStore<MemStore>, id: BlobId, data: &[u8]) {
    let f = enc.create(id).unwrap();
    f.write_at(data, 0).unwrap();
    f.sync().unwrap();
    drop(f);
    enc.commit(id).unwrap();
}

fn read_all(f: &dyn BlobFile) -> Result<Vec<u8>> {
    let len = f.len()? as usize;
    let mut buf = vec![0u8; len + 10];
    let n = f.read_at(&mut buf, 0)?;
    buf.truncate(n);
    Ok(buf)
}

fn pattern(n: usize, seed: u8) -> Vec<u8> {
    (0..n)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed) | 1)
        .collect()
}

fn is_corrupt<T>(r: Result<T>) -> bool {
    matches!(r, Err(Error::Corrupt(_)))
}

fn chunk_area(raw: &[u8], i: usize) -> &[u8] {
    let start = HEADER_SIZE as usize + i * SLOT_SIZE as usize;
    let end = (start + SLOT_SIZE as usize).min(raw.len());
    &raw[start.min(raw.len())..end]
}

#[test]
fn roundtrip_small_blob() {
    let (mem, enc) = setup();
    let id = BlobId(1);
    make_blob(&enc, id, b"hello world");
    let f = enc.open(id, false).unwrap();
    assert_eq!(f.len().unwrap(), 11);
    assert_eq!(read_all(&*f).unwrap(), b"hello world");
    let mut buf = [0u8; 5];
    assert_eq!(f.read_at(&mut buf, 6).unwrap(), 5);
    assert_eq!(&buf, b"world");
    assert_eq!(f.read_at(&mut buf, 11).unwrap(), 0);
    assert_eq!(f.read_at(&mut buf, 100).unwrap(), 0);
    let raw = mem.raw(id);
    // The last chunk is stored at its real size, not padded to 64 KiB.
    assert_eq!(raw.len() as u64, HEADER_SIZE + OVERHEAD + 11);
    assert!(!raw.windows(5).any(|w| w == b"hello"));
}

#[test]
fn new_blob_is_empty() {
    let (_mem, enc) = setup();
    let f = enc.create(BlobId(9)).unwrap();
    assert_eq!(f.len().unwrap(), 0);
    let mut buf = [0u8; 4];
    assert_eq!(f.read_at(&mut buf, 0).unwrap(), 0);
}

#[test]
fn random_writes_and_reads_match_model() {
    let (_mem, enc) = setup();
    let id = BlobId(0xabc);
    let f = enc.create(id).unwrap();
    let mut model: Vec<u8> = Vec::new();
    let mut rng = StdRng::seed_from_u64(42);
    for step in 0..400 {
        match rng.gen_range(0..10) {
            0..=5 => {
                let off = rng.gen_range(0..5 * C);
                let len = rng.gen_range(1..2 * C + 7);
                let data: Vec<u8> = (0..len).map(|_| rng.gen()).collect();
                f.write_at(&data, off as u64).unwrap();
                if model.len() < off + len {
                    model.resize(off + len, 0);
                }
                model[off..off + len].copy_from_slice(&data);
            }
            6 | 7 => {
                let len = rng.gen_range(0..6 * C);
                f.set_len(len as u64).unwrap();
                model.resize(len, 0);
            }
            _ => {
                let off = rng.gen_range(0..6 * C);
                let len = rng.gen_range(0..2 * C);
                let mut buf = vec![0u8; len];
                let n = f.read_at(&mut buf, off as u64).unwrap();
                let expect = model.len().saturating_sub(off).min(len);
                assert_eq!(n, expect, "step {step}");
                if n > 0 {
                    assert_eq!(&buf[..n], &model[off..off + n], "step {step}");
                }
            }
        }
        assert_eq!(f.len().unwrap(), model.len() as u64, "step {step}");
        if step % 25 == 0 {
            assert_eq!(read_all(&*f).unwrap(), model, "step {step}");
        }
    }
    f.sync().unwrap();
    drop(f);
    enc.commit(id).unwrap();
    let f = enc.open(id, true).unwrap();
    assert_eq!(read_all(&*f).unwrap(), model);
}

#[test]
fn writes_across_chunk_boundaries() {
    let (_mem, enc) = setup();
    let id = BlobId(2);
    make_blob(&enc, id, &pattern(3 * C, 1));
    let f = enc.open(id, true).unwrap();
    let mut model = pattern(3 * C, 1);
    let patch = pattern(C + 20, 99);
    f.write_at(&patch, (C - 10) as u64).unwrap();
    model[C - 10..2 * C + 10].copy_from_slice(&patch);
    assert_eq!(read_all(&*f).unwrap(), model);
    let mut buf = vec![0u8; 30];
    f.read_at(&mut buf, (2 * C - 15) as u64).unwrap();
    assert_eq!(&buf[..], &model[2 * C - 15..2 * C + 15]);
}

#[test]
fn holes_read_as_zeros_and_stay_unencrypted() {
    let (mem, enc) = setup();
    let id = BlobId(3);
    make_blob(&enc, id, b"");
    let f = enc.open(id, true).unwrap();
    let len = 3 * C + 100;
    f.set_len(len as u64).unwrap();
    assert_eq!(read_all(&*f).unwrap(), vec![0u8; len]);
    let raw = mem.raw(id);
    assert!(raw[HEADER_SIZE as usize..].iter().all(|&b| b == 0));

    // A write into a hole encrypts that chunk only.
    f.write_at(b"0123456789", (C + 5) as u64).unwrap();
    let mut model = vec![0u8; len];
    model[C + 5..C + 15].copy_from_slice(b"0123456789");
    assert_eq!(read_all(&*f).unwrap(), model);
    let raw = mem.raw(id);
    assert!(chunk_area(&raw, 0).iter().all(|&b| b == 0));
    assert!(chunk_area(&raw, 1).iter().any(|&b| b != 0));
    assert!(chunk_area(&raw, 2).iter().all(|&b| b == 0));
    assert!(chunk_area(&raw, 3).iter().all(|&b| b == 0));
}

#[test]
fn write_far_past_end_leaves_holes() {
    let (mem, enc) = setup();
    let id = BlobId(4);
    make_blob(&enc, id, b"abc");
    let f = enc.open(id, true).unwrap();
    let off = 5 * C + 3;
    f.write_at(b"xyz", off as u64).unwrap();
    let mut model = vec![0u8; off + 3];
    model[..3].copy_from_slice(b"abc");
    model[off..].copy_from_slice(b"xyz");
    assert_eq!(read_all(&*f).unwrap(), model);
    let raw = mem.raw(id);
    for i in 1..5 {
        assert!(chunk_area(&raw, i).iter().all(|&b| b == 0), "chunk {i}");
    }
    // The old partial chunk 0 is now full size because more chunks follow.
    assert_eq!(raw.len() as u64, HEADER_SIZE + 5 * SLOT_SIZE + OVERHEAD + 6);
}

#[test]
fn truncate_then_grow_reads_zeros() {
    let (mem, enc) = setup();
    let id = BlobId(5);
    let data = pattern(200_000, 3);
    make_blob(&enc, id, &data);
    let f = enc.open(id, true).unwrap();

    f.set_len(70_000).unwrap();
    assert_eq!(f.len().unwrap(), 70_000);
    assert_eq!(read_all(&*f).unwrap(), &data[..70_000]);
    assert_eq!(mem.raw(id).len() as u64, HEADER_SIZE + 2 * SLOT_SIZE);

    f.set_len(300_000).unwrap();
    let got = read_all(&*f).unwrap();
    assert_eq!(got.len(), 300_000);
    assert_eq!(&got[..70_000], &data[..70_000]);
    assert!(got[70_000..].iter().all(|&b| b == 0));

    // Shrink, then grow by writing past the end.
    f.set_len(100).unwrap();
    f.write_at(b"end", 150_000).unwrap();
    let got = read_all(&*f).unwrap();
    assert_eq!(got.len(), 150_003);
    assert_eq!(&got[..100], &data[..100]);
    assert!(got[100..150_000].iter().all(|&b| b == 0));
    assert_eq!(&got[150_000..], b"end");

    f.set_len(0).unwrap();
    assert_eq!(f.len().unwrap(), 0);
    assert_eq!(mem.raw(id).len() as u64, HEADER_SIZE);
}

#[test]
fn shrink_inside_chunk_then_write_inside_old_tail() {
    let (_mem, enc) = setup();
    let id = BlobId(6);
    let data = pattern(1000, 5);
    make_blob(&enc, id, &data);
    let f = enc.open(id, true).unwrap();
    f.set_len(10).unwrap();
    f.write_at(b"Z", 500).unwrap();
    let got = read_all(&*f).unwrap();
    assert_eq!(got.len(), 501);
    assert_eq!(&got[..10], &data[..10]);
    assert!(got[10..500].iter().all(|&b| b == 0));
    assert_eq!(got[500], b'Z');
}

#[test]
fn flipped_byte_gives_corrupt() {
    let id = BlobId(7);
    let data = pattern(2 * C + 500, 7);
    // Positions inside chunk 1: nonce, ciphertext, tag.
    let base = HEADER_SIZE as usize + SLOT_SIZE as usize;
    for pos in [base + 3, base + 1000, base + SLOT_SIZE as usize - 1] {
        let (mem, enc) = setup();
        make_blob(&enc, id, &data);
        let mut raw = mem.raw(id);
        raw[pos] ^= 0x01;
        mem.set_raw(id, raw);
        let f = enc.open(id, false).unwrap();
        let mut buf = vec![0u8; 100];
        // Chunk 0 is intact.
        assert_eq!(f.read_at(&mut buf, 0).unwrap(), 100);
        assert!(is_corrupt(f.read_at(&mut buf, C as u64 + 10)), "pos {pos}");
        assert!(is_corrupt(f.write_at(b"x", C as u64 + 10)), "pos {pos}");
    }

    // A flipped byte in the partial last chunk.
    let (mem, enc) = setup();
    make_blob(&enc, id, &data);
    let mut raw = mem.raw(id);
    let last = raw.len() - 1;
    raw[last] ^= 0x80;
    mem.set_raw(id, raw);
    let f = enc.open(id, false).unwrap();
    let mut buf = vec![0u8; 10];
    assert!(is_corrupt(f.read_at(&mut buf, 2 * C as u64)));
}

#[test]
fn chunk_from_other_blob_or_position_is_rejected() {
    let (mem, enc) = setup();
    let a = BlobId(10);
    let b = BlobId(11);
    let data = pattern(3 * C, 9);
    make_blob(&enc, a, &data);
    make_blob(&enc, b, &data);

    // Chunk 1 of blob b copied into blob a.
    let mut raw_a = mem.raw(a);
    let raw_b = mem.raw(b);
    let s = HEADER_SIZE as usize + SLOT_SIZE as usize;
    let e = s + SLOT_SIZE as usize;
    raw_a[s..e].copy_from_slice(&raw_b[s..e]);
    mem.set_raw(a, raw_a);
    let f = enc.open(a, false).unwrap();
    let mut buf = vec![0u8; 10];
    assert_eq!(f.read_at(&mut buf, 0).unwrap(), 10);
    assert!(is_corrupt(f.read_at(&mut buf, C as u64)));

    // Chunks 0 and 1 of blob b swapped.
    let mut raw = mem.raw(b);
    let h = HEADER_SIZE as usize;
    let slot = SLOT_SIZE as usize;
    let c0 = raw[h..h + slot].to_vec();
    let c1 = raw[h + slot..h + 2 * slot].to_vec();
    raw[h..h + slot].copy_from_slice(&c1);
    raw[h + slot..h + 2 * slot].copy_from_slice(&c0);
    mem.set_raw(b, raw);
    let f = enc.open(b, false).unwrap();
    assert!(is_corrupt(f.read_at(&mut buf, 0)));
    assert!(is_corrupt(f.read_at(&mut buf, C as u64)));

    // A header copied from another blob.
    let (mem, enc) = setup();
    make_blob(&enc, a, &data);
    make_blob(&enc, b, &data[..10]);
    let mut raw_a = mem.raw(a);
    raw_a[..h].copy_from_slice(&mem.raw(b)[..h]);
    mem.set_raw(a, raw_a);
    assert!(is_corrupt(enc.open(a, false)));
}

#[test]
fn wrong_key_is_corrupt() {
    let (mem, enc) = setup();
    let id = BlobId(12);
    make_blob(&enc, id, b"secret");
    let other = EncryptedStore::new(mem.clone(), [8u8; 32]);
    assert!(is_corrupt(other.open(id, false)));
}

#[test]
fn plain_blob_is_corrupt() {
    let (mem, enc) = setup();
    mem.put_raw(BlobId(13), b"not an encrypted blob at all".repeat(10));
    assert!(is_corrupt(enc.open(BlobId(13), false)));
    mem.put_raw(BlobId(14), b"short".to_vec());
    assert!(is_corrupt(enc.open(BlobId(14), false)));
}

#[test]
fn damaged_header_slot_falls_back_to_previous_length() {
    let (mem, enc) = setup();
    let id = BlobId(15);
    let f = enc.create(id).unwrap();
    f.write_at(b"0123456789", 0).unwrap(); // seq 2, slot 0
    f.write_at(b"abc", 10).unwrap(); // seq 3, slot 1
    drop(f);
    enc.commit(id).unwrap();

    let slot1 = HDR_SLOT_OFF as usize + HDR_SLOT_LEN + 30;
    let mut raw = mem.raw(id);
    raw[slot1] ^= 1;
    mem.set_raw(id, raw);
    let f = enc.open(id, false).unwrap();
    assert_eq!(f.len().unwrap(), 10);
    assert_eq!(read_all(&*f).unwrap(), b"0123456789");
    drop(f);

    let mut raw = mem.raw(id);
    raw[HDR_SLOT_OFF as usize + 30] ^= 1;
    mem.set_raw(id, raw);
    assert!(is_corrupt(enc.open(id, false)));
}

#[test]
fn garbage_after_lost_header_update_is_discarded() {
    let (mem, enc) = setup();
    let id = BlobId(16);
    make_blob(&enc, id, b"0123456789");
    let header = mem.raw(id)[..HEADER_SIZE as usize].to_vec();
    let f = enc.open(id, true).unwrap();
    f.write_at(&vec![0xab; 200_000], 10).unwrap();
    drop(f);

    // Simulate a crash before the header update: restore the old header.
    let mut raw = mem.raw(id);
    raw[..HEADER_SIZE as usize].copy_from_slice(&header);
    mem.set_raw(id, raw);
    let f = enc.open(id, true).unwrap();
    assert_eq!(read_all(&*f).unwrap(), b"0123456789");

    f.set_len(150_000).unwrap();
    let got = read_all(&*f).unwrap();
    assert_eq!(&got[..10], b"0123456789");
    assert!(got[10..].iter().all(|&b| b == 0));

    // The same through a write past the end.
    f.set_len(10).unwrap();
    f.write_at(&vec![0xcd; 3 * C], 10).unwrap();
    drop(f);
    let mut raw = mem.raw(id);
    raw[..HEADER_SIZE as usize].copy_from_slice(&header);
    mem.set_raw(id, raw);
    let f = enc.open(id, true).unwrap();
    f.write_at(b"!", 140_000).unwrap();
    let got = read_all(&*f).unwrap();
    assert_eq!(got.len(), 140_001);
    assert_eq!(&got[..10], b"0123456789");
    assert!(got[10..140_000].iter().all(|&b| b == 0));
    assert_eq!(got[140_000], b'!');
}

#[test]
fn chunk_from_earlier_upload_of_same_id_is_rejected() {
    let (mem, enc) = setup();
    let id = BlobId(20);
    let data = pattern(3 * C, 4);
    make_blob(&enc, id, &data);
    let first = mem.raw(id);
    // A second upload of the same id with the same contents.
    make_blob(&enc, id, &data);
    let second = mem.raw(id);
    assert_ne!(
        first[SALT_OFF..SALT_OFF + SALT_LEN],
        second[SALT_OFF..SALT_OFF + SALT_LEN]
    );

    let s = HEADER_SIZE as usize + SLOT_SIZE as usize;
    let e = s + SLOT_SIZE as usize;
    let mut spliced = second.clone();
    spliced[s..e].copy_from_slice(&first[s..e]);
    mem.set_raw(id, spliced);
    let f = enc.open(id, false).unwrap();
    let mut buf = vec![0u8; 10];
    assert_eq!(f.read_at(&mut buf, 0).unwrap(), 10);
    assert!(is_corrupt(f.read_at(&mut buf, C as u64)));
    drop(f);

    // The old header with the new chunks: every chunk fails.
    let mut spliced = second.clone();
    spliced[..HEADER_SIZE as usize].copy_from_slice(&first[..HEADER_SIZE as usize]);
    mem.set_raw(id, spliced);
    let f = enc.open(id, false).unwrap();
    assert!(is_corrupt(f.read_at(&mut buf, 0)));
    drop(f);

    // The new header slots with the old salt: the header fails.
    let mut spliced = second;
    spliced[SALT_OFF..SALT_OFF + SALT_LEN].copy_from_slice(&first[SALT_OFF..SALT_OFF + SALT_LEN]);
    mem.set_raw(id, spliced);
    assert!(is_corrupt(enc.open(id, false)));
}

#[test]
fn inner_truncated_at_chunk_boundary_is_corrupt() {
    let (mem, enc) = setup();
    let id = BlobId(21);
    make_blob(&enc, id, &pattern(3 * C + 500, 2));
    let mut raw = mem.raw(id);
    raw.truncate(HEADER_SIZE as usize + 2 * SLOT_SIZE as usize);
    mem.set_raw(id, raw);
    let f = enc.open(id, false).unwrap();
    assert_eq!(f.len().unwrap(), 3 * C as u64 + 500);
    let mut buf = vec![0u8; 10];
    assert_eq!(f.read_at(&mut buf, C as u64).unwrap(), 10);
    assert!(is_corrupt(f.read_at(&mut buf, 2 * C as u64)));
    assert!(is_corrupt(f.read_at(&mut buf, 3 * C as u64)));
}

#[test]
fn zeros_after_short_last_chunk_are_corrupt() {
    let (mem, enc) = setup();
    let id = BlobId(22);
    make_blob(&enc, id, &pattern(C + 100, 6));
    let mut raw = mem.raw(id);
    raw.extend_from_slice(&[0u8; 50]);
    mem.set_raw(id, raw);
    let f = enc.open(id, false).unwrap();
    let mut buf = vec![0u8; 10];
    assert_eq!(f.read_at(&mut buf, 0).unwrap(), 10);
    assert!(is_corrupt(f.read_at(&mut buf, C as u64)));
}

#[test]
fn many_header_updates_keep_the_newest() {
    let (mem, enc) = setup();
    let id = BlobId(23);
    make_blob(&enc, id, b"");
    let f = enc.open(id, true).unwrap();
    let mut model = Vec::new();
    for i in 0..101u32 {
        f.write_at(&[i as u8; 7], model.len() as u64).unwrap();
        model.extend_from_slice(&[i as u8; 7]);
        if i % 10 == 0 {
            f.set_len(model.len() as u64 - 3).unwrap();
            model.truncate(model.len() - 3);
        }
    }
    drop(f);
    // A new store instance has no cache and reads the header from disk.
    let other = EncryptedStore::new(mem.clone(), KEY);
    let f = other.open(id, false).unwrap();
    assert_eq!(f.len().unwrap(), model.len() as u64);
    assert_eq!(read_all(&*f).unwrap(), model);
}

#[test]
fn handles_of_one_blob_share_the_header_cache() {
    let (_mem, enc) = setup();
    let id = BlobId(24);
    make_blob(&enc, id, b"abc");
    let a = enc.open(id, true).unwrap();
    let b = enc.open(id, false).unwrap();
    a.write_at(b"defgh", 3).unwrap();
    assert_eq!(b.len().unwrap(), 8);
    assert_eq!(read_all(&*b).unwrap(), b"abcdefgh");
    a.set_len(2).unwrap();
    assert_eq!(read_all(&*b).unwrap(), b"ab");
}

#[test]
fn open_after_commit_sees_the_new_blob() {
    let (_mem, enc) = setup();
    let id = BlobId(25);
    make_blob(&enc, id, b"old contents");
    let old = enc.open(id, false).unwrap();
    make_blob(&enc, id, b"new");
    let new = enc.open(id, false).unwrap();
    assert_eq!(read_all(&*new).unwrap(), b"new");
    drop(old);
    // A create after an earlier temp of the same id starts fresh too.
    let t = enc.create(BlobId(26)).unwrap();
    t.write_at(b"first", 0).unwrap();
    let t2 = enc.create(BlobId(26)).unwrap();
    assert_eq!(t2.len().unwrap(), 0);
    // The earlier temporary handle no longer works.
    assert!(matches!(t.len(), Err(Error::Other(_))));
    assert!(matches!(t.write_at(b"x", 0), Err(Error::Other(_))));
    t2.write_at(b"second", 0).unwrap();
    enc.abort(BlobId(26)).unwrap();
    assert!(matches!(t2.read_at(&mut [0u8; 4], 0), Err(Error::Other(_))));
}

#[test]
fn open_racing_commit_retries_and_gets_the_new_file() {
    let (mem, enc) = setup();
    let enc = Arc::new(enc);
    let id = BlobId(30);
    make_blob(&enc, id, b"old contents");
    let (hook, paused, resume) = pause_hook();
    *mem.open_hook.lock().unwrap() = Some(hook);
    let opener = {
        let enc = Arc::clone(&enc);
        std::thread::spawn(move || enc.open(id, true).unwrap())
    };
    // The open holds the old file; a new blob gets committed meanwhile.
    paused.recv().unwrap();
    make_blob(&enc, id, b"new");
    resume.send(()).unwrap();
    let a = opener.join().unwrap();
    assert_eq!(read_all(&*a).unwrap(), b"new");
    // A later open shares state with `a`.
    let b = enc.open(id, true).unwrap();
    b.write_at(b"NEWER", 0).unwrap();
    assert_eq!(read_all(&*a).unwrap(), b"NEWER");
    a.write_at(b"!", 5).unwrap();
    assert_eq!(read_all(&*b).unwrap(), b"NEWER!");
}

#[test]
fn open_during_commit_waits_for_it() {
    let (mem, enc) = setup();
    let enc = Arc::new(enc);
    let id = BlobId(31);
    make_blob(&enc, id, b"old contents");
    let old = enc.open(id, false).unwrap();
    let t = enc.create(id).unwrap();
    t.write_at(b"new", 0).unwrap();
    drop(t);

    let (hook, paused, resume) = pause_hook();
    *mem.commit_hook.lock().unwrap() = Some(hook);
    let committer = {
        let enc = Arc::clone(&enc);
        std::thread::spawn(move || enc.commit(id).unwrap())
    };
    // The inner store has swapped the file, but commit has not returned.
    paused.recv().unwrap();
    let (done_tx, done_rx) = mpsc::channel();
    let opener = {
        let enc = Arc::clone(&enc);
        std::thread::spawn(move || done_tx.send(enc.open(id, true).unwrap()).unwrap())
    };
    wait_for_waits(&enc, 1);
    assert!(done_rx.try_recv().is_err(), "open must wait for the commit");
    resume.send(()).unwrap();
    committer.join().unwrap();
    opener.join().unwrap();
    let a = done_rx.recv().unwrap();
    assert_eq!(read_all(&*a).unwrap(), b"new");
    let b = enc.open(id, false).unwrap();
    a.write_at(b"NEW", 0).unwrap();
    assert_eq!(read_all(&*b).unwrap(), b"NEW");
    // The handle from before the commit keeps the old file.
    assert_eq!(read_all(&*old).unwrap(), b"old contents");
}

#[test]
fn open_refuses_to_share_state_of_another_file() {
    let (mem, enc) = setup();
    let id = BlobId(32);
    make_blob(&enc, id, b"first");
    let a = enc.open(id, false).unwrap();
    // Replace the file behind the store's back (no commit, no generation
    // bump) with another encryption of the same id.
    let mem2 = MemStore::default();
    make_blob(&EncryptedStore::new(mem2.clone(), KEY), id, b"second");
    mem.put_raw(id, mem2.raw(id));
    // Another salt proves another file: open registers new state for it.
    let b = enc.open(id, false).unwrap();
    assert_eq!(read_all(&*b).unwrap(), b"second");
    // The earlier handle keeps the file it opened.
    assert_eq!(read_all(&*a).unwrap(), b"first");
}

#[test]
fn nonzero_reserved_header_bytes_are_corrupt() {
    let (mem, enc) = setup();
    let id = BlobId(33);
    make_blob(&enc, id, b"x");
    let mut raw = mem.raw(id);
    raw[13] = 1;
    mem.set_raw(id, raw);
    assert!(is_corrupt(enc.open(id, false)));
}

#[test]
fn registry_is_pruned() {
    let (_mem, enc) = setup();
    for i in 0..1000u128 {
        make_blob(&enc, BlobId(1000 + i), b"x");
        drop(enc.open(BlobId(1000 + i), false).unwrap());
    }
    let reg = enc.registry.lock().unwrap();
    assert!(reg.entries.len() < 200, "{} entries", reg.entries.len());
    assert!(reg.watermark > 0);
}

#[test]
fn concurrent_handles_do_not_lose_writes_in_one_chunk() {
    let (_mem, enc) = setup();
    let id = BlobId(17);
    make_blob(&enc, id, &vec![0u8; 4000]);
    let enc = Arc::new(enc);
    let threads: Vec<_> = (0..2u8)
        .map(|t| {
            let enc = Arc::clone(&enc);
            std::thread::spawn(move || {
                let f = enc.open(id, true).unwrap();
                for i in 0..20u64 {
                    let off = (i * 2 + t as u64) * 100;
                    f.write_at(&[t + 1; 100], off).unwrap();
                }
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
    let f = enc.open(id, false).unwrap();
    let got = read_all(&*f).unwrap();
    for (i, block) in got.chunks(100).enumerate() {
        let want = (i % 2) as u8 + 1;
        assert!(block.iter().all(|&b| b == want), "block {i}");
    }
}

#[test]
fn store_operations_pass_through() {
    let (mem, enc) = setup();
    make_blob(&enc, BlobId(2), b"b");
    make_blob(&enc, BlobId(1), b"a");
    assert_eq!(enc.list().unwrap(), vec![BlobId(1), BlobId(2)]);
    assert_eq!(enc.list().unwrap(), mem.list().unwrap());
    assert_eq!(enc.space().unwrap(), mem.space().unwrap());
    assert!(enc.exists(BlobId(1)).unwrap());
    enc.delete(BlobId(1)).unwrap();
    assert!(!enc.exists(BlobId(1)).unwrap());
    assert!(matches!(enc.open(BlobId(1), false), Err(Error::NotFound)));
    let f = enc.create(BlobId(3)).unwrap();
    f.write_at(b"tmp", 0).unwrap();
    drop(f);
    enc.abort(BlobId(3)).unwrap();
    assert!(matches!(enc.commit(BlobId(3)), Err(Error::NotFound)));
}

#[test]
fn huge_offsets_are_invalid() {
    let (_mem, enc) = setup();
    let f = enc.create(BlobId(18)).unwrap();
    assert!(matches!(
        f.write_at(b"x", u64::MAX - 1),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(f.set_len(u64::MAX), Err(Error::Invalid(_))));
    assert_eq!(f.len().unwrap(), 0);
}

mod key_file {
    use super::*;
    use std::io::Write;

    fn write_key(dir: &Path, name: &str, data: &[u8], mode: u32) -> std::path::PathBuf {
        let path = dir.join(name);
        let mut f = fs::File::create(&path).unwrap();
        f.write_all(data).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
        path
    }

    #[test]
    fn raw_and_hex_keys_load() {
        let dir = tempfile::tempdir().unwrap();
        let raw: Vec<u8> = (0..32).collect();
        let p = write_key(dir.path(), "raw", &raw, 0o600);
        assert_eq!(load_key(&p).unwrap().to_vec(), raw);

        let hex: String = raw.iter().map(|b| format!("{b:02x}")).collect();
        let p = write_key(dir.path(), "hex", format!("{hex}\n").as_bytes(), 0o400);
        assert_eq!(load_key(&p).unwrap().to_vec(), raw);
        let p = write_key(dir.path(), "HEX", hex.to_uppercase().as_bytes(), 0o600);
        assert_eq!(load_key(&p).unwrap().to_vec(), raw);
    }

    #[test]
    fn readable_by_others_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        for mode in [0o640, 0o604, 0o644] {
            let p = write_key(dir.path(), &format!("k{mode:o}"), &[1u8; 32], mode);
            assert!(
                matches!(load_key(&p), Err(Error::Invalid(_))),
                "mode {mode:o}"
            );
        }
    }

    #[test]
    fn bad_contents_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let mut long_hex = vec![b'a'; 64];
        long_hex.extend_from_slice(&[b' '; 300]);
        long_hex.push(b'x');
        let cases: [&[u8]; 5] = [b"", &[1u8; 31], &[1u8; 33], &[b'g'; 64], &long_hex];
        for (i, data) in cases.iter().enumerate() {
            let p = write_key(dir.path(), &format!("bad{i}"), data, 0o600);
            assert!(matches!(load_key(&p), Err(Error::Invalid(_))), "case {i}");
        }
        assert!(matches!(
            load_key(dir.path().join("missing")),
            Err(Error::NotFound)
        ));
        assert!(matches!(load_key(dir.path()), Err(Error::Invalid(_))));
    }

    #[test]
    fn loaded_key_works_with_store() {
        let dir = tempfile::tempdir().unwrap();
        let p = write_key(dir.path(), "k", &KEY, 0o600);
        let mem = MemStore::default();
        let enc = EncryptedStore::new(mem.clone(), *load_key(&p).unwrap());
        make_blob(&enc, BlobId(1), b"data");
        let again = EncryptedStore::new(mem, KEY);
        assert_eq!(
            read_all(&*again.open(BlobId(1), false).unwrap()).unwrap(),
            b"data"
        );
    }
}

/// Wraps a `MemStore`. The next file it opens after `hook` is set runs the
/// hook at its first `read_at` or `len` (after the inner call returns).
#[derive(Clone)]
struct HookStore {
    mem: MemStore,
    hook: Arc<Mutex<Option<Hook>>>,
}

struct HookFile {
    inner: Box<dyn BlobFile>,
    hook: Mutex<Option<Hook>>,
}

impl BlobFile for HookFile {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        let n = self.inner.read_at(buf, offset);
        run_hook(&self.hook);
        n
    }
    fn write_at(&self, buf: &[u8], offset: u64) -> Result<()> {
        self.inner.write_at(buf, offset)
    }
    fn set_len(&self, len: u64) -> Result<()> {
        self.inner.set_len(len)
    }
    fn len(&self) -> Result<u64> {
        let n = self.inner.len();
        run_hook(&self.hook);
        n
    }
    fn sync(&self) -> Result<()> {
        self.inner.sync()
    }
}

impl BlobStore for HookStore {
    fn open(&self, id: BlobId, writable: bool) -> Result<Box<dyn BlobFile>> {
        Ok(Box::new(HookFile {
            inner: self.mem.open(id, writable)?,
            hook: Mutex::new(self.hook.lock().unwrap().take()),
        }))
    }
    fn create(&self, id: BlobId) -> Result<Box<dyn BlobFile>> {
        self.mem.create(id)
    }
    fn commit(&self, id: BlobId) -> Result<()> {
        self.mem.commit(id)
    }
    fn abort(&self, id: BlobId) -> Result<()> {
        self.mem.abort(id)
    }
    fn delete(&self, id: BlobId) -> Result<()> {
        self.mem.delete(id)
    }
    fn exists(&self, id: BlobId) -> Result<bool> {
        self.mem.exists(id)
    }
    fn space(&self) -> Result<Space> {
        self.mem.space()
    }
    fn list(&self) -> Result<Vec<BlobId>> {
        self.mem.list()
    }
}

/// An open that read the header while a
/// writer on another handle was busy must not cache that snapshot.
#[test]
fn open_during_a_write_does_not_cache_a_stale_header() {
    let mem = MemStore::default();
    let hook = Arc::new(Mutex::new(None));
    let store = HookStore {
        mem: mem.clone(),
        hook: Arc::clone(&hook),
    };
    let enc = Arc::new(EncryptedStore::new(store, KEY));
    let id = BlobId(77);
    let f = enc.create(id).unwrap();
    f.write_at(b"0123456789", 0).unwrap();
    drop(f);
    enc.commit(id).unwrap();

    let w = enc.open(id, true).unwrap();
    let (h, paused, resume) = pause_hook();
    *hook.lock().unwrap() = Some(h);
    let opener = {
        let enc = Arc::clone(&enc);
        std::thread::spawn(move || enc.open(id, true).unwrap())
    };
    // The opener has read the old header (length 10).
    paused.recv().unwrap();
    w.write_at(&vec![0xab; 3 * C], 10).unwrap();
    drop(w);
    resume.send(()).unwrap();
    let o = opener.join().unwrap();
    assert_eq!(o.len().unwrap(), 10 + 3 * C as u64);

    // A later writer shares the opener's state.
    let w2 = enc.open(id, true).unwrap();
    w2.write_at(b"Z", 20).unwrap();
    drop(w2);
    drop(o);
    let fresh = EncryptedStore::new(mem, KEY);
    let f = fresh.open(id, false).unwrap();
    assert_eq!(f.len().unwrap(), 10 + 3 * C as u64);
    let got = read_all(&*f).unwrap();
    assert_eq!(&got[..10], b"0123456789");
    assert_eq!(got[20], b'Z');
    assert!(got[10..20].iter().chain(&got[21..]).all(|&b| b == 0xab));
}

#[test]
fn commit_retires_the_temporary_handle() {
    let (_mem, enc) = setup();
    let id = BlobId(40);
    let t = enc.create(id).unwrap();
    t.write_at(b"data", 0).unwrap();
    t.sync().unwrap();
    enc.commit(id).unwrap();
    assert!(matches!(t.len(), Err(Error::Other(_))));
    assert!(matches!(t.write_at(b"x", 0), Err(Error::Other(_))));
    let f = enc.open(id, false).unwrap();
    assert_eq!(read_all(&*f).unwrap(), b"data");
}

#[test]
fn concurrent_creates_run_one_at_a_time() {
    let (mem, enc) = setup();
    let enc = Arc::new(enc);
    let id = BlobId(41);
    let (hook, paused, resume) = pause_hook();
    *mem.create_hook.lock().unwrap() = Some(hook);
    let first = {
        let enc = Arc::clone(&enc);
        std::thread::spawn(move || enc.create(id).unwrap())
    };
    // The first create is inside the inner create.
    paused.recv().unwrap();
    let second = {
        let enc = Arc::clone(&enc);
        std::thread::spawn(move || enc.create(id).unwrap())
    };
    wait_for_waits(&enc, 1);
    resume.send(()).unwrap();
    let a = first.join().unwrap();
    let b = second.join().unwrap();
    // The second create replaced the first file, so writes through the
    // first handle fail instead of silently going nowhere.
    assert!(matches!(a.write_at(b"lost", 0), Err(Error::Other(_))));
    b.write_at(b"kept", 0).unwrap();
    b.sync().unwrap();
    drop(b);
    drop(a);
    enc.commit(id).unwrap();
    assert_eq!(read_all(&*enc.open(id, false).unwrap()).unwrap(), b"kept");
}

#[test]
fn open_racing_delete_retries_and_finds_nothing() {
    let (mem, enc) = setup();
    let enc = Arc::new(enc);
    let id = BlobId(42);
    make_blob(&enc, id, b"doomed");
    let (hook, paused, resume) = pause_hook();
    *mem.open_hook.lock().unwrap() = Some(hook);
    let opener = {
        let enc = Arc::clone(&enc);
        std::thread::spawn(move || enc.open(id, false).map(|_| ()))
    };
    paused.recv().unwrap();
    enc.delete(id).unwrap();
    resume.send(()).unwrap();
    assert!(matches!(opener.join().unwrap(), Err(Error::NotFound)));
}

#[test]
fn open_retries_when_the_replacement_was_pruned() {
    let (mem, enc) = setup();
    let enc = Arc::new(enc);
    let id = BlobId(43);
    make_blob(&enc, id, b"old");
    let (hook, paused, resume) = pause_hook();
    *mem.open_hook.lock().unwrap() = Some(hook);
    let opener = {
        let enc = Arc::clone(&enc);
        std::thread::spawn(move || enc.open(id, false).unwrap())
    };
    paused.recv().unwrap();
    make_blob(&enc, id, b"new");
    // Enough other keys to prune the entry that recorded the commit.
    for i in 0..200u128 {
        make_blob(&enc, BlobId(5000 + i), b"x");
    }
    assert!(!enc
        .registry
        .lock()
        .unwrap()
        .entries
        .contains_key(&(id, false)));
    resume.send(()).unwrap();
    let a = opener.join().unwrap();
    assert_eq!(read_all(&*a).unwrap(), b"new");
}

/// A commit that fails with the file
/// unchanged must not split the handles of that file into two states.
#[test]
fn failed_commit_keeps_one_shared_state() {
    let (mem, enc) = setup();
    let id = BlobId(50);
    make_blob(&enc, id, &vec![1u8; C]);
    let a = enc.open(id, true).unwrap();
    a.len().unwrap();
    // No temporary blob, so the inner commit fails.
    assert!(enc.commit(id).is_err());
    let b = enc.open(id, true).unwrap();
    b.len().unwrap();
    a.write_at(&vec![0xab; C], 2 * C as u64).unwrap();
    b.write_at(b"Y", C as u64).unwrap();

    let fresh = EncryptedStore::new(mem, KEY);
    let f = fresh.open(id, false).unwrap();
    assert_eq!(f.len().unwrap(), 3 * C as u64);
    let got = read_all(&*f).unwrap();
    assert!(got[..C].iter().all(|&b| b == 1));
    assert_eq!(got[C], b'Y');
    assert!(got[C + 1..2 * C].iter().all(|&b| b == 0));
    assert!(got[2 * C..].iter().all(|&b| b == 0xab));
}

#[test]
fn delete_of_missing_blob_keeps_shared_state() {
    let (_mem, enc) = setup();
    let id = BlobId(51);
    make_blob(&enc, id, b"abc");
    let a = enc.open(id, true).unwrap();
    // Deleting another id must not disturb this one; deleting an absent
    // blob is Ok and leaves no stale split behind.
    enc.delete(BlobId(52)).unwrap();
    let b = enc.open(id, true).unwrap();
    a.write_at(b"defg", 3).unwrap();
    assert_eq!(read_all(&*b).unwrap(), b"abcdefg");
}

#[test]
fn commit_failing_after_the_swap_still_serves_the_new_file() {
    let (mem, enc) = setup();
    let id = BlobId(53);
    make_blob(&enc, id, b"old");
    let a = enc.open(id, true).unwrap();
    a.len().unwrap();
    let t = enc.create(id).unwrap();
    t.write_at(b"new", 0).unwrap();
    drop(t);
    mem.fail_after_swap.store(true, Ordering::SeqCst);
    assert!(enc.commit(id).is_err());

    // The registered state still belongs to the old file, but its salt
    // differs, so the new open gets state of its own.
    let b = enc.open(id, true).unwrap();
    assert_eq!(read_all(&*b).unwrap(), b"new");
    let c = enc.open(id, true).unwrap();
    b.write_at(b"NEWER", 0).unwrap();
    assert_eq!(read_all(&*c).unwrap(), b"NEWER");
    assert_eq!(read_all(&*a).unwrap(), b"old");
}

/// A delete that fails with the file unchanged must not split the handles
/// of that file into two states.
#[test]
fn failed_delete_keeps_one_shared_state() {
    let (mem, enc) = setup();
    let id = BlobId(54);
    make_blob(&enc, id, &vec![1u8; C]);
    let a = enc.open(id, true).unwrap();
    a.len().unwrap();
    mem.fail_delete.store(true, Ordering::SeqCst);
    assert!(enc.delete(id).is_err());
    assert!(enc.exists(id).unwrap());
    let b = enc.open(id, true).unwrap();
    b.len().unwrap();
    // Writes through both handles land in one cached state: neither loses
    // the other's growth or chunk contents.
    a.write_at(&vec![0xab; C], 2 * C as u64).unwrap();
    b.write_at(b"Y", C as u64).unwrap();
    assert_eq!(a.len().unwrap(), 3 * C as u64);
    assert_eq!(b.len().unwrap(), 3 * C as u64);

    let fresh = EncryptedStore::new(mem, KEY);
    let f = fresh.open(id, false).unwrap();
    let got = read_all(&*f).unwrap();
    assert_eq!(got.len(), 3 * C);
    assert!(got[..C].iter().all(|&b| b == 1));
    assert_eq!(got[C], b'Y');
    assert!(got[C + 1..2 * C].iter().all(|&b| b == 0));
    assert!(got[2 * C..].iter().all(|&b| b == 0xab));
}

#[test]
fn allocated_approximates_plaintext_bytes() {
    let (_mem, enc) = setup();
    let id = BlobId(55);
    make_blob(&enc, id, &vec![3u8; 2 * C + 100]);
    // MemStore counts its whole buffer as allocated (the default impl).
    assert_eq!(enc.allocated(id).unwrap(), 2 * C as u64 + 100);
}

#[test]
fn punch_hole_frees_whole_chunks_only() {
    let (mem, enc) = setup();
    let id = BlobId(900);
    let data = pattern(5 * CHUNK + 100, 3);
    make_blob(&enc, id, &data);
    let f = enc.open(id, true).unwrap();
    // Covers chunk 1 fully and parts of chunks 0 and 2.
    f.punch_hole(CHUNK_SIZE - 10, CHUNK_SIZE + 20).unwrap();
    // Covers chunks 3 and 4 and the short last chunk 5.
    let raw_before = mem.raw(id);
    f.punch_hole(3 * CHUNK_SIZE, 10 * CHUNK_SIZE).unwrap();
    assert_eq!(f.len().unwrap(), data.len() as u64);
    let got = read_all(&*f).unwrap();
    let mut want = data.clone();
    want[CHUNK..2 * CHUNK].fill(0);
    want[3 * CHUNK..].fill(0);
    assert_eq!(got, want);
    let raw = mem.raw(id);
    assert_eq!(
        raw.len(),
        raw_before.len(),
        "punching keeps the inner length"
    );
    assert!(chunk_area(&raw, 1).iter().all(|&b| b == 0));
    assert!(chunk_area(&raw, 0).iter().any(|&b| b != 0));
    assert!(chunk_area(&raw, 2).iter().any(|&b| b != 0));
    // A write into a punched chunk encrypts it again.
    f.write_at(b"xyz", CHUNK_SIZE + 5).unwrap();
    let got = read_all(&*f).unwrap();
    assert_eq!(&got[CHUNK + 5..CHUNK + 8], b"xyz");
    assert!(got[CHUNK..CHUNK + 5].iter().all(|&b| b == 0));
}

#[test]
fn has_data_asks_about_the_slots_of_the_range() {
    let (_mem, enc) = setup();
    let id = BlobId(901);
    let data = pattern(3 * CHUNK + 100, 4);
    make_blob(&enc, id, &data);
    let f = enc.open(id, true).unwrap();
    f.set_len(8 * CHUNK_SIZE).unwrap();
    f.punch_hole(CHUNK_SIZE, CHUNK_SIZE).unwrap();
    assert!(f.has_data(0, 10).unwrap());
    assert!(!f.has_data(CHUNK_SIZE, CHUNK_SIZE).unwrap());
    assert!(f.has_data(CHUNK_SIZE, CHUNK_SIZE + 1).unwrap());
    assert!(!f.has_data(5 * CHUNK_SIZE, 3 * CHUNK_SIZE).unwrap());
    assert!(!f.has_data(0, 0).unwrap());
}

#[test]
fn has_hole_asks_about_the_inside_of_each_slot() {
    let (_mem, enc) = setup();
    let id = BlobId(902);
    let f = {
        make_blob(&enc, id, b"");
        enc.open(id, true).unwrap()
    };
    // Written out of order without preallocation: chunks 0 and 3.
    f.write_at(&pattern(CHUNK, 5), 0).unwrap();
    f.write_at(&pattern(CHUNK, 6), 3 * CHUNK_SIZE).unwrap();
    assert!(!f.has_hole(0, CHUNK_SIZE).unwrap());
    assert!(!f.has_hole(3 * CHUNK_SIZE, CHUNK_SIZE).unwrap());
    assert!(f.has_hole(0, 2 * CHUNK_SIZE).unwrap());
    assert!(f.has_hole(2 * CHUNK_SIZE - 1, 2).unwrap());
    // A partial write fills its whole chunk.
    f.write_at(b"x", CHUNK_SIZE + 7).unwrap();
    assert!(!f.has_hole(0, 2 * CHUNK_SIZE).unwrap());
    assert!(f.has_hole(0, 4 * CHUNK_SIZE).unwrap());
    // Past the end, and a punched chunk.
    assert!(f.has_hole(3 * CHUNK_SIZE, CHUNK_SIZE + 1).unwrap());
    f.punch_hole(0, CHUNK_SIZE).unwrap();
    assert!(f.has_hole(0, 1).unwrap());
    assert!(!f.has_hole(0, 0).unwrap());
}

/// The tier engine uploads a blob to L2 in pieces (4 MiB chunks there; two
/// encrypted chunks here), in any order, while the source keeps growing:
/// it sets the length of the L2 blob to the current source length and then
/// writes one piece. Every piece written before must read back intact,
/// unless it holds the old length (its encrypted tail is rewritten on
/// growth, and the engine keeps such a piece dirty).
#[test]
fn piecewise_upload_out_of_order_while_growing() {
    let (mem, enc) = setup();
    let id = BlobId(901);
    let piece = 2 * CHUNK;
    let f = enc.create(id).unwrap();
    f.sync().unwrap();
    drop(f);
    enc.commit(id).unwrap();
    let f = enc.open(id, true).unwrap();
    let mut src = pattern(3 * piece + 777, 9);
    // (source length at the time, piece index)
    let steps: [(usize, usize); 6] = [
        (2 * piece + 500, 1),
        (2 * piece + 500, 2),
        (3 * piece + 777, 0),
        (3 * piece + 777, 2),
        (3 * piece + 777, 3),
        (3 * piece + 777, 1),
    ];
    let mut uploaded: Vec<(usize, Vec<u8>)> = Vec::new();
    let mut old_len = 0usize;
    for (round, &(len, p)) in steps.iter().enumerate() {
        // The source changes between rounds (a writer), also in pieces
        // uploaded before.
        src[round * 3] ^= 0x55;
        let raw_before = mem.raw(id);
        f.set_len(len as u64).unwrap();
        let a = p * piece;
        let b = ((p + 1) * piece).min(len);
        f.write_at(&src[a..b], a as u64).unwrap();
        f.sync().unwrap();
        uploaded.retain(|(q, _)| *q != p);
        uploaded.push((p, src[a..b].to_vec()));
        // Every piece uploaded so far reads back as uploaded, also through
        // a fresh handle (a reader). The piece that held the old length
        // got its encrypted tail rewritten, with the same plaintext.
        let reader = enc.open(id, false).unwrap();
        for (q, bytes) in &uploaded {
            let mut buf = vec![0u8; bytes.len()];
            assert_eq!(
                reader.read_at(&mut buf, (q * piece) as u64).unwrap(),
                bytes.len()
            );
            assert_eq!(&buf, bytes, "piece {q} after round {round}");
        }
        // Pieces other than the written one and the one holding the old
        // length keep their ciphertext on disk.
        for q in 0..p {
            if q == old_len / piece {
                continue;
            }
            let (s, e) = (
                (HEADER_SIZE + (q * 2) as u64 * SLOT_SIZE) as usize,
                (HEADER_SIZE + (q * 2 + 2) as u64 * SLOT_SIZE) as usize,
            );
            let now = mem.raw(id);
            if e <= raw_before.len() && e <= now.len() {
                assert_eq!(raw_before[s..e], now[s..e], "piece {q} re-encrypted");
            }
        }
        old_len = len;
    }
}

/// A read of many chunks reads their ciphertext with one read of the inner
/// file per `READ_BATCH` chunks, not one per chunk, and decrypts each.
#[test]
fn a_read_of_many_chunks_is_one_read_of_the_inner_file() {
    let (mem, enc) = setup();
    let id = BlobId(91);
    let mut data: Vec<u8> = (0..(70 * C + 1000)).map(|i| (i % 251) as u8 | 1).collect();
    // A hole in the middle reads as zeros.
    data[3 * C..4 * C].fill(0);
    let f = enc.create(id).unwrap();
    f.write_at(&data[..3 * C], 0).unwrap();
    f.write_at(&data[4 * C..], 4 * C as u64).unwrap();
    f.sync().unwrap();
    drop(f);
    enc.commit(id).unwrap();
    let r = enc.open_random(id).unwrap();
    // The first read loads the header.
    r.read_at(&mut [0u8; 1], 0).unwrap();
    let n0 = mem.random_reads.load(Ordering::SeqCst);
    // 1 MiB from the middle of chunk 2: 17 chunks, one read.
    let off = 2 * C + 100;
    let mut buf = vec![0u8; 1 << 20];
    assert_eq!(r.read_at(&mut buf, off as u64).unwrap(), buf.len());
    assert!(buf == data[off..off + buf.len()]);
    assert_eq!(mem.random_reads.load(Ordering::SeqCst) - n0, 1);
    // The whole blob: 71 chunks, two reads, and a short last chunk.
    let n0 = mem.random_reads.load(Ordering::SeqCst);
    let mut all = vec![0u8; data.len() + 10];
    assert_eq!(r.read_at(&mut all, 0).unwrap(), data.len());
    assert!(all[..data.len()] == data[..]);
    assert_eq!(mem.random_reads.load(Ordering::SeqCst) - n0, 2);
    // A tampered chunk inside the range fails the read.
    let mut raw = mem.raw(id);
    let at = (HEADER_SIZE + 5 * SLOT_SIZE + 40) as usize;
    raw[at] ^= 1;
    mem.set_raw(id, raw);
    let r = enc.open(id, false).unwrap();
    assert!(r.read_at(&mut buf, 0).is_err());
}
