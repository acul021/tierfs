//! Tests of early uploads slot by slot: pieces that do not line up with
//! the slots or chunks, the quiet time per slot, holes, and early upload
//! passes over many blobs.

use super::*;

const C: u64 = tierfs_core::CHUNK_SIZE;
const CU: usize = C as usize;
const S: u64 = tierfs_core::SLOT_SIZE;
const SU: usize = S as usize;
/// The blob of the early-upload file, inode 7.
const E: BlobId = BlobId(0xe);
const EINO: Ino = 7;
const UPLOADED: &str = "tierfs_slots_uploaded_total{rule=\"default\"}";
const REUPLOADED: &str = "tierfs_slots_reuploaded_total{rule=\"default\"}";
const CHUNKS_AGAIN: &str = "tierfs_chunks_reuploaded_total{rule=\"default\"}";
const CHUNKS_EARLY: &str = "tierfs_chunks_uploaded_early_total{rule=\"default\"}";

pub(super) fn pattern(n: usize, seed: u8) -> Vec<u8> {
    (0..n)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed) | 1)
        .collect()
}

/// An engine with metrics and a sparse L1.
pub(super) fn sparse_env(c: TierConfig, l1_total: u64) -> (Env, Arc<Metrics>) {
    let (e, m) = metrics_env_with(c, l1_total);
    e.l1.s.sparse.store(true, Ordering::SeqCst);
    (e, m)
}

/// An empty pinned file `ino` (blob `id`) under an `upload_early` rule,
/// open for writing.
pub(super) fn early_empty(e: &Env, id: BlobId, ino: Ino) -> Arc<Handle> {
    e.l1.put(id, b"");
    e.meta.add_blob(id, 0, true, false, true, 0);
    e.meta.add_inode(ino, id, Policy::Pinned);
    e.meta.set_early(ino, true);
    Arc::new(e.tier.open_ino(ino, true).expect("open"))
}

/// The value of the series `name` (with labels), 0 if absent.
pub(super) fn value(m: &Metrics, name: &str) -> u64 {
    m.encode()
        .expect("encode")
        .lines()
        .find_map(|l| l.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
        .unwrap_or(0)
}

pub(super) fn dirty(e: &Env, id: BlobId) -> Vec<bool> {
    let map = e.meta.map(id);
    (0..map.count()).map(|i| map.dirty.get(i)).collect()
}

/// Slots of `data` that hold a byte that is not zero.
fn data_slots(data: &[u8]) -> u64 {
    data.chunks(SU)
        .filter(|s| s.iter().any(|&b| b != 0))
        .count() as u64
}

/// Counts the data writes to a store.
fn count_writes(s: &MemStore) -> Arc<AtomicUsize> {
    let n = Arc::new(AtomicUsize::new(0));
    let n2 = Arc::clone(&n);
    *lock(&s.s.on_write) = Some(Box::new(move |_| {
        n2.fetch_add(1, Ordering::SeqCst);
    }));
    n
}

/// A writer that fills the file out of order in pieces that line up with
/// neither the slots nor the chunks (3 MiB + 100 bytes), with an upload
/// pass after each piece, as if every piece was followed by a quiet gap.
/// Every slot is uploaded once, except the slots that a piece boundary
/// splits and whose first part went up before the second arrived: each
/// of those once more.
#[test]
fn misaligned_pieces_upload_each_slot_once_except_split_ones() {
    let (e, m) = sparse_env(cfg(), 1 << 40);
    let p = 3 * CU / 4 + 100;
    let data = pattern(4 * p, 8);
    let w = early_empty(&e, E, EINO);
    let piece = |k: usize| w.write_at(&data[k * p..(k + 1) * p], (k * p) as u64);
    // Piece 1, then 0: the slot at the boundary 1 goes up twice.
    piece(1).expect("piece 1");
    e.tier.upload_pass().expect("upload");
    piece(0).expect("piece 0");
    e.tier.upload_pass().expect("upload");
    // Piece 3 grows the file, then piece 2 fills the gap: the slots at
    // the boundaries 2 and 3 go up twice.
    piece(3).expect("piece 3");
    e.tier.upload_pass().expect("upload");
    piece(2).expect("piece 2");
    e.tier.upload_pass().expect("upload");
    assert_eq!(value(&m, REUPLOADED), 3);
    assert_eq!(value(&m, UPLOADED), data_slots(&data) + 3);
    // The writer is still registered: nothing is clean yet.
    assert!(dirty(&e, E).iter().all(|&d| d));
    drop(w);
    e.tier.upload_pass().expect("upload");
    assert!(dirty(&e, E).iter().all(|&d| !d));
    assert_eq!(e.l2.get(E).as_deref(), Some(&data[..]));
    // No slot went up again with the sync point, and no chunk was clean
    // before.
    assert_eq!(value(&m, UPLOADED), data_slots(&data) + 3);
    assert_eq!(value(&m, CHUNKS_AGAIN), 0);
    assert_eq!(value(&m, CHUNKS_EARLY), e.meta.map(E).count());
}

/// Many small pieces that line up with nothing, in a scrambled order, with
/// an upload pass after every few: the slots uploaded twice are at most
/// the piece boundaries, and the file in L2 is right.
#[test]
fn scrambled_small_pieces_reupload_at_most_one_slot_per_boundary() {
    let (e, m) = sparse_env(cfg(), 1 << 40);
    let p = 100 * 1024 + 37;
    let n = 120;
    let data = pattern(n * p, 3);
    let w = early_empty(&e, E, EINO);
    // A fixed permutation of the pieces (a step coprime to their number).
    let order: Vec<usize> = (0..n).map(|i| (i * 47 + 11) % n).collect();
    for (k, &i) in order.iter().enumerate() {
        w.write_at(&data[i * p..(i + 1) * p], (i * p) as u64)
            .expect("piece");
        if k % 3 == 2 {
            e.tier.upload_pass().expect("upload");
        }
    }
    drop(w);
    e.tier.upload_pass().expect("upload");
    assert!(dirty(&e, E).iter().all(|&d| !d));
    assert_eq!(e.l2.get(E).as_deref(), Some(&data[..]));
    let again = value(&m, REUPLOADED);
    assert!(again <= (n - 1) as u64, "{again} slots uploaded twice");
    assert_eq!(value(&m, UPLOADED), data_slots(&data) + again);
}

/// Each slot waits for its own quiet time: a slot written later does not
/// hold back the slots written before it, also in the same chunk.
#[test]
fn each_slot_waits_for_its_own_quiet_time() {
    let mut c = cfg();
    c.chunk_quiet = Duration::from_millis(300);
    let (e, m) = sparse_env(c, 1 << 40);
    let data = pattern(4 * SU, 4);
    let w = early_empty(&e, E, EINO);
    w.write_at(&data[..2 * SU], 0).expect("first part");
    std::thread::sleep(Duration::from_millis(400));
    w.write_at(&data[2 * SU..], 2 * S).expect("second part");
    e.tier.upload_pass().expect("upload");
    assert_eq!(value(&m, UPLOADED), 2, "the quiet slots only");
    std::thread::sleep(Duration::from_millis(400));
    e.tier.upload_pass().expect("upload");
    assert_eq!(value(&m, UPLOADED), 4);
    assert_eq!(value(&m, REUPLOADED), 0);
    drop(w);
    e.tier.upload_pass().expect("upload");
    assert_eq!(e.l2.get(E).as_deref(), Some(&data[..]));
}

/// A chunk never written is a hole: its slots are taken without a write
/// to L2, and count nowhere. A slot of zeros written by the application is
/// no upload either: L2 gets a hole there too.
#[test]
fn slots_of_zeros_are_holes_in_l2_and_no_uploads() {
    let (e, m) = sparse_env(cfg(), 1 << 40);
    let w = early_empty(&e, E, EINO);
    let mut data = pattern(CU, 7);
    data[SU..2 * SU].fill(0);
    w.write_at(&data, C).expect("chunk 1");
    let writes = count_writes(&e.l2);
    drop(w);
    e.tier.upload_pass().expect("upload");
    assert_eq!(dirty(&e, E), vec![false, false]);
    // One write per slot with data.
    assert_eq!(writes.load(Ordering::SeqCst), 63);
    assert_eq!(value(&m, UPLOADED), 63);
    let l2 = e.l2.get(E).expect("l2");
    assert!(l2[..CU].iter().all(|&b| b == 0));
    assert_eq!(&l2[CU..], &data[..]);
    let map = e.meta.map(E);
    assert!(!map.data.any_in(0, 64) && !map.data.get(65));
    assert!(map.data.get(64) && map.data.all_in(66, 128));
}

/// A slot that becomes zeros after its upload is punched in L2, and its
/// bit goes with the next sync point.
#[test]
fn a_slot_overwritten_with_zeros_becomes_a_hole_in_l2() {
    let (e, m) = sparse_env(cfg(), 1 << 40);
    let data = pattern(2 * SU, 5);
    let w = early_empty(&e, E, EINO);
    w.write_at(&data, 0).expect("write");
    e.tier.upload_pass().expect("upload");
    w.sync().expect("sync");
    assert!(e.meta.map(E).data.all());
    w.write_at(&[0u8; SU], 0).expect("zeros");
    e.tier.upload_pass().expect("upload");
    w.sync().expect("sync");
    let map = e.meta.map(E);
    assert_eq!((map.data.get(0), map.data.get(1)), (false, true));
    assert!(e.l2.punched(E) >= S);
    assert_eq!(value(&m, UPLOADED), 2);
    drop(w);
    let r = e.tier.open_ino(EINO, false).expect("open");
    let mut want = data.clone();
    want[..SU].fill(0);
    assert_eq!(read_all(&r, 2 * SU), want);
}

/// More early blobs than one candidate batch: one pass uploads the slots
/// of all of them.
#[test]
fn one_pass_reaches_early_blobs_past_the_first_batch() {
    let (e, m) = sparse_env(cfg(), 1 << 40);
    let mut writers = Vec::new();
    for k in 0..(UPLOAD_BATCH as u64 + 6) {
        let w = early_empty(&e, BlobId(0x1000 + u128::from(k)), 1000 + k);
        w.write_at(b"late piece", 4096).expect("write");
        writers.push(w);
    }
    e.tier.upload_pass().expect("upload");
    assert_eq!(value(&m, UPLOADED), UPLOAD_BATCH as u64 + 6);
    drop(writers);
    e.tier.upload_pass().expect("upload");
    for k in 0..(UPLOAD_BATCH as u128 + 6) {
        assert!(!e.meta.state(BlobId(0x1000 + k)).dirty);
    }
}

/// Early blobs written all the time during a pass, more than one batch
/// of them: each write moves the blob to the end of the order by last
/// write. The pass still visits each of them once, also those past the
/// first batch, and the other blobs get their turn.
#[test]
fn early_blobs_written_during_a_pass_do_not_keep_it_going() {
    let (e, m) = sparse_env(cfg(), 1 << 40);
    let ids: Vec<BlobId> = (0..(UPLOAD_BATCH as u64 + 6))
        .map(|k| BlobId(0x1000 + u128::from(k)))
        .collect();
    let mut writers = Vec::new();
    for (k, &id) in ids.iter().enumerate() {
        let w = early_empty(&e, id, 1000 + k as u64);
        w.write_at(b"a piece", 4096).expect("write");
        writers.push(w);
    }
    e.l1.put(A, b"tiered");
    e.meta.add_blob(A, 6, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    // Every candidate query writes all early blobs again (in the
    // metadata, as a write does), after it read them.
    let calls = Arc::new(AtomicUsize::new(0));
    {
        let meta = Arc::downgrade(&e.meta);
        let calls = Arc::clone(&calls);
        let ids = ids.clone();
        *lock(&e.meta.after_early_candidates) = Some(Box::new(move || {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            assert!(n < 100, "the walk does not end");
            let Some(meta) = meta.upgrade() else {
                return;
            };
            for &id in &ids {
                meta.touch_write(id, SystemTime::now()).expect("touch");
            }
        }));
    }
    e.tier.upload_pass().expect("upload");
    *lock(&e.meta.after_early_candidates) = None;
    assert_eq!(calls.load(Ordering::SeqCst), 1, "candidate queries");
    assert_eq!(value(&m, UPLOADED), ids.len() as u64);
    assert!(!e.meta.state(A).dirty, "the other blobs had their turn");
}

/// While early blobs wait, the whole-blob uploads of the other blobs keep
/// one upload worker free for them.
#[test]
fn whole_blob_uploads_leave_a_worker_to_the_early_blobs() {
    let e = env();
    let w = early_empty(&e, E, EINO);
    w.write_at(&pattern(CU, 9), 0).expect("write");
    drop(w);
    e.l1.put(A, b"tiered");
    e.meta.add_blob(A, 6, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    // Another worker (of two) is in a whole-blob upload.
    let other = NormalSlot::try_new(&e.tier, true).expect("first worker");
    assert!(NormalSlot::try_new(&e.tier, true).is_none());
    assert!(NormalSlot::try_new(&e.tier, false).is_some());
    e.tier.upload_pass().expect("upload");
    assert!(!e.meta.state(E).dirty, "the early blob is uploaded");
    assert!(e.meta.state(A).dirty, "the whole-blob upload waits");
    drop(other);
    e.tier.upload_pass().expect("upload");
    assert!(!e.meta.state(A).dirty);
}

/// A blob that chunk uploads write into is not uploaded whole once it
/// leaves its early rule: that would replace the L2 blob under the slots
/// that wait for a sync point.
#[test]
fn a_blob_with_slot_uploads_is_not_uploaded_whole_after_a_move() {
    let (e, m) = sparse_env(cfg(), 1 << 40);
    let data = pattern(2 * CU, 6);
    let w = early_empty(&e, E, EINO);
    w.write_at(&data, 0).expect("write");
    e.tier.upload_pass().expect("upload");
    drop(w);
    // The move: the inode becomes tiered without the early option.
    e.meta.add_inode(EINO, E, Policy::Tiered);
    e.meta.set_early(EINO, false);
    let writes = count_writes(&e.l2);
    e.tier.upload_pass().expect("upload");
    assert!(!e.meta.state(E).dirty);
    assert_eq!(writes.load(Ordering::SeqCst), 0, "nothing uploaded again");
    assert_eq!(e.l2.get(E).as_deref(), Some(&data[..]));
    assert_eq!(value(&m, REUPLOADED), 0);
}

/// A worker decides on a whole upload of a tiered blob that chunk uploads
/// never wrote into. Before it takes the claim, the file moves under an
/// `upload_early` rule, a writer opens it, and another worker uploads its
/// slots into a new L2 blob. The whole upload must not replace that L2
/// blob: its flip fails (a writer is open), and the slots uploaded later
/// would go into the replaced blob while the sync point marks them clean.
#[test]
fn a_stale_whole_upload_decision_does_not_replace_the_l2_blob() {
    let (e, _m) = sparse_env(cfg(), 1 << 40);
    let w = early_empty(&e, E, EINO);
    e.meta.add_inode(EINO, E, Policy::Tiered);
    e.meta.set_early(EINO, false);
    let first = pattern(2 * CU, 7);
    w.write_at(&first, 0).expect("write");
    drop(w);
    // The decision of the first worker: no chunk in L2, no L2 blob.
    {
        let cell = e.tier.chunk_cell(E).expect("cell");
        let st = cell.lock();
        assert!(!st.l2_blob && !st.map.l2.any());
    }
    // The move, a writer, and the slot uploads of the other worker.
    e.meta.add_inode(EINO, E, Policy::Pinned);
    e.meta.set_early(EINO, true);
    let w = e.tier.open_ino(EINO, true).expect("open");
    w.write_at(b"second", 10).expect("write");
    e.tier.upload_pass().expect("upload");
    assert!(e.tier.chunk_cell(E).expect("cell").lock().l2_blob);
    // The first worker goes on with its decision.
    let l2 = e.tier.l2.clone().expect("l2");
    let r = {
        let claim = e.tier.try_claim(E).expect("claim");
        e.tier.upload_one(&*l2, &claim).expect("upload")
    };
    // More writes, uploaded slot by slot, then the writer goes.
    w.write_at(b"third", C + 3).expect("write");
    e.tier.upload_pass().expect("upload");
    drop(w);
    e.tier.upload_pass().expect("upload");
    assert_eq!(dirty(&e, E), vec![false, false]);
    let mut want = first;
    want[10..16].copy_from_slice(b"second");
    want[CU + 3..CU + 8].copy_from_slice(b"third");
    assert_eq!(e.l2.get(E).as_deref(), Some(&want[..]));
    assert_eq!(r, crate::Whole::InPlace);
}

// -- the real L1 stores ------------------------------------------------------

/// An engine with a real L1 store (a directory, plain or encrypted) and
/// an empty early file in it.
fn real_env(encrypt: bool) -> (tempfile::TempDir, Env, Arc<Metrics>, Arc<Handle>) {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::create_dir(dir.path().join("l1")).expect("mkdir");
    let local = tierfs_store::LocalDirStore::new(dir.path().join("l1")).expect("store");
    let l1: Arc<dyn BlobStore> = if encrypt {
        Arc::new(tierfs_crypt::EncryptedStore::new(local, [7u8; 32]))
    } else {
        Arc::new(local)
    };
    let m = Arc::new(Metrics::new());
    let meta = Arc::new(FakeMeta::default());
    let l2 = MemStore::new(1 << 40);
    let tier = Tier::with_metrics(
        meta.clone() as Arc<dyn MetaStore>,
        Arc::clone(&l1),
        Some(l2.clone() as Arc<dyn BlobStore>),
        cfg(),
        Some(m.clone()),
    );
    let f = l1.create(E).expect("create");
    f.sync().expect("sync");
    drop(f);
    l1.commit(E).expect("commit");
    meta.add_blob(E, 0, true, false, true, 0);
    meta.add_inode(EINO, E, Policy::Pinned);
    meta.set_early(EINO, true);
    // Only `meta`, `tier` and `l2` are used; `l1` stands in.
    let e = Env {
        tier,
        meta,
        l1: MemStore::new(0),
        l2,
    };
    let w = Arc::new(e.tier.open_ino(EINO, true).expect("open"));
    (dir, e, m, w)
}

fn pieces_in_a_real_l1(encrypt: bool) {
    let (_dir, e, m, w) = real_env(encrypt);
    let p = 3 * CU / 4 + 100;
    let data = pattern(3 * p, 10);
    for k in [2, 0, 1] {
        w.write_at(&data[k * p..(k + 1) * p], (k * p) as u64)
            .expect("piece");
        e.tier.upload_pass().expect("upload");
    }
    // Boundaries 2 (piece 2 first) and 1 (piece 0 before piece 1).
    assert_eq!(value(&m, REUPLOADED), 2);
    assert_eq!(value(&m, UPLOADED), data_slots(&data) + 2);
    drop(w);
    e.tier.upload_pass().expect("upload");
    assert!(dirty(&e, E).iter().all(|&d| !d));
    assert_eq!(e.l2.get(E).as_deref(), Some(&data[..]));
}

#[test]
fn misaligned_pieces_in_a_plain_l1() {
    pieces_in_a_real_l1(false);
}

#[test]
fn misaligned_pieces_in_an_encrypted_l1() {
    pieces_in_a_real_l1(true);
}
