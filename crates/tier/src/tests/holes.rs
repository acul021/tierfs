//! Tests of early uploads of chunks with holes (`chunk_hole_wait`), and of
//! early upload passes over many blobs.

use super::*;

const C: u64 = tierfs_core::CHUNK_SIZE;
const CU: usize = C as usize;
/// The blob of the early-upload file, inode 7.
const E: BlobId = BlobId(0xe);
const EINO: Ino = 7;
const DEFERRED: &str = "tierfs_chunks_deferred_holes_total{rule=\"default\"}";
const REUPLOADED: &str = "tierfs_chunks_reuploaded_total{rule=\"default\"}";

fn pattern(n: usize, seed: u8) -> Vec<u8> {
    (0..n)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed) | 1)
        .collect()
}

/// Chunks with holes wait for 30 minutes.
fn hole_cfg() -> TierConfig {
    let mut c = cfg();
    c.chunk_hole_wait = Duration::from_secs(30 * 60);
    c
}

/// An engine with metrics and a sparse L1.
fn sparse_env(c: TierConfig, l1_total: u64) -> (Env, Arc<Metrics>) {
    let (e, m) = metrics_env_with(c, l1_total);
    e.l1.s.sparse.store(true, Ordering::SeqCst);
    (e, m)
}

/// An empty pinned file `ino` (blob `id`) under an `upload_early` rule,
/// open for writing.
fn early_empty(e: &Env, id: BlobId, ino: Ino) -> Arc<Handle> {
    e.l1.put(id, b"");
    e.meta.add_blob(id, 0, true, false, true, 0);
    e.meta.add_inode(ino, id, Policy::Pinned);
    e.meta.set_early(ino, true);
    Arc::new(e.tier.open_ino(ino, true).expect("open"))
}

/// The value of the series `name` (with labels), 0 if absent.
fn value(m: &Metrics, name: &str) -> u64 {
    m.encode()
        .expect("encode")
        .lines()
        .find_map(|l| l.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
        .unwrap_or(0)
}

fn forced(m: &Metrics, reason: &str) -> u64 {
    value(
        m,
        &format!("tierfs_chunks_holes_forced_total{{reason=\"{reason}\",rule=\"default\"}}"),
    )
}

fn dirty(e: &Env, id: BlobId) -> Vec<bool> {
    let map = e.meta.map(id);
    (0..map.count()).map(|i| map.dirty.get(i)).collect()
}

/// Chunk 1 of a two-chunk file with its first half not written yet.
fn half_written(e: &Env, data: &[u8]) -> Arc<Handle> {
    let w = early_empty(e, E, EINO);
    w.write_at(&data[..CU], 0).expect("chunk 0");
    w.write_at(&data[CU + CU / 2..], C + C / 2)
        .expect("end of chunk 1");
    w
}

#[test]
fn a_chunk_with_holes_waits_until_it_is_filled() {
    let (e, m) = sparse_env(hole_cfg(), 1 << 40);
    let data = pattern(2 * CU, 1);
    let w = half_written(&e, &data);
    // Chunk 0 goes up, chunk 1 waits.
    assert_eq!(e.tier.upload_pass().expect("upload"), 1);
    assert_eq!(dirty(&e, E), vec![false, true]);
    assert_eq!(value(&m, DEFERRED), 1);
    // Counted once, not once per pass.
    e.tier.upload_pass().expect("upload");
    assert_eq!(value(&m, DEFERRED), 1);
    assert_eq!(dirty(&e, E), vec![false, true]);
    // The missing piece arrives: the chunk goes up, once.
    w.write_at(&data[CU..CU + CU / 2], C).expect("fill");
    assert_eq!(e.tier.upload_pass().expect("upload"), 1);
    assert_eq!(dirty(&e, E), vec![false, false]);
    assert_eq!(e.l2.get(E).as_deref(), Some(&data[..]));
    assert_eq!(value(&m, REUPLOADED), 0);
    assert_eq!(forced(&m, "pressure") + forced(&m, "hole_wait"), 0);
}

#[test]
fn a_chunk_with_holes_is_uploaded_below_min_free() {
    let mut c = hole_cfg();
    c.min_free = 1 << 41;
    let (e, m) = sparse_env(c, 1 << 40);
    let data = pattern(2 * CU, 2);
    let _w = half_written(&e, &data);
    assert_eq!(e.tier.upload_pass().expect("upload"), 1);
    assert_eq!(dirty(&e, E), vec![false, false]);
    assert_eq!(forced(&m, "pressure"), 1);
    assert_eq!(value(&m, DEFERRED), 0);
    let l2 = e.l2.get(E).expect("l2");
    assert!(l2[CU..CU + CU / 2].iter().all(|&b| b == 0));
    assert_eq!(&l2[CU + CU / 2..], &data[CU + CU / 2..]);
}

#[test]
fn a_chunk_with_holes_is_uploaded_while_a_write_waits_for_space() {
    let (e, m) = sparse_env(hole_cfg(), 1 << 40);
    let data = pattern(2 * CU, 3);
    let _w = half_written(&e, &data);
    e.tier.upload_pass().expect("upload");
    assert_eq!(dirty(&e, E), vec![false, true]);
    e.tier.space_waiters.fetch_add(1, Ordering::SeqCst);
    assert_eq!(e.tier.upload_pass().expect("upload"), 1);
    e.tier.space_waiters.fetch_sub(1, Ordering::SeqCst);
    assert_eq!(dirty(&e, E), vec![false, false]);
    assert_eq!(forced(&m, "pressure"), 1);
    assert_eq!(value(&m, DEFERRED), 1);
}

#[test]
fn a_chunk_with_holes_is_uploaded_after_chunk_hole_wait() {
    let mut c = hole_cfg();
    c.chunk_hole_wait = Duration::from_millis(1);
    let (e, m) = sparse_env(c, 1 << 40);
    let data = pattern(2 * CU, 4);
    let _w = half_written(&e, &data);
    std::thread::sleep(Duration::from_millis(20));
    assert_eq!(e.tier.upload_pass().expect("upload"), 1);
    assert_eq!(dirty(&e, E), vec![false, false]);
    assert_eq!(forced(&m, "hole_wait"), 1);
    assert_eq!(value(&m, DEFERRED), 0);
}

#[test]
fn chunk_hole_wait_zero_uploads_chunks_with_holes_at_once() {
    let mut c = hole_cfg();
    c.chunk_hole_wait = Duration::ZERO;
    let (e, m) = sparse_env(c, 1 << 40);
    let data = pattern(2 * CU, 5);
    let _w = half_written(&e, &data);
    assert_eq!(e.tier.upload_pass().expect("upload"), 1);
    assert_eq!(dirty(&e, E), vec![false, false]);
    assert_eq!(value(&m, DEFERRED), 0);
    assert_eq!(forced(&m, "hole_wait") + forced(&m, "pressure"), 0);
}

#[test]
fn a_chunk_with_holes_is_uploaded_after_a_move_out_of_the_early_rule() {
    let (e, m) = sparse_env(hole_cfg(), 1 << 40);
    let data = pattern(2 * CU, 6);
    let w = half_written(&e, &data);
    e.tier.upload_pass().expect("upload");
    assert_eq!(dirty(&e, E), vec![false, true]);
    drop(w);
    // The move: the inode becomes tiered without the early option. The
    // usual path uploads the rest, holes or not.
    e.meta.add_inode(EINO, E, Policy::Tiered);
    e.meta.set_early(EINO, false);
    assert_eq!(e.tier.upload_pass().expect("upload"), 1);
    assert!(!e.meta.state(E).dirty);
    let l2 = e.l2.get(E).expect("l2");
    assert_eq!(&l2[..CU], &data[..CU]);
    assert!(l2[CU..CU + CU / 2].iter().all(|&b| b == 0));
    assert_eq!(value(&m, REUPLOADED), 0);
}

#[test]
fn a_chunk_that_is_a_hole_as_a_whole_is_uploaded_as_before() {
    let (e, m) = sparse_env(hole_cfg(), 1 << 40);
    let w = early_empty(&e, E, EINO);
    // Chunk 0 is never written; chunk 1 is written whole.
    let data = pattern(CU, 7);
    w.write_at(&data, C).expect("chunk 1");
    let writes = Arc::new(AtomicUsize::new(0));
    {
        let n = Arc::clone(&writes);
        *lock(&e.l2.s.on_write) = Some(Box::new(move |_| {
            n.fetch_add(1, Ordering::SeqCst);
        }));
    }
    assert_eq!(e.tier.upload_pass().expect("upload"), 1);
    assert_eq!(dirty(&e, E), vec![false, false]);
    // Only chunk 1 has bytes to write.
    assert_eq!(writes.load(Ordering::SeqCst), CU / COPY_BUF);
    assert_eq!(value(&m, DEFERRED), 0);
    let l2 = e.l2.get(E).expect("l2");
    assert!(l2[..CU].iter().all(|&b| b == 0));
    assert_eq!(&l2[CU..], &data[..]);
}

/// A writer that fills the file out of order in pieces that do not line
/// up with the chunks (3 MiB pieces, 4 MiB chunks), with an upload pass
/// after each piece, as if every piece was followed by a quiet gap. No
/// chunk is uploaded before it is complete, so none is uploaded twice.
#[test]
fn pieces_across_chunk_boundaries_upload_each_chunk_once() {
    let (e, m) = sparse_env(hole_cfg(), 1 << 40);
    let p = 3 * CU / 4;
    let data = pattern(4 * p, 8);
    let w = early_empty(&e, E, EINO);
    let piece = |k: usize| w.write_at(&data[k * p..(k + 1) * p], (k * p) as u64);
    // Piece 1: chunk 0 lacks its start, chunk 1 ends in the blob's end.
    piece(1).expect("piece 1");
    assert_eq!(e.tier.upload_pass().expect("upload"), 0);
    piece(0).expect("piece 0");
    e.tier.upload_pass().expect("upload");
    assert_eq!(dirty(&e, E), vec![false, true]);
    // Piece 3 grows the file: chunks 1 and 2 each lack a part.
    piece(3).expect("piece 3");
    e.tier.upload_pass().expect("upload");
    assert_eq!(dirty(&e, E), vec![false, true, true]);
    piece(2).expect("piece 2");
    e.tier.upload_pass().expect("upload");
    assert_eq!(dirty(&e, E), vec![false, false, false]);
    assert_eq!(e.l2.get(E).as_deref(), Some(&data[..]));
    assert_eq!(value(&m, REUPLOADED), 0);
    assert_eq!(
        value(&m, "tierfs_chunks_uploaded_early_total{rule=\"default\"}"),
        3
    );
    assert_eq!(value(&m, DEFERRED), 3);
}

/// More early blobs than one candidate batch, and only blobs past the
/// first batch (by last write) have a chunk to upload: one pass reaches
/// them.
#[test]
fn one_pass_reaches_early_blobs_past_the_first_batch() {
    let (e, _m) = sparse_env(hole_cfg(), 1 << 40);
    let mut writers = Vec::new();
    // Written first: the oldest writes, each with a hole at its start.
    for k in 0..(UPLOAD_BATCH as u64 + 6) {
        let w = early_empty(&e, BlobId(0x1000 + u128::from(k)), 1000 + k);
        w.write_at(b"late piece", 4096).expect("write");
        writers.push(w);
    }
    let full: Vec<BlobId> = (0..2).map(|k| BlobId(0x2000 + k)).collect();
    for (k, &id) in full.iter().enumerate() {
        let w = early_empty(&e, id, 2000 + k as u64);
        w.write_at(&pattern(CU, k as u8), 0).expect("write");
        writers.push(w);
    }
    assert_eq!(e.tier.upload_pass().expect("upload"), 2);
    for id in full {
        assert!(!e.meta.state(id).dirty, "{id:?} uploaded");
    }
    assert!(e.meta.state(BlobId(0x1000)).dirty);
}

/// While early blobs wait, the whole-blob uploads of the other blobs keep
/// one upload worker free for them.
#[test]
fn whole_blob_uploads_leave_a_worker_to_the_early_blobs() {
    let e = env();
    let w = early_empty(&e, E, EINO);
    w.write_at(&pattern(CU, 9), 0).expect("write");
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
        hole_cfg(),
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

fn holes_in_a_real_l1(encrypt: bool) {
    let (_dir, e, m, w) = real_env(encrypt);
    let data = pattern(2 * CU, 10);
    w.write_at(&data[..CU], 0).expect("chunk 0");
    w.write_at(&data[CU + CU / 2..], C + C / 2)
        .expect("end of chunk 1");
    e.tier.upload_pass().expect("upload");
    let sparse = dirty(&e, E) == vec![false, true];
    if sparse {
        assert_eq!(value(&m, DEFERRED), 1);
        w.write_at(&data[CU..CU + CU / 2], C).expect("fill");
        assert_eq!(e.tier.upload_pass().expect("upload"), 1);
    } else {
        eprintln!("L1 filesystem without SEEK_HOLE support, holes not checked");
    }
    assert_eq!(dirty(&e, E), vec![false, false]);
    assert_eq!(value(&m, REUPLOADED), 0);
    w.write_at(&data[CU..CU + CU / 2], C).expect("fill");
    assert_eq!(e.l2.get(E).as_deref(), Some(&data[..]));
}

#[test]
fn a_chunk_with_holes_waits_in_a_plain_l1() {
    holes_in_a_real_l1(false);
}

#[test]
fn a_chunk_with_holes_waits_in_an_encrypted_l1() {
    holes_in_a_real_l1(true);
}
