//! Tests of the chunk state: early uploads, the second eviction stage,
//! reads across L1 and L2, and write backpressure.

use super::*;

const C: u64 = tierfs_core::CHUNK_SIZE;
const CU: usize = C as usize;
/// The blob of the early-upload file, inode 7.
const E: BlobId = BlobId(0xe);
const EINO: Ino = 7;

fn pattern(n: usize, seed: u8) -> Vec<u8> {
    (0..n)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed) | 1)
        .collect()
}

/// A pinned file under an `upload_early` rule, written with `data` through
/// the returned writer.
fn early_file(e: &Env, data: &[u8]) -> Arc<Handle> {
    e.l1.put(E, b"");
    e.meta.add_blob(E, 0, true, false, true, 0);
    e.meta.add_inode(EINO, E, Policy::Pinned);
    e.meta.set_early(EINO, true);
    let w = Arc::new(e.tier.open_ino(EINO, true).expect("open"));
    w.write_at(data, 0).expect("write");
    w
}

fn read_range(h: &Handle, off: u64, len: usize) -> Vec<u8> {
    let mut buf = vec![0u8; len];
    let mut done = 0;
    while done < len {
        let n = h
            .read_at(&mut buf[done..], off + done as u64)
            .expect("read");
        if n == 0 {
            break;
        }
        done += n;
    }
    buf.truncate(done);
    buf
}

fn ready(b: crate::chunked::Begin<'_>) -> crate::chunked::WriteMark<'_> {
    match b {
        crate::chunked::Begin::Ready(m) => m,
        crate::chunked::Begin::Retry => panic!("begin_write asked to start over"),
    }
}

fn bits(b: &tierfs_core::Bits) -> Vec<bool> {
    (0..b.len()).map(|i| b.get(i)).collect()
}

/// An upload pass, then the sync points of every blob whose uploads wait
/// for one (as an `fsync` of each would run them): these tests look at
/// what uploaded chunks do once they are clean. Returns the blobs that
/// became clean.
fn up(e: &Env) -> Result<usize> {
    let n = e.tier.upload_pass()?;
    Ok(n + e.tier.sync_pending(tierfs_metrics::SyncReason::Fsync, true))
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

#[test]
fn early_upload_writes_chunks_in_place_and_cleans_them() {
    let e = env();
    let data = pattern(3 * CU + 1000, 1);
    let _w = early_file(&e, &data);
    assert_eq!(up(&e).expect("upload"), 1);
    let map = e.meta.map(E);
    assert_eq!(map.count(), 4);
    assert!(map.l2.all() && !map.dirty.any() && map.l1.all());
    assert_eq!(e.l2.get(E).as_deref(), Some(&data[..]));
    // Nothing is uploaded twice, and the pinned blob is clean now.
    assert_eq!(up(&e).expect("upload"), 0);
    let st = e.meta.state(E);
    assert!(st.in_l1 && st.in_l2 && !st.dirty);
}

#[test]
fn early_upload_waits_for_chunk_quiet() {
    let mut c = cfg();
    c.chunk_quiet = Duration::from_secs(3600);
    let e = env_with(c, true, 1 << 40);
    let w = early_file(&e, &pattern(2 * CU, 2));
    assert_eq!(up(&e).expect("upload"), 0);
    assert!(!e.l2.has(E));
    drop(w);
    // A fresh engine knows no chunk writes: the blob's last write, which
    // is recent, stands in for them.
    let mk = |quiet: Duration| {
        let mut c = cfg();
        c.chunk_quiet = quiet;
        Tier::new(
            e.meta.clone() as Arc<dyn MetaStore>,
            e.l1.clone() as Arc<dyn BlobStore>,
            Some(e.l2.clone() as Arc<dyn BlobStore>),
            c,
        )
    };
    assert_eq!(mk(Duration::from_secs(3600)).upload_pass().expect("up"), 0);
    assert_eq!(mk(Duration::ZERO).upload_pass().expect("upload"), 1);
    assert!(!e.meta.state(E).dirty);
}

#[test]
fn punched_chunks_are_read_from_l2_and_reads_span_both_layers() {
    let e = env();
    let data = pattern(3 * CU + 1000, 3);
    let w = early_file(&e, &data);
    up(&e).expect("upload");
    // Every chunk but the last one.
    assert_eq!(e.tier.punch_pass(u64::MAX, 0).expect("punch"), 3);
    let map = e.meta.map(E);
    assert_eq!(bits(&map.l1), vec![false, false, false, true]);
    assert_eq!(e.l1.punched(E), 3 * C);
    let st = e.meta.state(E);
    assert!(!st.in_l1 && st.in_l2 && !st.dirty);
    // The L1 file is sparse now; reads still see the data.
    assert!(e.l1.get(E).expect("l1")[..CU].iter().all(|&b| b == 0));
    let r = e.tier.open_ino(EINO, false).expect("open reader");
    for h in [&*w, &r] {
        assert_eq!(read_range(h, 0, data.len()), data);
        // Across the boundary of a punched chunk and the chunk in L1.
        let off = 3 * C - 10;
        assert_eq!(read_range(h, off, 20), data[3 * CU - 10..3 * CU + 10]);
    }
    // A new handle opened after the punch reads both layers too.
    drop(r);
    let r = e.tier.open(E, false).expect("open by id");
    assert_eq!(read_range(&r, C - 5, 10), data[CU - 5..CU + 5]);
}

#[test]
fn write_during_a_chunk_upload_keeps_the_chunk_dirty() {
    let e = env();
    let data = pattern(2 * CU + 5, 4);
    let w = early_file(&e, &data);
    let fired = Arc::new(AtomicBool::new(false));
    {
        let (w, fired) = (Arc::clone(&w), Arc::clone(&fired));
        *lock(&e.l2.s.on_write) = Some(Box::new(move |id| {
            if id == E && !fired.swap(true, Ordering::SeqCst) {
                // Chunk 0 is being written to L2 right now.
                w.write_at(b"XY", 10).expect("write during upload");
            }
        }));
    }
    up(&e).expect("upload");
    assert!(fired.load(Ordering::SeqCst));
    let map = e.meta.map(E);
    assert_eq!(bits(&map.dirty), vec![true, false, false]);
    assert!(!map.l2.get(0), "the raced chunk is not marked uploaded");
    // Not punchable while dirty.
    assert_eq!(e.tier.punch_pass(u64::MAX, 0).expect("punch"), 1);
    assert_eq!(bits(&e.meta.map(E).l1), vec![true, false, true]);
    // The next pass uploads it with the new bytes.
    *lock(&e.l2.s.on_write) = None;
    up(&e).expect("upload");
    let mut want = data.clone();
    want[10..12].copy_from_slice(b"XY");
    assert_eq!(e.l2.get(E).as_deref(), Some(&want[..]));
    assert!(!e.meta.map(E).dirty.any());
}

#[test]
fn a_write_after_the_upload_dirties_only_its_chunks() {
    let e = env();
    let data = pattern(3 * CU - 10, 5);
    let w = early_file(&e, &data);
    up(&e).expect("upload");
    w.write_at(b"Z", C + 1).expect("write");
    assert_eq!(bits(&e.meta.map(E).dirty), vec![false, true, false]);
    let writes = count_writes(&e.l2);
    up(&e).expect("upload");
    // One slot.
    assert_eq!(writes.load(Ordering::SeqCst), 1);
    // A write that grows the file dirties the chunk of the old end (its
    // encrypted tail in L2 changes) and the new ones.
    w.write_at(b"tail", 4 * C + 2).expect("grow");
    assert_eq!(
        bits(&e.meta.map(E).dirty),
        vec![false, false, true, true, true]
    );
}

#[test]
fn a_write_into_a_punched_chunk_brings_it_back_first() {
    let e = env();
    let data = pattern(3 * CU + 7, 6);
    let w = early_file(&e, &data);
    up(&e).expect("upload");
    e.tier.punch_pass(u64::MAX, 0).expect("punch");
    w.write_at(b"new", C + 100).expect("write");
    let map = e.meta.map(E);
    assert_eq!(bits(&map.l1), vec![false, true, false, true]);
    assert_eq!(bits(&map.dirty), vec![false, true, false, false]);
    let mut want = data.clone();
    want[CU + 100..CU + 103].copy_from_slice(b"new");
    // L1 has the whole chunk again, not just the written bytes.
    assert_eq!(&e.l1.get(E).expect("l1")[CU..2 * CU], &want[CU..2 * CU]);
    // Reads see the new bytes, L2 still has the old ones.
    assert_eq!(read_range(&w, 0, want.len()), want);
    assert_eq!(e.l2.get(E).as_deref(), Some(&data[..]));
    up(&e).expect("upload");
    assert_eq!(e.l2.get(E).as_deref(), Some(&want[..]));
}

#[test]
fn a_reader_never_sees_a_chunk_that_l2_is_still_writing() {
    let e = env();
    let data = pattern(2 * CU + 9, 7);
    let w = early_file(&e, &data);
    up(&e).expect("upload");
    e.tier.punch_pass(u64::MAX, 0).expect("punch");
    // Rewrite chunk 0 completely, then upload it while a reader reads it
    // in the middle of the L2 write.
    let new = pattern(CU, 99);
    w.write_at(&new, 0).expect("rewrite");
    let r = Arc::new(e.tier.open_ino(EINO, false).expect("reader"));
    let seen = Arc::new(Mutex::new(Vec::new()));
    {
        let (r, seen) = (Arc::clone(&r), Arc::clone(&seen));
        let pieces = Arc::new(AtomicUsize::new(0));
        *lock(&e.l2.s.on_write) = Some(Box::new(move |_| {
            // After the first 1 MiB piece: L2 holds a torn chunk 0.
            if pieces.fetch_add(1, Ordering::SeqCst) == 1 {
                lock(&seen).push(read_range(&r, 0, 2 * COPY_BUF));
            }
        }));
    }
    up(&e).expect("upload");
    let seen = lock(&seen).clone();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0], new[..2 * COPY_BUF], "read the L1 copy");
    // A chunk that is in neither layer is an error, never a guess.
    e.tier
        .change_cell(E, |m| {
            m.l1.set(1, false);
            m.l2.set(1, false);
        })
        .expect("break the map");
    let r2 = e.tier.open(E, false).expect("reader");
    let mut buf = vec![0u8; 16];
    assert!(matches!(r2.read_at(&mut buf, C), Err(Error::Corrupt(_))));
}

#[test]
fn chunks_are_punched_only_after_their_upload_was_synced() {
    let e = env();
    let data = pattern(3 * CU, 8);
    let _w = early_file(&e, &data);
    e.l2.s.fail_sync.store(true, Ordering::SeqCst);
    // The early upload fails at the sync of its first chunk.
    up(&e).expect("pass");
    let map = e.meta.map(E);
    assert!(!map.l2.any() && map.dirty.all());
    assert_eq!(e.tier.punch_pass(u64::MAX, 0).expect("punch"), 0);
    assert_eq!(e.l1.punched(E), 0);
    e.l2.s.fail_sync.store(false, Ordering::SeqCst);
    up(&e).expect("pass");
    assert_eq!(e.tier.punch_pass(u64::MAX, 0).expect("punch"), 2);
}

#[test]
fn a_lost_bit_update_leaves_the_chunk_dirty_and_it_is_uploaded_again() {
    let e = env();
    let data = pattern(2 * CU, 9);
    let w = early_file(&e, &data);
    drop(w);
    // The data reaches L2, the bit update does not (a crash right there).
    e.meta.fail_write_chunks.store(true, Ordering::SeqCst);
    assert!(up(&e).is_ok());
    assert_eq!(e.l2.get(E).as_deref().map(<[u8]>::len), Some(2 * CU));
    e.meta.fail_write_chunks.store(false, Ordering::SeqCst);
    assert!(e.meta.map(E).dirty.all());
    // After a restart (a new engine on the same metadata) the persisted
    // bits decide: everything is uploaded again.
    let t2 = Tier::new(
        e.meta.clone() as Arc<dyn MetaStore>,
        e.l1.clone() as Arc<dyn BlobStore>,
        Some(e.l2.clone() as Arc<dyn BlobStore>),
        cfg(),
    );
    assert_eq!(t2.upload_pass().expect("upload"), 1);
    assert!(!e.meta.map(E).dirty.any());
}

#[test]
fn restart_reads_through_the_persisted_bitmap() {
    let e = env();
    let data = pattern(3 * CU + 7, 10);
    let w = early_file(&e, &data);
    up(&e).expect("upload");
    e.tier.punch_pass(u64::MAX, 0).expect("punch");
    w.write_at(b"dirty", 5).expect("write");
    drop(w);
    let mut want = data.clone();
    want[5..10].copy_from_slice(b"dirty");
    // No shutdown: the cells, generations and upload order are lost.
    let t2 = Tier::new(
        e.meta.clone() as Arc<dyn MetaStore>,
        e.l1.clone() as Arc<dyn BlobStore>,
        Some(e.l2.clone() as Arc<dyn BlobStore>),
        cfg(),
    );
    let r = t2.open_ino(EINO, false).expect("open");
    assert_eq!(read_range(&r, 0, want.len()), want);
    let writes = count_writes(&e.l2);
    assert_eq!(t2.upload_pass().expect("upload"), 1);
    // Chunk 0 was dirty at the restart: all its slots go up again.
    assert_eq!(writes.load(Ordering::SeqCst), CU / SU, "only chunk 0");
    assert_eq!(e.l2.get(E).as_deref(), Some(&want[..]));
}

#[test]
fn a_fully_uploaded_pinned_blob_is_clean_after_a_move_to_a_tiered_path() {
    let e = env();
    let data = pattern(2 * CU + 1, 11);
    let w = early_file(&e, &data);
    up(&e).expect("upload");
    drop(w);
    // The move: the inode becomes tiered without the early option.
    e.meta.add_inode(EINO, E, Policy::Tiered);
    e.meta.set_early(EINO, false);
    let writes = count_writes(&e.l2);
    assert_eq!(up(&e).expect("upload"), 0);
    assert_eq!(writes.load(Ordering::SeqCst), 0, "no upload again");
    // Clean and in L2: the first eviction stage takes it whole.
    assert_eq!(e.tier.evict_to(u64::MAX, u64::MAX, 0).expect("evict"), 1);
    assert!(!e.l1.has(E));
    let r = e.tier.open_ino(EINO, false).expect("open");
    assert_eq!(read_all(&r, data.len() + 1), data);
}

#[test]
fn after_a_move_to_a_tiered_path_only_the_remaining_chunks_upload() {
    let e = env();
    let data = pattern(3 * CU, 12);
    let w = early_file(&e, &data);
    up(&e).expect("upload");
    w.write_at(b"late", 2 * C + 1).expect("write");
    drop(w);
    e.meta.add_inode(EINO, E, Policy::Tiered);
    e.meta.set_early(EINO, false);
    let writes = count_writes(&e.l2);
    assert_eq!(up(&e).expect("upload"), 1);
    assert_eq!(writes.load(Ordering::SeqCst), 1, "one slot");
    let mut want = data.clone();
    want[2 * CU + 1..2 * CU + 5].copy_from_slice(b"late");
    assert_eq!(e.l2.get(E).as_deref(), Some(&want[..]));
    assert!(!e.meta.state(E).dirty);
}

#[test]
fn ensure_l1_brings_punched_chunks_back_in_place() {
    let e = env();
    let data = pattern(3 * CU + 3, 13);
    let w = early_file(&e, &data);
    up(&e).expect("upload");
    e.tier.punch_pass(u64::MAX, 0).expect("punch");
    // A dirty chunk that a whole fetch would overwrite.
    w.write_at(b"keep", 3 * C).expect("write");
    let mut want = data.clone();
    want[3 * CU..3 * CU + 3].copy_from_slice(&b"keep"[..3]);
    want.push(b'p');
    e.tier.ensure_l1(E).expect("ensure_l1");
    let map = e.meta.map(E);
    assert!(map.l1.all());
    assert_eq!(bits(&map.dirty), vec![false, false, false, true]);
    assert_eq!(e.l1.get(E).as_deref(), Some(&want[..]));
    assert!(lock(&e.l1.s.tmp).is_empty(), "no whole fetch");
    assert!(e.meta.state(E).in_l1);
}

#[test]
fn punching_takes_the_chunks_out_of_the_reservation() {
    let e = env();
    let data = pattern(4 * CU, 14);
    let w = early_file(&e, &data);
    // 8 chunks reserved, 4 written: 4 outstanding.
    e.tier.reserve(E, 8 * C).expect("reserve");
    assert_eq!(e.tier.outstanding_reservations(), 4 * C);
    up(&e).expect("upload");
    assert_eq!(e.tier.punch_pass(u64::MAX, 0).expect("punch"), 3);
    // The punched chunks do not count as outstanding again (they would eat
    // the space they just freed), and the reservation keeps its length, so
    // a write inside it still needs no space.
    assert_eq!(e.meta.reservation(E).expect("reservation"), 8 * C);
    e.tier.invalidate_outstanding();
    assert_eq!(e.tier.outstanding_reservations(), 4 * C);
    assert_eq!(e.tier.write_need(E, 7 * C, 8 * C), 0);
    // A write into a punched chunk needs the chunk, reserved or not.
    assert_eq!(e.tier.write_need(E, C, C + 1), C);
    drop(w);
}

#[test]
fn delete_during_an_early_upload_cancels_it() {
    let e = env();
    let data = pattern(2 * CU, 15);
    let w = early_file(&e, &data);
    drop(w);
    let deleter: Arc<Mutex<Option<std::thread::JoinHandle<()>>>> = Arc::new(Mutex::new(None));
    {
        let tier = Arc::downgrade(&e.tier);
        let meta = Arc::clone(&e.meta);
        let deleter = Arc::clone(&deleter);
        let fired = AtomicBool::new(false);
        *lock(&e.l2.s.on_write) = Some(Box::new(move |_| {
            if fired.swap(true, Ordering::SeqCst) {
                return;
            }
            let tier = tier.upgrade().expect("tier");
            let orphan = meta.remove_inode(EINO);
            let t2 = Arc::clone(&tier);
            *lock(&deleter) = Some(std::thread::spawn(move || t2.delete_blobs(&[orphan])));
            // Wait until the delete has cancelled the upload's claim.
            let start = Instant::now();
            while !lock(&tier.busy)
                .get(&E)
                .is_some_and(|b| b.cancel.load(Ordering::SeqCst))
            {
                assert!(start.elapsed() < Duration::from_secs(5), "no cancel");
                std::thread::sleep(Duration::from_millis(1));
            }
        }));
    }
    // The upload stops at its next piece; the pass itself goes on.
    up(&e).expect("upload pass");
    let t = lock(&deleter).take().expect("delete started");
    t.join().expect("delete");
    assert!(!e.l2.has(E), "the L2 blob is gone");
    assert!(!e.l1.has(E), "the L1 blob is gone");
    assert!(lock(&e.l2.s.tmp).is_empty());
}

#[test]
fn chunk_metrics_count_early_uploads_and_punches() {
    let (e, m) = metrics_env();
    let data = pattern(3 * CU, 16);
    let _w = early_file(&e, &data);
    up(&e).expect("upload");
    e.tier.punch_pass(u64::MAX, 0).expect("punch");
    assert!(has_line(
        &m,
        "tierfs_chunks_uploaded_early_total{rule=\"default\"} 3"
    ));
    assert!(has_line(
        &m,
        "tierfs_chunks_punched_total{rule=\"default\"} 2"
    ));
    let up = format!("tierfs_upload_bytes_total{{rule=\"default\"}} {}", 3 * C);
    assert!(has_line(&m, &up));
}

/// An engine with worker threads, a small L1 and a pinned early file that
/// fills most of it.
fn pressed_env(l1_total: u64, timeout: Duration) -> (Env, Arc<Metrics>) {
    let mut c = cfg();
    c.min_free = 0;
    c.target_free = C;
    // Only the pressure of a waiting write uploads early.
    c.chunk_quiet = Duration::from_secs(3600);
    c.upload_workers = 1;
    c.fetch_workers = 1;
    c.write_wait_timeout = timeout;
    metrics_env_with(c, l1_total)
}

#[test]
fn a_write_waits_for_space_until_chunks_are_uploaded_and_punched() {
    let (e, m) = pressed_env(3 * C + C / 2, Duration::from_secs(20));
    let data = pattern(3 * CU, 17);
    let w = early_file(&e, &data);
    e.tier.start().expect("start");
    // Needs a whole chunk; half a chunk is free.
    let started = Instant::now();
    w.write_at(&pattern(CU, 18), 3 * C)
        .expect("write after waiting");
    let waited = started.elapsed();
    e.tier.shutdown();
    assert!(waited < Duration::from_secs(20));
    let map = e.meta.map(E);
    assert!(
        map.l2.get(0) && !map.l1.get(0),
        "chunk 0 uploaded and punched"
    );
    assert!(has_line(
        &m,
        "tierfs_write_wait_seconds_count{rule=\"default\"} 1"
    ));
    assert!(has_line(
        &m,
        "tierfs_write_wait_timeouts_total{rule=\"default\"} 0"
    ));
    let mut want = data.clone();
    want.extend_from_slice(&pattern(CU, 18));
    assert_eq!(read_range(&w, 0, want.len()), want);
}

#[test]
fn a_waiting_write_times_out_with_enospc_when_l2_hangs() {
    let (e, m) = pressed_env(3 * C + C / 2, Duration::from_millis(300));
    let data = pattern(3 * CU, 19);
    let w = early_file(&e, &data);
    let (hung_tx, hung_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    {
        let hung = Mutex::new(Some(hung_tx));
        let release = Mutex::new(release_rx);
        *lock(&e.l2.s.on_write) = Some(Box::new(move |_| {
            if let Some(tx) = lock(&hung).take() {
                tx.send(()).ok();
                lock(&release).recv().ok();
            }
        }));
    }
    e.tier.start().expect("start");
    let r = w.write_at(&pattern(CU, 20), 3 * C);
    assert!(matches!(r, Err(Error::NoSpace)), "{r:?}");
    hung_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("the upload reached L2");
    assert!(has_line(
        &m,
        "tierfs_write_wait_timeouts_total{rule=\"default\"} 1"
    ));
    release_tx.send(()).ok();
    e.tier.shutdown();
    // The failed write changed nothing.
    assert_eq!(e.meta.state(E).size, 3 * C);
}

#[test]
fn a_waiting_write_fails_with_eio_when_uploads_fail() {
    let (e, _m) = pressed_env(3 * C + C / 2, Duration::from_millis(300));
    let w = early_file(&e, &pattern(3 * CU, 21));
    e.l2.s.fail_writes.store(true, Ordering::SeqCst);
    // An upload fails before the write waits, so the outcome does not
    // depend on whether a worker gets to fail one within the timeout.
    let l2 = e.tier.l2.clone().expect("l2");
    assert!(e.tier.upload_chunks(&*l2, E, false).is_err());
    assert!(e.tier.upload_failing.load(Ordering::SeqCst));
    e.tier.start().expect("start");
    let r = w.write_at(&pattern(CU, 22), 3 * C);
    e.tier.shutdown();
    match r {
        Err(Error::Io(io)) => assert_eq!(io.raw_os_error(), Some(libc::EIO)),
        other => panic!("expected EIO, got {other:?}"),
    }
}

#[test]
fn a_write_below_min_free_wakes_the_workers_at_once() {
    let mut c = cfg();
    c.min_free = 1 << 40;
    c.target_free = 1 << 40;
    c.evict_interval = Duration::from_secs(3600);
    c.upload_delay = Duration::from_secs(3600);
    c.chunk_quiet = Duration::ZERO;
    let e = env_with(c, true, 1 << 30);
    let w = early_file(&e, &pattern(2 * CU + 1, 23));
    e.tier.start().expect("start");
    let wait_passes = |n: usize| {
        let start = Instant::now();
        while e.tier.evict_passes.load(Ordering::SeqCst) < n {
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "no eviction pass {n}"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    // The first pass runs at start, the next one only an hour later
    // unless a write wakes the evictor.
    wait_passes(1);
    std::thread::sleep(Duration::from_millis(50));
    w.write_at(b"x", 0).expect("write");
    wait_passes(2);
    e.tier.shutdown();
}

/// Inside the window of a whole-blob eviction (after the flip of `in_l1`,
/// before the eviction counter moves), a chunk written in the window is
/// dirty without its `l1` bit. Reads must take it from the L1 file, and a
/// second write must not copy L2's older bytes over it.
#[test]
fn a_dirty_chunk_without_its_l1_bit_stays_on_l1() {
    let e = env();
    let data = pattern(2 * CU + 1, 24);
    let w = early_file(&e, &data);
    up(&e).expect("upload");
    w.write_at(b"NEW", 0).expect("write in the window");
    // The evictor's flip, as `apply_layers` leaves it in the cell.
    e.tier
        .apply_layers(
            E,
            LayerUpdate {
                in_l1: Some(false),
                ..Default::default()
            },
        )
        .expect("flip");
    let map = e.meta.map(E);
    assert!(map.dirty.get(0) && !map.l1.any());
    let mut want = data.clone();
    want[..3].copy_from_slice(b"NEW");
    assert_eq!(read_range(&w, 0, 8), want[..8]);
    w.write_at(b"!", 3).expect("second write");
    want[3] = b'!';
    assert_eq!(&e.l1.get(E).expect("l1")[..8], &want[..8]);
    assert_eq!(read_range(&w, 0, 8), want[..8]);
}

#[test]
fn writes_and_truncations_beyond_the_largest_file_size_fail_with_efbig() {
    let e = env();
    let w = early_file(&e, b"abc");
    let before = e.meta.map(E);
    for r in [
        w.set_len(4 << 60),
        w.set_len(MAX_FILE_SIZE + 1),
        w.write_at(b"x", MAX_FILE_SIZE),
        w.write_at(b"x", u64::MAX),
    ] {
        let err = r.expect_err("must fail");
        assert!(matches!(err, Error::FileTooBig), "{err:?}");
        assert_eq!(err.errno(), libc::EFBIG);
    }
    assert!(matches!(
        e.tier.reserve(E, MAX_FILE_SIZE + 1),
        Err(Error::FileTooBig)
    ));
    // Nothing changed, and the file still works.
    assert_eq!(e.meta.map(E), before);
    w.write_at(b"d", 3).expect("write");
    assert_eq!(read_range(&w, 0, 10), b"abcd");
}

/// A tiered file under an `upload_early` rule, opened for writing.
fn tiered_early(e: &Env) -> Handle {
    e.l1.put(E, b"");
    e.meta.add_blob(E, 0, true, false, true, 0);
    e.meta.add_inode(EINO, E, Policy::Tiered);
    e.meta.set_early(EINO, true);
    e.tier.open_ino(EINO, true).expect("open")
}

#[test]
fn a_fetch_ends_the_retry_of_a_failed_eviction_delete() {
    let e = env();
    let data = pattern(3 * CU + 1000, 5);
    let w = tiered_early(&e);
    w.write_at(&data, 0).unwrap();
    up(&e).unwrap();
    drop(w);
    // A whole eviction whose L1 delete fails is queued for a retry.
    e.l1.s.fail_deletes.store(1, Ordering::SeqCst);
    e.tier.evict_to(u64::MAX, u64::MAX, 0).unwrap();
    assert!(!e.meta.state(E).in_l1);
    assert!(lock(&e.tier.evict_retry).contains(&E));
    // A write fetches it back: the fetch replaced the file. The open
    // alone fetches nothing.
    let w = e.tier.open_ino(EINO, true).expect("open");
    assert!(lock(&e.tier.evict_retry).contains(&E));
    w.write_at(b"NEWDATA", 3 * C + 10).unwrap();
    assert!(!lock(&e.tier.evict_retry).contains(&E));
    drop(w);
    e.tier.retry_evict_deletes();
    assert!(e.l1.has(E));
}

#[test]
fn the_retry_of_an_eviction_delete_keeps_a_partly_punched_l1_file() {
    let e = env();
    let data = pattern(3 * CU + 1000, 5);
    let w = tiered_early(&e);
    w.write_at(&data, 0).unwrap();
    up(&e).unwrap();
    // Chunk 3 is dirty, chunks 0 to 2 are punched: `in_l1` is false.
    w.write_at(b"NEWDATA", 3 * C + 10).unwrap();
    assert_eq!(e.tier.punch_pass(u64::MAX, 0).unwrap(), 3);
    assert!(!e.meta.state(E).in_l1);
    // A stale retry entry (as left by an eviction delete that failed
    // before the blob came back) must not delete the L1 file.
    lock(&e.tier.evict_retry).insert(E);
    e.tier.retry_evict_deletes();
    assert!(e.l1.has(E), "L1 file with a dirty chunk deleted");
    assert!(!lock(&e.tier.evict_retry).contains(&E));
    let mut want = data.clone();
    want[3 * CU + 10..3 * CU + 17].copy_from_slice(b"NEWDATA");
    assert_eq!(read_range(&w, 0, want.len()), want);
}

/// A tiered file (whole-blob uploads) written with `len` bytes, and its
/// chunk cell and L1 file.
fn tiered_file(e: &Env, len: usize) -> (Handle, Arc<ChunkCell>, Arc<dyn BlobFile>) {
    e.l1.put(E, b"");
    e.meta.add_blob(E, 0, true, false, true, 0);
    e.meta.add_inode(EINO, E, Policy::Tiered);
    let w = e.tier.open_ino(EINO, true).expect("open");
    w.write_at(&pattern(len, 1), 0).unwrap();
    let st = w.ready(true).unwrap();
    let cell = st.chunks.clone().unwrap();
    let file = st.file.clone().unwrap();
    drop(st);
    (w, cell, file)
}

#[test]
fn the_end_of_a_write_marks_its_chunks_dirty_again() {
    let e = env();
    let old = C + 100;
    let (_w, cell, file) = tiered_file(&e, old as usize);
    // A write from C-10 to C+200: touches chunk 0 (not the boundary) and
    // grows the blob.
    let mark = ready(
        e.tier
            .begin_write(&cell, &*file, C - 10, C + 200, None, None)
            .unwrap(),
    );
    // An upload's flip to clean lands in between ...
    e.tier.apply_layers(E, CLEAN).unwrap();
    file.write_at(&[0xAA; 210], C - 10).unwrap();
    // ... and its undo, before the write ends.
    e.tier.apply_layers(E, DIRTY_AGAIN).unwrap();
    mark.finish(C + 200).unwrap();
    let map = e.meta.map(E);
    assert!(map.dirty.get(0), "chunk 0 written in L1 but clean");
    assert!(cell.lock().map.dirty.get(0));
}

#[test]
fn a_flip_to_clean_during_a_write_keeps_its_chunks_dirty() {
    let e = env();
    let (_w, cell, file) = tiered_file(&e, 2 * CU);
    let mark = ready(
        e.tier
            .begin_write(&cell, &*file, 10, 20, None, None)
            .unwrap(),
    );
    // A whole-blob flip to clean and its reload while the write runs: the
    // reload keeps the chunk of the write dirty, in memory and metadata.
    e.tier.apply_layers(E, CLEAN).unwrap();
    assert_eq!(bits(&e.meta.map(E).dirty), vec![true, false]);
    assert_eq!(bits(&cell.lock().map.dirty), vec![true, false]);
    file.write_at(b"0123456789", 10).unwrap();
    mark.finish(2 * C).unwrap();
    assert_eq!(bits(&e.meta.map(E).dirty), vec![true, false]);
}

#[test]
fn a_refilled_chunk_is_marked_in_l1_only_after_the_l1_sync() {
    let e = env();
    let data = pattern(3 * CU + 1000, 6);
    let w = early_file(&e, &data);
    up(&e).unwrap();
    assert_eq!(e.tier.punch_pass(u64::MAX, 0).unwrap(), 3);
    let before = e.meta.map(E);
    e.l1.s.fail_sync.store(true, Ordering::SeqCst);
    // A write into a punched chunk and a fetch for a pinned inode both
    // bring chunks back: neither marks them while the sync fails.
    assert!(w.write_at(b"x", C + 1).is_err());
    assert!(e.tier.ensure_l1(E).is_err());
    assert_eq!(e.meta.map(E), before);
    e.l1.s.fail_sync.store(false, Ordering::SeqCst);
    w.write_at(b"x", C + 1).expect("write");
    let map = e.meta.map(E);
    assert!(map.l1.get(1) && map.dirty.get(1));
    e.tier.ensure_l1(E).expect("ensure_l1");
    let mut want = data.clone();
    want[CU + 1] = b'x';
    assert_eq!(e.l1.get(E).as_deref(), Some(&want[..]));
}

/// The data buffer of the committed L2 blob `id`, to tell blobs apart.
fn l2_object(e: &Env, id: BlobId) -> usize {
    Arc::as_ptr(&lock(&e.l2.s.committed)[&id]) as usize
}

#[test]
fn chunk_uploads_write_into_the_current_l2_blob() {
    let e = env();
    let data = pattern(2 * CU + 5, 8);
    let w = early_file(&e, &data);
    let fired = Arc::new(AtomicBool::new(false));
    {
        let (w, fired) = (Arc::clone(&w), Arc::clone(&fired));
        *lock(&e.l2.s.on_write) = Some(Box::new(move |id| {
            if id == E && !fired.swap(true, Ordering::SeqCst) {
                // Slot 0 goes to L2 right now: a write keeps chunk 0
                // dirty, so no chunk of it has its `l2` bit after it.
                w.write_at(b"XY", 10).expect("write during upload");
            }
        }));
    }
    up(&e).expect("upload");
    assert!(fired.load(Ordering::SeqCst));
    *lock(&e.l2.s.on_write) = None;
    let map = e.meta.map(E);
    assert_eq!(bits(&map.dirty), vec![true, false, false]);
    let l2 = e.l2.get(E).expect("L2 blob");
    assert_eq!(l2.len(), data.len());
    assert_eq!(l2[CU..], data[CU..]);
    // The next pass uploads slot 0 into the same L2 blob instead of
    // creating (and replacing) it again.
    let obj = l2_object(&e, E);
    up(&e).expect("upload");
    assert_eq!(l2_object(&e, E), obj, "L2 blob created again");
    let mut want = data.clone();
    want[10..12].copy_from_slice(b"XY");
    assert_eq!(e.l2.get(E).as_deref(), Some(&want[..]));
    assert!(!e.meta.map(E).dirty.any());
}

#[test]
fn one_worker_at_a_time_uploads_the_chunks_of_a_blob() {
    let e = env();
    let data = pattern(2 * CU, 9);
    let _w = early_file(&e, &data);
    let cell = e.tier.chunk_cell(E).expect("cell");
    // Another worker has the blob: this one leaves it alone.
    let other = chunked::Uploading::try_new(&cell).expect("free");
    assert_eq!(e.tier.upload_chunks(&*e.l2, E, true).expect("upload"), 0);
    assert!(!e.l2.has(E));
    drop(other);
    e.tier.upload_chunks(&*e.l2, E, true).expect("upload");
    assert_eq!(e.l2.get(E).as_deref(), Some(&data[..]));
}

#[test]
fn the_second_stage_punches_only_blobs_of_upload_early_files() {
    let e = env();
    let data = pattern(3 * CU + 1000, 1);
    let (w, _, _) = tiered_file(&e, data.len());
    drop(w);
    up(&e).unwrap();
    assert!(!e.meta.state(E).dirty);
    // A tiered blob without the option: stage 1 evicts it whole when it
    // can, stage 2 never punches it (here a writer keeps it from stage 1).
    let w = e.tier.open_ino(EINO, true).expect("open");
    assert_eq!(e.tier.punch_pass(u64::MAX, 0).unwrap(), 0);
    assert!(e.meta.map(E).l1.all());
    drop(w);
}

#[test]
fn the_second_stage_checks_the_blob_again_before_it_punches() {
    let e = env();
    let data = pattern(3 * CU + 1000, 2);
    let w = early_file(&e, &data);
    up(&e).unwrap();
    // A rename to a pinned path without the option, after the candidate
    // query and before the punch.
    let meta = Arc::clone(&e.meta);
    *lock(&e.meta.after_punch_candidates) = Some(Box::new(move || {
        meta.set_early(EINO, false);
        meta.set_policy(EINO, Policy::Pinned);
    }));
    assert_eq!(e.tier.punch_pass(u64::MAX, 0).unwrap(), 0);
    assert!(e.meta.map(E).l1.all());
    assert_eq!(e.l1.punched(E), 0);
    drop(w);
}

#[test]
fn a_pin_that_commits_while_a_chunk_is_punched_ends_with_the_blob_in_l1() {
    // The rename to a pinned path without the option commits right after
    // one of the checks of the punch loop (check 1 is the one before the
    // loop). The pin thread, queued by the rename, fetches the blob only if
    // it is not wholly in L1 at that moment, as `fetch_pinned_entry` does.
    for at in 2..=4 {
        let e = env();
        let data = pattern(3 * CU + 1000, 3);
        let w = early_file(&e, &data);
        up(&e).unwrap();
        e.meta.punch_checks.store(0, Ordering::SeqCst);
        let saw_in_l1 = Arc::new(AtomicBool::new(true));
        {
            let (meta, saw) = (Arc::clone(&e.meta), Arc::clone(&saw_in_l1));
            *lock(&e.meta.after_punch_allowed) = Some((
                at,
                Box::new(move || {
                    meta.set_early(EINO, false);
                    meta.set_policy(EINO, Policy::Pinned);
                    saw.store(meta.blob(E).unwrap().in_l1, Ordering::SeqCst);
                }),
            ));
        }
        e.tier.punch_pass(u64::MAX, 0).unwrap();
        assert!(
            lock(&e.meta.after_punch_allowed).is_none(),
            "check {at} not reached"
        );
        if !saw_in_l1.load(Ordering::SeqCst) {
            e.tier.ensure_l1(E).expect("ensure_l1");
        }
        assert!(
            e.meta.map(E).l1.all(),
            "check {at}: {:?}",
            bits(&e.meta.map(E).l1)
        );
        assert_eq!(e.l1.get(E).as_deref(), Some(&data[..]), "check {at}");
        drop(w);
    }
}

#[test]
fn an_error_after_a_punched_chunk_still_counts_it() {
    let e = env();
    let data = pattern(3 * CU + 1000, 4);
    let w = early_file(&e, &data);
    up(&e).unwrap();
    e.meta.punch_checks.store(0, Ordering::SeqCst);
    // After the check of the first chunk (check 1 is the one before the
    // loop), the chunk writes fail: the second chunk does not leave L1.
    let meta = Arc::clone(&e.meta);
    *lock(&e.meta.after_punch_allowed) = Some((
        2,
        Box::new(move || meta.fail_write_chunks.store(true, Ordering::SeqCst)),
    ));
    let gen = lock(&e.tier.outstanding).gen;
    // The pass goes on after the error and counts the punched chunk.
    assert_eq!(e.tier.punch_pass(u64::MAX, 0).unwrap(), 1);
    e.meta.fail_write_chunks.store(false, Ordering::SeqCst);
    assert_eq!(e.l1.punched(E), C);
    assert_eq!(bits(&e.meta.map(E).l1), [false, true, true, true]);
    // The punched bytes came off the outstanding reservations.
    assert!(lock(&e.tier.outstanding).gen > gen);
    drop(w);
}

/// A clean tiered `upload_early` file with its first three chunks punched
/// and no open handle.
fn punched_tiered_file(e: &Env, data: &[u8]) {
    let w = tiered_early(e);
    w.write_at(data, 0).unwrap();
    up(e).unwrap();
    // Stage 1 skips the blob (open writer), stage 2 punches it.
    assert_eq!(e.tier.punch_pass(u64::MAX, 0).unwrap(), 3);
    drop(w);
    let st = e.meta.state(E);
    assert!(!st.dirty && st.in_l2 && !st.in_l1);
}

#[test]
fn the_first_stage_evicts_a_partly_punched_clean_blob_whole() {
    let e = env();
    let data = pattern(3 * CU + 1000, 1);
    punched_tiered_file(&e, &data);
    assert_eq!(e.tier.evict_to(u64::MAX, u64::MAX, 0).unwrap(), 1);
    assert!(!e.l1.has(E), "L1 still holds {:?}", e.l1.allocated(E));
    assert!(!e.meta.map(E).l1.any());
    // It reads back from L2.
    let r = e.tier.open_ino(EINO, false).expect("open");
    assert_eq!(read_range(&r, 0, data.len()), data);
}

#[test]
fn an_admitted_read_of_a_partly_punched_blob_fills_only_the_missing_chunks() {
    let e = env();
    let data = pattern(3 * CU + 1000, 2);
    punched_tiered_file(&e, &data);
    let r = e.tier.open_ino(EINO, false).expect("open");
    let before = e.l2.read_bytes();
    // `admit_bytes` is 0: the first read from L2 admits the blob.
    assert_eq!(read_range(&r, C, 10), data[CU..CU + 10]);
    assert!(lock(&e.tier.fills).contains(&E));
    e.tier.background_fetch(E).expect("fill");
    let map = e.meta.map(E);
    assert!(map.l1.all() && !map.dirty.any());
    assert_eq!(e.l1.get(E).as_deref(), Some(&data[..]));
    // The read and the three punched chunks crossed L2, the chunk that was
    // in L1 did not.
    assert_eq!(e.l2.read_bytes() - before, 10 + 3 * C);
    // Reads come from L1 now.
    let reads = e.l2.reads();
    assert_eq!(read_range(&r, 0, data.len()), data);
    assert_eq!(e.l2.reads(), reads);
}

#[test]
fn a_read_of_a_partly_punched_blob_that_is_not_admitted_fills_nothing() {
    let mut c = cfg();
    c.admit_bytes = 1 << 40;
    let e = env_with(c, true, 1 << 40);
    let data = pattern(3 * CU + 1000, 3);
    punched_tiered_file(&e, &data);
    let r = e.tier.open_ino(EINO, false).expect("open");
    assert_eq!(read_range(&r, 0, data.len()), data);
    assert!(!lock(&e.tier.fills).contains(&E));
    assert_eq!(bits(&e.meta.map(E).l1), vec![false, false, false, true]);
}

#[test]
fn filling_punched_chunks_waits_for_the_claim_of_the_blob() {
    let e = env();
    let data = pattern(3 * CU + 1000, 4);
    punched_tiered_file(&e, &data);
    // An evictor holds the claim.
    let claim = e.tier.try_claim(E).expect("claim");
    let t = {
        let tier = Arc::clone(&e.tier);
        std::thread::spawn(move || tier.ensure_l1(E))
    };
    std::thread::sleep(Duration::from_millis(100));
    assert!(!t.is_finished());
    assert_eq!(bits(&e.meta.map(E).l1), vec![false, false, false, true]);
    drop(claim);
    t.join().expect("join").expect("ensure_l1");
    assert!(e.meta.map(E).l1.all());
    assert_eq!(e.l1.get(E).as_deref(), Some(&data[..]));
}

#[test]
fn ensure_l1_fetches_a_blob_that_left_l1_whole_while_it_waited() {
    let e = env();
    let data = pattern(3 * CU + 1000, 5);
    punched_tiered_file(&e, &data);
    let cell = e.tier.partial_cell(E).expect("cell").expect("partial");
    // Evicted whole between the check and the claim.
    assert_eq!(e.tier.evict_to(u64::MAX, u64::MAX, 0).unwrap(), 1);
    assert!(!e.tier.fill_l1(&cell).expect("fill"));
    e.tier.ensure_l1(E).expect("ensure_l1");
    assert!(e.meta.state(E).in_l1);
    assert_eq!(e.l1.get(E).as_deref(), Some(&data[..]));
}

#[test]
fn an_overwrite_of_allocated_bytes_needs_no_space() {
    let mut c = cfg();
    c.write_wait_timeout = Duration::from_millis(300);
    let e = env_with(c, true, 2 * C);
    e.l1.put(E, b"");
    e.meta.add_blob(E, 0, true, false, true, 0);
    e.meta.add_inode(EINO, E, Policy::Pinned);
    let w = e.tier.open_ino(EINO, true).expect("open");
    // L1 is full now.
    w.write_at(&pattern(2 * CU, 1), 0).unwrap();
    assert_eq!(e.l1.space().unwrap().free, 0);
    w.write_at(b"x", 0).expect("overwrite");
    w.write_at(&pattern(CU, 2), C / 2).expect("overwrite");
    // Growth needs space and still fails.
    let started = Instant::now();
    assert!(matches!(w.write_at(b"x", 2 * C), Err(Error::NoSpace)));
    assert!(started.elapsed() >= Duration::from_millis(300));
}

#[test]
fn write_need_counts_only_new_allocations() {
    let e = env();
    let data = pattern(3 * CU + 1000, 3);
    let w = early_file(&e, &data);
    let end = data.len() as u64;
    // Overwrites need nothing, growth needs its bytes past the end.
    assert_eq!(e.tier.write_need(E, 0, 3 * C), 0);
    assert_eq!(e.tier.write_need(E, end - 10, end + 90), 90);
    assert_eq!(e.tier.write_need(E, end + 100, end + 200), 100);
    // A punched chunk needs all of its bytes.
    up(&e).unwrap();
    assert_eq!(e.tier.punch_pass(u64::MAX, 0).unwrap(), 3);
    assert_eq!(e.tier.write_need(E, C + 5, C + 6), C);
    assert_eq!(e.tier.write_need(E, C - 1, C + 1), 2 * C);
    assert_eq!(e.tier.write_need(E, 3 * C, 3 * C + 10), 0);
    // A sparse L1 file (grown by a truncation) needs up to its holes.
    w.set_len(end + 2 * C).unwrap();
    assert_eq!(
        e.tier.write_need(E, end, end + 100),
        0,
        "the fake is not sparse"
    );
    let buf = Arc::as_ptr(&lock(&e.l1.s.committed)[&E]) as usize;
    lock(&e.l1.s.punched)
        .entry(buf)
        .or_default()
        .insert(end, end + 2 * C);
    assert_eq!(e.tier.write_need(E, end, end + 100), 100);
    drop(w);
}

#[test]
fn writes_that_passed_the_space_check_hold_their_space() {
    let mut c = cfg();
    c.write_wait_timeout = Duration::from_millis(200);
    let e = env_with(c, true, 3 * C);
    let w = early_file(&e, &pattern(CU, 4));
    assert_eq!(e.l1.space().unwrap().free, 2 * C);
    // Another write took the free space and has not written yet.
    let other = e.tier.take_write_space(2 * C).unwrap().expect("grant");
    assert!(e.tier.take_write_space(1).unwrap().is_none());
    assert!(matches!(w.write_at(b"x", C), Err(Error::NoSpace)));
    drop(other);
    w.write_at(b"x", C).expect("write");
    assert_eq!(*lock(&e.tier.write_granted), 0);
}

/// The `data` bits a blob with these bytes gets: a slot with a byte that
/// is not zero.
fn slot_bits(data: &[u8]) -> Vec<bool> {
    data.chunks(SU).map(|s| s.iter().any(|&b| b != 0)).collect()
}

const S: u64 = tierfs_core::SLOT_SIZE;
const SU: usize = S as usize;

#[test]
fn the_slot_scanner_marks_slots_with_data() {
    for len in [0, 1, SU, SU + 1, 3 * SU - 7] {
        let mut data = pattern(len, 9);
        // A slot of zeros in the middle, and zeros at the start of the last.
        if len > 2 * SU {
            data[SU..2 * SU].fill(0);
        }
        let mut sc = chunked::SlotScanner::new(len as u64);
        for piece in data.chunks(1000) {
            sc.update(piece);
        }
        assert_eq!(
            bits(&sc.finish(len as u64)),
            slot_bits(&data),
            "{len} bytes"
        );
    }
}

#[test]
fn uploads_store_the_data_bits_of_every_slot() {
    let e = env();
    // Slot by slot, with a slot of zeros and a hole of a whole chunk.
    let mut data = pattern(3 * CU + 1000, 1);
    data[SU..2 * SU].fill(0);
    data[CU..2 * CU].fill(0);
    let w = early_file(&e, &data);
    up(&e).unwrap();
    w.sync().unwrap();
    let map = e.meta.map(E);
    assert!(!map.dirty.any() && !map.unchecked.any());
    assert_eq!(bits(&map.data), slot_bits(&data));
    assert_eq!(e.l2.get(E).as_deref(), Some(&data[..]));
    // A whole-blob upload.
    let mut data = pattern(2 * CU + 5, 2);
    data[0..SU].fill(0);
    e.l1.put(A, &data);
    e.meta.add_blob(A, data.len() as u64, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    up(&e).unwrap();
    let map = e.meta.map(A);
    assert!(!map.dirty.any() && !map.unchecked.any());
    assert_eq!(bits(&map.data), slot_bits(&data));
}

#[test]
fn a_slot_with_data_that_reads_as_a_hole_fails_with_eio() {
    let (e, m) = metrics_env_with(cfg(), 1 << 40);
    let mut data = pattern(3 * CU + 1000, 4);
    // Slot 1 holds zeros: it has no data bit.
    data[SU..2 * SU].fill(0);
    let w = early_file(&e, &data);
    up(&e).unwrap();
    assert_eq!(e.tier.punch_pass(u64::MAX, 0).unwrap(), 3);
    let before = e.meta.map(E);
    // L2 lost slot 2 (a lost write) and has garbage in slot 1, where the
    // bits say zeros.
    let mut lost = e.l2.get(E).unwrap();
    lost[2 * SU..3 * SU].fill(0);
    lost[SU..2 * SU].fill(7);
    e.l2.put(E, &lost);
    let r = e.tier.open_ino(EINO, false).expect("open reader");
    // A partial read of the lost slot fails, and is counted.
    let mut buf = [0u8; 10];
    let err = r.read_at(&mut buf, 2 * S + 5).expect_err("must fail");
    assert_eq!(err.errno(), libc::EIO);
    assert!(has_line(
        &m,
        "tierfs_slot_hole_errors_total{rule=\"default\"} 1"
    ));
    // The slot without data reads as zeros, whatever L2 holds there.
    assert_eq!(read_range(&r, S, SU), vec![0u8; SU]);
    // The other slots read as uploaded.
    assert_eq!(
        read_range(&r, 3 * S, 100),
        data[3 * SU..3 * SU + 100].to_vec()
    );
    // A write into chunk 0 brings it back from L2: it fails, and nothing
    // of the chunk reaches L1.
    let err = w.write_at(b"x", 1).expect_err("must fail");
    assert_eq!(err.errno(), libc::EIO);
    let after = e.meta.map(E);
    assert!(!after.l1.get(0));
    assert_eq!((&after.l2, &after.dirty), (&before.l2, &before.dirty));
    // Chunks without a lost slot come back.
    w.write_at(b"y", C + 1).expect("write into chunk 1");
}

#[test]
fn a_whole_fetch_fails_on_a_hole_where_a_slot_has_data() {
    let e = env();
    let data = pattern(2 * CU + 5, 6);
    e.l1.put(A, &data);
    e.meta.add_blob(A, data.len() as u64, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    up(&e).unwrap();
    assert_eq!(e.tier.evict_to(u64::MAX, u64::MAX, 0).unwrap(), 1);
    // L2 lost the last, short slot.
    let mut bad = data.clone();
    let last = data.len() - data.len() % SU;
    bad[last..].fill(0);
    e.l2.put(A, &bad);
    let err = e.tier.ensure_l1(A).expect_err("must fail");
    assert_eq!(err.errno(), libc::EIO);
    assert!(!e.meta.state(A).in_l1);
    assert!(!e.l1.has(A));
    // With the bytes back the fetch commits.
    e.l2.put(A, &data);
    e.tier.ensure_l1(A).expect("ensure_l1");
    assert_eq!(e.l1.get(A).as_deref(), Some(&data[..]));
}

#[test]
fn a_write_brings_punched_chunks_back_without_the_state_lock() {
    let e = env();
    let data = pattern(3 * CU + 1000, 7);
    let w = early_file(&e, &data);
    up(&e).unwrap();
    assert_eq!(e.tier.punch_pass(u64::MAX, 0).unwrap(), 3);
    let r = Arc::new(e.tier.open_ino(EINO, false).expect("open reader"));
    // L2 hangs on the next read of the blob.
    let (started, resume) = e.l2.arm_gate(E);
    let writer = {
        let w = Arc::clone(&w);
        std::thread::spawn(move || w.write_at(b"x", C + 1))
    };
    started.recv().expect("refill started");
    // Another handle of the file reads its chunk in L1 meanwhile.
    let (tx, rx) = mpsc::channel();
    {
        let r = Arc::clone(&r);
        std::thread::spawn(move || {
            let mut buf = [0u8; 10];
            tx.send(r.read_at(&mut buf, 3 * C).map(|_| buf)).ok();
        });
    }
    let got = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("the reader waited for the refill");
    assert_eq!(&got.expect("read")[..], &data[3 * CU..3 * CU + 10]);
    resume.send(()).expect("resume");
    writer.join().expect("join").expect("write");
    let mut want = data.clone();
    want[CU + 1] = b'x';
    assert_eq!(read_range(&r, 0, want.len()), want);
}

#[test]
fn the_gauges_count_dirty_chunks_and_only_the_l1_part_of_punched_blobs() {
    let (e, m) = metrics_env_with(cfg(), 1 << 40);
    let data = pattern(3 * CU + 1000, 8);
    let w = early_file(&e, &data);
    e.tier.update_gauges();
    assert!(has_line(&m, "tierfs_chunks_dirty{rule=\"default\"} 4"));
    up(&e).unwrap();
    w.write_at(b"x", 5).unwrap();
    assert_eq!(e.tier.punch_pass(u64::MAX, 0).unwrap(), 2);
    e.tier.update_gauges();
    assert!(has_line(&m, "tierfs_chunks_dirty{rule=\"default\"} 1"));
    // Chunks 1 and 2 are punched: chunk 0 and the last chunk stay.
    let used = format!("tierfs_l1_used_bytes {}", C + 1000);
    assert!(has_line(&m, &used), "{used}");
}

#[test]
fn whole_blob_uploads_set_and_clear_the_upload_failure() {
    let e = env();
    e.l1.put(A, b"abc");
    e.meta.add_blob(A, 3, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    e.l2.s.fail_writes.store(true, Ordering::SeqCst);
    up(&e).unwrap();
    assert!(e.meta.state(A).dirty);
    assert!(e.tier.upload_failing.load(Ordering::SeqCst));
    e.l2.s.fail_writes.store(false, Ordering::SeqCst);
    up(&e).unwrap();
    assert!(!e.meta.state(A).dirty);
    assert!(!e.tier.upload_failing.load(Ordering::SeqCst));
}

#[test]
fn early_uploads_skip_chunk_quiet_below_min_free() {
    let mut c = cfg();
    c.chunk_quiet = Duration::from_secs(3600);
    let e = env_with(c.clone(), true, 1 << 40);
    let _w = early_file(&e, &pattern(2 * CU, 3));
    assert_eq!(up(&e).unwrap(), 0, "quiet chunks only");
    drop(_w);
    // The same with L1 below min_free.
    c.min_free = 1 << 41;
    let e = env_with(c, true, 1 << 40);
    let _w = early_file(&e, &pattern(2 * CU, 3));
    assert_eq!(up(&e).unwrap(), 1);
    assert!(!e.meta.state(E).dirty);
}

#[test]
fn re_uploads_and_refills_are_counted() {
    let (e, m) = metrics_env_with(cfg(), 1 << 40);
    let data = pattern(3 * CU + 1000, 9);
    let w = early_file(&e, &data);
    up(&e).unwrap();
    assert!(has_line(
        &m,
        "tierfs_chunks_reuploaded_total{rule=\"default\"} 0"
    ));
    // Chunk 0 is written after its upload and uploaded again.
    w.write_at(b"x", 7).unwrap();
    up(&e).unwrap();
    assert!(has_line(
        &m,
        "tierfs_chunks_reuploaded_total{rule=\"default\"} 1"
    ));
    assert_eq!(e.tier.punch_pass(u64::MAX, 0).unwrap(), 3);
    // A write into chunk 1 brings it back; ensure_l1 the other two.
    w.write_at(b"y", C + 7).unwrap();
    assert!(has_line(
        &m,
        "tierfs_chunks_refilled_total{cause=\"write\",rule=\"default\"} 1"
    ));
    e.tier.ensure_l1(E).unwrap();
    assert!(has_line(
        &m,
        "tierfs_chunks_refilled_total{cause=\"fill\",rule=\"default\"} 2"
    ));
    // Chunk 1 is dirty: its next upload is a re-upload too.
    up(&e).unwrap();
    assert!(has_line(
        &m,
        "tierfs_chunks_reuploaded_total{rule=\"default\"} 2"
    ));
}

#[test]
fn the_undo_of_an_eviction_restores_only_the_chunks_that_were_in_l1() {
    let e = env();
    let data = pattern(3 * CU + 1000, 1);
    punched_tiered_file(&e, &data);
    let before = e.meta.map(E).l1;
    // A writer registers in the eviction window: the evictor undoes the
    // flip.
    set_layers_hook(&e, |tier, id, u, phase| {
        if phase == Phase::After && u.in_l1 == Some(false) {
            tier.register(id, 1, 1);
        }
        Ok(())
    });
    // Without the second stage, which would punch the chunks again.
    e.tier.punch_unsupported.store(true, Ordering::SeqCst);
    assert_eq!(e.tier.evict_to(u64::MAX, u64::MAX, 0).unwrap(), 0);
    *lock(&e.tier.layers_hook) = None;
    let _ = e.tier.unregister(E, 1, 1);
    // The punched chunks are still out of L1.
    assert_eq!(e.meta.map(E).l1, before);
    let r = e.tier.open_ino(EINO, false).expect("open");
    assert_eq!(read_range(&r, 0, data.len()), data);
}

#[test]
fn a_failed_undo_of_an_eviction_leaves_a_repair_of_the_saved_chunks() {
    let e = env();
    let data = pattern(3 * CU + 1000, 5);
    punched_tiered_file(&e, &data);
    let before = e.meta.map(E).l1;
    set_layers_hook(&e, |tier, id, u, phase| {
        if phase == Phase::After && u.in_l1 == Some(false) {
            tier.register(id, 1, 1);
        }
        if phase == Phase::Before && u == L1_BACK {
            tier.stop.store(true, Ordering::SeqCst);
            return Err(Error::Other("injected undo failure".into()));
        }
        Ok(())
    });
    e.tier.punch_unsupported.store(true, Ordering::SeqCst);
    assert_eq!(e.tier.evict_to(u64::MAX, u64::MAX, 0).unwrap(), 0);
    *lock(&e.tier.layers_hook) = None;
    e.tier.stop.store(false, Ordering::SeqCst);
    let _ = e.tier.unregister(E, 1, 1);
    assert_eq!(
        lock(&e.tier.repair).get(&E),
        Some(&Repair::l1_back(before.clone()))
    );
    assert!(!e.meta.map(E).l1.any(), "metadata is wrong for now");
    e.tier.repair_all();
    assert!(lock(&e.tier.repair).is_empty());
    assert_eq!(e.meta.map(E).l1, before);
    let r = e.tier.open_ino(EINO, false).expect("open");
    assert_eq!(read_range(&r, 0, data.len()), data);
}

#[test]
fn the_second_stage_skips_a_blob_with_a_pending_repair() {
    let e = env();
    let data = pattern(3 * CU + 1000, 6);
    let w = early_file(&e, &data);
    up(&e).expect("upload");
    // An upload's undo (L1 is newer than L2) is still pending.
    lock(&e.tier.repair).insert(E, DIRTY_AGAIN.into());
    set_layers_hook(&e, |_, _, u, phase| {
        if phase == Phase::Before && u == DIRTY_AGAIN {
            return Err(Error::Other("still failing".into()));
        }
        Ok(())
    });
    assert_eq!(e.tier.punch_pass(u64::MAX, 0).expect("punch"), 0);
    assert!(e.meta.map(E).l1.all());
    *lock(&e.tier.layers_hook) = None;
    // Once it is written, nothing is clean to punch.
    assert_eq!(e.tier.punch_pass(u64::MAX, 0).expect("punch"), 0);
    assert!(lock(&e.tier.repair).is_empty());
    assert!(e.meta.map(E).dirty.all());
    drop(w);
}

#[test]
fn a_failed_persist_before_a_write_does_not_lose_the_next_write() {
    let e = env();
    let data = pattern(3 * CU + 1000, 4);
    let w = early_file(&e, &data);
    up(&e).expect("upload");
    assert!(!e.meta.map(E).dirty.get(0));
    // The metadata fails while the first write marks chunk 0 dirty.
    e.meta.fail_write_chunks.store(true, Ordering::SeqCst);
    assert!(w.write_at(b"FIRST", 10).is_err());
    e.meta.fail_write_chunks.store(false, Ordering::SeqCst);
    w.write_at(b"SECOND", 10).expect("write");
    assert!(
        e.meta.map(E).dirty.get(0),
        "the retried write marks the chunk"
    );
    e.tier.punch_pass(u64::MAX, 0).expect("punch");
    assert_eq!(read_range(&w, 10, 6), b"SECOND".to_vec());
}

#[test]
fn a_failed_persist_at_the_end_of_a_write_is_written_later() {
    let e = env();
    let w = early_file(&e, &pattern(10, 4));
    // The write grows the file into chunk 1; its record fails.
    e.meta.fail_write_chunks.store(true, Ordering::SeqCst);
    assert!(w.write_at(b"AAA", C + 10).is_err());
    e.meta.fail_write_chunks.store(false, Ordering::SeqCst);
    // A write that changes no bits in memory still writes the owed ones.
    w.write_at(b"BBB", C + 10).expect("write");
    assert_eq!(e.meta.state(E).size, C + 13);
    assert!(e.meta.map(E).dirty.all());
    up(&e).expect("upload");
    let st = e.meta.state(E);
    assert!(!st.dirty && st.in_l2);
    assert_eq!(e.l2.get(E).expect("l2")[CU + 10..], *b"BBB");
}

#[test]
fn unsaved_bits_are_written_by_the_next_upload_pass() {
    let e = env();
    let w = early_file(&e, &pattern(10, 4));
    e.meta.fail_write_chunks.store(true, Ordering::SeqCst);
    assert!(w.write_at(b"AAA", C + 10).is_err());
    e.meta.fail_write_chunks.store(false, Ordering::SeqCst);
    assert_eq!(e.meta.state(E).size, 10);
    up(&e).expect("upload");
    assert_eq!(e.meta.state(E).size, C + 13);
    assert_eq!(e.l2.get(E).expect("l2")[CU + 10..], *b"AAA");
}

#[test]
fn an_upload_whose_record_may_have_failed_leaves_the_next_write_dirty() {
    let e = env();
    let data = pattern(3 * CU + 1000, 7);
    let w = early_file(&e, &data);
    // The first chunk's record is written, but the upload sees an error.
    e.meta.fail_after_write_chunks.store(true, Ordering::SeqCst);
    let _ = up(&e);
    e.meta
        .fail_after_write_chunks
        .store(false, Ordering::SeqCst);
    assert!(!e.meta.map(E).dirty.get(0), "the metadata has it clean");
    w.write_at(b"NEW", 10).expect("write");
    assert!(e.meta.map(E).dirty.get(0), "the write marks it dirty again");
    e.tier.punch_pass(u64::MAX, 0).expect("punch");
    assert_eq!(read_range(&w, 10, 3), b"NEW".to_vec());
}

#[test]
fn chunks_that_were_never_written_are_neither_uploaded_nor_punched() {
    let e = env();
    e.l1.s.sparse.store(true, Ordering::SeqCst);
    let w = early_file(&e, &pattern(10, 3));
    // A reservation of 8 chunks, and the file extended over them.
    e.tier.reserve(E, 8 * C).expect("reserve");
    w.set_len(8 * C).expect("extend");
    e.tier.invalidate_outstanding();
    assert_eq!(e.tier.outstanding_reservations(), 8 * C - 10);
    let l2_writes = count_writes(&e.l2);
    assert_eq!(up(&e).expect("upload"), 1);
    let map = e.meta.map(E);
    assert!(!map.dirty.any() && map.l2.all());
    // Only slot 0 has data: one write.
    assert_eq!(l2_writes.load(Ordering::SeqCst), 1);
    let l2 = e.l2.get(E).expect("l2");
    assert_eq!(l2.len() as u64, 8 * C);
    assert!(l2[CU..].iter().all(|&b| b == 0));
    // Only chunk 0 is punched; the holes stay in L1.
    assert_eq!(e.tier.punch_pass(u64::MAX, 0).expect("punch"), 1);
    assert_eq!(
        bits(&e.meta.map(E).l1),
        vec![false, true, true, true, true, true, true, true]
    );
    e.tier.invalidate_outstanding();
    // The punched chunk 0 comes off the reservation, the holes do not.
    assert_eq!(e.tier.outstanding_reservations(), 7 * C);
    // A write into a reserved hole needs no space and copies nothing.
    let reads = e.l2.read_bytes();
    assert_eq!(e.tier.write_need(E, 5 * C, 5 * C + 1), 0);
    w.write_at(b"x", 5 * C).expect("write");
    assert_eq!(e.l2.read_bytes(), reads);
    assert_eq!(read_range(&w, 5 * C, 1), b"x".to_vec());
}

#[test]
fn a_hole_chunk_inside_the_l2_blob_is_punched_there() {
    let e = env();
    e.l1.s.sparse.store(true, Ordering::SeqCst);
    let data = pattern(2 * CU, 9);
    let w = early_file(&e, &data);
    up(&e).expect("upload");
    // Chunk 0 is punched out of L1 by a truncation to 0 and a regrowth:
    // the L1 file has a hole there, L2 still has the old bytes.
    w.set_len(0).expect("truncate");
    w.set_len(2 * C).expect("extend");
    w.write_at(b"tail", 2 * C - 4).expect("write");
    up(&e).expect("upload");
    let l2 = e.l2.get(E).expect("l2");
    assert!(l2[..CU].iter().all(|&b| b == 0), "old bytes left in L2");
    assert_eq!(&l2[2 * CU - 4..], b"tail");
    assert!(!e.meta.map(E).dirty.any());
}

#[test]
fn an_in_place_upload_waits_for_reads_of_the_chunk_from_l2() {
    let e = env();
    let data = pattern(3 * CU + 1000, 8);
    let w = early_file(&e, &data);
    up(&e).expect("upload");
    assert_eq!(e.tier.punch_pass(u64::MAX, 0).expect("punch"), 3);
    let r = Arc::new(e.tier.open_ino(EINO, false).expect("open"));
    // L2 writes while the reader is still inside its read.
    let resumed = Arc::new(AtomicBool::new(false));
    let early_writes = Arc::new(AtomicUsize::new(0));
    {
        let (resumed, n) = (Arc::clone(&resumed), Arc::clone(&early_writes));
        *lock(&e.l2.s.on_write) = Some(Box::new(move |_| {
            if !resumed.load(Ordering::SeqCst) {
                n.fetch_add(1, Ordering::SeqCst);
            }
        }));
    }
    // The reader stops inside its read of chunk 1 from L2.
    let (started, resume) = e.l2.arm_gate(E);
    let reader = {
        let r = Arc::clone(&r);
        std::thread::spawn(move || read_range(&r, C, CU))
    };
    started.recv().expect("reader started");
    // A write brings chunk 1 back and changes it; an upload rewrites it in
    // place in L2.
    w.write_at(b"NEW", C).expect("write");
    let uploader = {
        let tier = Arc::clone(&e.tier);
        std::thread::spawn(move || tier.upload_pass())
    };
    std::thread::sleep(Duration::from_millis(300));
    resumed.store(true, Ordering::SeqCst);
    resume.send(()).expect("resume");
    let got = reader.join().expect("reader");
    uploader.join().expect("uploader").expect("upload");
    assert!(got == data[CU..2 * CU], "the reader sees a changed chunk");
    assert_eq!(
        early_writes.load(Ordering::SeqCst),
        0,
        "the upload wrote L2 during the read"
    );
    assert_eq!(read_range(&r, C, 3), b"NEW".to_vec());
    w.sync().expect("fsync");
    assert!(!e.meta.map(E).dirty.any());
}

#[test]
fn a_slot_upload_that_raced_a_write_goes_up_again() {
    let (e, m) = metrics_env();
    let w = early_file(&e, &pattern(CU, 10));
    // A write lands in slot 0 while the chunk goes to L2.
    let once = AtomicBool::new(false);
    let w2 = Arc::clone(&w);
    *lock(&e.l2.s.on_write) = Some(Box::new(move |_| {
        if !once.swap(true, Ordering::SeqCst) {
            w2.write_at(b"z", 3).expect("write");
        }
    }));
    assert_eq!(up(&e).expect("upload"), 0);
    *lock(&e.l2.s.on_write) = None;
    assert!(e.meta.map(E).dirty.get(0), "slot 0 waits for its upload");
    let bytes = format!("tierfs_upload_bytes_total{{rule=\"default\"}} {C}");
    assert!(has_line(&m, &bytes), "{}", m.encode().unwrap());
    // The next pass uploads slot 0 again, and only it.
    up(&e).expect("upload");
    assert!(!e.meta.map(E).dirty.get(0));
    assert!(has_line(
        &m,
        "tierfs_slots_reuploaded_total{rule=\"default\"} 1"
    ));
    assert_eq!(&e.l2.get(E).expect("l2")[3..4], b"z");
}

#[test]
fn the_eviction_of_a_partly_punched_blob_counts_its_l1_part() {
    let (e, m) = metrics_env();
    let data = pattern(3 * CU + 1000, 11);
    punched_tiered_file(&e, &data);
    assert_eq!(e.tier.evict_to(u64::MAX, u64::MAX, 0).unwrap(), 1);
    assert!(
        has_line(&m, "tierfs_evict_bytes_total{rule=\"default\"} 1000"),
        "{}",
        m.encode().unwrap()
    );
}

/// Waits until a length change of `id` waits for a fill to end, or the
/// thread `t` that makes it is done (it did not wait).
fn await_resize_waiter<T>(e: &Env, id: BlobId, t: &std::thread::JoinHandle<T>) {
    let cell = e.tier.chunk_cell(id).expect("cell");
    let t0 = Instant::now();
    while cell.lock().resize_waiting == 0 && !t.is_finished() {
        assert!(
            t0.elapsed() < Duration::from_secs(10),
            "no length change waits"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn truncate_and_regrow_wait_for_a_prefill() {
    let e = env();
    let data = pattern(3 * CU + 7, 6);
    let w = early_file(&e, &data);
    up(&e).expect("upload");
    e.tier.punch_pass(u64::MAX, 0).expect("punch");
    assert!(!e.meta.map(E).l1.get(1));
    let w2 = Arc::new(e.tier.open_ino(EINO, true).expect("open"));
    let (started, resume) = e.l2.arm_gate(E);
    let w1 = Arc::clone(&w);
    let t = std::thread::spawn(move || w1.write_at(b"abc", C + 200));
    // The prefill of chunk 1 is reading L2 now.
    started.recv().unwrap();
    let w3 = Arc::clone(&w2);
    let t2 = std::thread::spawn(move || {
        w3.set_len(100)?;
        w3.set_len(3 * C)?;
        w3.write_at(b"NEW", C + 100)
    });
    await_resize_waiter(&e, E, &t2);
    resume.send(()).unwrap();
    t.join().unwrap().expect("write");
    t2.join().unwrap().expect("truncate, grow, write");
    // The truncation holds the inode's state lock while it waits, so the
    // write of "abc" comes after it (before or after the regrow).
    let got = read_range(&w2, 0, 3 * CU);
    let mut want = vec![0u8; 3 * CU];
    want[..100].copy_from_slice(&data[..100]);
    want[CU + 100..CU + 103].copy_from_slice(b"NEW");
    want[CU + 200..CU + 203].copy_from_slice(b"abc");
    assert_eq!(got.len(), want.len());
    let bad: Vec<usize> = (0..want.len())
        .filter(|&i| got[i] != want[i])
        .take(5)
        .collect();
    assert!(bad.is_empty(), "first wrong bytes at {bad:?}");
    assert_eq!(e.meta.map(E).size, 3 * C);
}

#[test]
fn truncate_waits_for_a_prefill_and_leaves_no_stale_bytes() {
    let e = env();
    let data = pattern(3 * CU + 7, 6);
    let w = early_file(&e, &data);
    up(&e).expect("upload");
    e.tier.punch_pass(u64::MAX, 0).expect("punch");
    let w2 = Arc::new(e.tier.open_ino(EINO, true).expect("open"));
    let (started, resume) = e.l2.arm_gate(E);
    let w1 = Arc::clone(&w);
    let t = std::thread::spawn(move || w1.write_at(b"abc", C + 200));
    started.recv().unwrap();
    let w3 = Arc::clone(&w2);
    let t2 = std::thread::spawn(move || w3.set_len(100));
    await_resize_waiter(&e, E, &t2);
    resume.send(()).unwrap();
    t.join().unwrap().expect("write");
    t2.join().unwrap().expect("truncate");
    // The truncation holds the inode's state lock while it waits, so the
    // write of "abc" comes after it, and nothing of the old chunk 1 shows.
    assert_eq!(e.meta.map(E).size, C + 203);
    assert_eq!(e.l1.get(E).expect("l1").len() as u64, C + 203);
    let mut want = vec![0u8; CU + 203];
    want[..100].copy_from_slice(&data[..100]);
    want[CU + 200..].copy_from_slice(b"abc");
    assert_eq!(read_range(&w2, 0, CU + 300), want);
}

#[test]
fn truncate_and_regrow_wait_for_fill_l1() {
    let e = env();
    let data = pattern(3 * CU + 7, 6);
    let w = early_file(&e, &data);
    up(&e).expect("upload");
    e.tier.punch_pass(u64::MAX, 0).expect("punch");
    w.write_at(b"q", 5).expect("dirty chunk 0");
    let (started, resume) = e.l2.arm_gate(E);
    let tier = Arc::clone(&e.tier);
    let t = std::thread::spawn(move || tier.ensure_l1(E));
    started.recv().unwrap();
    let w1 = Arc::clone(&w);
    let t2 = std::thread::spawn(move || {
        w1.set_len(100)?;
        w1.set_len(3 * C)?;
        w1.write_at(b"NEW", C + 100)
    });
    await_resize_waiter(&e, E, &t2);
    resume.send(()).unwrap();
    t.join().unwrap().expect("fill");
    t2.join().unwrap().expect("truncate, grow, write");
    assert_eq!(read_range(&w, C + 100, 3), b"NEW".to_vec());
    assert_eq!(read_range(&w, C, 100), vec![0u8; 100]);
}

#[test]
fn chunk_upload_does_not_cut_l2_to_an_unsaved_size() {
    let e = env();
    let data = pattern(3 * CU + 7, 7);
    let w = early_file(&e, &data);
    up(&e).expect("upload");
    w.write_at(b"q", 5).expect("dirty chunk 0");
    // Between the reload of the bits and the chunk's upload, a truncation
    // whose record fails: memory has the new size, the metadata the old.
    {
        let (meta, w) = (Arc::clone(&e.meta), Arc::clone(&w));
        *lock(&e.meta.after_blob_on) = Some((
            E,
            std::thread::current()
                .name()
                .unwrap_or_default()
                .to_string(),
            Box::new(move || {
                meta.fail_write_chunks.store(true, Ordering::SeqCst);
                assert!(w.set_len(100).is_err());
            }),
        ));
    }
    let _ = up(&e);
    e.meta.fail_write_chunks.store(false, Ordering::SeqCst);
    assert_eq!(e.meta.map(E).size, 3 * C + 7);
    // L2 still has every byte that the clean chunks of the metadata refer
    // to.
    assert_eq!(e.l2.get(E).expect("l2").len() as u64, 3 * C + 7);
    // Once the size is saved, the next pass uploads the chunk.
    up(&e).expect("upload");
    assert_eq!(e.meta.map(E).size, 100);
    assert!(!e.meta.map(E).is_dirty());
    assert_eq!(
        e.l2.get(E).as_deref(),
        Some(&data[..100])
            .map(|d| {
                let mut v = d.to_vec();
                v[5] = b'q';
                v
            })
            .as_deref()
    );
}

/// Blob of a tiered file (inode 51) whose chunk 1 is dirty without its
/// `l1` bit: what a lost commit of the undo of an eviction leaves. The L1
/// file has the newer bytes, L2 the older ones.
const U: BlobId = BlobId(0x51);

fn dirty_unmarked(e: &Env, with_l1_file: bool) -> (Vec<u8>, Vec<u8>) {
    let old = pattern(2 * CU, 8);
    let mut new = old.clone();
    new[CU + 3] ^= 0xff;
    e.l2.put(U, &old);
    if with_l1_file {
        e.l1.put(U, &new);
    }
    e.meta.add_blob(U, 2 * C, false, true, false, 0);
    e.meta.add_inode(51, U, Policy::Tiered);
    let mut s = lock(&e.meta.s);
    let map = s.map_mut(U).expect("map");
    map.dirty.set(1, true);
    s.sync(U);
    drop(s);
    (old, new)
}

#[test]
fn a_fetch_never_puts_l2_over_dirty_chunks() {
    let e = env();
    let (_, new) = dirty_unmarked(&e, true);
    assert!(e.tier.ensure_l1(U).is_err());
    assert_eq!(e.l1.get(U).as_deref(), Some(&new[..]));
    assert!(!e.meta.state(U).in_l1);
}

#[test]
fn a_fetch_that_finds_dirty_chunks_at_its_end_is_dropped() {
    let e = env();
    let old = pattern(2 * CU, 9);
    e.l2.put(U, &old);
    e.meta.add_blob(U, 2 * C, false, true, false, 0);
    e.meta.add_inode(51, U, Policy::Tiered);
    let (started, resume) = e.l2.arm_gate(U);
    let tier = Arc::clone(&e.tier);
    let t = std::thread::spawn(move || tier.ensure_l1(U));
    started.recv().unwrap();
    // The commit that marked a chunk dirty shows up while the fetch copies.
    {
        let mut s = lock(&e.meta.s);
        s.map_mut(U).expect("map").dirty.set(1, true);
        s.sync(U);
    }
    resume.send(()).unwrap();
    assert!(t.join().unwrap().is_err());
    assert!(!e.l1.has(U));
    assert!(!e.meta.state(U).in_l1);
}

#[test]
fn start_marks_dirty_chunks_in_l1_again() {
    // No upload workers: with `upload_delay = 0` a worker may upload the
    // dirty chunk between `start` and `shutdown` and clear its dirty bit,
    // which is correct but not what this test checks. The evictor still
    // runs its startup sweep and first pass.
    let mut c = cfg();
    c.upload_workers = 0;
    let e = env_with(c, true, 1 << 40);
    let (_, new) = dirty_unmarked(&e, true);
    e.tier.start().expect("start");
    e.tier.shutdown();
    let map = e.meta.map(U);
    assert_eq!(bits(&map.l1), vec![false, true]);
    assert_eq!(bits(&map.dirty), vec![false, true]);
    // The file reads the newer bytes: chunk 1 from L1, chunk 0 from L2.
    let r = e.tier.open_ino(51, false).expect("open");
    assert_eq!(read_range(&r, 0, 2 * CU), new);
}

#[test]
fn start_leaves_dirty_chunks_without_an_l1_file() {
    let e = env();
    dirty_unmarked(&e, false);
    e.tier.start().expect("start");
    e.tier.shutdown();
    let map = e.meta.map(U);
    assert!(!map.l1.any() && map.dirty.get(1));
}

#[test]
fn sync_makes_the_metadata_durable_and_saves_unsaved_bits() {
    let e = env();
    let w = early_file(&e, &pattern(CU + 5, 10));
    let before = e.meta.durable.load(Ordering::SeqCst);
    w.sync().expect("sync");
    assert_eq!(e.meta.durable.load(Ordering::SeqCst), before + 1);
    // A growth whose record fails: memory has the size, the metadata not.
    e.meta.fail_write_chunks.store(true, Ordering::SeqCst);
    assert!(w.write_at(b"tail", 2 * C).is_err());
    assert!(w.sync().is_err(), "the size is not in the metadata");
    e.meta.fail_write_chunks.store(false, Ordering::SeqCst);
    w.sync().expect("sync");
    assert_eq!(e.meta.map(E).size, 2 * C + 4);
    assert_eq!(e.meta.durable.load(Ordering::SeqCst), before + 2);
}

#[test]
fn a_failed_reload_after_a_flip_to_clean_leaves_the_cell_unsaved() {
    let e = env();
    let w = early_file(&e, &pattern(CU + 5, 11));
    {
        let meta = Arc::clone(&e.meta);
        *lock(&e.tier.layers_hook) = Some(Arc::new(move |_, _, phase| {
            if phase == Phase::After {
                meta.fail_blob.store(true, Ordering::SeqCst);
            }
            Ok(())
        }));
    }
    // A whole-blob flip to clean whose reload of the cell fails: memory
    // keeps the chunks dirty.
    e.tier
        .apply_layers(
            E,
            LayerUpdate {
                in_l2: Some(true),
                dirty: Some(false),
                ..Default::default()
            },
        )
        .expect("update");
    *lock(&e.tier.layers_hook) = None;
    e.meta.fail_blob.store(false, Ordering::SeqCst);
    assert!(!e.meta.map(E).dirty.any());
    // A write into chunk 0 must reach the metadata as dirty.
    w.write_at(b"x", 3).expect("write");
    assert!(e.meta.map(E).dirty.get(0), "the write left chunk 0 clean");
}

#[test]
fn a_chunk_upload_does_not_trust_a_hole_report_over_data() {
    let e = env();
    let data = pattern(2 * CU + 9, 12);
    let _w = early_file(&e, &data);
    // L1 says every chunk is a hole, but the chunks have data.
    e.l1.s.no_data.store(true, Ordering::SeqCst);
    up(&e).expect("upload");
    e.l1.s.no_data.store(false, Ordering::SeqCst);
    assert!(!e.meta.map(E).is_dirty());
    assert_eq!(e.l2.get(E).as_deref(), Some(&data[..]));
}

/// A tiered early file with `data`, uploaded and evicted whole, and a
/// reader opened by blob id (a state of its own) that reads it from L2
/// (reads are never admitted).
fn evicted_with_l2_reader(data: &[u8]) -> (Env, Handle) {
    let mut c = cfg();
    c.admit_bytes = 1 << 40;
    let e = env_with(c, true, 1 << 40);
    punched_tiered_file(&e, data);
    assert_eq!(e.tier.evict_to(u64::MAX, u64::MAX, 0).unwrap(), 1);
    let r = e.tier.open(E, false).expect("open");
    assert_eq!(read_range(&r, 0, 10), data[..10]);
    assert_eq!(lock(&r.state.st).layer, Layer::L2);
    (e, r)
}

#[test]
fn a_reader_on_l2_switches_to_the_l1_file_of_a_partly_punched_blob() {
    let data = pattern(3 * CU + 1000, 13);
    let (e, r) = evicted_with_l2_reader(&data);
    // A writer brings the blob back and writes; the chunks are uploaded
    // and punched, and a second write makes chunk 0 dirty in L1 only.
    let w = e.tier.open_ino(EINO, true).expect("open writer");
    w.write_at(b"NEW", 5).expect("write");
    up(&e).expect("upload");
    assert_eq!(e.tier.punch_pass(u64::MAX, 0).expect("punch"), 3);
    w.write_at(b"XYZ", 5).expect("write");
    assert!(!e.meta.state(E).in_l1);
    assert_eq!(read_range(&r, 5, 3), b"XYZ".to_vec());
}

#[test]
fn an_in_place_chunk_upload_waits_for_a_read_of_the_l2_file() {
    let data = pattern(3 * CU + 1000, 14);
    let (e, r) = evicted_with_l2_reader(&data);
    let r = Arc::new(r);
    let (started, resume) = e.l2.arm_gate(E);
    let r2 = Arc::clone(&r);
    let reader = std::thread::spawn(move || {
        let mut buf = vec![0u8; 10];
        r2.read_at(&mut buf, 0).map(|n| buf[..n].to_vec())
    });
    started.recv().unwrap();
    // The blob comes back into L1, chunk 0 is written and uploaded in
    // place while the read is inside the L2 file.
    let w = e.tier.open_ino(EINO, true).expect("open writer");
    w.write_at(b"NEW", 0).expect("write");
    let tier = Arc::clone(&e.tier);
    let up = std::thread::spawn(move || tier.upload_pass());
    std::thread::sleep(Duration::from_millis(200));
    assert!(
        !up.is_finished(),
        "the upload rewrote the chunk during the read"
    );
    resume.send(()).unwrap();
    assert_eq!(reader.join().unwrap().expect("read"), data[..10].to_vec());
    up.join().unwrap().expect("upload");
    w.sync().expect("fsync");
    assert!(!e.meta.map(E).dirty.get(0));
    assert_eq!(&e.l2.get(E).expect("l2")[..3], b"NEW");
}

/// A write that brings a punched chunk back and dirties it between the
/// eviction's snapshot of the `l1` bits and its flip: the undo marks the
/// dirty chunk in L1 again, so the next upload finds and cleans it.
#[test]
fn eviction_undo_keeps_a_chunk_written_in_the_window_in_l1() {
    let e = env();
    let data = pattern(3 * CU + 1000, 9);
    punched_tiered_file(&e, &data);
    assert_eq!(bits(&e.meta.map(E).l1), vec![false, false, false, true]);
    let w: Arc<Mutex<Option<Handle>>> = Arc::new(Mutex::new(None));
    let w2 = Arc::clone(&w);
    let done = Arc::new(AtomicBool::new(false));
    let done2 = Arc::clone(&done);
    set_layers_hook(&e, move |tier, _id, u, phase| {
        if phase == Phase::Before && u.in_l1 == Some(false) && !done2.swap(true, Ordering::SeqCst) {
            let h = tier.open_ino(EINO, true).expect("open w");
            h.write_at(b"NEWDATA", 10).expect("write");
            *lock(&w2) = Some(h);
        }
        Ok(())
    });
    e.tier.punch_unsupported.store(true, Ordering::SeqCst);
    assert_eq!(e.tier.evict_to(u64::MAX, u64::MAX, 0).expect("evict"), 0);
    *lock(&e.tier.layers_hook) = None;
    assert!(done.load(Ordering::SeqCst), "the write ran in the window");
    let map = e.meta.map(E);
    assert_eq!(bits(&map.l1), vec![true, false, false, true]);
    assert!(map.dirty.get(0));
    drop(lock(&w).take());
    up(&e).expect("upload");
    let map = e.meta.map(E);
    assert!(!map.dirty.any(), "chunk 0 uploaded");
    let mut want = data.clone();
    want[10..17].copy_from_slice(b"NEWDATA");
    assert_eq!(e.l2.get(E).as_deref(), Some(&want[..]));
}

/// A truncation while `fill_l1` copies punched chunks from L2 waits for the
/// chunk in flight only, goes before the next one, and keeps the state
/// lock free while it waits: a read of the file meanwhile does not wait.
#[test]
fn a_truncation_waits_for_one_chunk_of_a_fill_and_not_under_the_state_lock() {
    let e = env();
    let data = pattern(3 * CU + 1000, 7);
    punched_tiered_file(&e, &data);
    let w = Arc::new(e.tier.open_ino(EINO, true).expect("open w"));
    let r = Arc::new(e.tier.open_ino(EINO, false).expect("open r"));
    let cell = lock(&e.tier.chunks).get(&E).cloned().expect("cell");
    let (started, resume) = e.l2.arm_gate(E);
    let fill = {
        let tier = Arc::clone(&e.tier);
        std::thread::spawn(move || tier.ensure_l1(E))
    };
    started.recv().expect("first chunk of the fill");
    let (tx, trunc_done) = mpsc::channel();
    let trunc = {
        let w = Arc::clone(&w);
        let len = data.len() as u64 + 10;
        std::thread::spawn(move || {
            let r = w.set_len(len);
            tx.send(()).ok();
            r
        })
    };
    while cell.lock().resize_waiting == 0 {
        std::thread::sleep(Duration::from_millis(1));
    }
    // A read of the last chunk (in L1) while the truncation waits.
    let (rtx, read_done) = mpsc::channel();
    let reader = {
        let r = Arc::clone(&r);
        std::thread::spawn(move || {
            let mut buf = vec![0u8; 100];
            let n = r.read_at(&mut buf, 3 * C);
            rtx.send(()).ok();
            n
        })
    };
    let read_ok = read_done.recv_timeout(Duration::from_secs(10)).is_ok();
    // So does a write that needs no fill.
    let (wtx, write_done) = mpsc::channel();
    let writer = {
        let w = Arc::clone(&w);
        std::thread::spawn(move || {
            let r = w.write_at(b"late", 3 * C + 5);
            wtx.send(()).ok();
            r
        })
    };
    let write_ok = write_done.recv_timeout(Duration::from_secs(10)).is_ok();
    // The next chunk copy of the fill stops at a second gate, armed when
    // the copy of the first chunk reaches L1.
    type Gate2 = (mpsc::Receiver<()>, mpsc::Sender<()>);
    let gate2: Arc<Mutex<Option<Gate2>>> = Arc::default();
    {
        let (gate2, l2) = (Arc::clone(&gate2), Arc::clone(&e.l2));
        *lock(&e.l1.s.on_write) = Some(Box::new(move |id| {
            let mut g = lock(&gate2);
            if id == E && g.is_none() {
                *g = Some(l2.arm_gate(E));
            }
        }));
    }
    resume.send(()).ok();
    let trunc_ok = trunc_done.recv_timeout(Duration::from_secs(10)).is_ok();
    // Let the fill go on in any case, so the threads end.
    *lock(&e.l1.s.on_write) = None;
    if let Some((started2, resume2)) = lock(&gate2).take() {
        started2.recv_timeout(Duration::from_secs(10)).ok();
        resume2.send(()).ok();
    }
    assert!(read_ok, "the read waited for the truncation");
    assert!(write_ok, "the write waited for the truncation");
    writer.join().unwrap().expect("write");
    assert!(
        trunc_ok,
        "the truncation waited for more than one chunk copy"
    );
    trunc.join().unwrap().expect("set_len");
    reader.join().unwrap().expect("read");
    fill.join().unwrap().expect("fill");
    let map = e.meta.map(E);
    assert!(map.l1.all());
    let mut want = data.clone();
    want.resize(data.len() + 10, 0);
    want[3 * CU + 5..3 * CU + 9].copy_from_slice(b"late");
    assert_eq!(read_range(&r, 0, want.len()), want);
}

/// A chunk upload that grows the L2 blob from a 64 KiB boundary and writes
/// a chunk new to L2 changes nothing a reader may take from L2: it does not
/// wait for a read from L2 in progress.
#[test]
fn a_growing_upload_of_a_new_chunk_does_not_wait_for_reads_from_l2() {
    let e = env();
    let w = early_file(&e, &pattern(2 * CU, 12));
    up(&e).expect("upload");
    w.write_at(b"tail", 2 * C).expect("grow");
    assert_eq!(bits(&e.meta.map(E).dirty), vec![false, false, true]);
    let cell = e.tier.chunk_cell(E).expect("cell");
    // A reader of chunks in L2 holds the lock for its read.
    let read = cell.rewrite.read();
    let (tx, done) = mpsc::channel();
    let uploader = {
        let tier = Arc::clone(&e.tier);
        std::thread::spawn(move || {
            let r = tier.upload_pass();
            tx.send(()).ok();
            r
        })
    };
    let finished = done.recv_timeout(Duration::from_secs(10)).is_ok();
    drop(read);
    assert!(finished, "the upload waited for the read");
    uploader.join().unwrap().expect("upload");
    w.sync().expect("fsync");
    assert!(!e.meta.map(E).dirty.any());
}

/// Waits until an upload waits for the `rewrite` lock of `cell`: new
/// reads then wait behind it.
fn await_rewrite_waiter(cell: &ChunkCell) {
    let t0 = Instant::now();
    while cell.rewrite.try_read().is_some() {
        assert!(
            t0.elapsed() < Duration::from_secs(10),
            "new reads do not wait for the upload"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// An upload that rewrites a chunk in L2 is not starved by reads from L2
/// that keep coming: once it waits, new reads wait for it.
#[test]
fn reads_from_l2_that_keep_coming_do_not_starve_an_in_place_upload() {
    let e = env();
    let w = early_file(&e, &pattern(2 * CU, 14));
    up(&e).expect("upload");
    w.write_at(b"again", 10).expect("write");
    let cell = e.tier.chunk_cell(E).expect("cell");
    let read = cell.rewrite.read();
    let uploader = {
        let tier = Arc::clone(&e.tier);
        std::thread::spawn(move || tier.upload_pass())
    };
    // New reads wait for the upload (`try_read` fails), not only those
    // that come after the reads in progress end.
    await_rewrite_waiter(&cell);
    drop(read);
    uploader.join().unwrap().expect("upload pass");
    assert_eq!(&e.l2.get(E).expect("l2")[10..15], b"again");
}

/// An upload that rewrites a chunk in L2 waits for a read of L2 in
/// progress, but gives up its wait once a delete cancels its claim.
#[test]
fn an_upload_waiting_for_a_read_from_l2_observes_a_cancelled_claim() {
    let e = env();
    let w = early_file(&e, &pattern(2 * CU, 13));
    up(&e).expect("upload");
    w.write_at(b"again", 10).expect("write");
    let cell = e.tier.chunk_cell(E).expect("cell");
    let read = cell.rewrite.read();
    let uploader = {
        let tier = Arc::clone(&e.tier);
        std::thread::spawn(move || tier.upload_pass())
    };
    // The upload holds the claim and waits for the read.
    await_rewrite_waiter(&cell);
    let (tx, done) = mpsc::channel();
    let canceller = {
        let tier = Arc::clone(&e.tier);
        std::thread::spawn(move || {
            drop(tier.claim_cancel(E));
            tx.send(()).ok();
        })
    };
    let cancelled = done.recv_timeout(Duration::from_secs(10)).is_ok();
    drop(read);
    canceller.join().unwrap();
    assert!(cancelled, "the upload kept its claim while it waited");
    assert_eq!(uploader.join().unwrap().expect("upload pass"), 0);
    assert!(e.meta.map(E).dirty.get(0));
}

/// A fill under the blob's claim (the fetch worker's `fill_l1` of an
/// admitted read) does not wait for a length change: the thread that holds
/// the length change may need the claim itself to bring the blob into L1
/// (`ensure_l1` of the truncating write).
#[test]
fn a_fill_under_the_claim_lets_a_length_change_take_the_claim() {
    let e = env();
    let data = pattern(3 * CU + 1000, 2);
    punched_tiered_file(&e, &data);
    let r = e.tier.open_ino(EINO, false).expect("open");
    assert_eq!(read_range(&r, C, 10), data[CU..CU + 10]);
    assert!(lock(&e.tier.fills).contains(&E));
    let cell = e.tier.chunk_cell(E).expect("cell");
    // The fetch worker runs the queued fill and copies its first chunk.
    let (started, resume) = e.l2.arm_gate(E);
    let worker = {
        let tier = Arc::clone(&e.tier);
        std::thread::spawn(move || tier.background_fetch(E))
    };
    started.recv().expect("first chunk of the fill");
    assert!(e.tier.non_fetch_claim_held(E));
    // A truncating thread waits for that chunk, holds the cell, then
    // brings the blob into L1.
    let (done_tx, done) = mpsc::channel();
    let truncation = {
        let tier = Arc::clone(&e.tier);
        let cell = Arc::clone(&cell);
        std::thread::spawn(move || {
            let hold = cell.hold_resize();
            let r = tier.ensure_l1(E);
            drop(hold);
            done_tx.send(()).ok();
            r
        })
    };
    await_resize_waiter(&e, E, &truncation);
    resume.send(()).expect("resume");
    let finished = done.recv_timeout(Duration::from_secs(10)).is_ok();
    assert!(
        finished,
        "the length change and the fill wait for each other"
    );
    truncation.join().unwrap().expect("ensure_l1");
    worker.join().unwrap().expect("fill");
    assert!(e.meta.map(E).l1.all());
    assert_eq!(e.l1.get(E).as_deref(), Some(&data[..]));
}

/// A fill under the blob's claim that waits for another thread's copy of a
/// chunk gives up its wait once a delete cancels the claim.
#[test]
fn a_fill_waiting_for_another_copy_observes_a_cancelled_claim() {
    let e = env();
    let data = pattern(3 * CU + 1000, 3);
    punched_tiered_file(&e, &data);
    let w = Arc::new(e.tier.open_ino(EINO, true).expect("open"));
    // A write into chunk 1 copies it back without a claim, and stalls.
    let (started, resume) = e.l2.arm_gate(E);
    let writer = {
        let w = Arc::clone(&w);
        std::thread::spawn(move || w.write_at(b"x", C + 5))
    };
    started.recv().expect("copy of chunk 1");
    // The fill copies chunks 0 and 2 and waits for chunk 1.
    let filler = {
        let tier = Arc::clone(&e.tier);
        std::thread::spawn(move || tier.ensure_l1(E))
    };
    let t0 = Instant::now();
    while bits(&e.meta.map(E).l1) != vec![true, false, true, true] {
        assert!(t0.elapsed() < Duration::from_secs(10), "no fill ran");
        std::thread::sleep(Duration::from_millis(1));
    }
    let (tx, done) = mpsc::channel();
    let canceller = {
        let tier = Arc::clone(&e.tier);
        std::thread::spawn(move || {
            drop(tier.claim_cancel(E));
            tx.send(()).ok();
        })
    };
    let cancelled = done.recv_timeout(Duration::from_secs(10)).is_ok();
    resume.send(()).ok();
    canceller.join().unwrap();
    assert!(cancelled, "the fill kept its claim while it waited");
    assert!(matches!(filler.join().unwrap(), Err(Error::NotFound)));
    writer.join().unwrap().expect("write");
}

/// A chunk copied back from L2 whose `l1` bit could not be persisted stays
/// out of L1 in memory too, in a fill and in a write.
#[test]
fn a_failed_persist_after_a_copy_from_l2_leaves_the_chunk_out_of_l1() {
    let e = env();
    let data = pattern(3 * CU + 1000, 5);
    punched_tiered_file(&e, &data);
    let cell = e.tier.chunk_cell(E).expect("cell");
    e.meta.fail_write_chunks.store(true, Ordering::SeqCst);
    assert!(e.tier.ensure_l1(E).is_err());
    assert_eq!(bits(&cell.lock().map.l1), vec![false, false, false, true]);
    assert_eq!(cell.holes.load(Ordering::SeqCst), 3);
    // A write's own copy (under the state lock).
    let l1: Arc<dyn BlobFile> = Arc::from(e.l1.open(E, true).expect("l1"));
    assert!(e.tier.begin_write(&cell, &*l1, 5, 10, None, None).is_err());
    assert_eq!(bits(&cell.lock().map.l1), vec![false, false, false, true]);
    assert_eq!(cell.holes.load(Ordering::SeqCst), 3);
    e.meta.fail_write_chunks.store(false, Ordering::SeqCst);
    assert_eq!(bits(&e.meta.map(E).l1), vec![false, false, false, true]);
    e.tier.ensure_l1(E).expect("ensure_l1");
    assert!(cell.lock().map.l1.all());
}

#[test]
fn chunk_regrown_during_its_upload_stays_dirty() {
    // A truncation to 0 and a rewrite during the upload of chunk 1 drop the
    // chunk and create it again. Its generation must not come back to the
    // value the upload saw, or the old bytes would count as uploaded.
    let e = env();
    let data = pattern(3 * CU + 5, 4);
    let w = early_file(&e, &data);
    let newd = pattern(3 * CU + 5, 99);
    let n = Arc::new(AtomicUsize::new(0));
    {
        let (w, n, newd) = (Arc::clone(&w), Arc::clone(&n), newd.clone());
        *lock(&e.l2.s.on_write) = Some(Box::new(move |id| {
            // The 65th L2 write is the first slot of chunk 1.
            if id == E && n.fetch_add(1, Ordering::SeqCst) == 64 {
                w.set_len(0).expect("truncate");
                w.write_at(&newd, 0).expect("rewrite");
            }
        }));
    }
    up(&e).expect("upload");
    *lock(&e.l2.s.on_write) = None;
    assert!(
        e.meta.map(E).dirty.get(1),
        "chunk 1 changed during its upload"
    );
    assert_eq!(read_range(&w, C, 16), newd[CU..CU + 16].to_vec());
    e.tier.punch_pass(u64::MAX, 0).expect("punch");
    assert_eq!(read_range(&w, C, 16), newd[CU..CU + 16].to_vec());
    // Uploaded again, the punched chunks read the new bytes from L2.
    while up(&e).expect("upload") > 0 {}
    e.tier.punch_pass(u64::MAX, 0).expect("punch");
    assert_eq!(read_range(&w, 0, newd.len()), newd);
}

#[test]
fn a_write_that_ends_during_the_undo_of_an_eviction_keeps_the_undo() {
    // An append marks chunk 3 dirty, then the evictor flips the blob out of
    // L1, finds the writer and undoes the flip. The append ends while the
    // undo writes the metadata: it must not persist bits from before the
    // undo over it.
    let e = env();
    let w = tiered_early(&e);
    w.write_at(&pattern(3 * CU + 1000, 5), 0).unwrap();
    up(&e).unwrap();
    drop(w);
    e.tier.punch_unsupported.store(true, Ordering::SeqCst);
    // The append's data write waits for `go`.
    let (in_write_tx, in_write_rx) = mpsc::channel::<()>();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let (in_write_tx, go_rx) = (Mutex::new(in_write_tx), Mutex::new(go_rx));
    let in_write_rx = Mutex::new(in_write_rx);
    let armed = AtomicBool::new(true);
    *lock(&e.l1.s.on_write) = Some(Box::new(move |id| {
        if id == E && armed.swap(false, Ordering::SeqCst) {
            lock(&in_write_tx).send(()).unwrap();
            lock(&go_rx)
                .recv_timeout(Duration::from_secs(10))
                .expect("the undo of the eviction did not let the append go on within 10 s");
        }
    }));
    let (done_tx, done_rx) = mpsc::channel::<()>();
    let appender: Arc<Mutex<Option<std::thread::JoinHandle<()>>>> = Arc::default();
    let slot = Arc::clone(&appender);
    let done_tx = Mutex::new(Some(done_tx));
    let flipped = Arc::new(AtomicBool::new(false));
    let f2 = Arc::clone(&flipped);
    set_layers_hook(&e, move |tier, _, u, phase| {
        if phase == Phase::After && u == L1_OFF {
            f2.store(true, Ordering::SeqCst);
        }
        if phase == Phase::Before && u == L1_OFF {
            let tier = Arc::clone(tier);
            let done = lock(&done_tx).take().unwrap();
            *lock(&slot) = Some(std::thread::spawn(move || {
                let h = tier.open_ino(EINO, true).expect("open");
                h.write_at(b"APPENDED", 3 * C + 1000).expect("append");
                done.send(()).unwrap();
            }));
            lock(&in_write_rx)
                .recv_timeout(Duration::from_secs(10))
                .expect("the append did not reach its data write within 10 s");
        }
        Ok(())
    });
    // When the undo after the flip has written the `l1` bits back: let the
    // append end,
    // and give it time to persist.
    let go_tx = Mutex::new(Some(go_tx));
    let done_rx = Mutex::new(done_rx);
    *lock(&e.meta.after_map_write) = Some(Arc::new(move |id, map| {
        if id == E && flipped.load(Ordering::SeqCst) && map.l1.get(0) {
            if let Some(go) = lock(&go_tx).take() {
                go.send(()).unwrap();
                let _ = lock(&done_rx).recv_timeout(Duration::from_millis(500));
            }
        }
    }));
    let _ = e.tier.evict_to(u64::MAX, u64::MAX, 0);
    lock(&appender).take().expect("appender").join().unwrap();
    *lock(&e.tier.layers_hook) = None;
    *lock(&e.meta.after_map_write) = None;
    *lock(&e.l1.s.on_write) = None;
    let map = e.meta.map(E);
    assert_eq!(bits(&map.l1), vec![true; 4], "the undo stays");
    assert!(map.dirty.get(3));
    assert_eq!(e.tier.chunk_cell(E).unwrap().lock().map, map);
}

/// Fails the test (through the returned flag) if a chunk becomes clean in
/// the metadata while the L1 file of `id` has writes that were not synced.
/// The file counts as written when this starts.
fn watch_clean_after_sync(e: &Env, id: BlobId) -> Arc<AtomicBool> {
    let unsynced = Arc::new(AtomicBool::new(true));
    let bad = Arc::new(AtomicBool::new(false));
    {
        let u = Arc::clone(&unsynced);
        *lock(&e.l1.s.on_write) = Some(Box::new(move |b| {
            if b == id {
                u.store(true, Ordering::SeqCst);
            }
        }));
        let u = Arc::clone(&unsynced);
        *lock(&e.l1.s.on_sync) = Some(Box::new(move |b| {
            if b == id {
                u.store(false, Ordering::SeqCst);
            }
        }));
    }
    let prev: Mutex<Option<ChunkMap>> = Mutex::new(Some(e.meta.map(id)));
    let b = Arc::clone(&bad);
    *lock(&e.meta.after_map_write) = Some(Arc::new(move |b_id, map| {
        if b_id != id {
            return;
        }
        let mut p = lock(&prev);
        if let Some(old) = p.as_ref() {
            let cleaned =
                (0..map.count().min(old.count())).any(|i| old.dirty.get(i) && !map.dirty.get(i));
            if cleaned && unsynced.load(Ordering::SeqCst) {
                b.store(true, Ordering::SeqCst);
            }
        }
        *p = Some(map.clone());
    }));
    bad
}

#[test]
fn a_chunk_upload_syncs_the_l1_file_before_the_chunk_is_clean() {
    let e = env();
    let _w = early_file(&e, &pattern(2 * CU + 7, 6));
    let bad = watch_clean_after_sync(&e, E);
    assert_eq!(up(&e).expect("upload"), 1);
    assert!(!e.meta.state(E).dirty);
    assert!(!bad.load(Ordering::SeqCst), "clean while L1 was not synced");
}

#[test]
fn a_whole_upload_syncs_the_l1_file_before_the_blob_is_clean() {
    let e = env();
    let (w, _cell, _file) = tiered_file(&e, 2 * CU + 7);
    drop(w);
    let bad = watch_clean_after_sync(&e, E);
    assert_eq!(up(&e).expect("upload"), 1);
    assert!(!e.meta.state(E).dirty);
    assert!(!bad.load(Ordering::SeqCst), "clean while L1 was not synced");
}

#[test]
fn a_fill_under_a_claim_stops_at_the_next_piece_once_cancelled() {
    let e = env();
    let data = pattern(3 * CU + 1000, 8);
    punched_tiered_file(&e, &data);
    let before = e.l2.read_bytes();
    let (started, resume) = e.l2.arm_gate(E);
    let filler = {
        let tier = Arc::clone(&e.tier);
        std::thread::spawn(move || tier.ensure_l1(E))
    };
    started.recv().expect("first read of the fill");
    // A delete cancels the claim while the first piece is read.
    lock(&e.tier.busy)
        .get(&E)
        .expect("the fill's claim")
        .cancel
        .store(true, Ordering::SeqCst);
    resume.send(()).unwrap();
    assert!(matches!(filler.join().unwrap(), Err(Error::NotFound)));
    let read = e.l2.read_bytes() - before;
    assert!(
        read <= COPY_BUF as u64,
        "read {read} bytes after the cancel"
    );
    assert_eq!(bits(&e.meta.map(E).l1), vec![false, false, false, true]);
}

#[test]
fn a_reader_on_l2_moves_to_a_partly_punched_blob_without_waiting_for_its_claim() {
    let e = env();
    let data = pattern(3 * CU + 1000, 9);
    punched_tiered_file(&e, &data);
    assert_eq!(e.tier.evict_to(u64::MAX, u64::MAX, 0).unwrap(), 1);
    let r = Arc::new(e.tier.open_ino(EINO, false).expect("open"));
    assert_eq!(read_range(&r, 0, 16), data[..16]);
    assert_eq!(lock(&r.state.st).layer, Layer::L2);
    // Back into L1, then punched again: some chunks are in L1.
    e.tier.ensure_l1(E).expect("fetch");
    assert_eq!(e.tier.punch_pass(u64::MAX, 0).unwrap(), 3);
    assert!(!e.meta.state(E).in_l1);
    // A chunk upload or a punch holds the claim for a while.
    let claim = e.tier.try_claim(E).expect("claim");
    let (tx, done) = mpsc::channel();
    let reader = {
        let r = Arc::clone(&r);
        std::thread::spawn(move || {
            let got = read_range(&r, 3 * C, 16);
            tx.send(()).ok();
            got
        })
    };
    let quick = done.recv_timeout(Duration::from_secs(2)).is_ok();
    drop(claim);
    assert_eq!(reader.join().unwrap(), data[3 * CU..3 * CU + 16]);
    assert!(quick, "the read waited for the claim");
    assert_eq!(lock(&r.state.st).layer, Layer::L1);
}

#[test]
fn a_partly_punched_blob_is_never_fetched_whole() {
    let e = env();
    let data = pattern(3 * CU + 1000, 10);
    punched_tiered_file(&e, &data);
    let started = e.tier.fetch_or_start(E, false).expect("start");
    assert!(
        matches!(started, Started::Partial),
        "a fetch would replace the L1 file"
    );
    drop(started);
    assert!(lock(&e.tier.busy).is_empty(), "claim released");
    assert!(!lock(&e.l1.s.tmp).contains_key(&E), "no temporary blob");
    // A writer fills the punched chunks instead.
    e.tier.ensure_l1(E).expect("ensure_l1");
    assert!(e.meta.state(E).in_l1);
    assert_eq!(e.l1.get(E).as_deref(), Some(&data[..]));
}

#[test]
fn a_fill_does_not_wait_for_the_claim_of_a_fetch_nobody_runs() {
    let e = env();
    let data = pattern(3 * CU + 1000, 11);
    punched_tiered_file(&e, &data);
    let cell = e.tier.chunk_cell(E).expect("cell");
    // Evicted whole, then a reader's fetch waits for a fetch worker.
    assert_eq!(e.tier.evict_to(u64::MAX, u64::MAX, 0).unwrap(), 1);
    let Started::Fetch(f) = e.tier.fetch_or_start(E, false).expect("start") else {
        panic!("no fetch");
    };
    // The fetch worker that would run it fills the blob first.
    let (tx, done) = mpsc::channel();
    let filler = {
        let (tier, cell) = (Arc::clone(&e.tier), Arc::clone(&cell));
        std::thread::spawn(move || {
            let r = tier.fill_l1(&cell);
            tx.send(()).ok();
            r
        })
    };
    let quick = done.recv_timeout(Duration::from_secs(2)).is_ok();
    if f.take_run() {
        e.tier.run_fetch(&f).expect("fetch");
    }
    let r = filler.join().unwrap();
    assert!(quick, "the fill waited for the fetch's claim");
    assert!(!r.expect("fill"), "the fetch brings the blob in");
    assert_eq!(e.l1.get(E).as_deref(), Some(&data[..]));
}

#[test]
fn a_fill_waiting_for_a_claim_gives_up_on_shutdown() {
    let e = env();
    let data = pattern(3 * CU + 1000, 12);
    punched_tiered_file(&e, &data);
    let cell = e.tier.chunk_cell(E).expect("cell");
    let claim = e.tier.try_claim(E).expect("claim");
    let (tx, done) = mpsc::channel();
    let filler = {
        let (tier, cell) = (Arc::clone(&e.tier), Arc::clone(&cell));
        std::thread::spawn(move || {
            let r = tier.fill_l1(&cell);
            tx.send(()).ok();
            r
        })
    };
    std::thread::sleep(Duration::from_millis(50));
    e.tier.stop.store(true, Ordering::SeqCst);
    let quick = done.recv_timeout(Duration::from_secs(2)).is_ok();
    drop(claim);
    let r = filler.join().unwrap();
    assert!(quick, "the fill kept waiting after the stop");
    assert!(r.is_err());
}

/// A truncation to the length the file has changes nothing: no read from
/// L2, no dirty chunk, no new write time, nothing to upload. The
/// reservation is cut down like with any truncation.
#[test]
fn a_truncation_to_the_current_length_of_a_blob_in_l2_does_nothing() {
    let e = env();
    e.l2.put(A, b"0123456789");
    e.meta.add_blob(A, 10, false, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    e.meta.set_reservation(A, 1000).unwrap();
    let before = e.meta.state(A);
    assert!(e.tier.keep_len(2, 10).expect("same length"));
    assert_eq!(e.l2.reads(), 0, "read L2");
    assert!(!e.l1.has(A), "brought the blob into L1");
    let after = e.meta.state(A);
    assert!(!after.dirty && !after.in_l1 && after.in_l2);
    assert_eq!((after.size, after.last_write), (10, before.last_write));
    assert!(!e.meta.map(A).dirty.any());
    assert_eq!(e.meta.reservations().unwrap(), vec![(A, 10)]);
    assert_eq!(up(&e).unwrap(), 0);
    // Another length goes through a writable handle.
    assert!(!e.tier.keep_len(2, 9).expect("other length"));
    assert!(!e.tier.keep_len(2, 11).expect("other length"));
    assert_eq!(e.l2.reads(), 0);
}

#[test]
fn a_truncation_to_the_current_length_of_a_partly_punched_blob_does_nothing() {
    let (e, m) = metrics_env_with(cfg(), 1 << 40);
    let data = pattern(3 * CU + 1000, 5);
    let w = early_file(&e, &data);
    up(&e).expect("upload");
    assert_eq!(e.tier.punch_pass(u64::MAX, 0).expect("punch"), 3);
    let map = e.meta.map(E);
    let state = e.meta.state(E);
    let (reads, set_lens) = (e.l2.reads(), e.l1.s.set_lens.load(Ordering::SeqCst));
    let len = data.len() as u64;
    w.set_len(len).expect("same length");
    // A second writer opened now finds the punched L1 file and does the same.
    let w2 = e.tier.open_ino(EINO, true).expect("open");
    w2.set_len(len).expect("same length");
    assert_eq!(e.l2.reads(), reads, "brought chunks back from L2");
    assert_eq!(e.l1.s.set_lens.load(Ordering::SeqCst), set_lens);
    assert_eq!(e.meta.map(E), map, "changed the chunk bits");
    let after = e.meta.state(E);
    assert!(!after.dirty);
    assert_eq!(after.last_write, state.last_write, "recorded a write");
    assert_eq!(up(&e).unwrap(), 0, "uploaded again");
    assert!(has_line(
        &m,
        "tierfs_chunks_reuploaded_total{rule=\"default\"} 0"
    ));
    assert!(e.tier.keep_len(EINO, len).expect("same length"));
    assert!(!m
        .encode()
        .unwrap()
        .lines()
        .any(|l| l.starts_with("tierfs_chunks_refilled_total{") && !l.ends_with(" 0")));
    // A real shrink still brings the chunk at the new end back and marks
    // it dirty, and a growth after it as well.
    w.set_len(C + 5).expect("shrink");
    let map = e.meta.map(E);
    assert_eq!(map.size, C + 5);
    assert_eq!(bits(&map.dirty), vec![false, true]);
    assert_eq!(read_range(&w, 0, 2 * CU), data[..CU + 5]);
    w.set_len(2 * C).expect("grow");
    assert_eq!(e.meta.map(E).size, 2 * C);
    let mut want = data[..CU + 5].to_vec();
    want.resize(2 * CU, 0);
    assert_eq!(read_range(&w, 0, 2 * CU), want);
    up(&e).expect("upload");
    assert_eq!(e.l2.get(E).as_deref(), Some(&want[..]));
}

/// A length change that holds the cell, or waits for it, may be about to
/// change the length: a truncation to the old length must not be skipped
/// then, but take the full path, which waits for it.
#[test]
fn a_truncation_to_the_current_length_is_not_skipped_during_another_length_change() {
    let e = env();
    let data = pattern(CU + 10, 6);
    let w = early_file(&e, &data);
    let len = data.len() as u64;
    let cell = e.tier.chunk_cell(E).expect("cell");
    let hold = cell.hold_resize();
    assert!(!e.tier.keep_len(EINO, len).expect("held"));
    drop(hold);
    cell.lock().resize_waiting += 1;
    assert!(!e.tier.keep_len(EINO, len).expect("waiting"));
    cell.lock().resize_waiting -= 1;
    // Unsaved bits go through the full path, which persists them.
    cell.unsaved.store(true, Ordering::SeqCst);
    assert!(!e.tier.keep_len(EINO, len).expect("unsaved"));
    w.set_len(len).expect("full path");
    assert!(!cell.unsaved.load(Ordering::SeqCst));
    assert!(e.tier.keep_len(EINO, len).expect("same length"));
}
