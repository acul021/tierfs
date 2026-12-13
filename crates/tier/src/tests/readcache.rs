//! Tests of the read cache: chunks that reads keep in L1, their admission
//! on a second read, the budget and LRU order, the read-ahead of
//! sequential readers, and how cached chunks meet writes, uploads, sync
//! points and evictions.

use super::*;
use crate::readcache::{CacheJob, Class, AHEAD_PAUSE, CORRELATED};
use tierfs_metrics::Metrics;
use tierfs_metrics::RuleLabel;

const C: u64 = tierfs_core::CHUNK_SIZE;
const CU: usize = C as usize;
const INO: Ino = 3;
const ID: BlobId = BlobId(0x5c);
const INO2: Ino = 4;
const ID2: BlobId = BlobId(0x5d);

fn pattern(n: usize, seed: u8) -> Vec<u8> {
    (0..n)
        .map(|i| (i as u8).wrapping_mul(29).wrapping_add(seed) | 1)
        .collect()
}

/// A config with the read cache on: `max` bytes, `prefetch` chunks of
/// read-ahead, and no whole fetches on reads.
fn cache_cfg(max: u64, prefetch: u32) -> TierConfig {
    TierConfig {
        whole_fetch: false,
        read_cache: ReadCacheConfig {
            max: CacheMax::Bytes(max),
            window: Duration::from_secs(3600),
            prefetch_chunks: prefetch,
        },
        ..cfg()
    }
}

/// An engine with metrics whose L1 is sparse (`set_len` allocates nothing,
/// like a real filesystem).
fn cache_env(max: u64, prefetch: u32, l1_total: u64) -> (Env, Arc<Metrics>) {
    let meta = Arc::new(FakeMeta::default());
    let l1 = MemStore::new(l1_total);
    l1.s.sparse.store(true, Ordering::SeqCst);
    let l2 = MemStore::new(1 << 40);
    let m = Arc::new(Metrics::new());
    let tier = Tier::with_metrics(
        meta.clone() as Arc<dyn MetaStore>,
        l1.clone() as Arc<dyn BlobStore>,
        Some(l2.clone() as Arc<dyn BlobStore>),
        cache_cfg(max, prefetch),
        Some(Arc::clone(&m)),
    );
    (Env { tier, meta, l1, l2 }, m)
}

/// A tiered file whose blob is only in L2 (evicted).
fn evicted_file(e: &Env, ino: Ino, id: BlobId, len: usize, seed: u8) -> Vec<u8> {
    let data = pattern(len, seed);
    e.l2.put(id, &data);
    e.meta.add_blob(id, len as u64, false, true, false, 0);
    e.meta.add_inode(ino, id, Policy::Tiered);
    data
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

/// Moves the clock of the read cache on, so the next read of a chunk is
/// another access than the last one.
fn later(e: &Env) {
    e.tier
        .clock_skew
        .fetch_add((CORRELATED * 2).as_nanos() as u64, Ordering::SeqCst);
}

/// Reads 4 KiB in the middle of each chunk of `chunks` through `h`, checks
/// the bytes, and runs the fills the reads queued.
fn touch(e: &Env, h: &Handle, data: &[u8], chunks: &[u64]) {
    for &c in chunks {
        let off = c * C + C / 2;
        let got = read_range(h, off, 4096);
        assert_eq!(got, data[off as usize..off as usize + 4096], "chunk {c}");
    }
    e.tier.test_fetch_pass().expect("fetch pass");
}

/// Two accesses of each chunk of `chunks`: they are cached afterwards.
fn cache_chunks(e: &Env, h: &Handle, data: &[u8], chunks: &[u64]) {
    touch(e, h, data, chunks);
    later(e);
    touch(e, h, data, chunks);
    later(e);
}

fn l1_bits(e: &Env, id: BlobId) -> Vec<bool> {
    let m = e.meta.map(id);
    (0..m.count()).map(|i| m.l1.get(i)).collect()
}

/// The value of a series without labels, or the sum over the `rule`
/// labels of a counter (`name` without the braces).
fn value(m: &Metrics, name: &str) -> u64 {
    let text = m.encode().expect("encode");
    text.lines()
        .filter_map(|l| {
            let (series, v) = l.rsplit_once(' ')?;
            (series == name || series.strip_prefix(name)?.starts_with('{')).then_some(v)
        })
        .map(|v| v.parse::<u64>().expect("value"))
        .sum()
}

fn class(e: &Env, id: BlobId, chunk: u64) -> Option<Class> {
    lock(&e.tier.read_cache).class_of(id, chunk)
}

#[test]
fn scattered_reads_become_l1_hits_after_the_second_access() {
    let (e, m) = cache_env(64 * C, 0, 1 << 40);
    let data = evicted_file(&e, INO, ID, 4 * CU + 1000, 1);
    let h = e.tier.open_ino(INO, false).expect("open");
    // First access: served from L2, nothing in L1.
    touch(&e, &h, &data, &[1, 3]);
    assert!(!e.l1.has(ID), "a first read keeps nothing");
    // The same reads again at once: the same access (correlated).
    touch(&e, &h, &data, &[1, 3]);
    assert!(!e.l1.has(ID));
    // A second access later: admitted, the chunks go into a sparse L1 file.
    later(&e);
    touch(&e, &h, &data, &[1, 3]);
    assert_eq!(l1_bits(&e, ID), vec![false, true, false, true, false]);
    let map = e.meta.map(ID);
    assert!(!map.is_dirty(), "cached chunks are clean");
    assert!(map.in_l2());
    assert_eq!(class(&e, ID, 1), Some(Class::Reused));
    assert_eq!(e.l1.punched(ID), 2 * C + 1000, "only two chunks take space");
    assert_eq!(value(&m, "tierfs_read_cache_admitted_chunks_total"), 2);
    // From now on the chunks come from L1, whatever the handle.
    let reads = e.l2.reads();
    let h2 = e.tier.open_ino(INO, false).expect("open");
    touch(&e, &h2, &data, &[1, 3]);
    touch(&e, &h, &data, &[1, 3]);
    assert_eq!(e.l2.reads(), reads, "served from L1");
    assert_eq!(value(&m, "tierfs_read_cache_hit_bytes_total"), 4 * 4096);
    // Chunks not cached still come from L2, and the whole file reads back.
    assert_eq!(read_range(&h, 0, data.len()), data);
    assert!(e.l2.reads() > reads);
    assert!(value(&m, "tierfs_read_cache_miss_bytes_total") > 0);
}

#[test]
fn a_single_sequential_pass_does_not_evict_hot_chunks() {
    // Three chunks for reused chunks, one for chunks read ahead.
    let (e, _m) = cache_env(4 * C, 1, 1 << 40);
    let hot = evicted_file(&e, INO, ID, 2 * CU, 1);
    let h = e.tier.open_ino(INO, false).expect("open");
    cache_chunks(&e, &h, &hot, &[0, 1]);
    assert_eq!(l1_bits(&e, ID), vec![true, true]);
    // One pass over a file of eight chunks, in reads of 1 MiB.
    let big = evicted_file(&e, INO2, ID2, 8 * CU, 2);
    let s = e.tier.open_ino(INO2, false).expect("open");
    let mut off = 0;
    while off < big.len() {
        let got = read_range(&s, off as u64, 1 << 20);
        assert_eq!(got, big[off..off + (1 << 20)]);
        off += 1 << 20;
        e.tier.test_fetch_pass().expect("fetch pass");
    }
    // The hot chunks are still cached.
    assert_eq!(l1_bits(&e, ID), vec![true, true]);
    assert_eq!(class(&e, ID, 0), Some(Class::Reused));
    assert_eq!(class(&e, ID, 1), Some(Class::Reused));
    // The pass admitted nothing; what it read ahead stays in its budget.
    let rc = lock(&e.tier.read_cache);
    assert_eq!(rc.bytes(Class::Reused), 2 * C);
    assert!(rc.bytes(Class::Ahead) <= C, "{}", rc.bytes(Class::Ahead));
    drop(rc);
    assert!((0..8).all(|c| class(&e, ID2, c) != Some(Class::Reused)));
    // The hot chunks are still hits.
    let reads = e.l2.reads();
    touch(&e, &h, &hot, &[0, 1]);
    assert_eq!(e.l2.reads(), reads);
}

#[test]
fn a_sequential_reader_gets_chunks_ahead_and_a_random_one_does_not() {
    let (e, m) = cache_env(64 * C, 2, 1 << 40);
    let big = evicted_file(&e, INO, ID, 10 * CU, 3);
    // Random 4 KiB reads all over the file, each once: no read-ahead, no
    // fill, no L1 file.
    let r = e.tier.open_ino(INO, false).expect("open");
    for i in [7u64, 2, 9, 0, 5, 3, 8, 1, 6, 4] {
        let off = i * C + 4096 * i;
        assert_eq!(
            read_range(&r, off, 4096),
            big[off as usize..off as usize + 4096]
        );
    }
    assert_eq!(e.tier.test_fetch_pass().expect("fetch pass"), 0);
    assert!(!e.l1.has(ID));
    // A sequential reader: once it read 16 MiB, two chunks come ahead into
    // L1, from the one after the next chunk on.
    let s = e.tier.open_ino(INO, false).expect("open");
    let mut off = 0usize;
    while off < 4 * CU {
        assert_eq!(
            read_range(&s, off as u64, 1 << 20),
            big[off..off + (1 << 20)]
        );
        off += 1 << 20;
    }
    assert_eq!(e.tier.test_fetch_pass().expect("fetch pass"), 1);
    assert_eq!(
        l1_bits(&e, ID),
        vec![false, false, false, false, false, true, true, false, false, false]
    );
    assert_eq!(class(&e, ID, 5), Some(Class::Ahead));
    assert_eq!(value(&m, "tierfs_prefetch_bytes_total"), 2 * C);
    // Chunk 4 comes from L2; the reads of it ask for chunk 7.
    while off < 5 * CU {
        read_range(&s, off as u64, 1 << 20);
        off += 1 << 20;
    }
    e.tier.test_fetch_pass().expect("fetch pass");
    assert!(e.meta.map(ID).l1.get(7));
    // The stream reads chunk 5 from L1.
    let reads = e.l2.reads();
    assert_eq!(
        read_range(&s, off as u64, 1 << 20),
        big[off..off + (1 << 20)]
    );
    assert_eq!(e.l2.reads(), reads);
    assert_eq!(value(&m, "tierfs_prefetch_hit_bytes_total"), 1 << 20);
    // It stays a chunk read ahead: the stream itself does not reuse it,
    // and it is the first to go.
    assert_eq!(class(&e, ID, 5), Some(Class::Ahead));
    let none = std::collections::HashSet::new();
    assert_eq!(
        lock(&e.tier.read_cache).victim(Class::Ahead, &none),
        Some((ID, 5))
    );
    // A read of another access is a first access of the chunk, a second
    // one reuses it.
    touch(&e, &r, &big, &[5]);
    assert_eq!(class(&e, ID, 5), Some(Class::Ahead));
    later(&e);
    touch(&e, &r, &big, &[5]);
    assert_eq!(class(&e, ID, 5), Some(Class::Reused));
}

#[test]
fn the_budget_keeps_the_least_recently_used_chunks_out() {
    // Two chunks of budget, no read-ahead.
    let (e, m) = cache_env(2 * C, 0, 1 << 40);
    let data = evicted_file(&e, INO, ID, 4 * CU, 4);
    let h = e.tier.open_ino(INO, false).expect("open");
    cache_chunks(&e, &h, &data, &[0, 1]);
    assert_eq!(l1_bits(&e, ID), vec![true, true, false, false]);
    // A hit on chunk 0 makes chunk 1 the least recently used.
    touch(&e, &h, &data, &[0]);
    cache_chunks(&e, &h, &data, &[2]);
    assert_eq!(l1_bits(&e, ID), vec![true, false, true, false]);
    assert_eq!(e.tier.cache_bytes(), 2 * C);
    assert_eq!(value(&m, "tierfs_read_cache_evicted_chunks_total"), 1);
    assert_eq!(e.l1.punched(ID), 2 * C, "chunks 1 and 3 hold no space");
    // Chunk 1 reads back from L2.
    let reads = e.l2.reads();
    touch(&e, &h, &data, &[1]);
    assert!(e.l2.reads() > reads);
    assert_eq!(read_range(&h, 0, data.len()), data);
    e.tier.update_gauges();
    assert_eq!(value(&m, "tierfs_read_cache_bytes"), 2 * C);
    assert_eq!(value(&m, "tierfs_read_cache_budget_bytes"), 2 * C);
}

#[test]
fn space_pressure_punches_cached_chunks_and_reads_go_back_to_l2() {
    let (e, _m) = cache_env(64 * C, 0, 100 * C);
    let data = evicted_file(&e, INO, ID, 4 * CU, 5);
    let h = e.tier.open_ino(INO, false).expect("open");
    cache_chunks(&e, &h, &data, &[0, 2, 3]);
    touch(&e, &h, &data, &[0, 3]);
    assert_eq!(l1_bits(&e, ID), vec![true, false, true, true]);
    // The first stage leaves the blob to the read cache, which punches its
    // least recently read chunk: one chunk frees enough.
    let free = e.l1.space().unwrap().free;
    assert_eq!(e.tier.evict_to(free + 1, free + 1, 0).unwrap(), 0);
    assert_eq!(l1_bits(&e, ID), vec![true, false, false, true]);
    assert!(e.l1.has(ID));
    assert_eq!(read_range(&h, 0, data.len()), data);
    // Everything: the last chunk takes the blob out of L1 whole.
    e.tier.test_evict_all().unwrap();
    assert!(!e.l1.has(ID), "L1 file deleted");
    assert_eq!(l1_bits(&e, ID), vec![false; 4]);
    assert_eq!(e.tier.cache_bytes(), 0);
    let reads = e.l2.reads();
    assert_eq!(read_range(&h, 0, data.len()), data);
    assert!(e.l2.reads() > reads);
    assert_eq!(lock(&h.state.st).layer, Layer::L2);
    // And it can be cached again.
    cache_chunks(&e, &h, &data, &[1]);
    assert_eq!(l1_bits(&e, ID), vec![false, true, false, false]);
    assert_eq!(read_range(&h, 0, data.len()), data);
}

#[test]
fn cached_chunks_are_never_dirty_and_never_uploaded() {
    let (e, _m) = cache_env(64 * C, 2, 1 << 40);
    let data = evicted_file(&e, INO, ID, 6 * CU, 6);
    let l2_writes = count_l2_writes(&e);
    let h = e.tier.open_ino(INO, false).expect("open");
    cache_chunks(&e, &h, &data, &[0, 1]);
    // And some read ahead.
    let mut off = 0;
    while off < 5 * CU {
        read_range(&h, off as u64, 1 << 20);
        off += 1 << 20;
    }
    e.tier.test_fetch_pass().unwrap();
    let map = e.meta.map(ID);
    assert!(map.l1.count_ones() >= 3, "{:?}", l1_bits(&e, ID));
    assert!(!map.is_dirty());
    assert!(!e.meta.state(ID).dirty);
    e.tier.test_upload_pass().unwrap();
    e.tier.sync_pending(tierfs_metrics::SyncReason::Fsync, true);
    assert_eq!(l2_writes.load(Ordering::SeqCst), 0, "nothing uploaded");
    assert_eq!(e.l2.get(ID).unwrap(), data);
}

/// Counts the data writes to L2.
fn count_l2_writes(e: &Env) -> Arc<AtomicUsize> {
    let n = Arc::new(AtomicUsize::new(0));
    let n2 = Arc::clone(&n);
    *lock(&e.l2.s.on_write) = Some(Box::new(move |_| {
        n2.fetch_add(1, Ordering::SeqCst);
    }));
    n
}

#[test]
fn a_write_into_a_cached_chunk_is_uploaded_and_synced_before_a_punch() {
    let (e, _m) = cache_env(64 * C, 0, 1 << 40);
    let mut data = evicted_file(&e, INO, ID, 3 * CU, 7);
    let h = e.tier.open_ino(INO, false).expect("open");
    cache_chunks(&e, &h, &data, &[0, 1]);
    let w = e.tier.open_ino(INO, true).expect("open writer");
    w.write_at(b"written", C + 10).expect("write");
    data[CU + 10..CU + 17].copy_from_slice(b"written");
    let map = e.meta.map(ID);
    assert!(map.dirty.get(1), "the write makes the chunk dirty");
    assert!(!map.dirty.get(0));
    // A dirty chunk is not the cache's to punch, and nothing of a blob
    // with a writer is.
    assert_eq!(e.tier.punch_cache_for_space(i128::MAX, 0), 0);
    drop(w);
    assert_eq!(e.tier.punch_cache_for_space(i128::MAX, 0), 1);
    assert_eq!(l1_bits(&e, ID), vec![false, true, false]);
    assert_eq!(read_range(&h, 0, data.len()), data);
    // The slots go up in place; the evictor's pass runs the sync point
    // first, and only then the chunk may leave L1.
    e.tier.test_upload_pass().unwrap();
    e.tier.test_evict_all().unwrap();
    assert!(!e.meta.map(ID).is_dirty());
    assert_eq!(e.l2.get(ID).unwrap(), data, "the write is in L2");
    assert!(!e.l1.has(ID));
    assert_eq!(read_range(&h, 0, data.len()), data);
}

#[test]
fn the_undo_of_an_eviction_keeps_the_cached_chunks() {
    let (e, _m) = cache_env(64 * C, 0, 1 << 40);
    let data = evicted_file(&e, INO, ID, 3 * CU, 8);
    let h = e.tier.open_ino(INO, false).expect("open");
    cache_chunks(&e, &h, &data, &[1]);
    // A writer registers in the window of the whole eviction that takes
    // the last cached chunk: the eviction undoes itself.
    set_layers_hook(&e, |tier, id, u, phase| {
        if phase == Phase::After && u.in_l1 == Some(false) {
            tier.register(id, 1, 1);
        }
        Ok(())
    });
    e.tier.test_evict_all().unwrap();
    *lock(&e.tier.layers_hook) = None;
    let _ = e.tier.unregister(ID, 1, 1);
    assert_eq!(l1_bits(&e, ID), vec![false, true, false]);
    assert_eq!(class(&e, ID, 1), Some(Class::Reused));
    let reads = e.l2.reads();
    touch(&e, &h, &data, &[1]);
    assert_eq!(e.l2.reads(), reads, "still served from L1");
    // Without the writer the next pass takes it.
    e.tier.test_evict_all().unwrap();
    assert!(!e.l1.has(ID));
    assert_eq!(read_range(&h, 0, data.len()), data);
}

#[test]
fn pinned_files_are_not_cached_and_whole_fetches_skip_cached_chunks() {
    let (e, _m) = cache_env(64 * C, 0, 1 << 40);
    let data = evicted_file(&e, INO, ID, 3 * CU, 9);
    let h = e.tier.open_ino(INO, false).expect("open");
    cache_chunks(&e, &h, &data, &[2]);
    assert_eq!(l1_bits(&e, ID), vec![false, false, true]);
    // `ensure_l1` (a write, the pin thread) fills only the missing chunks.
    let l2_bytes = e.l2.read_bytes();
    e.tier.ensure_l1(ID).unwrap();
    assert_eq!(e.l2.read_bytes() - l2_bytes, 2 * C);
    assert!(e.meta.state(ID).in_l1);
    assert_eq!(read_range(&h, 0, data.len()), data);
    // A pinned file: never cached, and its chunk is not the cache's.
    e.meta.set_policy(INO, Policy::Pinned);
    assert_eq!(e.tier.punch_cache_for_space(i128::MAX, 0), 0);
    assert!(e.meta.state(ID).in_l1);
    assert_eq!(e.tier.cache_bytes(), 0);
    let other = evicted_file(&e, INO2, ID2, 2 * CU, 10);
    e.meta.set_policy(INO2, Policy::Pinned);
    let p = e.tier.open_ino(INO2, false).expect("open");
    cache_chunks(&e, &p, &other, &[0]);
    // Fetched whole on its first read (the pin rule), never cached.
    assert!(e.meta.state(ID2).in_l1);
    assert!(!lock(&e.tier.read_cache).is_cached(ID2, 0));
}

#[test]
fn a_fill_creates_no_l1_file_without_room() {
    // L1 of 2 chunks with min_free of 1.5 chunks: no room for a chunk.
    let mut c = cache_cfg(64 * C, 0);
    c.min_free = C + C / 2;
    c.target_free = c.min_free;
    let e = env_with(c, true, 2 * C);
    e.l1.s.sparse.store(true, Ordering::SeqCst);
    let data = evicted_file(&e, INO, ID, 2 * CU, 11);
    let h = e.tier.open_ino(INO, false).expect("open");
    cache_chunks(&e, &h, &data, &[0]);
    assert!(!e.l1.has(ID));
    assert_eq!(e.tier.cache_bytes(), 0);
    assert_eq!(read_range(&h, 0, data.len()), data);
}

#[test]
fn a_reader_that_overtakes_its_read_ahead_gets_none_for_a_while() {
    let (e, _m) = cache_env(64 * C, 2, 1 << 40);
    let big = evicted_file(&e, INO, ID, 16 * CU, 12);
    let s = e.tier.open_ino(INO, false).expect("open");
    let mut off = 0usize;
    let read_mib = |off: &mut usize| {
        assert_eq!(
            read_range(&s, *off as u64, 1 << 20),
            big[*off..*off + (1 << 20)]
        );
        *off += 1 << 20;
    };
    // No fill runs while it reads: every chunk read ahead is still pending
    // when the reader gets there. One or two such chunks are no reason to
    // stop.
    while off < 7 * CU {
        read_mib(&mut off);
    }
    let pending = lock(&e.tier.read_cache).pending.len();
    assert!(pending >= 3, "{pending}");
    // The third chunk in a row pauses the read-ahead.
    while off < 8 * CU {
        read_mib(&mut off);
    }
    let jobs = lock(&e.tier.fetch).cache.len();
    while off < 12 * CU {
        read_mib(&mut off);
    }
    assert_eq!(lock(&e.tier.fetch).cache.len(), jobs, "no more read-ahead");
    e.tier.test_fetch_pass().unwrap();
    // After the pause it gets chunks ahead again.
    e.tier
        .clock_skew
        .fetch_add(AHEAD_PAUSE.as_nanos() as u64, Ordering::SeqCst);
    read_mib(&mut off);
    assert!(!lock(&e.tier.fetch).cache.is_empty());
}

/// A reader that is slower than the fills, with the fetch workers
/// running, gets its chunks from L1. It waits for the fill of the chunk it
/// reads next (the copies of the test stores are slow in a debug build).
#[test]
fn a_steady_sequential_reader_gets_prefetch_hits() {
    let (e, m) = cache_env(64 * C, 4, 1 << 40);
    let big = evicted_file(&e, INO, ID, 24 * CU, 22);
    e.tier.start().expect("start");
    let s = e.tier.open_ino(INO, false).expect("open");
    let mut off = 0usize;
    while off < big.len() {
        let chunk = off as u64 / C;
        let until = Instant::now() + Duration::from_secs(10);
        while lock(&e.tier.read_cache).pending.contains(&(ID, chunk)) && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(2));
        }
        let got = read_range(&s, off as u64, 1 << 20);
        assert!(got == big[off..off + (1 << 20)], "at {off}");
        off += 1 << 20;
    }
    e.tier.shutdown();
    // Chunks 0 to 4 come from L2 (the run turns sequential at 16 MiB, and
    // the read-ahead starts one chunk further), the others from L1, but
    // for a fill that found the blob's claim taken by another one.
    let hits = value(&m, "tierfs_prefetch_hit_bytes_total");
    assert!(hits >= 12 * C, "{hits}");
}

#[test]
fn the_second_stage_keeps_the_last_chunk_of_a_sparse_file() {
    let (e, _m) = cache_env(64 * C, 0, 1 << 40);
    let data = evicted_file(&e, INO, ID, 3 * CU, 13);
    e.meta.set_early(INO, true);
    let h = e.tier.open_ino(INO, false).expect("open");
    cache_chunks(&e, &h, &data, &[1]);
    assert_eq!(l1_bits(&e, ID), vec![false, true, false]);
    // Chunk 1 is uploaded and not the last chunk of the blob, but the only
    // one in L1: punched, it would leave a committed file without chunks.
    assert_eq!(e.tier.punch_pass(u64::MAX, 0).expect("punch"), 0);
    assert_eq!(l1_bits(&e, ID), vec![false, true, false]);
    // Another chunk joins the same file; the handle reads both.
    cache_chunks(&e, &h, &data, &[0]);
    assert_eq!(l1_bits(&e, ID), vec![true, true, false]);
    assert!(read_range(&h, 0, data.len()) == data);
    // With two chunks in L1 one of them may go.
    assert_eq!(e.tier.punch_pass(u64::MAX, 0).expect("punch"), 1);
    assert_eq!(e.meta.map(ID).l1.count_ones(), 1);
    assert!(read_range(&h, 0, data.len()) == data);
}

#[test]
fn a_fill_reuses_an_l1_file_without_chunks() {
    let (e, _m) = cache_env(64 * C, 0, 1 << 40);
    let mut data = evicted_file(&e, INO, ID, 3 * CU, 14);
    let h = e.tier.open_ino(INO, false).expect("open");
    cache_chunks(&e, &h, &data, &[1]);
    // A writer writes into the cached chunk; its state keeps the L1 file
    // open for writing after the writer is gone (the reader holds it).
    let w = e.tier.open_ino(INO, true).expect("open writer");
    w.write_at(b"first", C + 7).expect("write");
    data[CU + 7..CU + 12].copy_from_slice(b"first");
    drop(w);
    e.tier.test_upload_pass().unwrap();
    e.tier.sync_pending(tierfs_metrics::SyncReason::Fsync, true);
    assert!(e.l2.get(ID).unwrap() == data);
    // The file loses its only chunk bit (a commit that a crash lost, or a
    // punch): a committed L1 file without any chunk.
    e.tier.change_cell(ID, |m| m.l1.set(1, false)).unwrap();
    assert!(e.l1.has(ID));
    // A fill of another chunk keeps that file instead of putting a new
    // one in its place: the open state still reads and writes it.
    cache_chunks(&e, &h, &data, &[0]);
    assert_eq!(l1_bits(&e, ID), vec![true, false, false]);
    assert!(read_range(&h, 0, data.len()) == data);
    let w = e.tier.open_ino(INO, true).expect("open writer");
    w.write_at(b"second", 11).expect("write");
    data[11..17].copy_from_slice(b"second");
    drop(w);
    e.tier.test_upload_pass().unwrap();
    e.tier.sync_pending(tierfs_metrics::SyncReason::Fsync, true);
    assert!(e.l2.get(ID).unwrap() == data, "the write reached L2");
    let fresh = e.tier.open_ino(INO, false).expect("open");
    assert!(read_range(&fresh, 0, data.len()) == data);
    assert!(read_range(&h, 0, data.len()) == data);
}

#[test]
fn files_pinned_with_upload_early_are_not_cached() {
    let (e, _m) = cache_env(64 * C, 0, 1 << 40);
    let data = evicted_file(&e, INO, ID, 3 * CU, 15);
    e.meta.set_early(INO, true);
    e.meta.set_policy(INO, Policy::Pinned);
    let h = e.tier.open_ino(INO, false).expect("open");
    cache_chunks(&e, &h, &data, &[1]);
    assert!(!e.l1.has(ID));
    assert_eq!(e.tier.cache_bytes(), 0);
    assert!(read_range(&h, 0, data.len()) == data);
}

/// The fills of the read cache that did not run for `reason`.
fn skipped(m: &Metrics, reason: &str) -> u64 {
    value(
        m,
        &format!("tierfs_read_cache_skipped_fills_total{{reason=\"{reason}\",rule=\"default\"}}"),
    )
}

#[test]
fn a_fill_never_waits_for_a_busy_claim() {
    let (e, m) = cache_env(64 * C, 0, 1 << 40);
    let data = evicted_file(&e, INO, ID, 3 * CU, 16);
    let h = e.tier.open_ino(INO, false).expect("open");
    let claim = e.tier.try_claim(ID).expect("claim");
    // The fill finds the claim taken and drops its job at once.
    cache_chunks(&e, &h, &data, &[1]);
    assert!(!e.l1.has(ID));
    assert!(lock(&e.tier.read_cache).pending.is_empty());
    assert_eq!(skipped(&m, "busy"), 1);
    drop(claim);
    // The admission stays: the next read queues the chunk again.
    touch(&e, &h, &data, &[1]);
    assert_eq!(l1_bits(&e, ID), vec![false, true, false]);
    assert_eq!(value(&m, "tierfs_read_cache_admitted_chunks_total"), 1);
}

#[test]
fn a_fill_leaves_the_room_that_writes_wait_for() {
    let (e, m) = cache_env(64 * C, 0, 100 * C);
    let data = evicted_file(&e, INO, ID, 3 * CU, 17);
    let h = e.tier.open_ino(INO, false).expect("open");
    e.tier.space_needed.store(100 * C, Ordering::SeqCst);
    cache_chunks(&e, &h, &data, &[1]);
    assert!(!e.l1.has(ID));
    assert_eq!(skipped(&m, "no_room"), 1);
    e.tier.space_needed.store(0, Ordering::SeqCst);
    touch(&e, &h, &data, &[1]);
    assert_eq!(l1_bits(&e, ID), vec![false, true, false]);
}

#[test]
fn a_fill_dropped_from_a_full_queue_is_admitted_again() {
    let (e, m) = cache_env(64 * C, 0, 1 << 40);
    let data = evicted_file(&e, INO, ID, 3 * CU, 28);
    let h = e.tier.open_ino(INO, false).expect("open");
    let filler = || CacheJob {
        id: BlobId(0x77),
        chunks: vec![],
        class: Class::Ahead,
        run: 1,
        rule: RuleLabel::DEFAULT,
    };
    {
        let mut q = lock(&e.tier.fetch);
        for _ in 0..crate::readcache::MAX_JOBS {
            q.cache.push_back(filler());
        }
    }
    let first = |c| {
        let off = c * C + C / 2;
        read_range(&h, off, 4096);
    };
    first(1);
    later(&e);
    first(1);
    later(&e);
    assert_eq!(skipped(&m, "queue_full"), 1);
    assert!(lock(&e.tier.read_cache).pending.is_empty());
    lock(&e.tier.fetch).cache.clear();
    touch(&e, &h, &data, &[1]);
    assert_eq!(l1_bits(&e, ID), vec![false, true, false]);
}

#[test]
fn handles_move_to_the_l1_file_once_its_first_chunk_is_in() {
    let (e, _m) = cache_env(64 * C, 0, 1 << 40);
    let data = evicted_file(&e, INO, ID, 3 * CU, 29);
    let h = e.tier.open_ino(INO, false).expect("open");
    let gen = e.tier.fetch_gen.load(Ordering::SeqCst);
    // A fill of chunks 0 and 1 into a new L1 file, held in its reads of
    // L2 until chunk 0 is in L1.
    let (mut started, mut resume) = e.l2.arm_gate(ID);
    let tier = Arc::clone(&e.tier);
    let fill = std::thread::spawn(move || {
        tier.run_cache_job(CacheJob {
            id: ID,
            chunks: vec![0, 1],
            class: Class::Reused,
            run: 1,
            rule: RuleLabel::DEFAULT,
        });
    });
    started
        .recv_timeout(Duration::from_secs(30))
        .expect("fill reads L2");
    while !e.meta.map(ID).l1.get(0) {
        assert_eq!(e.tier.fetch_gen.load(Ordering::SeqCst), gen);
        let (s, r) = e.l2.arm_gate(ID);
        resume.send(()).unwrap();
        s.recv_timeout(Duration::from_secs(30))
            .expect("fill reads L2");
        (started, resume) = (s, r);
    }
    // Chunk 0 is in, chunk 1 is being copied.
    assert!(!e.meta.map(ID).l1.get(1));
    assert!(e.tier.fetch_gen.load(Ordering::SeqCst) > gen);
    drop(started);
    resume.send(()).unwrap();
    fill.join().unwrap();
    assert_eq!(l1_bits(&e, ID), vec![true, true, false]);
    assert!(read_range(&h, 0, data.len()) == data);
}

#[test]
fn a_fill_counts_only_the_chunks_it_copied() {
    let (e, _m) = cache_env(64 * C, 0, 1 << 40);
    let mut data = evicted_file(&e, INO, ID, 4 * CU, 18);
    let h = e.tier.open_ino(INO, false).expect("open");
    cache_chunks(&e, &h, &data, &[3]);
    // A fill of chunks 0 and 1 stops in its read of chunk 0 from L2.
    let (started, resume) = e.l2.arm_gate(ID);
    let tier = Arc::clone(&e.tier);
    let fill = std::thread::spawn(move || {
        tier.run_cache_job(CacheJob {
            id: ID,
            chunks: vec![0, 1],
            class: Class::Reused,
            run: 1,
            rule: RuleLabel::DEFAULT,
        });
    });
    started.recv().unwrap();
    // Meanwhile a write brings chunk 1 into L1 itself and dirties it.
    let w = e.tier.open_ino(INO, true).expect("open writer");
    w.write_at(b"meanwhile", C + 5).expect("write");
    data[CU + 5..CU + 14].copy_from_slice(b"meanwhile");
    resume.send(()).unwrap();
    fill.join().unwrap();
    drop(w);
    assert_eq!(l1_bits(&e, ID), vec![true, true, false, true]);
    assert_eq!(class(&e, ID, 0), Some(Class::Reused));
    assert_eq!(class(&e, ID, 1), None, "written, not cached");
    assert_eq!(e.tier.cache_bytes(), 2 * C);
    assert!(read_range(&h, 0, data.len()) == data);
}

#[test]
fn the_evictor_deletes_l1_files_without_chunks_at_start() {
    let (e, _m) = cache_env(64 * C, 0, 1 << 40);
    // A sparse file of the read cache whose bits a crash lost.
    let data = evicted_file(&e, INO, ID, 3 * CU, 19);
    e.l1.put(ID, &data);
    // A blob in L1 with no bytes: no chunk, and still in L1.
    e.meta.add_blob(ID2, 0, true, true, false, 0);
    e.meta.add_inode(INO2, ID2, Policy::Tiered);
    e.l1.put(ID2, &[]);
    // A blob with chunks in L1.
    let other = BlobId(0x5e);
    e.meta.add_blob(other, C, true, true, false, 0);
    e.meta.add_inode(5, other, Policy::Tiered);
    e.l1.put(other, &pattern(CU, 20));
    e.tier.test_sweep_empty_l1();
    assert!(!e.l1.has(ID), "deleted");
    assert!(e.l1.has(ID2));
    assert!(e.l1.has(other));
    let h = e.tier.open_ino(INO, false).expect("open");
    assert!(read_range(&h, 0, data.len()) == data);
}

#[test]
fn only_reads_of_handles_open_l2_for_scattered_reads() {
    let (e, _m) = cache_env(64 * C, 0, 1 << 40);
    let data = evicted_file(&e, INO, ID, 3 * CU, 21);
    let h = e.tier.open_ino(INO, false).expect("open");
    touch(&e, &h, &data, &[1]);
    assert!(e.l2.s.random_opens.load(Ordering::SeqCst) >= 1);
    let random = e.l2.s.random_opens.load(Ordering::SeqCst);
    let plain = e.l2.s.plain_opens.load(Ordering::SeqCst);
    // The fill copies with a plain open: the store keeps its readahead.
    later(&e);
    touch(&e, &h, &data, &[1]);
    assert_eq!(l1_bits(&e, ID), vec![false, true, false]);
    assert!(e.l2.s.plain_opens.load(Ordering::SeqCst) > plain);
    assert_eq!(e.l2.s.random_opens.load(Ordering::SeqCst), random);
    // So does a whole fetch.
    let plain = e.l2.s.plain_opens.load(Ordering::SeqCst);
    e.tier.ensure_l1(ID).unwrap();
    assert!(e.l2.s.plain_opens.load(Ordering::SeqCst) > plain);
    assert_eq!(e.l2.s.random_opens.load(Ordering::SeqCst), random);
}

/// Sets the last access of blob `id`.
fn set_access(e: &Env, id: BlobId, at: SystemTime) {
    lock(&e.meta.s)
        .blobs
        .get_mut(&id)
        .expect("blob")
        .last_access = at;
}

/// A blob whole in L1 and in L2, clean, used by inode `ino`.
fn whole_file(e: &Env, ino: Ino, id: BlobId, len: usize, seed: u8) {
    let data = pattern(len, seed);
    e.l1.put(id, &data);
    e.l2.put(id, &data);
    e.meta.add_blob(id, len as u64, true, true, false, 0);
    e.meta.add_inode(ino, id, Policy::Tiered);
}

#[test]
fn the_first_stage_pages_to_the_end_of_the_candidates() {
    let (e, _m) = cache_env(64 * C, 0, 1 << 40);
    e.tier.evict_batch.store(1, Ordering::SeqCst);
    // More blobs left to the read cache than 64 batches, all older than a
    // whole blob.
    let n = 70u64;
    for i in 0..n {
        let id = BlobId(0x1000 + u128::from(i));
        let ino = 0x1000 + i;
        let data = evicted_file(&e, ino, id, 4096, 30);
        let h = e.tier.open_ino(ino, false).expect("open");
        for _ in 0..2 {
            assert!(read_range(&h, 0, 4096) == data);
            e.tier.test_fetch_pass().expect("fetch pass");
            later(&e);
        }
        assert!(e.tier.cache_only(id), "blob {i} cached");
        set_access(&e, id, t(i));
    }
    let w = BlobId(0x60);
    whole_file(&e, 6, w, CU, 31);
    set_access(&e, w, t(n + 1));
    let free = e.l1.space().unwrap().free;
    assert_eq!(e.tier.evict_to(free + 1, free + 1, 0).unwrap(), 1);
    assert!(!e.l1.has(w), "the whole blob went");
    assert_eq!(e.tier.cache_bytes(), n * 4096, "the cached chunks stay");
}

#[test]
fn the_first_stage_pages_past_blobs_left_to_the_read_cache() {
    let (e, _m) = cache_env(64 * C, 0, 1 << 40);
    e.tier.evict_batch.store(2, Ordering::SeqCst);
    let a = evicted_file(&e, INO, ID, 2 * CU, 23);
    let b = evicted_file(&e, INO2, ID2, 2 * CU, 24);
    let ha = e.tier.open_ino(INO, false).expect("open");
    let hb = e.tier.open_ino(INO2, false).expect("open");
    cache_chunks(&e, &ha, &a, &[0]);
    cache_chunks(&e, &hb, &b, &[0]);
    // The two blobs of the cache are the oldest candidates, a whole blob
    // comes after them.
    let w = BlobId(0x60);
    whole_file(&e, 6, w, CU, 25);
    set_access(&e, ID, t(0));
    set_access(&e, ID2, t(1));
    set_access(&e, w, t(2));
    let free = e.l1.space().unwrap().free;
    assert_eq!(e.tier.evict_to(free + 1, free + 1, 0).unwrap(), 1);
    assert!(!e.l1.has(w), "the whole blob went");
    assert_eq!(e.tier.cache_bytes(), 2 * C, "the cached chunks stay");
}

#[test]
fn cached_chunks_read_before_a_blobs_last_access_go_first() {
    let (e, _m) = cache_env(64 * C, 0, 1 << 40);
    let a = evicted_file(&e, INO, ID, 2 * CU, 26);
    let h = e.tier.open_ino(INO, false).expect("open");
    cache_chunks(&e, &h, &a, &[0, 1]);
    set_access(&e, ID, t(0));
    let w = BlobId(0x60);
    whole_file(&e, 6, w, CU, 27);
    // A whole blob that was read after the cached chunks: they go first,
    // and one of them frees enough.
    set_access(&e, w, SystemTime::now() + Duration::from_secs(3600));
    let free = e.l1.space().unwrap().free;
    assert_eq!(e.tier.evict_to(free + 1, free + 1, 0).unwrap(), 0);
    assert!(e.l1.has(w));
    assert_eq!(e.tier.cache_bytes(), C);
    // A whole blob not read since: it goes before the cached chunk.
    set_access(&e, w, t(5));
    let free = e.l1.space().unwrap().free;
    assert_eq!(e.tier.evict_to(free + 1, free + 1, 0).unwrap(), 1);
    assert!(!e.l1.has(w));
    assert_eq!(e.tier.cache_bytes(), C);
}

#[test]
fn the_budget_of_chunks_read_ahead_is_small_but_holds_a_window() {
    let budgets = |max: u64, prefetch: u32| {
        let (e, _m) = cache_env(max, prefetch, 1 << 50);
        e.tier.cache_budgets().expect("budgets")
    };
    let mib = 1u64 << 20;
    // A sixteenth.
    assert_eq!(budgets(1 << 30, 4), ((1 << 30) - 64 * mib, 64 * mib));
    // At most 256 MiB.
    assert_eq!(budgets(64 << 30, 4).1, 256 * mib);
    // At least one window of read-ahead (five chunks), if that is at most
    // a quarter of the cache.
    assert_eq!(budgets(160 * mib, 4).1, 5 * C);
    assert_eq!(budgets(16 * mib, 4).1, 4 * mib);
    assert_eq!(budgets(1 << 30, 0), (1 << 30, 0));
}
