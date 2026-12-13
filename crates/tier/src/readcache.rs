//! The read cache: chunks of blobs that reads take from L2 and that L1
//! keeps afterwards. See the crate docs ("Read cache") for the model.
//!
//! The policy is a simple form of 2Q. A read of a chunk that is not in L1
//! is served from L2 as before and only noted in a bounded probation map
//! (`PROBATION_CAPACITY` chunks, least recently noted dropped first). A
//! second read of the chunk admits it: a fetch worker copies the chunk
//! into the blob's L1 file. The second read must be a different access:
//! another run of reads (`Access::run`, one per handle and stretch of
//! contiguous reads), at least `CORRELATED` after the first, and within
//! the window of the config. Reads of a sequential run (`SEQ_TRIGGER`
//! contiguous bytes) never admit, so one pass over a file (a stream, a
//! check of the whole file) admits nothing; instead a few chunks ahead of
//! it are read into L1 (`Class::Ahead`), into a budget of their own, until
//! the run overtakes the read-ahead (`SeqTrack::outran`).
//!
//! Cached chunks are clean and in L2. Each class has a budget and an LRU
//! order over its chunks (by the last read that hit them). Chunks beyond
//! the budget, and under space pressure every cached chunk, oldest first,
//! are punched out of L1 again. The order lives in memory only: after a
//! restart the cached chunks are plain chunks of partly cached blobs, which
//! the first eviction stage evicts whole.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::Hash;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use log::{debug, info, warn};
use tierfs_core::{BlobId, Error, Result};
use tierfs_metrics::RuleLabel;

use crate::chunked::{ChunkCell, ChunkState};
use crate::{lock, CacheMax, Tier};

/// Most chunks the probation map remembers. An entry costs about 100
/// bytes.
pub(crate) const PROBATION_CAPACITY: usize = 65_536;
/// Reads of a chunk within this time after its first read count as the
/// same access (correlated references, as 2Q calls them): a reader that
/// takes a chunk in several small reads in no order admits nothing.
pub(crate) const CORRELATED: Duration = Duration::from_secs(1);
/// A run of contiguous reads of a handle is sequential once it read this
/// many bytes: four chunks of the default geometry.
pub(crate) const SEQ_TRIGGER: u64 = 16 << 20;
/// Reads that start this close to the end of the previous one continue
/// its run. The kernel sends the reads of its readahead in parallel, so
/// they arrive a little out of order.
pub(crate) const SEQ_SLACK: u64 = 1 << 20;
/// Most fill jobs that wait for a fetch worker. Beyond it new jobs are
/// dropped: the chunks are read from L2 until a later read queues them
/// again.
pub(crate) const MAX_JOBS: usize = 256;

/// A chunk of a blob.
pub(crate) type Key = (BlobId, u64);

/// A map with an order of last use, oldest first.
pub(crate) struct Lru<K, V> {
    map: HashMap<K, (u64, V)>,
    order: BTreeMap<u64, K>,
    tick: u64,
}

impl<K: Copy + Eq + Hash, V> Lru<K, V> {
    pub(crate) fn new() -> Self {
        Lru {
            map: HashMap::new(),
            order: BTreeMap::new(),
            tick: 0,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.map.len()
    }

    pub(crate) fn get(&self, k: &K) -> Option<&V> {
        self.map.get(k).map(|(_, v)| v)
    }

    /// Inserts `v` as the most recently used entry.
    pub(crate) fn insert(&mut self, k: K, v: V) -> Option<V> {
        self.tick += 1;
        let old = self.map.insert(k, (self.tick, v));
        if let Some((t, _)) = &old {
            self.order.remove(t);
        }
        self.order.insert(self.tick, k);
        old.map(|(_, v)| v)
    }

    /// Makes `k` the most recently used entry.
    pub(crate) fn touch(&mut self, k: &K) {
        if let Some((t, _)) = self.map.get_mut(k) {
            self.order.remove(t);
            self.tick += 1;
            *t = self.tick;
            self.order.insert(self.tick, *k);
        }
    }

    pub(crate) fn remove(&mut self, k: &K) -> Option<V> {
        let (t, v) = self.map.remove(k)?;
        self.order.remove(&t);
        Some(v)
    }

    pub(crate) fn pop_oldest(&mut self) -> Option<(K, V)> {
        let (_, k) = self.order.pop_first()?;
        self.map.remove(&k).map(|(_, v)| (k, v))
    }

    /// The keys, least recently used first.
    pub(crate) fn oldest(&self) -> impl Iterator<Item = &K> {
        self.order.values()
    }
}

/// How a chunk came into the cache.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Class {
    /// A second read admitted it.
    Reused,
    /// Read ahead of a sequential reader.
    Ahead,
}

impl Class {
    fn index(self) -> usize {
        match self {
            Class::Reused => 0,
            Class::Ahead => 1,
        }
    }
}

/// A cached chunk.
struct Entry {
    /// The run of reads that brought it in.
    run: u64,
    bytes: u64,
}

/// The first read of a chunk not in L1.
struct Probe {
    at: Instant,
    run: u64,
}

/// What a read is, as its handle sees it (`SeqTrack`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Access {
    /// The run of contiguous reads it belongs to, unique in the engine.
    pub(crate) run: u64,
    /// The run is sequential (`SEQ_TRIGGER`).
    pub(crate) sequential: bool,
    /// The run gets chunks read ahead: it is sequential, and it never
    /// overtook the read-ahead (`SeqTrack::outran`).
    pub(crate) ahead: bool,
}

/// The runs of reads of one handle.
#[derive(Default)]
pub(crate) struct SeqTrack {
    run: u64,
    /// Where the run continues.
    next: u64,
    /// Bytes the run read.
    bytes: u64,
    /// The last read of the run.
    at: Option<Instant>,
    /// The run read a chunk from L2 while that chunk was being read
    /// ahead for it: the reader is as fast as the copies into L1, and
    /// read-ahead would only read its chunks twice from L2.
    outran: bool,
}

impl SeqTrack {
    /// Notes a read of `n` bytes at `off` at time `now`. It continues the
    /// run if it starts within `SEQ_SLACK` of the run's end and either
    /// reads past that end or comes within `CORRELATED` of the run's last
    /// read (the kernel's parallel readahead arrives out of order). A read
    /// of bytes the run read before, later than that, is another access
    /// and starts a new run, with the id `new_run` returns.
    pub(crate) fn note(
        &mut self,
        off: u64,
        n: u64,
        now: Instant,
        new_run: impl FnOnce() -> u64,
    ) -> Access {
        let end = off.saturating_add(n);
        let near = self.run != 0
            && off.saturating_add(SEQ_SLACK) >= self.next
            && off <= self.next.saturating_add(SEQ_SLACK);
        let recent = self
            .at
            .is_some_and(|t| now.saturating_duration_since(t) < CORRELATED);
        if near && (end > self.next || recent) {
            self.bytes = self.bytes.saturating_add(n);
            self.next = self.next.max(end);
        } else {
            self.run = new_run();
            self.next = end;
            self.bytes = n;
            self.outran = false;
        }
        self.at = Some(now);
        let sequential = self.bytes >= SEQ_TRIGGER;
        Access {
            run: self.run,
            sequential,
            ahead: sequential && !self.outran,
        }
    }

    /// The run `run` overtook its read-ahead: no more read-ahead for it.
    pub(crate) fn outran(&mut self, run: u64) {
        if self.run == run {
            self.outran = true;
        }
    }
}

/// A chunk a read took bytes from.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Touch {
    pub(crate) chunk: u64,
    /// Bytes of the read in the chunk.
    pub(crate) bytes: u64,
    /// L1 has the chunk (its `l1` bit, or dirty).
    pub(crate) in_l1: bool,
}

/// Chunks of one blob for a fetch worker to bring into L1.
#[derive(Debug)]
pub(crate) struct CacheJob {
    pub(crate) id: BlobId,
    pub(crate) chunks: Vec<u64>,
    pub(crate) class: Class,
    pub(crate) run: u64,
    pub(crate) rule: RuleLabel,
}

/// What `ReadCache::note` found.
#[derive(Default)]
pub(crate) struct Noted {
    /// Bytes from cached chunks, and those of them from chunks read ahead.
    pub(crate) hit: u64,
    pub(crate) ahead: u64,
    /// Bytes from chunks not in L1.
    pub(crate) miss: u64,
    pub(crate) jobs: Vec<CacheJob>,
    /// A sequential read took a chunk from L2 that a fill was about to
    /// bring into L1 (see `SeqTrack::outran`).
    pub(crate) outran: bool,
}

/// The cached chunks of one blob.
struct BlobEntry {
    chunks: BTreeSet<u64>,
    rule: RuleLabel,
}

/// The state of the read cache. A leaf lock of the engine.
pub(crate) struct ReadCache {
    window: Duration,
    probation: Lru<Key, Probe>,
    /// The cached chunks by class (`Class::index`).
    lists: [Lru<Key, Entry>; 2],
    bytes: [u64; 2],
    blobs: HashMap<BlobId, BlobEntry>,
    /// Chunks queued for a fill or being filled.
    pub(crate) pending: HashSet<Key>,
}

impl ReadCache {
    pub(crate) fn new(window: Duration) -> Self {
        ReadCache {
            window,
            probation: Lru::new(),
            lists: [Lru::new(), Lru::new()],
            bytes: [0, 0],
            blobs: HashMap::new(),
            pending: HashSet::new(),
        }
    }

    /// Notes a read of blob `id` at `now` that touched `touches`, with the
    /// chunks after it that are not in L1 (`ahead`, for a sequential read).
    /// Counts hits and misses, moves the hit chunks to the end of their
    /// LRU order, and returns the fills to queue: chunks that this read
    /// reads a second time, and for a sequential read the chunks of
    /// `ahead` that are not queued yet. The returned chunks are pending
    /// until `done`.
    pub(crate) fn note(
        &mut self,
        id: BlobId,
        now: Instant,
        access: Access,
        touches: &[Touch],
        ahead: &[u64],
        rule: RuleLabel,
    ) -> Noted {
        let mut out = Noted::default();
        let mut admit = Vec::new();
        for t in touches {
            let k = (id, t.chunk);
            if t.in_l1 {
                if self.lists[0].get(&k).is_some() {
                    out.hit += t.bytes;
                    self.lists[0].touch(&k);
                    continue;
                }
                let promote = match self.lists[1].get(&k) {
                    // Read again by another access than the stream that
                    // brought it in: it is reused, not only read ahead.
                    Some(e) => {
                        out.hit += t.bytes;
                        out.ahead += t.bytes;
                        e.run != access.run && !access.sequential
                    }
                    None => continue,
                };
                if promote {
                    if let Some(e) = self.lists[1].remove(&k) {
                        self.bytes[1] -= e.bytes;
                        self.bytes[0] += e.bytes;
                        self.lists[0].insert(k, e);
                    }
                } else {
                    self.lists[1].touch(&k);
                }
                continue;
            }
            out.miss += t.bytes;
            if self.pending.contains(&k) {
                out.outran |= access.sequential;
                continue;
            }
            if access.sequential {
                continue;
            }
            match self.probation.get(&k) {
                Some(p) if now.saturating_duration_since(p.at) > self.window => {
                    self.probation.insert(
                        k,
                        Probe {
                            at: now,
                            run: access.run,
                        },
                    );
                }
                Some(p)
                    if p.run != access.run && now.saturating_duration_since(p.at) >= CORRELATED =>
                {
                    self.probation.remove(&k);
                    self.pending.insert(k);
                    admit.push(t.chunk);
                }
                Some(_) => {}
                None => {
                    self.probation.insert(
                        k,
                        Probe {
                            at: now,
                            run: access.run,
                        },
                    );
                    while self.probation.len() > PROBATION_CAPACITY {
                        self.probation.pop_oldest();
                    }
                }
            }
        }
        if !admit.is_empty() {
            out.jobs.push(CacheJob {
                id,
                chunks: admit,
                class: Class::Reused,
                run: access.run,
                rule,
            });
        }
        if access.ahead && !out.outran {
            let next: Vec<u64> = ahead
                .iter()
                .copied()
                .filter(|&c| !self.pending.contains(&(id, c)) && !self.is_cached(id, c))
                .collect();
            if !next.is_empty() {
                for &c in &next {
                    self.pending.insert((id, c));
                }
                out.jobs.push(CacheJob {
                    id,
                    chunks: next,
                    class: Class::Ahead,
                    run: access.run,
                    rule,
                });
            }
        }
        out
    }

    /// A fill brought chunk `chunk` of blob `id` (`bytes` long) into L1.
    pub(crate) fn added(&mut self, job: &CacheJob, chunk: u64, bytes: u64) {
        let k = (job.id, chunk);
        self.forget(job.id, chunk);
        let c = job.class.index();
        self.lists[c].insert(
            k,
            Entry {
                run: job.run,
                bytes,
            },
        );
        self.bytes[c] += bytes;
        let b = self.blobs.entry(job.id).or_insert_with(|| BlobEntry {
            chunks: BTreeSet::new(),
            rule: job.rule,
        });
        b.chunks.insert(chunk);
        b.rule = job.rule;
    }

    /// The fill of `chunks` of blob `id` ended (or was dropped).
    pub(crate) fn done(&mut self, id: BlobId, chunks: &[u64]) {
        for &c in chunks {
            self.pending.remove(&(id, c));
        }
    }

    /// Chunk `chunk` of blob `id` is no longer cached.
    pub(crate) fn forget(&mut self, id: BlobId, chunk: u64) {
        let k = (id, chunk);
        for c in 0..2 {
            if let Some(e) = self.lists[c].remove(&k) {
                self.bytes[c] -= e.bytes;
            }
        }
        if let Some(b) = self.blobs.get_mut(&id) {
            b.chunks.remove(&chunk);
            if b.chunks.is_empty() {
                self.blobs.remove(&id);
            }
        }
    }

    /// No chunk of blob `id` is cached any more.
    pub(crate) fn forget_blob(&mut self, id: BlobId) {
        let Some(b) = self.blobs.remove(&id) else {
            return;
        };
        for chunk in b.chunks {
            for c in 0..2 {
                if let Some(e) = self.lists[c].remove(&(id, chunk)) {
                    self.bytes[c] -= e.bytes;
                }
            }
        }
    }

    /// The least recently used chunk of `class` that is not in `skip`.
    pub(crate) fn victim(&self, class: Class, skip: &HashSet<Key>) -> Option<Key> {
        self.lists[class.index()]
            .oldest()
            .find(|k| !skip.contains(k))
            .copied()
    }

    pub(crate) fn bytes(&self, class: Class) -> u64 {
        self.bytes[class.index()]
    }

    pub(crate) fn total(&self) -> u64 {
        self.bytes[0] + self.bytes[1]
    }

    /// The number of cached chunks of blob `id`.
    pub(crate) fn chunks_of(&self, id: BlobId) -> usize {
        self.blobs.get(&id).map_or(0, |b| b.chunks.len())
    }

    /// The rule label of the cached chunks of `id`.
    pub(crate) fn rule_of(&self, id: BlobId) -> Option<RuleLabel> {
        self.blobs.get(&id).map(|b| b.rule)
    }

    pub(crate) fn is_cached(&self, id: BlobId, chunk: u64) -> bool {
        let k = (id, chunk);
        self.lists.iter().any(|l| l.get(&k).is_some())
    }

    #[cfg(test)]
    pub(crate) fn class_of(&self, id: BlobId, chunk: u64) -> Option<Class> {
        let k = (id, chunk);
        if self.lists[0].get(&k).is_some() {
            Some(Class::Reused)
        } else if self.lists[1].get(&k).is_some() {
            Some(Class::Ahead)
        } else {
            None
        }
    }
}

/// What `Tier::punch_cached` did with a chunk.
#[derive(Debug, PartialEq, Eq)]
enum Cut {
    /// The chunk left L1 (punched, or its blob evicted whole).
    Punched,
    /// The chunk is no cached chunk any more (gone from L1, dirty, or its
    /// blob pinned now): the entry went.
    Gone,
    /// Not now (a writer, a busy claim, reads in progress): try later.
    Busy,
}

/// How far `Tier::punch_cache` punches.
#[derive(Clone, Copy)]
enum Goal {
    /// Until each class fits its budget.
    Budget { reused: u64, ahead: u64 },
    /// Until the effective free space minus `extra` reaches `target`.
    Space { target: i128, extra: u64 },
}

impl Tier {
    /// Reads keep chunks in L1: a budget above 0, an L2, and an L1 that can
    /// punch holes (cached chunks leave L1 one by one).
    pub(crate) fn cache_on(&self) -> bool {
        let sized = match self.cfg.read_cache.max {
            CacheMax::Bytes(n) => n > 0,
            CacheMax::Fraction(f) => f > 0.0,
        };
        sized && self.l2.is_some() && !self.punch_unsupported.load(Ordering::SeqCst)
    }

    /// The budgets of the two classes: a quarter of `read_cache.max` for
    /// the chunks read ahead (none without read-ahead), the rest for the
    /// chunks a second read admitted. `None` if the size of L1 is unknown
    /// (a budget that is a fraction of it).
    pub(crate) fn cache_budgets(&self) -> Option<(u64, u64)> {
        let total = match self.cfg.read_cache.max {
            CacheMax::Bytes(n) => n,
            CacheMax::Fraction(f) => match self.l1.space() {
                Ok(s) => (s.total as f64 * f.clamp(0.0, 1.0)) as u64,
                Err(e) => {
                    warn!("tier: size of L1 for the read cache: {e}");
                    return None;
                }
            },
        };
        let ahead = if self.cfg.read_cache.prefetch_chunks > 0 {
            total / 4
        } else {
            0
        };
        Some((total - ahead, ahead))
    }

    /// A new id for a run of reads (`SeqTrack`).
    pub(crate) fn next_run(&self) -> u64 {
        self.runs.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// A read of `n` bytes at `off` of blob `id`, with the blob's cell,
    /// went through: counts hits and misses and queues the fills it
    /// earned (`ReadCache::note`). `hint` is the rule label of the read if
    /// the caller knows it. Does nothing for a blob that is whole in L1
    /// and has no cached chunk. True if the read overtook the read-ahead
    /// of its run (`SeqTrack::outran`).
    pub(crate) fn cache_note(
        &self,
        id: BlobId,
        cell: &ChunkCell,
        off: u64,
        n: u64,
        access: Access,
        hint: Option<RuleLabel>,
    ) -> bool {
        if n == 0 || (cell.holes.load(Ordering::SeqCst) == 0 && !cell.cached.load(Ordering::SeqCst))
        {
            return false;
        }
        let prefetch = u64::from(self.cfg.read_cache.prefetch_chunks);
        let (touches, ahead) = {
            let st = cell.lock();
            let map = &st.map;
            let end = off.saturating_add(n).min(map.size);
            if off >= end {
                return false;
            }
            let g = map.geometry;
            let count = map.count();
            let last = g.index(end - 1).min(count.saturating_sub(1));
            let mut touches = Vec::new();
            for i in g.index(off)..=last {
                let (a, b) = map.chunk_range(i);
                touches.push(Touch {
                    chunk: i,
                    bytes: b.min(end).saturating_sub(a.max(off)),
                    in_l1: map.l1.get(i) || map.dirty.get(i),
                });
            }
            let mut ahead = Vec::new();
            if access.ahead {
                for i in last + 1..(last + 1 + prefetch).min(count) {
                    if !map.l1.get(i) && !map.dirty.get(i) && map.l2.get(i) {
                        ahead.push(i);
                    }
                }
            }
            (touches, ahead)
        };
        let hint = hint
            .or_else(|| self.metrics.as_ref().and_then(|m| m.tracked_rule(id)))
            .or_else(|| lock(&self.episodes).rule_of(id));
        let now = self.episode_now();
        let (noted, rule) = {
            let mut rc = lock(&self.read_cache);
            let rule = hint
                .or_else(|| rc.rule_of(id))
                .unwrap_or(RuleLabel::UNTRACKED);
            (rc.note(id, now, access, &touches, &ahead, rule), rule)
        };
        if let Some(m) = &self.metrics {
            m.read_cache_read(rule, noted.hit, noted.miss, noted.ahead);
        }
        self.queue_cache_jobs(noted.jobs);
        noted.outran
    }

    /// Queues fills for the fetch workers. Drops the jobs beyond
    /// `MAX_JOBS` (their chunks stop being pending).
    fn queue_cache_jobs(&self, jobs: Vec<CacheJob>) {
        if jobs.is_empty() {
            return;
        }
        let mut dropped = Vec::new();
        {
            let mut q = lock(&self.fetch);
            for j in jobs {
                if q.cache.len() >= MAX_JOBS {
                    dropped.push(j);
                } else {
                    q.cache.push_back(j);
                    self.fetch_cv.notify_one();
                }
            }
        }
        if !dropped.is_empty() {
            debug!(
                "tier: {} read cache fills dropped, the queue is full",
                dropped.len()
            );
            let mut rc = lock(&self.read_cache);
            for j in dropped {
                rc.done(j.id, &j.chunks);
            }
        }
    }

    /// Runs a fill of the read cache (a fetch worker), then punches what
    /// went over the budget.
    pub(crate) fn run_cache_job(&self, job: CacheJob) {
        let r = self.cache_fill(&job);
        lock(&self.read_cache).done(job.id, &job.chunks);
        match r {
            Ok(0) => {}
            Ok(_) => {
                self.trim_read_cache();
            }
            Err(Error::NotFound) => debug!("tier: blob {} gone before its cache fill", job.id),
            Err(e) => warn!("tier: read cache fill of blob {} failed: {e}", job.id),
        }
    }

    /// Copies the chunks of `job` that are clean, in L2 and not in L1 from
    /// L2 into the blob's L1 file and marks them in L1 (`fill_chunks`,
    /// which reads L2 slot by slot as the bits say). A blob without any
    /// chunk in L1 gets a sparse L1 file, or keeps the one it has: an L1
    /// file that handles may still have open is never replaced. The chunks
    /// stay clean: L2 has the same bytes. Returns the number of chunks it
    /// brought in.
    ///
    /// Never evicts and never waits: it skips the fill if L1 would drop
    /// below `min_free` with the writes that wait for space counted as
    /// used (checked under `reserving`, with the bytes counted as in
    /// flight until the copy ends, like a fill), if any job holds the
    /// blob's claim (`try_claim`), if a writer is registered, or if a
    /// pinned inode uses the blob (the pin thread brings those into L1
    /// whole, or leaves their punched chunks out). Under the claim, once
    /// the blob passed those checks, readers of the blob do not wait for
    /// it (`BusyEntry::reads_ok`): the blob is clean, so L2 is current.
    fn cache_fill(&self, job: &CacheJob) -> Result<usize> {
        let id = job.id;
        if !self.cache_on() || self.stopping() || self.open_count(id).writers > 0 {
            return Ok(0);
        }
        let cell = self.chunk_cell(id)?;
        let pick = |st: &ChunkState| -> Vec<u64> {
            job.chunks
                .iter()
                .copied()
                .filter(|&i| {
                    i < st.map.count()
                        && !st.map.l1.get(i)
                        && !st.map.dirty.get(i)
                        && st.map.l2.get(i)
                })
                .collect()
        };
        let bytes: u64 = {
            let st = cell.lock();
            pick(&st)
                .iter()
                .map(|&i| {
                    let (a, b) = st.map.chunk_range(i);
                    b - a
                })
                .sum()
        };
        if bytes == 0 {
            return Ok(0);
        }
        let _inflight = {
            let _serial = self.lock_reserving();
            // Writes that wait for space count as used: the cache never
            // takes the room they wait for.
            let waiting = self.space_needed.load(Ordering::SeqCst);
            let need = bytes
                .saturating_add(self.fetch_outstanding())
                .saturating_add(waiting);
            if !self.fits(need)? {
                debug!("tier: no room in L1 for {bytes} bytes of read cache of blob {id}");
                return Ok(0);
            }
            crate::CowInflight::new(self, bytes)
        };
        // Never waits for the claim: a fetch worker that waits holds up the
        // fetches and fills that need one. The chunks are read from L2
        // until a later read queues them again.
        let Some(claim) = self.try_claim(id) else {
            debug!("tier: cache fill of blob {id} skipped, the blob is busy");
            return Ok(0);
        };
        if !self.repair_one(id) {
            return Ok(0);
        }
        if self.meta.blob(id)?.is_pinned() {
            return Ok(0);
        }
        self.allow_reads(&claim);
        self.persist_unsaved(&cell)?;
        let (missing, empty, size) = {
            let st = cell.lock();
            (pick(&st), !st.map.l1.any(), st.map.size)
        };
        if missing.is_empty() {
            return Ok(0);
        }
        let mut created = false;
        if empty {
            if cell.lock().map.dirty.any() {
                // A dirty chunk is in L1, whatever its bit says (see
                // `start_fetch`): never touch the file under it.
                return Ok(0);
            }
            if self.l1.exists(id)? {
                // An L1 file without any chunk: an eviction whose delete
                // failed, a fill that brought nothing, or a commit of bits
                // that a crash lost. Handles may still have it open (and a
                // writable state hands it to its next writer), so it is
                // reused in place, never replaced: none of its bytes counts.
                let f = self.l1.open(id, true)?;
                f.set_len(size)?;
            } else {
                self.create_sparse_l1(id, size)?;
                created = true;
            }
        }
        let mut done = BTreeSet::new();
        let r = self.l1.open(id, true).and_then(|l1| {
            self.fill_chunks_into(
                &cell,
                &*l1,
                Some(&claim),
                |st| {
                    pick(st)
                        .into_iter()
                        .filter(|i| missing.contains(i))
                        .collect()
                },
                &mut done,
            )
        });
        // Only the chunks this fill copied, and that no write made dirty
        // since, are cached chunks.
        let filled: Vec<(u64, u64)> = {
            let st = cell.lock();
            done.iter()
                .copied()
                .filter(|&i| i < st.map.count() && st.map.l1.get(i) && !st.map.dirty.get(i))
                .map(|i| {
                    let (a, b) = st.map.chunk_range(i);
                    (i, b - a)
                })
                .collect()
        };
        if empty {
            let mut retry = lock(&self.evict_retry);
            if cell.lock().map.l1.any() {
                // The file is in use now.
                retry.remove(&id);
            } else {
                // A file without any chunk: the evictor deletes it
                // (`retry_evict_deletes`).
                retry.insert(id);
            }
        }
        if filled.is_empty() {
            return r.map(|_| 0);
        }
        cell.cached.store(true, Ordering::SeqCst);
        {
            let mut rc = lock(&self.read_cache);
            for &(i, n) in &filled {
                rc.added(job, i, n);
            }
        }
        if empty {
            // Handles that read the blob from L2 move to its L1 file.
            self.fetch_gen.fetch_add(1, Ordering::SeqCst);
        }
        let n = filled.len();
        let bytes: u64 = filled.iter().map(|&(_, b)| b).sum();
        if let Some(m) = &self.metrics {
            match job.class {
                Class::Reused => m.read_cache_filled(job.rule, n as u64, 0),
                Class::Ahead => m.read_cache_filled(job.rule, 0, bytes),
            }
        }
        debug!(
            "tier: read cache took {n} chunks of blob {id} into L1 ({:?}{})",
            job.class,
            if created { ", new file" } else { "" }
        );
        r.map(|_| n)
    }

    /// Creates a committed L1 file of blob `id` that is `size` bytes long
    /// and has no data (a hole), for chunks to be copied into. The caller
    /// holds the blob's claim.
    fn create_sparse_l1(&self, id: BlobId, size: u64) -> Result<()> {
        let r = self.l1.create(id).and_then(|f| {
            f.set_len(size)?;
            f.sync()?;
            drop(f);
            self.l1.commit(id)
        });
        if let Err(e) = r {
            if let Err(e2) = self.l1.abort(id) {
                warn!("tier: abort of L1 temp blob {id} failed: {e2}");
            }
            return Err(e);
        }
        Ok(())
    }

    /// Punches the cached chunks that go over the budgets, least recently
    /// used first. Returns the number of chunks that left L1.
    pub(crate) fn trim_read_cache(&self) -> u64 {
        if !self.cache_on() {
            return 0;
        }
        let Some((reused, ahead)) = self.cache_budgets() else {
            return 0;
        };
        self.punch_cache(Goal::Budget { reused, ahead })
    }

    /// Punches cached chunks, those read ahead first, each class least
    /// recently used first, until the effective free space minus `extra`
    /// reaches `target` (the evictor, between its two stages).
    pub(crate) fn punch_cache_for_space(&self, target: i128, extra: u64) -> u64 {
        if !self.cache_on() {
            return 0;
        }
        self.punch_cache(Goal::Space { target, extra })
    }

    fn punch_cache(&self, goal: Goal) -> u64 {
        let mut skip: HashSet<Key> = HashSet::new();
        let mut punched = 0;
        loop {
            // Off once L1 turned out not to punch holes.
            if self.stopping() || !self.cache_on() {
                break;
            }
            if let Goal::Space { target, extra } = goal {
                match self.free_after(extra) {
                    Ok(free) if free >= target => break,
                    Ok(_) => {}
                    Err(e) => {
                        warn!("tier: free space of L1: {e}");
                        break;
                    }
                }
            }
            let victim = {
                let rc = lock(&self.read_cache);
                let classes: Vec<Class> = match goal {
                    Goal::Budget { reused, ahead } => [
                        (Class::Ahead, rc.bytes(Class::Ahead) > ahead),
                        (Class::Reused, rc.bytes(Class::Reused) > reused),
                    ]
                    .into_iter()
                    .filter(|&(_, over)| over)
                    .map(|(c, _)| c)
                    .collect(),
                    Goal::Space { .. } => vec![Class::Ahead, Class::Reused],
                };
                classes.into_iter().find_map(|c| rc.victim(c, &skip))
            };
            let Some(k) = victim else {
                break;
            };
            match self.punch_cached(k) {
                Ok(Cut::Punched) => punched += 1,
                Ok(Cut::Gone) => {}
                Ok(Cut::Busy) => {
                    skip.insert(k);
                }
                Err(e) => {
                    warn!(
                        "tier: punching cached chunk {} of blob {} failed: {e}",
                        k.1, k.0
                    );
                    skip.insert(k);
                }
            }
        }
        if punched > 0 {
            info!("tier: {punched} cached chunks left L1");
            // The punched bytes come off what reservations count as
            // outstanding (see `outstanding_reservations`).
            self.invalidate_outstanding();
            self.space_freed();
        }
        punched
    }

    /// Blob `id` may keep cached chunks: no pinned inode uses it. Not even
    /// one with `upload_early`: the pin thread never evicts such a blob
    /// whole, so its last cached chunk could never leave L1.
    fn cache_allowed(&self, id: BlobId) -> Result<bool> {
        Ok(!self.meta.blob(id)?.is_pinned())
    }

    /// Takes the cached chunk `key` out of L1, like the second eviction
    /// stage takes a chunk (`punch_blob`): under the blob's claim and the
    /// cell's `punch` lock exclusively, the `l1` bit is cleared durably
    /// first, then the blob is checked once more, then the range is
    /// punched. If the chunk is the last one of the blob in L1, the blob is
    /// evicted whole instead (`evict_one`), which also deletes its L1 file
    /// and moves its open handles to L2.
    fn punch_cached(&self, key: Key) -> Result<Cut> {
        let (id, k) = key;
        let forget = |blob: bool| {
            let mut rc = lock(&self.read_cache);
            if blob {
                rc.forget_blob(id);
            } else {
                rc.forget(id, k);
            }
        };
        if self.open_count(id).writers > 0 {
            return Ok(Cut::Busy);
        }
        let Some(claim) = self.try_claim(id) else {
            return Ok(Cut::Busy);
        };
        if !self.repair_one(id) {
            return Ok(Cut::Busy);
        }
        match self.cache_allowed(id) {
            Ok(true) => {}
            Ok(false) | Err(Error::NotFound) => {
                // Pinned data now (or gone): not the cache's to punch.
                forget(true);
                return Ok(Cut::Gone);
            }
            Err(e) => return Err(e),
        }
        let cell = self.chunk_cell(id)?;
        self.persist_unsaved(&cell)?;
        // A chunk that was written is no cached chunk any more.
        let usable = |st: &ChunkState| -> Option<bool> {
            if k >= st.map.count() || !st.map.l1.get(k) || st.map.dirty.get(k) || !st.map.l2.get(k)
            {
                return None;
            }
            let m = st.mem[k as usize];
            Some(m.writing == 0 && !m.filling)
        };
        let last = {
            let st = cell.lock();
            match usable(&st) {
                None => {
                    drop(st);
                    forget(false);
                    return Ok(Cut::Gone);
                }
                Some(false) => return Ok(Cut::Busy),
                Some(true) => st.map.l1.count_ones() == 1,
            }
        };
        if last {
            return Ok(if self.evict_one(&claim)? {
                if let Some(m) = &self.metrics {
                    m.read_cache_evicted(self.cache_rule(id));
                }
                Cut::Punched
            } else {
                Cut::Busy
            });
        }
        // Readers in the middle of a read keep the chunk for now.
        let Ok(_excl) = cell.punch.try_write() else {
            return Ok(Cut::Busy);
        };
        let file = self.l1.open(id, true)?;
        let mut st = cell.lock();
        match usable(&st) {
            None => {
                drop(st);
                forget(false);
                return Ok(Cut::Gone);
            }
            Some(false) => return Ok(Cut::Busy),
            Some(true) => {}
        }
        let (a, b) = st.map.chunk_range(k);
        // Out of L1 in the metadata first (durably): after a crash between
        // the two steps the chunk is read from L2, which has it.
        st.map.l1.set(k, false);
        if let Err(e) = self.meta.write_chunks(id, &st.map, None) {
            st.map.l1.set(k, true);
            return Err(e);
        }
        // Checked again after the chunk left L1 in the metadata, as the
        // second stage does: a retag to a pinned path that commits before
        // this keeps the chunk; one that commits after it is followed by
        // the pin thread, which brings the chunk back.
        let allowed = self.cache_allowed(id);
        if !matches!(allowed, Ok(true)) {
            st.map.l1.set(k, true);
            if let Err(e) = self.meta.write_chunks(id, &st.map, None) {
                // Memory never has more than the metadata: the chunk counts
                // as out of L1 (L2 has it) until a fill.
                st.map.l1.set(k, false);
                cell.set_holes(&st);
                return Err(e);
            }
            drop(st);
            forget(true);
            allowed?;
            return Ok(Cut::Gone);
        }
        cell.set_holes(&st);
        if let Err(e) = file.punch_hole(a, b - a) {
            if matches!(e, Error::Unsupported) {
                st.map.l1.set(k, true);
                if self.meta.write_chunks(id, &st.map, None).is_err() {
                    st.map.l1.set(k, false);
                }
                cell.set_holes(&st);
                warn!("tier: L1 cannot punch holes, the read cache and the second eviction stage are off");
                self.punch_unsupported.store(true, Ordering::SeqCst);
                return Ok(Cut::Busy);
            }
            // The chunk stays out of L1 (L2 has it); its space is lost
            // until the blob leaves L1.
            warn!("tier: punching cached chunk {k} of {id} failed: {e}");
        }
        drop(st);
        let rule = self.cache_rule(id);
        forget(false);
        if let Some(m) = &self.metrics {
            m.read_cache_evicted(rule);
        }
        Ok(Cut::Punched)
    }

    /// The rule label of the cached chunks of `id`.
    fn cache_rule(&self, id: BlobId) -> RuleLabel {
        lock(&self.read_cache)
            .rule_of(id)
            .unwrap_or(RuleLabel::UNTRACKED)
    }

    /// Blob `id` is in L1 only with cached chunks: the read cache, not the
    /// first eviction stage, takes it out of L1, chunk by chunk.
    pub(crate) fn cache_only(&self, id: BlobId) -> bool {
        if !self.cache_on() {
            return false;
        }
        let n = lock(&self.read_cache).chunks_of(id) as u64;
        if n == 0 {
            return false;
        }
        match self.chunk_cell(id) {
            Ok(cell) => cell.lock().map.l1.count_ones() <= n,
            Err(_) => false,
        }
    }

    /// Blob `id` left L1, or was deleted: none of its chunks is cached.
    pub(crate) fn cache_forget_blob(&self, id: BlobId) {
        lock(&self.read_cache).forget_blob(id);
        let cell = lock(&self.chunks).get(&id).cloned();
        if let Some(c) = cell {
            c.cached.store(false, Ordering::SeqCst);
        }
    }

    /// Chunk `chunk` of blob `id` left L1 another way (the second stage).
    pub(crate) fn cache_forget(&self, id: BlobId, chunk: u64) {
        lock(&self.read_cache).forget(id, chunk);
    }

    /// The bytes in the read cache.
    pub(crate) fn cache_bytes(&self) -> u64 {
        lock(&self.read_cache).total()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const C: u64 = 4 << 20;

    fn rc() -> ReadCache {
        ReadCache::new(Duration::from_secs(3600))
    }

    fn miss(chunk: u64) -> Touch {
        Touch {
            chunk,
            bytes: 4096,
            in_l1: false,
        }
    }

    fn hit(chunk: u64) -> Touch {
        Touch {
            chunk,
            bytes: 4096,
            in_l1: true,
        }
    }

    fn acc(run: u64) -> Access {
        Access {
            run,
            sequential: false,
            ahead: false,
        }
    }

    const ID: BlobId = BlobId(1);

    #[test]
    fn a_second_access_admits() {
        let mut c = rc();
        let t0 = Instant::now();
        let n = c.note(ID, t0, acc(1), &[miss(3)], &[], RuleLabel::DEFAULT);
        assert!(n.jobs.is_empty());
        assert_eq!(n.miss, 4096);
        // The same run, or the same second: one access.
        let n = c.note(
            ID,
            t0 + CORRELATED * 2,
            acc(1),
            &[miss(3)],
            &[],
            RuleLabel::DEFAULT,
        );
        assert!(n.jobs.is_empty());
        let n = c.note(ID, t0, acc(2), &[miss(3)], &[], RuleLabel::DEFAULT);
        assert!(n.jobs.is_empty());
        let n = c.note(
            ID,
            t0 + CORRELATED,
            acc(2),
            &[miss(3)],
            &[],
            RuleLabel::DEFAULT,
        );
        assert_eq!(n.jobs.len(), 1);
        assert_eq!(n.jobs[0].chunks, vec![3]);
        assert_eq!(n.jobs[0].class, Class::Reused);
        // Pending: no second job until it is done.
        let n = c.note(
            ID,
            t0 + CORRELATED * 3,
            acc(3),
            &[miss(3)],
            &[],
            RuleLabel::DEFAULT,
        );
        assert!(n.jobs.is_empty());
        c.done(ID, &[3]);
    }

    #[test]
    fn a_second_access_after_the_window_starts_over() {
        let mut c = ReadCache::new(Duration::from_secs(10));
        let t0 = Instant::now();
        c.note(ID, t0, acc(1), &[miss(0)], &[], RuleLabel::DEFAULT);
        let late = t0 + Duration::from_secs(11);
        let n = c.note(ID, late, acc(2), &[miss(0)], &[], RuleLabel::DEFAULT);
        assert!(n.jobs.is_empty());
        let n = c.note(
            ID,
            late + CORRELATED,
            acc(3),
            &[miss(0)],
            &[],
            RuleLabel::DEFAULT,
        );
        assert_eq!(n.jobs.len(), 1);
    }

    #[test]
    fn sequential_reads_never_admit_and_read_ahead() {
        let mut c = rc();
        let t0 = Instant::now();
        let seq = Access {
            run: 1,
            sequential: true,
            ahead: true,
        };
        c.note(ID, t0, acc(5), &[miss(0)], &[], RuleLabel::DEFAULT);
        let later = t0 + Duration::from_secs(5);
        let n = c.note(ID, later, seq, &[miss(0)], &[1, 2], RuleLabel::DEFAULT);
        assert_eq!(n.jobs.len(), 1);
        assert_eq!(n.jobs[0].class, Class::Ahead);
        assert_eq!(n.jobs[0].chunks, vec![1, 2]);
        // Queued already.
        let n = c.note(ID, later, seq, &[miss(0)], &[1, 2, 3], RuleLabel::DEFAULT);
        assert_eq!(n.jobs[0].chunks, vec![3]);
        assert!(!n.outran);
        // The reader reaches chunk 1 before its copy into L1 is done.
        let n = c.note(ID, later, seq, &[miss(1)], &[2, 3, 4], RuleLabel::DEFAULT);
        assert!(n.outran);
        assert!(n.jobs.is_empty());
    }

    #[test]
    fn hits_promote_chunks_read_ahead_and_keep_lru_order() {
        let mut c = rc();
        let job = |chunks: Vec<u64>, class, run| CacheJob {
            id: ID,
            chunks,
            class,
            run,
            rule: RuleLabel::DEFAULT,
        };
        let ahead = job(vec![1, 2], Class::Ahead, 7);
        c.added(&ahead, 1, C);
        c.added(&ahead, 2, C);
        let reused = job(vec![5, 6], Class::Reused, 3);
        c.added(&reused, 5, C);
        c.added(&reused, 6, C);
        assert_eq!(c.bytes(Class::Ahead), 2 * C);
        assert_eq!(c.bytes(Class::Reused), 2 * C);
        let t0 = Instant::now();
        // The stream that read chunk 1 ahead: still read ahead.
        let seq = Access {
            run: 7,
            sequential: true,
            ahead: true,
        };
        let n = c.note(ID, t0, seq, &[hit(1)], &[], RuleLabel::DEFAULT);
        assert_eq!((n.hit, n.ahead), (4096, 4096));
        assert_eq!(c.class_of(ID, 1), Some(Class::Ahead));
        // Another access: reused.
        c.note(ID, t0, acc(9), &[hit(2)], &[], RuleLabel::DEFAULT);
        assert_eq!(c.class_of(ID, 2), Some(Class::Reused));
        assert_eq!(c.bytes(Class::Reused), 3 * C);
        // LRU: 5 is oldest; a hit on 5 makes 6 the oldest.
        let none = HashSet::new();
        assert_eq!(c.victim(Class::Reused, &none), Some((ID, 5)));
        c.note(ID, t0, acc(10), &[hit(5)], &[], RuleLabel::DEFAULT);
        assert_eq!(c.victim(Class::Reused, &none), Some((ID, 6)));
        let skip: HashSet<Key> = [(ID, 6)].into_iter().collect();
        assert_eq!(c.victim(Class::Reused, &skip), Some((ID, 2)));
        c.forget_blob(ID);
        assert_eq!(c.total(), 0);
        assert_eq!(c.chunks_of(ID), 0);
    }

    #[test]
    fn the_probation_map_is_bounded() {
        let mut c = rc();
        let t0 = Instant::now();
        for i in 0..(PROBATION_CAPACITY as u64 + 10) {
            c.note(ID, t0, acc(1), &[miss(i)], &[], RuleLabel::DEFAULT);
        }
        assert_eq!(c.probation.len(), PROBATION_CAPACITY);
        // The oldest were dropped: a second read of chunk 0 is a first one.
        let n = c.note(
            ID,
            t0 + CORRELATED,
            acc(2),
            &[miss(0)],
            &[],
            RuleLabel::DEFAULT,
        );
        assert!(n.jobs.is_empty());
    }

    #[test]
    fn runs_follow_contiguous_reads() {
        let mut t = SeqTrack::default();
        let mut next = 0;
        let mut new_run = || {
            next += 1;
            next
        };
        let t0 = Instant::now();
        let a = t.note(0, 128 << 10, t0, &mut new_run);
        assert_eq!(a.run, 1);
        assert!(!a.sequential);
        // Slightly out of order, then on: the same run.
        let b = t.note(256 << 10, 128 << 10, t0, &mut new_run);
        let c = t.note(128 << 10, 128 << 10, t0, &mut new_run);
        assert_eq!((b.run, c.run), (1, 1));
        let mut off = 384 << 10;
        let mut last = c;
        // Slowly, but always forward: still the same run.
        let mut now = t0;
        while off < SEQ_TRIGGER + (1 << 20) {
            now += Duration::from_secs(3);
            last = t.note(off, 1 << 20, now, &mut new_run);
            off += 1 << 20;
        }
        assert_eq!(last.run, 1);
        assert!(last.sequential);
        assert!(last.ahead);
        t.outran(last.run);
        let e = t.note(off, 1 << 20, now, &mut new_run);
        assert!(e.sequential && !e.ahead, "no read-ahead once outrun");
        // A jump starts a new run.
        let d = t.note(1 << 30, 4096, now, &mut new_run);
        assert_eq!(d.run, 2);
        assert!(!d.sequential);
        // The same bytes again at once: the same access; later: another.
        assert_eq!(t.note(1 << 30, 4096, now, &mut new_run).run, 2);
        let later = now + CORRELATED;
        assert_eq!(t.note(1 << 30, 4096, later, &mut new_run).run, 3);
    }
}
