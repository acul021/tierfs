//! The read cache: chunks of blobs that reads take from L2 and that L1
//! keeps afterwards. See the crate docs ("Read cache") for the model.
//!
//! The policy is a simple form of 2Q. A read of a chunk that is not in L1
//! is served from L2 as before and only noted in a bounded probation map
//! (`PROBATION_CAPACITY` chunks, least recently noted dropped first),
//! with the blocks of the chunk that reads took (`Probe::seen`, `BLOCKS`
//! of them: 16 KiB each in a 4 MiB chunk). A second read of the chunk
//! admits it: a fetch worker copies the chunk into the blob's L1 file.
//! The second read must be a different access: another run of reads
//! (`Access::run`, a stretch of contiguous reads of a handle), at least
//! `CORRELATED` after the first, within the window of the config, and it
//! must read a block that was read before. So readers that each take the
//! chunk once, in pieces of 16 KiB or more, admit nothing, also when up
//! to `STREAMS` of them send their reads through one shared handle in
//! turns. Reads of a sequential run (`SEQ_TRIGGER` contiguous bytes) never
//! admit, so one pass over a file (a stream, a check of the whole file)
//! admits nothing; instead a few chunks ahead of it are read into L1
//! (`Class::Ahead`), into a budget of their own. A handle follows up to
//! `STREAMS` runs at once (`SeqTrack`). A fill that an admission queued
//! and that did not run (the blob was busy, no room, a full queue) leaves
//! a probation entry that admits the chunk on its next read.
//!
//! The read-ahead starts one chunk past the chunk after the read, so a
//! fill has the time of a whole chunk of reads before the reader needs
//! it. A run that reads chunks from L2 while their fill is still pending,
//! `OUTRUNS` chunks in a row, is as fast as the fills: its read-ahead
//! pauses for `AHEAD_PAUSE`. A chunk read ahead that its own run read goes
//! to the front of its LRU order: it is used, and leaves L1 first. A
//! chunk read ahead moves to the admitted class only on a second access
//! of other runs, counted in the probation map like a chunk not in L1.
//! Sequential reads leave the LRU order of admitted chunks alone.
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
use std::time::{Duration, Instant, SystemTime};

use log::{debug, info, warn};
use tierfs_core::{BlobId, Error, Result};
use tierfs_metrics::{CacheSkip, RuleLabel};

use crate::chunked::{ChunkCell, ChunkState};
use crate::{lock, CacheMax, Tier};

/// Most chunks the probation map remembers. An entry costs about 300
/// bytes (its slot in the hash map and its key in the order): about 20 MB
/// when the map is full.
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
/// Most runs of reads a handle follows at once: a client that serves
/// several readers through one open file sends their reads in turns. With
/// fewer runs than readers each read starts a new run, and the readers'
/// pieces of a chunk count as separate accesses.
pub(crate) const STREAMS: usize = 32;
/// A run that read this many chunks in a row from L2 while their fill was
/// pending gets no read-ahead for `AHEAD_PAUSE`.
pub(crate) const OUTRUNS: u32 = 3;
pub(crate) const AHEAD_PAUSE: Duration = Duration::from_secs(30);
/// The blocks of a chunk that a probation entry tells apart: 16 KiB in a
/// chunk of 4 MiB, the smallest read that many clients send.
const BLOCKS: u64 = 256;
/// A set of the blocks of a chunk, one bit each.
pub(crate) type Blocks = [u64; (BLOCKS / 64) as usize];

/// The blocks `a..b`, at most all of them.
fn block_range(a: u64, b: u64) -> Blocks {
    let mut m = [0u64; (BLOCKS / 64) as usize];
    for i in a.min(BLOCKS)..b.min(BLOCKS) {
        m[(i / 64) as usize] |= 1 << (i % 64);
    }
    m
}

fn overlaps(a: &Blocks, b: &Blocks) -> bool {
    a.iter().zip(b).any(|(x, y)| x & y != 0)
}

fn is_empty(a: &Blocks) -> bool {
    a.iter().all(|&x| x == 0)
}
/// Most fill jobs that wait for a fetch worker. Beyond it new jobs are
/// dropped: the chunks are read from L2 until a later read queues them
/// again.
pub(crate) const MAX_JOBS: usize = 256;
/// The largest budget of the chunks read ahead.
pub(crate) const AHEAD_CAP: u64 = 256 << 20;

/// A chunk of a blob.
pub(crate) type Key = (BlobId, u64);

/// A map with an order of last use, oldest first.
pub(crate) struct Lru<K, V> {
    map: HashMap<K, (u64, V)>,
    order: BTreeMap<u64, K>,
    tick: u64,
    /// Ticks of the entries put at the front, counting down below the
    /// first tick of `tick`.
    front: u64,
}

impl<K: Copy + Eq + Hash, V> Lru<K, V> {
    pub(crate) fn new() -> Self {
        Lru {
            map: HashMap::new(),
            order: BTreeMap::new(),
            tick: 1 << 63,
            front: 1 << 63,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.map.len()
    }

    pub(crate) fn get(&self, k: &K) -> Option<&V> {
        self.map.get(k).map(|(_, v)| v)
    }

    pub(crate) fn get_mut(&mut self, k: &K) -> Option<&mut V> {
        self.map.get_mut(k).map(|(_, v)| v)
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
        self.tick += 1;
        let t = self.tick;
        self.retick(k, t);
    }

    /// Makes `k` the least recently used entry.
    pub(crate) fn demote(&mut self, k: &K) {
        self.front -= 1;
        let t = self.front;
        self.retick(k, t);
    }

    fn retick(&mut self, k: &K, tick: u64) {
        if let Some((t, _)) = self.map.get_mut(k) {
            self.order.remove(t);
            *t = tick;
            self.order.insert(tick, *k);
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
    /// The last read that hit it, as the wall clock saw it (compared with
    /// the last access of blobs, `Tier::evict_inner`). A chunk read ahead
    /// that its own run read has `UNIX_EPOCH`: it is used up.
    last: SystemTime,
}

/// The first read of a chunk not admitted yet.
struct Probe {
    at: Instant,
    run: u64,
    /// The blocks of the chunk that reads took (`Touch::blocks`).
    seen: Blocks,
    /// An admission whose fill did not run (`ReadCache::readmit`): the
    /// next read admits the chunk.
    admit: bool,
}

/// What a read is, as its handle sees it (`SeqTrack`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Access {
    /// The run of contiguous reads it belongs to, unique in the engine.
    pub(crate) run: u64,
    /// The run is sequential (`SEQ_TRIGGER`).
    pub(crate) sequential: bool,
    /// The run gets chunks read ahead: it is sequential, and its
    /// read-ahead is not paused (`SeqTrack::feedback`).
    pub(crate) ahead: bool,
}

/// One run of contiguous reads of a handle.
#[derive(Clone, Copy, Debug)]
struct Stream {
    run: u64,
    /// Where the run continues.
    next: u64,
    /// Bytes the run read.
    bytes: u64,
    /// The last read of the run.
    at: Instant,
    /// Chunks in a row that the run read from L2 while their fill was
    /// pending, and the last of them.
    outruns: u32,
    outrun_chunk: Option<u64>,
    /// No read-ahead before this time.
    paused_until: Option<Instant>,
}

/// The runs of reads of one handle: up to `STREAMS` at once, so readers
/// that share one open file each keep their own run.
#[derive(Default)]
pub(crate) struct SeqTrack {
    streams: Vec<Stream>,
}

impl SeqTrack {
    /// Notes a read of `n` bytes at `off` at time `now`. It continues a
    /// run if it starts within `SEQ_SLACK` of the run's end and either
    /// reads past that end or comes within `CORRELATED` of the run's last
    /// read (the kernel's parallel readahead arrives out of order); of
    /// several such runs, the one whose end is nearest. Any other read
    /// (a read of bytes the run read before, later than that, too) starts
    /// a new run with the id `new_run` returns, in place of the run read
    /// least recently once there are `STREAMS`.
    pub(crate) fn note(
        &mut self,
        off: u64,
        n: u64,
        now: Instant,
        new_run: impl FnOnce() -> u64,
    ) -> Access {
        let end = off.saturating_add(n);
        let best = self
            .streams
            .iter()
            .enumerate()
            .filter(|(_, s)| {
                let near = off.saturating_add(SEQ_SLACK) >= s.next
                    && off <= s.next.saturating_add(SEQ_SLACK);
                let recent = now.saturating_duration_since(s.at) < CORRELATED;
                near && (end > s.next || recent)
            })
            .min_by_key(|(_, s)| off.abs_diff(s.next))
            .map(|(i, _)| i);
        let i = match best {
            Some(i) => {
                let s = &mut self.streams[i];
                s.bytes = s.bytes.saturating_add(n);
                s.next = s.next.max(end);
                i
            }
            None => {
                let s = Stream {
                    run: new_run(),
                    next: end,
                    bytes: n,
                    at: now,
                    outruns: 0,
                    outrun_chunk: None,
                    paused_until: None,
                };
                if self.streams.len() < STREAMS {
                    self.streams.push(s);
                    self.streams.len() - 1
                } else {
                    let (i, _) = self
                        .streams
                        .iter()
                        .enumerate()
                        .min_by_key(|(_, s)| s.at)
                        .expect("streams");
                    self.streams[i] = s;
                    i
                }
            }
        };
        let s = &mut self.streams[i];
        s.at = now;
        if s.paused_until.is_some_and(|t| now >= t) {
            s.paused_until = None;
            s.outruns = 0;
            s.outrun_chunk = None;
        }
        let sequential = s.bytes >= SEQ_TRIGGER;
        Access {
            run: s.run,
            sequential,
            ahead: sequential && s.paused_until.is_none(),
        }
    }

    /// What the read cache saw of a read of run `run` (`Noted`): a chunk it
    /// read from L2 while that chunk's fill was pending (`outran`), and
    /// whether it hit chunks read ahead. `OUTRUNS` such chunks in a row
    /// without a hit pause the run's read-ahead for `AHEAD_PAUSE`: the
    /// reader is as fast as the fills, which would only read its chunks
    /// from L2 twice.
    pub(crate) fn feedback(&mut self, run: u64, outran: Option<u64>, hit: bool, now: Instant) {
        let Some(s) = self.streams.iter_mut().find(|s| s.run == run) else {
            return;
        };
        if hit {
            s.outruns = 0;
            s.outrun_chunk = None;
        }
        if let Some(c) = outran {
            if s.outrun_chunk != Some(c) {
                s.outrun_chunk = Some(c);
                s.outruns += 1;
            }
            if s.outruns >= OUTRUNS && s.paused_until.is_none() {
                s.paused_until = Some(now + AHEAD_PAUSE);
            }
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
    /// The blocks of the chunk (`BLOCKS` of them) that tell whether the
    /// read takes bytes that a read took before: those it covers whole, or
    /// for a read that covers none, the block it starts in. A block the
    /// read covers in part at its edges does not count: a read that
    /// continues where the last one ended starts in that one's last block.
    pub(crate) blocks: Blocks,
}

impl Touch {
    /// The touch of the bytes `from..to` of a chunk `len` bytes long (`len`
    /// the size of a whole chunk of the geometry).
    pub(crate) fn new(chunk: u64, from: u64, to: u64, len: u64, in_l1: bool) -> Self {
        let block = len.div_ceil(BLOCKS).max(1);
        let whole = block_range(from.div_ceil(block), to / block);
        let blocks = if !is_empty(&whole) || to <= from {
            whole
        } else {
            block_range(from / block, from / block + 1)
        };
        Touch {
            chunk,
            bytes: to.saturating_sub(from),
            in_l1,
            blocks,
        }
    }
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
    /// A sequential read took this chunk from L2 while a fill was about to
    /// bring it into L1 (see `SeqTrack::feedback`).
    pub(crate) outran: Option<u64>,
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
    /// The time of the first read of each pending chunk that a second read
    /// admitted: a readmission (`readmit`) keeps it, so the window ends
    /// the retries of a fill that keeps being skipped.
    admitted: HashMap<Key, Instant>,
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
            admitted: HashMap::new(),
        }
    }

    /// Notes a read of blob `id` at `now` (`wall` on the wall clock) that
    /// touched `touches`, with the chunks after it that are not in L1
    /// (`ahead`, for a sequential read). Counts hits and misses, moves the
    /// hit chunks to the end of their LRU order (a chunk read ahead that
    /// its own run reads to the front; an admitted chunk that a sequential
    /// read hits stays where it is), and returns the fills to queue:
    /// chunks that this read reads a second time, and for a sequential
    /// read the chunks of `ahead` that are not queued yet. The returned
    /// chunks are pending until `done`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn note(
        &mut self,
        id: BlobId,
        now: Instant,
        wall: SystemTime,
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
                if let Some(e) = self.lists[0].get_mut(&k) {
                    out.hit += t.bytes;
                    // A sequential pass reads each chunk once: it does not
                    // keep the chunks it passes.
                    if !access.sequential {
                        e.last = wall;
                        self.lists[0].touch(&k);
                    }
                    continue;
                }
                let Some(own) = self.lists[1].get(&k).map(|e| e.run == access.run) else {
                    continue;
                };
                out.hit += t.bytes;
                out.ahead += t.bytes;
                if own {
                    // Used by the stream it was read ahead for: first to go.
                    if let Some(e) = self.lists[1].get_mut(&k) {
                        e.last = SystemTime::UNIX_EPOCH;
                    }
                    self.lists[1].demote(&k);
                } else if !access.sequential && self.probe(k, now, access, t.blocks).is_some() {
                    // A second access of other runs than the stream that
                    // brought it in: it is reused, not only read ahead.
                    if let Some(mut e) = self.lists[1].remove(&k) {
                        e.last = wall;
                        self.bytes[1] -= e.bytes;
                        self.bytes[0] += e.bytes;
                        self.lists[0].insert(k, e);
                    }
                } else {
                    if let Some(e) = self.lists[1].get_mut(&k) {
                        e.last = wall;
                    }
                    self.lists[1].touch(&k);
                }
                continue;
            }
            out.miss += t.bytes;
            if self.pending.contains(&k) {
                if access.sequential && out.outran.is_none() {
                    out.outran = Some(t.chunk);
                }
                continue;
            }
            if access.sequential {
                continue;
            }
            if let Some(at) = self.probe(k, now, access, t.blocks) {
                self.admitted.insert(k, at);
                self.pending.insert(k);
                admit.push(t.chunk);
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
        if access.ahead {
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

    /// Notes a read of chunk `k` that is not sequential, of the blocks
    /// `blocks`, in the probation map. Returns the time of the chunk's first
    /// read if the read is a second access of the chunk (see the module
    /// docs), or the first read after an admission whose fill did not run:
    /// the chunk is admitted, and its entry goes.
    fn probe(&mut self, k: Key, now: Instant, access: Access, blocks: Blocks) -> Option<Instant> {
        let first = Probe {
            at: now,
            run: access.run,
            seen: blocks,
            admit: false,
        };
        match self.probation.get_mut(&k) {
            Some(p) if now.saturating_duration_since(p.at) > self.window => {
                self.probation.insert(k, first);
                None
            }
            Some(p)
                if p.admit
                    || (p.run != access.run
                        && now.saturating_duration_since(p.at) >= CORRELATED
                        && overlaps(&p.seen, &blocks)) =>
            {
                let at = p.at;
                self.probation.remove(&k);
                Some(at)
            }
            Some(p) => {
                for (s, b) in p.seen.iter_mut().zip(blocks) {
                    *s |= b;
                }
                None
            }
            None => {
                self.insert_probe(k, first);
                None
            }
        }
    }

    fn insert_probe(&mut self, k: Key, p: Probe) {
        self.probation.insert(k, p);
        while self.probation.len() > PROBATION_CAPACITY {
            self.probation.pop_oldest();
        }
    }

    /// The fill of `chunks` of blob `id`, which a second read admitted, did
    /// not run (`CacheSkip`): the next read of each of them admits it
    /// again, whichever access it is, within the window from the chunk's
    /// first read (`now` if that is unknown). Called before `done`.
    pub(crate) fn readmit(&mut self, id: BlobId, chunks: &[u64], now: Instant) {
        for &c in chunks {
            if self.is_cached(id, c) {
                continue;
            }
            let at = self.admitted.get(&(id, c)).copied().unwrap_or(now);
            self.insert_probe(
                (id, c),
                Probe {
                    at,
                    run: 0,
                    seen: [0; (BLOCKS / 64) as usize],
                    admit: true,
                },
            );
        }
    }

    /// A fill brought chunk `chunk` of blob `id` (`bytes` long) into L1 at
    /// `wall`.
    pub(crate) fn added(&mut self, job: &CacheJob, chunk: u64, bytes: u64, wall: SystemTime) {
        let k = (job.id, chunk);
        self.forget(job.id, chunk);
        let c = job.class.index();
        self.lists[c].insert(
            k,
            Entry {
                run: job.run,
                bytes,
                last: wall,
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
            self.admitted.remove(&(id, c));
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

    /// The least recently used chunk that is not in `skip` and that no
    /// read hit since `before`, those read ahead first.
    pub(crate) fn victim_before(&self, before: SystemTime, skip: &HashSet<Key>) -> Option<Key> {
        [Class::Ahead, Class::Reused].into_iter().find_map(|c| {
            let l = &self.lists[c.index()];
            let k = l.oldest().find(|k| !skip.contains(k))?;
            l.get(k).is_some_and(|e| e.last < before).then_some(*k)
        })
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

/// What `Tier::cache_fill` did.
#[derive(Debug)]
enum Fill {
    /// It brought this many chunks into L1.
    Done(usize),
    /// It did not run.
    Skipped(CacheSkip),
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
    /// Like `Space`, but only chunks that no read hit since `before`.
    Older {
        before: SystemTime,
        target: i128,
        extra: u64,
    },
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

    /// The budgets of the two classes: for the chunks read ahead (none
    /// without read-ahead) a sixteenth of `read_cache.max`, at most
    /// `AHEAD_CAP`, but at least the chunks of one window of read-ahead
    /// (`prefetch_chunks + 1` chunks, if that is at most a quarter of the
    /// cache); the rest for the chunks a second read admitted. `None` if
    /// the size of L1 is unknown (a budget that is a fraction of it).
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
        let prefetch = u64::from(self.cfg.read_cache.prefetch_chunks);
        let ahead = if prefetch > 0 {
            let window = (prefetch + 1)
                .saturating_mul(tierfs_core::CHUNK_SIZE)
                .min(total / 4);
            (total / 16).min(AHEAD_CAP).max(window)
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
    /// and has no cached chunk. Returns what the read's run learns
    /// (`SeqTrack::feedback`): the chunk the read took from L2 while its
    /// fill was pending, and whether it hit chunks read ahead.
    pub(crate) fn cache_note(
        &self,
        id: BlobId,
        cell: &ChunkCell,
        off: u64,
        n: u64,
        access: Access,
        hint: Option<RuleLabel>,
    ) -> (Option<u64>, bool) {
        if n == 0 || (cell.holes.load(Ordering::SeqCst) == 0 && !cell.cached.load(Ordering::SeqCst))
        {
            return (None, false);
        }
        let prefetch = u64::from(self.cfg.read_cache.prefetch_chunks);
        let (touches, ahead) = {
            let st = cell.lock();
            let map = &st.map;
            let end = off.saturating_add(n).min(map.size);
            if off >= end {
                return (None, false);
            }
            let g = map.geometry;
            let count = map.count();
            let last = g.index(end - 1).min(count.saturating_sub(1));
            let mut touches = Vec::new();
            for i in g.index(off)..=last {
                let (a, b) = map.chunk_range(i);
                let (from, to) = (off.max(a) - a, end.min(b).max(a) - a);
                let in_l1 = map.l1.get(i) || map.dirty.get(i);
                touches.push(Touch::new(i, from, to, g.size, in_l1));
            }
            // From the chunk after the next one: the fill of a chunk has
            // the time the reader takes for a whole chunk.
            let mut ahead = Vec::new();
            if access.ahead {
                for i in last + 2..(last + 2 + prefetch).min(count) {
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
        let wall = SystemTime::now();
        let (noted, rule) = {
            let mut rc = lock(&self.read_cache);
            let rule = hint
                .or_else(|| rc.rule_of(id))
                .unwrap_or(RuleLabel::UNTRACKED);
            (rc.note(id, now, wall, access, &touches, &ahead, rule), rule)
        };
        if let Some(m) = &self.metrics {
            m.read_cache_read(rule, noted.hit, noted.miss, noted.ahead);
        }
        self.queue_cache_jobs(noted.jobs);
        (noted.outran, noted.ahead > 0)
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
            for j in dropped {
                self.cache_job_ended(&j, Some(CacheSkip::QueueFull));
            }
        }
    }

    /// The job `job` ended: its chunks are no longer pending. If it did not
    /// run (`skip`), it is counted, and the chunks a second read admitted
    /// are admitted again by their next read (`ReadCache::readmit`).
    fn cache_job_ended(&self, job: &CacheJob, skip: Option<CacheSkip>) {
        let now = self.episode_now();
        {
            let mut rc = lock(&self.read_cache);
            if skip.is_some() && job.class == Class::Reused {
                rc.readmit(job.id, &job.chunks, now);
            }
            rc.done(job.id, &job.chunks);
        }
        if let (Some(s), Some(m)) = (skip, &self.metrics) {
            m.read_cache_skipped(job.rule, s);
        }
    }

    /// Runs a fill of the read cache (a fetch worker), then punches what
    /// went over the budget.
    pub(crate) fn run_cache_job(&self, job: CacheJob) {
        let r = self.cache_fill(&job);
        let skip = match r {
            Ok(Fill::Skipped(s)) => Some(s),
            _ => None,
        };
        self.cache_job_ended(&job, skip);
        match r {
            Ok(Fill::Skipped(s)) => {
                debug!(
                    "tier: cache fill of blob {} skipped ({})",
                    job.id,
                    s.as_str()
                );
            }
            Ok(Fill::Done(0)) => {}
            Ok(Fill::Done(_)) => {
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
    /// `Fill::Skipped` for a fill that did not run for lack of room or a
    /// busy claim.
    fn cache_fill(&self, job: &CacheJob) -> Result<Fill> {
        let id = job.id;
        if !self.cache_on() || self.stopping() || self.open_count(id).writers > 0 {
            return Ok(Fill::Done(0));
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
            return Ok(Fill::Done(0));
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
                return Ok(Fill::Skipped(CacheSkip::NoRoom));
            }
            crate::CowInflight::new(self, bytes)
        };
        // Never waits for the claim: a fetch worker that waits holds up the
        // fetches and fills that need one. The chunks are read from L2
        // until their next read queues them again.
        let Some(claim) = self.try_claim(id) else {
            return Ok(Fill::Skipped(CacheSkip::Busy));
        };
        if !self.repair_one(id) {
            return Ok(Fill::Done(0));
        }
        if self.meta.blob(id)?.is_pinned() {
            return Ok(Fill::Done(0));
        }
        self.allow_reads(&claim);
        self.persist_unsaved(&cell)?;
        let (missing, empty, size) = {
            let st = cell.lock();
            (pick(&st), !st.map.l1.any(), st.map.size)
        };
        if missing.is_empty() {
            return Ok(Fill::Done(0));
        }
        let mut created = false;
        if empty {
            if cell.lock().map.dirty.any() {
                // A dirty chunk is in L1, whatever its bit says (see
                // `start_fetch`): never touch the file under it.
                return Ok(Fill::Done(0));
            }
            // An existing L1 file without any chunk (an eviction whose
            // delete failed, a fill that brought nothing, or a commit of
            // bits that a crash lost) is reused in place, never replaced:
            // handles may still have it open, and a writable state hands it
            // to its next writer. None of its bytes counts. Its length
            // stays: a writer that registered since may have changed it,
            // and the copies write whole chunks.
            if !self.l1.exists(id)? {
                self.create_sparse_l1(id, size)?;
                created = true;
            }
        }
        let mut done = BTreeSet::new();
        // Handles that read the blob from L2 move to its L1 file as soon as
        // it has a chunk, not only once the fill ends: a handle opened by
        // blob id must not read L2 while the file it would use has data.
        let mut moved = !empty;
        let mut marked = |_: u64| {
            if !moved {
                moved = true;
                self.fetch_gen.fetch_add(1, Ordering::SeqCst);
            }
        };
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
                &mut marked,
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
            // Under the claim the bits stay; the cell lock is never taken
            // under the retry list (a leaf).
            let any = cell.lock().map.l1.any();
            let mut retry = lock(&self.evict_retry);
            if any {
                // The file is in use now.
                retry.remove(&id);
            } else {
                // A file without any chunk: the evictor deletes it
                // (`retry_evict_deletes`).
                retry.insert(id);
            }
        }
        if filled.is_empty() {
            return r.map(|_| Fill::Done(0));
        }
        cell.cached.store(true, Ordering::SeqCst);
        {
            let wall = SystemTime::now();
            let mut rc = lock(&self.read_cache);
            for &(i, n) in &filled {
                rc.added(job, i, n, wall);
            }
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
        r.map(|_| Fill::Done(n))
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

    /// `punch_cache_for_space`, but only the cached chunks that no read hit
    /// since `before`: the first eviction stage calls it before it evicts
    /// a blob last accessed at `before`, so cached chunks are not kept
    /// over whole blobs that were read more recently.
    pub(crate) fn punch_cache_before(&self, before: SystemTime, target: i128, extra: u64) -> u64 {
        if !self.cache_on() {
            return 0;
        }
        self.punch_cache(Goal::Older {
            before,
            target,
            extra,
        })
    }

    fn punch_cache(&self, goal: Goal) -> u64 {
        let mut skip: HashSet<Key> = HashSet::new();
        let mut punched = 0;
        loop {
            // Off once L1 turned out not to punch holes.
            if self.stopping() || !self.cache_on() {
                break;
            }
            if let Goal::Space { target, extra } | Goal::Older { target, extra, .. } = goal {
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
                    Goal::Older { .. } => Vec::new(),
                };
                match goal {
                    Goal::Older { before, .. } => rc.victim_before(before, &skip),
                    _ => classes.into_iter().find_map(|c| rc.victim(c, &skip)),
                }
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

    /// 4 KiB in the middle of `chunk`.
    fn miss(chunk: u64) -> Touch {
        Touch::new(chunk, C / 2, C / 2 + 4096, C, false)
    }

    fn hit(chunk: u64) -> Touch {
        Touch::new(chunk, C / 2, C / 2 + 4096, C, true)
    }

    fn acc(run: u64) -> Access {
        Access {
            run,
            sequential: false,
            ahead: false,
        }
    }

    const ID: BlobId = BlobId(1);

    fn wall() -> SystemTime {
        SystemTime::now()
    }

    fn note(c: &mut ReadCache, at: Instant, a: Access, t: &[Touch], ahead: &[u64]) -> Noted {
        c.note(ID, at, wall(), a, t, ahead, RuleLabel::DEFAULT)
    }

    #[test]
    fn a_second_access_admits() {
        let mut c = rc();
        let t0 = Instant::now();
        let n = note(&mut c, t0, acc(1), &[miss(3)], &[]);
        assert!(n.jobs.is_empty());
        assert_eq!(n.miss, 4096);
        // The same run, or the same second: one access.
        let n = note(&mut c, t0 + CORRELATED * 2, acc(1), &[miss(3)], &[]);
        assert!(n.jobs.is_empty());
        let n = note(&mut c, t0, acc(2), &[miss(3)], &[]);
        assert!(n.jobs.is_empty());
        let n = note(&mut c, t0 + CORRELATED, acc(2), &[miss(3)], &[]);
        assert_eq!(n.jobs.len(), 1);
        assert_eq!(n.jobs[0].chunks, vec![3]);
        assert_eq!(n.jobs[0].class, Class::Reused);
        // Pending: no second job until it is done.
        let n = note(&mut c, t0 + CORRELATED * 3, acc(3), &[miss(3)], &[]);
        assert!(n.jobs.is_empty());
        c.done(ID, &[3]);
    }

    #[test]
    fn a_second_access_after_the_window_starts_over() {
        let mut c = ReadCache::new(Duration::from_secs(10));
        let t0 = Instant::now();
        note(&mut c, t0, acc(1), &[miss(0)], &[]);
        let late = t0 + Duration::from_secs(11);
        let n = note(&mut c, late, acc(2), &[miss(0)], &[]);
        assert!(n.jobs.is_empty());
        let n = note(&mut c, late + CORRELATED, acc(3), &[miss(0)], &[]);
        assert_eq!(n.jobs.len(), 1);
    }

    #[test]
    fn reads_of_other_parts_of_a_chunk_do_not_admit_it() {
        let mut c = rc();
        let t0 = Instant::now();
        let k = 16 << 10;
        // One reader takes the chunk in pieces of 100 KiB, slowly, each
        // read another run (a shared handle that other readers use in
        // between): no piece reads bytes read before.
        let mut off = 0;
        let mut at = t0;
        let mut run = 10;
        while off + 100 * 1024 <= C {
            let n = note(
                &mut c,
                at,
                acc(run),
                &[Touch::new(2, off, off + 100 * 1024, C, false)],
                &[],
            );
            assert!(n.jobs.is_empty(), "at {off}");
            off += 100 * 1024;
            at += CORRELATED;
            run += 1;
        }
        // A read of bytes read before, by another run and later, admits.
        let n = note(
            &mut c,
            at,
            acc(run),
            &[Touch::new(2, 3 * k, 3 * k + 4096, C, false)],
            &[],
        );
        assert_eq!(n.jobs.len(), 1);
    }

    /// The blocks `bits`.
    fn blocks(bits: &[u64]) -> Blocks {
        let mut m = [0; 4];
        for &b in bits {
            m[(b / 64) as usize] |= 1 << (b % 64);
        }
        m
    }

    #[test]
    fn touches_know_their_blocks() {
        let k = 16 << 10;
        assert_eq!(C / BLOCKS, k);
        assert_eq!(Touch::new(0, 0, 2 * k, C, false).blocks, blocks(&[0, 1]));
        // The edges of a read do not count.
        assert_eq!(
            Touch::new(0, k / 2, 3 * k + 1, C, false).blocks,
            blocks(&[1, 2])
        );
        // A read that covers no block whole counts the one it starts in.
        assert_eq!(
            Touch::new(0, 5 * k + 7, 5 * k + 100, C, false).blocks,
            blocks(&[5])
        );
        assert_eq!(
            Touch::new(0, 3 * k + 7, 4 * k + 100, C, false).blocks,
            blocks(&[3])
        );
        // Across the words of the set.
        assert_eq!(
            Touch::new(0, 63 * k, 66 * k, C, false).blocks,
            blocks(&[63, 64, 65])
        );
        assert_eq!(Touch::new(0, 0, C, C, false).blocks, [u64::MAX; 4]);
        // A short last chunk: blocks of the geometry's chunk size.
        let t = Touch::new(9, 0, 1000, C, false);
        assert_eq!(t.blocks, blocks(&[0]));
        assert_eq!(t.bytes, 1000);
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
        note(&mut c, t0, acc(5), &[miss(0)], &[]);
        let later = t0 + Duration::from_secs(5);
        let n = note(&mut c, later, seq, &[miss(0)], &[2, 3]);
        assert_eq!(n.jobs.len(), 1);
        assert_eq!(n.jobs[0].class, Class::Ahead);
        assert_eq!(n.jobs[0].chunks, vec![2, 3]);
        // Queued already.
        let n = note(&mut c, later, seq, &[miss(0)], &[2, 3, 4]);
        assert_eq!(n.jobs[0].chunks, vec![4]);
        assert_eq!(n.outran, None);
        // The reader reaches chunk 2 before its copy into L1 is done.
        let n = note(&mut c, later, seq, &[miss(2)], &[4, 5]);
        assert_eq!(n.outran, Some(2));
        assert_eq!(n.jobs[0].chunks, vec![5]);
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
        let ahead = job(vec![1, 2, 3], Class::Ahead, 7);
        c.added(&ahead, 1, C, wall());
        c.added(&ahead, 2, C, wall());
        c.added(&ahead, 3, C, wall());
        let reused = job(vec![5, 6], Class::Reused, 3);
        c.added(&reused, 5, C, wall());
        c.added(&reused, 6, C, wall());
        assert_eq!(c.bytes(Class::Ahead), 3 * C);
        assert_eq!(c.bytes(Class::Reused), 2 * C);
        let t0 = Instant::now();
        let none = HashSet::new();
        assert_eq!(c.victim(Class::Ahead, &none), Some((ID, 1)));
        // The stream that read chunk 3 ahead reads it: still read ahead,
        // and used up, so it is the first to go.
        let seq = Access {
            run: 7,
            sequential: true,
            ahead: true,
        };
        let n = note(&mut c, t0, seq, &[hit(3)], &[]);
        assert_eq!((n.hit, n.ahead), (4096, 4096));
        assert_eq!(c.class_of(ID, 3), Some(Class::Ahead));
        assert_eq!(c.victim(Class::Ahead, &none), Some((ID, 3)));
        // Another sequential stream: stays read ahead, at the end.
        let other = Access { run: 8, ..seq };
        note(&mut c, t0, other, &[hit(1)], &[]);
        assert_eq!(c.class_of(ID, 1), Some(Class::Ahead));
        let skip: HashSet<Key> = [(ID, 3)].into_iter().collect();
        assert_eq!(c.victim(Class::Ahead, &skip), Some((ID, 2)));
        // A read of another access: a first access, still read ahead.
        note(&mut c, t0, acc(9), &[hit(2)], &[]);
        assert_eq!(c.class_of(ID, 2), Some(Class::Ahead));
        // The same access again: still read ahead.
        note(&mut c, t0, acc(9), &[hit(2)], &[]);
        assert_eq!(c.class_of(ID, 2), Some(Class::Ahead));
        // A second access: reused.
        note(&mut c, t0 + CORRELATED, acc(11), &[hit(2)], &[]);
        assert_eq!(c.class_of(ID, 2), Some(Class::Reused));
        assert_eq!(c.bytes(Class::Reused), 3 * C);
        // LRU: 5 is oldest; a hit on 5 makes 6 the oldest.
        assert_eq!(c.victim(Class::Reused, &none), Some((ID, 5)));
        note(&mut c, t0, acc(10), &[hit(5)], &[]);
        assert_eq!(c.victim(Class::Reused, &none), Some((ID, 6)));
        let skip: HashSet<Key> = [(ID, 6)].into_iter().collect();
        assert_eq!(c.victim(Class::Reused, &skip), Some((ID, 2)));
        c.forget_blob(ID);
        assert_eq!(c.total(), 0);
        assert_eq!(c.chunks_of(ID), 0);
    }

    #[test]
    fn sequential_hits_leave_admitted_chunks_in_place() {
        let mut c = rc();
        let reused = CacheJob {
            id: ID,
            chunks: vec![5, 6],
            class: Class::Reused,
            run: 3,
            rule: RuleLabel::DEFAULT,
        };
        let old = SystemTime::UNIX_EPOCH + Duration::from_secs(100);
        c.added(&reused, 5, C, old);
        c.added(&reused, 6, C, old);
        let none = HashSet::new();
        let seq = Access {
            run: 7,
            sequential: true,
            ahead: true,
        };
        let t0 = Instant::now();
        let n = note(&mut c, t0, seq, &[hit(5)], &[]);
        assert_eq!(n.hit, 4096);
        assert_eq!(c.victim(Class::Reused, &none), Some((ID, 5)));
        let before = old + Duration::from_secs(1);
        assert_eq!(c.victim_before(before, &none), Some((ID, 5)));
        note(&mut c, t0, acc(8), &[hit(5)], &[]);
        assert_eq!(c.victim(Class::Reused, &none), Some((ID, 6)));
    }

    #[test]
    fn a_skipped_fill_admits_on_the_next_read() {
        let mut c = rc();
        let t0 = Instant::now();
        note(&mut c, t0, acc(1), &[miss(3)], &[]);
        let n = note(&mut c, t0 + CORRELATED, acc(2), &[miss(3)], &[]);
        assert_eq!(n.jobs[0].chunks, vec![3]);
        // The fill did not run.
        c.done(ID, &[3]);
        c.readmit(ID, &[3], t0 + CORRELATED);
        // Not sequential reads: they never admit.
        let seq = Access {
            run: 4,
            sequential: true,
            ahead: false,
        };
        assert!(note(&mut c, t0, seq, &[miss(3)], &[]).jobs.is_empty());
        // Any other read does, at once and of any block.
        let n = note(
            &mut c,
            t0 + CORRELATED,
            acc(2),
            &[Touch::new(3, 0, 4096, C, false)],
            &[],
        );
        assert_eq!(n.jobs.len(), 1);
        assert_eq!(n.jobs[0].chunks, vec![3]);
        c.done(ID, &[3]);
        // Once only.
        let n = note(&mut c, t0 + CORRELATED, acc(2), &[miss(3)], &[]);
        assert!(n.jobs.is_empty());
    }

    #[test]
    fn readmissions_end_with_the_window_of_the_first_read() {
        let window = Duration::from_secs(10);
        let mut c = ReadCache::new(window);
        let t0 = Instant::now();
        note(&mut c, t0, acc(1), &[miss(3)], &[]);
        // Admitted, and its fill skipped again and again (no room): each
        // read queues it again, until the window of the first read ends.
        let mut at = t0 + CORRELATED;
        let mut run = 2;
        while at <= t0 + window {
            let n = note(&mut c, at, acc(run), &[miss(3)], &[]);
            assert_eq!(n.jobs.len(), 1, "at {:?}", at - t0);
            c.readmit(ID, &[3], at);
            c.done(ID, &[3]);
            at += Duration::from_secs(1);
            run += 1;
        }
        // Past the window: a first read again.
        let n = note(&mut c, at, acc(run), &[miss(3)], &[]);
        assert!(n.jobs.is_empty());
        let n = note(
            &mut c,
            at + Duration::from_millis(10),
            acc(run + 1),
            &[miss(3)],
            &[],
        );
        assert!(n.jobs.is_empty());
    }

    /// Notes a read of `n` bytes at `off` of blob `ID`, none of it in L1.
    fn note_range(c: &mut ReadCache, at: Instant, a: Access, off: u64, n: u64) -> Noted {
        let mut touches = Vec::new();
        let mut pos = off;
        while pos < off + n {
            let i = pos / C;
            let to = (off + n).min((i + 1) * C);
            touches.push(Touch::new(i, pos - i * C, to - i * C, C, false));
            pos = to;
        }
        note(c, at, a, &touches, &[])
    }

    #[test]
    fn twenty_readers_through_one_handle_admit_nothing() {
        let mut c = rc();
        let mut t = SeqTrack::default();
        let mut next = 0;
        let mut new_run = || {
            next += 1;
            next
        };
        const READERS: u64 = 20;
        const REQ: u64 = 16 << 10;
        const CHECK: u64 = 128 << 10;
        // Each reader reads 8 MiB of a region of its own, 16 KiB at a
        // time; the readers take turns every 20 ms, so each of them reads
        // a chunk over more than a minute. A check of the whole file reads
        // it from its start, 128 KiB after each round of the readers.
        let mut offs: Vec<u64> = (0..READERS).map(|r| (1 << 30) + r * (64 << 20)).collect();
        let mut check = 0;
        let mut check_runs = HashSet::new();
        let mut now = Instant::now();
        for _ in 0..(8 << 20) / REQ {
            for (r, off) in offs.iter_mut().enumerate() {
                now += Duration::from_millis(20);
                let a = t.note(*off, REQ, now, &mut new_run);
                let n = note_range(&mut c, now, a, *off, REQ);
                assert!(n.jobs.is_empty(), "reader {r} at {off}");
                *off += REQ;
            }
            let a = t.note(check, CHECK, now, &mut new_run);
            check_runs.insert(a.run);
            check += CHECK;
            assert_eq!(a.sequential, check >= SEQ_TRIGGER, "check at {check}");
            let n = note_range(&mut c, now, a, check - CHECK, CHECK);
            assert!(n.jobs.is_empty(), "check at {check}");
        }
        assert_eq!(check_runs.len(), 1, "the check is one run");
        assert!(c.pending.is_empty());
    }

    #[test]
    fn victims_before_a_time_are_those_no_read_hit_since() {
        let mut c = rc();
        let job = |class| CacheJob {
            id: ID,
            chunks: vec![],
            class,
            run: 1,
            rule: RuleLabel::DEFAULT,
        };
        let t = |s| SystemTime::UNIX_EPOCH + Duration::from_secs(s);
        c.added(&job(Class::Reused), 0, C, t(100));
        c.added(&job(Class::Reused), 1, C, t(300));
        c.added(&job(Class::Ahead), 2, C, t(200));
        let none = HashSet::new();
        assert_eq!(c.victim_before(t(50), &none), None);
        // Read ahead first.
        assert_eq!(c.victim_before(t(250), &none), Some((ID, 2)));
        assert_eq!(c.victim_before(t(150), &none), Some((ID, 0)));
        let skip: HashSet<Key> = [(ID, 2)].into_iter().collect();
        assert_eq!(c.victim_before(t(250), &skip), Some((ID, 0)));
    }

    #[test]
    fn the_probation_map_is_bounded() {
        let mut c = rc();
        let t0 = Instant::now();
        for i in 0..(PROBATION_CAPACITY as u64 + 10) {
            note(&mut c, t0, acc(1), &[miss(i)], &[]);
        }
        assert_eq!(c.probation.len(), PROBATION_CAPACITY);
        // The oldest were dropped: a second read of chunk 0 is a first one.
        let n = note(&mut c, t0 + CORRELATED, acc(2), &[miss(0)], &[]);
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
        // A jump starts a new run; the first one goes on.
        let d = t.note(1 << 30, 4096, now, &mut new_run);
        assert_eq!(d.run, 2);
        assert!(!d.sequential);
        assert_eq!(t.note(off, 1 << 20, now, &mut new_run).run, 1);
        // The same bytes again at once: the same access; later: another.
        assert_eq!(t.note(1 << 30, 4096, now, &mut new_run).run, 2);
        let later = now + CORRELATED;
        assert_eq!(t.note(1 << 30, 4096, later, &mut new_run).run, 3);
    }

    #[test]
    fn readers_that_share_a_handle_keep_their_runs() {
        let mut t = SeqTrack::default();
        let mut next = 0;
        let mut new_run = || {
            next += 1;
            next
        };
        let mut now = Instant::now();
        // Four streams far apart, read in turns, 1 MiB each.
        let starts = [0u64, 1 << 30, 2 << 30, 3 << 30];
        let mut offs = starts;
        let mut seen = vec![Vec::new(); 4];
        for _ in 0..20 {
            for (i, off) in offs.iter_mut().enumerate() {
                now += Duration::from_millis(400);
                let a = t.note(*off, 1 << 20, now, &mut new_run);
                seen[i].push(a);
                *off += 1 << 20;
            }
        }
        for (i, s) in seen.iter().enumerate() {
            assert!(s.iter().all(|a| a.run == s[0].run), "stream {i}");
            assert!(s.last().unwrap().sequential, "stream {i}");
        }
        // A ninth stream takes the place of the one read least recently.
        for k in 0..STREAMS as u64 {
            t.note((10 + k) << 30, 4096, now, &mut new_run);
        }
        let a = t.note(offs[0], 1 << 20, now, &mut new_run);
        assert_ne!(a.run, seen[0][0].run);
    }

    #[test]
    fn outruns_in_a_row_pause_the_read_ahead() {
        let mut t = SeqTrack::default();
        let mut next = 0;
        let mut new_run = || {
            next += 1;
            next
        };
        let t0 = Instant::now();
        let mut off = 0;
        let mut a = t.note(off, SEQ_TRIGGER, t0, &mut new_run);
        off += SEQ_TRIGGER;
        assert!(a.ahead);
        // Several reads of one chunk count once; a hit starts over.
        for _ in 0..4 {
            t.feedback(a.run, Some(4), false, t0);
        }
        t.feedback(a.run, Some(5), false, t0);
        t.feedback(a.run, None, true, t0);
        t.feedback(a.run, Some(6), false, t0);
        t.feedback(a.run, Some(7), false, t0);
        a = t.note(off, 1 << 20, t0, &mut new_run);
        off += 1 << 20;
        assert!(a.ahead);
        t.feedback(a.run, Some(8), false, t0);
        a = t.note(off, 1 << 20, t0, &mut new_run);
        off += 1 << 20;
        assert!(a.sequential && !a.ahead, "paused");
        // Later it gets read-ahead again.
        let later = t0 + AHEAD_PAUSE;
        a = t.note(off, 1 << 20, later, &mut new_run);
        assert!(a.ahead);
        assert_eq!(a.run, 1);
    }
}
