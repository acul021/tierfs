//! Per-blob read coverage while a blob sits in L1.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tierfs_core::BlobId;

use crate::RuleLabel;

/// Granularity of the coverage bitmap: one bit covers 4 MiB of a blob.
pub const GRANULE: u64 = 4 << 20;

/// Largest blob size the tracker records (16 TiB, a 512 KiB bitmap). Larger
/// sizes are clamped to it, so a bogus size cannot allocate unbounded
/// memory; bytes past it count as neither read nor unread.
pub const MAX_TRACKED_SIZE: u64 = 16 << 40;

/// How a blob came to be resident in L1. Recorded on the tracker entry and
/// used as the `origin` label of the coverage metrics.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Origin {
    /// Created or written through the filesystem.
    Written,
    /// Fetched from L2.
    Fetched,
    /// Found in L1 at startup; how it got there is unknown.
    Restored,
}

impl Origin {
    pub const ALL: [Origin; 3] = [Origin::Written, Origin::Fetched, Origin::Restored];

    pub fn as_str(self) -> &'static str {
        match self {
            Origin::Written => "written",
            Origin::Fetched => "fetched",
            Origin::Restored => "restored",
        }
    }
}

/// Coverage of a blob at eviction, returned by [`CoverageTracker::on_evict`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Coverage {
    /// Bytes of the blob in granules that were read.
    pub read_bytes: u64,
    /// Size of the blob as last reported to the tracker.
    pub size: u64,
    pub origin: Origin,
    /// The config rule the blob was labelled with when tracking started.
    pub rule: RuleLabel,
    /// Time since the blob became resident in L1 (creation, completed
    /// fetch, or startup for restored blobs).
    pub resident: Duration,
}

/// Granule bits. Blobs of up to 64 granules (256 MiB) keep them inline.
enum Bits {
    Inline(u64),
    Heap(Vec<u64>),
}

impl Bits {
    fn words(&self) -> &[u64] {
        match self {
            Bits::Inline(w) => std::slice::from_ref(w),
            Bits::Heap(v) => v,
        }
    }

    fn words_mut(&mut self) -> &mut [u64] {
        match self {
            Bits::Inline(w) => std::slice::from_mut(w),
            Bits::Heap(v) => v,
        }
    }

    /// Resizes to `granules` bits, keeping the bits that remain and clearing
    /// the ones past the end, so a later grow starts unread.
    fn resize(&mut self, granules: u64) {
        let words = granules.div_ceil(64) as usize;
        if words <= 1 {
            let first = self.words().first().copied().unwrap_or(0);
            *self = Bits::Inline(first);
        } else {
            let mut v = match std::mem::replace(self, Bits::Inline(0)) {
                Bits::Inline(w) => vec![w],
                Bits::Heap(v) => v,
            };
            v.resize(words, 0);
            *self = Bits::Heap(v);
        }
        let tail = granules % 64;
        let mask = if granules == 0 {
            0
        } else if tail == 0 {
            u64::MAX
        } else {
            (1u64 << tail) - 1
        };
        if let Some(last) = self.words_mut().last_mut() {
            *last &= mask;
        }
    }
}

/// Bitmap of the granules of one blob that were read.
struct Entry {
    size: u64,
    origin: Origin,
    rule: RuleLabel,
    /// Start of the L1 residency.
    since: Instant,
    bits: Bits,
}

impl Entry {
    fn new(size: u64, origin: Origin, rule: RuleLabel) -> Self {
        let mut e = Entry {
            size: 0,
            origin,
            rule,
            since: Instant::now(),
            bits: Bits::Inline(0),
        };
        e.resize(size);
        e
    }

    fn resize(&mut self, size: u64) {
        let size = size.min(MAX_TRACKED_SIZE);
        self.bits.resize(size.div_ceil(GRANULE));
        self.size = size;
    }

    fn mark(&mut self, off: u64, len: u64) {
        let end = off.saturating_add(len).min(self.size);
        if off >= end {
            return;
        }
        let first = off / GRANULE;
        let last = (end - 1) / GRANULE;
        let words = self.bits.words_mut();
        for g in first..=last {
            words[(g / 64) as usize] |= 1u64 << (g % 64);
        }
    }

    /// Bytes of the blob that lie in granules that were read. The last
    /// granule counts only the bytes up to the end of the blob.
    fn read_bytes(&self) -> u64 {
        let mut total = 0;
        for (w, word) in self.bits.words().iter().enumerate() {
            let mut word = *word;
            while word != 0 {
                let bit = u64::from(word.trailing_zeros());
                word &= word - 1;
                let start = (w as u64 * 64 + bit) * GRANULE;
                total += GRANULE.min(self.size.saturating_sub(start));
            }
        }
        total
    }
}

/// Tracks which parts of each L1-resident blob were read, at 4 MiB
/// granularity. Memory use is one bit per 4 MiB of resident blob plus one
/// map entry per blob. Entries exist only between `on_l1_resident` and
/// `on_evict` or `forget`.
///
/// A read that touches any byte of a granule marks the whole granule as
/// read, so coverage is an upper bound of the bytes actually read.
#[derive(Default)]
pub struct CoverageTracker {
    blobs: Mutex<HashMap<BlobId, Entry>>,
}

impl CoverageTracker {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<BlobId, Entry>> {
        // The map holds plain data, so a panic in another thread cannot
        // leave it in a state worse than a missed update.
        self.blobs.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The blob has (or is getting) a complete copy of `size` bytes in L1.
    /// Report a size only after the write or `set_len` that produced it
    /// succeeded. Sizes above [`MAX_TRACKED_SIZE`] are clamped.
    /// Calling this again for a tracked blob changes its size (after a write
    /// grew or truncated it), keeps the coverage of the granules that
    /// remain, and keeps the origin and rule of the first call.
    pub fn on_l1_resident(&self, id: BlobId, size: u64, origin: Origin, rule: RuleLabel) {
        let mut blobs = self.lock();
        match blobs.get_mut(&id) {
            Some(e) => e.resize(size),
            None => {
                blobs.insert(id, Entry::new(size, origin, rule));
            }
        }
    }

    /// Resizes the entry of `id` if there is one (and, with `origin` given,
    /// if it has that origin). Returns false if nothing was resized, so the
    /// caller can resolve a rule and start an entry outside this lock.
    pub fn resize_tracked(&self, id: BlobId, size: u64, origin: Option<Origin>) -> bool {
        match self.lock().get_mut(&id) {
            Some(e) if origin.is_none_or(|o| o == e.origin) => {
                e.resize(size);
                true
            }
            _ => false,
        }
    }

    /// Changes the rule of a tracked blob. Returns false if it is not
    /// tracked.
    pub fn set_rule(&self, id: BlobId, rule: RuleLabel) -> bool {
        match self.lock().get_mut(&id) {
            Some(e) => {
                e.rule = rule;
                true
            }
            None => false,
        }
    }

    /// The rule of a tracked blob.
    pub fn rule_of(&self, id: BlobId) -> Option<RuleLabel> {
        self.lock().get(&id).map(|e| e.rule)
    }

    /// Restarts the residency clock of a tracked blob, e.g. when the fetch
    /// that started its entry completes.
    pub fn restart_residency(&self, id: BlobId, now: Instant) {
        if let Some(e) = self.lock().get_mut(&id) {
            e.since = now;
        }
    }

    /// Number of tracked blobs and their bytes, per rule.
    pub fn by_rule(&self) -> HashMap<RuleLabel, (u64, u64)> {
        let mut out: HashMap<RuleLabel, (u64, u64)> = HashMap::new();
        for e in self.lock().values() {
            let v = out.entry(e.rule).or_default();
            v.0 += 1;
            v.1 += e.size;
        }
        out
    }

    /// Starts tracking the blob with `origin`. An existing entry with the
    /// same origin is kept and only resized (its read bits stay), so the
    /// call is idempotent. An entry with another origin is replaced by a
    /// fresh one (its origin and read bits are dropped).
    pub fn start(&self, id: BlobId, size: u64, origin: Origin, rule: RuleLabel) {
        let mut blobs = self.lock();
        match blobs.get_mut(&id) {
            Some(e) if e.origin == origin => e.resize(size),
            _ => {
                blobs.insert(id, Entry::new(size, origin, rule));
            }
        }
    }

    /// Records a read of `len` bytes at `off` and returns the rule of the
    /// blob. Ignored (returning `None`) for blobs that are not tracked.
    /// Bytes past the tracked size are ignored.
    pub fn on_read(&self, id: BlobId, off: u64, len: u64) -> Option<RuleLabel> {
        self.lock().get_mut(&id).map(|e| {
            e.mark(off, len);
            e.rule
        })
    }

    /// Stops tracking the blob and returns its coverage, or `None` if the
    /// blob was not tracked.
    pub fn on_evict(&self, id: BlobId) -> Option<Coverage> {
        self.on_evict_at(id, Instant::now())
    }

    pub(crate) fn on_evict_at(&self, id: BlobId, now: Instant) -> Option<Coverage> {
        self.lock().remove(&id).map(|e| Coverage {
            read_bytes: e.read_bytes(),
            size: e.size,
            origin: e.origin,
            rule: e.rule,
            resident: now.saturating_duration_since(e.since),
        })
    }

    /// Drops the entry of a blob without reporting it, e.g. when the blob
    /// was deleted or its fetch failed.
    pub fn forget(&self, id: BlobId) {
        self.lock().remove(&id);
    }

    /// Number of tracked blobs.
    pub fn len(&self) -> usize {
        self.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Origin::Written;

    fn ev(t: &CoverageTracker) -> (u64, u64) {
        t.on_evict(ID).map_or((0, 0), |c| (c.read_bytes, c.size))
    }

    const MIB: u64 = 1 << 20;
    const ID: BlobId = BlobId(7);
    const R: RuleLabel = RuleLabel::DEFAULT;

    #[test]
    fn untracked_blob() {
        let t = CoverageTracker::new();
        t.on_read(ID, 0, 100);
        assert_eq!(t.on_evict(ID), None);
        assert!(t.is_empty());
    }

    #[test]
    fn unread_blob() {
        let t = CoverageTracker::new();
        t.on_l1_resident(ID, 100 * MIB, Written, R);
        assert_eq!(ev(&t), (0, 100 * MIB));
    }

    #[test]
    fn small_blob_counts_its_size_not_the_granule() {
        let t = CoverageTracker::new();
        t.on_l1_resident(ID, 1000, Written, R);
        t.on_read(ID, 10, 1);
        assert_eq!(ev(&t), (1000, 1000));
    }

    #[test]
    fn empty_blob() {
        let t = CoverageTracker::new();
        t.on_l1_resident(ID, 0, Written, R);
        t.on_read(ID, 0, 4096);
        assert_eq!(ev(&t), (0, 0));
    }

    #[test]
    fn overlapping_reads_count_once() {
        let t = CoverageTracker::new();
        t.on_l1_resident(ID, 40 * MIB, Written, R);
        t.on_read(ID, 0, MIB);
        t.on_read(ID, MIB / 2, MIB);
        t.on_read(ID, 0, 4 * MIB);
        assert_eq!(ev(&t), (4 * MIB, 40 * MIB));
    }

    #[test]
    fn read_across_granule_boundary_marks_both() {
        let t = CoverageTracker::new();
        t.on_l1_resident(ID, 40 * MIB, Written, R);
        t.on_read(ID, 4 * MIB - 1, 2);
        assert_eq!(ev(&t), (8 * MIB, 40 * MIB));
    }

    #[test]
    fn read_ending_on_boundary_marks_one() {
        let t = CoverageTracker::new();
        t.on_l1_resident(ID, 40 * MIB, Written, R);
        t.on_read(ID, 4 * MIB, 4 * MIB);
        assert_eq!(ev(&t), (4 * MIB, 40 * MIB));
    }

    #[test]
    fn partial_last_granule() {
        let t = CoverageTracker::new();
        t.on_l1_resident(ID, 10 * MIB, Written, R);
        t.on_read(ID, 9 * MIB, 10 * MIB);
        // Granule 2 holds bytes 8 MiB..10 MiB.
        assert_eq!(ev(&t), (2 * MIB, 10 * MIB));
    }

    #[test]
    fn read_past_end_is_ignored() {
        let t = CoverageTracker::new();
        t.on_l1_resident(ID, 10 * MIB, Written, R);
        t.on_read(ID, 10 * MIB, MIB);
        t.on_read(ID, u64::MAX - 5, 100);
        assert_eq!(ev(&t), (0, 10 * MIB));
    }

    #[test]
    fn many_granules_across_words() {
        let t = CoverageTracker::new();
        let size = 200 * GRANULE;
        t.on_l1_resident(ID, size, Written, R);
        t.on_read(ID, 63 * GRANULE, 2 * GRANULE);
        t.on_read(ID, 199 * GRANULE, GRANULE);
        assert_eq!(ev(&t), (3 * GRANULE, size));
    }

    #[test]
    fn full_read() {
        let t = CoverageTracker::new();
        let size = 17 * MIB + 3;
        t.on_l1_resident(ID, size, Written, R);
        t.on_read(ID, 0, size);
        assert_eq!(ev(&t), (size, size));
    }

    #[test]
    fn resize_keeps_remaining_bits_and_clears_dropped_ones() {
        let t = CoverageTracker::new();
        t.on_l1_resident(ID, 12 * MIB, Written, R);
        t.on_read(ID, 0, 1);
        t.on_read(ID, 8 * MIB, 1);
        // Shrink to one granule, then grow again: granule 2 must be unread.
        t.on_l1_resident(ID, 4 * MIB, Written, R);
        t.on_l1_resident(ID, 12 * MIB, Written, R);
        assert_eq!(ev(&t), (4 * MIB, 12 * MIB));
    }

    #[test]
    fn forget_drops_entry() {
        let t = CoverageTracker::new();
        t.on_l1_resident(ID, MIB, Written, R);
        t.on_l1_resident(BlobId(8), MIB, Written, R);
        t.forget(ID);
        assert_eq!(t.len(), 1);
        assert_eq!(t.on_evict(ID), None);
    }

    #[test]
    fn empty_blob_is_tracked() {
        let t = CoverageTracker::new();
        t.on_l1_resident(ID, 0, Written, R);
        let c = t.on_evict(ID).expect("tracked");
        assert_eq!((c.read_bytes, c.size, c.origin), (0, 0, Written));
    }

    #[test]
    fn origin_of_first_call_is_kept() {
        let t = CoverageTracker::new();
        t.on_l1_resident(ID, MIB, Origin::Fetched, R);
        t.on_l1_resident(ID, 2 * MIB, Written, R);
        let c = t.on_evict(ID).expect("tracked");
        assert_eq!((c.origin, c.size), (Origin::Fetched, 2 * MIB));
    }

    #[test]
    fn inline_to_heap_and_back() {
        let t = CoverageTracker::new();
        // 64 granules fit inline, 65 do not.
        t.on_l1_resident(ID, 64 * GRANULE, Written, R);
        t.on_read(ID, 63 * GRANULE, 1);
        t.on_l1_resident(ID, 65 * GRANULE, Written, R);
        t.on_read(ID, 64 * GRANULE, 1);
        assert_eq!(t.lock().get(&ID).map(|e| e.bits.words().len()), Some(2));
        t.on_l1_resident(ID, 64 * GRANULE, Written, R);
        assert_eq!(t.lock().get(&ID).map(|e| e.bits.words().len()), Some(1));
        t.on_l1_resident(ID, 65 * GRANULE, Written, R);
        assert_eq!(ev(&t), (GRANULE, 65 * GRANULE));
    }

    #[test]
    fn start_replaces_entry() {
        let t = CoverageTracker::new();
        t.on_l1_resident(ID, 8 * MIB, Written, R);
        t.on_read(ID, 0, 1);
        t.start(ID, 8 * MIB, Origin::Fetched, R);
        let c = t.on_evict(ID).expect("tracked");
        assert_eq!(
            (c.read_bytes, c.size, c.origin),
            (0, 8 * MIB, Origin::Fetched)
        );
    }

    #[test]
    fn size_is_capped() {
        let t = CoverageTracker::new();
        t.on_l1_resident(ID, u64::MAX, Written, R);
        t.on_read(ID, MAX_TRACKED_SIZE - 1, 100);
        t.on_read(ID, u64::MAX - 10, 10);
        let words = t.lock().get(&ID).map(|e| e.bits.words().len());
        assert_eq!(words, Some((MAX_TRACKED_SIZE / GRANULE / 64) as usize));
        assert_eq!(ev(&t), (GRANULE, MAX_TRACKED_SIZE));
    }

    #[test]
    fn rule_residency_and_per_rule_totals() {
        let t = CoverageTracker::new();
        let other = RuleLabel::UNTRACKED;
        let t0 = Instant::now();
        t.on_l1_resident(ID, MIB, Written, R);
        t.on_l1_resident(BlobId(8), 2 * MIB, Written, other);
        t.on_l1_resident(BlobId(9), 3 * MIB, Written, other);
        assert!(!t.resize_tracked(BlobId(10), 1, None));
        assert!(!t.resize_tracked(ID, 1, Some(Origin::Fetched)));
        assert!(t.resize_tracked(ID, 4 * MIB, Some(Written)));
        assert_eq!(t.on_read(ID, 0, 1), Some(R));
        assert_eq!(t.on_read(BlobId(10), 0, 1), None);
        assert_eq!(t.rule_of(BlobId(8)), Some(other));
        let by = t.by_rule();
        assert_eq!(by[&R], (1, 4 * MIB));
        assert_eq!(by[&other], (2, 5 * MIB));
        t.restart_residency(ID, t0 + Duration::from_secs(10));
        let c = t
            .on_evict_at(ID, t0 + Duration::from_secs(25))
            .expect("tracked");
        assert_eq!((c.rule, c.resident), (R, Duration::from_secs(15)));
    }

    #[test]
    fn start_with_same_origin_keeps_bits() {
        let t = CoverageTracker::new();
        t.start(ID, 8 * MIB, Origin::Fetched, R);
        t.on_read(ID, 0, 1);
        t.start(ID, 12 * MIB, Origin::Fetched, R);
        let c = t.on_evict(ID).expect("tracked");
        assert_eq!(
            (c.read_bytes, c.size, c.origin),
            (4 * MIB, 12 * MIB, Origin::Fetched)
        );
    }
}
