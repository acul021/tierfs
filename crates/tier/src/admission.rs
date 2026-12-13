//! Read episodes and the admission rule for whole-blob fetches on reads.
//!
//! A read of a blob that is not in L1 is served from L2 by range. Whether it
//! also starts a fetch of the whole blob into L1 depends on the recent reads
//! of that blob, kept here per blob id:
//!
//! - An episode is a run of reads of one blob with gaps shorter than
//!   `episode_gap`. Opens and closes do not matter, only reads.
//! - A new episode that starts at most `admit_window` after the last read of
//!   the previous one admits the blob (reason `Episodes`).
//! - An episode that has read more than `admit_bytes` admits it (reason
//!   `Bytes`). The bytes of a read count before the read is served, capped
//!   at the blob size, so with `admit_bytes = 0` the first read admits.
//! - A blob that a pinned inode uses is admitted on its first read (reason
//!   `Pinned`).
//! - Without `whole` (`TierConfig::whole_fetch` off), only the last rule
//!   applies: the read cache keeps the chunks that are read again instead.
//!
//! The space checks come after this, in the engine. A blob they deny is not
//! asked about again for `episode_gap` (`Episodes::denied`), so a long
//! episode does not check the free space on every read.
//!
//! The map is bounded: when it holds more than `capacity` blobs, the one
//! read least recently is dropped. Its history is lost, which at worst
//! delays its admission. Only the L2 read path of the engine updates it.

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

use tierfs_core::BlobId;
use tierfs_metrics::RuleLabel;

/// The thresholds of the admission rule (see the module docs).
#[derive(Clone, Copy, Debug)]
pub(crate) struct AdmitRule {
    pub episode_gap: Duration,
    pub admit_window: Duration,
    pub admit_bytes: u64,
    /// The episode and byte rules apply (`TierConfig::whole_fetch`). Off,
    /// only pinned blobs are admitted.
    pub whole: bool,
}

/// Why a read admitted its blob.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Reason {
    Episodes,
    Bytes,
    Pinned,
}

/// What the engine looks up once per episode: the size and pinning of the
/// blob, and the metrics rule label of its reads.
#[derive(Clone, Copy, Debug)]
pub(crate) struct BlobInfo {
    pub size: u64,
    pub pinned: bool,
    pub rule: RuleLabel,
}

struct Entry {
    info: BlobInfo,
    /// The latest read.
    last_read: Instant,
    /// Bytes read in the current episode.
    bytes: u64,
    /// After a denial: no new admission before this time.
    retry_after: Option<Instant>,
    /// Position in the LRU order (see `Episodes::order`).
    tick: u64,
}

/// The outcome of [`Episodes::note`].
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Note {
    /// A new episode starts (or the blob is unknown): call again with the
    /// blob's info.
    NeedInfo,
    Done {
        rule: RuleLabel,
        size: u64,
        admit: Option<Reason>,
    },
}

/// Read episodes per blob, bounded by `capacity` entries.
pub(crate) struct Episodes {
    rule: AdmitRule,
    capacity: usize,
    map: HashMap<BlobId, Entry>,
    /// LRU order as `(tick, id)`, oldest first. An entry is current only if
    /// the map holds the same tick for the id; stale ones are skipped when
    /// popped, and the queue is rebuilt from the map when it grows past
    /// twice the capacity.
    order: VecDeque<(u64, BlobId)>,
    next_tick: u64,
}

impl Episodes {
    pub(crate) fn new(rule: AdmitRule, capacity: usize) -> Self {
        Episodes {
            rule,
            capacity: capacity.max(1),
            map: HashMap::new(),
            order: VecDeque::new(),
            next_tick: 0,
        }
    }

    /// Records a read of `len` bytes at `off` of blob `id` at time `now`,
    /// and says whether it admits the blob. Returns `NeedInfo` without
    /// changing anything when the read starts a new episode and `info` is
    /// `None`: the caller looks the blob up (without holding the lock of
    /// this map) and calls again.
    pub(crate) fn note(
        &mut self,
        id: BlobId,
        now: Instant,
        off: u64,
        len: u64,
        info: Option<BlobInfo>,
    ) -> Note {
        let rule = self.rule;
        let (second, new) = match self.map.get(&id) {
            None => (false, true),
            Some(e) => {
                let since = now.saturating_duration_since(e.last_read);
                let new = since >= rule.episode_gap;
                (new && since <= rule.admit_window, new)
            }
        };
        if new && info.is_none() {
            return Note::NeedInfo;
        }
        let tick = self.next_tick;
        self.next_tick += 1;
        let e = self.map.entry(id).or_insert_with(|| Entry {
            info: info.unwrap_or(BlobInfo {
                size: 0,
                pinned: false,
                rule: RuleLabel::DEFAULT,
            }),
            last_read: now,
            bytes: 0,
            retry_after: None,
            tick,
        });
        if new {
            if let Some(info) = info {
                e.info = info;
            }
            e.bytes = 0;
        }
        let len = len.min(e.info.size.saturating_sub(off));
        e.bytes = e.bytes.saturating_add(len);
        if now > e.last_read {
            e.last_read = now;
        }
        e.tick = tick;
        let mut admit = if e.info.pinned {
            Some(Reason::Pinned)
        } else if !rule.whole {
            None
        } else if second {
            Some(Reason::Episodes)
        } else if e.bytes > rule.admit_bytes {
            Some(Reason::Bytes)
        } else {
            None
        };
        if e.retry_after.is_some_and(|t| now < t) {
            admit = None;
        }
        let out = Note::Done {
            rule: e.info.rule,
            size: e.info.size,
            admit,
        };
        self.order.push_back((tick, id));
        self.trim();
        out
    }

    /// The blob was admitted: forget it. If its fetch fails, the next read
    /// starts over with a fresh episode.
    pub(crate) fn admitted(&mut self, id: BlobId) {
        self.map.remove(&id);
    }

    /// The space checks denied the blob: no new admission for
    /// `episode_gap`.
    pub(crate) fn denied(&mut self, id: BlobId, now: Instant) {
        if let Some(e) = self.map.get_mut(&id) {
            e.retry_after = Some(now + self.rule.episode_gap);
        }
    }

    /// The rule label of the reads of `id`, if the map has the blob.
    pub(crate) fn rule_of(&self, id: BlobId) -> Option<RuleLabel> {
        self.map.get(&id).map(|e| e.info.rule)
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.map.len()
    }

    #[cfg(test)]
    pub(crate) fn contains(&self, id: BlobId) -> bool {
        self.map.contains_key(&id)
    }

    /// Drops the least recently read entries beyond the capacity, and
    /// rebuilds the order queue when stale entries pile up.
    fn trim(&mut self) {
        while self.map.len() > self.capacity {
            let Some((tick, id)) = self.order.pop_front() else {
                break;
            };
            if self.map.get(&id).is_some_and(|e| e.tick == tick) {
                self.map.remove(&id);
            }
        }
        if self.order.len() > 2 * self.capacity + 16 {
            let mut v: Vec<(u64, BlobId)> = self.map.iter().map(|(id, e)| (e.tick, *id)).collect();
            v.sort_unstable();
            self.order = v.into();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GAP: Duration = Duration::from_secs(60);
    const WINDOW: Duration = Duration::from_secs(1800);
    const MIB: u64 = 1 << 20;

    fn eps(capacity: usize) -> Episodes {
        Episodes::new(
            AdmitRule {
                episode_gap: GAP,
                admit_window: WINDOW,
                admit_bytes: 64 * MIB,
                whole: true,
            },
            capacity,
        )
    }

    fn info(size: u64) -> BlobInfo {
        BlobInfo {
            size,
            pinned: false,
            rule: RuleLabel::DEFAULT,
        }
    }

    /// Notes a read, supplying the info when asked.
    fn read(e: &mut Episodes, id: u128, now: Instant, off: u64, len: u64) -> Option<Reason> {
        let id = BlobId(id);
        let n = match e.note(id, now, off, len, None) {
            Note::NeedInfo => e.note(id, now, off, len, Some(info(1 << 30))),
            n => n,
        };
        match n {
            Note::Done { admit, .. } => admit,
            Note::NeedInfo => panic!("asked for info twice"),
        }
    }

    #[test]
    fn single_small_episode_does_not_admit() {
        let mut e = eps(10);
        let t0 = Instant::now();
        for i in 0..100 {
            let t = t0 + Duration::from_secs(i);
            assert_eq!(read(&mut e, 1, t, i * MIB / 2, MIB / 2), None);
        }
    }

    #[test]
    fn reads_within_the_gap_are_one_episode() {
        let mut e = eps(10);
        let t0 = Instant::now();
        // 59 s apart: one episode, never a second one.
        for i in 0..20 {
            let t = t0 + Duration::from_secs(59 * i);
            assert_eq!(read(&mut e, 1, t, 0, 4096), None);
        }
    }

    #[test]
    fn second_episode_within_the_window_admits() {
        let mut e = eps(10);
        let t0 = Instant::now();
        assert_eq!(read(&mut e, 1, t0, 0, 4096), None);
        assert_eq!(read(&mut e, 1, t0 + GAP, 0, 4096), Some(Reason::Episodes));
    }

    #[test]
    fn second_episode_after_the_window_does_not_admit() {
        let mut e = eps(10);
        let t0 = Instant::now();
        assert_eq!(read(&mut e, 1, t0, 0, 4096), None);
        let t1 = t0 + WINDOW + Duration::from_secs(1);
        assert_eq!(read(&mut e, 1, t1, 0, 4096), None);
        // The window counts from the end of the previous episode.
        assert_eq!(read(&mut e, 1, t1 + GAP, 0, 4096), Some(Reason::Episodes));
    }

    #[test]
    fn long_episode_admits_past_the_byte_limit() {
        let mut e = eps(10);
        let t0 = Instant::now();
        let mut admitted = None;
        for i in 0..100u64 {
            let t = t0 + Duration::from_millis(10 * i);
            if let Some(r) = read(&mut e, 1, t, i * MIB, MIB) {
                admitted = Some((i, r));
                break;
            }
        }
        // 65 reads of 1 MiB are more than 64 MiB.
        assert_eq!(admitted, Some((64, Reason::Bytes)));
    }

    #[test]
    fn bytes_are_capped_at_the_blob_size() {
        let mut e = Episodes::new(
            AdmitRule {
                episode_gap: GAP,
                admit_window: WINDOW,
                admit_bytes: 100,
                whole: true,
            },
            10,
        );
        let t0 = Instant::now();
        let id = BlobId(1);
        assert_eq!(e.note(id, t0, 0, 1 << 20, None), Note::NeedInfo);
        // A 1 MiB read of a 100-byte blob counts 100 bytes: not more than
        // the limit.
        let n = e.note(id, t0, 0, 1 << 20, Some(info(100)));
        assert!(matches!(n, Note::Done { admit: None, .. }), "{n:?}");
    }

    #[test]
    fn pinned_blobs_are_admitted_at_once() {
        let mut e = eps(10);
        let t0 = Instant::now();
        let id = BlobId(1);
        let pinned = BlobInfo {
            pinned: true,
            ..info(1 << 30)
        };
        assert_eq!(e.note(id, t0, 0, 1, None), Note::NeedInfo);
        let n = e.note(id, t0, 0, 1, Some(pinned));
        assert!(matches!(
            n,
            Note::Done {
                admit: Some(Reason::Pinned),
                ..
            }
        ));
    }

    #[test]
    fn a_denial_holds_back_for_one_gap() {
        let mut e = eps(10);
        let t0 = Instant::now();
        let id = 1;
        assert_eq!(read(&mut e, id, t0, 0, 65 * MIB), Some(Reason::Bytes));
        e.denied(BlobId(id), t0);
        let t1 = t0 + Duration::from_secs(1);
        assert_eq!(read(&mut e, id, t1, 0, MIB), None);
        let t2 = t0 + Duration::from_secs(59);
        assert_eq!(read(&mut e, id, t2, 0, MIB), None);
        let t3 = t0 + GAP + Duration::from_secs(1);
        assert_eq!(read(&mut e, id, t3, 0, MIB), Some(Reason::Bytes));
    }

    #[test]
    fn without_whole_fetches_only_pinned_blobs_are_admitted() {
        let mut e = Episodes::new(
            AdmitRule {
                whole: false,
                ..eps(1).rule
            },
            10,
        );
        let t0 = Instant::now();
        assert_eq!(read(&mut e, 1, t0, 0, 65 * MIB), None);
        assert_eq!(read(&mut e, 1, t0 + GAP, 0, 4096), None);
        let id = BlobId(2);
        assert_eq!(e.note(id, t0, 0, 1, None), Note::NeedInfo);
        let pinned = BlobInfo {
            pinned: true,
            ..info(1 << 30)
        };
        assert!(matches!(
            e.note(id, t0, 0, 1, Some(pinned)),
            Note::Done {
                admit: Some(Reason::Pinned),
                ..
            }
        ));
    }

    #[test]
    fn admitted_blobs_start_over() {
        let mut e = eps(10);
        let t0 = Instant::now();
        assert_eq!(read(&mut e, 1, t0, 0, 65 * MIB), Some(Reason::Bytes));
        e.admitted(BlobId(1));
        assert_eq!(e.len(), 0);
        assert_eq!(read(&mut e, 1, t0, 0, MIB), None);
    }

    #[test]
    fn the_map_drops_the_least_recently_read_blob() {
        let mut e = eps(3);
        let t0 = Instant::now();
        for id in 1..=3 {
            read(&mut e, id, t0, 0, 1);
        }
        // Blob 1 is read again, so 2 is the oldest when 4 comes.
        read(&mut e, 1, t0, 0, 1);
        read(&mut e, 4, t0, 0, 1);
        assert_eq!(e.len(), 3);
        assert!(e.contains(BlobId(1)));
        assert!(!e.contains(BlobId(2)));
        assert!(e.contains(BlobId(3)));
        assert!(e.contains(BlobId(4)));
        // Many reads of the same blobs keep the queue bounded.
        for i in 0..10_000u64 {
            read(&mut e, 1 + u128::from(i % 3), t0, 0, 1);
        }
        assert!(e.order.len() <= 2 * 3 + 16 + 1);
        assert_eq!(e.len(), 3);
    }
}
