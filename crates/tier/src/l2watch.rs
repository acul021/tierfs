//! Failures of L2 made visible. The engine wraps its L2 store in
//! [`Watched`]: every call into L2 that fails counts once in
//! `tierfs_l2_errors_total{op, errno}` and goes to [`ErrorLog`], which
//! logs the first failure of each blob and then at most one summary line
//! a minute, and one line when L2 answers again.
//!
//! Outcomes the engine expects are not failures: `NotFound` from an open
//! or a lookup (L2 has no file for an empty blob, and a delete can race an
//! open), `NotFound` from a delete, and `Unsupported` from any call (a
//! filesystem without hole punching). Cancelled copies stop in the engine
//! between two calls into L2, so they never reach the wrapper. An
//! operation the engine retries counts each failed attempt.
//!
//! The error goes back to the caller unchanged, so readers still get the
//! kernel's errno (`EHOSTDOWN` from a CIFS mount whose server is gone).

use std::collections::HashSet;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tierfs_core::{BlobFile, BlobId, BlobStore, Error, Result, Space};
use tierfs_metrics::{L2Op, Metrics};

use crate::lock;

/// Most blobs whose first failure an episode logs one by one. Failures of
/// further blobs only go into the summary lines. Also bounds the set of
/// blobs a summary counts. About 40 bytes per entry.
pub(crate) const LOGGED_BLOBS: usize = 1024;
/// Least time between two summary lines, and from the first failure of an
/// episode to its first summary.
pub(crate) const SUMMARY_EVERY: Duration = Duration::from_secs(60);
/// How long L2 must answer without a failure before the episode ends with
/// the recovery line.
pub(crate) const QUIET: Duration = Duration::from_secs(60);

/// A number of blobs from a set capped at [`LOGGED_BLOBS`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Blobs(pub(crate) usize);

impl fmt::Display for Blobs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = if self.0 == 1 { "" } else { "s" };
        if self.0 >= LOGGED_BLOBS {
            write!(f, "at least {} blob{s}", self.0)
        } else {
            write!(f, "{} blob{s}", self.0)
        }
    }
}

/// A line [`ErrorLog`] wants written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Note {
    /// The failure at hand is the first of its blob in this episode.
    First,
    /// `failures` failures on `blobs` (only those with a blob id) were held
    /// back in the last `over`, since the last summary or the start of the
    /// episode.
    Summary {
        failures: u64,
        blobs: Blobs,
        over: Duration,
    },
    /// L2 answers again: the episode had `failures` failures on `blobs`
    /// from its first to its last failure, `lasted` apart.
    Recovered {
        failures: u64,
        blobs: Blobs,
        lasted: Duration,
    },
}

/// The state of the rate-limited log of L2 failures. An episode starts
/// with a failure and ends when L2 answered a call and [`QUIET`] passed
/// since the last failure. Memory stays below two sets of
/// [`LOGGED_BLOBS`] ids. The caller passes the time, so tests need no
/// clock.
#[derive(Debug, Default)]
pub(crate) struct ErrorLog {
    /// Blobs whose first failure of the episode was logged.
    logged: HashSet<BlobId>,
    /// Blobs of the failures held back since the last summary.
    held_blobs: HashSet<BlobId>,
    /// Failures held back since the last summary.
    held: u64,
    /// Failures in the episode.
    failures: u64,
    /// First and last failure of the episode; `None` outside one.
    started: Option<Instant>,
    last_failure: Option<Instant>,
    last_summary: Option<Instant>,
}

impl ErrorLog {
    /// A call into L2 failed at `now`, on blob `id` if it had one.
    pub(crate) fn failure(&mut self, now: Instant, id: Option<BlobId>) -> Option<Note> {
        self.failures += 1;
        self.started.get_or_insert(now);
        self.last_failure = Some(now);
        if let Some(id) = id {
            if !self.logged.contains(&id) && self.logged.len() < LOGGED_BLOBS {
                self.logged.insert(id);
                return Some(Note::First);
            }
            if self.held_blobs.len() < LOGGED_BLOBS {
                self.held_blobs.insert(id);
            }
        }
        self.held += 1;
        self.summary_due(now)
    }

    /// Called every few seconds. `answered` tells whether a call into L2
    /// succeeded since the last failure. Returns the recovery line when
    /// the episode ends, otherwise a summary that is due.
    pub(crate) fn tick(&mut self, now: Instant, answered: bool) -> Option<Note> {
        let started = self.started?;
        let last = self.last_failure.unwrap_or(started);
        if answered && now.saturating_duration_since(last) >= QUIET {
            let note = Note::Recovered {
                failures: self.failures,
                blobs: Blobs(self.logged.len()),
                lasted: last.saturating_duration_since(started),
            };
            *self = ErrorLog::default();
            return Some(note);
        }
        self.summary_due(now)
    }

    /// True inside an episode.
    pub(crate) fn failing(&self) -> bool {
        self.started.is_some()
    }

    fn summary_due(&mut self, now: Instant) -> Option<Note> {
        let since = self.last_summary.or(self.started)?;
        let over = now.saturating_duration_since(since);
        if self.held == 0 || over < SUMMARY_EVERY {
            return None;
        }
        let note = Note::Summary {
            failures: self.held,
            blobs: Blobs(self.held_blobs.len()),
            over,
        };
        self.held = 0;
        self.held_blobs.clear();
        self.last_summary = Some(now);
        Some(note)
    }
}

/// What the wrapped L2 store reports to: the metrics and the log. Shared
/// by the store, its open files and the engine, whose thread
/// `tier-l2-space` calls [`L2Health::tick`].
pub(crate) struct L2Health {
    metrics: Option<Arc<Metrics>>,
    log: Mutex<ErrorLog>,
    /// Set by a failure, cleared with the recovery line. A successful call
    /// only reads it, so it takes no lock.
    failing: AtomicBool,
    /// A call succeeded since the last failure.
    answered: AtomicBool,
    /// Seconds added to the clock (tests only).
    #[cfg(test)]
    pub(crate) skew_secs: std::sync::atomic::AtomicU64,
    /// Every line written, with its level (tests only).
    #[cfg(test)]
    pub(crate) lines: Mutex<Vec<(log::Level, String)>>,
}

impl L2Health {
    pub(crate) fn new(metrics: Option<Arc<Metrics>>) -> Self {
        L2Health {
            metrics,
            log: Mutex::new(ErrorLog::default()),
            failing: AtomicBool::new(false),
            answered: AtomicBool::new(false),
            #[cfg(test)]
            skew_secs: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            lines: Mutex::new(Vec::new()),
        }
    }

    fn now(&self) -> Instant {
        let now = Instant::now();
        #[cfg(test)]
        let now = now + Duration::from_secs(self.skew_secs.load(Ordering::Relaxed));
        now
    }

    /// Writes `line` to the log at `level`.
    fn emit(&self, level: log::Level, line: String) {
        log::log!(level, "{line}");
        #[cfg(test)]
        lock(&self.lines).push((level, line));
    }

    /// The outcome of a call of class `op` on blob `id` (at `pos`, for
    /// data calls). Counts and logs a failure, and returns `r` unchanged.
    fn note<T>(&self, op: L2Op, id: Option<BlobId>, pos: Option<Pos>, r: Result<T>) -> Result<T> {
        match &r {
            Ok(_) => self.ok(),
            Err(e) if expected(op, e) => self.ok(),
            Err(e) => self.failed(op, id, pos, e),
        }
        r
    }

    fn ok(&self) {
        if self.failing.load(Ordering::Relaxed) {
            self.answered.store(true, Ordering::Relaxed);
        }
    }

    fn failed(&self, op: L2Op, id: Option<BlobId>, pos: Option<Pos>, e: &Error) {
        if let Some(m) = &self.metrics {
            m.l2_error(op, e.errno());
        }
        let note = {
            let mut log = lock(&self.log);
            self.answered.store(false, Ordering::Relaxed);
            self.failing.store(true, Ordering::Relaxed);
            log.failure(self.now(), id)
        };
        let what = What { op, id, pos };
        let line = match note {
            Some(Note::First) => format!("tier: {what} failed: {e}"),
            Some(Note::Summary {
                failures,
                blobs,
                over,
            }) => format!(
                "tier: L2 still failing, {}{} in the last {}s, the last: {what}: {e}",
                failures_more(failures),
                on_blobs(blobs),
                over.as_secs()
            ),
            Some(Note::Recovered { .. }) | None => return,
        };
        self.emit(log::Level::Warn, line);
    }

    /// Writes a summary that is due and the recovery line. The thread
    /// `tier-l2-space` calls it after each statfs of L2.
    pub(crate) fn tick(&self) {
        if !self.failing.load(Ordering::Relaxed) {
            return;
        }
        let mut log = lock(&self.log);
        let note = log.tick(self.now(), self.answered.load(Ordering::Relaxed));
        if !log.failing() {
            self.failing.store(false, Ordering::Relaxed);
        }
        drop(log);
        let (level, line) = match note {
            Some(Note::Summary {
                failures,
                blobs,
                over,
            }) => (
                log::Level::Warn,
                format!(
                    "tier: L2 still failing, {}{} in the last {}s",
                    failures_more(failures),
                    on_blobs(blobs),
                    over.as_secs()
                ),
            ),
            Some(Note::Recovered {
                failures,
                blobs,
                lasted,
            }) => (
                log::Level::Info,
                format!(
                    "tier: L2 errors stopped after {} failure{}{} within {}s",
                    failures,
                    if failures == 1 { "" } else { "s" },
                    on_blobs(blobs),
                    lasted.as_secs()
                ),
            ),
            Some(Note::First) | None => return,
        };
        self.emit(level, line);
    }

    /// The outcome of the statfs of L2 in `refresh_l2_space`: sets
    /// `tierfs_l2_up` and, on success, `tierfs_l2_last_ok_timestamp_seconds`.
    /// The failure itself counts in [`Watched::space`].
    pub(crate) fn statfs(&self, r: &Result<Space>) {
        if let Some(m) = &self.metrics {
            m.set_l2_up(r.is_ok());
            if r.is_ok() {
                m.set_l2_last_ok(std::time::SystemTime::now());
            }
        }
    }
}

/// "3 more failures", "1 more failure".
fn failures_more(n: u64) -> String {
    let s = if n == 1 { "" } else { "s" };
    format!("{n} more failure{s}")
}

/// " on 3 blobs", or nothing for failures without a blob (statfs, list).
fn on_blobs(b: Blobs) -> String {
    if b.0 == 0 {
        String::new()
    } else {
        format!(" on {b}")
    }
}

/// Where in a blob an L2 call worked, for the log line.
#[derive(Clone, Copy, Debug)]
enum Pos {
    /// A data call at this offset.
    Offset(u64),
    /// A truncation to this length.
    Len(u64),
}

/// An L2 call for a log line: "L2 read of blob <id> at offset <n>".
struct What {
    op: L2Op,
    id: Option<BlobId>,
    pos: Option<Pos>,
}

impl fmt::Display for What {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "L2 {}", self.op.as_str())?;
        if let Some(id) = self.id {
            write!(f, " of blob {id}")?;
        }
        match self.pos {
            Some(Pos::Offset(off)) => write!(f, " at offset {off}")?,
            Some(Pos::Len(len)) => write!(f, " to length {len}")?,
            None => {}
        }
        Ok(())
    }
}

/// Outcomes the engine expects, which are not failures of L2.
fn expected(op: L2Op, e: &Error) -> bool {
    match e {
        Error::Unsupported => true,
        Error::NotFound => matches!(op, L2Op::Open | L2Op::Delete),
        _ => false,
    }
}

/// The L2 store of the engine, wrapped: forwards every call and reports
/// its outcome to [`L2Health`].
pub(crate) struct Watched {
    inner: Arc<dyn BlobStore>,
    health: Arc<L2Health>,
}

impl Watched {
    pub(crate) fn new(inner: Arc<dyn BlobStore>, health: Arc<L2Health>) -> Self {
        Watched { inner, health }
    }

    fn file(&self, id: BlobId, f: Box<dyn BlobFile>) -> Box<dyn BlobFile> {
        Box::new(WatchedFile {
            id,
            inner: f,
            health: self.health.clone(),
        })
    }
}

impl BlobStore for Watched {
    fn open(&self, id: BlobId, writable: bool) -> Result<Box<dyn BlobFile>> {
        let r = self.inner.open(id, writable);
        let f = self.health.note(L2Op::Open, Some(id), None, r)?;
        Ok(self.file(id, f))
    }

    fn open_random(&self, id: BlobId) -> Result<Box<dyn BlobFile>> {
        let r = self.inner.open_random(id);
        let f = self.health.note(L2Op::Open, Some(id), None, r)?;
        Ok(self.file(id, f))
    }

    fn create(&self, id: BlobId) -> Result<Box<dyn BlobFile>> {
        let r = self.inner.create(id);
        let f = self.health.note(L2Op::Write, Some(id), None, r)?;
        Ok(self.file(id, f))
    }

    fn commit(&self, id: BlobId) -> Result<()> {
        let r = self.inner.commit(id);
        self.health.note(L2Op::Write, Some(id), None, r)
    }

    fn abort(&self, id: BlobId) -> Result<()> {
        let r = self.inner.abort(id);
        self.health.note(L2Op::Delete, Some(id), None, r)
    }

    fn delete(&self, id: BlobId) -> Result<()> {
        let r = self.inner.delete(id);
        self.health.note(L2Op::Delete, Some(id), None, r)
    }

    fn exists(&self, id: BlobId) -> Result<bool> {
        let r = self.inner.exists(id);
        self.health.note(L2Op::Open, Some(id), None, r)
    }

    fn space(&self) -> Result<Space> {
        let r = self.inner.space();
        self.health.note(L2Op::Statfs, None, None, r)
    }

    fn list(&self) -> Result<Vec<BlobId>> {
        let r = self.inner.list();
        self.health.note(L2Op::Open, None, None, r)
    }

    fn allocated(&self, id: BlobId) -> Result<u64> {
        let r = self.inner.allocated(id);
        self.health.note(L2Op::Open, Some(id), None, r)
    }
}

/// An open L2 blob, wrapped like [`Watched`].
struct WatchedFile {
    id: BlobId,
    inner: Box<dyn BlobFile>,
    health: Arc<L2Health>,
}

impl WatchedFile {
    fn note<T>(&self, op: L2Op, pos: Option<Pos>, r: Result<T>) -> Result<T> {
        self.health.note(op, Some(self.id), pos, r)
    }
}

impl BlobFile for WatchedFile {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        self.note(
            L2Op::Read,
            Some(Pos::Offset(offset)),
            self.inner.read_at(buf, offset),
        )
    }

    fn write_at(&self, buf: &[u8], offset: u64) -> Result<()> {
        self.note(
            L2Op::Write,
            Some(Pos::Offset(offset)),
            self.inner.write_at(buf, offset),
        )
    }

    fn set_len(&self, len: u64) -> Result<()> {
        self.note(L2Op::Write, Some(Pos::Len(len)), self.inner.set_len(len))
    }

    fn len(&self) -> Result<u64> {
        self.note(L2Op::Read, None, self.inner.len())
    }

    fn sync(&self) -> Result<()> {
        self.note(L2Op::Sync, None, self.inner.sync())
    }

    fn punch_hole(&self, offset: u64, len: u64) -> Result<()> {
        let r = self.inner.punch_hole(offset, len);
        self.note(L2Op::Write, Some(Pos::Offset(offset)), r)
    }

    fn has_data(&self, offset: u64, len: u64) -> Result<bool> {
        let r = self.inner.has_data(offset, len);
        self.note(L2Op::Read, Some(Pos::Offset(offset)), r)
    }

    fn has_hole(&self, offset: u64, len: u64) -> Result<bool> {
        let r = self.inner.has_hole(offset, len);
        self.note(L2Op::Read, Some(Pos::Offset(offset)), r)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(n: u128) -> BlobId {
        BlobId(n)
    }

    fn secs(t0: Instant, s: u64) -> Instant {
        t0 + Duration::from_secs(s)
    }

    #[test]
    fn first_failure_per_blob_is_logged_then_held() {
        let t0 = Instant::now();
        let mut log = ErrorLog::default();
        assert_eq!(log.failure(t0, Some(id(1))), Some(Note::First));
        assert_eq!(log.failure(t0, Some(id(2))), Some(Note::First));
        // Later failures of the same blobs, and failures without a blob,
        // wait for the summary.
        assert_eq!(log.failure(secs(t0, 1), Some(id(1))), None);
        assert_eq!(log.failure(secs(t0, 2), Some(id(2))), None);
        assert_eq!(log.failure(secs(t0, 3), None), None);
        assert_eq!(log.tick(secs(t0, 59), false), None);
        // A minute after the first failure: one summary of the three.
        assert_eq!(
            log.failure(secs(t0, 60), Some(id(1))),
            Some(Note::Summary {
                failures: 4,
                blobs: Blobs(2),
                over: Duration::from_secs(60)
            })
        );
        // The next one a minute later at the earliest, from a tick too.
        assert_eq!(log.failure(secs(t0, 61), Some(id(1))), None);
        assert_eq!(log.tick(secs(t0, 119), false), None);
        assert_eq!(
            log.tick(secs(t0, 120), false),
            Some(Note::Summary {
                failures: 1,
                blobs: Blobs(1),
                over: Duration::from_secs(60)
            })
        );
        // Nothing held back: no summary.
        assert_eq!(log.tick(secs(t0, 300), false), None);
        assert!(log.failing());
    }

    #[test]
    fn recovery_needs_an_answer_and_a_quiet_minute() {
        let t0 = Instant::now();
        let mut log = ErrorLog::default();
        assert_eq!(log.tick(t0, true), None, "no episode, no line");
        log.failure(t0, Some(id(1)));
        log.failure(secs(t0, 10), Some(id(2)));
        log.failure(secs(t0, 20), Some(id(2)));
        // Answered, but the last failure is less than a minute ago.
        assert_eq!(log.tick(secs(t0, 30), true), None);
        // L2 did not answer: the episode goes on, with its summary.
        assert_eq!(
            log.tick(secs(t0, 70), false),
            Some(Note::Summary {
                failures: 1,
                blobs: Blobs(1),
                over: Duration::from_secs(70)
            })
        );
        assert_eq!(log.tick(secs(t0, 79), true), None);
        assert_eq!(
            log.tick(secs(t0, 80), true),
            Some(Note::Recovered {
                failures: 3,
                blobs: Blobs(2),
                lasted: Duration::from_secs(20)
            })
        );
        assert!(!log.failing());
        // A new episode logs the blobs of the old one again.
        assert_eq!(log.failure(secs(t0, 300), Some(id(1))), Some(Note::First));
    }

    #[test]
    fn memory_is_bounded() {
        let t0 = Instant::now();
        let mut log = ErrorLog::default();
        let n = LOGGED_BLOBS as u128 + 500;
        let mut first = 0;
        for i in 0..n {
            if log.failure(t0, Some(id(i))) == Some(Note::First) {
                first += 1;
            }
        }
        // Blobs past the limit are only counted.
        assert_eq!(first, LOGGED_BLOBS);
        for i in 0..n {
            assert_ne!(log.failure(t0, Some(id(i))), Some(Note::First));
        }
        assert_eq!(log.logged.len(), LOGGED_BLOBS);
        assert_eq!(log.held_blobs.len(), LOGGED_BLOBS);
        assert_eq!(
            log.tick(secs(t0, 60), false),
            Some(Note::Summary {
                failures: 500 + n as u64,
                blobs: Blobs(LOGGED_BLOBS),
                over: Duration::from_secs(60)
            })
        );
        assert_eq!(
            Blobs(LOGGED_BLOBS).to_string(),
            format!("at least {LOGGED_BLOBS} blobs")
        );
        assert_eq!(Blobs(1).to_string(), "1 blob");
        assert_eq!(on_blobs(Blobs(0)), "");
        assert_eq!(on_blobs(Blobs(2)), " on 2 blobs");
        assert_eq!(failures_more(1), "1 more failure");
    }

    /// A store whose blobs fail every call in a fixed way.
    struct Fake;
    struct FakeFile;

    impl BlobStore for Fake {
        fn open(&self, _: BlobId, _: bool) -> Result<Box<dyn BlobFile>> {
            Ok(Box::new(FakeFile))
        }
        fn create(&self, _: BlobId) -> Result<Box<dyn BlobFile>> {
            Ok(Box::new(FakeFile))
        }
        fn commit(&self, _: BlobId) -> Result<()> {
            Ok(())
        }
        fn abort(&self, _: BlobId) -> Result<()> {
            Ok(())
        }
        fn delete(&self, _: BlobId) -> Result<()> {
            Err(Error::NotFound)
        }
        fn exists(&self, _: BlobId) -> Result<bool> {
            Ok(true)
        }
        fn space(&self) -> Result<Space> {
            Ok(Space { total: 1, free: 1 })
        }
        fn list(&self) -> Result<Vec<BlobId>> {
            Ok(Vec::new())
        }
    }

    fn os(n: i32) -> Error {
        Error::Io(std::io::Error::from_raw_os_error(n))
    }

    impl BlobFile for FakeFile {
        fn read_at(&self, _: &mut [u8], _: u64) -> Result<usize> {
            Err(Error::NotFound)
        }
        fn write_at(&self, _: &[u8], _: u64) -> Result<()> {
            Err(os(libc::ENOMEM))
        }
        fn set_len(&self, _: u64) -> Result<()> {
            Err(os(libc::EIO))
        }
        fn len(&self) -> Result<u64> {
            Ok(0)
        }
        fn sync(&self) -> Result<()> {
            Ok(())
        }
        // punch_hole: the default, `Unsupported`.
    }

    #[test]
    fn the_wrapper_counts_and_logs_what_fails() {
        let m = Arc::new(Metrics::new().with_l2());
        let health = Arc::new(L2Health::new(Some(m.clone())));
        let store = Watched::new(Arc::new(Fake), health.clone());
        let mut buf = [0u8; 4];
        // NotFound on a read is a failure (the blob went away under an
        // open file), unlike NotFound on an open or a delete.
        let f1 = store.open(id(1), false).expect("open");
        assert!(matches!(f1.read_at(&mut buf, 5), Err(Error::NotFound)));
        assert!(matches!(f1.punch_hole(0, 4), Err(Error::Unsupported)));
        store.delete(id(1)).expect_err("the fake says NotFound");
        let f2 = store.create(id(2)).expect("create");
        assert_eq!(
            f2.write_at(b"x", 7).expect_err("ENOMEM").errno(),
            libc::ENOMEM
        );
        let f3 = store.open(id(3), true).expect("open");
        assert_eq!(f3.set_len(9).expect_err("EIO").errno(), libc::EIO);

        let t = m.encode().expect("encode");
        let mut counted: Vec<&str> = t
            .lines()
            .filter(|l| l.starts_with("tierfs_l2_errors_total") && !l.ends_with(" 0"))
            .collect();
        counted.sort();
        assert_eq!(
            counted,
            [
                "tierfs_l2_errors_total{op=\"read\",errno=\"ENOENT\"} 1",
                "tierfs_l2_errors_total{op=\"write\",errno=\"EIO\"} 1",
                "tierfs_l2_errors_total{op=\"write\",errno=\"ENOMEM\"} 1",
            ]
        );
        let lines: Vec<String> = lock(&health.lines).iter().map(|(_, l)| l.clone()).collect();
        assert_eq!(lines.len(), 3, "{lines:?}");
        assert!(lines[0].contains(&format!("L2 read of blob {} at offset 5 failed", id(1))));
        assert!(lines[1].contains(&format!("L2 write of blob {} at offset 7 failed", id(2))));
        assert!(lines[2].contains(&format!("L2 write of blob {} to length 9 failed", id(3))));
    }

    #[test]
    fn expected_outcomes_are_not_failures() {
        assert!(expected(L2Op::Open, &Error::NotFound));
        assert!(expected(L2Op::Delete, &Error::NotFound));
        assert!(expected(L2Op::Write, &Error::Unsupported));
        assert!(!expected(L2Op::Read, &Error::NotFound));
        assert!(!expected(
            L2Op::Open,
            &Error::Io(std::io::Error::from_raw_os_error(libc::EHOSTDOWN))
        ));
    }
}
