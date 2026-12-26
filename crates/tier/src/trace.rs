//! The trace: a record of the requests the engine serves, for an offline
//! replay of cache policies (`tools/trace_replay.py`).
//!
//! The binary starts a [`Trace`] from the `[trace]` table of the config
//! and hands it to the engine with [`Tier::set_trace`](crate::Tier::set_trace).
//! Without it the engine's hot path checks one `OnceLock` and does
//! nothing else. With it, every open, read, write, truncation to another
//! length, close and delete sends a fixed-size [`Event`] into a bounded
//! channel (`CHANNEL` events) with `try_send`: no allocation, no lock
//! besides the channel's, and no wait. A full channel drops the event and
//! counts it; the writer notes the count in an `X` record before the next
//! record it writes.
//!
//! One writer thread (`tier-trace`) receives the events, merges them,
//! formats lines into a `BufWriter`, flushes at least once a second and
//! rotates the file. Merging: a read or a write of a handle that starts
//! where the record pending for the handle ends, of the same kind, blob
//! and layer, at most `MERGE_GAP` after the event before and less than
//! `MERGE_AGE` after the first one, extends that record. A pending record
//! is written when the next event of its handle does not extend it, when
//! it is `MERGE_AGE` old (checked every `SCAN`), at the close of its
//! handle and at the end. So lines may be up to about a second out of
//! time order. The rule of a read or a write is resolved in the writer:
//! the rule of the last `P` record of the blob (the metrics keep a blob's
//! rule from when they started tracking it, also after a rename), else
//! the hint the read path has (`L2Read::rule`), else the rule the metrics
//! track for the blob (`Metrics::tracked_rule`), else the hint of the last
//! read of the blob that had one (`KNOWN` blobs at most: the read cache
//! keeps chunks in L1 files that the metrics do not track), else
//! `untracked`; `-` without metrics. The rule of a merged record is that
//! of its first event.
//!
//! A retag that changes the policy or the early flag of files (a rename,
//! a link, an unlink, see `MetaStore::retag_changed`) records the new
//! state of their blobs in `P` records (`Tier::policy_changed`): the
//! state the evictor goes by, pinned if a pinned inode uses the blob,
//! early if it may punch the blob's chunks (`MetaStore::punch_allowed`),
//! and the rule of the blob's first path. The binary records the blobs
//! of its startup retag the same way. A rename between two rules with the
//! same policy and early flag changes neither and writes no `P` record:
//! the blob's records keep the rule of the old path.
//!
//! A write error stops the trace: the writer logs it once at warn level,
//! sets `off` (the hot path then sends nothing) and ends. The filesystem
//! goes on. An error of [`Trace::start`] (the file cannot be opened or
//! written) stops the binary before it mounts. [`Trace::close`] (called
//! last by `Tier::shutdown`) sets `off`, sends the end marker, and joins
//! the writer, which writes what is pending and flushes first.
//!
//! The file is opened for appending, so a restart of tierfs adds to it: a
//! header starts every run, with the run's start in `# run`. Once the file
//! holds `max_size` bytes it is renamed to `<path>.1` (replacing an older
//! one) and a new file starts with the header again. So at most twice
//! `max_size` (plus a line) is on disk.
//!
//! # Format (version 1)
//!
//! Text, one record per line, fields separated by tabs, times in
//! milliseconds since the Unix epoch. Header lines start with `#`:
//!
//! ```text
//! # tierfs-trace 1
//! # start <ms>                 when this file started
//! # run <ms>                   when this run of tierfs started its trace
//! # chunk 4194304
//! # slot 65536
//! # l1 <total bytes of the L1 filesystem> <min_free> <target_free>
//! # upload_delay <ms>
//! # chunk_quiet <ms>
//! # read_cache <read_cache_max in bytes> <read_cache_window in ms> <prefetch_chunks>
//! # whole_fetch <0|1>
//! # default <pinned|tiered>
//! # rule <name> <pinned|tiered> <early 0|1>     one per [[rule]]
//! ```
//!
//! Records:
//!
//! ```text
//! O t handle blob ino write     a handle was opened (ino `-` when opened by blob id)
//! R t handle blob off len layer rule    bytes read, layer 1 or 2
//! W t handle blob off len rule  bytes written
//! T t handle blob len           the length a truncation set
//! C t handle                    the handle was closed
//! D t blob                      the blob was deleted
//! P t blob pinned|tiered early rule   a retag changed the blob's state (early 0 or 1)
//! X t count                     events dropped since the last X record
//! ```
//!
//! Handle numbers are unique within a run of tierfs. The blob of a handle
//! can change (copy on write, `share`, `refresh_ino`); records carry the
//! blob at the time of the event. A read through an L1 file with punched
//! chunks has layer 1, also where the punched part came from L2; a read
//! through the temporary blob of a whole fetch has the layer that served
//! it. Rule names escape `\`, tab, newline and carriage return as `\\`,
//! `\t`, `\n` and `\r`.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use log::{info, warn};
use tierfs_core::{BlobId, Ino, Policy, CHUNK_SIZE, SLOT_SIZE};
use tierfs_metrics::{Metrics, RuleLabel};

use crate::lock;

/// Events the channel holds. An event is 64 bytes, so the channel takes
/// 4 MiB.
pub(crate) const CHANNEL: usize = 65_536;
/// A read or write extends the pending record of its handle at most this
/// long after the event before ...
const MERGE_GAP: u64 = 1_000;
/// ... and less than this long after the record's first event. A pending
/// record this old is written.
const MERGE_AGE: u64 = 1_000;
/// How often the writer looks for pending records of age `MERGE_AGE`, and
/// its receive timeout.
const SCAN: Duration = Duration::from_millis(250);
/// The writer flushes its buffer at least this often.
const FLUSH: Duration = Duration::from_secs(1);
/// Most blobs whose rule the writer remembers from the hints of reads.
/// Beyond it the map starts over.
const KNOWN: usize = 100_000;
/// The merge limits of the writer: `MERGE_GAP` and `MERGE_AGE`, other
/// values in tests that must not depend on how fast they run.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Merge {
    pub(crate) gap: u64,
    pub(crate) age: u64,
}

impl Merge {
    pub(crate) const DEFAULT: Merge = Merge {
        gap: MERGE_GAP,
        age: MERGE_AGE,
    };
    /// Limits no test reaches: records stay pending until the next event
    /// of their handle, its close or the end.
    #[cfg(test)]
    pub(crate) const LONG: Merge = Merge {
        gap: 3_600_000,
        age: 3_600_000,
    };
}

/// The version in the first header line.
const VERSION: u32 = 1;

/// Where and how much to trace: the `[trace]` table of the config.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TraceConfig {
    pub path: PathBuf,
    /// The file is renamed to `<path>.1` once it holds this many bytes.
    pub max_size: u64,
}

/// What the replay needs to know about the configuration, written in the
/// header of every trace file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TraceHeader {
    /// Total bytes of the L1 filesystem.
    pub l1_total: u64,
    pub min_free: u64,
    pub target_free: u64,
    pub upload_delay: Duration,
    pub chunk_quiet: Duration,
    /// The read cache budget in bytes (a percentage resolved against
    /// `l1_total`), `read_cache_window` and `prefetch_chunks`.
    pub read_cache_max: u64,
    pub read_cache_window: Duration,
    pub prefetch_chunks: u32,
    /// Reads may fetch whole blobs (`whole_fetch`).
    pub whole_fetch: bool,
    /// The policy of paths no rule matches.
    pub default_policy: Policy,
    /// The `[[rule]]` entries.
    pub rules: Vec<TraceRule>,
}

/// One `[[rule]]` in the header.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TraceRule {
    /// The value of the `rule` label (the rule's name, or its path).
    pub name: String,
    pub policy: Policy,
    pub upload_early: bool,
}

/// What the hot path sends: fixed size, `Copy`, no heap data.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Event {
    Open {
        t: u64,
        handle: u64,
        blob: BlobId,
        ino: Option<Ino>,
        write: bool,
    },
    Read {
        t: u64,
        handle: u64,
        blob: BlobId,
        off: u64,
        len: u64,
        /// 1 or 2.
        layer: u8,
        rule: Option<RuleLabel>,
    },
    Write {
        t: u64,
        handle: u64,
        blob: BlobId,
        off: u64,
        len: u64,
    },
    Trunc {
        t: u64,
        handle: u64,
        blob: BlobId,
        len: u64,
    },
    Close {
        t: u64,
        handle: u64,
    },
    Delete {
        t: u64,
        blob: BlobId,
    },
    Policy {
        t: u64,
        blob: BlobId,
        pinned: bool,
        early: bool,
        rule: Option<RuleLabel>,
    },
}

enum Msg {
    Event(Event),
    End,
}

/// Milliseconds since the Unix epoch.
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// A running trace. See the module docs.
pub struct Trace {
    tx: SyncSender<Msg>,
    /// Events dropped for a full channel since the writer last looked.
    dropped: Arc<AtomicU64>,
    /// Set by `close` and after a write error: the hot path sends nothing.
    off: Arc<AtomicBool>,
    /// The last handle number given out.
    handles: AtomicU64,
    writer: Mutex<Option<JoinHandle<()>>>,
    /// The writer takes it before it handles a message (tests only).
    #[cfg(test)]
    pause: Arc<Mutex<()>>,
}

impl Trace {
    /// Opens (or appends to) the trace file, writes the header and starts
    /// the writer thread. `metrics` names the rules of reads and writes;
    /// without it they are `-`.
    pub fn start(
        cfg: TraceConfig,
        header: TraceHeader,
        metrics: Option<Arc<Metrics>>,
    ) -> io::Result<Trace> {
        Self::start_with(cfg, header, metrics, CHANNEL, Merge::DEFAULT)
    }

    /// `start` with a channel of `capacity` events and the merge limits
    /// `merge`.
    pub(crate) fn start_with(
        cfg: TraceConfig,
        header: TraceHeader,
        metrics: Option<Arc<Metrics>>,
        capacity: usize,
        merge: Merge,
    ) -> io::Result<Trace> {
        let dropped = Arc::new(AtomicU64::new(0));
        let off = Arc::new(AtomicBool::new(false));
        let mut w = Writer::open(cfg, header, metrics, Arc::clone(&dropped))?;
        w.merge = merge;
        #[cfg(test)]
        let pause = Arc::clone(&w.pause);
        let (tx, rx) = mpsc::sync_channel(capacity);
        let off2 = Arc::clone(&off);
        let thread = std::thread::Builder::new()
            .name("tier-trace".into())
            .spawn(move || w.run(rx, &off2))?;
        Ok(Trace {
            tx,
            dropped,
            off,
            handles: AtomicU64::new(0),
            writer: Mutex::new(Some(thread)),
            #[cfg(test)]
            pause,
        })
    }

    /// Sends `ev`, or counts it as dropped if the channel is full.
    fn send(&self, ev: Event) {
        if self.off.load(Ordering::Relaxed) {
            return;
        }
        if let Err(TrySendError::Full(_)) = self.tx.try_send(Msg::Event(ev)) {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Records the open of a handle and returns its number (never 0).
    pub(crate) fn open(&self, blob: BlobId, ino: Option<Ino>, write: bool) -> u64 {
        let handle = self.handles.fetch_add(1, Ordering::Relaxed) + 1;
        self.send(Event::Open {
            t: now_ms(),
            handle,
            blob,
            ino,
            write,
        });
        handle
    }

    pub(crate) fn read(
        &self,
        handle: u64,
        blob: BlobId,
        off: u64,
        len: u64,
        l2: bool,
        rule: Option<RuleLabel>,
    ) {
        self.send(Event::Read {
            t: now_ms(),
            handle,
            blob,
            off,
            len,
            layer: if l2 { 2 } else { 1 },
            rule,
        });
    }

    pub(crate) fn write(&self, handle: u64, blob: BlobId, off: u64, len: u64) {
        self.send(Event::Write {
            t: now_ms(),
            handle,
            blob,
            off,
            len,
        });
    }

    pub(crate) fn truncate(&self, handle: u64, blob: BlobId, len: u64) {
        self.send(Event::Trunc {
            t: now_ms(),
            handle,
            blob,
            len,
        });
    }

    pub(crate) fn close_handle(&self, handle: u64) {
        self.send(Event::Close {
            t: now_ms(),
            handle,
        });
    }

    pub(crate) fn delete(&self, blob: BlobId) {
        self.send(Event::Delete { t: now_ms(), blob });
    }

    pub(crate) fn policy(&self, blob: BlobId, pinned: bool, early: bool, rule: Option<RuleLabel>) {
        self.send(Event::Policy {
            t: now_ms(),
            blob,
            pinned,
            early,
            rule,
        });
    }

    /// Ends the trace: later events are ignored, the writer writes what is
    /// pending, flushes and ends, and this waits for it. Idempotent.
    pub fn close(&self) {
        self.off.store(true, Ordering::SeqCst);
        let Some(thread) = lock(&self.writer).take() else {
            return;
        };
        // Blocks only while the channel is full; the writer drains it. If
        // the writer is gone after a write error, the send fails at once.
        let _ = self.tx.send(Msg::End);
        if thread.join().is_err() {
            warn!("trace: the writer thread panicked");
        }
    }
}

impl Drop for Trace {
    fn drop(&mut self) {
        self.close();
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Read,
    Write,
}

/// A read or write record that later events of its handle may extend.
#[derive(Clone, Copy)]
struct Pending {
    kind: Kind,
    /// The first and the last event.
    t0: u64,
    last: u64,
    blob: BlobId,
    off: u64,
    end: u64,
    layer: u8,
    rule: Option<RuleLabel>,
}

impl Pending {
    #[allow(clippy::too_many_arguments)]
    fn extends(&self, merge: Merge, kind: Kind, t: u64, blob: BlobId, off: u64, layer: u8) -> bool {
        self.kind == kind
            && self.blob == blob
            && self.layer == layer
            && self.end == off
            && t.saturating_sub(self.last) <= merge.gap
            && t < self.t0 + merge.age
    }
}

/// The writer thread's state.
struct Writer {
    path: PathBuf,
    max_size: u64,
    header: TraceHeader,
    /// When this run's trace started (`# run`).
    run: u64,
    out: BufWriter<File>,
    /// Bytes in the current file.
    written: u64,
    pending: HashMap<u64, Pending>,
    metrics: Option<Arc<Metrics>>,
    /// The rule hints of reads, by blob (see `rule`).
    known: HashMap<BlobId, RuleLabel>,
    /// The rules of `P` records, by blob (see `rule`). Not bounded like
    /// `known`: an entry lives until the blob's delete, so it holds at
    /// most one entry per blob that a rename moved (16 bytes of id and 4 of
    /// label each).
    moved: HashMap<BlobId, RuleLabel>,
    dropped: Arc<AtomicU64>,
    dropped_total: u64,
    line: String,
    dirty: bool,
    merge: Merge,
    #[cfg(test)]
    pause: Arc<Mutex<()>>,
}

impl Writer {
    fn open(
        cfg: TraceConfig,
        header: TraceHeader,
        metrics: Option<Arc<Metrics>>,
        dropped: Arc<AtomicU64>,
    ) -> io::Result<Writer> {
        let (file, len) = open_append(&cfg.path)?;
        let mut w = Writer {
            path: cfg.path,
            max_size: cfg.max_size,
            header,
            run: now_ms(),
            out: BufWriter::with_capacity(256 << 10, file),
            written: len,
            pending: HashMap::new(),
            metrics,
            known: HashMap::new(),
            moved: HashMap::new(),
            dropped,
            dropped_total: 0,
            line: String::with_capacity(256),
            dirty: false,
            merge: Merge::DEFAULT,
            #[cfg(test)]
            pause: Arc::new(Mutex::new(())),
        };
        if w.written >= w.max_size {
            w.rotate()?;
        } else {
            w.write_header()?;
        }
        w.out.flush()?;
        info!("trace: writing to {}", w.path.display());
        Ok(w)
    }

    fn run(&mut self, rx: Receiver<Msg>, off: &AtomicBool) {
        if let Err(e) = self.serve(&rx) {
            warn!(
                "trace: writing {} failed, tracing stops: {e}",
                self.path.display()
            );
            off.store(true, Ordering::SeqCst);
            return;
        }
        let dropped = self.dropped_total + self.dropped.load(Ordering::Relaxed);
        if dropped > 0 {
            warn!("trace: {dropped} events dropped for a full channel");
        }
    }

    fn serve(&mut self, rx: &Receiver<Msg>) -> io::Result<()> {
        let mut last_scan = Instant::now();
        let mut last_flush = Instant::now();
        loop {
            let msg = rx.recv_timeout(SCAN);
            #[cfg(test)]
            if msg.is_ok() {
                drop(lock(&self.pause));
            }
            match msg {
                Ok(Msg::Event(ev)) => {
                    self.note_drops()?;
                    self.event(ev)?;
                }
                Ok(Msg::End) | Err(RecvTimeoutError::Disconnected) => {
                    let ids: Vec<u64> = self.pending.keys().copied().collect();
                    for h in ids {
                        self.write_pending(h)?;
                    }
                    self.note_drops()?;
                    return self.out.flush();
                }
                Err(RecvTimeoutError::Timeout) => {}
            }
            if last_scan.elapsed() >= SCAN {
                last_scan = Instant::now();
                self.write_aged(now_ms())?;
            }
            if self.dirty && last_flush.elapsed() >= FLUSH {
                last_flush = Instant::now();
                self.out.flush()?;
                self.dirty = false;
            }
        }
    }

    /// Writes an `X` record if events were dropped since the last one.
    fn note_drops(&mut self) -> io::Result<()> {
        let n = self.dropped.swap(0, Ordering::Relaxed);
        if n == 0 {
            return Ok(());
        }
        self.dropped_total += n;
        self.line.clear();
        let _ = write!(self.line, "X\t{}\t{n}", now_ms());
        self.emit()
    }

    fn event(&mut self, ev: Event) -> io::Result<()> {
        match ev {
            Event::Open {
                t,
                handle,
                blob,
                ino,
                write,
            } => {
                self.write_pending(handle)?;
                self.line.clear();
                let _ = write!(self.line, "O\t{t}\t{handle}\t{blob}\t");
                match ino {
                    Some(i) => {
                        let _ = write!(self.line, "{i}");
                    }
                    None => self.line.push('-'),
                }
                let _ = write!(self.line, "\t{}", u8::from(write));
                self.emit()
            }
            Event::Read {
                t,
                handle,
                blob,
                off,
                len,
                layer,
                rule,
            } => self.extend(Kind::Read, t, handle, blob, off, len, layer, rule),
            Event::Write {
                t,
                handle,
                blob,
                off,
                len,
            } => self.extend(Kind::Write, t, handle, blob, off, len, 0, None),
            Event::Trunc {
                t,
                handle,
                blob,
                len,
            } => {
                self.write_pending(handle)?;
                self.line.clear();
                let _ = write!(self.line, "T\t{t}\t{handle}\t{blob}\t{len}");
                self.emit()
            }
            Event::Close { t, handle } => {
                self.write_pending(handle)?;
                self.line.clear();
                let _ = write!(self.line, "C\t{t}\t{handle}");
                self.emit()
            }
            Event::Delete { t, blob } => {
                self.moved.remove(&blob);
                self.known.remove(&blob);
                self.line.clear();
                let _ = write!(self.line, "D\t{t}\t{blob}");
                self.emit()
            }
            Event::Policy {
                t,
                blob,
                pinned,
                early,
                rule,
            } => {
                if let Some(r) = rule {
                    self.moved.insert(blob, r);
                }
                self.line.clear();
                let _ = write!(
                    self.line,
                    "P\t{t}\t{blob}\t{}\t{}\t",
                    if pinned { "pinned" } else { "tiered" },
                    u8::from(early)
                );
                match (&self.metrics, rule) {
                    (Some(m), Some(r)) => escape_into(&mut self.line, m.rule_name(r)),
                    _ => self.line.push('-'),
                }
                self.emit()
            }
        }
    }

    /// A read or a write: extends the handle's pending record, or writes
    /// that and starts a new one.
    #[allow(clippy::too_many_arguments)]
    fn extend(
        &mut self,
        kind: Kind,
        t: u64,
        handle: u64,
        blob: BlobId,
        off: u64,
        len: u64,
        layer: u8,
        rule: Option<RuleLabel>,
    ) -> io::Result<()> {
        if let Some(p) = self.pending.get_mut(&handle) {
            if p.extends(self.merge, kind, t, blob, off, layer) {
                p.end = off + len;
                p.last = t;
                return Ok(());
            }
        }
        self.write_pending(handle)?;
        let rule = self.rule(blob, rule);
        self.pending.insert(
            handle,
            Pending {
                kind,
                t0: t,
                last: t,
                blob,
                off,
                end: off + len,
                layer,
                rule,
            },
        );
        Ok(())
    }

    /// The rule label of an event of `blob` with the read path's `hint`
    /// (see the module docs). `None` without metrics.
    fn rule(&mut self, blob: BlobId, hint: Option<RuleLabel>) -> Option<RuleLabel> {
        let m = self.metrics.as_ref()?;
        if let Some(&r) = self.moved.get(&blob) {
            return Some(r);
        }
        if let Some(r) = hint {
            remember(&mut self.known, blob, r);
            return Some(r);
        }
        Some(
            m.tracked_rule(blob)
                .or_else(|| self.known.get(&blob).copied())
                .unwrap_or(RuleLabel::UNTRACKED),
        )
    }

    /// Writes the pending record of `handle`, if any.
    fn write_pending(&mut self, handle: u64) -> io::Result<()> {
        let Some(p) = self.pending.remove(&handle) else {
            return Ok(());
        };
        self.line.clear();
        let len = p.end - p.off;
        let _ = match p.kind {
            Kind::Read => write!(
                self.line,
                "R\t{}\t{handle}\t{}\t{}\t{len}\t{}\t",
                p.t0, p.blob, p.off, p.layer
            ),
            Kind::Write => write!(
                self.line,
                "W\t{}\t{handle}\t{}\t{}\t{len}\t",
                p.t0, p.blob, p.off
            ),
        };
        match (&self.metrics, p.rule) {
            (Some(m), Some(r)) => escape_into(&mut self.line, m.rule_name(r)),
            _ => self.line.push('-'),
        }
        self.emit()
    }

    /// Writes the pending records that are `MERGE_AGE` old at `now`.
    fn write_aged(&mut self, now: u64) -> io::Result<()> {
        let aged: Vec<u64> = self
            .pending
            .iter()
            .filter(|(_, p)| now >= p.t0 + self.merge.age)
            .map(|(&h, _)| h)
            .collect();
        for h in aged {
            self.write_pending(h)?;
        }
        Ok(())
    }

    /// Writes `line` and a newline, and rotates the file once it is full.
    fn emit(&mut self) -> io::Result<()> {
        self.line.push('\n');
        self.out.write_all(self.line.as_bytes())?;
        self.written += self.line.len() as u64;
        self.dirty = true;
        if self.written >= self.max_size {
            self.rotate()?;
        }
        Ok(())
    }

    /// Renames the file to `<path>.1` and starts a new one with the header.
    fn rotate(&mut self) -> io::Result<()> {
        self.out.flush()?;
        let mut old = self.path.clone().into_os_string();
        old.push(".1");
        std::fs::rename(&self.path, &old)?;
        let (file, len) = open_append(&self.path)?;
        self.out = BufWriter::with_capacity(256 << 10, file);
        self.written = len;
        self.write_header()?;
        self.out.flush()?;
        Ok(())
    }

    fn write_header(&mut self) -> io::Result<()> {
        let h = &self.header;
        let mut s = String::with_capacity(512);
        let _ = writeln!(s, "# tierfs-trace {VERSION}");
        let _ = writeln!(s, "# start {}", now_ms());
        let _ = writeln!(s, "# run {}", self.run);
        let _ = writeln!(s, "# chunk {CHUNK_SIZE}");
        let _ = writeln!(s, "# slot {SLOT_SIZE}");
        let _ = writeln!(s, "# l1 {} {} {}", h.l1_total, h.min_free, h.target_free);
        let _ = writeln!(s, "# upload_delay {}", h.upload_delay.as_millis());
        let _ = writeln!(s, "# chunk_quiet {}", h.chunk_quiet.as_millis());
        let _ = writeln!(
            s,
            "# read_cache {} {} {}",
            h.read_cache_max,
            h.read_cache_window.as_millis(),
            h.prefetch_chunks
        );
        let _ = writeln!(s, "# whole_fetch {}", u8::from(h.whole_fetch));
        let _ = writeln!(s, "# default {}", policy_name(h.default_policy));
        for r in &h.rules {
            s.push_str("# rule ");
            escape_into(&mut s, &r.name);
            let _ = writeln!(s, " {} {}", policy_name(r.policy), u8::from(r.upload_early));
        }
        self.out.write_all(s.as_bytes())?;
        self.written += s.len() as u64;
        Ok(())
    }
}

/// Opens `path` for appending, creating it. Returns the file and its
/// length, after a newline that ends a last line a crash cut short.
fn open_append(path: &Path) -> io::Result<(File, u64)> {
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .read(true)
        .open(path)?;
    let mut len = file.metadata()?.len();
    if len > 0 {
        let mut last = [0u8; 1];
        file.seek(SeekFrom::Start(len - 1))?;
        file.read_exact(&mut last)?;
        if last[0] != b'\n' {
            file.write_all(b"\n")?;
            len += 1;
        }
    }
    Ok((file, len))
}

/// Notes the rule of `blob` in `map`, which starts over beyond `KNOWN`
/// blobs.
fn remember(map: &mut HashMap<BlobId, RuleLabel>, blob: BlobId, rule: RuleLabel) {
    if map.len() >= KNOWN && !map.contains_key(&blob) {
        map.clear();
    }
    map.insert(blob, rule);
}

fn policy_name(p: Policy) -> &'static str {
    match p {
        Policy::Pinned => "pinned",
        Policy::Tiered => "tiered",
    }
}

/// Appends `s` with `\`, tab, newline and carriage return escaped, so a
/// rule name stays one field. Spaces stay: the replay takes the name of a
/// `# rule` line as everything before its last two fields.
fn escape_into(out: &mut String, s: &str) {
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            c => out.push(c),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: BlobId = BlobId(0xa);
    const B: BlobId = BlobId(0xb);

    fn header() -> TraceHeader {
        TraceHeader {
            l1_total: 100 << 30,
            min_free: 6 << 30,
            target_free: 20 << 30,
            upload_delay: Duration::from_secs(60),
            chunk_quiet: Duration::from_secs(45),
            read_cache_max: 10 << 30,
            read_cache_window: Duration::from_secs(3600),
            prefetch_chunks: 4,
            whole_fetch: false,
            default_policy: Policy::Tiered,
            rules: vec![
                TraceRule {
                    name: "staging".into(),
                    policy: Policy::Pinned,
                    upload_early: true,
                },
                TraceRule {
                    name: "/media/tv shows\t2".into(),
                    policy: Policy::Tiered,
                    upload_early: false,
                },
            ],
        }
    }

    /// A trace whose records do not depend on how fast the test runs
    /// (`Merge::LONG`).
    fn start(dir: &Path, max_size: u64, capacity: usize) -> Trace {
        start_merge(dir, max_size, capacity, Merge::LONG)
    }

    fn start_merge(dir: &Path, max_size: u64, capacity: usize, merge: Merge) -> Trace {
        let cfg = TraceConfig {
            path: dir.join("trace.tsv"),
            max_size,
        };
        Trace::start_with(cfg, header(), None, capacity, merge).expect("start")
    }

    fn text(dir: &Path) -> String {
        std::fs::read_to_string(dir.join("trace.tsv")).expect("read trace")
    }

    /// The records of a trace text with their time replaced by `t`.
    fn records(text: &str) -> Vec<String> {
        text.lines()
            .filter(|l| !l.starts_with('#'))
            .map(|l| {
                let mut f: Vec<&str> = l.split('\t').collect();
                f[1] = "t";
                f.join("\t")
            })
            .collect()
    }

    fn wait_for(dir: &Path, what: &str) -> String {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let t = text(dir);
            if t.contains(what) {
                return t;
            }
            assert!(Instant::now() < deadline, "no {what:?} in {t}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    #[test]
    fn an_event_is_small() {
        assert!(std::mem::size_of::<Msg>() <= 64);
    }

    #[test]
    fn header_and_records() {
        let dir = tempfile::tempdir().unwrap();
        let tr = start(dir.path(), 1 << 30, CHANNEL);
        let h = tr.open(A, Some(7), false);
        assert_eq!(h, 1);
        let w = tr.open(B, None, true);
        assert_eq!(w, 2);
        tr.read(h, A, 0, 100, true, None);
        tr.write(w, B, 10, 5);
        tr.truncate(w, B, 3);
        tr.close_handle(h);
        tr.close_handle(w);
        tr.delete(B);
        tr.close();
        // Ignored after the close.
        tr.delete(A);
        let t = text(dir.path());
        let head: Vec<&str> = t.lines().take_while(|l| l.starts_with('#')).collect();
        assert_eq!(head[0], "# tierfs-trace 1");
        assert!(head[1].starts_with("# start "), "{head:?}");
        assert!(head[2].starts_with("# run "), "{head:?}");
        assert_eq!(
            head[3..],
            [
                "# chunk 4194304",
                "# slot 65536",
                "# l1 107374182400 6442450944 21474836480",
                "# upload_delay 60000",
                "# chunk_quiet 45000",
                "# read_cache 10737418240 3600000 4",
                "# whole_fetch 0",
                "# default tiered",
                "# rule staging pinned 1",
                "# rule /media/tv shows\\t2 tiered 0",
            ]
        );
        let a = A.to_string();
        let b = B.to_string();
        assert_eq!(
            records(&t),
            [
                format!("O\tt\t1\t{a}\t7\t0"),
                format!("O\tt\t2\t{b}\t-\t1"),
                // The write is pending until the truncation, the read
                // until the close of its handle.
                format!("W\tt\t2\t{b}\t10\t5\t-"),
                format!("T\tt\t2\t{b}\t3"),
                format!("R\tt\t1\t{a}\t0\t100\t2\t-"),
                "C\tt\t1".to_string(),
                "C\tt\t2".to_string(),
                format!("D\tt\t{b}"),
            ]
        );
        // The times are milliseconds since the epoch.
        let t0: u64 = t
            .lines()
            .last()
            .unwrap()
            .split('\t')
            .nth(1)
            .unwrap()
            .parse()
            .unwrap();
        assert!(t0.abs_diff(now_ms()) < 60_000, "{t0}");
    }

    #[test]
    fn contiguous_reads_and_writes_merge() {
        let dir = tempfile::tempdir().unwrap();
        let tr = start(dir.path(), 1 << 30, CHANNEL);
        let h = tr.open(A, None, true);
        let a = A.to_string();
        // Three contiguous reads from L2: one record.
        tr.read(h, A, 0, 100, true, None);
        tr.read(h, A, 100, 50, true, None);
        tr.read(h, A, 150, 50, true, None);
        // A gap, another layer, another blob: new records.
        tr.read(h, A, 300, 10, true, None);
        tr.read(h, A, 310, 10, false, None);
        tr.read(h, B, 320, 10, false, None);
        // Writes merge the same way, and not with reads.
        tr.write(h, B, 330, 10);
        tr.write(h, B, 340, 10);
        tr.write(h, B, 0, 1);
        // Another handle does not end the pending record of the first.
        let g = tr.open(B, None, false);
        tr.read(g, B, 0, 10, false, None);
        tr.write(h, B, 1, 1);
        tr.close();
        let b = B.to_string();
        let r = records(&text(dir.path()));
        assert_eq!(
            r[..7],
            [
                format!("O\tt\t1\t{a}\t-\t1"),
                format!("R\tt\t1\t{a}\t0\t200\t2\t-"),
                format!("R\tt\t1\t{a}\t300\t10\t2\t-"),
                format!("R\tt\t1\t{a}\t310\t10\t1\t-"),
                format!("R\tt\t1\t{b}\t320\t10\t1\t-"),
                format!("W\tt\t1\t{b}\t330\t20\t-"),
                format!("O\tt\t2\t{b}\t-\t0"),
            ]
        );
        // The end writes the pending records in no particular order.
        let mut tail = r[7..].to_vec();
        tail.sort();
        assert_eq!(
            tail,
            [
                format!("R\tt\t2\t{b}\t0\t10\t1\t-"),
                format!("W\tt\t1\t{b}\t0\t2\t-"),
            ]
        );
    }

    /// With metrics, a read without a hint takes the rule of the last read
    /// of its blob that had one, if the metrics do not track the blob.
    #[test]
    fn rules_come_from_hints_and_the_metrics() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = TraceConfig {
            path: dir.path().join("trace.tsv"),
            max_size: 1 << 30,
        };
        let m = Arc::new(Metrics::new());
        let tr = Trace::start_with(cfg, header(), Some(m), CHANNEL, Merge::LONG).expect("start");
        let h = tr.open(A, None, false);
        tr.read(h, A, 0, 10, true, Some(RuleLabel::DEFAULT));
        tr.read(h, A, 100, 10, false, None);
        tr.read(h, B, 0, 10, false, None);
        tr.close();
        let rules: Vec<String> = records(&text(dir.path()))
            .iter()
            .filter(|l| l.starts_with("R\t"))
            .map(|l| l.rsplit('\t').next().unwrap().to_string())
            .collect();
        assert_eq!(rules, ["default", "default", "untracked"]);
    }

    /// A `P` record carries the blob's state and rule, and its rule wins
    /// over the hints and the metrics from then on, until the delete.
    #[test]
    fn a_policy_record_relabels_the_blob() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = TraceConfig {
            path: dir.path().join("trace.tsv"),
            max_size: 1 << 30,
        };
        let m = Arc::new(Metrics::new());
        let tr = Trace::start_with(cfg, header(), Some(m), CHANNEL, Merge::LONG).expect("start");
        let h = tr.open(A, None, false);
        tr.policy(A, true, false, Some(RuleLabel::DEFAULT));
        tr.read(h, A, 0, 10, true, Some(RuleLabel::UNTRACKED));
        tr.write(h, A, 50, 5);
        tr.delete(A);
        tr.read(h, A, 100, 10, true, Some(RuleLabel::UNTRACKED));
        tr.policy(B, false, true, None);
        tr.close();
        let r = records(&text(dir.path()));
        assert_eq!(
            r[1..],
            [
                format!("P\tt\t{A}\tpinned\t0\tdefault"),
                format!("R\tt\t1\t{A}\t0\t10\t2\tdefault"),
                format!("D\tt\t{A}"),
                // Pending until the next read of its handle.
                format!("W\tt\t1\t{A}\t50\t5\tdefault"),
                format!("P\tt\t{B}\ttiered\t1\t-"),
                format!("R\tt\t1\t{A}\t100\t10\t2\tuntracked"),
            ]
        );
    }

    #[test]
    fn a_close_and_the_age_limit_write_the_pending_record() {
        let dir = tempfile::tempdir().unwrap();
        let tr = start_merge(dir.path(), 1 << 30, CHANNEL, Merge::DEFAULT);
        let h = tr.open(A, None, false);
        let g = tr.open(B, None, false);
        tr.read(h, A, 0, 10, true, None);
        tr.close_handle(h);
        // Written and flushed within a second, without the end.
        let t = wait_for(dir.path(), "C\t");
        let a = A.to_string();
        let r = records(&t);
        assert_eq!(
            r[2..],
            [format!("R\tt\t1\t{a}\t0\t10\t2\t-"), "C\tt\t1".into()]
        );
        // A pending record of an open handle is written once it is a
        // second old.
        let started = Instant::now();
        tr.read(g, B, 5, 10, false, None);
        let b = B.to_string();
        let want = format!("R\t{{}}\t2\t{b}\t5\t10\t1\t-");
        let want = want.split("{}").nth(1).unwrap().to_string();
        let t = wait_for(dir.path(), &want);
        assert!(started.elapsed() >= Duration::from_millis(900));
        assert_eq!(records(&t)[4], format!("R\tt\t2\t{b}\t5\t10\t1\t-"));
        tr.close();
    }

    #[test]
    fn the_file_rotates_at_max_size() {
        let dir = tempfile::tempdir().unwrap();
        let tr = start(dir.path(), 2_000, CHANNEL);
        for i in 0..100 {
            tr.delete(BlobId(i));
        }
        tr.close();
        let cur = text(dir.path());
        let old = std::fs::read_to_string(dir.path().join("trace.tsv.1")).unwrap();
        for t in [&cur, &old] {
            assert!(t.starts_with("# tierfs-trace 1\n"), "{t}");
        }
        // Full before the rename, by at most one line.
        assert!(old.len() >= 2_000 && old.len() < 2_100, "{}", old.len());
        assert!(cur.len() < 2_100, "{}", cur.len());
        // The older file and the current one hold the newest records,
        // without a gap.
        let all: Vec<String> = records(&old).into_iter().chain(records(&cur)).collect();
        let first = 100 - all.len() as u128;
        let want: Vec<String> = (first..100)
            .map(|i| format!("D\tt\t{}", BlobId(i)))
            .collect();
        assert_eq!(all, want);
    }

    #[test]
    fn a_restart_appends_with_a_new_header() {
        let dir = tempfile::tempdir().unwrap();
        // A last line that a crash cut short.
        std::fs::write(dir.path().join("trace.tsv"), "# tierfs-trace 1\nD\t1\t0").unwrap();
        let tr = start(dir.path(), 1 << 30, CHANNEL);
        tr.delete(A);
        tr.close();
        let t = text(dir.path());
        assert!(
            t.starts_with("# tierfs-trace 1\nD\t1\t0\n# tierfs-trace 1\n"),
            "{t}"
        );
        assert_eq!(records(&t).last().unwrap(), &format!("D\tt\t{A}"));
    }

    #[test]
    fn dropped_events_leave_an_x_record() {
        let dir = tempfile::tempdir().unwrap();
        let tr = start(dir.path(), 1 << 30, 1);
        const N: u64 = 50;
        {
            let _g = lock(&tr.pause);
            for i in 0..N {
                tr.delete(BlobId(u128::from(i)));
            }
        }
        // Waits until the channel has room again.
        let deadline = Instant::now() + Duration::from_secs(5);
        while !tr
            .tx
            .try_send(Msg::Event(Event::Delete {
                t: now_ms(),
                blob: A,
            }))
            .is_ok()
        {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(5));
        }
        tr.close();
        let r = records(&text(dir.path()));
        let deletes = r.iter().filter(|l| l.starts_with("D\t")).count() as u64;
        let xs: Vec<&String> = r.iter().filter(|l| l.starts_with("X\t")).collect();
        assert_eq!(xs.len(), 1, "{r:?}");
        let dropped: u64 = xs[0].split('\t').nth(2).unwrap().parse().unwrap();
        assert!(dropped > 0);
        assert_eq!(deletes - 1 + dropped, N, "{r:?}");
        // The writer notes the drops before the first record it writes
        // after them, so before the record of the event sent last.
        let x = r.iter().position(|l| l.starts_with("X\t")).unwrap();
        assert!(x < r.len() - 1, "{r:?}");
        assert_eq!(r[r.len() - 1], format!("D\tt\t{A}"));
    }

    #[test]
    fn the_close_drains_the_channel() {
        let dir = tempfile::tempdir().unwrap();
        let tr = start(dir.path(), 1 << 30, CHANNEL);
        const N: u64 = 20_000;
        let h = tr.open(A, None, false);
        for i in 0..N {
            // Not contiguous: no merging.
            tr.read(h, A, i * 2, 1, true, None);
        }
        tr.close();
        let r = records(&text(dir.path()));
        assert_eq!(r.len() as u64, N + 1);
        assert_eq!(
            r.last().unwrap(),
            &format!("R\tt\t1\t{A}\t{}\t1\t2\t-", (N - 1) * 2)
        );
    }

    #[test]
    fn a_write_error_stops_the_trace() {
        let dir = tempfile::tempdir().unwrap();
        let tr = start(dir.path(), 2_000, CHANNEL);
        // Without the file the rename of the rotation fails.
        std::fs::remove_file(dir.path().join("trace.tsv")).unwrap();
        for i in 0..100 {
            tr.delete(BlobId(i));
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while !tr.off.load(Ordering::SeqCst) {
            assert!(Instant::now() < deadline, "the trace did not stop");
            std::thread::sleep(Duration::from_millis(5));
        }
        // Later events are ignored, and the close returns.
        tr.delete(A);
        tr.close();
    }
}
