//! Prometheus metrics of tierfs.
//!
//! [`Metrics`] holds every series and offers typed methods for the tier and
//! fuse layers, so callers never deal with metric names or label strings.
//! Share it as `Arc<Metrics>`; all methods take `&self`. [`serve`] exposes
//! it over HTTP in the OpenMetrics text format.
//!
//! The main question these metrics answer is whether whole-blob eviction is
//! good enough. The signals for that are `evict_coverage_ratio` (how much of
//! a blob was read while it was in L1) and `refetch_*` (blobs fetched back
//! from L2 soon after they were evicted). Coverage is measured by the
//! [`CoverageTracker`] inside `Metrics`.
//!
//! Integration notes:
//! - At startup, call [`Metrics::l1_restored`] for every blob already in L1.
//!   Evictions of blobs the tracker does not know only count in
//!   `evict_untracked_*`.
//! - Call [`Metrics::l1_resident`] when a blob is created in L1 and whenever
//!   a write changes its size. Report sizes only after the `set_len` or
//!   write that produced them succeeded. Tracked sizes are capped at
//!   [`MAX_TRACKED_SIZE`].
//! - Whole-blob fetch: call [`Metrics::fetch_started`] on every read that
//!   goes through a fetch in progress, before that read's
//!   [`Metrics::read_at`], so the read counts toward the coverage of the
//!   fetched copy. Repeated calls while a fetch is pending keep the coverage
//!   gathered so far. Call [`Metrics::fetch`] only when a copy into L1
//!   actually completed and [`Metrics::fetch_failed`] only when a copy
//!   failed. Call neither when the fetch found the blob already in L1.
//! - Report every read with [`Metrics::read_at`], including reads served
//!   from L2 and reads served from the temporary blob of a fetch (as L1). A
//!   read from L2 that starts no fetch (read-through) has no coverage entry:
//!   report it with [`Metrics::read_with_rule`] and the rule the caller
//!   looked up for the blob, so `read_bytes_total{source="l2"}` keeps its
//!   rule.
//! - Report every admission decision on a read of a blob not in L1 with
//!   [`Metrics::fetch_admission`], and call [`Metrics::evict_open`] before
//!   [`Metrics::evict`] for a blob evicted while read handles are open.
//! - Bind the HTTP server ([`serve`], config key `metrics_listen`) to a
//!   trusted interface only. It bounds the time per connection but not the
//!   number of connections.
//!
//! Reading the coverage metrics: origin "written" includes the reads an
//! application makes while writing and verifying a file, so it overstates
//! how much of a blob is used later. For the decision on chunk-wise eviction,
//! use the series with origin="fetched".
//!
//! # The `rule` label
//!
//! Every tiering series (reads, fetches, uploads, evictions, refetches,
//! coverage, idle and residency times, the per-rule L1 gauges) has a `rule`
//! label: the `name` of the config rule whose path matches the blob, the
//! rule path if the rule has no name, or "default" if no rule matches.
//! Cardinality is bounded by the number of rules plus two.
//!
//! A blob's rule is resolved when its tracking entry starts (creation in
//! L1, fetch, or restore at startup), from the paths of the inodes that
//! reference it ([`Metrics::rule_for_paths`] with the first path), and is
//! stored on the entry. Reads use the stored rule. The tier engine resolves
//! it again at upload and at eviction ([`Metrics::relabel`], one path
//! lookup per upload or eviction), so a file written under one rule and
//! moved under another counts its upload, eviction, coverage, idle and
//! residency time under the rule of its current location. Reads before the
//! next upload or eviction keep the old label.
//! Events of blobs without an entry (for example an upload of a blob that
//! was in L1 before a restart without metrics) use `rule="untracked"`.
//!
//! Example PromQL. Per rule, the read coverage of fetched blobs over 1 GiB:
//!
//! ```text
//! sum by (rule) (rate(tierfs_evict_coverage_bytes_total{kind="read",origin="fetched",size="gt1g"}[1d]))
//!   / sum by (rule) (rate(tierfs_evict_coverage_bytes_total{origin="fetched",size="gt1g"}[1d]))
//! ```
//!
//! The same over all rules: plain `sum` on both sides. Both sides of a
//! ratio must end up with the same labels: `sum without (rule)` alone keeps
//! `kind` on one side only and matches nothing, so drop every label that
//! differs (`sum without (rule, kind)` on both sides) or use plain `sum`:
//!
//! ```text
//! sum(rate(tierfs_evict_coverage_bytes_total{kind="read",origin="fetched",size="gt1g"}[1d]))
//!   / sum(rate(tierfs_evict_coverage_bytes_total{origin="fetched",size="gt1g"}[1d]))
//! ```
//!
//! The L1 hit ratio by bytes, aggregated over rules:
//!
//! ```text
//! sum(rate(tierfs_read_bytes_total{source="l1"}[5m]))
//!   / sum(rate(tierfs_read_bytes_total[5m]))
//! ```
//!
//! For a single series family without other differing labels, such as
//! `tierfs_fetch_bytes_total`, `sum without (rule)` is the aggregate view.
//!
//! # Thrashing and waste
//!
//! - Thrash rate, refetches per eviction (per rule; plain `sum` on both
//!   sides for the total):
//!   `sum by (rule) (rate(tierfs_refetch_blobs_total[1d])) / sum by (rule) (rate(tierfs_evict_blobs_total[1d]))`.
//!   `refetch_interval_seconds` shows how soon the refetches come.
//! - Wasted fetch bytes, unread bytes of fetched blobs per fetched byte:
//!   `sum by (rule) (rate(tierfs_evict_coverage_bytes_total{kind="unread",origin="fetched"}[1d])) / sum by (rule) (rate(tierfs_fetch_bytes_total[1d]))`.
//!   This counts a blob when it is evicted, so it lags the fetches.
//! - `evict_idle_seconds`: the time since the last access at eviction. The
//!   engine updates the last access on open and on reads (at most once a
//!   second per handle), not on writes or close. Many short idle times mean
//!   space pressure evicts blobs that are still in use (thrashing); long
//!   ones mean nobody wanted them anymore.
//! - `evict_residency_seconds`: the time from creation, fetch or startup to
//!   eviction.
//!
//! # Fetch admission and open evictions
//!
//! - `fetch_admissions_total{reason, rule}`: decisions on reads of blobs not
//!   in L1. `reason` is one of `episodes`, `bytes`, `pinned` (admitted: the
//!   engine fetches the whole blob) or `denied_space`, `denied_size`
//!   (denied: the reads stay on L2). Reads that meet neither admission rule
//!   make no decision and are not counted. Five reasons per rule, so the
//!   series count is five times the rules plus two.
//!   Admitted share per rule:
//!   `sum by (rule) (rate(tierfs_fetch_admissions_total{reason=~"episodes|bytes|pinned"}[1h])) / sum by (rule) (rate(tierfs_fetch_admissions_total[1h]))`.
//!   Many `denied_space` decisions mean L1 is too small for the blobs read
//!   repeatedly; many `denied_size` ones that `max_fetch_fraction` keeps
//!   large blobs on L2.
//! - Read-through traffic, the bytes served from L2 without landing in L1
//!   first, is `read_bytes_total{source="l2"}` per rule. It also contains
//!   the chunks a read copies into a running fetch.
//! - `evict_open_blobs_total{rule}`: evictions of blobs with open read
//!   handles (also counted in `evict_blobs_total`). The handles go on
//!   reading from L2.
//!
//! # Chunks and write backpressure
//!
//! - `chunks_dirty{rule}`: chunks waiting for upload, over the blobs that
//!   are uploaded (tiered or under an `upload_early` rule), set with the
//!   other gauges.
//! - `slots_uploaded_total{rule}`: 64 KiB slots written to L2 by chunk
//!   uploads (a slot of zeros is a hole in L2 and does not count). Their
//!   bytes also count in `upload_bytes_total`.
//! - `upload_blobs_total{rule}` counts whole-blob uploads, and blobs whose
//!   chunk uploads are done: a sync point made the blob clean and no
//!   writer is registered. A sync point with a writer open (`bound`,
//!   `fsync`) that leaves the blob clean counts it when the last writer
//!   closes, if it is still clean then; otherwise the next sync point
//!   counts it. So a file written for hours with many sync points counts
//!   once. `upload_seconds` times whole-blob uploads only; sync points
//!   have `sync_point_seconds`.
//! - `slots_reuploaded_total{rule}`: slot uploads of slots that L2 had
//!   data for already (written again after their upload, or the second
//!   half of a slot that a write boundary split). With
//!   `slots_uploaded_total` it shows how much of the uploading is
//!   repeated.
//! - `chunks_uploaded_early_total{rule}`: chunks of `upload_early` files
//!   that a sync point made clean with data uploaded while the file could
//!   still be written.
//! - `chunks_punched_total{rule}`: uploaded chunks punched out of L1 by the
//!   second eviction stage.
//! - `chunks_reuploaded_total{rule}`: chunks that a sync point made clean
//!   with new data and that were clean in L2 before (written again after
//!   their upload). With `chunks_uploaded_early_total` it shows how often
//!   writes hit chunks after `chunk_quiet`.
//! - `sync_points_total{reason}` and `sync_point_seconds{reason}`: sync
//!   points (the sync of L2 and L1 and the commit that marks uploaded
//!   chunks clean) and how long they took, by reason: `complete` (a blob
//!   with every slot uploaded and no writer), `bound` (the unsynced bytes
//!   or the age reached their limit), `fsync` (an application synced the
//!   file), `evict` (the evictor needs the chunks clean to punch them) and
//!   `shutdown`.
//! - `unsynced_bytes`: bytes uploaded to L2 and not yet covered by a sync
//!   point. A crash makes the engine upload them again.
//! - `slot_hole_errors_total{rule}`: reads from L2 of a slot whose `data`
//!   bit is set but that L2 returned as a hole (all zeros). The read failed
//!   with `EIO`. Any value above 0 means L2 lost data that it had
//!   confirmed with a sync.
//! - `chunks_refilled_total{cause, rule}`: punched chunks brought back from
//!   L2 into L1, because a write touched them (`cause="write"`) or because
//!   the whole blob was brought back (`cause="fill"`: `ensure_l1` or an
//!   admitted read).
//! - `write_wait_seconds{rule}`: how long writes waited for L1 space
//!   (only writes that waited), and `write_wait_timeouts_total{rule}` the
//!   writes that gave up after `write_wait_timeout`.
//! - The read cache (chunks that reads keep in L1, see the tier engine):
//!   `read_cache_hit_bytes_total{rule}` counts the bytes reads took from
//!   cached chunks in L1, `read_cache_miss_bytes_total{rule}` the bytes
//!   reads took from L2 (read-through of chunks not in L1, without a whole
//!   fetch). `read_cache_admitted_chunks_total{rule}` counts chunks that a
//!   second read brought into the cache, `read_cache_evicted_chunks_total{rule}`
//!   cached chunks punched out of L1 again (over the budget or for space).
//!   `prefetch_bytes_total{rule}` counts the bytes read ahead for
//!   sequential readers, `prefetch_hit_bytes_total{rule}` the bytes reads
//!   then took from such chunks. `read_cache_skipped_fills_total{reason,
//!   rule}` counts fills of the cache that did not run: `busy` (another
//!   job held the blob), `no_room` (L1 would drop below `min_free`),
//!   `queue_full` (more fills waited than the queue holds). A chunk that a
//!   second read admitted and whose fill did not run is admitted by its
//!   next read. The gauges `read_cache_bytes` and `read_cache_budget_bytes`
//!   compare the cache with its budget.
//!
//! # L2 health
//!
//! These series exist only after [`Metrics::with_l2`], which the binary
//! calls when the config has `[l2]`.
//!
//! - `l2_errors_total{op, errno}`: failed L2 operations, counted once each
//!   where the call into the L2 store fails (the tier engine wraps the L2
//!   store for that). `op` is one of the [`L2Op`] values: `open`, `read`,
//!   `write`, `sync`, `delete`, `statfs`. `errno` is a symbolic name for
//!   the codes an unreachable or broken L2 usually returns (EHOSTDOWN,
//!   EIO, EACCES, ENOENT, ENOSPC, ETIMEDOUT, ECONNRESET, ENOMEM, EAGAIN,
//!   ESTALE, EPERM, ENOTCONN), and `other` for every other code. All
//!   6 x 13 series exist from the start at 0, so the first failure of a
//!   pair shows as an increase.
//! - `l2_up`: 1 while the last statfs of L2 succeeded, 0 after it failed
//!   (and before the first answer). The thread `tier-l2-space` asks every
//!   2 s; while a statfs hangs, the gauge keeps its last value.
//! - `l2_last_ok_timestamp_seconds`: the Unix time of the last successful
//!   statfs of L2, 0 before the first. Unlike `l2_up` it also shows a
//!   statfs that hangs.
//!
//! Alerts: `tierfs_l2_up == 0` for 5 minutes,
//! `tierfs_l2_last_ok_timestamp_seconds > 0 and time() -
//! tierfs_l2_last_ok_timestamp_seconds > 120` for 1 minute (the gauge is 0
//! until the first answer after a start), and
//! `sum by (instance, op, errno) (increase(tierfs_l2_errors_total[10m])) > 0`
//! (the README has rules that leave out short bursts of failed writes).

mod coverage;
mod server;

use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::{exponential_buckets, Histogram};
use prometheus_client::registry::Registry;
use tierfs_core::{BlobId, Error, Layer, Policy, Result};

pub use coverage::{Coverage, CoverageTracker, Origin, GRANULE, MAX_TRACKED_SIZE};
pub use server::{serve, serve_listener};

/// Buckets of `evict_coverage_ratio`.
pub const COVERAGE_BUCKETS: [f64; 7] = [0.01, 0.05, 0.1, 0.25, 0.5, 0.75, 1.0];

/// Value of the `rule` label for blobs whose path matches no config rule.
pub const DEFAULT_RULE: &str = "default";
/// Value of the `rule` label for events of blobs the coverage tracker does
/// not know (so their rule was never resolved).
pub const UNTRACKED_RULE: &str = "untracked";

/// The value of the `rule` label of a blob, resolved once when its tracking
/// entry starts (see [`Metrics::rule_for_paths`]). Cheap to copy.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RuleLabel(u32);

impl RuleLabel {
    /// `rule="default"`: the path matches no config rule.
    pub const DEFAULT: RuleLabel = RuleLabel(0);
    /// `rule="untracked"`.
    pub const UNTRACKED: RuleLabel = RuleLabel(1);
}

/// Maps a path inside the mount to the config rule that matches it.
/// Implemented by the binary on top of the config.
pub trait RuleMatcher: Send + Sync {
    /// Index into the rule names given to [`Metrics::with_rules`] of the
    /// rule that matches `path`, or `None` if no rule matches.
    fn rule_index(&self, path: &Path) -> Option<usize>;
}

/// Settings of [`Metrics`].
#[derive(Clone, Debug)]
pub struct MetricsConfig {
    /// A fetch of a blob within this time after its eviction counts as a
    /// refetch.
    pub refetch_window: Duration,
    /// Most entries in the refetch map. This bounds the entries, including
    /// stale ones left by a blob evicted twice or forgotten, so the number of
    /// live evictions remembered can be lower. When full, the oldest entry is
    /// dropped (counted in `refetch_dropped_total` if it was live). Each
    /// entry costs about 100 bytes.
    pub refetch_capacity: usize,
}

impl Default for MetricsConfig {
    fn default() -> Self {
        MetricsConfig {
            refetch_window: Duration::from_secs(24 * 3600),
            refetch_capacity: 100_000,
        }
    }
}

/// FUSE operations, the values of the `op` label.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum FuseOp {
    Lookup,
    Forget,
    Getattr,
    Setattr,
    Readlink,
    Mknod,
    Mkdir,
    Unlink,
    Rmdir,
    Symlink,
    Rename,
    Link,
    Open,
    Read,
    Write,
    Flush,
    Release,
    Fsync,
    Opendir,
    Readdir,
    Releasedir,
    Fsyncdir,
    Statfs,
    Setxattr,
    Getxattr,
    Listxattr,
    Removexattr,
    Access,
    Create,
    Fallocate,
    Lseek,
    CopyFileRange,
    /// Any operation not listed above.
    Other,
}

impl FuseOp {
    /// Every operation, in declaration order.
    pub const ALL: [FuseOp; 33] = [
        FuseOp::Lookup,
        FuseOp::Forget,
        FuseOp::Getattr,
        FuseOp::Setattr,
        FuseOp::Readlink,
        FuseOp::Mknod,
        FuseOp::Mkdir,
        FuseOp::Unlink,
        FuseOp::Rmdir,
        FuseOp::Symlink,
        FuseOp::Rename,
        FuseOp::Link,
        FuseOp::Open,
        FuseOp::Read,
        FuseOp::Write,
        FuseOp::Flush,
        FuseOp::Release,
        FuseOp::Fsync,
        FuseOp::Opendir,
        FuseOp::Readdir,
        FuseOp::Releasedir,
        FuseOp::Fsyncdir,
        FuseOp::Statfs,
        FuseOp::Setxattr,
        FuseOp::Getxattr,
        FuseOp::Listxattr,
        FuseOp::Removexattr,
        FuseOp::Access,
        FuseOp::Create,
        FuseOp::Fallocate,
        FuseOp::Lseek,
        FuseOp::CopyFileRange,
        FuseOp::Other,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            FuseOp::Lookup => "lookup",
            FuseOp::Forget => "forget",
            FuseOp::Getattr => "getattr",
            FuseOp::Setattr => "setattr",
            FuseOp::Readlink => "readlink",
            FuseOp::Mknod => "mknod",
            FuseOp::Mkdir => "mkdir",
            FuseOp::Unlink => "unlink",
            FuseOp::Rmdir => "rmdir",
            FuseOp::Symlink => "symlink",
            FuseOp::Rename => "rename",
            FuseOp::Link => "link",
            FuseOp::Open => "open",
            FuseOp::Read => "read",
            FuseOp::Write => "write",
            FuseOp::Flush => "flush",
            FuseOp::Release => "release",
            FuseOp::Fsync => "fsync",
            FuseOp::Opendir => "opendir",
            FuseOp::Readdir => "readdir",
            FuseOp::Releasedir => "releasedir",
            FuseOp::Fsyncdir => "fsyncdir",
            FuseOp::Statfs => "statfs",
            FuseOp::Setxattr => "setxattr",
            FuseOp::Getxattr => "getxattr",
            FuseOp::Listxattr => "listxattr",
            FuseOp::Removexattr => "removexattr",
            FuseOp::Access => "access",
            FuseOp::Create => "create",
            FuseOp::Fallocate => "fallocate",
            FuseOp::Lseek => "lseek",
            FuseOp::CopyFileRange => "copy_file_range",
            FuseOp::Other => "other",
        }
    }
}

/// Classes of L2 operations, the values of the `op` label of
/// `l2_errors_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum L2Op {
    /// Opening a blob, and the lookups by id or over all blobs (`exists`,
    /// `list`, `allocated`).
    Open,
    /// Reading a blob: its data, its length, its holes.
    Read,
    /// Writing a blob: creating, writing, truncating, punching and
    /// committing it.
    Write,
    /// Syncing a blob to stable storage.
    Sync,
    /// Deleting a blob or its temporary copy.
    Delete,
    /// Asking for the space of the filesystem.
    Statfs,
}

impl L2Op {
    /// Every operation, in declaration order.
    pub const ALL: [L2Op; 6] = [
        L2Op::Open,
        L2Op::Read,
        L2Op::Write,
        L2Op::Sync,
        L2Op::Delete,
        L2Op::Statfs,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            L2Op::Open => "open",
            L2Op::Read => "read",
            L2Op::Write => "write",
            L2Op::Sync => "sync",
            L2Op::Delete => "delete",
            L2Op::Statfs => "statfs",
        }
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct SourceRuleLabels {
    source: &'static str,
    rule: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct RuleLabels {
    rule: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct CauseRuleLabels {
    cause: &'static str,
    rule: String,
}

/// Why punched chunks were brought back from L2 into L1: the values of the
/// `cause` label of `chunks_refilled_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Refill {
    /// A write touched the chunk.
    Write,
    /// The whole blob was brought back into L1: `ensure_l1` (a writer, the
    /// pin thread) or an admitted read.
    Fill,
}

impl Refill {
    pub const ALL: [Refill; 2] = [Refill::Write, Refill::Fill];

    pub fn as_str(self) -> &'static str {
        match self {
            Refill::Write => "write",
            Refill::Fill => "fill",
        }
    }
}

/// Why a sync point ran: the values of the `reason` label of
/// `sync_points_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SyncReason {
    /// Every slot of the blob is uploaded and no writer is registered.
    Complete,
    /// The unsynced bytes or their age reached the configured bound.
    Bound,
    /// An application synced the file.
    Fsync,
    /// The evictor needs uploaded chunks clean to punch them.
    Evict,
    /// The engine stops.
    Shutdown,
}

impl SyncReason {
    pub const ALL: [SyncReason; 5] = [
        SyncReason::Complete,
        SyncReason::Bound,
        SyncReason::Fsync,
        SyncReason::Evict,
        SyncReason::Shutdown,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            SyncReason::Complete => "complete",
            SyncReason::Bound => "bound",
            SyncReason::Fsync => "fsync",
            SyncReason::Evict => "evict",
            SyncReason::Shutdown => "shutdown",
        }
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ReasonLabels {
    reason: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ReasonRuleLabels {
    reason: &'static str,
    rule: String,
}

/// An admission decision on a read of a blob that is not in L1: whether the
/// engine starts a whole-blob fetch, and why. The values of the `reason`
/// label of `fetch_admissions_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Admission {
    /// Admitted: a second read episode within the admit window.
    Episodes,
    /// Admitted: one episode read more than the byte limit.
    Bytes,
    /// Admitted: a pinned inode uses the blob.
    Pinned,
    /// Denied: the blob does not fit into the free L1 space, even after
    /// an eviction pass.
    DeniedSpace,
    /// Denied: the blob is larger than the allowed fraction of L1.
    DeniedSize,
}

/// Why a fill of the read cache did not run: the values of the `reason`
/// label of `read_cache_skipped_fills_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CacheSkip {
    /// Another job held the blob's claim.
    Busy,
    /// L1 would drop below `min_free`.
    NoRoom,
    /// The queue of the fetch workers was full.
    QueueFull,
}

impl CacheSkip {
    /// Every reason, in declaration order.
    pub const ALL: [CacheSkip; 3] = [CacheSkip::Busy, CacheSkip::NoRoom, CacheSkip::QueueFull];

    pub fn as_str(self) -> &'static str {
        match self {
            CacheSkip::Busy => "busy",
            CacheSkip::NoRoom => "no_room",
            CacheSkip::QueueFull => "queue_full",
        }
    }
}

impl Admission {
    /// Every decision, in declaration order.
    pub const ALL: [Admission; 5] = [
        Admission::Episodes,
        Admission::Bytes,
        Admission::Pinned,
        Admission::DeniedSpace,
        Admission::DeniedSize,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Admission::Episodes => "episodes",
            Admission::Bytes => "bytes",
            Admission::Pinned => "pinned",
            Admission::DeniedSpace => "denied_space",
            Admission::DeniedSize => "denied_size",
        }
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct PolicyLabels {
    policy: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct CoverageLabels {
    origin: &'static str,
    size: &'static str,
    rule: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct CoverageBytesLabels {
    kind: &'static str,
    origin: &'static str,
    size: &'static str,
    rule: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct OpLabels {
    op: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct OpErrnoLabels {
    op: &'static str,
    errno: Cow<'static, str>,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct L2ErrorLabels {
    op: &'static str,
    errno: &'static str,
}

/// The values of the `errno` label of `l2_errors_total`, besides "other".
pub const L2_ERRNOS: [&str; 12] = [
    "EHOSTDOWN",
    "EIO",
    "EACCES",
    "ENOENT",
    "ENOSPC",
    "ETIMEDOUT",
    "ECONNRESET",
    "ENOMEM",
    "EAGAIN",
    "ESTALE",
    "EPERM",
    "ENOTCONN",
];

/// The `errno` label of `l2_errors_total`: one of [`L2_ERRNOS`], or
/// "other". Unlike the label of `fuse_errors_total` it has no numbers, so
/// the series stay at 13 per operation.
pub fn l2_errno_label(errno: i32) -> &'static str {
    match errno {
        libc::EHOSTDOWN => "EHOSTDOWN",
        libc::EIO => "EIO",
        libc::EACCES => "EACCES",
        libc::ENOENT => "ENOENT",
        libc::ENOSPC => "ENOSPC",
        libc::ETIMEDOUT => "ETIMEDOUT",
        libc::ECONNRESET => "ECONNRESET",
        libc::ENOMEM => "ENOMEM",
        libc::EAGAIN => "EAGAIN",
        libc::ESTALE => "ESTALE",
        libc::EPERM => "EPERM",
        libc::ENOTCONN => "ENOTCONN",
        _ => "other",
    }
}

fn layer_label(l: Layer) -> &'static str {
    match l {
        Layer::L1 => "l1",
        Layer::L2 => "l2",
    }
}

fn layer_index(l: Layer) -> usize {
    match l {
        Layer::L1 => 0,
        Layer::L2 => 1,
    }
}

fn policy_label(p: Policy) -> PolicyLabels {
    PolicyLabels {
        policy: match p {
            Policy::Pinned => "pinned",
            Policy::Tiered => "tiered",
        },
    }
}

/// Values of the `size` label of `evict_coverage_ratio`.
const SIZE_CLASSES: [&str; 3] = ["le4m", "le1g", "gt1g"];

fn size_class(size: u64) -> &'static str {
    if size <= 4 << 20 {
        "le4m"
    } else if size <= 1 << 30 {
        "le1g"
    } else {
        "gt1g"
    }
}

/// The `errno` label: the symbolic name for common values, the number for
/// other values in 1..=133 (the Linux errno range), "other" beyond that.
fn errno_label(errno: i32) -> Cow<'static, str> {
    let name = match errno {
        libc::EPERM => "EPERM",
        libc::ENOENT => "ENOENT",
        libc::EINTR => "EINTR",
        libc::EIO => "EIO",
        libc::ENXIO => "ENXIO",
        libc::EBADF => "EBADF",
        libc::EAGAIN => "EAGAIN",
        libc::ENOMEM => "ENOMEM",
        libc::EACCES => "EACCES",
        libc::EBUSY => "EBUSY",
        libc::EEXIST => "EEXIST",
        libc::EXDEV => "EXDEV",
        libc::ENOTDIR => "ENOTDIR",
        libc::EISDIR => "EISDIR",
        libc::EINVAL => "EINVAL",
        libc::EFBIG => "EFBIG",
        libc::ENOSPC => "ENOSPC",
        libc::EROFS => "EROFS",
        libc::EMLINK => "EMLINK",
        libc::ERANGE => "ERANGE",
        libc::ENAMETOOLONG => "ENAMETOOLONG",
        libc::ENOSYS => "ENOSYS",
        libc::ENOTEMPTY => "ENOTEMPTY",
        libc::ELOOP => "ELOOP",
        libc::ENODATA => "ENODATA",
        libc::EOPNOTSUPP => "EOPNOTSUPP",
        libc::ETIMEDOUT => "ETIMEDOUT",
        libc::ESTALE => "ESTALE",
        libc::EDQUOT => "EDQUOT",
        n if (1..=133).contains(&n) => return Cow::Owned(n.to_string()),
        _ => "other",
    };
    Cow::Borrowed(name)
}

type U64Gauge = Gauge<u64, AtomicU64>;
type HistogramFamily<L> = Family<L, Histogram, fn() -> Histogram>;

fn coverage_histogram() -> Histogram {
    Histogram::new(COVERAGE_BUCKETS)
}

/// Recent evictions, for refetch detection. Bounded by `capacity`.
///
/// Each eviction gets a generation number. `order` may hold stale entries
/// for ids that were evicted again later (or forgotten); an entry in `order`
/// is live only if `by_id` has the same generation for its id.
struct RecentEvictions {
    window: Duration,
    capacity: usize,
    next_gen: u64,
    by_id: HashMap<BlobId, (Instant, u64)>,
    order: VecDeque<(Instant, u64, BlobId)>,
}

impl RecentEvictions {
    fn new(window: Duration, capacity: usize) -> Self {
        RecentEvictions {
            window,
            capacity,
            next_gen: 0,
            by_id: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    /// Pops the oldest entry. Returns true if it was live.
    fn pop_front(&mut self) -> bool {
        if let Some((_, gen, id)) = self.order.pop_front() {
            if self.by_id.get(&id).map(|&(_, g)| g) == Some(gen) {
                self.by_id.remove(&id);
                return true;
            }
        }
        false
    }

    fn prune(&mut self, now: Instant) {
        while let Some(&(t, _, _)) = self.order.front() {
            if now.saturating_duration_since(t) <= self.window {
                break;
            }
            self.pop_front();
        }
    }

    /// Records an eviction. Returns the number of live evictions dropped
    /// (before their window ended) to stay within the capacity.
    fn evicted(&mut self, id: BlobId, now: Instant) -> u64 {
        self.prune(now);
        if self.capacity == 0 {
            return 1;
        }
        let gen = self.next_gen;
        self.next_gen += 1;
        self.by_id.insert(id, (now, gen));
        self.order.push_back((now, gen, id));
        let mut dropped = 0;
        while self.order.len() > self.capacity {
            if self.pop_front() {
                dropped += 1;
            }
        }
        dropped
    }

    /// The time since the eviction of `id` if that was within the window.
    /// Forgets the eviction.
    fn fetched(&mut self, id: BlobId, now: Instant) -> Option<Duration> {
        self.prune(now);
        let (t, _) = self.by_id.remove(&id)?;
        let since = now.saturating_duration_since(t);
        (since <= self.window).then_some(since)
    }

    fn forget(&mut self, id: BlobId) {
        // The stale entry in `order` is skipped when it is popped.
        self.by_id.remove(&id);
    }
}

/// All tierfs metrics. Cheap to share as `Arc<Metrics>`.
pub struct Metrics {
    registry: Registry,
    coverage: CoverageTracker,
    recent_evictions: Mutex<RecentEvictions>,
    /// Values of the `rule` label, indexed by [`RuleLabel`]: "default",
    /// "untracked", then the configured rules.
    rule_names: Vec<String>,
    matcher: Option<Arc<dyn RuleMatcher>>,

    read_bytes: Family<SourceRuleLabels, Counter>,
    read_ops: Family<SourceRuleLabels, Counter>,
    /// Handles of the read series, indexed by rule label and then by
    /// `layer_index`, so a read does not look up the family.
    read_by_rule: Vec<[(Counter, Counter); 2]>,
    write_bytes: Family<PolicyLabels, Counter>,

    fetch_bytes: Family<RuleLabels, Counter>,
    fetch_blobs: Family<RuleLabels, Counter>,
    fetch_seconds: HistogramFamily<RuleLabels>,
    fetch_admissions: Family<ReasonRuleLabels, Counter>,

    upload_bytes: Family<RuleLabels, Counter>,
    upload_blobs: Family<RuleLabels, Counter>,
    upload_seconds: HistogramFamily<RuleLabels>,
    upload_failures: Family<RuleLabels, Counter>,
    upload_raced: Family<RuleLabels, Counter>,

    evict_bytes: Family<RuleLabels, Counter>,
    evict_blobs: Family<RuleLabels, Counter>,
    evict_open_blobs: Family<RuleLabels, Counter>,
    evict_untracked_blobs: Counter,
    evict_untracked_bytes: Counter,
    evict_idle_seconds: HistogramFamily<RuleLabels>,
    evict_residency_seconds: HistogramFamily<RuleLabels>,
    refetch_blobs: Family<RuleLabels, Counter>,
    refetch_bytes: Family<RuleLabels, Counter>,
    refetch_interval_seconds: HistogramFamily<RuleLabels>,
    refetch_dropped: Counter,
    evict_coverage_ratio: HistogramFamily<CoverageLabels>,
    evict_coverage_bytes: Family<CoverageBytesLabels, Counter>,

    l1_used_bytes: U64Gauge,
    l1_free_bytes: U64Gauge,
    l1_available_bytes: U64Gauge,
    l1_blobs: U64Gauge,
    l1_resident_bytes: Family<RuleLabels, U64Gauge>,
    l1_resident_blobs: Family<RuleLabels, U64Gauge>,
    chunks_dirty: Family<RuleLabels, U64Gauge>,
    chunks_uploaded_early: Family<RuleLabels, Counter>,
    chunks_punched: Family<RuleLabels, Counter>,
    chunks_reuploaded: Family<RuleLabels, Counter>,
    chunks_refilled: Family<CauseRuleLabels, Counter>,
    slots_uploaded: Family<RuleLabels, Counter>,
    slots_reuploaded: Family<RuleLabels, Counter>,
    slot_hole_errors: Family<RuleLabels, Counter>,
    sync_points: Family<ReasonLabels, Counter>,
    sync_point_seconds: Family<ReasonLabels, Histogram>,
    unsynced_bytes: U64Gauge,
    write_wait_seconds: HistogramFamily<RuleLabels>,
    write_wait_timeouts: Family<RuleLabels, Counter>,
    read_cache_hit_bytes: Family<RuleLabels, Counter>,
    read_cache_miss_bytes: Family<RuleLabels, Counter>,
    read_cache_admitted_chunks: Family<RuleLabels, Counter>,
    read_cache_evicted_chunks: Family<RuleLabels, Counter>,
    read_cache_skipped_fills: Family<ReasonRuleLabels, Counter>,
    prefetch_bytes: Family<RuleLabels, Counter>,
    prefetch_hit_bytes: Family<RuleLabels, Counter>,
    read_cache_bytes: U64Gauge,
    read_cache_budget_bytes: U64Gauge,
    dirty_blobs: U64Gauge,
    dirty_bytes: U64Gauge,
    open_handles: U64Gauge,

    fuse_ops: Family<OpLabels, Counter>,
    fuse_errors: Family<OpErrnoLabels, Counter>,

    /// Registered by [`Metrics::with_l2`] only.
    l2_errors: Family<L2ErrorLabels, Counter>,
    l2_up: U64Gauge,
    l2_last_ok: U64Gauge,
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

/// Buckets for whole-blob transfer times: 0.1 s to about 27 minutes.
fn transfer_buckets() -> impl Iterator<Item = f64> {
    exponential_buckets(0.1, 2.0, 15)
}

fn transfer_histogram() -> Histogram {
    Histogram::new(transfer_buckets())
}

/// Buckets for `write_wait_seconds`: 10 ms to about 22 minutes, so every
/// wait falls into a bucket: the configuration caps `write_wait_timeout` at
/// 15 minutes.
fn wait_histogram() -> Histogram {
    Histogram::new(exponential_buckets(0.01, 2.0, 18))
}

/// Buckets for `sync_point_seconds`: 1 ms to about 33 s.
fn sync_histogram() -> Histogram {
    Histogram::new(exponential_buckets(0.001, 2.0, 16))
}

/// Buckets for `refetch_interval_seconds`: 10 s to about 1.9 days.
fn refetch_interval_histogram() -> Histogram {
    Histogram::new(exponential_buckets(10.0, 2.0, 15))
}

/// Buckets for the idle and residency times at eviction: 1 s to about 48
/// days, in steps of 4x.
fn age_histogram() -> Histogram {
    Histogram::new(exponential_buckets(1.0, 4.0, 12))
}

impl Metrics {
    /// Metrics without config rules: every blob gets `rule="default"`.
    pub fn new() -> Self {
        Self::with_config(MetricsConfig::default())
    }

    /// Metrics without config rules, with `config`.
    pub fn with_config(config: MetricsConfig) -> Self {
        Self::build(config, Vec::new(), None)
    }

    /// Metrics with the `rule` label taken from config rules. `names` are
    /// the label values of the rules; `matcher` maps a path to an index into
    /// `names`. Paths no rule matches get `rule="default"`. The names should
    /// be unique and differ from "default" and "untracked" (the config
    /// checks that).
    pub fn with_rules(
        config: MetricsConfig,
        names: Vec<String>,
        matcher: Arc<dyn RuleMatcher>,
    ) -> Self {
        Self::build(config, names, Some(matcher))
    }

    /// Registers the series of L2: `l2_errors_total` (every op and errno
    /// pair at 0), `l2_up` and `l2_last_ok_timestamp_seconds`. Call it
    /// when the config has `[l2]`; without it the L2 methods count into
    /// series that are not exposed.
    pub fn with_l2(mut self) -> Self {
        for op in L2Op::ALL {
            for errno in L2_ERRNOS.into_iter().chain(["other"]) {
                let _ = self.l2_errors.get_or_create(&L2ErrorLabels {
                    op: op.as_str(),
                    errno,
                });
            }
        }
        self.registry.register(
            "l2_errors",
            "Failed operations on L2, by operation (open, read, write, sync, delete, statfs) and errno (common names, other for the rest)",
            self.l2_errors.clone(),
        );
        self.registry.register(
            "l2_up",
            "1 while the last statfs of L2 succeeded, 0 after it failed or before the first answer",
            self.l2_up.clone(),
        );
        self.registry.register(
            "l2_last_ok_timestamp_seconds",
            "Unix time of the last successful statfs of L2, 0 before the first",
            self.l2_last_ok.clone(),
        );
        self
    }

    fn build(
        config: MetricsConfig,
        names: Vec<String>,
        matcher: Option<Arc<dyn RuleMatcher>>,
    ) -> Self {
        let mut rule_names = vec![DEFAULT_RULE.to_string(), UNTRACKED_RULE.to_string()];
        rule_names.extend(names);
        let m = Metrics {
            registry: Registry::with_prefix("tierfs"),
            coverage: CoverageTracker::new(),
            recent_evictions: Mutex::new(RecentEvictions::new(
                config.refetch_window,
                config.refetch_capacity,
            )),
            rule_names,
            matcher,
            read_bytes: Family::default(),
            read_ops: Family::default(),
            read_by_rule: Vec::new(),
            write_bytes: Family::default(),
            fetch_bytes: Family::default(),
            fetch_blobs: Family::default(),
            fetch_seconds: Family::new_with_constructor(transfer_histogram),
            fetch_admissions: Family::default(),
            upload_bytes: Family::default(),
            upload_blobs: Family::default(),
            upload_seconds: Family::new_with_constructor(transfer_histogram),
            upload_failures: Family::default(),
            upload_raced: Family::default(),
            evict_bytes: Family::default(),
            evict_blobs: Family::default(),
            evict_open_blobs: Family::default(),
            evict_untracked_blobs: Counter::default(),
            evict_untracked_bytes: Counter::default(),
            evict_idle_seconds: Family::new_with_constructor(age_histogram),
            evict_residency_seconds: Family::new_with_constructor(age_histogram),
            refetch_blobs: Family::default(),
            refetch_bytes: Family::default(),
            refetch_interval_seconds: Family::new_with_constructor(refetch_interval_histogram),
            refetch_dropped: Counter::default(),
            evict_coverage_ratio: Family::new_with_constructor(coverage_histogram),
            evict_coverage_bytes: Family::default(),
            l1_used_bytes: U64Gauge::default(),
            l1_free_bytes: U64Gauge::default(),
            l1_available_bytes: U64Gauge::default(),
            l1_blobs: U64Gauge::default(),
            l1_resident_bytes: Family::default(),
            l1_resident_blobs: Family::default(),
            chunks_dirty: Family::default(),
            chunks_uploaded_early: Family::default(),
            chunks_punched: Family::default(),
            chunks_reuploaded: Family::default(),
            chunks_refilled: Family::default(),
            slots_uploaded: Family::default(),
            slots_reuploaded: Family::default(),
            slot_hole_errors: Family::default(),
            sync_points: Family::default(),
            sync_point_seconds: Family::new_with_constructor(sync_histogram),
            unsynced_bytes: U64Gauge::default(),
            write_wait_seconds: Family::new_with_constructor(wait_histogram),
            write_wait_timeouts: Family::default(),
            read_cache_hit_bytes: Family::default(),
            read_cache_miss_bytes: Family::default(),
            read_cache_admitted_chunks: Family::default(),
            read_cache_evicted_chunks: Family::default(),
            read_cache_skipped_fills: Family::default(),
            prefetch_bytes: Family::default(),
            prefetch_hit_bytes: Family::default(),
            read_cache_bytes: U64Gauge::default(),
            read_cache_budget_bytes: U64Gauge::default(),
            dirty_blobs: U64Gauge::default(),
            dirty_bytes: U64Gauge::default(),
            open_handles: U64Gauge::default(),
            fuse_ops: Family::default(),
            fuse_errors: Family::default(),
            l2_errors: Family::default(),
            l2_up: U64Gauge::default(),
            l2_last_ok: U64Gauge::default(),
        };
        m.register()
    }

    fn rule_labels(&self, rule: RuleLabel) -> RuleLabels {
        RuleLabels {
            rule: self.rule_name(rule).to_string(),
        }
    }

    /// The label value of `rule`.
    pub fn rule_name(&self, rule: RuleLabel) -> &str {
        self.rule_names
            .get(rule.0 as usize)
            .map(String::as_str)
            .unwrap_or(DEFAULT_RULE)
    }

    /// The rule label of a blob with these paths (from
    /// `MetaStore::blob_paths`): the rule matching the first path, or
    /// "default" if no rule matches it, there is no path, or no rules were
    /// configured.
    pub fn rule_for_paths(&self, paths: &[PathBuf]) -> RuleLabel {
        let (Some(m), Some(p)) = (&self.matcher, paths.first()) else {
            return RuleLabel::DEFAULT;
        };
        match m.rule_index(p) {
            Some(i) if i + 2 < self.rule_names.len() => RuleLabel((i + 2) as u32),
            _ => RuleLabel::DEFAULT,
        }
    }

    /// Every label value except "untracked", which only shows up once
    /// something untracked happens.
    fn configured_rules(&self) -> impl Iterator<Item = RuleLabel> {
        (0..self.rule_names.len() as u32)
            .map(RuleLabel)
            .filter(|r| *r != RuleLabel::UNTRACKED)
    }

    fn register(mut self) -> Self {
        // Create the fixed label values up front so the series exist at 0
        // and rate ratios in Grafana work before the first event.
        let rules: Vec<RuleLabel> = (0..self.rule_names.len() as u32).map(RuleLabel).collect();
        for &r in &rules {
            let rule = self.rule_name(r).to_string();
            let pair = |l: Layer| {
                let labels = SourceRuleLabels {
                    source: layer_label(l),
                    rule: rule.clone(),
                };
                (
                    self.read_bytes.get_or_create(&labels).clone(),
                    self.read_ops.get_or_create(&labels).clone(),
                )
            };
            let handles = [pair(Layer::L1), pair(Layer::L2)];
            self.read_by_rule.push(handles);
        }
        for r in self.configured_rules().collect::<Vec<_>>() {
            let l = self.rule_labels(r);
            for f in [
                &self.fetch_bytes,
                &self.fetch_blobs,
                &self.upload_bytes,
                &self.upload_blobs,
                &self.upload_failures,
                &self.upload_raced,
                &self.evict_bytes,
                &self.evict_blobs,
                &self.evict_open_blobs,
                &self.refetch_blobs,
                &self.refetch_bytes,
                &self.chunks_uploaded_early,
                &self.chunks_punched,
                &self.chunks_reuploaded,
                &self.slots_uploaded,
                &self.slots_reuploaded,
                &self.slot_hole_errors,
                &self.write_wait_timeouts,
                &self.read_cache_hit_bytes,
                &self.read_cache_miss_bytes,
                &self.read_cache_admitted_chunks,
                &self.read_cache_evicted_chunks,
                &self.prefetch_bytes,
                &self.prefetch_hit_bytes,
            ] {
                let _ = f.get_or_create(&l);
            }
            for f in [
                &self.fetch_seconds,
                &self.upload_seconds,
                &self.evict_idle_seconds,
                &self.evict_residency_seconds,
                &self.refetch_interval_seconds,
                &self.write_wait_seconds,
            ] {
                let _ = f.get_or_create(&l);
            }
            let _ = self.l1_resident_bytes.get_or_create(&l);
            let _ = self.l1_resident_blobs.get_or_create(&l);
            let _ = self.chunks_dirty.get_or_create(&l);
            for c in Refill::ALL {
                let _ = self.chunks_refilled.get_or_create(&CauseRuleLabels {
                    cause: c.as_str(),
                    rule: l.rule.clone(),
                });
            }
            for a in Admission::ALL {
                let _ = self.fetch_admissions.get_or_create(&ReasonRuleLabels {
                    reason: a.as_str(),
                    rule: l.rule.clone(),
                });
            }
            for s in CacheSkip::ALL {
                let _ = self
                    .read_cache_skipped_fills
                    .get_or_create(&ReasonRuleLabels {
                        reason: s.as_str(),
                        rule: l.rule.clone(),
                    });
            }
            for origin in Origin::ALL {
                let origin = origin.as_str();
                for size in SIZE_CLASSES {
                    let _ = self.evict_coverage_ratio.get_or_create(&CoverageLabels {
                        origin,
                        size,
                        rule: l.rule.clone(),
                    });
                    for kind in ["read", "unread"] {
                        let _ = self
                            .evict_coverage_bytes
                            .get_or_create(&CoverageBytesLabels {
                                kind,
                                origin,
                                size,
                                rule: l.rule.clone(),
                            });
                    }
                }
            }
        }
        for p in [Policy::Pinned, Policy::Tiered] {
            let _ = self.write_bytes.get_or_create(&policy_label(p));
        }
        for op in FuseOp::ALL {
            let _ = self.fuse_ops.get_or_create(&OpLabels { op: op.as_str() });
        }
        for reason in SyncReason::ALL {
            let l = ReasonLabels {
                reason: reason.as_str(),
            };
            let _ = self.sync_points.get_or_create(&l);
            let _ = self.sync_point_seconds.get_or_create(&l);
        }

        let r = &mut self.registry;
        // Counter names get the `_total` suffix from the encoder.
        r.register(
            "read_bytes",
            "Bytes read through the filesystem, by the layer that served them and the rule of the blob",
            self.read_bytes.clone(),
        );
        r.register(
            "read_ops",
            "Read operations, by the layer that served them and the rule of the blob",
            self.read_ops.clone(),
        );
        r.register(
            "write_bytes",
            "Bytes written through the filesystem, by policy",
            self.write_bytes.clone(),
        );
        r.register(
            "fetch_bytes",
            "Bytes of whole blobs fetched from L2 into L1, by rule",
            self.fetch_bytes.clone(),
        );
        r.register(
            "fetch_blobs",
            "Whole blobs fetched from L2 into L1, by rule",
            self.fetch_blobs.clone(),
        );
        r.register(
            "fetch_seconds",
            "Time to fetch a whole blob from L2 into L1, by rule",
            self.fetch_seconds.clone(),
        );
        r.register(
            "fetch_admissions",
            "Decisions on reads of blobs not in L1 whether to fetch the whole blob, by reason (episodes, bytes, pinned: admitted; denied_space, denied_size: denied, the reads stay on L2) and rule",
            self.fetch_admissions.clone(),
        );
        r.register(
            "upload_bytes",
            "Bytes of blobs uploaded from L1 to L2, by rule",
            self.upload_bytes.clone(),
        );
        r.register(
            "upload_blobs",
            "Blobs uploaded from L1 to L2 (whole, or by chunk uploads that a sync point made clean with no writer), by rule",
            self.upload_blobs.clone(),
        );
        r.register(
            "upload_seconds",
            "Time to upload a whole blob from L1 to L2, by rule",
            self.upload_seconds.clone(),
        );
        r.register(
            "upload_failures",
            "Failed blob uploads, by rule",
            self.upload_failures.clone(),
        );
        r.register(
            "upload_raced",
            "Uploads after which the blob stayed dirty because it was written during the upload, by rule",
            self.upload_raced.clone(),
        );
        r.register(
            "evict_bytes",
            "Bytes of blobs evicted from L1, by rule",
            self.evict_bytes.clone(),
        );
        r.register(
            "evict_blobs",
            "Blobs evicted from L1, by rule",
            self.evict_blobs.clone(),
        );
        r.register(
            "evict_open_blobs",
            "Blobs evicted from L1 while read handles were open (they go on reading from L2), by rule",
            self.evict_open_blobs.clone(),
        );
        r.register(
            "evict_untracked_blobs",
            "Evicted blobs that the coverage tracker did not know",
            self.evict_untracked_blobs.clone(),
        );
        r.register(
            "evict_untracked_bytes",
            "Bytes of evicted blobs that the coverage tracker did not know",
            self.evict_untracked_bytes.clone(),
        );
        r.register(
            "evict_idle_seconds",
            "Time since the last access of a blob when it was evicted, by rule. Short times mean space pressure evicts blobs still in use",
            self.evict_idle_seconds.clone(),
        );
        r.register(
            "evict_residency_seconds",
            "Time a blob spent in L1, from creation, fetch or startup to eviction, by rule",
            self.evict_residency_seconds.clone(),
        );
        r.register(
            "refetch_blobs",
            "Blobs fetched from L2 again within the refetch window after their eviction, by rule",
            self.refetch_blobs.clone(),
        );
        r.register(
            "refetch_bytes",
            "Bytes of blobs fetched from L2 again within the refetch window after their eviction, by rule",
            self.refetch_bytes.clone(),
        );
        r.register(
            "refetch_interval_seconds",
            "Time from the eviction of a blob to its refetch within the refetch window, by rule",
            self.refetch_interval_seconds.clone(),
        );
        r.register("refetch_dropped", "Evictions dropped from the refetch map before their window ended because the map was full", self.refetch_dropped.clone());
        r.register("evict_coverage_ratio", "Fraction of a blob's bytes read while it was in L1, observed at eviction (4 MiB granularity), by how it got into L1, its size and rule. origin=written includes the reads of the writing application; use origin=fetched to judge chunk-wise eviction", self.evict_coverage_ratio.clone());
        r.register(
            "evict_coverage_bytes",
            "Bytes of evicted blobs that were read or unread while in L1 (4 MiB granularity), by origin, size and rule. origin=written includes the reads of the writing application; use origin=fetched to judge chunk-wise eviction",
            self.evict_coverage_bytes.clone(),
        );
        r.register(
            "l1_used_bytes",
            "Bytes of blobs in L1",
            self.l1_used_bytes.clone(),
        );
        r.register(
            "l1_free_bytes",
            "Free bytes of the L1 filesystem",
            self.l1_free_bytes.clone(),
        );
        r.register(
            "l1_available_bytes",
            "Bytes a write can still put into L1 after evicting what is evictable, minus min_free and pending reservations and copies. statfs reports at most this as available",
            self.l1_available_bytes.clone(),
        );
        r.register("l1_blobs", "Blobs in L1", self.l1_blobs.clone());
        r.register(
            "l1_resident_bytes",
            "Bytes of the blobs in L1 that the coverage tracker knows, by rule",
            self.l1_resident_bytes.clone(),
        );
        r.register(
            "l1_resident_blobs",
            "Blobs in L1 that the coverage tracker knows, by rule",
            self.l1_resident_blobs.clone(),
        );
        r.register(
            "chunks_dirty",
            "Chunks modified in L1 and not yet uploaded, over the blobs that are uploaded, by rule",
            self.chunks_dirty.clone(),
        );
        r.register(
            "chunks_uploaded_early",
            "Chunks of files under an upload_early rule that a sync point made clean with data uploaded while the file could still be written, by rule",
            self.chunks_uploaded_early.clone(),
        );
        r.register(
            "chunks_punched",
            "Uploaded chunks punched out of L1 by the second eviction stage, by rule",
            self.chunks_punched.clone(),
        );
        r.register(
            "chunks_reuploaded",
            "Chunks that a sync point made clean with new data and that were clean in L2 before, by rule",
            self.chunks_reuploaded.clone(),
        );
        r.register(
            "chunks_refilled",
            "Punched chunks brought back from L2 into L1, by cause (write: a write touched them; fill: the blob was brought back into L1) and rule",
            self.chunks_refilled.clone(),
        );
        r.register(
            "slots_uploaded",
            "64 KiB slots written to L2 by chunk uploads (slots of zeros are holes and do not count), by rule",
            self.slots_uploaded.clone(),
        );
        r.register(
            "slots_reuploaded",
            "Slot uploads of slots that L2 had data for already, by rule",
            self.slots_reuploaded.clone(),
        );
        r.register(
            "slot_hole_errors",
            "Reads from L2 of a slot with data that L2 returned as a hole (the read failed with EIO), by rule",
            self.slot_hole_errors.clone(),
        );
        r.register(
            "sync_points",
            "Sync points (sync of L2 and L1, then one durable commit of the uploaded chunks), by reason (complete, bound, fsync, evict, shutdown)",
            self.sync_points.clone(),
        );
        r.register(
            "sync_point_seconds",
            "Duration of sync points, by reason",
            self.sync_point_seconds.clone(),
        );
        r.register(
            "unsynced_bytes",
            "Bytes uploaded to L2 that no sync point covers yet",
            self.unsynced_bytes.clone(),
        );
        r.register(
            "write_wait_seconds",
            "Time writes waited for L1 space (only writes that waited), by rule",
            self.write_wait_seconds.clone(),
        );
        r.register(
            "write_wait_timeouts",
            "Writes that failed after waiting write_wait_timeout for L1 space, by rule",
            self.write_wait_timeouts.clone(),
        );
        r.register(
            "read_cache_hit_bytes",
            "Bytes reads took from chunks of the read cache in L1, by rule",
            self.read_cache_hit_bytes.clone(),
        );
        r.register(
            "read_cache_miss_bytes",
            "Bytes reads took from L2 for chunks not in L1 (without a whole-blob fetch), by rule",
            self.read_cache_miss_bytes.clone(),
        );
        r.register(
            "read_cache_admitted_chunks",
            "Chunks a second read brought into the read cache, by rule",
            self.read_cache_admitted_chunks.clone(),
        );
        r.register(
            "read_cache_evicted_chunks",
            "Chunks of the read cache punched out of L1 again, by rule",
            self.read_cache_evicted_chunks.clone(),
        );
        r.register(
            "read_cache_skipped_fills",
            "Fills of the read cache that did not run, by reason (busy: another job held the blob, no_room: L1 would drop below min_free, queue_full: the queue of fills was full) and rule",
            self.read_cache_skipped_fills.clone(),
        );
        r.register(
            "prefetch_bytes",
            "Bytes read ahead into L1 for sequential readers, by rule",
            self.prefetch_bytes.clone(),
        );
        r.register(
            "prefetch_hit_bytes",
            "Bytes reads took from chunks read ahead for sequential readers, by rule",
            self.prefetch_hit_bytes.clone(),
        );
        r.register(
            "read_cache_bytes",
            "Bytes of the chunks in the read cache",
            self.read_cache_bytes.clone(),
        );
        r.register(
            "read_cache_budget_bytes",
            "Bytes the read cache may take in L1 (read_cache_max)",
            self.read_cache_budget_bytes.clone(),
        );
        r.register(
            "dirty_blobs",
            "Blobs modified in L1 and not yet uploaded",
            self.dirty_blobs.clone(),
        );
        r.register(
            "dirty_bytes",
            "Bytes of blobs modified in L1 and not yet uploaded",
            self.dirty_bytes.clone(),
        );
        r.register(
            "open_handles",
            "Open file handles",
            self.open_handles.clone(),
        );
        r.register(
            "fuse_ops",
            "FUSE operations, by operation",
            self.fuse_ops.clone(),
        );
        r.register(
            "fuse_errors",
            "FUSE operations that returned an error, by operation and errno",
            self.fuse_errors.clone(),
        );
        self
    }

    fn evictions(&self) -> MutexGuard<'_, RecentEvictions> {
        self.recent_evictions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    /// The coverage tracker. Callers normally use the methods of `Metrics`
    /// instead.
    pub fn coverage(&self) -> &CoverageTracker {
        &self.coverage
    }

    /// Renders all series in the OpenMetrics text format, ending in `# EOF`.
    pub fn encode(&self) -> Result<String> {
        let mut out = String::new();
        prometheus_client::encoding::text::encode(&mut out, &self.registry)
            .map_err(|e| Error::Other(format!("encode metrics: {e}")))?;
        Ok(out)
    }

    // -- reads and writes --

    fn count_read(&self, rule: RuleLabel, source: Layer, bytes: u64) {
        let handles = self
            .read_by_rule
            .get(rule.0 as usize)
            .unwrap_or(&self.read_by_rule[RuleLabel::UNTRACKED.0 as usize]);
        let (b, o) = &handles[layer_index(source)];
        b.inc_by(bytes);
        o.inc();
    }

    /// A read through the filesystem of `bytes` bytes, served from `source`,
    /// of a blob the caller does not name. Counted with `rule="untracked"`.
    pub fn read(&self, source: Layer, bytes: u64) {
        self.count_read(RuleLabel::UNTRACKED, source, bytes);
    }

    /// A read of `bytes` bytes at `off` of blob `id`, served from `source`.
    /// Records the range in the coverage tracker and counts the read with
    /// the rule of the blob, if the blob is tracked (otherwise with
    /// `rule="untracked"`). Use it for reads served from L2 during a fetch
    /// too: the range then counts toward the coverage of the fetched copy.
    pub fn read_at(&self, id: BlobId, source: Layer, off: u64, bytes: u64) {
        let rule = self
            .coverage
            .on_read(id, off, bytes)
            .unwrap_or(RuleLabel::UNTRACKED);
        self.count_read(rule, source, bytes);
    }

    /// A read of `bytes` bytes served from `source`, counted with `rule`.
    /// For reads the coverage tracker does not cover, such as reads from L2
    /// that start no fetch, where the caller knows the rule of the blob.
    pub fn read_with_rule(&self, rule: RuleLabel, source: Layer, bytes: u64) {
        self.count_read(rule, source, bytes);
    }

    /// A write through the filesystem of `bytes` bytes to a file with `policy`.
    pub fn write(&self, policy: Policy, bytes: u64) {
        self.write_bytes
            .get_or_create(&policy_label(policy))
            .inc_by(bytes);
    }

    // -- L1 residency --

    /// Blob `id` was created or written in L1 and has `size` bytes. Call it
    /// on create and whenever a write changes the size. Starts coverage
    /// tracking with origin "written" and the rule `rule` returns, or
    /// updates the size of a tracked blob (keeping its origin and rule).
    /// `rule` is only called for an untracked blob, without any lock held.
    pub fn l1_resident(&self, id: BlobId, size: u64, rule: impl FnOnce() -> RuleLabel) {
        if !self.coverage.resize_tracked(id, size, None) {
            self.coverage
                .on_l1_resident(id, size, Origin::Written, rule());
        }
    }

    /// Blob `id` of `size` bytes was found in L1 at startup. The integration
    /// must call this for every L1 blob when it starts, otherwise their
    /// evictions only count in `evict_untracked_*`. Origin "restored"; the
    /// residency starts now.
    pub fn l1_restored(&self, id: BlobId, size: u64, rule: RuleLabel) {
        self.coverage
            .on_l1_resident(id, size, Origin::Restored, rule);
    }

    /// Re-resolves the rule of a tracked blob (the file may have moved under
    /// another rule since its entry started) and stores it on the entry.
    /// `rule` is only called for a tracked blob. Call it before reporting an
    /// upload or an eviction.
    pub fn relabel(&self, id: BlobId, rule: impl FnOnce() -> RuleLabel) {
        if self.coverage.rule_of(id).is_some() {
            self.coverage.set_rule(id, rule());
        }
    }

    /// The rule label of a tracked blob, as its entry has it (see
    /// [`Metrics::relabel`]). `None` for an untracked blob.
    pub fn tracked_rule(&self, id: BlobId) -> Option<RuleLabel> {
        self.coverage.rule_of(id)
    }

    /// Blob `id` was deleted: drop its coverage and eviction records.
    pub fn forget(&self, id: BlobId) {
        self.coverage.forget(id);
        self.evictions().forget(id);
    }

    // -- fetch, upload, evict --

    /// Starts or keeps a "fetched" entry of `size` bytes. `rule` is only
    /// called when a new entry is needed.
    fn ensure_fetched_entry(&self, id: BlobId, size: u64, rule: impl FnOnce() -> RuleLabel) {
        if !self
            .coverage
            .resize_tracked(id, size, Some(Origin::Fetched))
        {
            self.coverage.start(id, size, Origin::Fetched, rule());
        }
    }

    /// A whole-blob fetch of `id` (`size` bytes) from L2 into L1 is wanted.
    /// Call it on every L2 read, before that read's
    /// [`read_at`](Self::read_at), so L2 reads count toward the coverage of
    /// the fetched copy.
    ///
    /// Idempotent while a fetch is pending: an entry with origin "fetched"
    /// is kept (only resized, its read bits and rule stay). An entry of
    /// another origin is replaced by a fresh "fetched" one with the rule
    /// `rule` returns. `rule` is only called when a new entry starts.
    pub fn fetch_started(&self, id: BlobId, size: u64, rule: impl FnOnce() -> RuleLabel) {
        self.ensure_fetched_entry(id, size, rule);
    }

    /// A copy from L2 into L1 failed. Drops the coverage entry. Do not call
    /// it when the fetch was skipped because the blob was already in L1.
    /// Does not touch the refetch record.
    pub fn fetch_failed(&self, id: BlobId) {
        self.coverage.forget(id);
    }

    /// A copy of a whole blob of `bytes` bytes from L2 into L1 completed in
    /// `elapsed`. Call it only for a copy that actually happened, not when
    /// the fetch found the blob already in L1. Counts a refetch (and its
    /// interval) if the blob was evicted within the refetch window. Keeps
    /// the "fetched" entry from [`fetch_started`](Self::fetch_started)
    /// (resized to `bytes`); without one, starts a fresh "fetched" entry
    /// with the rule `rule` returns, replacing an entry of another origin.
    /// The residency of the blob starts now.
    pub fn fetch(
        &self,
        id: BlobId,
        bytes: u64,
        elapsed: Duration,
        rule: impl FnOnce() -> RuleLabel,
    ) {
        self.fetch_at(id, bytes, elapsed, Instant::now(), rule);
    }

    fn fetch_at(
        &self,
        id: BlobId,
        bytes: u64,
        elapsed: Duration,
        now: Instant,
        rule: impl FnOnce() -> RuleLabel,
    ) {
        self.ensure_fetched_entry(id, bytes, rule);
        self.coverage.restart_residency(id, now);
        let rule = self.coverage.rule_of(id).unwrap_or(RuleLabel::UNTRACKED);
        let l = self.rule_labels(rule);
        self.fetch_bytes.get_or_create(&l).inc_by(bytes);
        self.fetch_blobs.get_or_create(&l).inc();
        self.fetch_seconds
            .get_or_create(&l)
            .observe(elapsed.as_secs_f64());
        if let Some(interval) = self.evictions().fetched(id, now) {
            self.refetch_blobs.get_or_create(&l).inc();
            self.refetch_bytes.get_or_create(&l).inc_by(bytes);
            self.refetch_interval_seconds
                .get_or_create(&l)
                .observe(interval.as_secs_f64());
        }
    }

    /// An admission decision on a read of a blob not in L1, for a blob with
    /// rule label `rule`.
    pub fn fetch_admission(&self, decision: Admission, rule: RuleLabel) {
        self.fetch_admissions
            .get_or_create(&ReasonRuleLabels {
                reason: decision.as_str(),
                rule: self.rule_name(rule).to_string(),
            })
            .inc();
    }

    /// Blob `id` is being evicted while read handles are open. Call it
    /// before [`evict`](Self::evict), which drops the blob's tracking entry
    /// and with it the rule.
    pub fn evict_open(&self, id: BlobId) {
        let l = self.rule_labels(self.coverage.rule_of(id).unwrap_or(RuleLabel::UNTRACKED));
        self.evict_open_blobs.get_or_create(&l).inc();
    }

    /// Blob `id` of `bytes` bytes was uploaded to L2 in `elapsed`. `raced`
    /// is true if a write during the upload left the blob dirty.
    pub fn upload(&self, id: BlobId, bytes: u64, elapsed: Duration, raced: bool) {
        let l = self.rule_labels(self.coverage.rule_of(id).unwrap_or(RuleLabel::UNTRACKED));
        self.upload_bytes.get_or_create(&l).inc_by(bytes);
        self.upload_blobs.get_or_create(&l).inc();
        self.upload_seconds
            .get_or_create(&l)
            .observe(elapsed.as_secs_f64());
        if raced {
            self.upload_raced.get_or_create(&l).inc();
        }
    }

    /// The chunk uploads of blob `id` are done: a sync point made it clean
    /// and no writer is registered (or the last one closed since). Counts in `upload_blobs` only; the bytes
    /// counted with the slots (`slots_uploaded`), and the time of the sync
    /// point goes to `sync_point_seconds`.
    pub fn blob_synced(&self, id: BlobId) {
        let l = self.rule_labels(self.coverage.rule_of(id).unwrap_or(RuleLabel::UNTRACKED));
        self.upload_blobs.get_or_create(&l).inc();
    }

    /// A chunk upload of blob `id` wrote `n` slots with `bytes` bytes to
    /// L2, `again` of them slots that L2 had data for already. Counts the
    /// bytes in `upload_bytes`.
    pub fn slots_uploaded(&self, id: BlobId, n: u64, bytes: u64, again: u64) {
        let l = self.rule_labels(self.coverage.rule_of(id).unwrap_or(RuleLabel::UNTRACKED));
        self.upload_bytes.get_or_create(&l).inc_by(bytes);
        self.slots_uploaded.get_or_create(&l).inc_by(n);
        self.slots_reuploaded.get_or_create(&l).inc_by(again);
    }

    /// A sync point of blob `id` made chunks clean: `early` of them with
    /// data uploaded early (a file under an `upload_early` rule), `again`
    /// of them clean in L2 before.
    pub fn chunks_synced(&self, id: BlobId, early: u64, again: u64) {
        let l = self.rule_labels(self.coverage.rule_of(id).unwrap_or(RuleLabel::UNTRACKED));
        self.chunks_uploaded_early.get_or_create(&l).inc_by(early);
        self.chunks_reuploaded.get_or_create(&l).inc_by(again);
    }

    /// A sync point ran for `reason` and took `elapsed`.
    pub fn sync_point(&self, reason: SyncReason, elapsed: Duration) {
        let l = ReasonLabels {
            reason: reason.as_str(),
        };
        self.sync_points.get_or_create(&l).inc();
        self.sync_point_seconds
            .get_or_create(&l)
            .observe(elapsed.as_secs_f64());
    }

    pub fn set_unsynced_bytes(&self, v: u64) {
        self.unsynced_bytes.set(v);
    }

    /// Reads of a blob with rule `rule` took `hit` bytes from chunks of the
    /// read cache in L1 (`ahead` of them from chunks read ahead) and `miss`
    /// bytes from L2.
    pub fn read_cache_read(&self, rule: RuleLabel, hit: u64, miss: u64, ahead: u64) {
        let l = self.rule_labels(rule);
        if hit > 0 {
            self.read_cache_hit_bytes.get_or_create(&l).inc_by(hit);
        }
        if miss > 0 {
            self.read_cache_miss_bytes.get_or_create(&l).inc_by(miss);
        }
        if ahead > 0 {
            self.prefetch_hit_bytes.get_or_create(&l).inc_by(ahead);
        }
    }

    /// The read cache took `chunks` chunks of a blob with rule `rule` into
    /// L1 after a second read, and `ahead` bytes read ahead.
    pub fn read_cache_filled(&self, rule: RuleLabel, chunks: u64, ahead: u64) {
        let l = self.rule_labels(rule);
        if chunks > 0 {
            self.read_cache_admitted_chunks
                .get_or_create(&l)
                .inc_by(chunks);
        }
        if ahead > 0 {
            self.prefetch_bytes.get_or_create(&l).inc_by(ahead);
        }
    }

    /// A chunk of the read cache (of a blob with rule `rule`) left L1.
    pub fn read_cache_evicted(&self, rule: RuleLabel) {
        self.read_cache_evicted_chunks
            .get_or_create(&self.rule_labels(rule))
            .inc();
    }

    /// A fill of the read cache of a blob with rule `rule` did not run.
    pub fn read_cache_skipped(&self, rule: RuleLabel, reason: CacheSkip) {
        self.read_cache_skipped_fills
            .get_or_create(&ReasonRuleLabels {
                reason: reason.as_str(),
                rule: self.rule_name(rule).to_string(),
            })
            .inc();
    }

    /// The bytes in the read cache and its budget.
    pub fn set_read_cache(&self, bytes: u64, budget: u64) {
        self.read_cache_bytes.set(bytes);
        self.read_cache_budget_bytes.set(budget);
    }

    /// A chunk of blob `id` was punched out of L1.
    pub fn chunk_punched(&self, id: BlobId) {
        let l = self.rule_labels(self.coverage.rule_of(id).unwrap_or(RuleLabel::UNTRACKED));
        self.chunks_punched.get_or_create(&l).inc();
    }

    /// `n` punched chunks of blob `id` were brought back into L1.
    pub fn chunks_refilled(&self, id: BlobId, cause: Refill, n: u64) {
        let rule = self
            .rule_labels(self.coverage.rule_of(id).unwrap_or(RuleLabel::UNTRACKED))
            .rule;
        self.chunks_refilled
            .get_or_create(&CauseRuleLabels {
                cause: cause.as_str(),
                rule,
            })
            .inc_by(n);
    }

    /// A read of blob `id` from L2 found a hole where a slot has data.
    pub fn slot_hole_error(&self, id: BlobId) {
        let l = self.rule_labels(self.coverage.rule_of(id).unwrap_or(RuleLabel::UNTRACKED));
        self.slot_hole_errors.get_or_create(&l).inc();
    }

    /// A write of a blob with rule `rule` waited `waited` for L1 space, and
    /// gave up if `timed_out`.
    pub fn write_waited(&self, rule: RuleLabel, waited: Duration, timed_out: bool) {
        let l = self.rule_labels(rule);
        self.write_wait_seconds
            .get_or_create(&l)
            .observe(waited.as_secs_f64());
        if timed_out {
            self.write_wait_timeouts.get_or_create(&l).inc();
        }
    }

    /// Sets `chunks_dirty` per rule. Rules not in `counts` are set to 0;
    /// the "untracked" series shows up with its first count above 0.
    pub fn set_chunks_dirty(&self, counts: &HashMap<RuleLabel, u64>) {
        for r in self.configured_rules() {
            let l = self.rule_labels(r);
            self.chunks_dirty
                .get_or_create(&l)
                .set(counts.get(&r).copied().unwrap_or(0));
        }
        let l = self.rule_labels(RuleLabel::UNTRACKED);
        match counts.get(&RuleLabel::UNTRACKED) {
            Some(&n) => {
                self.chunks_dirty.get_or_create(&l).set(n);
            }
            None => {
                if let Some(g) = self.chunks_dirty.get(&l) {
                    g.set(0);
                }
            }
        }
    }

    /// An upload of blob `id` failed.
    pub fn upload_failed(&self, id: BlobId) {
        let l = self.rule_labels(self.coverage.rule_of(id).unwrap_or(RuleLabel::UNTRACKED));
        self.upload_failures.get_or_create(&l).inc();
    }

    /// Blob `id` of `bytes` bytes was evicted from L1, `idle` after its last
    /// access (`None` if unknown). Observes its read coverage and residency
    /// if it was tracked (blobs of size 0 add only to the byte counters,
    /// which they leave unchanged), counts it as untracked otherwise, and
    /// remembers the eviction for refetch detection.
    pub fn evict(&self, id: BlobId, bytes: u64, idle: Option<Duration>) {
        self.evict_at(id, bytes, idle, Instant::now());
    }

    fn evict_at(&self, id: BlobId, bytes: u64, idle: Option<Duration>, now: Instant) {
        let rule = match self.coverage.on_evict_at(id, now) {
            Some(c) => {
                let rule = self.rule_name(c.rule).to_string();
                let origin = c.origin.as_str();
                let size = size_class(c.size);
                if c.size > 0 {
                    self.evict_coverage_ratio
                        .get_or_create(&CoverageLabels {
                            origin,
                            size,
                            rule: rule.clone(),
                        })
                        .observe(c.read_bytes as f64 / c.size as f64);
                }
                self.evict_coverage_bytes
                    .get_or_create(&CoverageBytesLabels {
                        kind: "read",
                        origin,
                        size,
                        rule: rule.clone(),
                    })
                    .inc_by(c.read_bytes);
                self.evict_coverage_bytes
                    .get_or_create(&CoverageBytesLabels {
                        kind: "unread",
                        origin,
                        size,
                        rule: rule.clone(),
                    })
                    .inc_by(c.size - c.read_bytes);
                let l = RuleLabels { rule };
                self.evict_residency_seconds
                    .get_or_create(&l)
                    .observe(c.resident.as_secs_f64());
                l
            }
            None => {
                self.evict_untracked_blobs.inc();
                self.evict_untracked_bytes.inc_by(bytes);
                self.rule_labels(RuleLabel::UNTRACKED)
            }
        };
        self.evict_bytes.get_or_create(&rule).inc_by(bytes);
        self.evict_blobs.get_or_create(&rule).inc();
        if let Some(idle) = idle {
            self.evict_idle_seconds
                .get_or_create(&rule)
                .observe(idle.as_secs_f64());
        }
        let dropped = self.evictions().evicted(id, now);
        self.refetch_dropped.inc_by(dropped);
    }

    /// Sets `l1_resident_bytes` and `l1_resident_blobs` per rule from the
    /// coverage tracker. Costs one pass over the tracked blobs.
    pub fn update_resident_gauges(&self) {
        let by_rule = self.coverage.by_rule();
        // Tracked entries never carry "untracked", so that gauge would
        // always be 0: only the configured rules and "default" are set.
        for r in self.configured_rules() {
            let (blobs, bytes) = by_rule.get(&r).copied().unwrap_or_default();
            let l = self.rule_labels(r);
            self.l1_resident_blobs.get_or_create(&l).set(blobs);
            self.l1_resident_bytes.get_or_create(&l).set(bytes);
        }
    }

    // -- gauges --

    pub fn set_l1_used_bytes(&self, v: u64) {
        self.l1_used_bytes.set(v);
    }

    pub fn set_l1_free_bytes(&self, v: u64) {
        self.l1_free_bytes.set(v);
    }

    pub fn set_l1_available_bytes(&self, v: u64) {
        self.l1_available_bytes.set(v);
    }

    pub fn set_l1_blobs(&self, v: u64) {
        self.l1_blobs.set(v);
    }

    pub fn set_dirty_blobs(&self, v: u64) {
        self.dirty_blobs.set(v);
    }

    pub fn set_dirty_bytes(&self, v: u64) {
        self.dirty_bytes.set(v);
    }

    pub fn set_open_handles(&self, v: u64) {
        self.open_handles.set(v);
    }

    // -- fuse --

    /// A FUSE operation was handled (successful or not).
    pub fn fuse_op(&self, op: FuseOp) {
        self.fuse_ops
            .get_or_create(&OpLabels { op: op.as_str() })
            .inc();
    }

    /// A FUSE operation returned `errno` (positive, e.g. `libc::ENOENT`).
    /// Call in addition to [`fuse_op`](Self::fuse_op).
    pub fn fuse_error(&self, op: FuseOp, errno: i32) {
        self.fuse_errors
            .get_or_create(&OpErrnoLabels {
                op: op.as_str(),
                errno: errno_label(errno),
            })
            .inc();
    }

    /// Counts `op` and, if `result` is an error, its errno.
    pub fn fuse_result<T>(&self, op: FuseOp, result: &Result<T>) {
        self.fuse_op(op);
        if let Err(e) = result {
            self.fuse_error(op, e.errno());
        }
    }

    // -- L2 --

    /// An operation of class `op` on L2 failed with `errno` (positive).
    pub fn l2_error(&self, op: L2Op, errno: i32) {
        self.l2_errors
            .get_or_create(&L2ErrorLabels {
                op: op.as_str(),
                errno: l2_errno_label(errno),
            })
            .inc();
    }

    /// The last statfs of L2 succeeded (`up`) or failed.
    pub fn set_l2_up(&self, up: bool) {
        self.l2_up.set(u64::from(up));
    }

    /// A statfs of L2 succeeded at `at`.
    pub fn set_l2_last_ok(&self, at: SystemTime) {
        let secs = at.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
        self.l2_last_ok.set(secs);
    }
}

#[cfg(test)]
mod tests;
