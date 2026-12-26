//! TOML configuration of tierfs and the prefix-rule [`PolicyResolver`].
//!
//! [`Config::load`] reads a file, [`Config::from_str`] (via [`FromStr`])
//! parses a string. Both validate the whole config before they return, so a
//! `Config` value is always consistent: paths are absolute, sizes and
//! durations are parsed, and the rules are normalized and sorted for
//! matching.
//!
//! Defaults for optional keys:
//! - `default_policy`: `tiered` if `[l2]` is present, otherwise `pinned`.
//! - `allow_other`: `false`.
//! - `keep_cache`: `true`, so the kernel keeps its page cache of a file
//!   across opens.
//! - `metrics_listen`: unset, so no metrics HTTP server. A socket address
//!   such as `"127.0.0.1:9477"` starts one.
//! - `encrypt`: `false` in both layers.
//! - `[l1] min_free` and `target_free`: required when `[l2]` is present
//!   (they drive eviction). Without `[l2]` nothing is evicted and they
//!   default to 0.
//! - `[tiering]`: `upload_delay = "60s"`, `upload_workers = 2`,
//!   `fetch_workers = 2`, `evict_interval = "30s"`, `episode_gap = "60s"`,
//!   `admit_window = "30m"`, `admit_bytes = "64M"`,
//!   `max_fetch_fraction = 0.25`, `chunk_quiet = "45s"`,
//!   `sync_max_bytes = "1G"`, `sync_max_age = "10m"`,
//!   `write_wait_timeout = "3m"`, `whole_fetch = false`,
//!   `read_cache_max = "10%"`, `read_cache_window = "1h"`,
//!   `prefetch_chunks = 4`. `whole_fetch` turns on the fetch of whole
//!   blobs on reads; `episode_gap`, `admit_window`, `admit_bytes` and
//!   `max_fetch_fraction` steer when a read of a blob that is not in L1
//!   then fetches the whole blob (see [`TieringConfig`]). The read cache
//!   keys say how many bytes of L1 the chunks that reads bring in may take
//!   (bytes, or a percentage of the L1 filesystem; 0 turns the cache off),
//!   how long a first read of a chunk counts toward its admission, and how
//!   many chunks a sequential reader gets ahead (0: none). A size in bytes
//!   must be 0 or at least one chunk (4 MiB), and `read_cache_window` at
//!   least 1s, the time within which two reads count as one access.
//!   `episode_gap` must be greater than 0, `admit_window` at least
//!   `episode_gap`, and `max_fetch_fraction` in (0, 1]. `chunk_quiet`
//!   must be greater than 0. `sync_max_bytes` and `sync_max_age` bound the
//!   uploads of a file that wait for a sync point; both must be greater
//!   than 0. `write_wait_timeout` must be greater than 0 and at most 15
//!   minutes. `chunk_hole_wait` is deprecated and ignored (0.3.0 uploads
//!   slots, so a chunk with holes no longer waits); it is accepted with any
//!   value and a warning ([`Config::deprecated`]), which `tierfs` and
//!   `tierfs fsck` log.
//! - `[trace]`: unset, so nothing is traced. With the table, `path` is
//!   required (absolute, not inside the mountpoint, the layers or the
//!   database path) and `max_size` defaults to `"1G"`, at least `"1M"`.
//!   tierfs then writes a record of the opens, reads, writes,
//!   truncations, closes and deletes it serves to `path`, and renames the
//!   file to `<path>.1` once it reaches `max_size` (see the tier engine's
//!   module `trace`). The rule names in it need `metrics_listen`.
//! - `[[rule]] upload_early`: `false`. With `true`, files under the rule
//!   are uploaded slot by slot while they are still being written (each
//!   64 KiB slot once it was not written for `chunk_quiet`), also under a
//!   pinned rule. It needs `[l2]`.
//! - `[[rule]] name`: the rule path. The name is the value of the `rule`
//!   label of the metrics. Paths that no rule matches use `rule="default"`.
//!   Names must be unique, not blank, at most 64 characters, and
//!   `default`, `untracked` and `-` (the rule of trace records without
//!   metrics) are reserved.
//!
//! Unknown keys are an error, so a typo does not silently fall back to a
//! default.

use std::fmt;
use std::net::SocketAddr;
use std::path::{Component, Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;

use serde::Deserialize;
use tierfs_core::{Error, Policy, PolicyResolver, Result};

/// Largest `write_wait_timeout` accepted.
const MAX_WRITE_WAIT: Duration = Duration::from_secs(15 * 60);

/// The parsed and validated configuration.
#[derive(Clone, Debug, PartialEq)]
pub struct Config {
    /// Where the filesystem is mounted.
    pub mountpoint: PathBuf,
    /// Path of the SQLite metadata database.
    pub db: PathBuf,
    /// Pass `allow_other` to FUSE, so users other than the mounting one can
    /// access the mount.
    pub allow_other: bool,
    /// Keep the kernel page cache of a file across opens
    /// (`FOPEN_KEEP_CACHE`). With `false`, every open drops it.
    pub keep_cache: bool,
    /// Address of the Prometheus metrics HTTP server, if any.
    pub metrics_listen: Option<SocketAddr>,
    pub l1: L1Config,
    /// `None` means there is no remote layer and every path is pinned.
    pub l2: Option<L2Config>,
    pub tiering: TieringConfig,
    /// The trace of the requests tierfs serves, if any.
    pub trace: Option<TraceConfig>,
    /// The prefix rules and the default policy (see [`Rules`]). This is the
    /// only place the default policy is stored: use
    /// `rules.default_policy()`.
    pub rules: Rules,
    /// Warnings about deprecated keys that the config used. The daemon
    /// logs them at startup.
    pub deprecated: Vec<String>,
}

/// The local layer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct L1Config {
    pub path: PathBuf,
    pub encrypt: bool,
    /// Set if and only if `encrypt` is true.
    pub key_file: Option<PathBuf>,
    /// Eviction starts when the free space of the L1 filesystem drops below
    /// this many bytes.
    pub min_free: u64,
    /// Eviction stops once this many bytes are free. Always `>= min_free`.
    pub target_free: u64,
}

/// The remote layer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct L2Config {
    pub path: PathBuf,
    pub encrypt: bool,
    /// Set if and only if `encrypt` is true.
    pub key_file: Option<PathBuf>,
}

/// The `[trace]` table: where tierfs records the requests it serves, for
/// an offline replay of cache policies (`tools/trace_replay.py`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TraceConfig {
    /// The trace file. Absolute, outside the mountpoint and the layers.
    pub path: PathBuf,
    /// The file is renamed to `<path>.1` once it reaches this many bytes,
    /// so at most twice this much is on disk. At least [`MIN_TRACE_SIZE`].
    pub max_size: u64,
}

/// Default `[trace] max_size`.
pub const DEFAULT_TRACE_SIZE: u64 = 1 << 30;
/// Smallest `[trace] max_size` accepted: a trace file must hold its header
/// and more than a few records before it rotates.
pub const MIN_TRACE_SIZE: u64 = 1 << 20;

/// The size of the read cache: bytes, or a fraction of the L1
/// filesystem's total size.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum CacheSize {
    Bytes(u64),
    /// In [0, 1].
    Fraction(f64),
}

/// Timing, worker counts and fetch admission of the tier engine.
///
/// A read of a blob that is not in L1 is served from L2 by range. The
/// chunks it reads may stay in L1 as a read cache (`read_cache_max`, see
/// the tier engine's docs). With `whole_fetch`, it starts a fetch of the
/// whole blob into L1 if the blob was read in two episodes (runs of reads
/// with gaps shorter than `episode_gap`) within `admit_window`, or more
/// than `admit_bytes` in one episode, and only if the blob fits into the
/// free L1 space above `min_free` and is at most `max_fetch_fraction` of
/// the L1 filesystem. Blobs that a pinned file uses are fetched whole
/// either way. Writes always fetch.
#[derive(Clone, Debug, PartialEq)]
pub struct TieringConfig {
    /// A blob is uploaded once it was not written for this long.
    pub upload_delay: Duration,
    pub upload_workers: usize,
    pub fetch_workers: usize,
    pub evict_interval: Duration,
    /// Reads of a blob with gaps shorter than this form one episode.
    pub episode_gap: Duration,
    /// A second episode that starts within this time after the previous
    /// one ended admits the blob. At least `episode_gap`.
    pub admit_window: Duration,
    /// An episode that read more than this many bytes admits the blob. 0
    /// admits on the first read.
    pub admit_bytes: u64,
    /// A read never fetches a blob larger than this fraction of the L1
    /// filesystem's total size. In (0, 1].
    pub max_fetch_fraction: f64,
    /// A slot of a file under an `upload_early` rule is uploaded once it
    /// was not written for this long.
    pub chunk_quiet: Duration,
    /// A file gets a sync point (L2 and L1 synced, the uploaded chunks
    /// marked clean) once the uploads since its last one wrote this many
    /// bytes ...
    pub sync_max_bytes: u64,
    /// ... or the first of them is this old.
    pub sync_max_age: Duration,
    /// How long a write waits for L1 space before it fails.
    pub write_wait_timeout: Duration,
    /// Reads may fetch whole blobs by the episode and byte rules above.
    /// Off: only blobs that a pinned file uses are fetched whole on reads.
    pub whole_fetch: bool,
    /// L1 space for the chunks that reads keep there. 0 turns the read
    /// cache and the read-ahead of sequential readers off.
    pub read_cache_max: CacheSize,
    /// A second read of a chunk admits it into the read cache only within
    /// this time after the first.
    pub read_cache_window: Duration,
    /// Chunks a sequential reader gets ahead of its reads. 0: none.
    pub prefetch_chunks: u32,
}

/// Largest `prefetch_chunks` accepted.
pub const MAX_PREFETCH_CHUNKS: u32 = 64;

impl Default for TieringConfig {
    fn default() -> Self {
        TieringConfig {
            upload_delay: Duration::from_secs(60),
            upload_workers: 2,
            fetch_workers: 2,
            evict_interval: Duration::from_secs(30),
            episode_gap: Duration::from_secs(60),
            admit_window: Duration::from_secs(30 * 60),
            admit_bytes: 64 << 20,
            max_fetch_fraction: 0.25,
            chunk_quiet: Duration::from_secs(45),
            sync_max_bytes: 1 << 30,
            sync_max_age: Duration::from_secs(10 * 60),
            write_wait_timeout: Duration::from_secs(180),
            whole_fetch: false,
            read_cache_max: CacheSize::Fraction(0.1),
            read_cache_window: Duration::from_secs(3600),
            prefetch_chunks: 4,
        }
    }
}

/// One `[[rule]]` entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rule {
    /// Absolute, lexically normalized path inside the mount: no `.` or `..`
    /// components and no trailing slash.
    pub path: PathBuf,
    pub policy: Policy,
    /// Value of the `rule` label of the metrics. `None` means the path
    /// (rendered as text). [`Rules::new`] fills it in, so every rule of a
    /// [`Rules`] has a name.
    pub name: Option<String>,
    /// Upload the files under this rule chunk by chunk while they are
    /// still being written.
    pub upload_early: bool,
}

impl Rule {
    /// The metrics label of this rule: its name, or its path.
    pub fn label(&self) -> String {
        match &self.name {
            Some(n) => n.clone(),
            None => self.path.display().to_string(),
        }
    }
}

/// Longest rule name, in characters.
pub const MAX_RULE_NAME: usize = 64;

/// Values of the `rule` label that a rule name may not take: the label of
/// unmatched paths, the label of blobs the metrics do not track, and the
/// rule of trace records written without metrics.
pub const RESERVED_RULE_NAMES: [&str; 3] = ["default", "untracked", "-"];

/// The prefix rules plus the default policy. Implements [`PolicyResolver`].
///
/// The rules are sorted by descending component count, so the first rule
/// that matches a path is the longest matching prefix.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rules {
    rules: Vec<Rule>,
    default_policy: Policy,
}

impl Rules {
    /// Builds a rule set. Rule paths must be absolute and must not contain
    /// `..`. Duplicate paths (after normalization) are an error. A rule
    /// without a name gets its normalized path as name. Given names must
    /// not be blank or longer than [`MAX_RULE_NAME`] characters; all names
    /// must be unique and not one of [`RESERVED_RULE_NAMES`].
    pub fn new(rules: Vec<Rule>, default_policy: Policy) -> Result<Rules> {
        let mut out: Vec<Rule> = Vec::with_capacity(rules.len());
        for rule in rules {
            let path = normalize_rule_path(&rule.path)?;
            if out.iter().any(|r| r.path == path) {
                return Err(invalid(format!("duplicate rule path {}", path.display())));
            }
            let name = match rule.name {
                Some(n) => {
                    if n.trim().is_empty() {
                        return Err(invalid(format!(
                            "rule {}: name must not be empty",
                            path.display()
                        )));
                    }
                    if n.chars().count() > MAX_RULE_NAME {
                        return Err(invalid(format!(
                            "rule {}: name is longer than {MAX_RULE_NAME} characters",
                            path.display()
                        )));
                    }
                    if RESERVED_RULE_NAMES.contains(&n.as_str()) {
                        return Err(invalid(format!(
                            "rule {}: name {n:?} is reserved",
                            path.display()
                        )));
                    }
                    n
                }
                None => path.display().to_string(),
            };
            if out.iter().any(|r| r.name.as_deref() == Some(name.as_str())) {
                return Err(invalid(format!("duplicate rule name {name:?}")));
            }
            out.push(Rule {
                path,
                policy: rule.policy,
                name: Some(name),
                upload_early: rule.upload_early,
            });
        }
        // Equal lengths keep config order. That does not affect matching,
        // because two distinct paths with the same component count cannot
        // both be a prefix of one path.
        out.sort_by_key(|r| std::cmp::Reverse(r.path.components().count()));
        Ok(Rules {
            rules: out,
            default_policy,
        })
    }

    /// The rules in matching order (longest path first).
    pub fn rules(&self) -> &[Rule] {
        &self.rules
    }

    pub fn default_policy(&self) -> Policy {
        self.default_policy
    }

    /// The position in [`Rules::rules`] of the rule that matches `path`
    /// (the longest matching prefix), or `None` if no rule matches. Paths
    /// are normalized like in `policy_for`.
    pub fn rule_index(&self, path: &Path) -> Option<usize> {
        let path = normalize_query_path(path);
        self.rules.iter().position(|r| path.starts_with(&r.path))
    }

    /// The metrics labels of the rules, in the order of [`Rules::rules`].
    pub fn labels(&self) -> Vec<String> {
        self.rules.iter().map(Rule::label).collect()
    }
}

impl PolicyResolver for Rules {
    /// Matches by whole path components: `/staging` matches
    /// `/staging` and `/staging/a`, not `/stagingX`. The query path
    /// is normalized lexically first: a relative path counts as relative to
    /// the mount root, `.` is dropped, and `..` removes the previous
    /// component (never going above the root).
    fn policy_for(&self, path: &Path) -> Policy {
        self.rule_index(path)
            .map(|i| self.rules[i].policy)
            .unwrap_or(self.default_policy)
    }

    /// The `upload_early` option of the matching rule; false if no rule
    /// matches.
    fn upload_early_for(&self, path: &Path) -> bool {
        self.rule_index(path)
            .is_some_and(|i| self.rules[i].upload_early)
    }
}

impl PolicyResolver for Config {
    fn policy_for(&self, path: &Path) -> Policy {
        self.rules.policy_for(path)
    }

    fn upload_early_for(&self, path: &Path) -> bool {
        self.rules.upload_early_for(path)
    }
}

impl Config {
    /// Reads and validates the config file at `path`.
    pub fn load(path: impl AsRef<Path>) -> Result<Config> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path).map_err(|e| {
            Error::Io(std::io::Error::new(
                e.kind(),
                format!("reading config {}: {e}", path.display()),
            ))
        })?;
        text.parse().map_err(|e| match e {
            Error::Invalid(m) => Error::Invalid(format!("{}: {m}", path.display())),
            other => other,
        })
    }
}

impl FromStr for Config {
    type Err = Error;

    /// Parses and validates a config from TOML text.
    fn from_str(s: &str) -> Result<Config> {
        let raw: RawConfig = toml::from_str(s).map_err(|e| invalid(e.to_string()))?;
        raw.validate()
    }
}

// ---------------------------------------------------------------------------
// Raw (serde) form
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    mountpoint: PathBuf,
    db: PathBuf,
    default_policy: Option<RawPolicy>,
    #[serde(default)]
    allow_other: bool,
    #[serde(default = "default_true")]
    keep_cache: bool,
    metrics_listen: Option<String>,
    l1: RawL1,
    l2: Option<RawL2>,
    tiering: Option<RawTiering>,
    trace: Option<RawTrace>,
    #[serde(default, rename = "rule")]
    rules: Vec<RawRule>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawL1 {
    path: PathBuf,
    #[serde(default)]
    encrypt: bool,
    key_file: Option<PathBuf>,
    min_free: Option<RawSize>,
    target_free: Option<RawSize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawL2 {
    path: PathBuf,
    #[serde(default)]
    encrypt: bool,
    key_file: Option<PathBuf>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTrace {
    path: PathBuf,
    max_size: Option<RawSize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTiering {
    upload_delay: Option<String>,
    upload_workers: Option<usize>,
    fetch_workers: Option<usize>,
    evict_interval: Option<String>,
    episode_gap: Option<String>,
    admit_window: Option<String>,
    admit_bytes: Option<RawSize>,
    max_fetch_fraction: Option<RawNumber>,
    chunk_quiet: Option<String>,
    /// Deprecated, ignored: any value is accepted with a warning.
    chunk_hole_wait: Option<toml::Value>,
    sync_max_bytes: Option<RawSize>,
    sync_max_age: Option<String>,
    write_wait_timeout: Option<String>,
    whole_fetch: Option<bool>,
    read_cache_max: Option<RawSize>,
    read_cache_window: Option<String>,
    prefetch_chunks: Option<u32>,
}

/// A TOML float or integer.
#[derive(Deserialize)]
#[serde(untagged)]
enum RawNumber {
    Float(f64),
    Int(i64),
}

impl RawNumber {
    fn value(&self) -> f64 {
        match self {
            RawNumber::Float(f) => *f,
            RawNumber::Int(i) => *i as f64,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRule {
    path: PathBuf,
    policy: RawPolicy,
    name: Option<String>,
    #[serde(default)]
    upload_early: bool,
}

#[derive(Deserialize, Clone, Copy)]
#[serde(rename_all = "lowercase")]
enum RawPolicy {
    Pinned,
    Tiered,
}

impl From<RawPolicy> for Policy {
    fn from(p: RawPolicy) -> Policy {
        match p {
            RawPolicy::Pinned => Policy::Pinned,
            RawPolicy::Tiered => Policy::Tiered,
        }
    }
}

/// A size is either a TOML integer (bytes) or a string like `"10G"`.
#[derive(Deserialize)]
#[serde(untagged)]
enum RawSize {
    Bytes(u64),
    Text(String),
}

impl RawSize {
    fn to_bytes(&self, key: &str) -> Result<u64> {
        match self {
            RawSize::Bytes(n) => Ok(*n),
            RawSize::Text(s) => parse_size(s).map_err(|m| invalid(format!("{key}: {m}"))),
        }
    }

    /// A size, or a percentage (`"10%"`, at most 100) as a fraction.
    fn to_cache_size(&self, key: &str) -> Result<CacheSize> {
        if let RawSize::Text(s) = self {
            if let Some(p) = s.trim().strip_suffix('%') {
                let v: f64 = p.trim().parse().map_err(|_| {
                    invalid(format!("{key}: bad percentage {s:?}: expected a number"))
                })?;
                if !(0.0..=100.0).contains(&v) {
                    return Err(invalid(format!(
                        "{key}: percentage {s:?} must be between 0 and 100"
                    )));
                }
                return Ok(CacheSize::Fraction(v / 100.0));
            }
        }
        self.to_bytes(key).map(CacheSize::Bytes)
    }
}

impl RawConfig {
    fn validate(self) -> Result<Config> {
        check_absolute("mountpoint", &self.mountpoint)?;
        check_absolute("db", &self.db)?;
        let metrics_listen = self
            .metrics_listen
            .map(|s| {
                s.parse::<SocketAddr>().map_err(|e| {
                    invalid(format!(
                        "metrics_listen: {s:?} is not an address like 127.0.0.1:9477: {e}"
                    ))
                })
            })
            .transpose()?;

        // L1
        check_absolute("l1.path", &self.l1.path)?;
        let l1_key = check_key("l1", self.l1.encrypt, self.l1.key_file)?;
        let min_free = self
            .l1
            .min_free
            .map(|s| s.to_bytes("l1.min_free"))
            .transpose()?;
        let target_free = self
            .l1
            .target_free
            .map(|s| s.to_bytes("l1.target_free"))
            .transpose()?;
        let (min_free, target_free) = match (min_free, target_free, self.l2.is_some()) {
            (Some(min), Some(target), _) => (min, target),
            (min, target, false) => {
                // Without L2 nothing is evicted. A missing value defaults to
                // 0 for min_free and to min_free for target_free, so the
                // pair stays consistent.
                let min = min.unwrap_or(0);
                (min, target.unwrap_or(min))
            }
            (_, _, true) => {
                return Err(invalid(
                    "l1.min_free and l1.target_free are required when [l2] is configured",
                ))
            }
        };
        if target_free < min_free {
            return Err(invalid(format!(
                "l1.target_free ({target_free}) must be >= l1.min_free ({min_free})"
            )));
        }
        let l1 = L1Config {
            path: self.l1.path,
            encrypt: self.l1.encrypt,
            key_file: l1_key,
            min_free,
            target_free,
        };

        // L2
        let l2 = match self.l2 {
            None => None,
            Some(raw) => {
                check_absolute("l2.path", &raw.path)?;
                let key_file = check_key("l2", raw.encrypt, raw.key_file)?;
                Some(L2Config {
                    path: raw.path,
                    encrypt: raw.encrypt,
                    key_file,
                })
            }
        };

        // Tiering
        let mut deprecated = Vec::new();
        let defaults = TieringConfig::default();
        let tiering = match self.tiering {
            None => defaults,
            Some(raw) => {
                let upload_delay = match raw.upload_delay {
                    Some(s) => parse_duration(&s)
                        .map_err(|m| invalid(format!("tiering.upload_delay: {m}")))?,
                    None => defaults.upload_delay,
                };
                let evict_interval = match raw.evict_interval {
                    Some(s) => parse_duration(&s)
                        .map_err(|m| invalid(format!("tiering.evict_interval: {m}")))?,
                    None => defaults.evict_interval,
                };
                if evict_interval.is_zero() {
                    return Err(invalid("tiering.evict_interval must be greater than 0"));
                }
                let upload_workers = raw.upload_workers.unwrap_or(defaults.upload_workers);
                let fetch_workers = raw.fetch_workers.unwrap_or(defaults.fetch_workers);
                if upload_workers == 0 {
                    return Err(invalid("tiering.upload_workers must be at least 1"));
                }
                if fetch_workers == 0 {
                    return Err(invalid("tiering.fetch_workers must be at least 1"));
                }
                let episode_gap = match raw.episode_gap {
                    Some(s) => parse_duration(&s)
                        .map_err(|m| invalid(format!("tiering.episode_gap: {m}")))?,
                    None => defaults.episode_gap,
                };
                if episode_gap.is_zero() {
                    return Err(invalid("tiering.episode_gap must be greater than 0"));
                }
                let admit_window = match raw.admit_window {
                    Some(s) => parse_duration(&s)
                        .map_err(|m| invalid(format!("tiering.admit_window: {m}")))?,
                    None => defaults.admit_window,
                };
                if admit_window < episode_gap {
                    return Err(invalid(format!(
                        "tiering.admit_window ({admit_window:?}) must be at least \
                         tiering.episode_gap ({episode_gap:?}): a second episode starts \
                         one gap after the first at the earliest"
                    )));
                }
                let admit_bytes = raw
                    .admit_bytes
                    .map(|s| s.to_bytes("tiering.admit_bytes"))
                    .transpose()?
                    .unwrap_or(defaults.admit_bytes);
                let max_fetch_fraction = raw
                    .max_fetch_fraction
                    .map(|n| n.value())
                    .unwrap_or(defaults.max_fetch_fraction);
                if !(max_fetch_fraction > 0.0 && max_fetch_fraction <= 1.0) {
                    return Err(invalid(format!(
                        "tiering.max_fetch_fraction ({max_fetch_fraction}) must be greater \
                         than 0 and at most 1"
                    )));
                }
                let chunk_quiet = match raw.chunk_quiet {
                    Some(s) => parse_duration(&s)
                        .map_err(|m| invalid(format!("tiering.chunk_quiet: {m}")))?,
                    None => defaults.chunk_quiet,
                };
                if chunk_quiet.is_zero() {
                    // 0 would upload a chunk between two writes of a writer
                    // that is still at work, and again after every write.
                    return Err(invalid("tiering.chunk_quiet must be greater than 0"));
                }
                if raw.chunk_hole_wait.is_some() {
                    deprecated.push(
                        "tiering.chunk_hole_wait is deprecated and ignored: early uploads \
                         take each slot once it is quiet, so a chunk with holes no longer \
                         waits; remove the key"
                            .to_string(),
                    );
                }
                let sync_max_bytes = raw
                    .sync_max_bytes
                    .map(|s| s.to_bytes("tiering.sync_max_bytes"))
                    .transpose()?
                    .unwrap_or(defaults.sync_max_bytes);
                if sync_max_bytes == 0 {
                    return Err(invalid("tiering.sync_max_bytes must be greater than 0"));
                }
                let sync_max_age = match raw.sync_max_age {
                    Some(s) => parse_duration(&s)
                        .map_err(|m| invalid(format!("tiering.sync_max_age: {m}")))?,
                    None => defaults.sync_max_age,
                };
                if sync_max_age.is_zero() {
                    return Err(invalid("tiering.sync_max_age must be greater than 0"));
                }
                let write_wait_timeout = match raw.write_wait_timeout {
                    Some(s) => parse_duration(&s)
                        .map_err(|m| invalid(format!("tiering.write_wait_timeout: {m}")))?,
                    None => defaults.write_wait_timeout,
                };
                if write_wait_timeout.is_zero() {
                    return Err(invalid("tiering.write_wait_timeout must be greater than 0"));
                }
                if write_wait_timeout > MAX_WRITE_WAIT {
                    // A write blocked longer than that is a hung write; the
                    // wait histogram ends there too.
                    return Err(invalid("tiering.write_wait_timeout must be at most 15m"));
                }
                let whole_fetch = raw.whole_fetch.unwrap_or(defaults.whole_fetch);
                let read_cache_max = raw
                    .read_cache_max
                    .map(|s| s.to_cache_size("tiering.read_cache_max"))
                    .transpose()?
                    .unwrap_or(defaults.read_cache_max);
                if let CacheSize::Bytes(n) = read_cache_max {
                    if n > 0 && n < tierfs_core::CHUNK_SIZE {
                        return Err(invalid(format!(
                            "tiering.read_cache_max ({n} bytes) must be 0 or at least one \
                             chunk ({} bytes)",
                            tierfs_core::CHUNK_SIZE
                        )));
                    }
                }
                let read_cache_window = match raw.read_cache_window {
                    Some(s) => parse_duration(&s)
                        .map_err(|m| invalid(format!("tiering.read_cache_window: {m}")))?,
                    None => defaults.read_cache_window,
                };
                if read_cache_window < Duration::from_secs(1) {
                    // Two reads within a second are one access: a shorter
                    // window would admit nothing.
                    return Err(invalid("tiering.read_cache_window must be at least 1s"));
                }
                let prefetch_chunks = raw.prefetch_chunks.unwrap_or(defaults.prefetch_chunks);
                if prefetch_chunks > MAX_PREFETCH_CHUNKS {
                    return Err(invalid(format!(
                        "tiering.prefetch_chunks ({prefetch_chunks}) must be at most \
                         {MAX_PREFETCH_CHUNKS}"
                    )));
                }
                TieringConfig {
                    upload_delay,
                    upload_workers,
                    fetch_workers,
                    evict_interval,
                    episode_gap,
                    admit_window,
                    admit_bytes,
                    max_fetch_fraction,
                    chunk_quiet,
                    sync_max_bytes,
                    sync_max_age,
                    write_wait_timeout,
                    whole_fetch,
                    read_cache_max,
                    read_cache_window,
                    prefetch_chunks,
                }
            }
        };

        // Policies
        let default_policy = match self.default_policy {
            Some(p) => p.into(),
            None if l2.is_some() => Policy::Tiered,
            None => Policy::Pinned,
        };
        if l2.is_none() && default_policy == Policy::Tiered {
            return Err(invalid("default_policy = \"tiered\" needs an [l2] section"));
        }
        let mut rules = Vec::with_capacity(self.rules.len());
        for raw in self.rules {
            let policy: Policy = raw.policy.into();
            if l2.is_none() && policy == Policy::Tiered {
                return Err(invalid(format!(
                    "rule {} is tiered but there is no [l2] section",
                    raw.path.display()
                )));
            }
            if l2.is_none() && raw.upload_early {
                return Err(invalid(format!(
                    "rule {} has upload_early but there is no [l2] section",
                    raw.path.display()
                )));
            }
            rules.push(Rule {
                path: raw.path,
                policy,
                name: raw.name,
                upload_early: raw.upload_early,
            });
        }
        let rules = Rules::new(rules, default_policy)?;

        // Trace
        let trace = match self.trace {
            None => None,
            Some(raw) => {
                check_absolute("trace.path", &raw.path)?;
                let max_size = raw
                    .max_size
                    .map(|s| s.to_bytes("trace.max_size"))
                    .transpose()?
                    .unwrap_or(DEFAULT_TRACE_SIZE);
                if max_size < MIN_TRACE_SIZE {
                    return Err(invalid(format!(
                        "trace.max_size ({max_size} bytes) must be at least 1M \
                         ({MIN_TRACE_SIZE} bytes)"
                    )));
                }
                Some(TraceConfig {
                    path: raw.path,
                    max_size,
                })
            }
        };

        check_no_nesting(&self.mountpoint, &self.db, &l1, l2.as_ref())?;
        if let Some(t) = &trace {
            check_trace_path(&self.mountpoint, &self.db, &l1, l2.as_ref(), &t.path)?;
        }

        Ok(Config {
            mountpoint: self.mountpoint,
            db: self.db,
            allow_other: self.allow_other,
            keep_cache: self.keep_cache,
            metrics_listen,
            l1,
            l2,
            tiering,
            trace,
            rules,
            deprecated,
        })
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn default_true() -> bool {
    true
}

fn invalid(m: impl fmt::Display) -> Error {
    Error::Invalid(format!("config: {m}"))
}

fn check_absolute(key: &str, path: &Path) -> Result<()> {
    if path.is_absolute() {
        Ok(())
    } else {
        Err(invalid(format!(
            "{key} must be an absolute path, got {:?}",
            path.display().to_string()
        )))
    }
}

/// Returns the key file to keep: required and absolute when `encrypt` is
/// true. A key file without `encrypt` is rejected, because it suggests the
/// user expected encryption.
fn check_key(layer: &str, encrypt: bool, key_file: Option<PathBuf>) -> Result<Option<PathBuf>> {
    match (encrypt, key_file) {
        (true, Some(k)) => {
            check_absolute(&format!("{layer}.key_file"), &k)?;
            Ok(Some(k))
        }
        (true, None) => Err(invalid(format!(
            "{layer}.key_file is required when {layer}.encrypt = true"
        ))),
        (false, Some(_)) => Err(invalid(format!(
            "{layer}.key_file is set but {layer}.encrypt is false"
        ))),
        (false, None) => Ok(None),
    }
}

/// Rejects layouts where a layer or the database lives inside the FUSE
/// mount (tierfs would call into itself and deadlock), where the mountpoint
/// lives inside a layer or the database path, and where L1 and L2 are the
/// same directory or nested. Paths are compared lexically after
/// normalization; symlinks are not resolved.
fn check_no_nesting(
    mountpoint: &Path,
    db: &Path,
    l1: &L1Config,
    l2: Option<&L2Config>,
) -> Result<()> {
    let mnt = normalize_query_path(mountpoint);
    let mut others = vec![
        ("db", normalize_query_path(db)),
        ("l1.path", normalize_query_path(&l1.path)),
    ];
    if let Some(l2) = l2 {
        others.push(("l2.path", normalize_query_path(&l2.path)));
    }
    for (key, path) in &others {
        if path.starts_with(&mnt) {
            return Err(invalid(format!(
                "{key} ({}) must not be inside mountpoint ({})",
                path.display(),
                mnt.display()
            )));
        }
        if mnt.starts_with(path) {
            return Err(invalid(format!(
                "mountpoint ({}) must not be inside {key} ({})",
                mnt.display(),
                path.display()
            )));
        }
    }
    if let Some(l2) = l2 {
        let a = normalize_query_path(&l1.path);
        let b = normalize_query_path(&l2.path);
        if a == b {
            return Err(invalid(format!(
                "l1.path and l2.path are the same directory ({})",
                a.display()
            )));
        }
        if a.starts_with(&b) || b.starts_with(&a) {
            return Err(invalid(format!(
                "l1.path ({}) and l2.path ({}) must not be nested",
                a.display(),
                b.display()
            )));
        }
    }
    Ok(())
}

/// Rejects a trace file inside the mountpoint (the writer thread would
/// call into the filesystem it traces, and every write of it would be
/// traced again), inside a layer (its directory belongs to the blob store,
/// and in L1 the file would take the space the evictor manages), and at
/// the path of the database or of its `-wal` and `-shm` files. Compared
/// lexically, like `check_no_nesting`.
fn check_trace_path(
    mountpoint: &Path,
    db: &Path,
    l1: &L1Config,
    l2: Option<&L2Config>,
    trace: &Path,
) -> Result<()> {
    let t = normalize_query_path(trace);
    let mut dirs = vec![
        ("mountpoint", normalize_query_path(mountpoint)),
        ("l1.path", normalize_query_path(&l1.path)),
    ];
    if let Some(l2) = l2 {
        dirs.push(("l2.path", normalize_query_path(&l2.path)));
    }
    for (key, dir) in &dirs {
        if t.starts_with(dir) {
            return Err(invalid(format!(
                "trace.path ({}) must not be inside {key} ({})",
                t.display(),
                dir.display()
            )));
        }
    }
    // SQLite keeps the database in three files.
    let db = normalize_query_path(db);
    for suffix in ["", "-wal", "-shm"] {
        let mut f = db.clone().into_os_string();
        f.push(suffix);
        if t.as_os_str() == f {
            return Err(invalid(format!(
                "trace.path ({}) must not be a file of the database",
                t.display()
            )));
        }
    }
    Ok(())
}

/// Normalizes a rule path: it must be absolute without `..`. `.` components
/// and trailing or repeated slashes are dropped.
fn normalize_rule_path(path: &Path) -> Result<PathBuf> {
    let shown = path.display().to_string();
    if !path.is_absolute() {
        return Err(invalid(format!("rule path {shown:?} must be absolute")));
    }
    let mut out = PathBuf::from("/");
    for c in path.components() {
        match c {
            Component::RootDir | Component::CurDir => {}
            Component::Normal(n) => out.push(n),
            Component::ParentDir => {
                return Err(invalid(format!(
                    "rule path {shown:?} must not contain \"..\""
                )))
            }
            Component::Prefix(_) => {
                return Err(invalid(format!("rule path {shown:?} has a prefix")))
            }
        }
    }
    Ok(out)
}

/// Lexical normalization of a path inside the mount. Never fails.
fn normalize_query_path(path: &Path) -> PathBuf {
    let mut out = PathBuf::from("/");
    for c in path.components() {
        match c {
            Component::Normal(n) => out.push(n),
            Component::ParentDir => {
                out.pop();
            }
            Component::RootDir | Component::CurDir | Component::Prefix(_) => {}
        }
    }
    out
}

/// Splits `"60s"` into `(60, "s")`. The number must be plain decimal digits.
fn split_number<'a>(s: &'a str, what: &str) -> std::result::Result<(u64, &'a str), String> {
    let t = s.trim();
    let end = t.find(|c: char| !c.is_ascii_digit()).unwrap_or(t.len());
    let (num, unit) = t.split_at(end);
    if num.is_empty() {
        return Err(format!("bad {what} {s:?}: expected a whole number"));
    }
    let n = num
        .parse()
        .map_err(|_| format!("bad {what} {s:?}: number too large"))?;
    Ok((n, unit.trim()))
}

/// Parses `"123"`, `"10K"`, `"10M"`, `"10G"`, `"10T"` (powers of 1024).
/// The unit is case-insensitive. A K, M, G or T unit may be followed by
/// `B` or `iB` (`"10GiB"`, `"10GB"`), which mean the same thing. A plain
/// `B` without a K, M, G or T unit (`"10B"`) means bytes. Any other suffix,
/// such as `"10iB"`, is an error.
pub fn parse_size(s: &str) -> std::result::Result<u64, String> {
    let (n, unit) = split_number(s, "size")?;
    let unit = unit.to_ascii_uppercase();
    let (prefix, suffix) = match unit.chars().next() {
        Some(c @ ('K' | 'M' | 'G' | 'T')) => (Some(c), &unit[1..]),
        _ => (None, unit.as_str()),
    };
    let shift = match (prefix, suffix) {
        (None, "" | "B") => 0,
        (Some('K'), "" | "B" | "IB") => 10,
        (Some('M'), "" | "B" | "IB") => 20,
        (Some('G'), "" | "B" | "IB") => 30,
        (Some('T'), "" | "B" | "IB") => 40,
        _ => return Err(format!("bad size {s:?}: unit must be K, M, G or T")),
    };
    n.checked_mul(1u64 << shift)
        .ok_or_else(|| format!("bad size {s:?}: too large"))
}

/// Parses `"500ms"`, `"60s"`, `"5m"`, `"1h"`. A unit is required.
pub fn parse_duration(s: &str) -> std::result::Result<Duration, String> {
    let (n, unit) = split_number(s, "duration")?;
    let ms_per_unit: u64 = match unit {
        "ms" => 1,
        "s" => 1_000,
        "m" => 60_000,
        "h" => 3_600_000,
        "" => return Err(format!("bad duration {s:?}: missing unit (ms, s, m, h)")),
        _ => return Err(format!("bad duration {s:?}: unit must be ms, s, m or h")),
    };
    n.checked_mul(ms_per_unit)
        .map(Duration::from_millis)
        .ok_or_else(|| format!("bad duration {s:?}: too large"))
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXAMPLE: &str = r#"
mountpoint = "/mnt/pool"
db = "/var/lib/tierfs/meta.sqlite"
default_policy = "tiered"
allow_other = true

[l1]
path = "/srv/tierfs/l1"
encrypt = false
min_free = "10G"      # evict when free space on the L1 filesystem drops below this
target_free = "20G"   # evict until this much is free

[l2]
path = "/mnt/remote/tierfs"
encrypt = true
key_file = "/etc/tierfs/l2.key"

[tiering]
upload_delay = "60s"   # a blob is uploaded once it was not written for this long
upload_workers = 2
fetch_workers = 2
evict_interval = "30s"
episode_gap = "60s"
admit_window = "30m"
admit_bytes = "64M"
max_fetch_fraction = 0.25

[[rule]]
path = "/staging"
policy = "pinned"

[[rule]]
path = "/scratch"
policy = "pinned"
"#;

    const MINIMAL_PINNED: &str = r#"
mountpoint = "/mnt/pool"
db = "/var/lib/tierfs/meta.sqlite"
[l1]
path = "/srv/tierfs/l1"
"#;

    fn parse(s: &str) -> Result<Config> {
        s.parse()
    }

    /// Asserts that `s` fails with `Error::Invalid` whose message contains
    /// `needle`.
    fn assert_invalid(s: &str, needle: &str) {
        match parse(s) {
            Err(Error::Invalid(m)) => {
                assert!(m.contains(needle), "message {m:?} lacks {needle:?}")
            }
            other => panic!("expected Invalid containing {needle:?}, got {other:?}"),
        }
    }

    fn example_with(from: &str, to: &str) -> String {
        assert!(EXAMPLE.contains(from), "{from:?} not in example");
        EXAMPLE.replacen(from, to, 1)
    }

    fn p(s: &str) -> PathBuf {
        PathBuf::from(s)
    }

    #[test]
    fn metrics_listen_is_optional_and_parsed() {
        assert_eq!(parse(EXAMPLE).unwrap().metrics_listen, None);
        let c = parse(&format!("metrics_listen = \"127.0.0.1:9477\"\n{EXAMPLE}")).unwrap();
        assert_eq!(c.metrics_listen, Some("127.0.0.1:9477".parse().unwrap()));
        assert_invalid(
            &format!("metrics_listen = \"localhost\"\n{EXAMPLE}"),
            "metrics_listen",
        );
    }

    #[test]
    fn rule_names_default_to_the_path() {
        let c = parse(&example_with(
            "path = \"/scratch\"\npolicy = \"pinned\"",
            "path = \"/scratch/\"\npolicy = \"pinned\"\nname = \"tmp\"",
        ))
        .unwrap();
        let mut labels = c.rules.labels();
        labels.sort();
        assert_eq!(labels, vec!["/staging".to_string(), "tmp".to_string()]);
        let i = c.rules.rule_index(Path::new("/scratch/x/y")).unwrap();
        assert_eq!(c.rules.rules()[i].label(), "tmp");
        let i = c.rules.rule_index(Path::new("/staging")).unwrap();
        assert_eq!(c.rules.rules()[i].label(), "/staging");
        assert_eq!(c.rules.rule_index(Path::new("/other/file")), None);
    }

    #[test]
    fn rule_names_are_checked() {
        let named = |name: &str| {
            example_with(
                "path = \"/scratch\"\npolicy = \"pinned\"",
                &format!("path = \"/scratch\"\npolicy = \"pinned\"\nname = {name:?}"),
            )
        };
        assert_invalid(&named(""), "must not be empty");
        assert_invalid(&named("  "), "must not be empty");
        assert_invalid(&named(&"x".repeat(65)), "longer than 64");
        assert!(parse(&named(&"x".repeat(64))).is_ok());
        assert_invalid(&named("default"), "reserved");
        assert_invalid(&named("untracked"), "reserved");
        assert_invalid(&named("-"), "reserved");
        assert!(parse(&named("-x")).is_ok());
        // Clashes with the default name (the path) of the other rule.
        assert_invalid(&named("/staging"), "duplicate rule name");
        assert!(parse(&named("scratch")).is_ok());
    }

    #[test]
    fn upload_early_and_write_wait_options() {
        let c = parse(EXAMPLE).unwrap();
        assert!(!c.upload_early_for(Path::new("/staging/a")));
        let c = parse(&example_with(
            "path = \"/staging\"\npolicy = \"pinned\"",
            "path = \"/staging\"\npolicy = \"pinned\"\nupload_early = true",
        ))
        .unwrap();
        assert!(c.upload_early_for(Path::new("/staging/a")));
        assert!(!c.upload_early_for(Path::new("/scratch/a")));
        assert!(!c.upload_early_for(Path::new("/other")));
        assert_eq!(c.policy_for(Path::new("/staging/a")), Policy::Pinned);

        let c = parse(&example_with(
            "max_fetch_fraction = 0.25",
            "max_fetch_fraction = 0.25\nchunk_quiet = \"5s\"\nwrite_wait_timeout = \"10s\"",
        ))
        .unwrap();
        assert_eq!(c.tiering.chunk_quiet, Duration::from_secs(5));
        assert_eq!(c.tiering.write_wait_timeout, Duration::from_secs(10));
        assert!(c.deprecated.is_empty());
        // The deprecated key is accepted with a warning, and ignored.
        let c = parse(&example_with(
            "max_fetch_fraction = 0.25",
            "max_fetch_fraction = 0.25\nchunk_hole_wait = \"0s\"",
        ))
        .unwrap();
        assert_eq!(c.deprecated.len(), 1);
        assert!(c.deprecated[0].contains("chunk_hole_wait"));
        // With any value, since it is ignored.
        for v in ["\"soon\"", "5", "false"] {
            let c = parse(&example_with(
                "max_fetch_fraction = 0.25",
                &format!("max_fetch_fraction = 0.25\nchunk_hole_wait = {v}"),
            ))
            .unwrap();
            assert_eq!(c.deprecated.len(), 1, "{v}");
        }
        let c = parse(&example_with(
            "max_fetch_fraction = 0.25",
            "max_fetch_fraction = 0.25\nsync_max_bytes = \"256M\"\nsync_max_age = \"30s\"",
        ))
        .unwrap();
        assert_eq!(c.tiering.sync_max_bytes, 256 << 20);
        assert_eq!(c.tiering.sync_max_age, Duration::from_secs(30));
        assert_invalid(
            &example_with("max_fetch_fraction = 0.25", "sync_max_bytes = 0"),
            "sync_max_bytes",
        );
        assert_invalid(
            &example_with("max_fetch_fraction = 0.25", "sync_max_age = \"0s\""),
            "sync_max_age",
        );
        assert_invalid(
            &example_with("max_fetch_fraction = 0.25", "chunk_quiet = \"x\""),
            "chunk_quiet",
        );
        let c = parse(&example_with(
            "max_fetch_fraction = 0.25",
            "max_fetch_fraction = 0.25\nwhole_fetch = true\nread_cache_max = \"25%\"\n\
             read_cache_window = \"10m\"\nprefetch_chunks = 0",
        ))
        .unwrap();
        assert!(c.tiering.whole_fetch);
        assert_eq!(c.tiering.read_cache_max, CacheSize::Fraction(0.25));
        assert_eq!(c.tiering.read_cache_window, Duration::from_secs(600));
        assert_eq!(c.tiering.prefetch_chunks, 0);
        for (v, want) in [
            ("\"2G\"", CacheSize::Bytes(2 << 30)),
            ("0", CacheSize::Bytes(0)),
            ("\"0%\"", CacheSize::Fraction(0.0)),
        ] {
            let c = parse(&example_with(
                "max_fetch_fraction = 0.25",
                &format!("max_fetch_fraction = 0.25\nread_cache_max = {v}"),
            ))
            .unwrap();
            assert_eq!(c.tiering.read_cache_max, want, "{v}");
        }
        assert_invalid(
            &example_with("max_fetch_fraction = 0.25", "read_cache_max = \"101%\""),
            "read_cache_max",
        );
        assert_invalid(
            &example_with("max_fetch_fraction = 0.25", "read_cache_max = \"x%\""),
            "read_cache_max",
        );
        assert_invalid(
            &example_with("max_fetch_fraction = 0.25", "read_cache_window = \"0s\""),
            "read_cache_window must be at least 1s",
        );
        assert_invalid(
            &example_with("max_fetch_fraction = 0.25", "read_cache_window = \"999ms\""),
            "read_cache_window must be at least 1s",
        );
        assert_invalid(
            &example_with("max_fetch_fraction = 0.25", "read_cache_max = \"1M\""),
            "read_cache_max (1048576 bytes) must be 0 or at least one chunk",
        );
        let c = parse(&example_with(
            "max_fetch_fraction = 0.25",
            "max_fetch_fraction = 0.25\nread_cache_max = \"4M\"\nread_cache_window = \"1s\"",
        ))
        .unwrap();
        assert_eq!(c.tiering.read_cache_max, CacheSize::Bytes(4 << 20));
        assert_eq!(c.tiering.read_cache_window, Duration::from_secs(1));
        assert_invalid(
            &example_with("max_fetch_fraction = 0.25", "prefetch_chunks = 65"),
            "prefetch_chunks",
        );
        assert_invalid(
            &example_with("max_fetch_fraction = 0.25", "write_wait_timeout = \"1d\""),
            "write_wait_timeout",
        );
        assert_invalid(
            &example_with("max_fetch_fraction = 0.25", "chunk_quiet = \"0s\""),
            "chunk_quiet must be greater than 0",
        );
        assert_invalid(
            &example_with("max_fetch_fraction = 0.25", "write_wait_timeout = \"0s\""),
            "write_wait_timeout must be greater than 0",
        );
        assert_invalid(
            &example_with("max_fetch_fraction = 0.25", "write_wait_timeout = \"16m\""),
            "write_wait_timeout must be at most 15m",
        );
        let c = parse(&example_with(
            "max_fetch_fraction = 0.25",
            "write_wait_timeout = \"15m\"",
        ))
        .unwrap();
        assert_eq!(c.tiering.write_wait_timeout, Duration::from_secs(900));
        // Without L2 there is nothing to upload to.
        assert_invalid(
            &format!("{MINIMAL_PINNED}[[rule]]\npath = \"/a\"\npolicy = \"pinned\"\nupload_early = true\n"),
            "upload_early",
        );
    }

    #[test]
    fn keep_cache_defaults_to_true() {
        assert!(parse(EXAMPLE).unwrap().keep_cache);
        assert!(parse(MINIMAL_PINNED).unwrap().keep_cache);
        let c = parse(&format!("keep_cache = false\n{EXAMPLE}")).unwrap();
        assert!(!c.keep_cache);
        assert_invalid(&format!("keep_cache = \"no\"\n{EXAMPLE}"), "keep_cache");
    }

    #[test]
    fn parses_example() {
        let c = Config::from_str(EXAMPLE).unwrap();
        assert_eq!(c.mountpoint, p("/mnt/pool"));
        assert_eq!(c.db, p("/var/lib/tierfs/meta.sqlite"));
        assert_eq!(c.rules.default_policy(), Policy::Tiered);
        assert!(c.allow_other);
        assert_eq!(
            c.l1,
            L1Config {
                path: p("/srv/tierfs/l1"),
                encrypt: false,
                key_file: None,
                min_free: 10 << 30,
                target_free: 20 << 30,
            }
        );
        assert_eq!(
            c.l2,
            Some(L2Config {
                path: p("/mnt/remote/tierfs"),
                encrypt: true,
                key_file: Some(p("/etc/tierfs/l2.key")),
            })
        );
        assert_eq!(
            c.tiering,
            TieringConfig {
                upload_delay: Duration::from_secs(60),
                upload_workers: 2,
                fetch_workers: 2,
                evict_interval: Duration::from_secs(30),
                episode_gap: Duration::from_secs(60),
                admit_window: Duration::from_secs(1800),
                admit_bytes: 64 << 20,
                max_fetch_fraction: 0.25,
                chunk_quiet: Duration::from_secs(45),
                sync_max_bytes: 1 << 30,
                sync_max_age: Duration::from_secs(600),
                write_wait_timeout: Duration::from_secs(180),
                whole_fetch: false,
                read_cache_max: CacheSize::Fraction(0.1),
                read_cache_window: Duration::from_secs(3600),
                prefetch_chunks: 4,
            }
        );
        let rules: Vec<_> = c
            .rules
            .rules()
            .iter()
            .map(|r| (r.path.clone(), r.policy))
            .collect();
        assert_eq!(
            rules,
            vec![
                (p("/staging"), Policy::Pinned),
                (p("/scratch"), Policy::Pinned)
            ]
        );
        assert_eq!(c.policy_for(Path::new("/staging/x.tmp")), Policy::Pinned);
        assert_eq!(c.policy_for(Path::new("/archive/file.bin")), Policy::Tiered);
    }

    #[test]
    fn load_from_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tierfs.toml");
        std::fs::write(&path, EXAMPLE).unwrap();
        let c = Config::load(&path).unwrap();
        assert_eq!(c, parse(EXAMPLE).unwrap());

        let missing = dir.path().join("missing.toml");
        match Config::load(&missing) {
            Err(Error::Io(e)) => {
                assert_eq!(e.kind(), std::io::ErrorKind::NotFound);
                assert!(e.to_string().contains("missing.toml"));
            }
            other => panic!("expected Io error, got {other:?}"),
        }

        std::fs::write(&path, "mountpoint = 1").unwrap();
        match Config::load(&path) {
            Err(Error::Invalid(m)) => assert!(m.contains("tierfs.toml")),
            other => panic!("expected Invalid, got {other:?}"),
        }
    }

    #[test]
    fn minimal_without_l2_is_all_pinned() {
        let c = parse(MINIMAL_PINNED).unwrap();
        assert_eq!(c.l2, None);
        assert_eq!(c.rules.default_policy(), Policy::Pinned);
        assert!(!c.allow_other);
        assert_eq!(c.l1.min_free, 0);
        assert_eq!(c.l1.target_free, 0);
        assert_eq!(c.tiering, TieringConfig::default());
        assert_eq!(c.policy_for(Path::new("/anything")), Policy::Pinned);
    }

    #[test]
    fn default_policy_is_tiered_with_l2() {
        let s = example_with("default_policy = \"tiered\"\n", "");
        assert_eq!(parse(&s).unwrap().rules.default_policy(), Policy::Tiered);
    }

    #[test]
    fn tiered_without_l2_is_error() {
        let s = format!("{MINIMAL_PINNED}\n[[rule]]\npath = \"/archive\"\npolicy = \"tiered\"\n");
        assert_invalid(&s, "no [l2]");
        let s = format!("default_policy = \"tiered\"\n{MINIMAL_PINNED}");
        assert_invalid(&s, "needs an [l2]");
    }

    #[test]
    fn relative_paths_rejected() {
        assert_invalid(
            &example_with("\"/mnt/pool\"", "\"mnt/pool\""),
            "mountpoint must be an absolute",
        );
        assert_invalid(
            &example_with("\"/var/lib/tierfs/meta.sqlite\"", "\"meta.sqlite\""),
            "db must be an absolute",
        );
        assert_invalid(
            &example_with("\"/srv/tierfs/l1\"", "\"l1\""),
            "l1.path must be an absolute",
        );
        assert_invalid(
            &example_with("\"/mnt/remote/tierfs\"", "\"./archive\""),
            "l2.path must be an absolute",
        );
        assert_invalid(
            &example_with("\"/etc/tierfs/l2.key\"", "\"l2.key\""),
            "l2.key_file must be an absolute",
        );
    }

    #[test]
    fn target_free_below_min_free_rejected() {
        assert_invalid(&example_with("\"20G\"", "\"5G\""), "must be >= l1.min_free");
        // Equal is fine.
        parse(&example_with("\"20G\"", "\"10G\"")).unwrap();
    }

    #[test]
    fn free_space_required_with_l2() {
        assert_invalid(
            &example_with("target_free = \"20G\"", ""),
            "required when [l2]",
        );
        assert_invalid(
            &example_with("min_free = \"10G\"", ""),
            "required when [l2]",
        );
    }

    #[test]
    fn layers_and_db_not_nested_with_mountpoint() {
        // A layer or the database inside the mount.
        assert_invalid(
            &example_with("\"/srv/tierfs/l1\"", "\"/mnt/pool/l1\""),
            "l1.path (/mnt/pool/l1) must not be inside mountpoint",
        );
        assert_invalid(
            &example_with("\"/mnt/remote/tierfs\"", "\"/mnt/pool/./archive/\""),
            "l2.path (/mnt/pool/archive) must not be inside mountpoint",
        );
        assert_invalid(
            &example_with(
                "\"/var/lib/tierfs/meta.sqlite\"",
                "\"/mnt/pool/meta.sqlite\"",
            ),
            "db (/mnt/pool/meta.sqlite) must not be inside mountpoint",
        );
        assert_invalid(
            &example_with("\"/srv/tierfs/l1\"", "\"/mnt/pool\""),
            "l1.path (/mnt/pool) must not be inside mountpoint",
        );
        // The mountpoint inside a layer or the database path.
        assert_invalid(
            &example_with("\"/mnt/pool\"", "\"/srv/tierfs/l1/mnt\""),
            "mountpoint (/srv/tierfs/l1/mnt) must not be inside l1.path",
        );
        assert_invalid(
            &example_with("\"/mnt/pool\"", "\"/mnt/remote/tierfs/pool\""),
            "mountpoint (/mnt/remote/tierfs/pool) must not be inside l2.path",
        );
        assert_invalid(
            &example_with("\"/mnt/pool\"", "\"/var/lib/tierfs/meta.sqlite/x\""),
            "must not be inside db",
        );
        // A sibling whose name shares a prefix is fine.
        parse(&example_with("\"/srv/tierfs/l1\"", "\"/mnt/pool2/l1\"")).unwrap();
    }

    #[test]
    fn trace_is_optional_parsed_and_checked() {
        assert_eq!(parse(EXAMPLE).unwrap().trace, None);
        let with = |table: &str| format!("{EXAMPLE}\n[trace]\n{table}");
        let c = parse(&with("path = \"/var/lib/tierfs/trace.tsv\"\n")).unwrap();
        assert_eq!(
            c.trace,
            Some(TraceConfig {
                path: p("/var/lib/tierfs/trace.tsv"),
                max_size: 1 << 30,
            })
        );
        let c = parse(&with(
            "path = \"/var/lib/tierfs/trace.tsv\"\nmax_size = \"2G\"\n",
        ))
        .unwrap();
        assert_eq!(c.trace.unwrap().max_size, 2 << 30);
        // The smallest size.
        let c = parse(&with("path = \"/t/trace.tsv\"\nmax_size = \"1M\"\n")).unwrap();
        assert_eq!(c.trace.unwrap().max_size, 1 << 20);
        assert_invalid(
            &with("path = \"/t/trace.tsv\"\nmax_size = 1048575\n"),
            "trace.max_size (1048575 bytes) must be at least 1M",
        );
        assert_invalid(&with("max_size = \"1G\"\n"), "missing field `path`");
        assert_invalid(
            &with("path = \"trace.tsv\"\n"),
            "trace.path must be an absolute path",
        );
        assert_invalid(
            &with("path = \"/t/trace.tsv\"\nsize = \"1G\"\n"),
            "unknown field",
        );
        // Nesting.
        assert_invalid(
            &with("path = \"/mnt/pool/./logs/trace.tsv\"\n"),
            "trace.path (/mnt/pool/logs/trace.tsv) must not be inside mountpoint (/mnt/pool)",
        );
        assert_invalid(
            &with("path = \"/srv/tierfs/l1/trace.tsv\"\n"),
            "must not be inside l1.path",
        );
        assert_invalid(
            &with("path = \"/mnt/remote/tierfs/trace.tsv\"\n"),
            "must not be inside l2.path",
        );
        for f in ["meta.sqlite", "meta.sqlite-wal", "meta.sqlite-shm"] {
            assert_invalid(
                &with(&format!("path = \"/var/lib/tierfs/{f}\"\n")),
                "must not be a file of the database",
            );
        }
        parse(&with("path = \"/var/lib/tierfs/meta.sqlite.trace\"\n")).unwrap();
        // A sibling of the mountpoint whose name shares a prefix is fine.
        parse(&with("path = \"/mnt/pool.trace\"\n")).unwrap();
    }

    #[test]
    fn l1_and_l2_not_same_or_nested() {
        assert_invalid(
            &example_with("\"/mnt/remote/tierfs\"", "\"/srv/tierfs/l1/\""),
            "same directory",
        );
        assert_invalid(
            &example_with("\"/mnt/remote/tierfs\"", "\"/srv/tierfs/l1/l2\""),
            "must not be nested",
        );
        assert_invalid(
            &example_with("\"/mnt/remote/tierfs\"", "\"/srv/tierfs\""),
            "must not be nested",
        );
        parse(&example_with(
            "\"/mnt/remote/tierfs\"",
            "\"/srv/tierfs/l2\"",
        ))
        .unwrap();
    }

    #[test]
    fn admission_keys_are_parsed_and_checked() {
        // Defaults without the keys.
        let c = parse(MINIMAL_PINNED).unwrap();
        assert_eq!(c.tiering, TieringConfig::default());
        assert_eq!(c.tiering.admit_bytes, 64 << 20);
        let c = parse(&example_with(
            "episode_gap = \"60s\"\nadmit_window = \"30m\"\nadmit_bytes = \"64M\"\nmax_fetch_fraction = 0.25",
            "episode_gap = \"5s\"\nadmit_window = \"5s\"\nadmit_bytes = 0\nmax_fetch_fraction = 1",
        ))
        .unwrap();
        assert_eq!(c.tiering.episode_gap, Duration::from_secs(5));
        assert_eq!(c.tiering.admit_window, Duration::from_secs(5));
        assert_eq!(c.tiering.admit_bytes, 0);
        assert_eq!(c.tiering.max_fetch_fraction, 1.0);

        assert_invalid(
            &example_with("episode_gap = \"60s\"", "episode_gap = \"0s\""),
            "episode_gap must be greater than 0",
        );
        assert_invalid(
            &example_with("episode_gap = \"60s\"", "episode_gap = \"60\""),
            "tiering.episode_gap",
        );
        assert_invalid(
            &example_with("admit_window = \"30m\"", "admit_window = \"59s\""),
            "admit_window",
        );
        assert_invalid(
            &example_with("admit_bytes = \"64M\"", "admit_bytes = \"64X\""),
            "tiering.admit_bytes",
        );
        for bad in ["0", "0.0", "-0.5", "1.5", "nan"] {
            assert_invalid(
                &example_with(
                    "max_fetch_fraction = 0.25",
                    &format!("max_fetch_fraction = {bad}"),
                ),
                "max_fetch_fraction",
            );
        }
    }

    #[test]
    fn key_file_required_when_encrypting() {
        assert_invalid(
            &example_with("key_file = \"/etc/tierfs/l2.key\"\n", ""),
            "l2.key_file is required",
        );
        assert_invalid(
            &example_with("encrypt = false\n", "encrypt = true\n"),
            "l1.key_file is required",
        );
        let s = example_with(
            "encrypt = false\n",
            "encrypt = true\nkey_file = \"/etc/tierfs/l1.key\"\n",
        );
        assert_eq!(
            parse(&s).unwrap().l1.key_file,
            Some(p("/etc/tierfs/l1.key"))
        );
        assert_invalid(
            &example_with("encrypt = true\n", "encrypt = false\n"),
            "key_file is set but l2.encrypt is false",
        );
    }

    #[test]
    fn duplicate_rule_paths_rejected() {
        let s = format!("{EXAMPLE}\n[[rule]]\npath = \"/scratch\"\npolicy = \"tiered\"\n");
        assert_invalid(&s, "duplicate rule path /scratch");
        // Equal after normalization.
        let s = format!("{EXAMPLE}\n[[rule]]\npath = \"/staging/\"\npolicy = \"pinned\"\n");
        assert_invalid(&s, "duplicate rule path /staging");
        let s = format!("{EXAMPLE}\n[[rule]]\npath = \"//scratch/.\"\npolicy = \"pinned\"\n");
        assert_invalid(&s, "duplicate rule path /scratch");
    }

    #[test]
    fn bad_rule_paths_rejected() {
        let s = format!("{EXAMPLE}\n[[rule]]\npath = \"archive\"\npolicy = \"tiered\"\n");
        assert_invalid(&s, "must be absolute");
        let s = format!("{EXAMPLE}\n[[rule]]\npath = \"/archive/../etc\"\npolicy = \"tiered\"\n");
        assert_invalid(&s, "must not contain \"..\"");
    }

    #[test]
    fn unknown_keys_and_bad_values_rejected() {
        assert_invalid(&example_with("allow_other", "allow_others"), "allow_others");
        assert_invalid(
            &example_with("policy = \"pinned\"", "policy = \"cached\""),
            "cached",
        );
        assert_invalid(&example_with("\"10G\"", "\"10X\""), "l1.min_free");
        assert_invalid(&example_with("\"60s\"", "\"60\""), "tiering.upload_delay");
        assert_invalid(
            &example_with("\"30s\"", "\"0s\""),
            "evict_interval must be greater",
        );
        assert_invalid(
            &example_with("upload_workers = 2", "upload_workers = 0"),
            "upload_workers",
        );
        assert_invalid(
            &example_with("fetch_workers = 2", "fetch_workers = 0"),
            "fetch_workers",
        );
        assert_invalid(
            &example_with("mountpoint = \"/mnt/pool\"\n", ""),
            "mountpoint",
        );
    }

    #[test]
    fn size_as_integer() {
        let s = example_with("\"10G\"", "1048576");
        assert_eq!(parse(&s).unwrap().l1.min_free, 1 << 20);
    }

    #[test]
    fn sizes() {
        assert_eq!(parse_size("0"), Ok(0));
        assert_eq!(parse_size("123"), Ok(123));
        assert_eq!(parse_size("1K"), Ok(1024));
        assert_eq!(parse_size("2M"), Ok(2 << 20));
        assert_eq!(parse_size("10G"), Ok(10 << 30));
        assert_eq!(parse_size("3T"), Ok(3 << 40));
        assert_eq!(parse_size("10g"), Ok(10 << 30));
        assert_eq!(parse_size("10GiB"), Ok(10 << 30));
        assert_eq!(parse_size("10 GB"), Ok(10 << 30));
        assert_eq!(parse_size("5B"), Ok(5));
        assert_eq!(parse_size("5b"), Ok(5));
        assert_eq!(parse_size("1kib"), Ok(1024));
        assert!(parse_size("10ib").is_err());
        assert!(parse_size("10iB").is_err());
        assert!(parse_size("10GiBB").is_err());
        assert!(parse_size("10KG").is_err());
        assert!(parse_size("").is_err());
        assert!(parse_size("G").is_err());
        assert!(parse_size("-1G").is_err());
        assert!(parse_size("1.5G").is_err());
        assert!(parse_size("10P").is_err());
        assert!(parse_size("99999999999T").is_err());
        assert!(parse_size("999999999999999999999").is_err());
    }

    #[test]
    fn durations() {
        assert_eq!(parse_duration("250ms"), Ok(Duration::from_millis(250)));
        assert_eq!(parse_duration("60s"), Ok(Duration::from_secs(60)));
        assert_eq!(parse_duration("5m"), Ok(Duration::from_secs(300)));
        assert_eq!(parse_duration("2h"), Ok(Duration::from_secs(7200)));
        assert_eq!(parse_duration("0s"), Ok(Duration::ZERO));
        assert!(parse_duration("60").is_err());
        assert!(parse_duration("s").is_err());
        assert!(parse_duration("1d").is_err());
        assert!(parse_duration("1.5s").is_err());
        assert!(parse_duration("-1s").is_err());
    }

    fn rules(list: &[(&str, Policy)], default: Policy) -> Rules {
        Rules::new(
            list.iter()
                .map(|(path, policy)| Rule {
                    path: p(path),
                    policy: *policy,
                    name: None,
                    upload_early: false,
                })
                .collect(),
            default,
        )
        .unwrap()
    }

    #[test]
    fn prefix_matches_whole_components() {
        let r = rules(&[("/staging", Policy::Pinned)], Policy::Tiered);
        let at = |s: &str| r.policy_for(Path::new(s));
        assert_eq!(at("/staging"), Policy::Pinned);
        assert_eq!(at("/staging/"), Policy::Pinned);
        assert_eq!(at("/staging/a"), Policy::Pinned);
        assert_eq!(at("/staging/a/b/c"), Policy::Pinned);
        assert_eq!(at("/stagingX"), Policy::Tiered);
        assert_eq!(at("/stagingX/a"), Policy::Tiered);
        assert_eq!(at("/stag"), Policy::Tiered);
        assert_eq!(at("/"), Policy::Tiered);
        assert_eq!(at("/archive/staging"), Policy::Tiered);
    }

    #[test]
    fn longest_prefix_wins() {
        let r = rules(
            &[
                ("/data", Policy::Pinned),
                ("/data/archive", Policy::Tiered),
                ("/data/archive/hot", Policy::Pinned),
            ],
            Policy::Tiered,
        );
        let at = |s: &str| r.policy_for(Path::new(s));
        assert_eq!(at("/data/x"), Policy::Pinned);
        assert_eq!(at("/data/archive"), Policy::Tiered);
        assert_eq!(at("/data/archive/x"), Policy::Tiered);
        assert_eq!(at("/data/archive/hot/x"), Policy::Pinned);
        assert_eq!(at("/data/archivehot"), Policy::Pinned);
        assert_eq!(at("/other"), Policy::Tiered);

        // The config order does not matter.
        let r2 = rules(
            &[
                ("/data/archive/hot", Policy::Pinned),
                ("/data/archive", Policy::Tiered),
                ("/data", Policy::Pinned),
            ],
            Policy::Tiered,
        );
        for s in [
            "/data/x",
            "/data/archive/x",
            "/data/archive/hot/x",
            "/other",
        ] {
            assert_eq!(r2.policy_for(Path::new(s)), at(s), "{s}");
        }
    }

    #[test]
    fn root_rule() {
        let r = rules(
            &[("/", Policy::Pinned), ("/archive", Policy::Tiered)],
            Policy::Tiered,
        );
        let at = |s: &str| r.policy_for(Path::new(s));
        assert_eq!(at("/"), Policy::Pinned);
        assert_eq!(at("/a"), Policy::Pinned);
        assert_eq!(at("/a/b"), Policy::Pinned);
        assert_eq!(at("/archive"), Policy::Tiered);
        assert_eq!(at("/archive/a"), Policy::Tiered);
        assert_eq!(at("/archives"), Policy::Pinned);
        assert_eq!(r.rules()[0].path, p("/archive"));
        assert_eq!(r.rules()[1].path, p("/"));
    }

    #[test]
    fn root_rule_in_config() {
        let s = format!("{EXAMPLE}\n[[rule]]\npath = \"/\"\npolicy = \"pinned\"\n");
        let c = parse(&s).unwrap();
        assert_eq!(c.policy_for(Path::new("/archive/a")), Policy::Pinned);
        assert_eq!(c.policy_for(Path::new("/")), Policy::Pinned);
    }

    #[test]
    fn trailing_slashes_in_rules() {
        let r = rules(&[("/staging/", Policy::Pinned)], Policy::Tiered);
        assert_eq!(r.rules()[0].path, p("/staging"));
        assert_eq!(r.policy_for(Path::new("/staging")), Policy::Pinned);
        assert_eq!(r.policy_for(Path::new("/staging/a")), Policy::Pinned);
        assert_eq!(r.policy_for(Path::new("/stagingX")), Policy::Tiered);
    }

    #[test]
    fn dot_dot_in_query_is_resolved_lexically() {
        let r = rules(&[("/staging", Policy::Pinned)], Policy::Tiered);
        let at = |s: &str| r.policy_for(Path::new(s));
        assert_eq!(at("/staging/../archive/a"), Policy::Tiered);
        assert_eq!(at("/archive/../staging/a"), Policy::Pinned);
        assert_eq!(at("/../../staging"), Policy::Pinned);
        assert_eq!(at("/staging/./a"), Policy::Pinned);
        // A relative path counts from the mount root.
        assert_eq!(at("staging/a"), Policy::Pinned);
    }

    #[test]
    fn rules_new_rejects_dot_dot_and_relative() {
        let bad = |path: &str| {
            Rules::new(
                vec![Rule {
                    path: p(path),
                    policy: Policy::Pinned,
                    name: None,
                    upload_early: false,
                }],
                Policy::Tiered,
            )
        };
        assert!(matches!(bad(".."), Err(Error::Invalid(_))));
        assert!(matches!(bad("/a/.."), Err(Error::Invalid(_))));
        assert!(matches!(bad("/a/../b"), Err(Error::Invalid(_))));
        assert!(matches!(bad("a"), Err(Error::Invalid(_))));
        assert!(matches!(bad(""), Err(Error::Invalid(_))));
        assert!(bad("/a/./b").is_ok());
    }

    #[test]
    fn config_is_a_policy_resolver_object() {
        let c: Box<dyn PolicyResolver> = Box::new(parse(EXAMPLE).unwrap());
        assert_eq!(c.policy_for(Path::new("/scratch/t")), Policy::Pinned);
    }
}
