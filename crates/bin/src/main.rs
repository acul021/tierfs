//! The `tierfs` binary.
//!
//! ```text
//! tierfs [--config PATH]        mount and serve until SIGINT or SIGTERM
//! tierfs fsck [--config PATH]   compare the blob stores with the metadata
//! ```
//!
//! The default config path is `/etc/tierfs/config.toml`. Log output goes to
//! stderr; `RUST_LOG` sets the level (default `info`).
//!
//! Mount sequence: load the config, warn if L2 is a kernel CIFS mount
//! without the DNS resolver of keyutils (`check_cifs_resolver`), open both
//! stores (wrapped in `EncryptedStore` where `encrypt = true`) and remove
//! their leftover temporary blobs, open the metadata and retag the whole
//! tree with the current rules (on a fresh filesystem, give the root
//! directory to the user running tierfs), start the metrics server if
//! `metrics_listen` is set, start the tier engine, build the filesystem,
//! mount, and hand the session's notifier to the filesystem (it
//! invalidates the kernel page cache after a shared copy; see `keep_cache`
//! in the config).
//!
//! The daemon holds an exclusive `flock` on `<db>.lock` for its lifetime
//! and refuses to start if another process holds it: one instance per
//! database, L1 and L2, and counts its start in the file. `fsck` only reads
//! and does not take the lock. It checks whether a daemon holds it, with a
//! shared `flock` that it drops at once, before and after its scan, and
//! warns in its report if a daemon held it or the count of starts moved.
//!
//! SIGINT, SIGTERM and SIGHUP unmount through fuser, which always detaches
//! lazily (`umount2(MNT_DETACH)` as root, `fusermount3 -u -z` otherwise):
//! the mountpoint disappears at once, open files keep working, and the
//! session ends when the last one is closed. If that unmount fails, and on
//! every further signal, tierfs calls the lazy unmount itself. The shutdown
//! then follows the order documented on `tierfs_fuse::TierFs`: the session
//! drops the filesystem, the engine stops, and the pin thread gets a
//! bounded wait.

mod fsck;

use std::ffi::CString;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::mpsc;
use std::sync::Arc;
use std::time::Duration;

use log::{error, info, warn};
use tierfs_config::{CacheSize, Config};
use tierfs_core::{BlobStore, Error, MetaStore, PolicyResolver, Result, ROOT_INO};
use tierfs_crypt::{load_key, EncryptedStore};
use tierfs_fuse::{mount_config, TierFs};
use tierfs_meta::SqliteMeta;
use tierfs_metrics::{Metrics, MetricsConfig, RuleMatcher};
use tierfs_store::LocalDirStore;
use tierfs_tier::{
    CacheMax, ReadCacheConfig, Tier, TierConfig, Trace, TraceConfig, TraceHeader, TraceRule,
};

const DEFAULT_CONFIG: &str = "/etc/tierfs/config.toml";
/// FUSE worker threads. Several, so that a read waiting on L2 does not
/// stall every other request.
const FUSE_THREADS: usize = 16;
/// How long to wait for the pin thread after the engine stopped.
const PIN_WAIT: Duration = Duration::from_secs(10);
/// How often the metrics gauges are updated.
const GAUGE_INTERVAL: Duration = Duration::from_secs(15);

const USAGE: &str = "\
usage: tierfs [--config PATH]        mount and serve until SIGINT or SIGTERM
       tierfs fsck [--config PATH]   compare the blob stores with the metadata

The default config path is /etc/tierfs/config.toml.";

enum Command {
    Mount(PathBuf),
    Fsck(PathBuf),
    Help,
    Version,
}

fn parse_args(args: &[String]) -> std::result::Result<Command, String> {
    let mut fsck = false;
    let mut config = PathBuf::from(DEFAULT_CONFIG);
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "fsck" if !fsck => fsck = true,
            "-c" | "--config" => {
                config = it.next().ok_or_else(|| format!("{a} needs a path"))?.into();
            }
            "-h" | "--help" => return Ok(Command::Help),
            "-V" | "--version" => return Ok(Command::Version),
            other => match other.strip_prefix("--config=") {
                Some(p) => config = p.into(),
                None => return Err(format!("unexpected argument {other:?}")),
            },
        }
    }
    Ok(if fsck {
        Command::Fsck(config)
    } else {
        Command::Mount(config)
    })
}

fn main() -> ExitCode {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let cmd = match parse_args(&args) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("tierfs: {e}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    match cmd {
        Command::Help => {
            println!("{USAGE}");
            ExitCode::SUCCESS
        }
        Command::Version => {
            println!("tierfs {}", env!("CARGO_PKG_VERSION"));
            ExitCode::SUCCESS
        }
        Command::Mount(path) => match run_mount(&path) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                error!("{e}");
                ExitCode::from(2)
            }
        },
        Command::Fsck(path) => match run_fsck(&path) {
            Ok(true) => ExitCode::SUCCESS,
            Ok(false) => ExitCode::from(1),
            Err(e) => {
                error!("{e}");
                ExitCode::from(2)
            }
        },
    }
}

// ---------------------------------------------------------------------------
// fsck
// ---------------------------------------------------------------------------

/// Returns true if the stores and the metadata agree. Lists the stores
/// without decrypting anything, so no key is needed.
fn run_fsck(config: &Path) -> Result<bool> {
    fsck_to(config, &mut std::io::stdout().lock())
}

/// `run_fsck`, with the report written to `out`.
fn fsck_to(config: &Path, out: &mut impl std::io::Write) -> Result<bool> {
    let cfg = load_config(config)?;
    let l1 = LocalDirStore::new(&cfg.l1.path).map_err(|e| fsck::open_hint("l1.path", e))?;
    let l2 = match &cfg.l2 {
        Some(c) => Some(LocalDirStore::new(&c.path).map_err(|e| fsck::open_hint("l2.path", e))?),
        None => None,
    };
    // Read-only: fsck never changes the database, also while it is mounted.
    let meta = SqliteMeta::open_read_only(&cfg.db)?;
    // Before and after the scan: a mount that started or ended during it
    // makes its results just as unreliable.
    let before = instance_running(&cfg.db);
    let format = match &cfg.l2 {
        Some(c) if c.encrypt => fsck::Format::Encrypted,
        _ => fsck::Format::Plain,
    };
    let report = fsck::fsck(
        &meta,
        &l1,
        l2.as_ref().map(|s| (s as &dyn BlobStore, format)),
    )?;
    let rollback = rollback_state(&cfg.db, &meta);
    let after = instance_running(&cfg.db);
    let (mounted, note) = mount_state(before, after);
    if let Some(note) = note {
        writeln!(out, "{note}")?;
    }
    let files = fsck::StoreFiles {
        l1: &l1,
        l2: l2.as_ref(),
    };
    report.print(out, mounted, Some(&meta), Some(&files))?;
    match rollback {
        None => {}
        Some((copy, Ok(r))) => r.print(out, &copy, mounted)?,
        Some((copy, Err(e))) => {
            writeln!(
                out,
                "rollback of the database to {}: cannot tell whether it is safe: {e}",
                copy.display()
            )?;
        }
    }
    Ok(report.is_clean())
}

/// For a migrated database with a copy of an older version next to it
/// (see `tierfs_meta::backup_path`): the copy, and whether a rollback to
/// it is safe. The newest copy of a version older than the database by
/// modification time counts, the one of the higher version if two have
/// the same time (`<db>.v2.bak` from the migration of version 2,
/// `<db>.v1.bak` from one of version 1). `None` without such a copy.
fn rollback_state(db: &Path, meta: &SqliteMeta) -> Option<(PathBuf, Result<fsck::Rollback>)> {
    // The migration names the copy after the database file with symbolic
    // links resolved.
    let real = std::fs::canonicalize(db).unwrap_or_else(|_| db.to_path_buf());
    let (version, copy) = (1..meta.schema_version())
        .map(|v| (v, tierfs_meta::backup_path(&real, v)))
        .filter_map(|(v, p)| {
            let t = std::fs::metadata(&p).and_then(|m| m.modified()).ok()?;
            Some((t, v, p))
        })
        .max_by_key(|(t, v, _)| (*t, *v))
        .map(|(_, v, p)| (v, p))?;
    let r = SqliteMeta::open_read_only(&copy).and_then(|c| {
        if c.schema_version() != version {
            return Err(Error::Other(format!(
                "the copy has schema version {}, not {version}",
                c.schema_version()
            )));
        }
        fsck::rollback_check(meta, &c)
    });
    Some((copy, r))
}

/// Whether fsck must treat the filesystem as mounted, from the probes
/// (`instance_running`) before and after its scan: if either saw a running
/// instance, if a daemon started in between (the count of starts moved),
/// or if either failed. A failed probe also gives a line for the report.
fn mount_state(before: Result<Probe>, after: Result<Probe>) -> (bool, Option<String>) {
    let mut mounted = false;
    let mut errors = Vec::new();
    if let (Ok(b), Ok(a)) = (&before, &after) {
        mounted |= b.starts != a.starts;
    }
    for r in [before, after] {
        match r {
            Ok(p) => mounted |= p.running,
            Err(e) => errors.push(e.to_string()),
        }
    }
    if errors.is_empty() {
        return (mounted, None);
    }
    let note = format!(
        "WARNING: could not tell whether the filesystem is mounted ({}); \
         treat it as mounted.",
        errors.join("; ")
    );
    (true, Some(note))
}

// ---------------------------------------------------------------------------
// mount
// ---------------------------------------------------------------------------

/// Opens the store of one layer, removes its leftover temporary blobs, and
/// wraps it in `EncryptedStore` if configured.
///
/// With `random_reads` (L2), blobs that handles read directly are opened
/// without the kernel's readahead (`BlobStore::open_random`); copies keep
/// it.
fn layer_store(
    name: &str,
    path: &Path,
    encrypt: bool,
    key_file: Option<&Path>,
    random_reads: bool,
) -> Result<Arc<dyn BlobStore>> {
    let raw = LocalDirStore::new(path)
        .map_err(|e| fsck::open_hint(&format!("{name}.path"), e))?
        .with_random_reads(random_reads);
    let removed = raw.clean_tmp()?;
    if removed > 0 {
        info!("{name}: removed {removed} leftover temporary blobs");
    }
    if !encrypt {
        return Ok(Arc::new(raw));
    }
    let key_file =
        key_file.ok_or_else(|| Error::Invalid(format!("{name}: encrypt without key_file")))?;
    // Borrowed from the zeroizing buffer, so no copy of the key is left.
    let key = load_key(key_file)?;
    Ok(Arc::new(EncryptedStore::with_key(raw, &key)))
}

/// The config rules as the metrics see them: the `rule` label of a path.
struct ConfigRules(Arc<Config>);

impl RuleMatcher for ConfigRules {
    fn rule_index(&self, path: &Path) -> Option<usize> {
        self.0.rules.rule_index(path)
    }
}

/// Metrics labelled by the rules of `cfg`, with the L2 series if the
/// config has `[l2]`.
fn new_metrics(cfg: &Arc<Config>) -> Metrics {
    let m = Metrics::with_rules(
        MetricsConfig::default(),
        cfg.rules.labels(),
        Arc::new(ConfigRules(cfg.clone())),
    );
    if cfg.l2.is_some() {
        m.with_l2()
    } else {
        m
    }
}

/// `f_type` of `statfs` for kernel SMB2/3 mounts (`mount -t smb3`, and
/// `mount -t cifs` on current kernels).
const SMB2_MAGIC: u32 = 0xFE53_4D42;
/// `f_type` of `statfs` for kernel CIFS (SMB1) mounts.
const CIFS_MAGIC: u32 = 0xFF53_4D42;
/// Where keyutils puts the helper that the kernel CIFS client calls
/// (through `request-key`) to resolve the server name.
const DNS_RESOLVERS: [&str; 2] = ["/sbin/key.dns_resolver", "/usr/sbin/key.dns_resolver"];

/// The warning for an L2 path on a kernel CIFS or SMB mount (`cifs`)
/// when the DNS helper of keyutils is missing (`resolver` is false).
fn cifs_resolver_warning(path: &Path, cifs: bool, resolver: bool) -> Option<String> {
    if resolver || !cifs {
        return None;
    }
    Some(format!(
        "l2.path {} is on a kernel CIFS mount, and {} is missing: the CIFS client \
         cannot resolve the server name again when it reconnects, so it stays on \
         the old address when the server moves. Install keyutils (apt install keyutils).",
        path.display(),
        DNS_RESOLVERS[0]
    ))
}

/// The filesystem types of kernel CIFS and SMB mounts in
/// `/proc/self/mountinfo`.
fn is_cifs_fstype(fstype: &str) -> bool {
    fstype == "cifs" || fstype == "smb3"
}

/// Undoes the octal escapes of `/proc/self/mountinfo` (`\040` for a
/// space, `\011`, `\012`, `\134`).
fn unescape_mountinfo(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        let oct = b
            .get(i + 1..i + 4)
            .filter(|d| d.iter().all(|c| (b'0'..=b'7').contains(c)));
        match (b[i], oct) {
            (b'\\', Some(d)) => {
                let v = d.iter().fold(0u32, |v, c| v * 8 + u32::from(c - b'0'));
                out.push(v as u8);
                i += 4;
            }
            (c, _) => {
                out.push(c);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// `path` with `.` and `..` resolved by name, without asking the
/// filesystem (no symbolic links are followed).
fn lexical_path(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for c in path.components() {
        match c {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                out.pop();
            }
            c => out.push(c),
        }
    }
    out
}

/// The filesystem type of the mount that holds `path`, from the text of
/// `/proc/self/mountinfo`: the mount with the longest mount point that
/// contains `path`, the later line if two mounts share a mount point (the
/// later one is on top). `None` if no line matches.
fn mount_fstype(mountinfo: &str, path: &Path) -> Option<String> {
    let path = lexical_path(path);
    let mut best: Option<(usize, String)> = None;
    for line in mountinfo.lines() {
        let fields: Vec<&str> = line.split(' ').collect();
        let (Some(point), Some(sep)) = (fields.get(4), fields.iter().position(|f| *f == "-"))
        else {
            continue;
        };
        let Some(fstype) = fields.get(sep + 1) else {
            continue;
        };
        let point = PathBuf::from(unescape_mountinfo(point));
        if !path.starts_with(&point) {
            continue;
        }
        let depth = point.components().count();
        if best.as_ref().is_none_or(|(d, _)| depth >= *d) {
            best = Some((depth, unescape_mountinfo(fstype)));
        }
    }
    best.map(|(_, t)| t)
}

/// The `f_type` of the filesystem `path` is on. The magic numbers are 32
/// bit, so the cast drops nothing of them. Asks the server on a network
/// filesystem, so only the fallback of `on_cifs`.
fn fs_type(path: &Path) -> std::io::Result<u32> {
    let c = CString::new(path.as_os_str().as_bytes())
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
    let mut st = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: `c` is a valid NUL-terminated path and `st` has room for a
    // statfs, which the call fills on success.
    if unsafe { libc::statfs(c.as_ptr(), st.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: statfs returned 0, so it initialized `st`.
    let st = unsafe { st.assume_init() };
    Ok(st.f_type as u32)
}

/// Whether `path` is on a kernel CIFS or SMB mount. Reads the mount table,
/// which works while the server does not answer; only if it cannot be read
/// does it fall back to `statfs`, which asks the server.
fn on_cifs(path: &Path) -> std::io::Result<bool> {
    match std::fs::read_to_string("/proc/self/mountinfo") {
        Ok(text) => Ok(mount_fstype(&text, path).is_some_and(|t| is_cifs_fstype(&t))),
        Err(_) => fs_type(path).map(|t| t == SMB2_MAGIC || t == CIFS_MAGIC),
    }
}

/// Warns at startup if L2 is a kernel CIFS mount and the DNS resolver of
/// keyutils is missing (see `cifs_resolver_warning`). Runs before the L2
/// store is opened, so the warning also comes when L2 does not answer.
/// Never fails: tierfs starts either way.
fn check_cifs_resolver(path: &Path) {
    let cifs = match on_cifs(path) {
        Ok(c) => c,
        Err(e) => {
            warn!(
                "l2: cannot tell the filesystem type of {}: {e}",
                path.display()
            );
            return;
        }
    };
    let resolver = DNS_RESOLVERS.iter().any(|p| Path::new(p).exists());
    if let Some(w) = cifs_resolver_warning(path, cifs, resolver) {
        warn!("{w}");
    }
}

/// Starts the trace of `[trace]`. Its header describes L1 and the rules
/// for the replay (`tools/trace_replay.py`); the rule names of the records
/// need `metrics`.
fn start_trace(
    cfg: &Config,
    t: &tierfs_config::TraceConfig,
    l1: &dyn BlobStore,
    metrics: Option<Arc<Metrics>>,
) -> Result<Trace> {
    let l1_total = l1.space()?.total;
    let header = TraceHeader {
        l1_total,
        min_free: cfg.l1.min_free,
        target_free: cfg.l1.target_free,
        upload_delay: cfg.tiering.upload_delay,
        chunk_quiet: cfg.tiering.chunk_quiet,
        read_cache_max: match cfg.tiering.read_cache_max {
            CacheSize::Bytes(n) => n,
            CacheSize::Fraction(f) => (l1_total as f64 * f.clamp(0.0, 1.0)) as u64,
        },
        read_cache_window: cfg.tiering.read_cache_window,
        prefetch_chunks: cfg.tiering.prefetch_chunks,
        whole_fetch: cfg.tiering.whole_fetch,
        default_policy: cfg.rules.default_policy(),
        rules: cfg
            .rules
            .rules()
            .iter()
            .map(|r| TraceRule {
                name: r.label(),
                policy: r.policy,
                upload_early: r.upload_early,
            })
            .collect(),
    };
    if metrics.is_none() {
        warn!("trace: without metrics_listen the records carry no rule names");
    }
    let cfg = TraceConfig {
        path: t.path.clone(),
        max_size: t.max_size,
    };
    Trace::start(cfg, header, metrics)
        .map_err(|e| Error::Other(format!("starting the trace {}: {e}", t.path.display())))
}

/// Starts coverage tracking for every blob already in L1, labelled with the
/// rule of its first path.
fn restore_l1_metrics(meta: &dyn MetaStore, l1: &dyn BlobStore, m: &Metrics) {
    let ids = match l1.list() {
        Ok(ids) => ids,
        Err(e) => {
            warn!("listing L1 for the metrics failed: {e}");
            return;
        }
    };
    let mut n = 0usize;
    for id in ids {
        if let Ok(st) = meta.blob(id) {
            if st.in_l1 {
                let paths = meta.blob_paths(id).unwrap_or_default();
                m.l1_restored(id, st.size, m.rule_for_paths(&paths));
                n += 1;
            }
        }
    }
    info!("metrics: tracking {n} blobs already in L1");
}

/// On a fresh filesystem (an empty root still owned by root), gives the
/// root directory to the user and group that run tierfs, so a non-root
/// daemon can use its own mount. Later ownership changes are kept.
fn own_fresh_root(meta: &dyn MetaStore) -> Result<()> {
    // SAFETY: geteuid and getegid have no preconditions.
    let (uid, gid) = unsafe { (libc::geteuid(), libc::getegid()) };
    let root = meta.getattr(ROOT_INO)?;
    if uid == 0 || root.uid != 0 || root.gid != 0 || !meta.readdir(ROOT_INO, 0)?.is_empty() {
        return Ok(());
    }
    let set = tierfs_core::SetAttr {
        uid: Some(uid),
        gid: Some(gid),
        ..Default::default()
    };
    meta.setattr(ROOT_INO, &set)?;
    info!("fresh filesystem: root directory owned by {uid}:{gid}");
    Ok(())
}

/// Blocks SIGINT, SIGTERM and SIGHUP in this thread. Threads spawned
/// afterwards inherit the mask, so only `sigwait` sees these signals.
fn block_signals() -> Result<libc::sigset_t> {
    // SAFETY: sigset_t is plain data; sigemptyset initializes it before use.
    unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        for sig in [libc::SIGINT, libc::SIGTERM, libc::SIGHUP] {
            libc::sigaddset(&mut set, sig);
        }
        let r = libc::pthread_sigmask(libc::SIG_BLOCK, &set, std::ptr::null_mut());
        if r != 0 {
            return Err(Error::Io(std::io::Error::from_raw_os_error(r)));
        }
        Ok(set)
    }
}

fn wait_signal(set: &libc::sigset_t) -> i32 {
    loop {
        let mut sig = 0;
        // SAFETY: `set` is an initialized signal set and `sig` a valid out
        // pointer.
        if unsafe { libc::sigwait(set, &mut sig) } == 0 {
            return sig;
        }
    }
}

/// Detaches the mount even if it is busy, like fuser's own unmount. The
/// FUSE session keeps serving the open files and ends when the last one is
/// closed. Used when fuser's unmount failed and on repeated signals.
fn lazy_unmount(path: &Path) -> std::io::Result<()> {
    // SAFETY: geteuid has no preconditions.
    if unsafe { libc::geteuid() } == 0 {
        let c = CString::new(path.as_os_str().as_bytes())
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
        // SAFETY: `c` is a valid NUL-terminated path.
        if unsafe { libc::umount2(c.as_ptr(), libc::MNT_DETACH) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        return Ok(());
    }
    let status = std::process::Command::new("fusermount3")
        .arg("-u")
        .arg("-z")
        .arg(path)
        .status()?;
    if status.success() {
        Ok(())
    } else {
        Err(std::io::Error::other(format!(
            "fusermount3 -u -z failed: {status}"
        )))
    }
}

/// Waits for signals. The first one unmounts through fuser (a lazy
/// detach); if that fails, and on every further signal, it detaches with
/// `lazy_unmount` directly. After a successful detach the session may still
/// serve open files until they are closed.
fn signal_loop(set: libc::sigset_t, mut unmounter: fuser::SessionUnmounter, mountpoint: PathBuf) {
    let mut first = true;
    loop {
        let sig = wait_signal(&set);
        let fallback = if first {
            first = false;
            info!("signal {sig}: unmounting {}", mountpoint.display());
            match unmounter.unmount() {
                Ok(()) => {
                    info!("unmounted; tierfs exits when the last open file is closed");
                    false
                }
                Err(e) => {
                    warn!("unmount failed ({e}), detaching directly");
                    true
                }
            }
        } else {
            info!("signal {sig}: detaching {} again", mountpoint.display());
            true
        };
        if fallback {
            match lazy_unmount(&mountpoint) {
                Ok(()) => info!("detached {}", mountpoint.display()),
                // EINVAL or a fusermount3 error: usually not mounted anymore.
                Err(e) => warn!("lazy unmount of {}: {e}", mountpoint.display()),
            }
        }
    }
}

/// The database path `db` with every symlink resolved, also when the file
/// does not exist yet (its directory is resolved then, and a dangling
/// symlink is followed to its target), so that every path of one database
/// names one lock file.
fn resolve_db(db: &Path) -> PathBuf {
    let mut path = db.to_path_buf();
    // A bound on symlink chains, like the kernel's.
    for _ in 0..40 {
        if let Ok(p) = std::fs::canonicalize(&path) {
            return p;
        }
        match std::fs::read_link(&path) {
            Ok(target) => {
                path = match path.parent() {
                    Some(dir) => dir.join(target),
                    None => target,
                };
            }
            Err(_) => break,
        }
    }
    let (Some(dir), Some(name)) = (path.parent(), path.file_name()) else {
        return path;
    };
    let dir = if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    };
    match std::fs::canonicalize(dir) {
        Ok(d) => d.join(name),
        Err(_) => path,
    }
}

/// Path of the lock file of the database `db`: `<db>.lock`, next to the
/// database file that `db` resolves to (`resolve_db`).
fn lock_path(db: &Path) -> PathBuf {
    let mut name = resolve_db(db).into_os_string();
    name.push(".lock");
    PathBuf::from(name)
}

/// How long the daemon retries its lock while another process holds it: a
/// `tierfs fsck` probe holds it shared for a moment.
const LOCK_RETRY: Duration = Duration::from_secs(2);

/// The number of daemon starts that the lock file `file` records
/// (`lock_instance`): the first number in it, 0 for an empty file (one of
/// an older version).
fn read_starts(file: &std::fs::File, path: &Path) -> Result<u64> {
    use std::os::unix::fs::FileExt;
    let mut buf = [0u8; 64];
    let n = file
        .read_at(&mut buf, 0)
        .map_err(|e| Error::Other(format!("reading lock file {}: {e}", path.display())))?;
    let text = String::from_utf8_lossy(&buf[..n]);
    match text.split_whitespace().next() {
        None => Ok(0),
        Some(t) => t.parse().map_err(|_| {
            Error::Other(format!(
                "lock file {} does not start with a number: {text:?}",
                path.display()
            ))
        }),
    }
}

/// Takes an exclusive `flock` on `<db>.lock`, so only one tierfs instance
/// serves a database (and its L1 and L2). The lock lasts as long as the
/// returned file is open. Fails if another process holds it for longer
/// than `wait`. Then counts the start in the file: the number of starts
/// and the process id, at offset 0 in one write of fixed width. fsck
/// compares the number before and after its scan, which tells it about a
/// daemon that started and ended between its two probes of the lock.
fn lock_instance(db: &Path, wait: Duration) -> Result<std::fs::File> {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::FileExt;
    let path = lock_path(db);
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&path)
        .map_err(|e| Error::Other(format!("opening lock file {}: {e}", path.display())))?;
    let deadline = std::time::Instant::now() + wait;
    loop {
        // SAFETY: flock on a file descriptor we own.
        if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
            // A file that does not parse (damaged) starts over at 1: what
            // counts for fsck is that the content changes.
            let starts = read_starts(&file, &path).unwrap_or(0).wrapping_add(1);
            let line = format!("{starts:020} {:010}\n", std::process::id());
            file.write_all_at(line.as_bytes(), 0)
                .map_err(|e| Error::Other(format!("writing lock file {}: {e}", path.display())))?;
            return Ok(file);
        }
        let e = std::io::Error::last_os_error();
        if e.raw_os_error() != Some(libc::EWOULDBLOCK) {
            return Err(Error::Other(format!("locking {}: {e}", path.display())));
        }
        if std::time::Instant::now() >= deadline {
            return Err(Error::Other(format!(
                "another process holds {}: another tierfs instance (only one may serve \
                 a database), or a tierfs fsck that probes it",
                path.display()
            )));
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// What a probe of the lock file of a database saw (`instance_running`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Probe {
    /// A tierfs instance held the lock.
    running: bool,
    /// The daemon starts the lock file records (0 without a lock file).
    starts: u64,
}

/// Whether a tierfs instance holds the lock file of the database `db`
/// (`lock_instance`), so the filesystem is mounted, and how many daemon
/// starts the file records. Probes with a shared `flock` and drops it at
/// once; creates nothing. A daemon that starts during the probe retries
/// its lock for `LOCK_RETRY`.
fn instance_running(db: &Path) -> Result<Probe> {
    use std::os::fd::AsRawFd;
    let path = lock_path(db);
    let file = match std::fs::File::open(&path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(Probe {
                running: false,
                starts: 0,
            })
        }
        Err(e) => {
            return Err(Error::Other(format!(
                "opening lock file {}: {e}",
                path.display()
            )))
        }
    };
    // SAFETY: flock on a file descriptor we own; closing it drops the lock.
    let running = if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_SH | libc::LOCK_NB) } == 0 {
        false
    } else {
        let e = std::io::Error::last_os_error();
        if e.raw_os_error() != Some(libc::EWOULDBLOCK) {
            return Err(Error::Other(format!("probing {}: {e}", path.display())));
        }
        true
    };
    let starts = read_starts(&file, &path)?;
    Ok(Probe { running, starts })
}

/// Loads the config and logs a warning for each deprecated key it uses.
/// Every subcommand that reads the config loads it this way.
fn load_config(path: &Path) -> Result<Config> {
    let cfg = Config::load(path)?;
    for w in &cfg.deprecated {
        warn!("config: {w}");
    }
    Ok(cfg)
}

fn run_mount(config: &Path) -> Result<()> {
    let cfg = Arc::new(load_config(config)?);
    // Held until this function returns, after the unmount and shutdown.
    let _instance = lock_instance(&cfg.db, LOCK_RETRY)?;
    if let Some(c) = &cfg.l2 {
        check_cifs_resolver(&c.path);
    }

    let l1 = layer_store(
        "l1",
        &cfg.l1.path,
        cfg.l1.encrypt,
        cfg.l1.key_file.as_deref(),
        false,
    )?;
    let l2 = match &cfg.l2 {
        Some(c) => Some(layer_store(
            "l2",
            &c.path,
            c.encrypt,
            c.key_file.as_deref(),
            true,
        )?),
        None => None,
    };

    let meta = Arc::new(SqliteMeta::open(&cfg.db, cfg.policy_for(Path::new("/")))?);
    // The rules may have changed since the last run. The trace records
    // the blobs whose state changed, once it runs.
    let retagged = meta.retag_changed(ROOT_INO, &*cfg)?;
    own_fresh_root(&*meta)?;
    let meta_dyn: Arc<dyn MetaStore> = meta.clone();

    // Right before the first thread is spawned (the metrics server), so
    // that every thread inherits the mask.
    let signals = block_signals()?;

    let metrics = match cfg.metrics_listen {
        Some(addr) => {
            let m = Arc::new(new_metrics(&cfg));
            tierfs_metrics::serve(addr, m.clone())?;
            info!("metrics on http://{addr}/metrics");
            restore_l1_metrics(&*meta_dyn, &*l1, &m);
            Some(m)
        }
        None => None,
    };

    let tier_cfg = TierConfig {
        min_free: cfg.l1.min_free,
        target_free: cfg.l1.target_free,
        upload_delay: cfg.tiering.upload_delay,
        upload_workers: cfg.tiering.upload_workers,
        fetch_workers: cfg.tiering.fetch_workers,
        evict_interval: cfg.tiering.evict_interval,
        episode_gap: cfg.tiering.episode_gap,
        admit_window: cfg.tiering.admit_window,
        admit_bytes: cfg.tiering.admit_bytes,
        max_fetch_fraction: cfg.tiering.max_fetch_fraction,
        chunk_quiet: cfg.tiering.chunk_quiet,
        sync_max_bytes: cfg.tiering.sync_max_bytes,
        sync_max_age: cfg.tiering.sync_max_age,
        write_wait_timeout: cfg.tiering.write_wait_timeout,
        whole_fetch: cfg.tiering.whole_fetch,
        read_cache: ReadCacheConfig {
            max: match cfg.tiering.read_cache_max {
                CacheSize::Bytes(n) => CacheMax::Bytes(n),
                CacheSize::Fraction(f) => CacheMax::Fraction(f),
            },
            window: cfg.tiering.read_cache_window,
            prefetch_chunks: cfg.tiering.prefetch_chunks,
        },
    };
    let tier = Tier::with_metrics(
        meta_dyn.clone(),
        l1.clone(),
        l2.clone(),
        tier_cfg,
        metrics.clone(),
    );
    if let Some(t) = &cfg.trace {
        // Before the mount, so every handle is traced.
        let trace = start_trace(&cfg, t, &*l1, metrics.clone())?;
        if tier.set_trace(trace).is_err() {
            return Err(Error::Other("the trace was set twice".into()));
        }
        tier.policy_changed(&retagged);
    }
    tier.start()?;

    let resolver: Arc<dyn PolicyResolver> = cfg.clone();
    let mut fs =
        TierFs::new(meta_dyn.clone(), tier.clone(), resolver).with_keep_cache(cfg.keep_cache);
    if let Some(m) = &metrics {
        fs = fs.with_metrics(m.clone());
    }
    // The retag above may have pinned files whose blobs are out of L1.
    fs.pin_all();
    let pin_done = fs.pin_thread_done();
    // The mount consumes `fs`; the notifier exists only after it.
    let notifier_slot = fs.notifier_slot();

    let fuse_cfg = mount_config(cfg.allow_other, FUSE_THREADS);
    let mut session = match fuser::Session::new(fs, &cfg.mountpoint, &fuse_cfg) {
        Ok(s) => s,
        Err(e) => {
            tier.shutdown();
            return Err(Error::Other(format!(
                "mounting {}: {e}",
                cfg.mountpoint.display()
            )));
        }
    };
    notifier_slot.set(session.notifier());
    info!("mounted {}", cfg.mountpoint.display());

    let unmounter = session.unmount_callable();
    let mountpoint = cfg.mountpoint.clone();
    let spawned = std::thread::Builder::new()
        .name("tierfs-signal".into())
        .spawn(move || signal_loop(signals, unmounter, mountpoint));
    if let Err(e) = spawned {
        // Dropping the session unmounts and drops the filesystem.
        drop(session);
        tier.shutdown();
        return Err(Error::Other(format!("starting the signal thread: {e}")));
    }

    // Gauges, while mounted. Dropping `stats_stop` ends the thread.
    let (stats_stop, stats_rx) = mpsc::channel::<()>();
    let stats = if metrics.is_some() {
        let tier = tier.clone();
        let spawned = std::thread::Builder::new()
            .name("tierfs-stats".into())
            .spawn(move || loop {
                tier.update_gauges();
                match stats_rx.recv_timeout(GAUGE_INTERVAL) {
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                    _ => return,
                }
            });
        match spawned {
            Ok(t) => Some(t),
            Err(e) => {
                warn!("cannot start the gauge thread, gauges stay at 0: {e}");
                None
            }
        }
    } else {
        None
    };

    // Returns after the unmount, once the kernel connection is gone. The
    // session drops the TierFs before it returns.
    let served = session.run();
    info!("unmounted, shutting down");

    drop(stats_stop);
    if let Some(t) = stats {
        let _ = t.join();
    }
    tier.shutdown();
    if !pin_done.wait(PIN_WAIT) {
        warn!("pin thread still busy after {PIN_WAIT:?}, exiting anyway");
    }
    if let Err(e) = meta.flush() {
        warn!("flushing access times failed: {e}");
    }
    info!("shutdown complete");
    served.map_err(|e| Error::Other(format!("FUSE session: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn cifs_without_dns_resolver_warns() {
        let p = Path::new("/mnt/box/tierfs");
        let w = cifs_resolver_warning(p, true, false).expect("warning");
        assert!(w.contains("/mnt/box/tierfs"), "{w}");
        assert!(w.contains("/sbin/key.dns_resolver"), "{w}");
        assert!(w.contains("keyutils"), "{w}");
        assert_eq!(cifs_resolver_warning(p, true, true), None);
        assert_eq!(cifs_resolver_warning(p, false, false), None);
        assert!(is_cifs_fstype("cifs") && is_cifs_fstype("smb3"));
        assert!(!is_cifs_fstype("ext4") && !is_cifs_fstype("nfs4"));
    }

    /// Lines of `/proc/self/mountinfo` from a host like the one of the
    /// outage, with a nested mount and a mount point with a space.
    const MOUNTINFO: &str = "\
22 1 259:2 / / rw,relatime shared:1 - ext4 /dev/nvme0n1p2 rw
25 22 0:22 / /proc rw,nosuid shared:12 - proc proc rw
61 22 0:52 / /mnt/boxraw rw,relatime shared:30 - cifs //u1.your-storagebox.de/backup rw,vers=3.1.1,addr=2a01:4f8::1
62 61 0:53 / /mnt/boxraw/local rw,relatime shared:31 - tmpfs tmpfs rw
63 22 0:54 / /mnt/my\\040box rw,relatime shared:32 master:7 - smb3 //host/share rw
64 22 0:55 / /srv/data rw - ext4 /dev/sdb1 rw
65 22 0:56 / /srv/data rw - cifs //host/over rw
";

    #[test]
    fn mount_fstype_takes_the_longest_mount_point() {
        let t = |p: &str| mount_fstype(MOUNTINFO, Path::new(p));
        assert_eq!(t("/mnt/boxraw/tierfs").as_deref(), Some("cifs"));
        assert_eq!(t("/mnt/boxraw").as_deref(), Some("cifs"));
        // A mount inside the CIFS mount, and names that only share a prefix.
        assert_eq!(t("/mnt/boxraw/local/x").as_deref(), Some("tmpfs"));
        assert_eq!(t("/mnt/boxrawx/tierfs").as_deref(), Some("ext4"));
        // Escaped space, and optional fields before the separator.
        assert_eq!(t("/mnt/my box/l2").as_deref(), Some("smb3"));
        assert_eq!(t("/mnt/my\\040box/l2").as_deref(), Some("ext4"));
        // Two mounts on one mount point: the later one is on top.
        assert_eq!(t("/srv/data/l2").as_deref(), Some("cifs"));
        // Names resolved without asking the filesystem.
        assert_eq!(t("/mnt/boxraw/local/../tierfs/.").as_deref(), Some("cifs"));
        assert_eq!(mount_fstype("garbage\n", Path::new("/x")), None);
    }

    #[test]
    fn mountinfo_escapes() {
        assert_eq!(unescape_mountinfo(r"/a\040b\011c\134d"), "/a b\tc\\d");
        // Not an escape: kept as is.
        assert_eq!(unescape_mountinfo(r"/a\9b\04"), r"/a\9b\04");
    }

    #[test]
    fn fs_type_and_mounts_of_a_local_dir() {
        let dir = tempfile::tempdir().unwrap();
        let t = fs_type(dir.path()).expect("statfs");
        assert_ne!(t, SMB2_MAGIC);
        assert_ne!(t, CIFS_MAGIC);
        assert!(fs_type(&dir.path().join("missing")).is_err());
        assert!(!on_cifs(dir.path()).expect("mountinfo"));
    }

    /// Writes a config with stores in `dir` and returns its path.
    fn fsck_config(dir: &Path) -> PathBuf {
        for d in ["l1", "l2"] {
            std::fs::create_dir_all(dir.join(d)).unwrap();
        }
        let cfg = dir.join("config.toml");
        std::fs::write(
            &cfg,
            format!(
                "mountpoint = \"{d}/mnt\"\ndb = \"{d}/meta.sqlite\"\n\
                 [l1]\npath = \"{d}/l1\"\nmin_free = 0\ntarget_free = 0\n\
                 [l2]\npath = \"{d}/l2\"\n",
                d = dir.display()
            ),
        )
        .unwrap();
        cfg
    }

    #[test]
    fn fsck_does_not_change_the_database() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = fsck_config(dir.path());
        let db = dir.path().join("meta.sqlite");
        drop(SqliteMeta::open(&db, tierfs_core::Policy::Tiered).unwrap());
        let bytes = std::fs::read(&db).unwrap();
        let mtime = std::fs::metadata(&db).unwrap().modified().unwrap();
        std::thread::sleep(Duration::from_millis(20));
        assert!(run_fsck(&cfg).unwrap(), "fresh store is clean");
        assert_eq!(std::fs::read(&db).unwrap(), bytes);
        assert_eq!(std::fs::metadata(&db).unwrap().modified().unwrap(), mtime);
    }

    #[test]
    fn fsck_looks_for_the_version_1_copy_next_to_the_database() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.sqlite");
        drop(SqliteMeta::open(&db, tierfs_core::Policy::Tiered).unwrap());
        let meta = SqliteMeta::open_read_only(&db).unwrap();
        assert!(rollback_state(&db, &meta).is_none());
        // Through a symbolic link, the copy is next to the real file.
        let link = dir.path().join("link.sqlite");
        std::os::unix::fs::symlink(&db, &link).unwrap();
        let copy = tierfs_meta::v1_backup_path(&db);
        std::fs::copy(&db, &copy).unwrap();
        match rollback_state(&link, &meta) {
            Some((p, Err(e))) => {
                assert_eq!(p, copy);
                assert!(e.to_string().contains("schema version 3, not 1"), "{e}");
            }
            other => panic!("expected the copy to be refused, got {other:?}"),
        }
    }

    #[test]
    fn fsck_takes_the_newest_copy_of_an_older_version() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.sqlite");
        drop(SqliteMeta::open(&db, tierfs_core::Policy::Tiered).unwrap());
        let meta = SqliteMeta::open_read_only(&db).unwrap();
        let v1 = tierfs_meta::backup_path(&db, 1);
        let v2 = tierfs_meta::backup_path(&db, 2);
        std::fs::copy(&db, &v1).unwrap();
        std::fs::copy(&db, &v2).unwrap();
        let old = std::time::SystemTime::now() - Duration::from_secs(3600);
        std::fs::File::options()
            .write(true)
            .open(&v1)
            .unwrap()
            .set_modified(old)
            .unwrap();
        match rollback_state(&db, &meta) {
            Some((p, Err(e))) => {
                assert_eq!(p, v2);
                assert!(e.to_string().contains("schema version 3, not 2"), "{e}");
            }
            other => panic!("expected the copy to be refused, got {other:?}"),
        }
    }

    /// Schema version 1 of the database, as the previous binary wrote it.
    const SCHEMA_V1: &str = "
CREATE TABLE blobs (
    id          BLOB PRIMARY KEY NOT NULL CHECK (length(id) = 16),
    size        INTEGER NOT NULL,
    in_l1       INTEGER NOT NULL,
    in_l2       INTEGER NOT NULL,
    dirty       INTEGER NOT NULL,
    last_access INTEGER NOT NULL,
    last_write  INTEGER NOT NULL,
    reserved    INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID;
CREATE TABLE inodes (
    ino    INTEGER PRIMARY KEY AUTOINCREMENT,
    kind   INTEGER NOT NULL,
    perm   INTEGER NOT NULL,
    uid    INTEGER NOT NULL,
    gid    INTEGER NOT NULL,
    size   INTEGER NOT NULL,
    atime  INTEGER NOT NULL,
    mtime  INTEGER NOT NULL,
    ctime  INTEGER NOT NULL,
    policy INTEGER NOT NULL,
    blob   BLOB REFERENCES blobs(id),
    target BLOB
);
CREATE INDEX inodes_blob ON inodes(blob, policy) WHERE blob IS NOT NULL;
CREATE TABLE dentries (
    parent INTEGER NOT NULL REFERENCES inodes(ino),
    name   BLOB NOT NULL,
    ino    INTEGER NOT NULL REFERENCES inodes(ino),
    PRIMARY KEY (parent, name)
) WITHOUT ROWID;
CREATE INDEX dentries_ino ON dentries(ino);
CREATE INDEX blobs_upload ON blobs(last_write) WHERE dirty = 1 AND in_l1 = 1;
CREATE INDEX blobs_evict ON blobs(last_access) WHERE in_l1 = 1 AND in_l2 = 1 AND dirty = 0;
CREATE INDEX blobs_l1 ON blobs(size) WHERE in_l1 = 1;
CREATE INDEX blobs_reserved ON blobs(reserved) WHERE reserved > 0;
PRAGMA user_version = 1;
";

    fn fsck_text(cfg: &Path) -> String {
        let mut out = Vec::new();
        fsck_to(cfg, &mut out).unwrap();
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn fsck_finds_namespace_changes_since_the_migration() {
        use tierfs_core::{BlobId, FileKind};
        let dir = tempfile::tempdir().unwrap();
        let cfg = fsck_config(dir.path());
        let db = dir.path().join("meta.sqlite");
        {
            // A version 1 database: the root and one empty file in L1.
            let c = rusqlite::Connection::open(&db).unwrap();
            c.execute_batch(SCHEMA_V1).unwrap();
            c.execute_batch(
                "INSERT INTO inodes (ino, kind, perm, uid, gid, size, atime, mtime, ctime, policy)
                 VALUES (1, 1, 493, 0, 0, 0, 0, 0, 0, 1);
                 INSERT INTO blobs (id, size, in_l1, in_l2, dirty, last_access, last_write)
                 VALUES (x'000000000000000000000000000000aa', 0, 1, 0, 1, 0, 0);
                 INSERT INTO inodes (ino, kind, perm, uid, gid, size, atime, mtime, ctime,
                                     policy, blob)
                 VALUES (2, 0, 420, 0, 0, 0, 0, 0, 0, 1, x'000000000000000000000000000000aa');
                 INSERT INTO dentries (parent, name, ino) VALUES (1, CAST('a' AS BLOB), 2);",
            )
            .unwrap();
        }
        let l1 = tierfs_store::LocalDirStore::new(dir.path().join("l1")).unwrap();
        l1.create(BlobId(0xaa)).unwrap();
        l1.commit(BlobId(0xaa)).unwrap();
        // The current code migrates it and leaves the copy behind.
        drop(SqliteMeta::open(&db, tierfs_core::Policy::Tiered).unwrap());
        assert!(tierfs_meta::v1_backup_path(&db).exists());
        let text = fsck_text(&cfg);
        assert!(text.contains(".v1.bak: safe now."), "{text}");

        // A directory and a symbolic link, and no blob changed.
        {
            let m = SqliteMeta::open(&db, tierfs_core::Policy::Tiered).unwrap();
            let node = |kind, target: Option<&str>| tierfs_core::NewNode {
                kind,
                perm: 0o755,
                uid: 0,
                gid: 0,
                symlink_target: target.map(PathBuf::from),
            };
            m.create(
                ROOT_INO,
                std::ffi::OsStr::new("d"),
                &node(FileKind::Dir, None),
                tierfs_core::Policy::Tiered,
            )
            .unwrap();
            m.create(
                ROOT_INO,
                std::ffi::OsStr::new("l"),
                &node(FileKind::Symlink, Some("a")),
                tierfs_core::Policy::Tiered,
            )
            .unwrap();
        }
        let text = fsck_text(&cfg);
        assert!(text.contains(".v1.bak: NOT safe."), "{text}");
        assert!(text.contains("0 blobs changed"), "{text}");
        // The root, the directory and the link.
        assert!(text.contains("3 inodes differ"), "{text}");
    }

    #[test]
    fn fsck_fails_on_a_missing_database() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = fsck_config(dir.path());
        assert!(run_fsck(&cfg).is_err());
        assert!(!dir.path().join("meta.sqlite").exists());
    }

    #[test]
    fn second_instance_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.sqlite");
        let first = lock_instance(&db, Duration::ZERO).unwrap();
        assert!(dir.path().join("meta.sqlite.lock").exists());
        match lock_instance(&db, Duration::ZERO) {
            Err(Error::Other(m)) => assert!(m.contains("another tierfs instance"), "{m}"),
            other => panic!("expected a refusal, got {other:?}"),
        }
        // The mount refuses before it touches the stores or the database.
        let cfg = fsck_config(dir.path());
        match run_mount(&cfg) {
            Err(Error::Other(m)) => assert!(m.contains("another tierfs instance"), "{m}"),
            other => panic!("expected a refusal, got {other:?}"),
        }
        assert!(!db.exists());
        // fsck does not take the lock.
        drop(SqliteMeta::open(&db, tierfs_core::Policy::Tiered).unwrap());
        assert!(run_fsck(&cfg).unwrap());
        drop(first);
        drop(lock_instance(&db, Duration::ZERO).unwrap());
    }

    #[test]
    fn fsck_sees_a_running_instance() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.sqlite");
        assert!(!instance_running(&db).unwrap().running);
        assert!(!dir.path().join("meta.sqlite.lock").exists());
        let held = lock_instance(&db, Duration::ZERO).unwrap();
        assert!(instance_running(&db).unwrap().running);
        drop(held);
        assert!(!instance_running(&db).unwrap().running);
        // The probe leaves the lock free.
        drop(lock_instance(&db, Duration::ZERO).unwrap());
    }

    #[test]
    fn fsck_sees_a_daemon_that_started_and_ended_between_its_probes() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.sqlite");
        // No lock file yet, and one that an older version left empty.
        for old in [None, Some(&b""[..])] {
            if let Some(content) = old {
                std::fs::write(lock_path(&db), content).unwrap();
            }
            let before = instance_running(&db);
            drop(lock_instance(&db, Duration::ZERO).unwrap());
            let after = instance_running(&db);
            assert!(!after.as_ref().unwrap().running);
            assert_eq!(mount_state(before, after), (true, None));
        }
        // Every start counts; the probes in between see the same count.
        let a = instance_running(&db).unwrap();
        assert_eq!(a.starts, 1);
        assert_eq!(mount_state(Ok(a), instance_running(&db)), (false, None));
        drop(lock_instance(&db, Duration::ZERO).unwrap());
        assert_eq!(instance_running(&db).unwrap().starts, 2);
        // The file says who started last.
        let text = std::fs::read_to_string(lock_path(&db)).unwrap();
        let pid = std::process::id().to_string();
        assert_eq!(
            text.split_whitespace().nth(1),
            Some(&format!("{pid:0>10}")[..])
        );
    }

    #[test]
    fn the_daemon_waits_for_a_probe_of_fsck() {
        use std::os::fd::AsRawFd;
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.sqlite");
        drop(lock_instance(&db, Duration::ZERO).unwrap());
        // An fsck probe holds the lock shared for a moment.
        let probe = std::fs::File::open(lock_path(&db)).unwrap();
        // SAFETY: flock on a file descriptor we own.
        assert_eq!(
            unsafe { libc::flock(probe.as_raw_fd(), libc::LOCK_SH | libc::LOCK_NB) },
            0
        );
        match lock_instance(&db, Duration::ZERO) {
            Err(Error::Other(m)) => assert!(m.contains("tierfs fsck"), "{m}"),
            other => panic!("expected a refusal, got {other:?}"),
        }
        let release = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(200));
            drop(probe);
        });
        assert!(lock_instance(&db, LOCK_RETRY).is_ok());
        release.join().unwrap();
    }

    #[test]
    fn a_symlinked_database_path_shares_the_lock_of_the_real_one() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real");
        std::fs::create_dir(&real).unwrap();
        let db = real.join("meta.sqlite");
        let link_dir = dir.path().join("link");
        std::os::unix::fs::symlink(&real, &link_dir).unwrap();
        let db_link = dir.path().join("meta-link.sqlite");
        std::os::unix::fs::symlink(&db, &db_link).unwrap();
        // Before the database exists (the first mount creates it), and
        // after.
        for exists in [false, true] {
            if exists {
                std::fs::write(&db, b"").unwrap();
            }
            let want = lock_path(&db);
            assert_eq!(lock_path(&link_dir.join("meta.sqlite")), want, "{exists}");
            assert_eq!(lock_path(&db_link), want, "{exists}");
        }
        let held = lock_instance(&db, Duration::ZERO).unwrap();
        assert!(lock_instance(&db_link, Duration::ZERO).is_err());
        assert!(
            instance_running(&link_dir.join("meta.sqlite"))
                .unwrap()
                .running
        );
        drop(held);
    }

    #[test]
    fn fsck_treats_a_mount_seen_by_either_probe_or_a_failed_probe_as_mounted() {
        let err = || Err(Error::Other("probe failed".into()));
        let p = |running| Ok(Probe { running, starts: 3 });
        assert_eq!(mount_state(p(false), p(false)), (false, None));
        assert_eq!(mount_state(p(true), p(false)), (true, None));
        assert_eq!(mount_state(p(false), p(true)), (true, None));
        let (mounted, note) = mount_state(p(false), err());
        assert!(mounted);
        let note = note.expect("a note");
        assert!(
            note.contains("could not tell") && note.contains("probe failed"),
            "{note}"
        );
    }

    #[test]
    fn example_config_parses() {
        let text = include_str!("../../../examples/tierfs.toml");
        let cfg: Config = text.parse().expect("examples/tierfs.toml");
        assert!(cfg.l2.is_some());
        assert!(cfg.metrics_listen.is_some());
    }

    #[test]
    fn restored_blobs_get_the_rule_of_their_path() {
        use tierfs_core::{FileKind, LayerUpdate, NewNode, Policy};
        let dir = tempfile::tempdir().unwrap();
        let mut text = std::fs::read_to_string(fsck_config(dir.path())).unwrap();
        text.push_str("[[rule]]\npath = \"/bulk\"\npolicy = \"tiered\"\nname = \"bulk\"\n");
        let cfg: Arc<Config> = Arc::new(text.parse().unwrap());
        let m = new_metrics(&cfg);
        let meta = SqliteMeta::open_in_memory(Policy::Tiered).unwrap();
        let node = |kind| NewNode {
            kind,
            perm: 0o644,
            uid: 0,
            gid: 0,
            symlink_target: None,
        };
        let d = meta
            .create(
                ROOT_INO,
                "bulk".as_ref(),
                &node(FileKind::Dir),
                Policy::Tiered,
            )
            .unwrap();
        let f = meta
            .create(d.ino, "a".as_ref(), &node(FileKind::File), Policy::Tiered)
            .unwrap();
        let id = meta.blob_of(f.ino).unwrap();
        meta.record_write(id, 5, std::time::SystemTime::now())
            .unwrap();
        meta.update_layers(
            id,
            LayerUpdate {
                in_l1: Some(true),
                ..Default::default()
            },
        )
        .unwrap();
        let l1 = LocalDirStore::new(dir.path().join("l1")).unwrap();
        let file = l1.create(id).unwrap();
        file.write_at(b"hello", 0).unwrap();
        file.sync().unwrap();
        drop(file);
        l1.commit(id).unwrap();
        restore_l1_metrics(&meta, &l1, &m);
        m.update_resident_gauges();
        let text = m.encode().unwrap();
        assert!(
            text.lines()
                .any(|l| l == "tierfs_l1_resident_bytes{rule=\"bulk\"} 5"),
            "{text}"
        );
    }

    #[test]
    fn parses_commands() {
        assert!(
            matches!(parse_args(&args(&[])), Ok(Command::Mount(p)) if p == Path::new(DEFAULT_CONFIG))
        );
        assert!(
            matches!(parse_args(&args(&["--config", "/x"])), Ok(Command::Mount(p)) if p == Path::new("/x"))
        );
        assert!(
            matches!(parse_args(&args(&["fsck", "--config=/y"])), Ok(Command::Fsck(p)) if p == Path::new("/y"))
        );
        assert!(
            matches!(parse_args(&args(&["-c", "/z", "fsck"])), Ok(Command::Fsck(p)) if p == Path::new("/z"))
        );
        assert!(matches!(parse_args(&args(&["--help"])), Ok(Command::Help)));
        assert!(parse_args(&args(&["--config"])).is_err());
        assert!(parse_args(&args(&["fsck", "fsck"])).is_err());
        assert!(parse_args(&args(&["bogus"])).is_err());
    }
}
