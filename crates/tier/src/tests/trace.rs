//! The engine's records in a trace (module `trace`).

use super::*;
use crate::trace::{Merge, TraceConfig, TraceHeader, CHANNEL};
use tierfs_metrics::Metrics;

fn header() -> TraceHeader {
    TraceHeader {
        l1_total: 1 << 40,
        min_free: 0,
        target_free: 0,
        upload_delay: Duration::ZERO,
        chunk_quiet: Duration::ZERO,
        read_cache_max: 0,
        read_cache_window: Duration::from_secs(3600),
        prefetch_chunks: 0,
        whole_fetch: false,
        default_policy: Policy::Tiered,
        rules: Vec::new(),
    }
}

/// An engine whose reads of evicted blobs stay on L2, with metrics if
/// `metrics`, tracing into `dir`.
fn traced_env(dir: &std::path::Path, metrics: bool) -> Env {
    let meta = Arc::new(FakeMeta::default());
    let l1 = MemStore::new(1 << 40);
    let l2 = MemStore::new(1 << 40);
    let m = metrics.then(|| Arc::new(Metrics::new()));
    let cfg = TierConfig {
        admit_bytes: u64::MAX,
        admit_window: Duration::ZERO,
        ..cfg()
    };
    let tier = Tier::with_metrics(
        meta.clone() as Arc<dyn MetaStore>,
        l1.clone() as Arc<dyn BlobStore>,
        Some(l2.clone() as Arc<dyn BlobStore>),
        cfg,
        m.clone(),
    );
    // Long merge limits: the records do not depend on how fast the test
    // runs.
    let trace = Trace::start_with(
        TraceConfig {
            path: dir.join("trace.tsv"),
            max_size: 1 << 30,
        },
        header(),
        m,
        CHANNEL,
        Merge::LONG,
    )
    .expect("start the trace");
    assert!(tier.set_trace(trace).is_ok());
    Env { tier, meta, l1, l2 }
}

/// The records of the trace, with their time replaced by `t`.
fn records(dir: &std::path::Path) -> Vec<String> {
    std::fs::read_to_string(dir.join("trace.tsv"))
        .expect("read the trace")
        .lines()
        .filter(|l| !l.starts_with('#'))
        .map(|l| {
            let mut f: Vec<&str> = l.split('\t').collect();
            f[1] = "t";
            f.join("\t")
        })
        .collect()
}

/// Runs opens, reads from L2 and from L1, a write, truncations, closes
/// and a delete, and returns the records.
fn run(metrics: bool) -> Vec<String> {
    let dir = tempfile::tempdir().unwrap();
    let e = traced_env(dir.path(), metrics);
    e.l2.put(A, b"0123456789");
    e.meta.add_blob(A, 10, false, true, false, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    e.l1.put(B, b"abcdefghij");
    e.l2.put(B, b"abcdefghij");
    e.meta.add_blob(B, 10, true, true, false, 0);
    e.meta.add_inode(3, B, Policy::Tiered);

    let h = e.tier.open_ino(2, false).expect("open");
    assert_eq!(read_all(&h, 64), b"0123456789");
    // At the end of the file: no record.
    assert_eq!(read_all(&h, 0), b"");
    let w = e.tier.open_ino(3, true).expect("open");
    let mut buf = [0u8; 4];
    assert_eq!(w.read_at(&mut buf, 0).expect("read"), 4);
    w.write_at(b"XY", 4).expect("write");
    w.set_len(3).expect("truncate");
    // A truncation to the current length changes nothing: no record.
    w.set_len(3).expect("truncate");
    drop(h);
    drop(w);
    e.tier.delete_blobs(&[A]);
    e.tier.shutdown();
    records(dir.path())
}

#[test]
fn the_engine_records_what_it_serves() {
    let (a, b) = (A.to_string(), B.to_string());
    assert_eq!(
        run(false),
        [
            format!("O\tt\t1\t{a}\t2\t0"),
            format!("O\tt\t2\t{b}\t3\t1"),
            format!("R\tt\t2\t{b}\t0\t4\t1\t-"),
            format!("W\tt\t2\t{b}\t4\t2\t-"),
            format!("T\tt\t2\t{b}\t3"),
            format!("R\tt\t1\t{a}\t0\t10\t2\t-"),
            "C\tt\t1".to_string(),
            "C\tt\t2".to_string(),
            format!("D\tt\t{a}"),
        ]
    );
}

/// With metrics, reads and writes carry the rule label: the rule the read
/// path looked up for a read from L2, the one the metrics track for a
/// written blob. (The read of B from L1 is left out: the writer thread
/// resolves its rule when it gets the event, which may be before or after
/// the write starts the tracking of B.)
#[test]
fn records_carry_the_rule_with_metrics() {
    let r = run(true);
    let rule = |prefix: &str| -> Vec<String> {
        r.iter()
            .filter(|l| l.starts_with(prefix))
            .map(|l| l.rsplit('\t').next().unwrap().to_string())
            .collect()
    };
    assert_eq!(rule("W\t"), ["default"]);
    assert_eq!(rule(&format!("R\tt\t1\t{A}")), ["default"], "{r:?}");
}

/// Without a trace the engine has none set and gives handles no trace
/// number (0), so the hot path sends nothing, through an open, a read, a
/// write, a truncation, a close, a delete and the shutdown. There is no
/// writer thread or file to look for: both exist only inside a `Trace`,
/// which only `set_trace` hands to the engine.
#[test]
fn without_a_trace_nothing_is_traced() {
    let e = env();
    e.l1.put(A, b"hello");
    e.meta.add_blob(A, 5, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Tiered);
    let h = e.tier.open_ino(2, true).expect("open");
    assert!(e.tier.trace.get().is_none());
    assert_eq!(h.trace_id, 0);
    assert_eq!(read_all(&h, 8), b"hello");
    h.write_at(b"J", 0).expect("write");
    h.set_len(3).expect("truncate");
    drop(h);
    e.tier.delete_blobs(&[A]);
    e.tier.shutdown();
    assert!(e.tier.trace.get().is_none());
}

/// A write to a shared blob copies it on write: its record carries the new
/// blob, the open the old one.
#[test]
fn a_write_after_copy_on_write_carries_the_new_blob() {
    let dir = tempfile::tempdir().unwrap();
    let e = traced_env(dir.path(), false);
    e.l1.put(A, b"shared data");
    e.meta.add_blob(A, 11, true, false, true, 0);
    e.meta.add_inode(2, A, Policy::Pinned);
    e.meta.add_inode(3, A, Policy::Tiered);
    let w = e.tier.open_ino(2, true).expect("open");
    w.write_at(b"S", 0).expect("write");
    let new = e.meta.blob_of(2).expect("blob_of");
    assert_ne!(new, A);
    drop(w);
    e.tier.shutdown();
    assert_eq!(
        records(dir.path()),
        [
            format!("O\tt\t1\t{A}\t2\t1"),
            format!("W\tt\t1\t{new}\t0\t1\t-"),
            "C\tt\t1".to_string(),
        ]
    );
}

/// The delete of a blob with an open handle runs at the close: its record
/// comes after the handle's.
#[test]
fn the_delete_of_an_open_blob_follows_its_close() {
    let dir = tempfile::tempdir().unwrap();
    let e = traced_env(dir.path(), false);
    e.l1.put(A, b"bye");
    e.l2.put(A, b"bye");
    e.meta.add_blob(A, 3, true, true, false, 0);
    let h = e.tier.open(A, false).expect("open");
    e.tier.delete_blobs(&[A]);
    assert_eq!(read_all(&h, 8), b"bye");
    drop(h);
    e.tier.shutdown();
    assert_eq!(
        records(dir.path()),
        [
            format!("O\tt\t1\t{A}\t-\t0"),
            format!("R\tt\t1\t{A}\t0\t3\t1\t-"),
            "C\tt\t1".to_string(),
            format!("D\tt\t{A}"),
        ]
    );
}
