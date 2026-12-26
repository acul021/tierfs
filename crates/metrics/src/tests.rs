use super::*;

const MIB: u64 = 1 << 20;
const HOUR: Duration = Duration::from_secs(3600);

fn text(m: &Metrics) -> String {
    m.encode().expect("encode")
}

/// Asserts that the exposition has a line `series value`.
fn assert_series(text: &str, series: &str, value: &str) {
    let line = format!("{series} {value}");
    assert!(
        text.lines().any(|l| l == line),
        "missing line {line:?} in:\n{text}"
    );
}

#[test]
fn fresh_exposition_has_all_series() {
    let t = text(&Metrics::new());
    for name in [
        "tierfs_read_bytes_total{source=\"l1\",rule=\"default\"}",
        "tierfs_read_bytes_total{source=\"l2\",rule=\"default\"}",
        "tierfs_read_ops_total{source=\"l1\",rule=\"default\"}",
        "tierfs_read_ops_total{source=\"l2\",rule=\"default\"}",
        "tierfs_write_bytes_total{policy=\"pinned\"}",
        "tierfs_write_bytes_total{policy=\"tiered\"}",
        "tierfs_fetch_bytes_total{rule=\"default\"}",
        "tierfs_fetch_blobs_total{rule=\"default\"}",
        "tierfs_fetch_seconds_count{rule=\"default\"}",
        "tierfs_upload_bytes_total{rule=\"default\"}",
        "tierfs_upload_blobs_total{rule=\"default\"}",
        "tierfs_upload_seconds_count{rule=\"default\"}",
        "tierfs_upload_failures_total{rule=\"default\"}",
        "tierfs_upload_raced_total{rule=\"default\"}",
        "tierfs_evict_bytes_total{rule=\"default\"}",
        "tierfs_evict_blobs_total{rule=\"default\"}",
        "tierfs_refetch_blobs_total{rule=\"default\"}",
        "tierfs_refetch_bytes_total{rule=\"default\"}",
        "tierfs_evict_untracked_blobs_total",
        "tierfs_evict_untracked_bytes_total",
        "tierfs_refetch_dropped_total",
        "tierfs_l1_used_bytes",
        "tierfs_l1_free_bytes",
        "tierfs_l1_available_bytes",
        "tierfs_l1_blobs",
        "tierfs_l1_resident_bytes{rule=\"default\"}",
        "tierfs_l1_resident_blobs{rule=\"default\"}",
        "tierfs_evict_idle_seconds_count{rule=\"default\"}",
        "tierfs_evict_residency_seconds_count{rule=\"default\"}",
        "tierfs_refetch_interval_seconds_count{rule=\"default\"}",
        "tierfs_dirty_blobs",
        "tierfs_dirty_bytes",
        "tierfs_open_handles",
        "tierfs_evict_open_blobs_total{rule=\"default\"}",
        "tierfs_chunks_dirty{rule=\"default\"}",
        "tierfs_chunks_uploaded_early_total{rule=\"default\"}",
        "tierfs_chunks_punched_total{rule=\"default\"}",
        "tierfs_chunks_reuploaded_total{rule=\"default\"}",
        "tierfs_chunks_refilled_total{cause=\"write\",rule=\"default\"}",
        "tierfs_chunks_refilled_total{cause=\"fill\",rule=\"default\"}",
        "tierfs_slots_uploaded_total{rule=\"default\"}",
        "tierfs_slots_reuploaded_total{rule=\"default\"}",
        "tierfs_slot_hole_errors_total{rule=\"default\"}",
        "tierfs_unsynced_bytes",
        "tierfs_sync_points_total{reason=\"complete\"}",
        "tierfs_sync_points_total{reason=\"bound\"}",
        "tierfs_sync_points_total{reason=\"fsync\"}",
        "tierfs_sync_points_total{reason=\"evict\"}",
        "tierfs_sync_points_total{reason=\"shutdown\"}",
        "tierfs_sync_point_seconds_count{reason=\"complete\"}",
        "tierfs_write_wait_seconds_count{rule=\"default\"}",
        "tierfs_write_wait_timeouts_total{rule=\"default\"}",
        "tierfs_read_cache_hit_bytes_total{rule=\"default\"}",
        "tierfs_read_cache_miss_bytes_total{rule=\"default\"}",
        "tierfs_read_cache_admitted_chunks_total{rule=\"default\"}",
        "tierfs_read_cache_evicted_chunks_total{rule=\"default\"}",
        "tierfs_prefetch_bytes_total{rule=\"default\"}",
        "tierfs_prefetch_hit_bytes_total{rule=\"default\"}",
        "tierfs_read_cache_bytes",
        "tierfs_read_cache_budget_bytes",
    ] {
        assert_series(&t, name, "0");
    }
    for s in CacheSkip::ALL {
        let series = format!(
            "tierfs_read_cache_skipped_fills_total{{reason=\"{}\",rule=\"default\"}}",
            s.as_str()
        );
        assert_series(&t, &series, "0");
    }
    for a in Admission::ALL {
        let series = format!(
            "tierfs_fetch_admissions_total{{reason=\"{}\",rule=\"default\"}}",
            a.as_str()
        );
        assert_series(&t, &series, "0");
    }
    for origin in Origin::ALL {
        let origin = origin.as_str();
        for size in SIZE_CLASSES {
            assert_series(
                &t,
                &format!(
                    "tierfs_evict_coverage_ratio_count{{origin=\"{origin}\",size=\"{size}\",rule=\"default\"}}"
                ),
                "0",
            );
        }
        for kind in ["read", "unread"] {
            for size in SIZE_CLASSES {
                assert_series(
                    &t,
                    &format!(
                        "tierfs_evict_coverage_bytes_total{{kind=\"{kind}\",origin=\"{origin}\",size=\"{size}\",rule=\"default\"}}"
                    ),
                    "0",
                );
            }
        }
    }
    for op in FuseOp::ALL {
        assert_series(
            &t,
            &format!("tierfs_fuse_ops_total{{op=\"{}\"}}", op.as_str()),
            "0",
        );
    }
    assert!(t.ends_with("# EOF\n"), "{t}");
}

#[test]
fn exposition_after_calls() {
    let m = Metrics::new();
    m.read(Layer::L1, 100);
    m.read(Layer::L1, 50);
    m.read(Layer::L2, 7);
    m.write(Policy::Pinned, 4096);
    m.write(Policy::Tiered, 10);
    m.l1_resident(BlobId(2), 1000, || RuleLabel::DEFAULT);
    m.upload(BlobId(2), 1000, Duration::from_millis(300), false);
    m.upload(BlobId(2), 500, Duration::from_secs(2), true);
    m.upload_failed(BlobId(2));
    m.fetch(BlobId(1), 2000, Duration::from_millis(150), || {
        RuleLabel::DEFAULT
    });
    m.evict(BlobId(9), 300, None);
    m.set_l1_used_bytes(11);
    m.set_l1_free_bytes(12);
    m.set_l1_available_bytes(4242);
    m.set_l1_blobs(13);
    m.set_dirty_blobs(14);
    m.set_dirty_bytes(15);
    m.set_open_handles(16);
    m.fuse_op(FuseOp::Read);
    m.fuse_op(FuseOp::Read);
    m.fuse_result(FuseOp::Lookup, &Err::<(), _>(Error::NotFound));
    m.fuse_result(FuseOp::CopyFileRange, &Ok(()));

    let t = text(&m);
    let u = "rule=\"untracked\"";
    assert_series(
        &t,
        &format!("tierfs_read_bytes_total{{source=\"l1\",{u}}}"),
        "150",
    );
    assert_series(
        &t,
        &format!("tierfs_read_ops_total{{source=\"l1\",{u}}}"),
        "2",
    );
    assert_series(
        &t,
        &format!("tierfs_read_bytes_total{{source=\"l2\",{u}}}"),
        "7",
    );
    assert_series(
        &t,
        &format!("tierfs_read_ops_total{{source=\"l2\",{u}}}"),
        "1",
    );
    assert_series(&t, "tierfs_write_bytes_total{policy=\"pinned\"}", "4096");
    assert_series(&t, "tierfs_write_bytes_total{policy=\"tiered\"}", "10");
    assert_series(&t, "tierfs_upload_bytes_total{rule=\"default\"}", "1500");
    assert_series(&t, "tierfs_upload_blobs_total{rule=\"default\"}", "2");
    assert_series(&t, "tierfs_upload_raced_total{rule=\"default\"}", "1");
    assert_series(&t, "tierfs_upload_failures_total{rule=\"default\"}", "1");
    assert_series(&t, "tierfs_upload_seconds_count{rule=\"default\"}", "2");
    assert_series(
        &t,
        "tierfs_upload_seconds_bucket{le=\"0.4\",rule=\"default\"}",
        "1",
    );
    assert_series(
        &t,
        "tierfs_upload_seconds_bucket{le=\"3.2\",rule=\"default\"}",
        "2",
    );
    assert_series(&t, "tierfs_fetch_bytes_total{rule=\"default\"}", "2000");
    assert_series(&t, "tierfs_fetch_blobs_total{rule=\"default\"}", "1");
    assert_series(&t, "tierfs_fetch_seconds_count{rule=\"default\"}", "1");
    assert_series(&t, "tierfs_evict_bytes_total{rule=\"untracked\"}", "300");
    assert_series(&t, "tierfs_evict_blobs_total{rule=\"untracked\"}", "1");
    // Blob 9 was never tracked.
    assert_series(&t, "tierfs_evict_untracked_blobs_total", "1");
    assert_series(&t, "tierfs_evict_untracked_bytes_total", "300");
    assert_series(&t, "tierfs_l1_used_bytes", "11");
    assert_series(&t, "tierfs_l1_free_bytes", "12");
    assert_series(&t, "tierfs_l1_available_bytes", "4242");
    assert_series(&t, "tierfs_l1_blobs", "13");
    assert_series(&t, "tierfs_dirty_blobs", "14");
    assert_series(&t, "tierfs_dirty_bytes", "15");
    assert_series(&t, "tierfs_open_handles", "16");
    assert_series(&t, "tierfs_fuse_ops_total{op=\"read\"}", "2");
    assert_series(&t, "tierfs_fuse_ops_total{op=\"lookup\"}", "1");
    assert_series(&t, "tierfs_fuse_ops_total{op=\"copy_file_range\"}", "1");
    assert_series(
        &t,
        "tierfs_fuse_errors_total{op=\"lookup\",errno=\"ENOENT\"}",
        "1",
    );
}

#[test]
fn errno_labels() {
    let m = Metrics::new();
    m.fuse_error(FuseOp::Write, libc::ENOSPC);
    m.fuse_error(FuseOp::Write, 100);
    m.fuse_error(FuseOp::Write, 4242);
    m.fuse_error(FuseOp::Write, -5);
    let t = text(&m);
    assert_series(
        &t,
        "tierfs_fuse_errors_total{op=\"write\",errno=\"ENOSPC\"}",
        "1",
    );
    assert_series(
        &t,
        "tierfs_fuse_errors_total{op=\"write\",errno=\"100\"}",
        "1",
    );
    assert_series(
        &t,
        "tierfs_fuse_errors_total{op=\"write\",errno=\"other\"}",
        "2",
    );
}

#[test]
fn eviction_observes_coverage_by_origin_and_size() {
    let m = Metrics::new();
    let a = BlobId(1);
    let b = BlobId(2);
    let c = BlobId(3);
    // a: written, 40 MiB, one read straddling the first granule boundary
    // => 8 MiB of 40 MiB read.
    m.l1_resident(a, 40 * MIB, || RuleLabel::DEFAULT);
    m.read_at(a, Layer::L1, 4 * MIB - 10, 20);
    // b: fetched without fetch_started, then fully read.
    m.fetch(b, 3 * MIB, Duration::from_secs(1), || RuleLabel::DEFAULT);
    m.read_at(b, Layer::L1, 0, 3 * MIB);
    // c: restored at startup, 2 GiB, never read.
    m.l1_restored(c, 2048 * MIB, RuleLabel::DEFAULT);
    m.evict(a, 40 * MIB, None);
    m.evict(b, 3 * MIB, None);
    m.evict(c, 2048 * MIB, None);
    assert!(m.coverage().is_empty());

    let t = text(&m);
    let w = "origin=\"written\",size=\"le1g\",rule=\"default\"";
    assert_series(
        &t,
        &format!("tierfs_evict_coverage_ratio_count{{{w}}}"),
        "1",
    );
    assert_series(
        &t,
        &format!("tierfs_evict_coverage_ratio_sum{{{w}}}"),
        "0.2",
    );
    assert_series(
        &t,
        &format!("tierfs_evict_coverage_ratio_bucket{{le=\"0.1\",{w}}}"),
        "0",
    );
    assert_series(
        &t,
        &format!("tierfs_evict_coverage_ratio_bucket{{le=\"0.25\",{w}}}"),
        "1",
    );
    let f = "origin=\"fetched\",size=\"le4m\",rule=\"default\"";
    assert_series(
        &t,
        &format!("tierfs_evict_coverage_ratio_sum{{{f}}}"),
        "1.0",
    );
    assert_series(
        &t,
        &format!("tierfs_evict_coverage_ratio_bucket{{le=\"0.75\",{f}}}"),
        "0",
    );
    assert_series(
        &t,
        &format!("tierfs_evict_coverage_ratio_bucket{{le=\"1.0\",{f}}}"),
        "1",
    );
    let r = "origin=\"restored\",size=\"gt1g\",rule=\"default\"";
    assert_series(
        &t,
        &format!("tierfs_evict_coverage_ratio_bucket{{le=\"0.01\",{r}}}"),
        "1",
    );

    let bytes = |kind: &str, origin: &str| {
        let size = match origin {
            "written" => "le1g",
            "fetched" => "le4m",
            _ => "gt1g",
        };
        format!("tierfs_evict_coverage_bytes_total{{kind=\"{kind}\",origin=\"{origin}\",size=\"{size}\",rule=\"default\"}}")
    };
    assert_series(&t, &bytes("read", "written"), &(8 * MIB).to_string());
    assert_series(&t, &bytes("unread", "written"), &(32 * MIB).to_string());
    assert_series(&t, &bytes("read", "fetched"), &(3 * MIB).to_string());
    assert_series(&t, &bytes("unread", "fetched"), "0");
    assert_series(&t, &bytes("read", "restored"), "0");
    assert_series(&t, &bytes("unread", "restored"), &(2048 * MIB).to_string());
    assert_series(&t, "tierfs_evict_untracked_blobs_total", "0");
}

#[test]
fn l2_reads_during_fetch_count_toward_coverage() {
    let m = Metrics::new();
    let id = BlobId(4);
    m.fetch_started(id, 40 * MIB, || RuleLabel::DEFAULT);
    // Served from L2 while the fetch runs.
    m.read_at(id, Layer::L2, 20 * MIB, MIB);
    m.fetch(id, 40 * MIB, Duration::from_secs(3), || RuleLabel::DEFAULT);
    m.read_at(id, Layer::L1, 0, 1);
    m.evict(id, 40 * MIB, None);
    let t = text(&m);
    assert_series(
        &t,
        "tierfs_evict_coverage_bytes_total{kind=\"read\",origin=\"fetched\",size=\"le1g\",rule=\"default\"}",
        &(8 * MIB).to_string(),
    );
    assert_series(
        &t,
        "tierfs_read_bytes_total{source=\"l2\",rule=\"default\"}",
        &MIB.to_string(),
    );
}

#[test]
fn fetch_started_replaces_written_entry() {
    let m = Metrics::new();
    let id = BlobId(4);
    // A stale entry with origin "written" and a read granule.
    m.l1_resident(id, 8 * MIB, || RuleLabel::DEFAULT);
    m.read_at(id, Layer::L1, 0, 1);
    m.fetch_started(id, 8 * MIB, || RuleLabel::DEFAULT);
    m.fetch(id, 8 * MIB, Duration::ZERO, || RuleLabel::DEFAULT);
    m.evict(id, 8 * MIB, None);
    let t = text(&m);
    assert_series(
        &t,
        "tierfs_evict_coverage_bytes_total{kind=\"unread\",origin=\"fetched\",size=\"le1g\",rule=\"default\"}",
        &(8 * MIB).to_string(),
    );
    assert_series(
        &t,
        "tierfs_evict_coverage_bytes_total{kind=\"read\",origin=\"written\",size=\"le1g\",rule=\"default\"}",
        "0",
    );
}

#[test]
fn repeated_fetch_started_keeps_coverage() {
    let m = Metrics::new();
    let id = BlobId(4);
    m.fetch_started(id, 40 * MIB, || RuleLabel::DEFAULT);
    m.read_at(id, Layer::L2, 0, MIB);
    // Another L2 read while the fetch is still pending.
    m.fetch_started(id, 40 * MIB, || RuleLabel::DEFAULT);
    m.read_at(id, Layer::L2, 20 * MIB, MIB);
    m.fetch(id, 40 * MIB, Duration::ZERO, || RuleLabel::DEFAULT);
    m.evict(id, 40 * MIB, None);
    assert_series(
        &text(&m),
        "tierfs_evict_coverage_bytes_total{kind=\"read\",origin=\"fetched\",size=\"le1g\",rule=\"default\"}",
        &(8 * MIB).to_string(),
    );
}

#[test]
fn fetch_without_started_replaces_other_origin() {
    let m = Metrics::new();
    let id = BlobId(4);
    m.l1_restored(id, 8 * MIB, RuleLabel::DEFAULT);
    m.read_at(id, Layer::L1, 0, 1);
    m.fetch(id, 8 * MIB, Duration::ZERO, || RuleLabel::DEFAULT);
    m.evict(id, 8 * MIB, None);
    let t = text(&m);
    assert_series(
        &t,
        "tierfs_evict_coverage_bytes_total{kind=\"unread\",origin=\"fetched\",size=\"le1g\",rule=\"default\"}",
        &(8 * MIB).to_string(),
    );
    assert_series(
        &t,
        "tierfs_evict_coverage_bytes_total{kind=\"read\",origin=\"restored\",size=\"le1g\",rule=\"default\"}",
        "0",
    );
}

#[test]
fn failed_fetch_drops_entry() {
    let m = Metrics::new();
    let id = BlobId(4);
    m.fetch_started(id, 40 * MIB, || RuleLabel::DEFAULT);
    m.read_at(id, Layer::L2, 0, MIB);
    m.fetch_failed(id);
    assert!(m.coverage().is_empty());
    m.evict(id, 40 * MIB, None);
    assert_series(&text(&m), "tierfs_evict_untracked_blobs_total", "1");
}

#[test]
fn write_after_fetch_keeps_fetched_origin() {
    let m = Metrics::new();
    let id = BlobId(4);
    m.fetch(id, MIB, Duration::ZERO, || RuleLabel::DEFAULT);
    m.l1_resident(id, 2 * MIB, || RuleLabel::DEFAULT);
    m.evict(id, 2 * MIB, None);
    assert_series(
        &text(&m),
        "tierfs_evict_coverage_bytes_total{kind=\"unread\",origin=\"fetched\",size=\"le4m\",rule=\"default\"}",
        &(2 * MIB).to_string(),
    );
}

#[test]
fn refetch_within_window() {
    let m = Metrics::new();
    let id = BlobId(5);
    let t0 = Instant::now();
    m.evict_at(id, 100, None, t0);
    m.fetch_at(id, 100, Duration::ZERO, t0 + 23 * HOUR, || {
        RuleLabel::DEFAULT
    });
    let t = text(&m);
    assert_series(&t, "tierfs_refetch_blobs_total{rule=\"default\"}", "1");
    assert_series(&t, "tierfs_refetch_bytes_total{rule=\"default\"}", "100");

    // The eviction is consumed: a second fetch is not a refetch.
    m.fetch_at(id, 100, Duration::ZERO, t0 + 23 * HOUR, || {
        RuleLabel::DEFAULT
    });
    assert_series(
        &text(&m),
        "tierfs_refetch_blobs_total{rule=\"default\"}",
        "1",
    );
}

#[test]
fn fetch_after_window_is_not_refetch() {
    let m = Metrics::new();
    let id = BlobId(5);
    let t0 = Instant::now();
    m.evict_at(id, 100, None, t0);
    m.evict_at(BlobId(6), 100, None, t0 + 24 * HOUR);
    m.fetch_at(id, 100, Duration::ZERO, t0 + 25 * HOUR, || {
        RuleLabel::DEFAULT
    });
    // Blob 6 is still within its window.
    m.fetch_at(BlobId(6), 100, Duration::ZERO, t0 + 25 * HOUR, || {
        RuleLabel::DEFAULT
    });
    let t = text(&m);
    assert_series(&t, "tierfs_refetch_blobs_total{rule=\"default\"}", "1");
    assert_series(&t, "tierfs_fetch_blobs_total{rule=\"default\"}", "2");
}

#[test]
fn custom_window_and_forget() {
    let m = Metrics::with_config(MetricsConfig {
        refetch_window: Duration::from_secs(60),
        refetch_capacity: 10,
    });
    let t0 = Instant::now();
    m.evict_at(BlobId(1), 1, None, t0);
    m.evict_at(BlobId(2), 1, None, t0);
    m.forget(BlobId(2));
    m.fetch_at(
        BlobId(1),
        1,
        Duration::ZERO,
        t0 + Duration::from_secs(61),
        || RuleLabel::DEFAULT,
    );
    m.fetch_at(
        BlobId(2),
        1,
        Duration::ZERO,
        t0 + Duration::from_secs(1),
        || RuleLabel::DEFAULT,
    );
    assert_series(
        &text(&m),
        "tierfs_refetch_blobs_total{rule=\"default\"}",
        "0",
    );
}

#[test]
fn recent_evictions_are_bounded() {
    let mut r = RecentEvictions::new(HOUR, 3);
    let t0 = Instant::now();
    let mut dropped = 0;
    for i in 0..10 {
        dropped += r.evicted(BlobId(i), t0);
    }
    assert_eq!(dropped, 7);
    // Evicting the same blob again leaves only one live entry for it.
    r.evicted(BlobId(9), t0);
    assert!(r.order.len() <= 3);
    assert!(r.by_id.len() <= 3);
    assert!(r.fetched(BlobId(0), t0).is_none());
    assert!(r.fetched(BlobId(9), t0).is_some());
    assert!(r.fetched(BlobId(8), t0).is_some());
}

#[test]
fn stale_entry_at_same_instant_does_not_remove_live_one() {
    let mut r = RecentEvictions::new(HOUR, 2);
    let t0 = Instant::now();
    r.evicted(BlobId(1), t0);
    r.evicted(BlobId(1), t0);
    // Pushes out the stale first entry of blob 1, which drops nothing live.
    assert_eq!(r.evicted(BlobId(2), t0), 0);
    assert!(r.fetched(BlobId(1), t0).is_some());
    assert!(r.fetched(BlobId(2), t0).is_some());
}

#[test]
fn refetch_dropped_is_counted() {
    let m = Metrics::with_config(MetricsConfig {
        refetch_window: HOUR,
        refetch_capacity: 2,
    });
    let t0 = Instant::now();
    for i in 0..5 {
        m.evict_at(BlobId(i), 1, None, t0);
    }
    assert_series(&text(&m), "tierfs_refetch_dropped_total", "3");
}

#[test]
fn concurrent_reads_and_evictions() {
    let m = std::sync::Arc::new(Metrics::new());
    let mut threads = Vec::new();
    for t in 0..4u64 {
        let m = m.clone();
        threads.push(std::thread::spawn(move || {
            for i in 0..2000u64 {
                m.read_at(
                    BlobId(u128::from(i % 8)),
                    Layer::L1,
                    (i * t) % (64 * MIB),
                    4096,
                );
            }
        }));
    }
    {
        let m = m.clone();
        threads.push(std::thread::spawn(move || {
            for i in 0..2000u64 {
                let id = BlobId(u128::from(i % 8));
                m.l1_resident(id, 64 * MIB, || RuleLabel::DEFAULT);
                m.evict(id, 64 * MIB, None);
            }
        }));
    }
    for t in threads {
        t.join().expect("thread");
    }
    let t = text(&m);
    // A read counts as "default" while the blob is tracked and as
    // "untracked" between its eviction and the next l1_resident.
    let ops = |rule: &str| -> u64 {
        let prefix = format!("tierfs_read_ops_total{{source=\"l1\",rule=\"{rule}\"}} ");
        t.lines()
            .find_map(|l| l.strip_prefix(&prefix))
            .and_then(|v| v.parse().ok())
            .unwrap_or(0)
    };
    assert_eq!(ops("default") + ops("untracked"), 8000);
    assert_series(&t, "tierfs_evict_blobs_total{rule=\"default\"}", "2000");
}

#[test]
fn recent_evictions_expire() {
    let mut r = RecentEvictions::new(HOUR, 100);
    let t0 = Instant::now();
    for i in 0..10 {
        r.evicted(BlobId(i), t0);
    }
    r.evicted(BlobId(100), t0 + 2 * HOUR);
    assert_eq!(r.by_id.len(), 1);
    assert_eq!(r.order.len(), 1);
}

#[test]
fn metrics_is_send_and_sync() {
    fn check<T: Send + Sync>() {}
    check::<Metrics>();
}

struct PrefixMatcher(Vec<&'static str>);

impl RuleMatcher for PrefixMatcher {
    fn rule_index(&self, path: &Path) -> Option<usize> {
        self.0.iter().position(|p| path.starts_with(p))
    }
}

fn ruled() -> Metrics {
    Metrics::with_rules(
        MetricsConfig::default(),
        vec!["bulk".into(), "/scratch".into()],
        std::sync::Arc::new(PrefixMatcher(vec!["/bulk", "/scratch"])),
    )
}

#[test]
fn rule_label_comes_from_the_first_path() {
    let m = ruled();
    let p = |s: &str| std::path::PathBuf::from(s);
    let bulk = m.rule_for_paths(&[p("/bulk/a"), p("/scratch/b")]);
    assert_eq!(m.rule_name(bulk), "bulk");
    assert_eq!(
        m.rule_name(m.rule_for_paths(&[p("/scratch/b")])),
        "/scratch"
    );
    assert_eq!(m.rule_for_paths(&[p("/other")]), RuleLabel::DEFAULT);
    assert_eq!(m.rule_for_paths(&[]), RuleLabel::DEFAULT);
    // Without rules everything is "default".
    assert_eq!(
        Metrics::new().rule_for_paths(&[p("/bulk/a")]),
        RuleLabel::DEFAULT
    );
    // Every configured rule has its series at 0 from the start.
    let t = text(&m);
    for rule in ["default", "bulk", "/scratch"] {
        assert_series(
            &t,
            &format!("tierfs_fetch_blobs_total{{rule=\"{rule}\"}}"),
            "0",
        );
        assert_series(
            &t,
            &format!("tierfs_evict_coverage_ratio_count{{origin=\"fetched\",size=\"gt1g\",rule=\"{rule}\"}}"),
            "0",
        );
    }
}

#[test]
fn events_carry_the_rule_of_the_entry() {
    let m = ruled();
    let bulk = m.rule_for_paths(&[std::path::PathBuf::from("/bulk/x")]);
    let a = BlobId(1);
    let b = BlobId(2);
    m.fetch_started(a, 8 * MIB, || bulk);
    // The rule is resolved only once.
    m.fetch_started(a, 8 * MIB, || panic!("resolved twice"));
    m.read_at(a, Layer::L2, 0, 10);
    m.fetch(a, 8 * MIB, Duration::from_secs(1), || {
        panic!("resolved twice")
    });
    m.read_at(a, Layer::L1, 5 * MIB, 10);
    m.l1_resident(b, 100, || RuleLabel::DEFAULT);
    m.upload(b, 100, Duration::from_secs(1), false);
    m.update_resident_gauges();
    let t = text(&m);
    assert_series(
        &t,
        "tierfs_read_bytes_total{source=\"l2\",rule=\"bulk\"}",
        "10",
    );
    assert_series(
        &t,
        "tierfs_read_bytes_total{source=\"l1\",rule=\"bulk\"}",
        "10",
    );
    assert_series(
        &t,
        "tierfs_fetch_bytes_total{rule=\"bulk\"}",
        &(8 * MIB).to_string(),
    );
    assert_series(&t, "tierfs_upload_blobs_total{rule=\"default\"}", "1");
    assert_series(&t, "tierfs_l1_resident_blobs{rule=\"bulk\"}", "1");
    assert_series(
        &t,
        "tierfs_l1_resident_bytes{rule=\"bulk\"}",
        &(8 * MIB).to_string(),
    );
    assert_series(&t, "tierfs_l1_resident_bytes{rule=\"default\"}", "100");

    m.evict(a, 8 * MIB, Some(Duration::from_secs(30)));
    m.update_resident_gauges();
    let t = text(&m);
    assert_series(&t, "tierfs_evict_blobs_total{rule=\"bulk\"}", "1");
    assert_series(&t, "tierfs_evict_idle_seconds_count{rule=\"bulk\"}", "1");
    assert_series(
        &t,
        "tierfs_evict_idle_seconds_bucket{le=\"64.0\",rule=\"bulk\"}",
        "1",
    );
    assert_series(
        &t,
        "tierfs_evict_idle_seconds_bucket{le=\"16.0\",rule=\"bulk\"}",
        "0",
    );
    assert_series(
        &t,
        "tierfs_evict_residency_seconds_count{rule=\"bulk\"}",
        "1",
    );
    assert_series(
        &t,
        "tierfs_evict_coverage_bytes_total{kind=\"read\",origin=\"fetched\",size=\"le1g\",rule=\"bulk\"}",
        &(8 * MIB).to_string(),
    );
    assert_series(&t, "tierfs_l1_resident_blobs{rule=\"bulk\"}", "0");
}

#[test]
fn refetch_interval_and_residency_are_observed() {
    let m = Metrics::new();
    let id = BlobId(5);
    let t0 = Instant::now();
    m.fetch_at(id, 100, Duration::ZERO, t0, || RuleLabel::DEFAULT);
    m.evict_at(
        id,
        100,
        Some(Duration::from_secs(2)),
        t0 + Duration::from_secs(100),
    );
    m.fetch_at(
        id,
        100,
        Duration::ZERO,
        t0 + Duration::from_secs(130),
        || RuleLabel::DEFAULT,
    );
    let t = text(&m);
    let d = "rule=\"default\"";
    assert_series(
        &t,
        &format!("tierfs_refetch_interval_seconds_count{{{d}}}"),
        "1",
    );
    assert_series(
        &t,
        &format!("tierfs_refetch_interval_seconds_sum{{{d}}}"),
        "30.0",
    );
    assert_series(
        &t,
        &format!("tierfs_evict_residency_seconds_sum{{{d}}}"),
        "100.0",
    );
    assert_series(&t, &format!("tierfs_evict_idle_seconds_sum{{{d}}}"), "2.0");
}

#[test]
fn relabel_moves_later_events_to_the_new_rule() {
    let m = ruled();
    let p = |s: &str| std::path::PathBuf::from(s);
    let id = BlobId(3);
    m.l1_resident(id, 100, || m.rule_for_paths(&[p("/scratch/a")]));
    m.relabel(id, || m.rule_for_paths(&[p("/bulk/a")]));
    // Untracked blobs are not resolved.
    m.relabel(BlobId(99), || panic!("resolved an untracked blob"));
    m.evict(id, 100, None);
    let t = text(&m);
    assert_series(&t, "tierfs_evict_blobs_total{rule=\"bulk\"}", "1");
    assert_series(&t, "tierfs_evict_blobs_total{rule=\"/scratch\"}", "0");
}

#[test]
fn admissions_open_evictions_and_reads_with_a_rule() {
    let m = Metrics::new();
    m.fetch_admission(Admission::Bytes, RuleLabel::DEFAULT);
    m.fetch_admission(Admission::DeniedSpace, RuleLabel::DEFAULT);
    m.fetch_admission(Admission::DeniedSpace, RuleLabel::DEFAULT);
    let id = BlobId(7);
    m.l1_restored(id, 4 * MIB, RuleLabel::DEFAULT);
    m.evict_open(id);
    m.evict(id, 4 * MIB, None);
    // Untracked now: a second open eviction counts as untracked.
    m.evict_open(id);
    m.read_with_rule(RuleLabel::DEFAULT, Layer::L2, 1000);
    let t = text(&m);
    assert_series(
        &t,
        "tierfs_fetch_admissions_total{reason=\"bytes\",rule=\"default\"}",
        "1",
    );
    assert_series(
        &t,
        "tierfs_fetch_admissions_total{reason=\"denied_space\",rule=\"default\"}",
        "2",
    );
    assert_series(&t, "tierfs_evict_open_blobs_total{rule=\"default\"}", "1");
    assert_series(&t, "tierfs_evict_open_blobs_total{rule=\"untracked\"}", "1");
    assert_series(
        &t,
        "tierfs_read_bytes_total{source=\"l2\",rule=\"default\"}",
        "1000",
    );
}

#[test]
fn chunk_and_write_wait_series() {
    let m = ruled();
    let id = BlobId(42);
    m.l1_resident(id, 8 * MIB, || {
        m.rule_for_paths(&[PathBuf::from("/bulk/x")])
    });
    m.slots_uploaded(id, 64, 4 * MIB, 3);
    m.slots_uploaded(id, 16, MIB, 0);
    m.chunks_synced(id, 1, 1);
    m.chunk_punched(id);
    m.chunk_punched(BlobId(7));
    m.slot_hole_error(id);
    m.chunks_refilled(id, Refill::Write, 2);
    m.chunks_refilled(id, Refill::Fill, 3);
    m.sync_point(SyncReason::Bound, Duration::from_millis(5));
    m.sync_point(SyncReason::Bound, Duration::from_millis(50));
    m.sync_point(SyncReason::Evict, Duration::from_millis(5));
    m.set_unsynced_bytes(7 * MIB);
    let rule_a = m.rule_for_paths(&[PathBuf::from("/bulk/x")]);
    m.write_waited(rule_a, Duration::from_millis(30), false);
    m.write_waited(RuleLabel::DEFAULT, Duration::from_secs(3), true);
    // A wait of 15 minutes still falls into a bucket below +Inf.
    m.write_waited(RuleLabel::DEFAULT, Duration::from_secs(900), false);
    let mut dirty = HashMap::new();
    dirty.insert(rule_a, 5);
    m.set_chunks_dirty(&dirty);
    let t = text(&m);
    let a = m.rule_name(rule_a).to_string();
    assert_series(
        &t,
        &format!("tierfs_upload_bytes_total{{rule=\"{a}\"}}"),
        &(5 * MIB).to_string(),
    );
    assert_series(
        &t,
        &format!("tierfs_chunks_uploaded_early_total{{rule=\"{a}\"}}"),
        "1",
    );
    assert_series(
        &t,
        &format!("tierfs_chunks_punched_total{{rule=\"{a}\"}}"),
        "1",
    );
    assert_series(&t, "tierfs_chunks_punched_total{rule=\"untracked\"}", "1");
    assert_series(
        &t,
        &format!("tierfs_slot_hole_errors_total{{rule=\"{a}\"}}"),
        "1",
    );
    assert_series(
        &t,
        &format!("tierfs_slots_uploaded_total{{rule=\"{a}\"}}"),
        "80",
    );
    assert_series(
        &t,
        &format!("tierfs_slots_reuploaded_total{{rule=\"{a}\"}}"),
        "3",
    );
    assert_series(&t, "tierfs_sync_points_total{reason=\"bound\"}", "2");
    assert_series(&t, "tierfs_sync_points_total{reason=\"evict\"}", "1");
    assert_series(&t, "tierfs_sync_point_seconds_count{reason=\"bound\"}", "2");
    assert_series(&t, "tierfs_unsynced_bytes", &(7 * MIB).to_string());
    assert_series(
        &t,
        &format!("tierfs_chunks_reuploaded_total{{rule=\"{a}\"}}"),
        "1",
    );
    assert_series(
        &t,
        &format!("tierfs_chunks_refilled_total{{cause=\"write\",rule=\"{a}\"}}"),
        "2",
    );
    assert_series(
        &t,
        &format!("tierfs_chunks_refilled_total{{cause=\"fill\",rule=\"{a}\"}}"),
        "3",
    );
    assert_series(
        &t,
        "tierfs_write_wait_seconds_bucket{le=\"1310.72\",rule=\"default\"}",
        "2",
    );
    assert_series(
        &t,
        &format!("tierfs_write_wait_seconds_count{{rule=\"{a}\"}}"),
        "1",
    );
    assert_series(
        &t,
        &format!("tierfs_write_wait_timeouts_total{{rule=\"{a}\"}}"),
        "0",
    );
    assert_series(
        &t,
        "tierfs_write_wait_timeouts_total{rule=\"default\"}",
        "1",
    );
    assert_series(&t, &format!("tierfs_chunks_dirty{{rule=\"{a}\"}}"), "5");
    assert_series(&t, "tierfs_chunks_dirty{rule=\"default\"}", "0");
    m.set_chunks_dirty(&HashMap::new());
    assert_series(
        &text(&m),
        &format!("tierfs_chunks_dirty{{rule=\"{a}\"}}"),
        "0",
    );
}

#[test]
fn chunks_dirty_of_untracked_blobs_drops_to_zero() {
    let m = ruled();
    let mut dirty = HashMap::new();
    m.set_chunks_dirty(&dirty);
    assert!(!text(&m).contains("tierfs_chunks_dirty{rule=\"untracked\"}"));
    dirty.insert(RuleLabel::UNTRACKED, 3);
    m.set_chunks_dirty(&dirty);
    assert_series(&text(&m), "tierfs_chunks_dirty{rule=\"untracked\"}", "3");
    m.set_chunks_dirty(&HashMap::new());
    assert_series(&text(&m), "tierfs_chunks_dirty{rule=\"untracked\"}", "0");
}

#[test]
fn read_cache_series() {
    let m = ruled();
    let rule_a = m.rule_for_paths(&[PathBuf::from("/bulk/x")]);
    m.read_cache_read(rule_a, 100, 30, 40);
    m.read_cache_read(rule_a, 0, 5, 0);
    m.read_cache_filled(rule_a, 2, 0);
    m.read_cache_filled(RuleLabel::DEFAULT, 0, 4 * MIB);
    m.read_cache_evicted(rule_a);
    m.read_cache_skipped(rule_a, CacheSkip::Busy);
    m.read_cache_skipped(rule_a, CacheSkip::Busy);
    m.read_cache_skipped(RuleLabel::DEFAULT, CacheSkip::QueueFull);
    m.set_read_cache(8 * MIB, 64 * MIB);
    let t = text(&m);
    let a = m.rule_name(rule_a).to_string();
    let series = |name: &str| format!("tierfs_{name}{{rule=\"{a}\"}}");
    assert_series(&t, &series("read_cache_hit_bytes_total"), "100");
    assert_series(&t, &series("read_cache_miss_bytes_total"), "35");
    assert_series(&t, &series("prefetch_hit_bytes_total"), "40");
    assert_series(&t, &series("read_cache_admitted_chunks_total"), "2");
    assert_series(&t, &series("read_cache_evicted_chunks_total"), "1");
    assert_series(
        &t,
        "tierfs_prefetch_bytes_total{rule=\"default\"}",
        &(4 * MIB).to_string(),
    );
    assert_series(
        &t,
        &format!("tierfs_read_cache_skipped_fills_total{{reason=\"busy\",rule=\"{a}\"}}"),
        "2",
    );
    assert_series(
        &t,
        &format!("tierfs_read_cache_skipped_fills_total{{reason=\"no_room\",rule=\"{a}\"}}"),
        "0",
    );
    assert_series(
        &t,
        "tierfs_read_cache_skipped_fills_total{reason=\"queue_full\",rule=\"default\"}",
        "1",
    );
    assert_series(&t, "tierfs_read_cache_bytes", &(8 * MIB).to_string());
    assert_series(
        &t,
        "tierfs_read_cache_budget_bytes",
        &(64 * MIB).to_string(),
    );
}

#[test]
fn l2_series_exist_only_with_l2() {
    let without = Metrics::new();
    without.l2_error(L2Op::Read, libc::EHOSTDOWN);
    without.set_l2_up(true);
    let t = text(&without);
    assert!(!t.contains("tierfs_l2_"), "L2 series without [l2]:\n{t}");

    let m = Metrics::new().with_l2();
    let t = text(&m);
    assert_series(&t, "tierfs_l2_up", "0");
    assert_series(&t, "tierfs_l2_last_ok_timestamp_seconds", "0");
    // Every op and errno pair exists at 0, "other" included.
    let errors = t
        .lines()
        .filter(|l| l.starts_with("tierfs_l2_errors_total{"))
        .count();
    assert_eq!(errors, 6 * 13);
    for op in L2Op::ALL {
        for errno in L2_ERRNOS.into_iter().chain(["other"]) {
            let series = format!(
                "tierfs_l2_errors_total{{op=\"{}\",errno=\"{errno}\"}}",
                op.as_str()
            );
            assert_series(&t, &series, "0");
        }
    }
    m.set_l2_last_ok(UNIX_EPOCH + Duration::from_secs(1_798_000_000));
    assert_series(
        &text(&m),
        "tierfs_l2_last_ok_timestamp_seconds",
        "1798000000",
    );
    m.set_l2_up(true);
    assert_series(&text(&m), "tierfs_l2_up", "1");
    m.set_l2_up(false);
    assert_series(&text(&m), "tierfs_l2_up", "0");
}

#[test]
fn l2_error_labels() {
    let m = Metrics::new().with_l2();
    m.l2_error(L2Op::Read, libc::EHOSTDOWN);
    m.l2_error(L2Op::Read, libc::EHOSTDOWN);
    m.l2_error(L2Op::Statfs, libc::EACCES);
    // No numbers: codes outside the list and nonsense values are "other".
    m.l2_error(L2Op::Write, libc::EBADF);
    m.l2_error(L2Op::Write, 4242);
    m.l2_error(L2Op::Write, -5);
    let t = text(&m);
    assert_series(
        &t,
        "tierfs_l2_errors_total{op=\"read\",errno=\"EHOSTDOWN\"}",
        "2",
    );
    assert_series(
        &t,
        "tierfs_l2_errors_total{op=\"statfs\",errno=\"EACCES\"}",
        "1",
    );
    assert_series(
        &t,
        "tierfs_l2_errors_total{op=\"write\",errno=\"other\"}",
        "3",
    );
    let ops: Vec<&str> = L2Op::ALL.iter().map(|o| o.as_str()).collect();
    assert_eq!(ops, ["open", "read", "write", "sync", "delete", "statfs"]);
}

#[test]
fn l2_errno_names() {
    let codes = [
        libc::EHOSTDOWN,
        libc::EIO,
        libc::EACCES,
        libc::ENOENT,
        libc::ENOSPC,
        libc::ETIMEDOUT,
        libc::ECONNRESET,
        libc::ENOMEM,
        libc::EAGAIN,
        libc::ESTALE,
        libc::EPERM,
        libc::ENOTCONN,
    ];
    let names: Vec<&str> = codes.iter().map(|&c| l2_errno_label(c)).collect();
    assert_eq!(names, L2_ERRNOS);
    for other in [0, libc::EINTR, libc::EBADF, libc::ENOTDIR, 4242, -1] {
        assert_eq!(l2_errno_label(other), "other", "errno {other}");
    }
}
