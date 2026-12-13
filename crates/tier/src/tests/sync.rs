//! Tests of the sync points: uploads that wait for one, the reasons that
//! run one, the order of their steps against punches, failures at each
//! step, and crashes before and after one.

use super::slots::{dirty, early_empty, pattern, sparse_env, value};
use super::*;
use crate::chunked::SyncStep;
use tierfs_metrics::SyncReason;

const C: u64 = tierfs_core::CHUNK_SIZE;
const CU: usize = C as usize;
const E: BlobId = BlobId(0xe);
const EINO: Ino = 7;
const UPLOADED: &str = "tierfs_slots_uploaded_total{rule=\"default\"}";

fn syncs(m: &Metrics, reason: SyncReason) -> u64 {
    value(
        m,
        &format!("tierfs_sync_points_total{{reason=\"{}\"}}", reason.as_str()),
    )
}

/// Counts the syncs of a store.
fn count_syncs(s: &MemStore) -> Arc<AtomicUsize> {
    let n = Arc::new(AtomicUsize::new(0));
    let n2 = Arc::clone(&n);
    *lock(&s.s.on_sync) = Some(Box::new(move |_| {
        n2.fetch_add(1, Ordering::SeqCst);
    }));
    n
}

/// A second engine on the stores and the metadata of `e`, as after a
/// restart: it knows nothing of the first one's memory.
fn restarted(e: &Env) -> (Env, Arc<Metrics>) {
    let m = Arc::new(Metrics::new());
    let tier = Tier::with_metrics(
        e.meta.clone() as Arc<dyn MetaStore>,
        e.l1.clone() as Arc<dyn BlobStore>,
        Some(e.l2.clone() as Arc<dyn BlobStore>),
        cfg(),
        Some(m.clone()),
    );
    let e2 = Env {
        tier,
        meta: Arc::clone(&e.meta),
        l1: Arc::clone(&e.l1),
        l2: Arc::clone(&e.l2),
    };
    (e2, m)
}

#[test]
fn uploads_wait_for_a_sync_point_while_a_writer_is_registered() {
    let (e, m) = sparse_env(cfg(), 1 << 40);
    let data = pattern(2 * CU + 100, 1);
    let w = early_empty(&e, E, EINO);
    w.write_at(&data, 0).expect("write");
    let l2_syncs = count_syncs(&e.l2);
    e.tier.upload_pass().expect("upload");
    // In L2, not synced (only the empty L2 blob was, when the first
    // upload created it), not clean.
    assert_eq!(e.l2.get(E).as_deref(), Some(&data[..]));
    assert_eq!(l2_syncs.load(Ordering::SeqCst), 1);
    assert_eq!(dirty(&e, E), vec![true; 3]);
    e.tier.update_gauges();
    assert_eq!(value(&m, "tierfs_unsynced_bytes"), data.len() as u64);
    // Every slot is up, but the writer may write more: no sync point.
    e.tier.upload_pass().expect("upload");
    assert_eq!(syncs(&m, SyncReason::Complete), 0);
    drop(w);
    e.tier.upload_pass().expect("upload");
    assert_eq!(syncs(&m, SyncReason::Complete), 1);
    assert_eq!(l2_syncs.load(Ordering::SeqCst), 2, "one sync of L2");
    assert_eq!(dirty(&e, E), vec![false; 3]);
    e.tier.update_gauges();
    assert_eq!(value(&m, "tierfs_unsynced_bytes"), 0);
}

#[test]
fn an_application_fsync_runs_a_sync_point() {
    let (e, m) = sparse_env(cfg(), 1 << 40);
    let w = early_empty(&e, E, EINO);
    w.write_at(&pattern(CU, 2), 0).expect("write");
    e.tier.upload_pass().expect("upload");
    assert_eq!(dirty(&e, E), vec![true]);
    w.sync().expect("fsync");
    assert_eq!(syncs(&m, SyncReason::Fsync), 1);
    assert_eq!(dirty(&e, E), vec![false]);
    // Nothing waits any more: the next fsync runs none.
    w.sync().expect("fsync");
    assert_eq!(syncs(&m, SyncReason::Fsync), 1);
}

#[test]
fn the_bound_syncs_a_blob_with_a_writer() {
    let mut c = cfg();
    c.sync_max_bytes = 3 * C;
    let (e, m) = sparse_env(c, 1 << 40);
    let w = early_empty(&e, E, EINO);
    w.write_at(&pattern(2 * CU, 3), 0).expect("write");
    e.tier.upload_pass().expect("upload");
    assert_eq!(syncs(&m, SyncReason::Bound), 0, "below the bound");
    w.write_at(&pattern(2 * CU, 4), 2 * C).expect("write");
    e.tier.upload_pass().expect("upload");
    assert_eq!(syncs(&m, SyncReason::Bound), 1);
    assert_eq!(dirty(&e, E), vec![false; 4]);
    // The age bound, with the writer still there.
    let mut c = cfg();
    c.sync_max_age = Duration::from_millis(50);
    let (e, m) = sparse_env(c, 1 << 40);
    let w2 = early_empty(&e, E, EINO);
    w2.write_at(&pattern(CU, 5), 0).expect("write");
    e.tier.upload_pass().expect("upload");
    assert_eq!(syncs(&m, SyncReason::Bound), 0);
    std::thread::sleep(Duration::from_millis(80));
    e.tier.upload_pass().expect("upload");
    assert_eq!(syncs(&m, SyncReason::Bound), 1);
    assert_eq!(dirty(&e, E), vec![false]);
    drop((w, w2));
}

#[test]
fn shutdown_runs_a_sync_point() {
    let (e, m) = sparse_env(cfg(), 1 << 40);
    let w = early_empty(&e, E, EINO);
    w.write_at(&pattern(CU + 7, 6), 0).expect("write");
    e.tier.upload_pass().expect("upload");
    assert_eq!(dirty(&e, E), vec![true, true]);
    e.tier.shutdown();
    assert_eq!(syncs(&m, SyncReason::Shutdown), 1);
    assert_eq!(dirty(&e, E), vec![false, false]);
    drop(w);
}

/// The evictor needs uploaded chunks clean before it punches them: it runs
/// the sync point first, and punches only after L2 and L1 are synced and
/// the commit is done.
#[test]
fn a_punch_waits_for_the_sync_point() {
    let (e, m) = sparse_env(cfg(), 1 << 40);
    let data = pattern(3 * CU + 100, 7);
    let w = early_empty(&e, E, EINO);
    w.write_at(&data, 0).expect("write");
    e.tier.upload_pass().expect("upload");
    let log: Arc<Mutex<Vec<String>>> = Arc::default();
    {
        let log = Arc::clone(&log);
        let hook: SyncHook = Arc::new(move |_: BlobId, step: SyncStep| {
            lock(&log).push(format!("{step:?}"));
            Ok(())
        });
        *lock(&e.tier.sync_hook) = Some(hook);
    }
    {
        let log = Arc::clone(&log);
        let hook: MapHook = Arc::new(move |_: BlobId, map: &ChunkMap| {
            if !map.l1.all() {
                lock(&log).push("punch".into());
            }
        });
        *lock(&e.meta.after_map_write) = Some(hook);
    }
    assert_eq!(e.tier.test_evict_all().expect("evict"), 0);
    let log = lock(&log).clone();
    let first_punch = log.iter().position(|s| s == "punch").expect("punched");
    assert_eq!(&log[..first_punch], ["L2", "L1", "Commit"]);
    assert_eq!(syncs(&m, SyncReason::Evict), 1);
    assert_eq!(e.l1.punched(E), 3 * C);
    drop(w);
}

/// A failure at any step of a sync point leaves the chunks dirty: nothing
/// is punched. After a failed sync of L2 or L1 the slots go up again.
#[test]
fn a_failure_at_each_step_of_a_sync_point_leaves_the_chunks_dirty() {
    for fail in [SyncStep::L2, SyncStep::L1, SyncStep::Commit] {
        let (e, m) = sparse_env(cfg(), 1 << 40);
        let data = pattern(2 * CU + 100, 8);
        let w = early_empty(&e, E, EINO);
        w.write_at(&data, 0).expect("write");
        e.tier.upload_pass().expect("upload");
        let slots = value(&m, UPLOADED);
        let hook: SyncHook = Arc::new(move |_: BlobId, step: SyncStep| {
            if step == fail {
                Err(Error::Other(format!("injected failure at {step:?}")))
            } else {
                Ok(())
            }
        });
        *lock(&e.tier.sync_hook) = Some(hook);
        assert!(e.tier.sync_point(E, SyncReason::Fsync).is_err(), "{fail:?}");
        if fail != SyncStep::Commit {
            // The next round sets the length of the L2 blob again.
            let cell = e.tier.chunk_cell(E).expect("cell");
            assert_eq!(cell.lock().l2_len, None, "{fail:?}");
        }
        assert_eq!(e.tier.punch_pass(u64::MAX, 0).expect("punch"), 0);
        assert_eq!(dirty(&e, E), vec![true; 3], "{fail:?}");
        assert_eq!(e.l1.punched(E), 0);
        *lock(&e.tier.sync_hook) = None;
        e.tier.upload_pass().expect("upload");
        let again = value(&m, UPLOADED) - slots;
        if fail == SyncStep::Commit {
            // L2 and L1 were synced: nothing goes up again.
            assert_eq!(again, 0, "{fail:?}");
        } else {
            assert_eq!(again, slots, "{fail:?}");
        }
        w.sync().expect("fsync");
        assert_eq!(dirty(&e, E), vec![false; 3], "{fail:?}");
        assert_eq!(e.tier.punch_pass(u64::MAX, 0).expect("punch"), 2);
    }
}

/// A sync of L2 that fails in the store sends the slots back to their
/// upload, and a failed durable commit keeps the chunks dirty.
#[test]
fn store_and_commit_failures_of_a_sync_point() {
    let (e, m) = sparse_env(cfg(), 1 << 40);
    let w = early_empty(&e, E, EINO);
    w.write_at(&pattern(CU + 9, 9), 0).expect("write");
    e.tier.upload_pass().expect("upload");
    assert_eq!(value(&m, UPLOADED), 65);
    e.l2.s.fail_sync.store(true, Ordering::SeqCst);
    assert!(e.tier.sync_point(E, SyncReason::Fsync).is_err());
    e.l2.s.fail_sync.store(false, Ordering::SeqCst);
    assert_eq!(dirty(&e, E), vec![true, true]);
    e.tier.upload_pass().expect("upload");
    assert_eq!(value(&m, UPLOADED), 130, "uploaded again");
    e.meta.fail_slot_commits.store(true, Ordering::SeqCst);
    assert!(e.tier.sync_point(E, SyncReason::Fsync).is_err());
    e.meta.fail_slot_commits.store(false, Ordering::SeqCst);
    assert_eq!(dirty(&e, E), vec![true, true]);
    w.sync().expect("fsync");
    assert_eq!(dirty(&e, E), vec![false, false]);
    assert_eq!(value(&m, UPLOADED), 130);
}

/// A crash before a sync point: the restarted engine knows nothing of the
/// uploads, and uploads every slot with data of the dirty chunks again.
#[test]
fn a_crash_before_a_sync_point_uploads_again() {
    let (e, m) = sparse_env(cfg(), 1 << 40);
    let data = pattern(2 * CU + 100, 10);
    let w = early_empty(&e, E, EINO);
    w.write_at(&data, 0).expect("write");
    e.tier.upload_pass().expect("upload");
    let slots = value(&m, UPLOADED);
    // The crash: the engine goes away without a sync point. (Its handle
    // stays open, but nothing of it runs any more.)
    let (e2, m2) = restarted(&e);
    assert_eq!(dirty(&e2, E), vec![true; 3]);
    e2.tier.upload_pass().expect("upload");
    // The new engine has not seen the file yet: no rule label.
    let untracked = "tierfs_slots_uploaded_total{rule=\"untracked\"}";
    assert_eq!(value(&m2, UPLOADED) + value(&m2, untracked), slots);
    assert_eq!(dirty(&e2, E), vec![false; 3]);
    assert_eq!(e2.l2.get(E).as_deref(), Some(&data[..]));
    drop(w);
}

/// A crash after a sync point: the restarted engine finds the chunks clean
/// and uploads nothing.
#[test]
fn a_crash_after_a_sync_point_uploads_nothing_again() {
    let (e, _m) = sparse_env(cfg(), 1 << 40);
    let data = pattern(2 * CU + 100, 11);
    let w = early_empty(&e, E, EINO);
    w.write_at(&data, 0).expect("write");
    e.tier.upload_pass().expect("upload");
    w.sync().expect("fsync");
    let (e2, _m2) = restarted(&e);
    let l2_writes = Arc::new(AtomicUsize::new(0));
    {
        let n = Arc::clone(&l2_writes);
        *lock(&e2.l2.s.on_write) = Some(Box::new(move |_| {
            n.fetch_add(1, Ordering::SeqCst);
        }));
    }
    e2.tier.upload_pass().expect("upload");
    assert_eq!(l2_writes.load(Ordering::SeqCst), 0);
    // A write after the restart: only the slots it touched go up.
    let w2 = e2.tier.open_ino(EINO, true).expect("open");
    w2.write_at(b"new bytes", C + 5).expect("write");
    drop(w2);
    e2.tier.upload_pass().expect("upload");
    assert_eq!(l2_writes.load(Ordering::SeqCst), 1, "one slot");
    assert_eq!(dirty(&e2, E), vec![false; 3]);
    drop(w);
}

/// A shrink to a slot boundary changes no slot, but the L2 blob must get
/// the new length before its last chunk is clean.
#[test]
fn a_shrink_to_a_slot_boundary_cuts_the_l2_blob_at_the_sync_point() {
    let (e, m) = sparse_env(cfg(), 1 << 40);
    let data = pattern(2 * CU, 12);
    let w = early_empty(&e, E, EINO);
    w.write_at(&data, 0).expect("write");
    e.tier.upload_pass().expect("upload");
    w.sync().expect("fsync");
    w.set_len(C + (64 << 10)).expect("shrink");
    assert_eq!(dirty(&e, E), vec![false, true]);
    drop(w);
    e.tier.upload_pass().expect("upload");
    assert_eq!(dirty(&e, E), vec![false, false]);
    assert_eq!(e.l2.get(E).map(|d| d.len()), Some(CU + (64 << 10)));
    assert_eq!(value(&m, UPLOADED), 128, "no slot went up again");
}

/// Records every sync point step, and whether some thread held
/// `reserving` at it.
fn watch_syncs(e: &Env) -> (Arc<AtomicUsize>, Arc<AtomicBool>) {
    let steps = Arc::new(AtomicUsize::new(0));
    let under = Arc::new(AtomicBool::new(false));
    let tier = Arc::downgrade(&e.tier);
    let (s, u) = (Arc::clone(&steps), Arc::clone(&under));
    let hook: SyncHook = Arc::new(move |_: BlobId, _: SyncStep| {
        s.fetch_add(1, Ordering::SeqCst);
        if let Some(t) = tier.upgrade() {
            if t.reserving.try_lock().is_err() {
                u.store(true, Ordering::SeqCst);
            }
        }
        Ok(())
    });
    *lock(&e.tier.sync_hook) = Some(hook);
    (steps, under)
}

/// The space check of an admission, a fill, a fetch for a write or a copy
/// on write (`make_room`) runs under `reserving` and runs no sync point.
/// A write-side caller that fails for space only a sync point frees runs
/// the sync points without `reserving` and tries again.
#[test]
fn make_room_runs_no_sync_point_and_a_write_side_retry_does() {
    const B: BlobId = BlobId(0xb);
    let (e, m) = sparse_env(cfg(), 6 * C);
    let data = pattern(3 * CU + 100, 13);
    let w = early_empty(&e, E, EINO);
    w.write_at(&data, 0).expect("write");
    e.tier.upload_pass().expect("upload");
    assert_eq!(dirty(&e, E), vec![true; 4], "the writer keeps them waiting");
    // A clean tiered blob that eviction can take.
    let other = pattern(2 * CU, 16);
    e.l1.put(B, &other);
    e.l2.put(B, &other);
    e.meta.add_blob(B, 2 * C, true, true, false, 0);
    e.meta.add_inode(8, B, Policy::Tiered);
    let (steps, under) = watch_syncs(&e);
    // Room once B is evicted: the sync point of E would make its chunks
    // candidates too, but make_room does not run it.
    {
        let _serial = e.tier.lock_reserving();
        e.tier.make_room(2 * C + C / 2).expect("room");
    }
    assert!(!e.meta.state(B).in_l1, "B evicted");
    // Room only with E's chunks punched.
    {
        let _serial = e.tier.lock_reserving();
        let r = e.tier.make_room(4 * C);
        assert!(matches!(r, Err(Error::NoSpace)), "{r:?}");
    }
    assert_eq!(
        steps.load(Ordering::SeqCst),
        0,
        "no sync point in make_room"
    );
    assert_eq!(e.l1.punched(E), 0);
    e.tier
        .with_synced_room(|| {
            let _serial = e.tier.lock_reserving();
            e.tier.make_room(4 * C)
        })
        .expect("room after the sync points");
    assert!(steps.load(Ordering::SeqCst) > 0);
    assert!(
        !under.load(Ordering::SeqCst),
        "a sync point under reserving"
    );
    assert_eq!(syncs(&m, SyncReason::Evict), 1);
    assert_eq!(dirty(&e, E), vec![false; 4]);
    assert!(e.l1.punched(E) >= 2 * C);
    drop(w);
}

/// One blob `E` with four chunks uploaded that wait for a sync point while
/// its writer is open, on an L1 of four chunks.
fn one_pending() -> (Env, Arc<Metrics>, Arc<Handle>) {
    let (e, m) = sparse_env(cfg(), 4 * C);
    let data = pattern(3 * CU + 100, 20);
    let w = early_empty(&e, E, EINO);
    w.write_at(&data, 0).expect("write");
    e.tier.upload_pass().expect("upload");
    assert_eq!(dirty(&e, E), vec![true; 4]);
    (e, m, w)
}

/// Stops sync points at `step` until released: returns the channel that
/// reports the stop and the one that releases it. Only the first sync
/// point that reaches `step` stops.
fn gate_step(e: &Env, step: SyncStep) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
    let (at_tx, at_rx) = mpsc::channel::<()>();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let gate = Mutex::new((Some(at_tx), Some(go_rx)));
    let hook: SyncHook = Arc::new(move |_: BlobId, at: SyncStep| {
        if at == step {
            let mut g = lock(&gate);
            if let (Some(tx), Some(rx)) = (g.0.take(), g.1.take()) {
                drop(g);
                tx.send(()).expect("send");
                rx.recv().expect("released");
            }
        }
        Ok(())
    });
    *lock(&e.tier.sync_hook) = Some(hook);
    (at_rx, go_tx)
}

/// Releases a gate (`gate_step`) once a write-side caller waits for a
/// claim (`room_waits`).
fn release_on_wait<'s>(
    s: &'s std::thread::Scope<'s, '_>,
    tier: &'s Tier,
    go: mpsc::Sender<()>,
) -> std::thread::ScopedJoinHandle<'s, ()> {
    s.spawn(move || {
        wait_until("a wait for the claim", || {
            tier.room_waits.load(Ordering::SeqCst) > 0
        });
        go.send(()).expect("release");
    })
}

/// The space check of a write-side caller: room for two chunks.
fn room_for_two(e: &Env) -> Result<()> {
    let _serial = e.tier.lock_reserving();
    e.tier.make_room(2 * C)
}

/// `room_for_two` through `with_synced_room`.
fn with_room(e: &Env) -> Result<()> {
    e.tier.with_synced_room(|| room_for_two(e))
}

/// A write-side caller that fails for space while another thread's sync
/// point holds the claim of the blob whose chunks it needs waits for that
/// claim instead of failing with `NoSpace` at once, and gets the room once
/// the other sync point made the chunks clean.
#[test]
fn a_write_side_retry_waits_for_another_threads_sync_point() {
    let (e, m, w) = one_pending();
    let (at_l2, go) = gate_step(&e, SyncStep::L2);
    std::thread::scope(|s| {
        let fsync = s.spawn(|| e.tier.sync_point(E, SyncReason::Fsync));
        at_l2.recv().expect("sync point at L2");
        let release = release_on_wait(s, &e.tier, go);
        with_room(&e).expect("room after the other sync point");
        release.join().expect("release thread");
        fsync.join().expect("fsync thread").expect("fsync");
    });
    assert!(e.tier.room_waits.load(Ordering::SeqCst) > 0, "it waited");
    assert_eq!(syncs(&m, SyncReason::Fsync), 1);
    assert_eq!(dirty(&e, E), vec![false; 4]);
    assert!(e.l1.punched(E) > 0);
    drop(w);
}

/// Another thread's sync point committed (no sync work is left) but has
/// not released the blob's claim yet, so the chunks it made clean cannot
/// be punched. A write-side caller that fails for space then waits for
/// that claim instead of failing with `NoSpace`.
#[test]
fn a_write_side_retry_waits_for_the_claim_of_a_committed_sync_point() {
    let (e, m, w) = one_pending();
    let (at_release, go) = gate_step(&e, SyncStep::Release);
    std::thread::scope(|s| {
        let fsync = s.spawn(|| e.tier.sync_point(E, SyncReason::Fsync));
        at_release.recv().expect("sync point committed");
        assert_eq!(dirty(&e, E), vec![false; 4]);
        assert!(!e.tier.has_sync_work());
        assert!(matches!(room_for_two(&e), Err(Error::NoSpace)));
        let release = release_on_wait(s, &e.tier, go);
        with_room(&e).expect("room once the claim is released");
        release.join().expect("release thread");
        fsync.join().expect("fsync thread").expect("fsync");
    });
    assert!(e.tier.room_waits.load(Ordering::SeqCst) > 0, "it waited");
    assert_eq!(syncs(&m, SyncReason::Fsync), 1);
    assert!(e.l1.punched(E) > 0);
    drop(w);
}

/// Another thread's sync point commits and releases the blob's claim
/// while the space check of a write-side caller runs, after the check
/// found the chunks dirty. No sync work is left once the check fails, but
/// the caller runs the check again and gets the room.
#[test]
fn a_sync_point_that_ends_during_the_space_check_lets_it_retry() {
    let (e, m, w) = one_pending();
    let (at_l2, go) = gate_step(&e, SyncStep::L2);
    let (done_tx, done_rx) = mpsc::channel::<()>();
    let go = Mutex::new(Some(go));
    let calls = AtomicUsize::new(0);
    std::thread::scope(|s| {
        let tier = &e.tier;
        let fsync = s.spawn(move || {
            let r = tier.sync_point(E, SyncReason::Fsync);
            done_tx.send(()).expect("done");
            r
        });
        at_l2.recv().expect("sync point at L2");
        e.tier
            .with_synced_room(|| {
                let r = room_for_two(&e);
                if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    assert!(matches!(r, Err(Error::NoSpace)), "{r:?}");
                    // The sync point runs to its end within this check.
                    lock(&go).take().expect("once").send(()).expect("go");
                    done_rx.recv().expect("sync point done");
                    assert!(!e.tier.has_sync_work());
                }
                r
            })
            .expect("room after the other sync point");
        fsync.join().expect("fsync thread").expect("fsync");
    });
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(e.tier.room_waits.load(Ordering::SeqCst), 0, "no wait");
    assert_eq!(syncs(&m, SyncReason::Fsync), 1);
    assert!(e.l1.punched(E) > 0);
    drop(w);
}

const A: BlobId = BlobId(0xa);
const AINO: Ino = 9;

/// Blobs `A` and `E`, each with four chunks uploaded that wait for a sync
/// point while their writers are open.
fn two_pending(e: &Env) -> (Arc<Handle>, Arc<Handle>) {
    let data = pattern(3 * CU + 100, 30);
    let wa = early_empty(e, A, AINO);
    let we = early_empty(e, E, EINO);
    wa.write_at(&data, 0).expect("write");
    we.write_at(&data, 0).expect("write");
    e.tier.upload_pass().expect("upload");
    assert_eq!(dirty(e, A), vec![true; 4]);
    assert_eq!(dirty(e, E), vec![true; 4]);
    (wa, we)
}

/// Records the blobs that sync points reach `step` for, and fails the
/// step for the blobs in `fail`.
fn record_step(e: &Env, step: SyncStep, fail: &[BlobId]) -> Arc<Mutex<Vec<BlobId>>> {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (s, fail) = (Arc::clone(&seen), fail.to_vec());
    let hook: SyncHook = Arc::new(move |id: BlobId, at: SyncStep| {
        if at == step {
            lock(&s).push(id);
            if fail.contains(&id) {
                return Err(Error::Other("injected failure".into()));
            }
        }
        Ok(())
    });
    *lock(&e.tier.sync_hook) = Some(hook);
    seen
}

/// A write-side caller that fails for space while another job holds the
/// claim of one blob with sync work runs the sync point of another blob
/// whose claim is free first, and gets the room from it without waiting
/// for the busy claim.
#[test]
fn a_busy_claim_does_not_hold_up_the_sync_point_of_another_blob() {
    let mut c = cfg();
    c.write_wait_timeout = Duration::from_secs(30);
    let (e, m) = sparse_env(c, 8 * C);
    let (wa, we) = two_pending(&e);
    let synced = record_step(&e, SyncStep::L2, &[]);
    let held = e.tier.try_claim(A).expect("claim of A");
    e.tier
        .with_synced_room(|| {
            let _serial = e.tier.lock_reserving();
            e.tier.make_room(3 * C)
        })
        .expect("room from the sync point of E");
    drop(held);
    assert_eq!(e.tier.room_waits.load(Ordering::SeqCst), 0, "no wait");
    assert_eq!(*lock(&synced), vec![E]);
    assert_eq!(syncs(&m, SyncReason::Evict), 1);
    assert_eq!(dirty(&e, E), vec![false; 4]);
    assert_eq!(dirty(&e, A), vec![true; 4]);
    assert!(e.l1.punched(E) > 0);
    drop((wa, we));
}

/// Another thread's sync point of `E` commits, and releases its claim
/// only after the round of a write-side caller found no claim to wait for
/// and before that round ends: the caller's own sync point of `A` lets it
/// go, and then fails. The round made nothing clean and found no busy
/// claim, but the caller runs the space check again and gets the room.
#[test]
fn a_sync_point_that_ends_during_the_round_lets_it_retry() {
    let mut c = cfg();
    c.write_wait_timeout = Duration::from_secs(30);
    let (e, m) = sparse_env(c, 8 * C);
    let (wa, we) = two_pending(&e);
    let (at_tx, at_rx) = mpsc::channel::<()>();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let (done_tx, done_rx) = mpsc::channel::<()>();
    let gate = Mutex::new((Some(at_tx), Some(go_rx), Some(go_tx), Some(done_rx)));
    let hook: SyncHook = Arc::new(move |id: BlobId, step: SyncStep| {
        let mut g = lock(&gate);
        if id == E && step == SyncStep::Release {
            if let (Some(tx), Some(rx)) = (g.0.take(), g.1.take()) {
                drop(g);
                tx.send(()).expect("send");
                rx.recv().expect("released");
            }
        } else if id == A && step == SyncStep::L2 {
            if let (Some(go), Some(done)) = (g.2.take(), g.3.take()) {
                drop(g);
                go.send(()).expect("go");
                done.recv().expect("sync point of E done");
                return Err(Error::Other("injected failure".into()));
            }
        }
        Ok(())
    });
    *lock(&e.tier.sync_hook) = Some(hook);
    std::thread::scope(|s| {
        let tier = &e.tier;
        let fsync = s.spawn(move || {
            let r = tier.sync_point(E, SyncReason::Fsync);
            done_tx.send(()).expect("done");
            r
        });
        at_rx.recv().expect("sync point of E committed");
        assert_eq!(dirty(&e, E), vec![false; 4]);
        e.tier
            .with_synced_room(|| {
                let _serial = e.tier.lock_reserving();
                e.tier.make_room(3 * C)
            })
            .expect("room after the sync point of E");
        fsync.join().expect("fsync thread").expect("fsync");
    });
    assert_eq!(e.tier.room_waits.load(Ordering::SeqCst), 0, "no wait");
    assert_eq!(syncs(&m, SyncReason::Fsync), 1);
    assert_eq!(dirty(&e, A), vec![true; 4]);
    assert!(e.l1.punched(E) > 0);
    drop((wa, we));
}

/// While a busy claim keeps a write-side caller waiting, its later rounds
/// do not run the sync point of a blob again whose sync point made
/// nothing clean and that no write or upload changed since.
#[test]
fn rounds_do_not_sync_a_blob_again_that_made_no_progress() {
    let mut c = cfg();
    c.write_wait_timeout = Duration::from_millis(600);
    let (e, _m) = sparse_env(c, 8 * C);
    let (wa, we) = two_pending(&e);
    let commits = record_step(&e, SyncStep::Commit, &[E]);
    let held = e.tier.try_claim(A).expect("claim of A");
    let r = e.tier.with_synced_room(|| {
        let _serial = e.tier.lock_reserving();
        e.tier.make_room(100 * C)
    });
    drop(held);
    assert!(matches!(r, Err(Error::NoSpace)), "{r:?}");
    assert!(
        e.tier.room_waits.load(Ordering::SeqCst) >= 2,
        "several rounds"
    );
    assert_eq!(*lock(&commits), vec![E], "E synced once");
    assert_eq!(dirty(&e, E), vec![true; 4]);
    drop((wa, we));
}

/// A shutdown wakes a write-side caller that waits for a busy claim, and
/// it fails as interrupted instead of waiting out `write_wait_timeout`.
#[test]
fn shutdown_wakes_a_caller_that_waits_for_a_claim() {
    let mut c = cfg();
    c.write_wait_timeout = Duration::from_secs(3600);
    let (e, _m) = sparse_env(c, 8 * C);
    let (wa, we) = two_pending(&e);
    // E's sync point makes nothing clean: only A's claim is left to wait
    // for.
    let _commits = record_step(&e, SyncStep::Commit, &[E]);
    let held = e.tier.try_claim(A).expect("claim of A");
    std::thread::scope(|s| {
        let waiter = s.spawn(|| {
            e.tier.with_synced_room(|| {
                let _serial = e.tier.lock_reserving();
                e.tier.make_room(100 * C)
            })
        });
        while e.tier.room_waits.load(Ordering::SeqCst) == 0 {
            std::thread::sleep(Duration::from_millis(1));
        }
        // The shutdown's own sync points wait for A's claim.
        let stop = s.spawn(|| e.tier.shutdown());
        let r = waiter.join().expect("waiter");
        assert!(
            matches!(&r, Err(Error::Other(msg)) if msg.contains("shutdown")),
            "{r:?}"
        );
        drop(held);
        stop.join().expect("shutdown");
    });
    drop((wa, we));
}

/// A write that waits for space while the uploaded chunks of a file with
/// a writer wait for a sync point: the evictor runs the sync point in its
/// own pass, outside `reserving`, punches the chunks, and the write goes
/// on.
#[test]
fn a_waiting_write_goes_on_after_the_evictors_sync_point_and_punch() {
    let mut c = cfg();
    c.upload_workers = 1;
    c.fetch_workers = 1;
    c.write_wait_timeout = Duration::from_secs(20);
    let (e, m) = sparse_env(c, 4 * C);
    let data = pattern(3 * CU + 100, 14);
    let w = early_empty(&e, E, EINO);
    w.write_at(&data, 0).expect("write");
    e.tier.upload_pass().expect("upload");
    assert_eq!(dirty(&e, E), vec![true; 4]);
    let (_steps, under) = watch_syncs(&e);
    e.tier.start().expect("start");
    // Needs 2 MiB more than is free.
    let more = pattern(CU + CU / 2, 15);
    let started = Instant::now();
    w.write_at(&more, data.len() as u64)
        .expect("write after waiting");
    assert!(started.elapsed() < Duration::from_secs(20));
    e.tier.shutdown();
    assert!(syncs(&m, SyncReason::Evict) >= 1);
    assert!(
        !under.load(Ordering::SeqCst),
        "a sync point under reserving"
    );
    assert!(e.l1.punched(E) > 0);
    let mut want = data;
    want.extend_from_slice(&more);
    let mut got = vec![0u8; want.len()];
    let mut n = 0;
    while n < got.len() {
        let k = w.read_at(&mut got[n..], n as u64).expect("read");
        assert!(k > 0, "short read at {n}");
        n += k;
    }
    assert_eq!(got, want);
}

/// A chunk that a shrink to a slot boundary made dirty has no slot to
/// upload, so no upload makes a sync point wait. An `fsync` with the
/// writer still open makes it clean anyway: it needs only the length of
/// the L2 blob.
#[test]
fn an_fsync_cleans_a_dirty_chunk_with_no_slot_to_upload() {
    let (e, m) = sparse_env(cfg(), 1 << 40);
    let data = pattern(2 * CU, 18);
    let w = early_empty(&e, E, EINO);
    w.write_at(&data, 0).expect("write");
    e.tier.upload_pass().expect("upload");
    w.sync().expect("fsync");
    w.set_len(C + (64 << 10)).expect("shrink");
    assert_eq!(dirty(&e, E), vec![false, true]);
    e.tier.upload_pass().expect("upload");
    assert_eq!(dirty(&e, E), vec![false, true], "the writer is still open");
    w.sync().expect("fsync");
    assert_eq!(dirty(&e, E), vec![false, false]);
    assert_eq!(e.l2.get(E).map(|d| d.len()), Some(CU + (64 << 10)));
    assert_eq!(syncs(&m, SyncReason::Fsync), 2);
    drop(w);
}

/// The delete of a blob whose slot uploads wait for a sync point closes
/// the L2 blob they wrote into before it deletes it, and forgets the
/// slots. An upload worker that still holds the cell opens nothing again.
#[test]
fn a_delete_closes_the_l2_blob_of_pending_slot_uploads() {
    let (e, _m) = sparse_env(cfg(), 1 << 40);
    let w = early_empty(&e, E, EINO);
    w.write_at(&pattern(2 * CU, 19), 0).expect("write");
    e.tier.upload_pass().expect("upload");
    let cell = e.tier.chunk_cell(E).expect("cell");
    let file = Arc::downgrade(&cell.lock().unsynced.l2.clone().expect("L2 blob open"));
    assert!(cell.pending.load(Ordering::SeqCst));
    e.meta.remove_inode(EINO);
    e.tier.delete_blobs(&[E]);
    // Deleted when the writer goes.
    drop(w);
    assert!(!e.l2.has(E) && !e.l1.has(E));
    assert!(file.upgrade().is_none(), "the L2 blob is still open");
    assert!(!cell.pending.load(Ordering::SeqCst));
    assert!(cell.lock().unsynced.l2.is_none());
    // A sync point through the old cell finds the blob gone.
    let claim = e.tier.try_claim(E).expect("claim");
    let r = e.tier.sync_blob(&claim, &cell, SyncReason::Fsync);
    assert!(matches!(r, Err(Error::NotFound)), "{r:?}");
    assert!(!e.l2.has(E));
}

/// An unlinked file that is still open: its blob is gone from the
/// metadata, so its sync point fails with `NotFound`. The failure forgets
/// its uploads, and the cell no longer counts as sync work (which would
/// wake the evictor at every space check until the close).
#[test]
fn a_deleted_blob_with_an_open_writer_leaves_no_sync_work() {
    let (e, _m) = sparse_env(cfg(), 1 << 40);
    let w = early_empty(&e, E, EINO);
    w.write_at(&pattern(2 * CU, 21), 0).expect("write");
    e.tier.upload_pass().expect("upload");
    assert!(e.tier.has_sync_work());
    e.meta.remove_inode(EINO);
    e.tier.delete_blobs(&[E]);
    assert!(e.tier.has_sync_work(), "the writer keeps the cell");
    e.tier.sync_pending(SyncReason::Evict, false);
    assert!(!e.tier.has_sync_work());
    let cell = e.tier.chunk_cell(E).expect("cell");
    assert!(!cell.pending.load(Ordering::SeqCst));
    assert!(cell.lock().unsynced.l2.is_none());
    drop(w);
    assert!(!e.l2.has(E) && !e.l1.has(E));
}

/// Sync points with a writer open do not count the blob as uploaded each
/// time it is clean: it counts once, when the writer closes. Sync points
/// take no upload time.
#[test]
fn a_blob_counts_as_uploaded_once_after_its_writer_closed() {
    const BLOBS: &str = "tierfs_upload_blobs_total{rule=\"default\"}";
    const SECONDS: &str = "tierfs_upload_seconds_count{rule=\"default\"}";
    let mut c = cfg();
    c.sync_max_bytes = C;
    let (e, m) = sparse_env(c, 1 << 40);
    let w = early_empty(&e, E, EINO);
    for k in 0..3u64 {
        w.write_at(&pattern(2 * CU, 20 + k as u8), 2 * k * C)
            .expect("write");
        e.tier.upload_pass().expect("upload");
        assert!(dirty(&e, E).iter().all(|d| !d), "pass {k}");
    }
    assert_eq!(syncs(&m, SyncReason::Bound), 3);
    assert_eq!(value(&m, BLOBS), 0, "a writer is open");
    drop(w);
    assert_eq!(value(&m, BLOBS), 1);
    e.tier.upload_pass().expect("upload");
    assert_eq!(value(&m, BLOBS), 1);
    assert_eq!(value(&m, SECONDS), 0);
}

/// A write that makes a chunk dirty again clears the mark of a blob that
/// a sync point left clean with a writer open: a later whole-blob upload
/// counts the blob itself, and the close of the writer must not count it
/// a second time.
#[test]
fn a_write_after_a_sync_point_clears_the_uncounted_mark() {
    let mut c = cfg();
    c.sync_max_bytes = C;
    let (e, _m) = sparse_env(c, 1 << 40);
    let w = early_empty(&e, E, EINO);
    w.write_at(&pattern(2 * CU, 40), 0).expect("write");
    e.tier.upload_pass().expect("upload");
    assert!(dirty(&e, E).iter().all(|d| !d));
    let cell = e.tier.chunk_cell(E).expect("cell");
    assert!(cell.uncounted.load(Ordering::SeqCst), "a writer is open");
    w.write_at(&pattern(100, 41), 0).expect("write");
    assert!(!cell.uncounted.load(Ordering::SeqCst));
    drop(w);
}

/// Chunks of a file that moved out of its `upload_early` rule before the
/// sync point do not count as uploaded early.
#[test]
fn chunks_of_a_file_moved_out_of_its_early_rule_do_not_count_as_early() {
    const EARLY: &str = "tierfs_chunks_uploaded_early_total{rule=\"default\"}";
    let (e, m) = sparse_env(cfg(), 1 << 40);
    let w = early_empty(&e, E, EINO);
    w.write_at(&pattern(2 * CU, 30), 0).expect("write");
    e.tier.upload_pass().expect("upload");
    e.meta.add_inode(EINO, E, Policy::Tiered);
    e.meta.set_early(EINO, false);
    w.write_at(b"later", 5).expect("write");
    drop(w);
    e.tier.upload_pass().expect("upload");
    assert_eq!(dirty(&e, E), vec![false, false]);
    assert_eq!(value(&m, EARLY), 0);
}
