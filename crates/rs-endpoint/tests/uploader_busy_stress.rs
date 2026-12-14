//! SQLITE_BUSY-storm regression test for the upload-queue picker
//! (`db::pick_next_uploadable_chunk`) under a file-backed WAL pool with the
//! production multi-writer mix.
//!
//! Context — 2026-06-19 live-event outage (issue #256): the picker was a
//! deferred-`BEGIN` read-then-write-upgrade transaction. 2-8 uploader workers
//! sharing one 5-connection pool all raced the `ORDER BY id ASC LIMIT 1` hot
//! row against frequent committers (chunk INSERT ~every 2s, audit batch,
//! `update_received_bytes`). SQLite then returned, repeatedly, code 5
//! (SQLITE_BUSY — writer-writer lock contention) and code 517
//! (SQLITE_BUSY_SNAPSHOT — deferred read->write upgrade conflict).
//! `busy_timeout` does NOT rescue 517 (it is returned immediately, never
//! retried), so the error escaped to the app layer as
//! `ERROR Failed to pick next uploadable chunk: ... database is locked`
//! every ~2s for 30+ minutes -> S3 uploads stalled -> VPS chunk supply
//! starved -> every endpoint died. This is the bug that caused the outage.
//!
//! Earlier history: #120 added a single-claimer coordinator to dedup the
//! workers; it regressed upload throughput (310-chunk backlog after 10 min)
//! and was reverted. The fix here does NOT reintroduce a coordinator — the
//! picker is collapsed into ONE atomic `UPDATE ... WHERE id=(SELECT ...)
//! RETURNING` statement on the pool (no BEGIN, no read snapshot to invalidate,
//! no read->write window), which keeps N workers fully concurrent.
//!
//! This test reproduces the storm with a file-backed WAL pool (NOT the
//! `max_connections(1)` memory pool, which serialises everything and HIDES the
//! bug) and drives the EXACT production write mix from a concurrent committer.
//! Zero tolerance: the picker must surface ZERO immediate SQLITE_BUSY /
//! BUSY_SNAPSHOT errors (the storm signature), and every chunk must be claimed
//! EXACTLY ONCE (no double-claim, no lost row). A BUSY after a full 5 s
//! busy_timeout (a writer held the lock that long on a slow runner, #382) is
//! tolerated up to SLOW_BUSY_CAP per run.
//!
//! The run is COUNT-based, not time-boxed (#382): the workers drain until every
//! seeded chunk is claimed, however long a loaded runner takes. A progress
//! watchdog bounds it: it trips when no new seeded chunk is claimed for
//! STALL_LIMIT (or the phase does not finish STALL_LIMIT after the last claim),
//! never on plain runner slowness. A 60 s total cap fired with all 800 chunks
//! claimed and zero errors (dev run 48857541373). The old shape (claim for 4 s, then require >= 100 claims) failed on a
//! starved Windows runner with no logic fault (PR run 37558129876: 19 claims).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use rs_core::audit::{Action, AuditRow, Severity, Source};
use rs_core::db;
use tokio::sync::Mutex;
use tokio::sync::broadcast;

/// True if a picker error is a SQLite BUSY (code 5) or BUSY_SNAPSHOT (code
/// 517) — the exact storm signature from #256. Matches the SQLite extended
/// result code precisely rather than string-matching, so it can't
/// false-positive on an unrelated "busy" substring.
fn is_sqlite_busy(e: &rs_core::error::CoreError) -> bool {
    // 5 = SQLITE_BUSY, 517 = SQLITE_BUSY_SNAPSHOT (0x205). Match the SQLite
    // extended result code precisely via a let-chain.
    if let rs_core::error::CoreError::Database(sqlx::Error::Database(db_err)) = e
        && let Some(code) = db_err.code()
    {
        return code == "5" || code == "517";
    }
    // Fallback: surface the storm even if the code isn't populated.
    let s = e.to_string().to_ascii_lowercase();
    s.contains("database is locked") || s.contains("(code: 5") || s.contains("(code: 517")
}

/// A BUSY returned after at least this long means the pool's 5 s
/// `busy_timeout` ran out while some writer held the WAL write lock (Windows
/// run 39389310586: three BUSY after 5364-5426 ms). The #256 storm returns its
/// BUSY at once: SQLITE_BUSY_SNAPSHOT (517) and the read->write upgrade BUSY
/// inside an open transaction never enter the busy handler. (An autocommit
/// statement's 517 IS retried through the handler, so a rare late 517 after
/// the full timeout counts as a slow writer here, which it is.) The stopwatch
/// also covers the pool acquire, so a slow runner can only make a storm BUSY
/// look slower, never a slow-writer BUSY look fast.
const BUSY_TIMEOUT_RAN_OUT: Duration = Duration::from_millis(4500);

/// At most this many slow-writer BUSY errors are tolerated in one run: one
/// lock held past busy_timeout cost three in run 39389310586, so this catches
/// a lock held that long more than about twice per run (a long transaction,
/// an await inside one), never one slow fsync.
const SLOW_BUSY_CAP: u32 = 8;

/// Whether a BUSY after `waited` is the #256 storm (returned at once) rather
/// than an expired `busy_timeout` behind a slow writer.
fn is_storm_busy(waited: Duration) -> bool {
    waited < BUSY_TIMEOUT_RAN_OUT
}

/// Keeps the first 5 BUSY errors of each kind, labelled, with the call and
/// its wait (see busy_details): a storm entry is never crowded out by slow ones.
fn note_busy(
    details: &std::sync::Mutex<Vec<String>>,
    storm: bool,
    op: &str,
    started: Instant,
    e: &impl std::fmt::Display,
) {
    let kind = if storm { "STORM" } else { "slow" };
    let mut d = details.lock().unwrap();
    if d.iter().filter(|entry| entry.starts_with(kind)).count() < 5 {
        d.push(format!(
            "{kind} {op} after {} ms: {e}",
            started.elapsed().as_millis()
        ));
    }
}

/// How long the claim phase may go without a new seeded claim (or, once every
/// seeded chunk is claimed, without finishing) before it counts as hung.
const STALL_LIMIT: Duration = Duration::from_secs(30);

/// Progress-based liveness watchdog for the claim phase (#382). It trips only
/// when the seeded-claim count stops moving for STALL_LIMIT, so a slow but
/// progressing drain on a starved runner never fails, while a pick or a
/// committer that never returns still does.
struct ProgressWatch {
    last: usize,
    since: Duration,
}

impl ProgressWatch {
    fn new() -> Self {
        Self {
            last: 0,
            since: Duration::ZERO,
        }
    }

    /// `progress` = seeded chunks claimed so far, `now` = time since the claim
    /// phase started. Returns true when the phase counts as hung.
    fn hung(&mut self, progress: usize, now: Duration) -> bool {
        if progress != self.last {
            self.last = progress;
            self.since = now;
            return false;
        }
        now.saturating_sub(self.since) >= STALL_LIMIT
    }
}

/// What each claim-phase task is doing right now, so a stall trip names the
/// call that never returned instead of only "nothing for 30 s" (#382: Windows
/// runs 48857541373 and 49337767730 claimed all 800 chunks in under a second,
/// then the phase did not end; the cause never reproduced on Linux).
/// The call a task is in and when it entered it; `None` = between calls.
type Op = Option<(&'static str, Instant)>;

#[derive(Clone)]
struct OpSlots(Arc<std::sync::Mutex<Vec<Op>>>);

impl OpSlots {
    fn new(n: usize) -> Self {
        Self(Arc::new(std::sync::Mutex::new(vec![None; n])))
    }

    fn set(&self, slot: usize, op: &'static str) {
        self.0.lock().unwrap()[slot] = Some((op, Instant::now()));
    }

    fn clear(&self, slot: usize) {
        self.0.lock().unwrap()[slot] = None;
    }

    /// One entry per task: `w3 pick 29.8s`, `c1 exited 30.1s`, `w0 idle`.
    fn report(&self) -> String {
        self.0
            .lock()
            .unwrap()
            .iter()
            .enumerate()
            .map(|(i, s)| {
                let name = if i < 8 {
                    format!("w{i}")
                } else {
                    format!("c{}", i - 8)
                };
                match s {
                    Some((op, t)) => format!("{name} {op} {:.1?}", t.elapsed()),
                    None => format!("{name} idle"),
                }
            })
            .collect::<Vec<_>>()
            .join(", ")
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn picker_no_busy_storm_under_production_write_mix() {
    // A directory, not a NamedTempFile: its drop also removes SQLite's
    // -wal/-shm, which the never-closed pool leaves behind (#421).
    let tmp = tempfile::tempdir().unwrap();
    let pool = db::create_pool(&tmp.path().join("busy-storm.db"))
        .await
        .unwrap();
    db::run_migrations(&pool).await.unwrap();

    // Seed one streaming event + many eligible unsent chunks. The claimers
    // drain these; the committer keeps inserting more to sustain contention.
    let event_id = db::create_streaming_event(&pool, "busy-storm-test")
        .await
        .unwrap();
    const SEED: usize = 800;
    let seed_started = Instant::now();
    let mut seeded_ids = HashSet::with_capacity(SEED);
    for i in 0..SEED {
        let id = db::insert_chunk(
            &pool,
            event_id,
            &format!("/tmp/chunk{i}.bin"),
            1024,
            "deadbeef",
            1000,
        )
        .await
        .unwrap();
        seeded_ids.insert(id);
    }
    let seed_elapsed = seed_started.elapsed();
    assert_eq!(seeded_ids.len(), SEED, "seeding produced duplicate ids");
    let seeded_ids = Arc::new(seeded_ids);

    // A broadcast channel for audit::insert_batch (the post-commit fan-out).
    let (ws_tx, _ws_rx) = broadcast::channel(1024);

    // BUSY returned at once: the #256 storm signature (zero tolerance).
    let busy_hits = Arc::new(AtomicU32::new(0));
    // BUSY after a full busy_timeout wait: a writer held the lock past 5 s on
    // a slow runner. Not the storm (see is_storm_busy); tolerated up to
    // SLOW_BUSY_CAP.
    let slow_writer_busy = Arc::new(AtomicU32::new(0));
    // The first BUSY errors in full: which call, how long it waited, the
    // SQLite text. ~5000 ms = busy_timeout expired (a writer held the lock);
    // a few ms = SQLite bypassed the busy handler. Windows run 37700613077 hit
    // 2 BUSY that never reproduce on Linux, and the count alone said nothing.
    let busy_details: Arc<std::sync::Mutex<Vec<String>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));
    // Non-BUSY errors from the picker or the sent-mark. Not part of the #256
    // signature, but counted so a persistent one shows up in the output
    // instead of looping silently.
    let other_errors = Arc::new(AtomicU32::new(0));
    // Committer rounds whose three writes ALL succeeded: proves the write mix
    // really ran against the claimers, so the zero-BUSY result is not an
    // uncontended run.
    let committer_ok_rounds = Arc::new(AtomicU32::new(0));
    // Records every chunk id each claimer won (seeded AND committer-inserted),
    // to detect double-claims.
    let claims: Arc<Mutex<HashMap<i64, u32>>> = Arc::new(Mutex::new(HashMap::new()));
    // Claims of SEEDED ids only. This is the workers' stop condition. It must
    // not count committer-inserted chunks: when several workers pass the
    // `< SEED` check together, the extras claim live chunks, and counting
    // those would end the run with seeded rows still unclaimed.
    let seeded_claimed = Arc::new(AtomicUsize::new(0));
    // Set once the workers are done, so the committers keep the write lock
    // contended for the whole claim phase and no longer.
    let workers_done = Arc::new(AtomicBool::new(false));

    // Slots 0..8 = claimer workers, 8..10 = committers.
    let ops = OpSlots::new(10);

    // Elapsed covers the whole claim phase, from the first spawn.
    let started = Instant::now();

    // --- 8 claimer workers (production = adaptive 2..8) ---
    // Each tightly loops the picker. On a successful claim it marks the chunk
    // sent (mirrors record_upload_success after the slow S3 PUT) so the queue
    // keeps draining, then loops immediately to maximise contention.
    let mut workers = Vec::new();
    for wi in 0..8 {
        let ops = ops.clone();
        let pool = pool.clone();
        let busy_hits = Arc::clone(&busy_hits);
        let slow_writer_busy = Arc::clone(&slow_writer_busy);
        let busy_details = Arc::clone(&busy_details);
        let other_errors = Arc::clone(&other_errors);
        let claims = Arc::clone(&claims);
        let seeded_ids = Arc::clone(&seeded_ids);
        let seeded_claimed = Arc::clone(&seeded_claimed);
        workers.push(tokio::spawn(async move {
            while seeded_claimed.load(Ordering::SeqCst) < SEED {
                let now_ms = chrono::Utc::now().timestamp_millis();
                let pick_started = Instant::now();
                ops.set(wi, "pick");
                let picked = db::pick_next_uploadable_chunk(&pool, now_ms).await;
                ops.clear(wi);
                match picked {
                    Ok(Some(chunk)) => {
                        // Count this claim. A correct picker claims each id
                        // exactly once across all workers.
                        {
                            let mut map = claims.lock().await;
                            *map.entry(chunk.id).or_insert(0) += 1;
                        }
                        if seeded_ids.contains(&chunk.id) {
                            seeded_claimed.fetch_add(1, Ordering::SeqCst);
                        }
                        // Mark sent so the row leaves the eligible set. This is
                        // a real production write (execute(pool) UPDATE), so a
                        // BUSY here is ALSO part of the storm the fix must
                        // eliminate — count it into busy_hits, don't swallow it.
                        let mark_started = Instant::now();
                        ops.set(wi, "mark");
                        let marked = db::record_upload_success(
                            &pool,
                            chunk.id,
                            chrono::Utc::now().timestamp_millis(),
                            1,
                        )
                        .await;
                        ops.clear(wi);
                        if let Err(e) = marked {
                            if is_sqlite_busy(&e) {
                                let storm = is_storm_busy(mark_started.elapsed());
                                let counter = if storm { &busy_hits } else { &slow_writer_busy };
                                counter.fetch_add(1, Ordering::Relaxed);
                                note_busy(&busy_details, storm, "mark", mark_started, &e);
                            } else {
                                other_errors.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                    Ok(None) => {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    Err(e) => {
                        if is_sqlite_busy(&e) {
                            let storm = is_storm_busy(pick_started.elapsed());
                            let counter = if storm { &busy_hits } else { &slow_writer_busy };
                            counter.fetch_add(1, Ordering::Relaxed);
                            note_busy(&busy_details, storm, "pick", pick_started, &e);
                        } else {
                            other_errors.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            }
            ops.set(wi, "exited");
        }));
    }

    // --- 2 committer tasks: the EXACT production write mix ---
    // chunk INSERT (insert_chunk) + audit batch (audit::insert_batch, its own
    // BEGIN tx) + update_received_bytes -- the three concurrent committers
    // that held the write lock during the live event and forced the deferred
    // read->write picker into SQLITE_BUSY_SNAPSHOT.
    let mut committers = Vec::new();
    for w in 0..2 {
        let ops = ops.clone();
        let slot = 8 + w;
        let pool = pool.clone();
        let ws_tx = ws_tx.clone();
        let workers_done = Arc::clone(&workers_done);
        let committer_ok_rounds = Arc::clone(&committer_ok_rounds);
        committers.push(tokio::spawn(async move {
            let mut n = 0i64;
            while !workers_done.load(Ordering::SeqCst) {
                // 1) chunk INSERT — same statement the inpoint chunker runs.
                ops.set(slot, "insert_chunk");
                let inserted = db::insert_chunk(
                    &pool,
                    event_id,
                    &format!("/tmp/live{w}-{n}.bin"),
                    1024,
                    "cafebabe",
                    1000,
                )
                .await;

                // 2) audit batch — its own pool.begin() tx (write lock).
                let rows = vec![AuditRow {
                    severity: Severity::Info,
                    source: Source::Uploader,
                    event_id: Some(event_id),
                    instance_id: None,
                    endpoint: None,
                    action: Action::RtmpConnected,
                    detail: serde_json::json!({"w": w, "n": n}),
                    ts_override: None,
                }];
                ops.set(slot, "audit_batch");
                let audited = db::audit::insert_batch(&pool, &rows, &ws_tx).await;

                // 3) received-bytes bump — UPDATE on streaming_events.
                ops.set(slot, "received_bytes");
                let bumped = db::update_received_bytes(&pool, event_id, 1024).await;
                ops.clear(slot);

                n += 1;
                if inserted.is_ok() && audited.is_ok() && bumped.is_ok() {
                    committer_ok_rounds.fetch_add(1, Ordering::Relaxed);
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            ops.set(slot, "exited");
        }));
    }

    // The progress watch covers the WHOLE claim phase, so it also trips when a
    // single pick (or commit) never returns, not only when the worker loop
    // stops claiming. On a trip, abort every task so the test fails fast
    // instead of leaving them running against the pool.
    let abort_handles: Vec<_> = workers
        .iter()
        .chain(committers.iter())
        .map(|h| h.abort_handle())
        .collect();
    let phase = async {
        for h in workers {
            h.await.expect("claimer worker panicked");
        }
        workers_done.store(true, Ordering::SeqCst);
        for h in committers {
            h.await.expect("committer task panicked");
        }
    };
    tokio::pin!(phase);
    let mut watch = ProgressWatch::new();
    let mut tick = tokio::time::interval(Duration::from_millis(250));
    // The longest gap between two watchdog ticks. Ticks are due every 250 ms,
    // so a gap of many seconds means the whole process did not run (a frozen
    // runner), not that one task hung while the others ran.
    let mut last_tick = Instant::now();
    let mut max_tick_gap = Duration::ZERO;
    let cap_hit = loop {
        tokio::select! {
            _ = &mut phase => break false,
            _ = tick.tick() => {
                max_tick_gap = max_tick_gap.max(last_tick.elapsed());
                last_tick = Instant::now();
                if watch.hung(seeded_claimed.load(Ordering::SeqCst), started.elapsed()) {
                    break true;
                }
            }
        }
    };
    let elapsed = started.elapsed();
    let last_claim_at = watch.since;
    let ops_report = ops.report();
    if cap_hit {
        for h in &abort_handles {
            h.abort();
        }
    }

    let busy = busy_hits.load(Ordering::Relaxed);
    let slow_busy = slow_writer_busy.load(Ordering::Relaxed);
    let other = other_errors.load(Ordering::Relaxed);
    let rounds = committer_ok_rounds.load(Ordering::Relaxed);
    let seeded_done = seeded_claimed.load(Ordering::SeqCst);
    let map = claims.lock().await;
    let total_claims: u32 = map.values().copied().sum();
    let mut missing: Vec<i64> = seeded_ids
        .iter()
        .filter(|id| !map.contains_key(*id))
        .copied()
        .collect();
    missing.sort_unstable();
    println!(
        "uploader_busy_stress: {seeded_done}/{SEED} seeded chunks claimed, \
         {total_claims} claims in total (incl. committer-inserted), \
         {busy} storm BUSY, {slow_busy} BUSY after a full busy_timeout (slow writer), \
         {other} other claim/mark errors, {rounds} committer rounds ok, \
         elapsed {elapsed:?} (seed {seed_elapsed:?}, last seeded claim at {last_claim_at:?}), \
         longest watchdog tick gap {max_tick_gap:?}, tasks at the end: {ops_report}"
    );

    // Liveness: a distinct message, so a hang is never mistaken for the BUSY
    // storm or for a lost row. It carries those counts too, because a stranded
    // seeded row or a BUSY storm can also keep the workers from finishing.
    assert!(
        !cap_hit,
        "claim phase stalled: {seeded_done}/{SEED} seeded chunks claimed, the last \
         at {last_claim_at:?}, then nothing for {STALL_LIMIT:?} (phase ran \
         {elapsed:?}, seeding took {seed_elapsed:?}) — the picker or a committer \
         hung or deadlocked. {busy} storm BUSY, {slow_busy} slow-writer BUSY, {other} other \
         claim/mark errors, {} seeded ids \
         never claimed (first: {:?}). Longest watchdog tick gap {max_tick_gap:?} \
         (seconds = the whole process stood still). Tasks at the trip: {ops_report}",
        missing.len(),
        &missing[..missing.len().min(10)]
    );

    let busy_text = busy_details.lock().unwrap().join(" | ");
    if !busy_text.is_empty() {
        println!("uploader_busy_stress: BUSY details: {busy_text}");
    }

    // ZERO tolerance: the storm is the bug. The fix (single atomic claim
    // statement) eliminates both the read snapshot (517) and the read->write
    // window (5). Any immediate BUSY escaping to the app layer is a
    // regression. A BUSY after a full busy_timeout wait is a writer that held
    // the lock that long (is_storm_busy), checked against the cap below.
    assert_eq!(
        busy, 0,
        "picker surfaced {busy} immediate SQLITE_BUSY/BUSY_SNAPSHOT errors under \
         the production write mix — the #256 storm is back (deferred read->write \
         picker, or busy_timeout failing to cover 517). Details: {busy_text}"
    );

    assert!(
        slow_busy <= SLOW_BUSY_CAP,
        "{slow_busy} BUSY after a full busy_timeout (cap {SLOW_BUSY_CAP}): the write \
         lock was held past 5 s again and again (a long transaction, an await \
         inside one?). Details: {busy_text}"
    );

    // The write mix must really have run while the workers claimed; otherwise
    // the zero-BUSY result above proves nothing about contention.
    assert!(
        rounds > 0,
        "the committer write mix completed no successful round during the \
         claim phase"
    );

    // Correctness: every claimed chunk was claimed EXACTLY once. A picker that
    // races the claim could hand the same id to two workers (double-upload) or
    // skip rows; the atomic claim guarantees one winner per row.
    let double_claims: Vec<(i64, u32)> = map
        .iter()
        .filter(|(_, count)| **count > 1)
        .map(|(id, count)| (*id, *count))
        .collect();
    assert!(
        double_claims.is_empty(),
        "chunks claimed more than once (double-upload): {double_claims:?}"
    );

    // Completeness: the run is count-based, so on any runner speed ALL seeded
    // chunks were drained by 8 workers racing one another under the committer
    // mix. That is what makes the zero-double-claim result above a real claim
    // race and not a vacuous, under-contended run.
    assert!(
        missing.is_empty(),
        "{} of {SEED} seeded chunks were never claimed (lost rows): {missing:?}",
        missing.len()
    );
    assert_eq!(
        seeded_done, SEED,
        "seeded-claim counter is {seeded_done}, expected exactly {SEED}"
    );
}

#[test]
fn only_an_immediate_busy_is_the_storm() {
    assert!(is_storm_busy(Duration::from_millis(3)));
    assert!(is_storm_busy(Duration::from_millis(4499)));
    assert!(!is_storm_busy(Duration::from_millis(4500)));
    assert!(!is_storm_busy(Duration::from_millis(5426)));
}

#[test]
fn a_drain_that_keeps_progressing_past_a_minute_is_not_hung() {
    // Dev run 48857541373: all 800 claimed, 0 errors, yet a 60 s total cap
    // fired. A slow drain that keeps claiming must never count as a hang.
    let mut w = ProgressWatch::new();
    for step in 1..=24usize {
        let now = Duration::from_secs(5 * step as u64);
        assert!(!w.hung(step, now), "progressing drain flagged at {now:?}");
    }
}

#[test]
fn no_new_claim_for_the_stall_limit_is_hung() {
    let mut w = ProgressWatch::new();
    assert!(!w.hung(5, Duration::from_secs(1)));
    assert!(!w.hung(5, Duration::from_millis(30_999)));
    assert!(
        w.hung(5, Duration::from_secs(31)),
        "exactly STALL_LIMIT quiet"
    );
}

#[test]
fn a_phase_that_never_finishes_after_the_last_claim_is_hung() {
    // Every seeded chunk claimed at 2 s, then a worker or committer never
    // returns: the count stops moving, so the watch trips 30 s later.
    let mut w = ProgressWatch::new();
    assert!(!w.hung(800, Duration::from_secs(2)));
    assert!(!w.hung(800, Duration::from_secs(20)));
    assert!(w.hung(800, Duration::from_secs(32)));
}

#[test]
fn the_stall_report_names_each_tasks_current_call() {
    let ops = OpSlots::new(10);
    ops.set(3, "pick");
    ops.set(9, "exited");
    let report = ops.report();
    assert!(report.starts_with("w0 idle, "), "{report}");
    assert!(report.contains("w3 pick "), "{report}");
    assert!(report.contains("c1 exited "), "{report}");
    ops.clear(3);
    assert!(ops.report().contains("w3 idle"));
}
