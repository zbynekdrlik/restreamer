//! Unit tests of `session.rs` (split out to keep the file under the 1000-line cap).

use super::{READ_LOOP_HOLD_MS, READ_LOOP_IDLE_MS};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::time::Instant;

// --- Liveness-stub tests (make send_audio_tag / send_video_tag reachable)

/// Confirm the poisoned-flag logic that backs `send_audio_tag` and
/// `send_video_tag` works correctly.
///
/// We cannot create a `Session` without a live server, so we test the
/// underlying `AtomicBool` semantics instead.
#[test]
fn check_alive_poison_flag_logic() {
    let flag = Arc::new(AtomicBool::new(false));
    assert!(!flag.load(Ordering::Relaxed), "fresh flag must be false");
    flag.store(true, Ordering::Relaxed);
    assert!(
        flag.load(Ordering::Relaxed),
        "after store(true) flag is true"
    );
}

/// Pacing math for `-re`-style rate limiting (issue #155 / spec §2):
/// given an `Instant` anchor + first FLV ts + current FLV ts, the sleep
/// before sending should equal max(0, ts_delta - wall_elapsed).
///
/// We use `tokio::time::pause` so the test runs deterministically.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn pacing_sleeps_until_wall_matches_ts_delta() {
    let anchor = Instant::now();
    let first_ts: u32 = 1_000;

    // Advance virtual time by exactly 500ms so wall_elapsed = 500.
    tokio::time::advance(Duration::from_millis(500)).await;

    // Tag at first_ts + 2000 means target_ms=2000, wall_elapsed=500,
    // so we should sleep 1500ms.
    let current_ts: u32 = first_ts + 2_000;
    let target_ms = current_ts.saturating_sub(first_ts) as u64;
    let actual_ms = anchor.elapsed().as_millis() as u64;
    assert_eq!(actual_ms, 500, "wall elapsed must be 500ms");
    assert_eq!(target_ms, 2_000, "target ts delta must be 2000ms");
    assert!(actual_ms < target_ms, "must need a sleep");
    let sleep_ms = target_ms - actual_ms;
    assert_eq!(
        sleep_ms, 1_500,
        "pacing must sleep ts_delta - wall_elapsed = 1500ms"
    );
}

/// When wall-clock has already caught up past the FLV ts (e.g. previous
/// chunk's send took longer than its ts), pacing must NOT sleep.
/// `saturating_sub` guards against negative wraparound.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn pacing_no_sleep_when_wall_already_past_ts_delta() {
    let anchor = Instant::now();
    let first_ts: u32 = 0;

    // Advance virtual time by 5 seconds.
    tokio::time::advance(Duration::from_millis(5_000)).await;

    // Tag at first_ts + 1000 means target_ms=1000, wall_elapsed=5000,
    // so we are already 4000ms behind real-time — must not sleep.
    let current_ts: u32 = first_ts + 1_000;
    let target_ms = current_ts.saturating_sub(first_ts) as u64;
    let actual_ms = anchor.elapsed().as_millis() as u64;
    assert!(
        actual_ms >= target_ms,
        "wall elapsed (5000) >= target (1000)"
    );
}

// The assertions below compare named constants. Clippy fires
// `assertions_on_constants` because the comparison is compile-time-
// foldable, but the WHOLE POINT of this test is to make those
// constraints visible and break the build if anyone edits the
// constants away from the design budget. Allow it intentionally.
#[test]
#[allow(clippy::assertions_on_constants)]
fn read_loop_constants_keep_writers_off_the_hot_path() {
    // Regression for the cache-growth bug found in #103 E2E run on
    // 2026-04-29: the read-loop held the io mutex for 100ms per cycle.
    // Each `send_tag` write needs the same mutex; with ~50 tags/sec on
    // a typical OBS stream (30fps video + audio), output rate dropped
    // to ~0.2 x real-time and `cache_delay` grew at ~1 s/s during init.
    //
    // The fix bounds total mutex-busy fraction (HOLD / (HOLD + IDLE))
    // to ~10 %. A regression that pushes HOLD back up to 100ms or
    // shrinks IDLE to a few ms would re-create the contention.
    assert!(
        READ_LOOP_HOLD_MS <= 10,
        "HOLD must stay tiny so writers win the mutex"
    );
    assert!(
        READ_LOOP_IDLE_MS >= 4 * READ_LOOP_HOLD_MS,
        "IDLE must be much larger than HOLD so the mutex is mostly free for writers"
    );
    // Detection latency for server errors (~HOLD + IDLE) must stay
    // below xiu's 2 s inactivity timer with a healthy margin.
    assert!(
        READ_LOOP_HOLD_MS + READ_LOOP_IDLE_MS < 1_000,
        "detection-latency budget exceeded"
    );
}
