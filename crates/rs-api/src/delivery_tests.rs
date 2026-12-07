//! Tests for DeliveryOrchestrator.

use rs_core::config::Config;
use rs_core::db;

use crate::delivery::{DeliveryOrchestrator, is_delivery_active};

#[test]
fn is_delivery_active_true_for_live_states() {
    assert!(is_delivery_active("booting"));
    assert!(is_delivery_active("initializing"));
    assert!(is_delivery_active("delivering"));
    // Back-compat for older DB rows that used the flat "running" state.
    assert!(is_delivery_active("running"));
}

#[test]
fn is_delivery_active_false_for_pre_boot_and_post_death_states() {
    assert!(!is_delivery_active("creating"));
    assert!(!is_delivery_active("stopping"));
    assert!(!is_delivery_active("deleted"));
    assert!(!is_delivery_active("failed"));
    assert!(!is_delivery_active(""));
    assert!(!is_delivery_active("unknown-future-state"));
}

#[tokio::test]
async fn orchestrator_none_without_token() {
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    let config = Config::for_testing();
    assert!(DeliveryOrchestrator::new(pool, config).is_none());
}

#[tokio::test]
async fn orchestrator_some_with_token() {
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    let mut config = Config::for_testing();
    config.hetzner.api_token = "test-token".to_string();
    assert!(DeliveryOrchestrator::new(pool, config).is_some());
}

/// A stopped delivery forgets its event's cached endpoint configs, and only
/// that event's.
#[tokio::test]
async fn forget_endpoint_fast_cache_drops_only_that_event() {
    let pool = db::create_memory_pool().await.unwrap();
    let mut config = Config::for_testing();
    config.hetzner.api_token = "test-token".to_string();
    let orch = DeliveryOrchestrator::new(pool, config).unwrap();
    {
        let mut cache = orch.endpoint_fast_cache_lock().await;
        for event_id in [1, 2] {
            cache.insert(event_id, [("yt".to_string(), true)].into());
        }
    }

    orch.forget_endpoint_fast_cache(1).await;

    let cache = orch.endpoint_fast_cache_lock().await;
    assert!(
        !cache.contains_key(&1),
        "the stopped event's configs stayed"
    );
    assert!(
        cache.contains_key(&2),
        "another event's configs were dropped"
    );
}

#[tokio::test]
async fn stop_delivery_noop_when_no_instance() {
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    let mut config = Config::for_testing();
    config.hetzner.api_token = "test-token".to_string();
    let orch = DeliveryOrchestrator::new(pool, config).unwrap();

    // Should not error when no instance exists
    orch.stop_delivery(999).await.unwrap();
}

#[tokio::test]
async fn get_delivery_status_no_instance() {
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    let mut config = Config::for_testing();
    config.hetzner.api_token = "test-token".to_string();
    let orch = DeliveryOrchestrator::new(pool, config).unwrap();

    let status = orch.get_delivery_status(999).await.unwrap();
    assert!(status.instance.is_none());
    assert!(!status.server_ready);
    assert!(status.endpoints.is_empty());
}

/// Regression for #288: when the delivery instance is ACTIVE but the VPS
/// `/api/status` poll fails (unreachable / non-2xx / timeout), `poll_delivery_metrics`
/// must return Err so the status loop's Err arm PRESERVES the last-known
/// dashboard endpoints. Before the fix it returned Ok with an empty endpoint
/// list — which `lib.rs` turns into gray `Pending` placeholders (and caches
/// them), dropping the calm "rescue live" outage banner at exactly the moment
/// the VPS is busy running rescue and its status endpoint hiccups.
#[tokio::test]
async fn poll_delivery_metrics_errs_when_active_instance_vps_poll_fails() {
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();

    let event_id = db::create_streaming_event(&pool, "rescue-evt")
        .await
        .unwrap();
    // 127.0.0.1:8000 with nothing listening => connection refused (fast fail),
    // exactly the "VPS /api/status unreachable during an outage" case (#288).
    let inst_id = db::create_delivery_instance(
        &pool,
        1,
        "rescue-inst",
        "127.0.0.1",
        "cx22",
        Some(event_id),
        "tok",
    )
    .await
    .unwrap();
    // The VPS is up and rescuing; only its status endpoint is transiently down.
    db::update_delivery_instance_status(&pool, inst_id, "delivering")
        .await
        .unwrap();

    let mut config = Config::for_testing();
    config.hetzner.api_token = "test-token".to_string();
    let orch = DeliveryOrchestrator::new(pool, config).unwrap();

    // A failed poll for an ACTIVE instance must surface as Err (preserve
    // last-known), NOT Ok(empty) which would gray the dashboard to Pending.
    let result = orch.poll_delivery_metrics(event_id).await;
    assert!(
        result.is_err(),
        "active instance + failed VPS poll must Err (preserve last-known), got Ok"
    );
}

#[tokio::test]
async fn poll_delivery_metrics_ok_when_booting_instance_not_yet_reachable() {
    // Review finding on #288 (v0.29.1 batch): `is_delivery_active` also
    // covers "booting"/"initializing" -- the normal first 60+ seconds of
    // EVERY delivery start, during which the VPS's HTTP server on :8000
    // legitimately isn't answering yet. There is no "last-known" endpoint
    // data to preserve at this point (no poll has ever succeeded for this
    // instance) -- bailing here froze the dashboard on stale/none data for
    // every routine delivery start, not just a rare mid-outage hiccup.
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();

    let event_id = db::create_streaming_event(&pool, "boot-evt").await.unwrap();
    let inst_id = db::create_delivery_instance(
        &pool,
        1,
        "boot-inst",
        "127.0.0.1",
        "cx22",
        Some(event_id),
        "tok",
    )
    .await
    .unwrap();
    // Instance is still booting -- the VPS's :8000 HTTP server is not up
    // yet, so 127.0.0.1:8000 (nothing listening) fails exactly like it
    // would against a real not-yet-ready VPS.
    db::update_delivery_instance_status(&pool, inst_id, "booting")
        .await
        .unwrap();

    let mut config = Config::for_testing();
    config.hetzner.api_token = "test-token".to_string();
    let orch = DeliveryOrchestrator::new(pool, config).unwrap();

    // A failed poll during the normal boot window must NOT bail -- there is
    // nothing "last-known" to preserve yet, so the old Ok(empty) -> Pending
    // placeholder behavior is correct here.
    let result = orch.poll_delivery_metrics(event_id).await;
    assert!(
        result.is_ok(),
        "booting instance + unreachable VPS must Ok(empty) (no last-known data yet), got Err: {:?}",
        result.err()
    );
}

// compute_start_chunk_id tests removed — function reverted (broke VPS creation
// when chunks are cleared on restart). Cache init fix needs proper redesign.

#[tokio::test]
async fn restart_history_loads_from_db_newest_first() {
    use crate::delivery::load_restart_history_from_db;
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();

    let event_id = db::create_streaming_event(&pool, "rh-evt").await.unwrap();
    let inst_id = db::create_delivery_instance(
        &pool,
        1,
        "rh-inst",
        "192.0.2.1",
        "cx22",
        Some(event_id),
        "tok",
    )
    .await
    .unwrap();

    // Two rows, oldest first inserted.
    sqlx::query(
        "INSERT INTO delivery_restart_log (instance_id, event_id, alias, timestamp_ms, chunk_id, lifetime_secs, reason, backoff_secs, stderr_tail)
         VALUES (?1, ?2, 'yt1', ?3, 100, 300, 'youtube_rtmp_closed', 30,
         'size= 1kB time=00:00:00 bitrate=1kbits/s\n[aost] Error submitting a packet to the muxer: Broken pipe')"
    ).bind(inst_id).bind(event_id).bind(1000_i64).execute(&pool).await.unwrap();
    sqlx::query(
        "INSERT INTO delivery_restart_log (instance_id, event_id, alias, timestamp_ms, chunk_id, lifetime_secs, reason, backoff_secs, stderr_tail)
         VALUES (?1, ?2, 'yt1', ?3, 200, 200, 'youtube_rtmp_closed', 60, '')"
    ).bind(inst_id).bind(event_id).bind(2000_i64).execute(&pool).await.unwrap();

    let rows = load_restart_history_from_db(&pool, inst_id, "yt1", 10).await;
    assert_eq!(rows.len(), 2);
    // Newest first (timestamp_ms=2000 → chunk_id=200).
    assert_eq!(rows[0].chunk_id, 200);
    assert_eq!(rows[0].timestamp_ms, 2000);
    assert_eq!(rows[0].reason, "youtube_rtmp_closed");
    assert_eq!(rows[0].backoff_secs, 60);

    // Second-newest carries stderr_tail and a parsed last-error line.
    assert_eq!(rows[1].chunk_id, 100);
    assert!(
        rows[1]
            .stderr_tail
            .as_deref()
            .unwrap()
            .contains("Broken pipe")
    );
    let line = rows[1].stderr_last_error_line.as_deref().unwrap();
    assert!(line.contains("Broken pipe"));
    // The noisy "size=" progress line must be filtered out.
    assert!(!line.starts_with("size="));
}

#[tokio::test]
async fn restart_history_filter_by_alias_only_matches_alias_rows() {
    use crate::delivery::load_restart_history_from_db;
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();

    let event_id = db::create_streaming_event(&pool, "rh-evt2").await.unwrap();
    let inst_id = db::create_delivery_instance(
        &pool,
        2,
        "rh-inst2",
        "192.0.2.2",
        "cx22",
        Some(event_id),
        "tok",
    )
    .await
    .unwrap();

    for alias in ["yt1", "yt2"] {
        sqlx::query(
            "INSERT INTO delivery_restart_log (instance_id, event_id, alias, timestamp_ms, chunk_id, lifetime_secs, reason, backoff_secs, stderr_tail)
             VALUES (?1, ?2, ?3, ?4, 50, 100, 'stdin_closed', 10, NULL)"
        ).bind(inst_id).bind(event_id).bind(alias).bind(500_i64).execute(&pool).await.unwrap();
    }

    let rows = load_restart_history_from_db(&pool, inst_id, "yt1", 10).await;
    assert_eq!(rows.len(), 1);
    // The alias-specific row has no stderr, so no parsed last-error line either.
    assert!(rows[0].stderr_tail.is_none());
    assert!(rows[0].stderr_last_error_line.is_none());
}

#[test]
fn pick_last_error_line_inline_skips_progress_and_finds_broken_pipe() {
    use crate::delivery::pick_last_error_line_inline;
    let stderr = "ffmpeg version 6.1\n  built with gcc\n  configuration: --enable-gpl\nsize=  42kB time=00:00:01 bitrate=330kbits/s\n[aost] Error submitting a packet to the muxer: Broken pipe\nsize=  45kB time=00:00:02 bitrate=300kbits/s";
    let line = pick_last_error_line_inline(stderr).unwrap();
    assert!(line.contains("Broken pipe"));
    assert!(!line.starts_with("size="));
}

#[test]
fn pick_last_error_line_inline_returns_none_when_only_progress() {
    use crate::delivery::pick_last_error_line_inline;
    let stderr = "size=  42kB time=00:00:01 bitrate=330kbits/s\nframe=    2 fps=1.0 q=-1.0";
    assert!(pick_last_error_line_inline(stderr).is_none());
}

// --- wipe_event_s3_chunks tests (#174 review v2) ---
//
// Use EventChunkWiper trait + wipe_event_s3_chunks_with seam to mock the
// S3 backend. Tests verify actual call semantics with no network I/O.

struct MockWiper {
    captured_prefix: std::sync::Mutex<Option<String>>,
    /// Cutoffs the wipe passed to delete and count (#442).
    captured_cutoffs: std::sync::Mutex<Vec<chrono::DateTime<chrono::Utc>>>,
    result: Result<u64, String>,
    /// Objects reported as REMAINING under the prefix after the delete (#285
    /// post-wipe verify). Default 0 = the delete emptied the prefix.
    remaining: Result<u64, String>,
}

impl MockWiper {
    fn ok(count: u64) -> Self {
        Self {
            captured_prefix: std::sync::Mutex::new(None),
            captured_cutoffs: std::sync::Mutex::new(Vec::new()),
            result: Ok(count),
            remaining: Ok(0),
        }
    }
    fn err(msg: &str) -> Self {
        Self {
            captured_prefix: std::sync::Mutex::new(None),
            captured_cutoffs: std::sync::Mutex::new(Vec::new()),
            result: Err(msg.to_string()),
            remaining: Ok(0),
        }
    }
    /// Simulate a delete that LEAVES `n` objects behind (partial wipe / fossil /
    /// eventual consistency) — the case the #285 guard must reject.
    fn with_remaining(mut self, n: u64) -> Self {
        self.remaining = Ok(n);
        self
    }
    fn last_prefix(&self) -> Option<String> {
        self.captured_prefix.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl crate::delivery::EventChunkWiper for MockWiper {
    async fn delete_event_chunks(
        &self,
        event_prefix: &str,
        cutoff: chrono::DateTime<chrono::Utc>,
    ) -> Result<u64, String> {
        *self.captured_prefix.lock().unwrap() = Some(event_prefix.to_string());
        self.captured_cutoffs.lock().unwrap().push(cutoff);
        self.result.clone()
    }
    async fn count_event_chunks(
        &self,
        _event_prefix: &str,
        cutoff: chrono::DateTime<chrono::Utc>,
    ) -> Result<u64, String> {
        self.captured_cutoffs.lock().unwrap().push(cutoff);
        self.remaining.clone()
    }
}

#[tokio::test]
async fn wipe_calls_delete_with_correct_prefix_and_returns_count() {
    use crate::delivery::wipe_event_s3_chunks_with;
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    let event_id = db::upsert_streaming_event(&pool, "evt-positive")
        .await
        .unwrap();
    let cfg = Config {
        client_uuid: "uuid-abc".into(),
        ..Config::default()
    };
    let mock = MockWiper::ok(42);
    let res = wipe_event_s3_chunks_with(&pool, &cfg, event_id, &mock).await;
    assert_eq!(res, Ok(42));
    assert_eq!(mock.last_prefix().as_deref(), Some("uuid-abc/evt-positive"));
}

#[tokio::test]
async fn wipe_returns_err_when_event_missing() {
    use crate::delivery::wipe_event_s3_chunks_with;
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    let mock = MockWiper::ok(0);
    let res = wipe_event_s3_chunks_with(&pool, &Config::default(), 999, &mock).await;
    assert!(matches!(res, Err(ref s) if s.contains("no streaming event")));
    assert!(mock.last_prefix().is_none());
}

#[tokio::test]
async fn wipe_propagates_backend_error() {
    use crate::delivery::wipe_event_s3_chunks_with;
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    let event_id = db::upsert_streaming_event(&pool, "evt-err").await.unwrap();
    let mock = MockWiper::err("boom");
    let res = wipe_event_s3_chunks_with(&pool, &Config::default(), event_id, &mock).await;
    assert!(matches!(res, Err(ref s) if s.contains("boom")));
}

// --- #285 app-side wipe-safety guard (RED) ---
//
// A successful delete that LEAVES objects behind (partial wipe, concurrent
// fossil, eventual consistency) must FAIL the wipe so `start_delivery` aborts
// LOUDLY instead of silently streaming stale/last-session chunks. Before the
// guard, `wipe_event_s3_chunks_with` returns Ok(deleted) with no verify.
#[tokio::test]
async fn wipe_fails_loudly_when_prefix_dirty_after_delete() {
    use crate::delivery::wipe_event_s3_chunks_with;
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    let event_id = db::upsert_streaming_event(&pool, "evt-dirty")
        .await
        .unwrap();
    // Delete reports success (10 removed) but 3 objects still remain.
    let mock = MockWiper::ok(10).with_remaining(3);
    let res = wipe_event_s3_chunks_with(&pool, &Config::default(), event_id, &mock).await;
    assert!(
        matches!(res, Err(ref s) if s.contains("not clean")),
        "dirty prefix must fail the wipe loudly, got {res:?}"
    );
}

// A verify that itself errors is a loud failure too (we cannot PROVE the prefix
// is clean, so delivery must not proceed).
#[tokio::test]
async fn wipe_fails_when_verify_errors() {
    use crate::delivery::wipe_event_s3_chunks_with;
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    let event_id = db::upsert_streaming_event(&pool, "evt-verify-err")
        .await
        .unwrap();
    let mut mock = MockWiper::ok(5);
    mock.remaining = Err("list failed".to_string());
    let res = wipe_event_s3_chunks_with(&pool, &Config::default(), event_id, &mock).await;
    assert!(
        matches!(res, Err(ref s) if s.contains("verify")),
        "a failed post-wipe verify must fail the wipe, got {res:?}"
    );
}

// The happy path still returns the deleted count when the prefix verifies clean.
#[tokio::test]
async fn wipe_ok_when_prefix_clean_after_delete() {
    use crate::delivery::wipe_event_s3_chunks_with;
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    let event_id = db::upsert_streaming_event(&pool, "evt-clean")
        .await
        .unwrap();
    let mock = MockWiper::ok(7); // remaining defaults to 0 (clean)
    let res = wipe_event_s3_chunks_with(&pool, &Config::default(), event_id, &mock).await;
    assert_eq!(res, Ok(7));
}

// --- #442: one cutoff, taken when the wipe starts, for delete AND count ---
//
// On 2.12.2026 a 22 s wipe let a live chunk of the starting session land, and
// the post-wipe count refused the start. The wipe must hand the S3 side ONE
// cutoff taken before the delete, so both calls ignore the starting session.
#[tokio::test]
async fn wipe_passes_one_cutoff_taken_at_wipe_start_to_delete_and_count() {
    use crate::delivery::wipe_event_s3_chunks_with;
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    let event_id = db::upsert_streaming_event(&pool, "evt-cutoff")
        .await
        .unwrap();
    let before = chrono::Utc::now();
    let mock = MockWiper::ok(3);
    let res = wipe_event_s3_chunks_with(&pool, &Config::default(), event_id, &mock).await;
    let after = chrono::Utc::now();
    assert_eq!(res, Ok(3));
    let cutoffs = mock.captured_cutoffs.lock().unwrap().clone();
    assert_eq!(cutoffs.len(), 2, "delete and count each get the cutoff");
    assert_eq!(cutoffs[0], cutoffs[1], "delete and count share one cutoff");
    assert!(
        cutoffs[0] >= before && cutoffs[0] <= after,
        "cutoff must be the wipe start time, got {} (window {before}..{after})",
        cutoffs[0]
    );
}
