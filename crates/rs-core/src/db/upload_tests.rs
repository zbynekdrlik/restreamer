use crate::db::{self, insert_chunk, set_chunk_sent, upsert_streaming_event};

#[tokio::test]
async fn reset_orphaned_in_process_clears_abandoned_claims() {
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    db::upsert_client_profile(&pool, "test-uuid").await.unwrap();
    let event_id = db::upsert_streaming_event(&pool, "evt").await.unwrap();

    // Simulate three rows: sent (leave alone), orphaned (in_process=1, sent=0),
    // perma-failed (in_process=1 but failed_permanently=1 — leave alone).
    let c_sent = db::insert_chunk(&pool, event_id, "/tmp/s", 100, "m", 2000)
        .await
        .unwrap();
    let c_orphan = db::insert_chunk(&pool, event_id, "/tmp/o", 100, "m", 2000)
        .await
        .unwrap();
    let c_perma = db::insert_chunk(&pool, event_id, "/tmp/p", 100, "m", 2000)
        .await
        .unwrap();

    db::record_upload_success(&pool, c_sent, 1, 50)
        .await
        .unwrap();
    sqlx::query("UPDATE chunk_records SET in_process = 1 WHERE id = ?1")
        .bind(c_orphan)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE chunk_records SET in_process = 1, upload_failed_permanently = 1 WHERE id = ?1",
    )
    .bind(c_perma)
    .execute(&pool)
    .await
    .unwrap();

    let reset = db::reset_orphaned_in_process(&pool).await.unwrap();
    assert_eq!(reset, 1, "exactly one orphaned row should be reset");

    // Verify state: c_orphan is now eligible (in_process=0), c_perma stays claimed,
    // c_sent stays sent.
    let orphan_row: (i64, i64, i64) = sqlx::query_as(
        "SELECT sent, in_process, upload_failed_permanently FROM chunk_records WHERE id = ?1",
    )
    .bind(c_orphan)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(orphan_row, (0, 0, 0));

    let perma_row: (i64, i64, i64) = sqlx::query_as(
        "SELECT sent, in_process, upload_failed_permanently FROM chunk_records WHERE id = ?1",
    )
    .bind(c_perma)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        perma_row,
        (0, 1, 1),
        "permanently-failed rows keep their claim flag"
    );
}

async fn setup_db() -> sqlx::sqlite::SqlitePool {
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    pool
}

#[tokio::test]
async fn migration_v17_adds_upload_telemetry_columns() {
    let pool = setup_db().await;

    // All seven upload telemetry columns must exist after migrations run.
    sqlx::query(
        "SELECT upload_attempts, upload_first_attempt_at, upload_completed_at, \
         upload_duration_ms, upload_last_error, upload_next_retry_at, \
         upload_failed_permanently FROM chunk_records LIMIT 1",
    )
    .fetch_optional(&pool)
    .await
    .expect("upload telemetry columns must exist on chunk_records");

    // The upload-queue index must exist.
    let row = sqlx::query(
        "SELECT name FROM sqlite_master WHERE type='index' AND name='idx_chunks_upload_queue'",
    )
    .fetch_optional(&pool)
    .await
    .expect("sqlite_master query must succeed");

    assert!(
        row.is_some(),
        "idx_chunks_upload_queue index must exist after V17 migration"
    );
}

#[tokio::test]
async fn chunk_record_round_trips_upload_columns() {
    let pool = setup_db().await;
    db::upsert_client_profile(&pool, "test-uuid").await.unwrap();

    let event_id = db::upsert_streaming_event(&pool, "evt-1").await.unwrap();

    let chunk_id = db::insert_chunk(&pool, event_id, "/tmp/f.bin", 100_000, "md5xxxx", 2000)
        .await
        .unwrap();

    db::record_upload_attempt(&pool, chunk_id, 1735829023000)
        .await
        .unwrap();
    db::record_upload_failure(&pool, chunk_id, "timeout", 1735829024000, 1200)
        .await
        .unwrap();

    let chunks = db::get_unsent_chunks(&pool, 10).await.unwrap();
    let c = chunks
        .iter()
        .find(|c| c.id == chunk_id)
        .expect("chunk should be queryable");
    assert_eq!(c.upload_attempts, 1);
    assert!(c.upload_first_attempt_at.is_some());
    assert_eq!(c.upload_last_error.as_deref(), Some("timeout"));
    assert_eq!(c.upload_duration_ms, Some(1200));
    assert!(c.upload_next_retry_at.is_some());
    assert!(!c.upload_failed_permanently);
}

#[tokio::test]
async fn picker_skips_chunks_before_retry_time_and_claims_atomically() {
    let pool = setup_db().await;
    db::upsert_client_profile(&pool, "test-uuid").await.unwrap();
    let event_id = db::upsert_streaming_event(&pool, "evt-1").await.unwrap();

    let c1 = db::insert_chunk(&pool, event_id, "/tmp/a", 100, "m", 2000)
        .await
        .unwrap();
    let c2 = db::insert_chunk(&pool, event_id, "/tmp/b", 100, "m2", 2000)
        .await
        .unwrap();

    // c1 has retry scheduled in the future, c2 is eligible now
    db::record_upload_failure(&pool, c1, "timeout", 9_999_999_999_999, 500)
        .await
        .unwrap();

    let now_ms = 1_735_000_000_000_i64;
    let picked = db::pick_next_uploadable_chunk(&pool, now_ms).await.unwrap();
    assert_eq!(
        picked.as_ref().map(|c| c.id),
        Some(c2),
        "should pick eligible one"
    );
    // After pick, c2 is in_process=true
    let in_proc: (i64,) = sqlx::query_as("SELECT in_process FROM chunk_records WHERE id = ?1")
        .bind(c2)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(in_proc.0, 1, "picked chunk must be marked in_process");

    // A second pick returns None (c1 still in future, c2 claimed)
    let again = db::pick_next_uploadable_chunk(&pool, now_ms).await.unwrap();
    assert!(again.is_none(), "no other chunk is eligible");

    // Advancing the clock past c1's retry time lets picker claim it
    let later = 10_000_000_000_000_i64;
    let picked2 = db::pick_next_uploadable_chunk(&pool, later).await.unwrap();
    assert_eq!(picked2.as_ref().map(|c| c.id), Some(c1));
}

#[tokio::test]
async fn picker_skips_permanently_failed() {
    let pool = setup_db().await;
    db::upsert_client_profile(&pool, "test-uuid").await.unwrap();
    let event_id = db::upsert_streaming_event(&pool, "evt-1").await.unwrap();
    let c = db::insert_chunk(&pool, event_id, "/tmp/a", 100, "m", 2000)
        .await
        .unwrap();
    db::mark_upload_permanently_failed(&pool, c).await.unwrap();

    let picked = db::pick_next_uploadable_chunk(&pool, 1_000_000_000_000)
        .await
        .unwrap();
    assert!(
        picked.is_none(),
        "permanently-failed chunks must not be picked"
    );
}

#[tokio::test]
async fn list_recent_uploads_returns_status_transitions() {
    let pool = setup_db().await;
    let event_id = db::upsert_streaming_event(&pool, "evt-a").await.unwrap();

    let c1 = db::insert_chunk(&pool, event_id, "/tmp/a", 100, "m1", 2000)
        .await
        .unwrap();
    let c2 = db::insert_chunk(&pool, event_id, "/tmp/b", 200, "m2", 2000)
        .await
        .unwrap();
    let c3 = db::insert_chunk(&pool, event_id, "/tmp/c", 300, "m3", 2000)
        .await
        .unwrap();

    db::record_upload_success(&pool, c1, 123, 150)
        .await
        .unwrap();
    db::record_upload_failure(&pool, c2, "oops", 99_999_999_999_i64, 500)
        .await
        .unwrap();
    db::mark_upload_permanently_failed(&pool, c3).await.unwrap();

    let rows = db::list_recent_uploads(&pool, 10).await.unwrap();
    let by_id: std::collections::HashMap<i64, &crate::models::UploadChunkRow> =
        rows.iter().map(|r| (r.chunk_id, r)).collect();
    assert_eq!(by_id[&c1].status, "sent");
    assert_eq!(by_id[&c2].status, "retrying");
    assert_eq!(by_id[&c3].status, "failed");
    assert_eq!(by_id[&c2].last_error.as_deref(), Some("oops"));
    assert_eq!(by_id[&c1].event_identifier, "evt-a");
}

#[tokio::test]
async fn list_recent_uploads_classifies_pending_and_in_process() {
    let pool = setup_db().await;
    db::upsert_client_profile(&pool, "test-uuid").await.unwrap();
    let event_id = db::upsert_streaming_event(&pool, "evt-pending")
        .await
        .unwrap();

    // Brand-new chunk: sent=0, in_process=0, attempts=0 → "pending"
    let c_pending = db::insert_chunk(&pool, event_id, "/tmp/p", 100, "mpend", 2000)
        .await
        .unwrap();

    // Chunk in flight: attempts=0 but in_process=1 (worker claimed it atomically)
    let c_in_flight = db::insert_chunk(&pool, event_id, "/tmp/f", 100, "mflight", 2000)
        .await
        .unwrap();
    sqlx::query("UPDATE chunk_records SET in_process = 1 WHERE id = ?1")
        .bind(c_in_flight)
        .execute(&pool)
        .await
        .unwrap();

    // Chunk with attempts=1 but in_process=0 (failed, awaiting retry)
    let c_retry = db::insert_chunk(&pool, event_id, "/tmp/r", 100, "mretry", 2000)
        .await
        .unwrap();
    db::record_upload_attempt(&pool, c_retry, 1_000_000_000)
        .await
        .unwrap();
    db::record_upload_failure(&pool, c_retry, "oops", 9_999_999_999_999, 200)
        .await
        .unwrap();

    let rows = db::list_recent_uploads(&pool, 10).await.unwrap();
    let by_id: std::collections::HashMap<i64, &crate::models::UploadChunkRow> =
        rows.iter().map(|r| (r.chunk_id, r)).collect();
    assert_eq!(
        by_id[&c_pending].status, "pending",
        "brand-new chunk (sent=0, in_process=0, attempts=0) must be 'pending'"
    );
    assert_eq!(
        by_id[&c_in_flight].status, "retrying",
        "in_process=1 alone must flip to 'retrying'"
    );
    assert_eq!(
        by_id[&c_retry].status, "retrying",
        "attempts=1 with in_process=0 must be 'retrying'"
    );
}

#[tokio::test]
async fn list_recent_uploads_attempts_zero_is_pending_not_retrying() {
    // Specifically targets the `attempts > 0` mutation: if `>` became `>=`,
    // a chunk with attempts=0 would wrongly classify as 'retrying'.
    let pool = setup_db().await;
    db::upsert_client_profile(&pool, "test-uuid").await.unwrap();
    let event_id = db::upsert_streaming_event(&pool, "evt-boundary")
        .await
        .unwrap();
    let c = db::insert_chunk(&pool, event_id, "/tmp/x", 100, "mboundary", 2000)
        .await
        .unwrap();

    let rows = db::list_recent_uploads(&pool, 10).await.unwrap();
    let row = rows.iter().find(|r| r.chunk_id == c).unwrap();
    assert_eq!(
        row.status, "pending",
        "attempts=0 must be 'pending', not 'retrying'"
    );
    assert_eq!(row.attempts, 0);
}

#[tokio::test]
async fn list_recent_uploads_attempts_gt_zero_no_last_error_is_retrying() {
    // The condition is `in_proc == 1 || attempts > 0 || last_error.is_some()`.
    // A mutant changes `>` to `<` (attempts > 0 → attempts < 0).
    // This test has attempts=1 and last_error=NULL so only `attempts > 0` can
    // fire, proving the `>` comparison is tested independently of last_error.
    let pool = setup_db().await;
    db::upsert_client_profile(&pool, "test-uuid").await.unwrap();
    let event_id = db::upsert_streaming_event(&pool, "evt-gt-zero")
        .await
        .unwrap();
    let c = db::insert_chunk(&pool, event_id, "/tmp/gt", 100, "mgt", 2000)
        .await
        .unwrap();
    // Directly bump attempts without setting last_error (no record_upload_failure call)
    sqlx::query("UPDATE chunk_records SET upload_attempts = 1, in_process = 0 WHERE id = ?1")
        .bind(c)
        .execute(&pool)
        .await
        .unwrap();

    let rows = db::list_recent_uploads(&pool, 10).await.unwrap();
    let row = rows.iter().find(|r| r.chunk_id == c).unwrap();
    assert_eq!(
        row.status, "retrying",
        "attempts=1 with in_process=0 and no last_error must be 'retrying'"
    );
    assert_eq!(row.attempts, 1);
    assert!(
        row.last_error.is_none(),
        "last_error must be NULL so only attempts > 0 drives the classification"
    );
}

// --- cache metric raw value + compute_target_start_chunk tests ---

#[tokio::test]
async fn cache_duration_returns_raw_uncapped_value() {
    let pool = setup_db_for_start_chunk().await;
    let event_id = upsert_streaming_event(&pool, "cache-cap-test")
        .await
        .unwrap();

    // Insert 5 chunks with 1000ms each (5s total)
    let mut ids = Vec::new();
    for i in 1..=5 {
        let id = insert_chunk(
            &pool,
            event_id,
            &format!("/tmp/cap{i}.ts"),
            1000,
            &format!("md5cap{i}"),
            1000,
        )
        .await
        .unwrap();
        ids.push(id);
    }
    for &id in &ids {
        set_chunk_sent(&pool, id).await.unwrap();
    }

    // delivered_up_to=0 (warmup): raw 5.0s — NOT capped to a hardcoded target.
    // Per-event cache_delay overrides demand the raw measurement; UI clamps
    // for display.
    let dur = db::get_cache_duration_secs(&pool, event_id, 0)
        .await
        .unwrap();
    assert!(
        (dur - 5.0).abs() < 0.001,
        "expected raw 5.0 (uncapped), got {dur}"
    );

    // delivered_up_to=1 (VPS playing): raw 4.0s (chunks 2..5).
    let dur = db::get_cache_duration_secs(&pool, event_id, 1)
        .await
        .unwrap();
    assert!(
        (dur - 4.0).abs() < 0.001,
        "playing: expected 4.0 (uncapped), got {dur}"
    );
}

async fn setup_db_for_start_chunk() -> db::SqlitePool {
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    db::upsert_client_profile(&pool, "test-uuid").await.unwrap();
    pool
}

// `compute_target_start_chunk` returns `latest_sent_seq + 1` (strict
// live-edge). Callers must never see a historical chunk_id, regardless
// of duration_ms, target_ms, or chunk count. Tests below pin that
// invariant across the regression scenarios that motivated the rewrite.

#[tokio::test]
async fn compute_target_start_chunk_returns_one_on_empty_event() {
    let pool = setup_db_for_start_chunk().await;
    let event_id = upsert_streaming_event(&pool, "start-chunk-empty")
        .await
        .unwrap();

    let start = db::compute_target_start_chunk(&pool, event_id)
        .await
        .unwrap();
    assert_eq!(start, 1, "no sent chunks: must return 1 (next OBS chunk)");
}

#[tokio::test]
async fn compute_target_start_chunk_returns_latest_plus_one_with_chunks() {
    let pool = setup_db_for_start_chunk().await;
    let event_id = upsert_streaming_event(&pool, "start-chunk-latest-plus-one")
        .await
        .unwrap();

    for i in 1..=10 {
        let id = insert_chunk(
            &pool,
            event_id,
            &format!("/tmp/a{i}.ts"),
            1000,
            &format!("a{i}"),
            4000,
        )
        .await
        .unwrap();
        set_chunk_sent(&pool, id).await.unwrap();
    }

    let start = db::compute_target_start_chunk(&pool, event_id)
        .await
        .unwrap();
    assert_eq!(start, 11, "latest sent seq is 10: must return 11");
}

#[tokio::test]
async fn compute_target_start_chunk_returns_latest_plus_one_when_all_durations_zero() {
    // #146 corruption: duration_ms=0 across all chunks. New live-edge
    // policy returns latest+1 unconditionally — duration_ms irrelevant.
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();

    let event_id = upsert_streaming_event(&pool, "start-chunk-zero-dur")
        .await
        .unwrap();

    for i in 1..=100 {
        let id = insert_chunk(
            &pool,
            event_id,
            &format!("/tmp/z{i}.ts"),
            1000,
            &format!("z{i}"),
            0,
        )
        .await
        .unwrap();
        set_chunk_sent(&pool, id).await.unwrap();
    }

    let start = db::compute_target_start_chunk(&pool, event_id)
        .await
        .unwrap();
    assert_eq!(start, 101, "100 chunks (any duration): must return 101");
}

#[tokio::test]
async fn compute_target_start_chunk_skips_unsent_chunks() {
    // Only sent=1 chunks count. If chunks 1..5 are sent but 6..10 are
    // unsent, latest_sent=5, result=6.
    let pool = setup_db_for_start_chunk().await;
    let event_id = upsert_streaming_event(&pool, "start-chunk-mixed-sent")
        .await
        .unwrap();

    for i in 1..=10 {
        let id = insert_chunk(
            &pool,
            event_id,
            &format!("/tmp/m{i}.ts"),
            1000,
            &format!("m{i}"),
            2000,
        )
        .await
        .unwrap();
        if i <= 5 {
            set_chunk_sent(&pool, id).await.unwrap();
        }
    }

    let start = db::compute_target_start_chunk(&pool, event_id)
        .await
        .unwrap();
    assert_eq!(start, 6, "latest sent=5 (unsent ignored): must return 6");
}

#[tokio::test]
async fn record_upload_success_reports_a_row_cleared_under_the_put() {
    // #472: a stream (re)start deletes the event's chunk rows while the
    // uploader can still hold one of them in an S3 PUT. The uploader must
    // learn that its row is gone, or the key it wrote stays in S3 as a stray.
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    db::upsert_client_profile(&pool, "test-uuid").await.unwrap();
    let event_id = db::upsert_streaming_event(&pool, "evt").await.unwrap();

    let kept = insert_chunk(&pool, event_id, "/tmp/k", 100, "m", 2000)
        .await
        .unwrap();
    assert_eq!(
        db::record_upload_success(&pool, kept, 1, 50).await.unwrap(),
        1,
        "an upload of a live row updates that row"
    );

    let cleared = insert_chunk(&pool, event_id, "/tmp/c", 100, "m", 2000)
        .await
        .unwrap();
    db::delete_chunks_for_event(&pool, event_id).await.unwrap();
    assert_eq!(
        db::record_upload_success(&pool, cleared, 2, 50)
            .await
            .unwrap(),
        0,
        "an upload whose row was cleared under the PUT must report it"
    );
}

/// #459: the storage had its turn with a chunk some seconds after its upload,
/// or when later chunks of the same event passed it.
#[tokio::test]
async fn a_chunk_is_given_directly_only_after_the_storage_had_its_turn() {
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    db::upsert_client_profile(&pool, "test-uuid").await.unwrap();
    let event = upsert_streaming_event(&pool, "evt").await.unwrap();
    let other = upsert_streaming_event(&pool, "other").await.unwrap();
    let mut ids = Vec::new();
    for n in 1..=4 {
        ids.push(
            insert_chunk(&pool, event, &format!("/c/{n}.bin"), 1, "m", 2000 + n)
                .await
                .unwrap(),
        );
        let id = insert_chunk(&pool, other, "/c/other.bin", 1, "m", 2000)
            .await
            .unwrap();
        db::record_upload_success(&pool, id, 1, 1).await.unwrap();
    }
    let had = |sequence, by_ms| {
        let turn = db::StorageTurn {
            uploaded_by_ms: by_ms,
            passed_by: 2,
            begun_by_ms: 0,
        };
        db::chunk_the_storage_had(&pool, event, sequence, turn)
    };
    let up = |n: usize, at_ms| db::record_upload_success(&pool, ids[n - 1], at_ms, 1);

    assert_eq!(had(2, 9_999).await.unwrap(), None, "nothing got through");
    // An earlier chunk says nothing about it, one later chunk not enough.
    up(1, 1_000).await.unwrap();
    up(3, 1_000).await.unwrap();
    assert_eq!(had(2, 9_999).await.unwrap(), None);
    // The second later one passes it.
    up(4, 5_000).await.unwrap();
    assert_eq!(
        had(2, 0).await.unwrap(),
        Some(db::StoredChunk {
            file_path: "/c/2.bin".into(),
            duration_ms: 2002,
            uploaded: false,
        })
    );
    // An uploaded chunk has its own time, whatever came after it.
    up(2, 6_000).await.unwrap();
    assert_eq!(had(2, 5_999).await.unwrap(), None, "too early");
    assert!(had(2, 6_000).await.unwrap().unwrap().uploaded);
    assert_eq!(had(5, 9_999).await.unwrap(), None, "no such chunk");
}
