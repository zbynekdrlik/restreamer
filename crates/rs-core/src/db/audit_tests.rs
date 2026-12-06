//! Tests for audit_log DB access.

use super::*;
use crate::audit::{Action, AuditRow, Severity, Source};
use crate::db::audit::AuditLogRow;
use tokio::sync::broadcast;

#[tokio::test]
async fn insert_batch_persists_rows_and_broadcasts() {
    let pool = create_memory_pool().await.unwrap();
    run_migrations(&pool).await.unwrap();
    let (ws_tx, mut ws_rx) = broadcast::channel(16);

    let rows = vec![
        AuditRow {
            severity: Severity::Info,
            source: Source::Operator,
            event_id: Some(1),
            instance_id: None,
            endpoint: None,
            action: Action::EventStarted,
            detail: serde_json::json!({"name":"test"}),
            ts_override: None,
        },
        AuditRow {
            severity: Severity::Error,
            source: Source::Ffmpeg,
            event_id: Some(1),
            instance_id: Some(42),
            endpoint: Some("YT NLW 4k".to_string()),
            action: Action::EndpointFfmpegDied,
            detail: serde_json::json!({"chunk_id":1436,"reason_class":"youtube_rtmp_closed"}),
            ts_override: None,
        },
    ];
    audit::insert_batch(&pool, &rows, &ws_tx).await.unwrap();

    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM audit_log")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 2);

    let _ev1 = ws_rx.recv().await.unwrap();
    let _ev2 = ws_rx.recv().await.unwrap();
}

#[tokio::test]
async fn query_filters_event_and_severity() {
    let pool = create_memory_pool().await.unwrap();
    run_migrations(&pool).await.unwrap();
    let (ws_tx, _rx) = broadcast::channel(16);

    let rows = vec![
        AuditRow {
            severity: Severity::Info,
            source: Source::Operator,
            event_id: Some(1),
            instance_id: None,
            endpoint: None,
            action: Action::EventStarted,
            detail: serde_json::json!({}),
            ts_override: None,
        },
        AuditRow {
            severity: Severity::Error,
            source: Source::Ffmpeg,
            event_id: Some(1),
            instance_id: None,
            endpoint: None,
            action: Action::EndpointFfmpegDied,
            detail: serde_json::json!({}),
            ts_override: None,
        },
        AuditRow {
            severity: Severity::Info,
            source: Source::Operator,
            event_id: Some(2),
            instance_id: None,
            endpoint: None,
            action: Action::EventStarted,
            detail: serde_json::json!({}),
            ts_override: None,
        },
    ];
    audit::insert_batch(&pool, &rows, &ws_tx).await.unwrap();

    let filtered = audit::query(
        &pool,
        audit::Filter {
            event_id: Some(1),
            severities: vec!["error".to_string()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].severity, "error");
    assert_eq!(filtered[0].event_id, Some(1));
}

/// `Filter::action` narrows the SQL query to rows with a matching action string.
/// Regression for #176: the `action` field was silently dropped before this fix.
#[tokio::test]
async fn query_filters_by_action() {
    let pool = create_memory_pool().await.unwrap();
    run_migrations(&pool).await.unwrap();
    let (ws_tx, _rx) = broadcast::channel(16);

    let rows = vec![
        AuditRow {
            severity: Severity::Info,
            source: Source::Operator,
            event_id: Some(1),
            instance_id: None,
            endpoint: None,
            action: Action::EndpointStarted,
            detail: serde_json::json!({}),
            ts_override: None,
        },
        AuditRow {
            severity: Severity::Warn,
            source: Source::Vps,
            event_id: Some(1),
            instance_id: None,
            endpoint: Some("YT NLW 4k".to_string()),
            action: Action::EndpointRtmpPushDied,
            detail: serde_json::json!({"lifetime_secs": 30}),
            ts_override: None,
        },
        AuditRow {
            severity: Severity::Error,
            source: Source::S3,
            event_id: Some(1),
            instance_id: None,
            endpoint: None,
            action: Action::S3FetchFailed,
            detail: serde_json::json!({}),
            ts_override: None,
        },
    ];
    audit::insert_batch(&pool, &rows, &ws_tx).await.unwrap();

    let filtered = audit::query(
        &pool,
        audit::Filter {
            action: Some("endpoint_rtmp_push_died".to_string()),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    assert_eq!(filtered.len(), 1, "action filter must return exactly 1 row");
    assert_eq!(filtered[0].action, "endpoint_rtmp_push_died");
    assert_eq!(filtered[0].endpoint.as_deref(), Some("YT NLW 4k"));
}

/// End-to-end audit flow: `record()` → `audit_writer_task` → `audit_log` row
/// persisted AND `WsEvent::AuditAppended` broadcast. This is the pipeline
/// that PR #129 wired up but left partially connected; we assert the full
/// loop works so a future regression can't silently drop audit rows again.
#[tokio::test]
async fn record_through_writer_task_persists_and_broadcasts() {
    use crate::audit;
    use tokio::sync::mpsc;

    let pool = create_memory_pool().await.unwrap();
    run_migrations(&pool).await.unwrap();
    let (ws_tx, mut ws_rx) = broadcast::channel(16);
    let (audit_tx, audit_rx) = mpsc::channel::<AuditRow>(1024);

    // Spawn the writer exactly as the runtime does.
    let writer_pool = pool.clone();
    let writer_ws_tx = ws_tx.clone();
    let writer = tokio::spawn(async move {
        audit::audit_writer_task(writer_pool, writer_ws_tx, audit_rx, None).await;
    });

    // Fire a VPS-sourced row through the fire-and-forget API, exactly as
    // mirror_vps_audit does after the C3 wire-up.
    audit::record(
        &audit_tx,
        AuditRow {
            severity: Severity::Warn,
            source: Source::Ffmpeg,
            event_id: Some(101),
            instance_id: Some(42),
            endpoint: Some("YT NLW 4k".into()),
            action: Action::EndpointFfmpegDied,
            detail: serde_json::json!({
                "lifetime_secs": 47,
                "reason": "youtube_rtmp_closed",
            }),
            ts_override: None,
        },
    );

    // Writer batches for up to 100ms, so give it room. Poll for up to 2s.
    let mut count: i64 = 0;
    for _ in 0..40 {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        count = sqlx::query_scalar("SELECT COUNT(*) FROM audit_log")
            .fetch_one(&pool)
            .await
            .unwrap();
        if count > 0 {
            break;
        }
    }
    assert_eq!(count, 1, "row must be persisted end-to-end");

    // Matching WS broadcast must have fired.
    let ev = tokio::time::timeout(std::time::Duration::from_secs(1), ws_rx.recv())
        .await
        .expect("broadcast timed out")
        .unwrap();
    match ev {
        crate::models::WsEvent::AuditAppended {
            source,
            action,
            endpoint,
            event_id,
            ..
        } => {
            assert_eq!(source, "ffmpeg");
            assert_eq!(action, "endpoint_ffmpeg_died");
            assert_eq!(endpoint.as_deref(), Some("YT NLW 4k"));
            assert_eq!(event_id, Some(101));
        }
        other => panic!("expected AuditAppended, got {other:?}"),
    }

    // Drop the sender so the writer task exits cleanly.
    drop(audit_tx);
    let _ = tokio::time::timeout(std::time::Duration::from_secs(1), writer).await;
}

/// `audit_writer_task` must flush on the time deadline even if the batch
/// is nowhere near 32 rows. Single-row submission should still land in
/// the DB within ~100 ms (the FLUSH_AFTER constant).
#[tokio::test]
async fn writer_task_flushes_on_time_deadline() {
    use crate::audit;
    use tokio::sync::mpsc;

    let pool = create_memory_pool().await.unwrap();
    run_migrations(&pool).await.unwrap();
    let (ws_tx, _ws_rx) = broadcast::channel(16);
    let (audit_tx, audit_rx) = mpsc::channel::<AuditRow>(16);

    let writer_pool = pool.clone();
    let writer = tokio::spawn(async move {
        audit::audit_writer_task(writer_pool, ws_tx, audit_rx, None).await;
    });

    let start = std::time::Instant::now();
    audit::record(
        &audit_tx,
        AuditRow {
            severity: Severity::Info,
            source: Source::Operator,
            event_id: Some(7),
            instance_id: None,
            endpoint: None,
            action: Action::EventStarted,
            detail: serde_json::json!({}),
            ts_override: None,
        },
    );

    // Time-based flush: should land within a few hundred ms, not wait
    // for batch to fill. Wait up to 500 ms and assert.
    let mut count: i64 = 0;
    for _ in 0..10 {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        count = sqlx::query_scalar("SELECT COUNT(*) FROM audit_log")
            .fetch_one(&pool)
            .await
            .unwrap();
        if count > 0 {
            break;
        }
    }
    assert_eq!(count, 1, "single row must be flushed on time deadline");
    assert!(
        start.elapsed() < std::time::Duration::from_millis(600),
        "time-based flush took {:?} — must be <600 ms",
        start.elapsed()
    );

    drop(audit_tx);
    let _ = tokio::time::timeout(std::time::Duration::from_secs(1), writer).await;
}

#[tokio::test]
async fn get_by_id_roundtrip() {
    let pool = create_memory_pool().await.unwrap();
    run_migrations(&pool).await.unwrap();
    let (ws_tx, _rx) = broadcast::channel(16);

    audit::insert_batch(
        &pool,
        &[AuditRow {
            severity: Severity::Warn,
            source: Source::Vps,
            event_id: Some(5),
            instance_id: Some(7),
            endpoint: Some("ep1".to_string()),
            action: Action::EndpointAliveTransition,
            detail: serde_json::json!({"was":true,"is":false}),
            ts_override: None,
        }],
        &ws_tx,
    )
    .await
    .unwrap();

    let id: i64 = sqlx::query_scalar("SELECT id FROM audit_log LIMIT 1")
        .fetch_one(&pool)
        .await
        .unwrap();
    let row = audit::get_by_id(&pool, id).await.unwrap().unwrap();
    assert_eq!(row.severity, "warn");
    assert_eq!(row.event_id, Some(5));
    assert_eq!(row.endpoint.as_deref(), Some("ep1"));
    assert_eq!(row.detail["was"], true);

    let missing = audit::get_by_id(&pool, 999999).await.unwrap();
    assert!(missing.is_none());
}

// ---------------------------------------------------------------------
// group_audit_rows — issue #169 (activity-log burst dedup)
// ---------------------------------------------------------------------

fn fake_row(id: i64, ts: &str, source: &str, action: &str, endpoint: Option<&str>) -> AuditLogRow {
    AuditLogRow {
        id,
        ts: ts.to_string(),
        severity: "warn".to_string(),
        source: source.to_string(),
        event_id: None,
        instance_id: None,
        endpoint: endpoint.map(|s| s.to_string()),
        action: action.to_string(),
        detail: serde_json::json!({"id": id}),
    }
}

#[test]
fn group_audit_rows_empty_returns_empty() {
    let groups = audit::group_audit_rows(Vec::new(), 60);
    assert!(groups.is_empty());
}

#[test]
fn group_audit_rows_window_zero_keeps_singletons() {
    // window=0 disables grouping. Each row → its own group.
    let rows = vec![
        fake_row(
            3,
            "2026-05-04T18:00:30Z",
            "vps",
            "endpoint_rtmp_push_died",
            Some("FB-Zbynek"),
        ),
        fake_row(
            2,
            "2026-05-04T18:00:15Z",
            "vps",
            "endpoint_rtmp_push_died",
            Some("FB-Zbynek"),
        ),
        fake_row(
            1,
            "2026-05-04T18:00:00Z",
            "vps",
            "endpoint_rtmp_push_died",
            Some("FB-Zbynek"),
        ),
    ];
    let groups = audit::group_audit_rows(rows, 0);
    assert_eq!(groups.len(), 3);
    assert!(groups.iter().all(|g| g.count == 1));
}

#[test]
fn group_audit_rows_collapses_repeats_within_window() {
    // 3 identical events 15 s apart, window=60 s → collapse to 1 group.
    let rows = vec![
        fake_row(
            3,
            "2026-05-04T18:00:30Z",
            "vps",
            "endpoint_rtmp_push_died",
            Some("FB-Zbynek"),
        ),
        fake_row(
            2,
            "2026-05-04T18:00:15Z",
            "vps",
            "endpoint_rtmp_push_died",
            Some("FB-Zbynek"),
        ),
        fake_row(
            1,
            "2026-05-04T18:00:00Z",
            "vps",
            "endpoint_rtmp_push_died",
            Some("FB-Zbynek"),
        ),
    ];
    let groups = audit::group_audit_rows(rows, 60);
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].count, 3);
    assert_eq!(groups[0].last_ts, "2026-05-04T18:00:30Z");
    assert_eq!(groups[0].first_ts, "2026-05-04T18:00:00Z");
    // Sample id = newest row in the group (the first one in the input,
    // since input is sorted newest-first).
    assert_eq!(groups[0].sample_id, 3);
}

#[test]
fn group_audit_rows_keeps_distinct_keys_separate() {
    // Same time, different endpoints → 2 groups.
    let rows = vec![
        fake_row(
            2,
            "2026-05-04T18:00:00Z",
            "vps",
            "endpoint_rtmp_push_died",
            Some("FB-Zbynek"),
        ),
        fake_row(
            1,
            "2026-05-04T18:00:00Z",
            "vps",
            "endpoint_rtmp_push_died",
            Some("FB-NewLevel"),
        ),
    ];
    let groups = audit::group_audit_rows(rows, 60);
    assert_eq!(groups.len(), 2);
    assert!(groups.iter().all(|g| g.count == 1));
}

#[test]
fn group_audit_rows_breaks_group_when_window_exceeded() {
    // Two rows far apart with one matching key but ts span > window.
    // → 2 groups, NOT 1.
    let rows = vec![
        fake_row(
            2,
            "2026-05-04T18:30:00Z",
            "vps",
            "endpoint_rtmp_push_died",
            Some("YT NLW 4k"),
        ),
        fake_row(
            1,
            "2026-05-04T18:00:00Z",
            "vps",
            "endpoint_rtmp_push_died",
            Some("YT NLW 4k"),
        ),
    ];
    let groups = audit::group_audit_rows(rows, 60);
    assert_eq!(groups.len(), 2);
}

#[test]
fn group_audit_rows_window_boundary_inclusive() {
    // Boundary: rows EXACTLY window_secs apart should be grouped
    // (kills mutant that flips < to <=).
    let rows = vec![
        fake_row(
            2,
            "2026-05-04T18:01:00Z",
            "vps",
            "endpoint_rtmp_push_died",
            Some("YT NLW 4k"),
        ),
        fake_row(
            1,
            "2026-05-04T18:00:00Z",
            "vps",
            "endpoint_rtmp_push_died",
            Some("YT NLW 4k"),
        ),
    ];
    let groups = audit::group_audit_rows(rows, 60);
    assert_eq!(
        groups.len(),
        1,
        "exactly 60 s gap is at boundary, must group"
    );
    assert_eq!(groups[0].count, 2);
}

#[test]
fn group_audit_rows_25_in_5min_collapses_to_one() {
    // The user-visible motivation case from #169: 25 endpoint_rtmp_push_died
    // rows within 5 min for one alias must collapse to a single grouped row
    // showing count=25.
    let mut rows = Vec::new();
    let base = chrono::DateTime::parse_from_rfc3339("2026-05-04T18:05:00Z").unwrap();
    for i in 0..25 {
        let t = base - chrono::Duration::seconds(i * 12); // 12 s apart
        rows.push(fake_row(
            25 - i,
            &t.to_rfc3339(),
            "vps",
            "endpoint_rtmp_push_died",
            Some("FB-Zbynek"),
        ));
    }
    let groups = audit::group_audit_rows(rows, 300);
    assert_eq!(groups.len(), 1, "all 25 must collapse to one");
    assert_eq!(groups[0].count, 25);
}

/// #446: the newest deliberate end of ONE instance of one event; other
/// instances, other events, other actions and a detail without the chunk
/// are not it.
#[tokio::test]
async fn last_deliberate_source_end_is_the_newest_of_that_instance() {
    let pool = create_memory_pool().await.unwrap();
    run_migrations(&pool).await.unwrap();
    let (ws_tx, _ws_rx) = broadcast::channel(16);
    let row = |event_id, instance_id, action, detail, ts: &str| AuditRow {
        severity: Severity::Info,
        source: Source::Delivery,
        event_id: Some(event_id),
        instance_id: Some(instance_id),
        endpoint: None,
        action,
        detail,
        ts_override: Some(ts.to_string()),
    };
    let end =
        |chunk: i64| serde_json::json!({ "ended_at_chunk_id": chunk, "resume_tracked": true });
    assert_eq!(
        audit::last_deliberate_source_end(&pool, 1, 7)
            .await
            .unwrap(),
        None
    );
    let stop = Action::SourceStoppedDeliberately;
    let rows = vec![
        row(1, 7, stop, end(10), "2026-12-02T19:37:00.000Z"),
        row(1, 7, stop, end(20), "2026-12-02T20:00:00.000Z"),
        row(1, 8, stop, end(30), "2026-12-02T21:00:00.000Z"),
        row(2, 7, stop, end(40), "2026-12-02T21:00:00.000Z"),
        row(
            1,
            7,
            Action::VpsDeleted,
            end(50),
            "2026-12-02T21:00:00.000Z",
        ),
    ];
    audit::insert_batch(&pool, &rows, &ws_tx).await.unwrap();
    assert_eq!(
        audit::last_deliberate_source_end(&pool, 1, 7)
            .await
            .unwrap(),
        Some(audit::DeliberateSourceEnd {
            ts: "2026-12-02T20:00:00.000Z".to_string(),
            ended_at_chunk_id: 20,
        })
    );

    let garbled = vec![row(
        3,
        9,
        stop,
        serde_json::json!({}),
        "2026-12-02T20:00:00.000Z",
    )];
    audit::insert_batch(&pool, &garbled, &ws_tx).await.unwrap();
    assert_eq!(
        audit::last_deliberate_source_end(&pool, 3, 9)
            .await
            .unwrap(),
        None
    );
}

/// #446 third review: a `source_resumed` row of the instance newer than its
/// deliberate stop closes it (the publisher came back); a stop after the
/// resume counts again. Another instance's resume changes nothing.
#[tokio::test]
async fn a_resume_after_the_deliberate_stop_closes_it() {
    let pool = create_memory_pool().await.unwrap();
    run_migrations(&pool).await.unwrap();
    let (ws_tx, _ws_rx) = broadcast::channel(16);
    let row = |instance_id, action, ts: &str| AuditRow {
        severity: Severity::Info,
        source: Source::Delivery,
        event_id: Some(1),
        instance_id: Some(instance_id),
        endpoint: None,
        action,
        detail: serde_json::json!({ "ended_at_chunk_id": 10, "resume_tracked": true }),
        ts_override: Some(ts.to_string()),
    };
    let stop = Action::SourceStoppedDeliberately;
    let resumed = Action::SourceResumed;
    audit::insert_batch(
        &pool,
        &[
            row(7, stop, "2026-12-02T19:37:00.000Z"),
            row(8, resumed, "2026-12-02T19:40:00.000Z"),
        ],
        &ws_tx,
    )
    .await
    .unwrap();
    assert!(
        audit::last_deliberate_source_end(&pool, 1, 7)
            .await
            .unwrap()
            .is_some(),
        "another instance's resume closed the stop"
    );

    audit::insert_batch(
        &pool,
        &[row(7, resumed, "2026-12-02T19:45:00.000Z")],
        &ws_tx,
    )
    .await
    .unwrap();
    assert_eq!(
        audit::last_deliberate_source_end(&pool, 1, 7)
            .await
            .unwrap(),
        None,
        "a resume after the stop must close it"
    );

    audit::insert_batch(&pool, &[row(7, stop, "2026-12-02T20:30:00.000Z")], &ws_tx)
        .await
        .unwrap();
    assert_eq!(
        audit::last_deliberate_source_end(&pool, 1, 7)
            .await
            .unwrap()
            .map(|e| e.ts),
        Some("2026-12-02T20:30:00.000Z".to_string()),
        "a new stop after the resume counts again"
    );
}

/// #446 upgrade risk: a `source_stopped_deliberately` row written by a
/// release before #446 (no `resume_tracked` marker) has no `source_resumed`
/// counterpart: that release never wrote one, even when OBS came back. It
/// never counts as a deliberate end, so the first boot after the upgrade
/// cannot stop a delivery whose OBS resumed before it. A row with the marker
/// counts.
#[tokio::test]
async fn a_stop_row_of_an_older_release_is_not_a_deliberate_end() {
    let pool = create_memory_pool().await.unwrap();
    run_migrations(&pool).await.unwrap();
    let (ws_tx, _ws_rx) = broadcast::channel(16);
    let row = |instance_id, detail| AuditRow {
        severity: Severity::Info,
        source: Source::Delivery,
        event_id: Some(1),
        instance_id: Some(instance_id),
        endpoint: None,
        action: Action::SourceStoppedDeliberately,
        detail,
        ts_override: Some("2026-12-02T19:37:00.000Z".to_string()),
    };
    audit::insert_batch(
        &pool,
        &[
            row(7, serde_json::json!({ "ended_at_chunk_id": 10 })),
            row(
                8,
                serde_json::json!({ "ended_at_chunk_id": 10, "resume_tracked": false }),
            ),
            row(
                9,
                serde_json::json!({ "ended_at_chunk_id": 10, "resume_tracked": true }),
            ),
        ],
        &ws_tx,
    )
    .await
    .unwrap();
    for old in [7, 8] {
        assert_eq!(
            audit::last_deliberate_source_end(&pool, 1, old)
                .await
                .unwrap(),
            None,
            "instance {old}: a stop row without the resume marker counted"
        );
    }
    assert_eq!(
        audit::last_deliberate_source_end(&pool, 1, 9)
            .await
            .unwrap(),
        Some(audit::DeliberateSourceEnd {
            ts: "2026-12-02T19:37:00.000Z".to_string(),
            ended_at_chunk_id: 10,
        })
    );
}

/// #446 fifth review: a stop row of the release before the resume record is
/// found only while it is the instance's newest stop/resume row.
#[tokio::test]
async fn last_untracked_deliberate_stop_is_an_old_shape_newest_row() {
    let pool = create_memory_pool().await.unwrap();
    run_migrations(&pool).await.unwrap();
    let (ws_tx, _ws_rx) = broadcast::channel(16);
    let row = |instance_id, action, detail, ts: &str| AuditRow {
        severity: Severity::Info,
        source: Source::Delivery,
        event_id: Some(1),
        instance_id: Some(instance_id),
        endpoint: None,
        action,
        detail,
        ts_override: Some(ts.to_string()),
    };
    let stop = Action::SourceStoppedDeliberately;
    let old = serde_json::json!({ "ended_at_chunk_id": 10 });
    let tracked = serde_json::json!({ "ended_at_chunk_id": 11, "resume_tracked": true });
    assert_eq!(
        audit::last_untracked_deliberate_stop(&pool, 1, 7)
            .await
            .unwrap(),
        None
    );
    audit::insert_batch(
        &pool,
        &[
            row(7, stop, old.clone(), "2026-12-02T19:37:00.000Z"),
            row(8, stop, tracked.clone(), "2026-12-02T19:38:00.000Z"),
        ],
        &ws_tx,
    )
    .await
    .unwrap();
    let found = Some(audit::DeliberateSourceEnd {
        ts: "2026-12-02T19:37:00.000Z".to_string(),
        ended_at_chunk_id: 10,
    });
    assert_eq!(
        audit::last_untracked_deliberate_stop(&pool, 1, 7)
            .await
            .unwrap(),
        found
    );
    assert_eq!(
        audit::last_untracked_deliberate_stop(&pool, 1, 8)
            .await
            .unwrap(),
        None,
        "a new-shape stop is not an old one"
    );
    assert_eq!(
        audit::last_untracked_deliberate_stop(&pool, 2, 7)
            .await
            .unwrap(),
        None,
        "another event"
    );

    audit::insert_batch(
        &pool,
        &[row(7, stop, tracked, "2026-12-06T10:00:00.000Z")],
        &ws_tx,
    )
    .await
    .unwrap();
    assert_eq!(
        audit::last_untracked_deliberate_stop(&pool, 1, 7)
            .await
            .unwrap(),
        None,
        "an adopted (new-shape) stop after it"
    );

    audit::insert_batch(
        &pool,
        &[
            row(9, stop, old, "2026-12-02T19:37:00.000Z"),
            row(
                9,
                Action::SourceResumed,
                serde_json::json!({}),
                "2026-12-02T19:40:00.000Z",
            ),
        ],
        &ws_tx,
    )
    .await
    .unwrap();
    assert_eq!(
        audit::last_untracked_deliberate_stop(&pool, 1, 9)
            .await
            .unwrap(),
        None,
        "a resume after it"
    );
}
