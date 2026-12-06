//! Review of #446, the 2.12.2026 case (event 9396): the operator stopped OBS
//! on purpose at 19:37 UTC and switched the rig off at 19:51; the VPS kept
//! running ~3 days. The host was off, so the in-memory window never ran out.
//! At the next boot the deliberate stop is read back from its persisted
//! `source_stopped_deliberately` row: older than the window with no
//! `source_resumed` row after it, the delivery is stopped instead of
//! re-armed; younger, the window goes on counting from the persisted time; a
//! resume after it (OBS published again) keeps the old behaviour, whatever
//! the pruned chunk records say.

use chrono::Utc;
use rs_core::audit::{Severity, Source};

use super::*;

const BOOT_HETZNER_ID: i64 = 178693452;

struct Boot {
    pool: sqlx::SqlitePool,
    orch: Arc<DeliveryOrchestrator>,
    audit_rx: mpsc::Receiver<AuditRow>,
    mock: MockServer,
    event_id: i64,
    instance_id: i64,
    _dir: tempfile::TempDir,
}

/// The event delivering with chunks 1..=3 on S3, its instance `delivering`,
/// and the deliberate stop at chunk 3 persisted `minutes_ago` minutes ago.
/// The Hetzner DELETE is expected `deletes` times.
async fn boot(minutes_ago: i64, deletes: u64) -> Boot {
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    let event_id = db::upsert_streaming_event(&pool, "Koncert vonku-2026-12-02")
        .await
        .unwrap();
    db::update_streaming_event_flags(&pool, event_id, true, true)
        .await
        .unwrap();
    for n in 0..3 {
        let id = db::insert_chunk(&pool, event_id, &format!("/tmp/{n}.bin"), 10, "m", 2000)
            .await
            .unwrap();
        db::set_chunk_sent(&pool, id).await.unwrap();
    }
    let instance_id = db::create_delivery_instance(
        &pool,
        BOOT_HETZNER_ID,
        "rs-delivery-evt9396",
        "127.0.0.1",
        "cpx42",
        Some(event_id),
        "vps-token",
    )
    .await
    .unwrap();
    db::update_delivery_instance_status(&pool, instance_id, "delivering")
        .await
        .unwrap();
    persist_deliberate_stop(&pool, event_id, instance_id, 3, minutes_ago).await;

    let mock = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/logs"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&mock)
        .await;
    Mock::given(method("GET"))
        .and(path_regex(format!(r"^/{BUCKET}/delivery-logs/")))
        .respond_with(ResponseTemplate::new(404))
        .mount(&mock)
        .await;
    Mock::given(method("DELETE"))
        .and(path_regex(format!(r"^/{BUCKET}/delivery-logs/")))
        .respond_with(ResponseTemplate::new(204))
        .mount(&mock)
        .await;
    Mock::given(method("DELETE"))
        .and(path(format!("/servers/{BOOT_HETZNER_ID}")))
        .respond_with(ResponseTemplate::new(200))
        .expect(deletes)
        .mount(&mock)
        .await;

    let dir = tempfile::tempdir().unwrap();
    let mut config = Config::for_testing();
    config.s3.endpoint = mock.uri();
    config.s3.bucket = BUCKET.to_string();
    let (audit_tx, audit_rx) = mpsc::channel(64);
    let orch = DeliveryOrchestrator::with_base_url(pool.clone(), config, &mock.uri())
        .with_audit_tx(audit_tx)
        .with_log_capture_env(LogCaptureEnv {
            vps_http_port: mock.address().port(),
            log_dir: dir.path().to_path_buf(),
        });
    Boot {
        pool,
        orch: Arc::new(orch),
        audit_rx,
        mock,
        event_id,
        instance_id,
        _dir: dir,
    }
}

/// The `source_stopped_deliberately` row the watch writes, `minutes_ago`.
async fn persist_deliberate_stop(
    pool: &sqlx::SqlitePool,
    event_id: i64,
    instance_id: i64,
    chunk: i64,
    minutes_ago: i64,
) {
    let (ws, _) = broadcast::channel(4);
    let ts = (Utc::now() - chrono::Duration::minutes(minutes_ago))
        .format("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string();
    db::audit::insert_batch(
        pool,
        &[AuditRow {
            severity: Severity::Info,
            source: Source::Delivery,
            event_id: Some(event_id),
            instance_id: Some(instance_id),
            endpoint: None,
            action: Action::SourceStoppedDeliberately,
            detail: serde_json::json!({ "ended_at_chunk_id": chunk, "resume_tracked": true }),
            ts_override: Some(ts),
        }],
        &ws,
    )
    .await
    .unwrap();
}

async fn reconcile(b: &Boot) {
    tokio::time::timeout(
        Duration::from_secs(60),
        b.orch.reconcile_delivery_on_boot(broadcast::channel(16).0),
    )
    .await
    .expect("boot reconcile stalled")
    .unwrap();
    tokio::time::timeout(Duration::from_secs(60), b.orch.join_background_stops())
        .await
        .expect("the background stop stalled");
}

/// The re-armed task, if boot reconcile spawned one (aborted: the test has
/// no VPS for it).
async fn take_rearmed(b: &Boot) -> bool {
    match b.orch.poll_handles().lock().await.remove(&b.instance_id) {
        Some(h) => {
            h.abort();
            true
        }
        None => false,
    }
}

async fn flag(b: &Boot) -> bool {
    db::get_streaming_event_by_id(&b.pool, b.event_id)
        .await
        .unwrap()
        .unwrap()
        .delivering_activated
}

async fn row_status(b: &Boot) -> String {
    db::get_delivery_instance(&b.pool, b.instance_id)
        .await
        .unwrap()
        .unwrap()
        .status
}

/// The 2.12. case: the host boots 3 days after a deliberate stop. The
/// delivery is stopped (VPS deleted), not re-armed.
#[tokio::test]
async fn boot_after_a_deliberate_stop_older_than_the_window_stops_the_delivery() {
    let mut b = boot(3 * 24 * 60, 1).await;

    reconcile(&b).await;

    assert!(
        !take_rearmed(&b).await,
        "boot re-armed a delivery whose source ended on purpose days ago"
    );
    assert_eq!(row_status(&b).await, "deleted");
    assert!(!flag(&b).await, "the dashboard still shows it delivering");
    let rows = drain(&mut b.audit_rx);
    let deleted = rows
        .iter()
        .find(|r| r.action == Action::VpsDeleted)
        .expect("no vps_deleted row");
    assert_eq!(deleted.detail["reason"], "source_end_auto_stop");
    assert!(
        rows.iter()
            .any(|r| r.action == Action::DeliveryAutoStoppedAfterSourceEnd),
        "the operator is not told: {rows:?}"
    );
    b.mock.verify().await;
}

/// A deliberate stop 10 min before the boot: the delivery is re-armed, and
/// the watch stops it when the persisted window runs out (20 min later), not
/// a full window after the boot.
#[tokio::test]
async fn boot_inside_the_window_resumes_it_from_the_persisted_time() {
    let b = boot(10, 1).await;

    reconcile(&b).await;
    assert!(take_rearmed(&b).await, "boot did not re-arm the delivery");
    assert_ne!(row_status(&b).await, "deleted");

    let (ws_tx, _ws_rx) = broadcast::channel(16);
    let (audit_tx, _audit_rx) = mpsc::channel(64);
    let watch = SourceEndWatch {
        pool: b.pool.clone(),
        inpoint: InpointState::new(),
        obs: Arc::new(RwLock::new(None)),
        audit_tx,
        vps_port: b.mock.address().port(),
        auto_stop: Some(AutoStop {
            after: AFTER,
            orch: Arc::clone(&b.orch),
            ws_tx,
        }),
    };
    let mut tracker = Tracker::default();
    let t0 = Instant::now();
    watch.tick(&mut tracker, t0).await;
    watch
        .tick(&mut tracker, t0 + Duration::from_secs(19 * 60))
        .await;
    assert!(
        flag(&b).await,
        "stopped before the persisted window ran out"
    );
    assert_ne!(row_status(&b).await, "deleted");

    watch
        .tick(&mut tracker, t0 + Duration::from_secs(20 * 60 + 5))
        .await;
    assert!(
        !flag(&b).await,
        "the window did not resume from the persisted deliberate stop"
    );
    assert_eq!(row_status(&b).await, "deleted");
    b.mock.verify().await;
}

/// Delete every chunk record of the event (the boot prune of sent chunks
/// older than an hour, or a wipe).
async fn prune_chunks(b: &Boot) {
    sqlx::query("DELETE FROM chunk_records WHERE streaming_event_id = ?1")
        .bind(b.event_id)
        .execute(&b.pool)
        .await
        .unwrap();
}

/// #446 third review: OBS stopped on purpose 3 days ago and published again
/// (`source_resumed`), and the boot prune removed the chunk records. The
/// resume, not the chunks, says the stop no longer counts: boot re-arms.
#[tokio::test]
async fn boot_after_a_resumed_stop_with_pruned_chunks_does_not_stop() {
    let b = boot(3 * 24 * 60, 0).await;
    persist_row(
        &b.pool,
        b.event_id,
        b.instance_id,
        Action::SourceResumed,
        3 * 24 * 60 - 5,
    )
    .await;
    prune_chunks(&b).await;

    reconcile(&b).await;

    assert!(take_rearmed(&b).await, "boot did not re-arm the delivery");
    assert!(
        flag(&b).await,
        "boot stopped a delivery whose OBS came back"
    );
    assert_ne!(row_status(&b).await, "deleted");
    b.mock.verify().await;
}

/// #446 third review: a deliberate stop with no resume, older than the
/// window, is stopped at boot whatever the chunk records say (wiped, and the
/// sequence restarted past its `ended_at_chunk_id`).
#[tokio::test]
async fn boot_after_an_unresumed_stop_stops_whatever_the_chunks_say() {
    let b = boot(3 * 24 * 60, 1).await;
    prune_chunks(&b).await;
    for n in 0..5 {
        let id = db::insert_chunk(
            &b.pool,
            b.event_id,
            &format!("/tmp/w{n}.bin"),
            10,
            "m",
            2000,
        )
        .await
        .unwrap();
        db::set_chunk_sent(&b.pool, id).await.unwrap();
    }

    reconcile(&b).await;

    assert!(!take_rearmed(&b).await, "boot re-armed it");
    assert_eq!(row_status(&b).await, "deleted");
    assert!(!flag(&b).await);
    b.mock.verify().await;
}

/// #446 upgrade risk: the only deliberate stop of the instance was written 3
/// days ago by a release before #446 (no `resume_tracked` marker). That
/// release never wrote `source_resumed`, so OBS may well have come back
/// since: the first boot after the upgrade re-arms the delivery, it never
/// stops it on that row.
#[tokio::test]
async fn boot_after_an_upgrade_ignores_a_stop_row_of_the_older_release() {
    let b = boot(0, 0).await;
    sqlx::query("DELETE FROM audit_log")
        .execute(&b.pool)
        .await
        .unwrap();
    let (ws, _) = broadcast::channel(4);
    let ts = (Utc::now() - chrono::Duration::days(3))
        .format("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string();
    db::audit::insert_batch(
        &b.pool,
        &[AuditRow {
            severity: Severity::Info,
            source: Source::Delivery,
            event_id: Some(b.event_id),
            instance_id: Some(b.instance_id),
            endpoint: None,
            action: Action::SourceStoppedDeliberately,
            detail: serde_json::json!({ "ended_at_chunk_id": 3 }),
            ts_override: Some(ts),
        }],
        &ws,
    )
    .await
    .unwrap();

    reconcile(&b).await;

    assert!(take_rearmed(&b).await, "boot did not re-arm the delivery");
    assert!(
        flag(&b).await,
        "boot stopped a delivery on a stop row of the older release"
    );
    assert_ne!(row_status(&b).await, "deleted");
    b.mock.verify().await;
}

#[path = "source_end_review_tests.rs"]
mod review;
