//! Review of #446, the 2.12.2026 case (event 9396): the operator stopped OBS
//! on purpose at 19:37 UTC and switched the rig off at 19:51; the VPS kept
//! running ~3 days. Since the architecture rework the end is read back from
//! the instance row (`delivery_instances.source_ended_at`): a younger end is
//! re-armed at boot and the watch counts its window from the row; an older
//! one is handed to the watch (`source_end_column_tests.rs`); a publisher
//! already connected re-arms; audit rows never decide.

use chrono::Utc;
use rs_core::audit::{Severity, Source};

use super::*;

const BOOT_HETZNER_ID: i64 = 178693452;

struct Boot {
    _audit_rx: mpsc::Receiver<AuditRow>,
    pool: sqlx::SqlitePool,
    orch: Arc<DeliveryOrchestrator>,
    mock: MockServer,
    event_id: i64,
    instance_id: i64,
    _dir: tempfile::TempDir,
}

/// The `source_ended_at` end at chunk 3 on the instance row, `minutes_ago`.
async fn persist_deliberate_stop(
    pool: &sqlx::SqlitePool,
    _event_id: i64,
    instance_id: i64,
    chunk: i64,
    minutes_ago: i64,
) {
    let mark = db::SourceEndMark {
        at: Utc::now() - chrono::Duration::minutes(minutes_ago),
        chunk_id: chunk,
    };
    assert!(
        db::set_delivery_instance_source_end(pool, instance_id, Some(mark))
            .await
            .unwrap()
    );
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
        _audit_rx: audit_rx,
        mock,
        event_id,
        instance_id,
        _dir: dir,
    }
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

/// A deliberate stop 10 min before the boot: the delivery is re-armed, and
/// the watch stops it when the window on the row runs out (20 min later),
/// not a full window after the boot.
#[tokio::test]
async fn boot_inside_the_window_resumes_it_from_the_row() {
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
    let wall0 = Utc::now();
    watch.tick_at(&mut tracker, t0, wall0).await;
    watch
        .tick_at(
            &mut tracker,
            t0 + Duration::from_secs(19 * 60),
            wall0 + chrono::Duration::minutes(19),
        )
        .await;
    assert!(
        flag(&b).await,
        "stopped before the window on the row ran out"
    );
    assert_ne!(row_status(&b).await, "deleted");

    watch
        .tick_at(
            &mut tracker,
            t0 + Duration::from_secs(20 * 60 + 5),
            wall0 + chrono::Duration::seconds(20 * 60 + 5),
        )
        .await;
    assert!(
        !flag(&b).await,
        "the window did not resume from the instance row"
    );
    assert_eq!(row_status(&b).await, "deleted");
    b.mock.verify().await;
}

/// The audit log never decides: a `source_stopped_deliberately` row of any
/// release, 3 days old, with no end on the instance row (an OBS that came
/// back, a lost write of the older release) re-arms at boot.
#[tokio::test]
async fn boot_ignores_stop_rows_in_the_audit_log() {
    let b = boot(0, 0).await;
    assert!(
        db::set_delivery_instance_source_end(&b.pool, b.instance_id, None)
            .await
            .unwrap()
    );
    let (ws, _) = broadcast::channel(4);
    let ts = (Utc::now() - chrono::Duration::days(3))
        .format("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string();
    let row = |detail| AuditRow {
        severity: Severity::Info,
        source: Source::Delivery,
        event_id: Some(b.event_id),
        instance_id: Some(b.instance_id),
        endpoint: None,
        action: Action::SourceStoppedDeliberately,
        detail,
        ts_override: Some(ts.clone()),
    };
    db::audit::insert_batch(
        &b.pool,
        &[
            row(serde_json::json!({ "ended_at_chunk_id": 3 })),
            row(serde_json::json!({ "ended_at_chunk_id": 3, "resume_tracked": true })),
        ],
        &ws,
    )
    .await
    .unwrap();

    reconcile(&b).await;

    assert!(take_rearmed(&b).await, "boot did not re-arm the delivery");
    assert!(flag(&b).await, "boot stopped a delivery on an audit row");
    assert!(!b.orch.source_end_handoffs().contains(b.instance_id));
    assert_ne!(row_status(&b).await, "deleted");
    b.mock.verify().await;
}

/// Boot with an old end but a publisher already connected: the source is
/// back, the delivery is re-armed (the watch clears the end).
#[tokio::test]
async fn boot_with_a_publisher_connected_never_hands_off() {
    let b = boot(3 * 24 * 60, 0).await;
    let inpoint = InpointState::new();
    inpoint.set_connected(true);
    b.orch.set_inpoint(inpoint);

    reconcile(&b).await;

    assert!(take_rearmed(&b).await, "boot did not re-arm the delivery");
    assert!(!b.orch.source_end_handoffs().contains(b.instance_id));
    assert!(flag(&b).await);
    assert_ne!(row_status(&b).await, "deleted");
    b.mock.verify().await;
}

/// The verdict boot and the failed reaper share: over the window from the
/// row, never while a publisher is connected, never when disabled.
#[tokio::test]
async fn the_window_over_verdict_reads_the_row() {
    let b = boot(3 * 24 * 60, 0).await;
    let inpoint = InpointState::new();
    b.orch.set_inpoint(inpoint.clone());
    assert!(
        b.orch
            .source_end_window_over(b.event_id, b.instance_id)
            .await
            .is_some()
    );
    inpoint.set_connected(true);
    assert_eq!(
        b.orch
            .source_end_window_over(b.event_id, b.instance_id)
            .await,
        None
    );
    inpoint.set_connected(false);
    persist_deliberate_stop(&b.pool, b.event_id, b.instance_id, 3, 29).await;
    assert_eq!(
        b.orch
            .source_end_window_over(b.event_id, b.instance_id)
            .await,
        None,
        "29 min is inside the 30 min window"
    );
}
