//! #446 (owner decision 6.12.2026): a deliberate OBS stop that lasts the
//! window stops the delivery through the normal stop path; a publisher that
//! comes back inside the window cancels it.
//!
//! One wiremock server stands in for the VPS (`/api/source`, `/api/logs`),
//! the Hetzner API and S3 (same pattern as `delivery_failed_reaper_tests.rs`).

use std::sync::Arc;
use std::time::{Duration, Instant};

use rs_core::audit::{Action, AuditRow};
use rs_core::config::Config;
use rs_core::db;
use rs_core::models::{InpointState, WsEvent};
use tokio::sync::{RwLock, broadcast, mpsc};
use wiremock::matchers::{method, path, path_regex};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::*;
use crate::delivery::DeliveryOrchestrator;
use crate::delivery_log_capture::LogCaptureEnv;
use crate::obs::{ObsClient, ObsState};
use crate::source_end::{SETTLE, SourceEndWatch, Tracker};

const HETZNER_ID: i64 = 9396;
const BUCKET: &str = "log-bucket";
const AFTER: Duration = Duration::from_secs(30 * 60);

struct Rig {
    watch: SourceEndWatch,
    audit_rx: mpsc::Receiver<AuditRow>,
    ws_rx: broadcast::Receiver<WsEvent>,
    mock: MockServer,
    event_id: i64,
    instance_id: i64,
    _dir: tempfile::TempDir,
}

/// A delivering event with chunks 1..=3 on S3 and its VPS, the ingest gone,
/// OBS stopped on purpose just now, and the auto-stop armed at [`AFTER`].
/// The Hetzner DELETE is expected `deletes` times.
async fn rig(deletes: u64) -> Rig {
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
        HETZNER_ID,
        "rs-delivery-evt9396",
        "127.0.0.1",
        "cpx42",
        Some(event_id),
        "vps-token",
    )
    .await
    .unwrap();

    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/source"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&mock)
        .await;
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
        .and(path(format!("/servers/{HETZNER_ID}")))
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
        .with_audit_tx(audit_tx.clone())
        .with_log_capture_env(LogCaptureEnv {
            vps_http_port: mock.address().port(),
            log_dir: dir.path().to_path_buf(),
        });
    let (ws_tx, ws_rx) = broadcast::channel(16);
    let obs = ObsState {
        connected: true,
        stopped_deliberately: true,
        stopped_at: Some(Instant::now()),
        ..ObsState::default()
    };
    let watch = SourceEndWatch {
        pool,
        inpoint: InpointState::new(),
        obs: Arc::new(RwLock::new(Some(Arc::new(ObsClient::with_state(obs))))),
        audit_tx,
        vps_port: mock.address().port(),
        auto_stop: Some(AutoStop {
            after: AFTER,
            orch: Arc::new(orch),
            ws_tx,
        }),
    };
    Rig {
        watch,
        audit_rx,
        ws_rx,
        mock,
        event_id,
        instance_id,
        _dir: dir,
    }
}

fn drain(rx: &mut mpsc::Receiver<AuditRow>) -> Vec<AuditRow> {
    let mut rows = Vec::new();
    while let Ok(r) = rx.try_recv() {
        rows.push(r);
    }
    rows
}

async fn delivering(r: &Rig) -> bool {
    db::get_streaming_event_by_id(&r.watch.pool, r.event_id)
        .await
        .unwrap()
        .unwrap()
        .delivering_activated
}

async fn instance_status(r: &Rig) -> String {
    db::get_delivery_instance(&r.watch.pool, r.instance_id)
        .await
        .unwrap()
        .unwrap()
        .status
}

/// The 2.12. case: OBS stopped on purpose, nothing came back. One second
/// before the window nothing happens; at the window the delivery is stopped
/// through the normal path (VPS deleted, flag cleared, WS event) and the
/// operator is told.
#[tokio::test]
async fn a_deliberate_stop_that_lasts_the_window_stops_the_delivery() {
    let mut r = rig(1).await;
    let mut tracker = Tracker::default();
    let t0 = Instant::now();
    assert_eq!(r.watch.tick(&mut tracker, t0).await, None, "settling");
    assert_eq!(r.watch.tick(&mut tracker, t0 + SETTLE).await, Some(3));

    let announced = t0 + SETTLE;
    r.watch
        .tick(&mut tracker, announced + AFTER - Duration::from_secs(1))
        .await;
    assert!(delivering(&r).await, "stopped before the window ended");
    assert_ne!(instance_status(&r).await, "deleted");

    r.watch.tick(&mut tracker, announced + AFTER).await;

    assert!(
        !delivering(&r).await,
        "a deliberate stop that lasted the window must stop the delivery"
    );
    assert_eq!(instance_status(&r).await, "deleted");
    let rows = drain(&mut r.audit_rx);
    let told = rows
        .iter()
        .find(|row| row.action == Action::DeliveryAutoStoppedAfterSourceEnd)
        .expect("no delivery_auto_stopped_after_source_end row");
    assert_eq!(told.event_id, Some(r.event_id));
    assert_eq!(told.detail["after_secs"], AFTER.as_secs());
    assert!(
        rows.iter().any(|row| row.action == Action::VpsDeleted),
        "the normal stop path deletes the VPS: {rows:?}"
    );
    assert!(
        rows.iter().any(|row| row.action == Action::DeliveryLogLost),
        "the #449 log capture runs before the delete: {rows:?}"
    );
    let mut deactivated = false;
    while let Ok(ev) = r.ws_rx.try_recv() {
        if let WsEvent::StreamingEvent {
            action, delivering, ..
        } = ev
        {
            deactivated |= action == "delivering_deactivated" && !delivering;
        }
    }
    assert!(deactivated, "no delivering_deactivated WS event");

    // Stopped once: the event no longer delivers, later ticks do nothing.
    r.watch.tick(&mut tracker, announced + AFTER + SETTLE).await;
    assert_eq!(
        drain(&mut r.audit_rx)
            .iter()
            .filter(|row| row.action == Action::DeliveryAutoStoppedAfterSourceEnd)
            .count(),
        0
    );
    r.mock.verify().await;
}

/// OBS publishes again inside the window: the auto-stop is cancelled, also
/// when the ingest drops later without a new deliberate stop.
#[tokio::test]
async fn a_publisher_back_within_the_window_cancels_the_auto_stop() {
    let mut r = rig(0).await;
    let mut tracker = Tracker::default();
    let t0 = Instant::now();
    r.watch.tick(&mut tracker, t0).await;
    assert_eq!(r.watch.tick(&mut tracker, t0 + SETTLE).await, Some(3));

    r.watch.inpoint.set_connected(true);
    r.watch
        .tick(&mut tracker, t0 + Duration::from_secs(10 * 60))
        .await;
    r.watch.inpoint.set_connected(false);
    let later = t0 + AFTER + SETTLE;
    r.watch.tick(&mut tracker, later).await;
    r.watch.tick(&mut tracker, later + AFTER).await;

    assert!(delivering(&r).await, "a returned publisher must cancel it");
    assert_ne!(instance_status(&r).await, "deleted");
    assert!(
        !drain(&mut r.audit_rx)
            .iter()
            .any(|row| row.action == Action::DeliveryAutoStoppedAfterSourceEnd)
    );
    r.mock.verify().await;
}

/// Without an announced deliberate stop nothing is ever auto-stopped (an
/// outage keeps the rescue path), and `0` disables it.
#[test]
fn auto_stop_due_only_after_the_window_of_an_announced_stop() {
    let t0 = Instant::now();
    assert!(!auto_stop_due(None, t0 + AFTER * 4, AFTER));
    assert!(!auto_stop_due(
        Some(t0),
        t0 + AFTER - Duration::from_millis(1),
        AFTER
    ));
    assert!(auto_stop_due(Some(t0), t0 + AFTER, AFTER));
    assert!(auto_stop_due(Some(t0), t0 + AFTER * 2, AFTER));
    assert!(!auto_stop_due(Some(t0), t0 + AFTER * 2, Duration::ZERO));
    // A clock that reads earlier than the stop never fires.
    assert!(!auto_stop_due(Some(t0 + AFTER), t0, AFTER));
}

#[test]
fn the_window_defaults_to_30_minutes() {
    assert_eq!(
        rs_core::config::DeliveryConfig::default().source_end_auto_stop_secs,
        1800
    );
    let json = r#"{
        "client_uuid": "abc",
        "delivery": {},
        "s3": {
            "bucket": "b", "region": "r", "endpoint": "e",
            "access_key_id": "k", "secret_access_key": "s"
        }
    }"#;
    let config: Config = serde_json::from_str(json).unwrap();
    assert_eq!(config.delivery.source_end_auto_stop_secs, 1800);
}
