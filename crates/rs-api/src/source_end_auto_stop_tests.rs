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
use crate::broadcast_app::BroadcastClient;
use crate::delivery::DeliveryOrchestrator;
use crate::delivery_log_capture::LogCaptureEnv;
use crate::obs::ObsState;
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
        app: Arc::new(RwLock::new(Some(Arc::new(BroadcastClient::Fixed(obs))))),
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

/// The host stays on: OBS stopped on purpose, nothing came back. One second
/// before the window nothing happens; at the window the delivery is stopped
/// through the normal path (VPS deleted, flag cleared, WS event) and the
/// operator is told.
#[tokio::test]
async fn a_deliberate_stop_that_lasts_the_window_stops_the_delivery() {
    let mut r = rig(1).await;
    let mut tracker = Tracker::default();
    let t0 = Instant::now();
    assert_eq!(
        r.watch.tick_at(&mut tracker, t0, wall(t0)).await,
        None,
        "settling"
    );
    assert_eq!(
        r.watch
            .tick_at(&mut tracker, t0 + SETTLE, wall(t0 + SETTLE))
            .await,
        Some(3)
    );

    let announced = t0 + SETTLE;
    r.watch
        .tick_at(
            &mut tracker,
            announced + AFTER - Duration::from_secs(1),
            wall(announced + AFTER - Duration::from_secs(1)),
        )
        .await;
    assert!(delivering(&r).await, "stopped before the window ended");
    assert_ne!(instance_status(&r).await, "deleted");

    r.watch
        .tick_at(&mut tracker, announced + AFTER, wall(announced + AFTER))
        .await;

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
    r.watch
        .tick_at(
            &mut tracker,
            announced + AFTER + SETTLE,
            wall(announced + AFTER + SETTLE),
        )
        .await;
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
    r.watch.tick_at(&mut tracker, t0, wall(t0)).await;
    assert_eq!(
        r.watch
            .tick_at(&mut tracker, t0 + SETTLE, wall(t0 + SETTLE))
            .await,
        Some(3)
    );

    r.watch.inpoint.set_connected(true);
    r.watch
        .tick_at(
            &mut tracker,
            t0 + Duration::from_secs(10 * 60),
            wall(t0 + Duration::from_secs(10 * 60)),
        )
        .await;
    r.watch.inpoint.set_connected(false);
    let later = t0 + AFTER + SETTLE;
    r.watch.tick_at(&mut tracker, later, wall(later)).await;
    r.watch
        .tick_at(&mut tracker, later + AFTER, wall(later + AFTER))
        .await;

    assert!(delivering(&r).await, "a returned publisher must cancel it");
    assert_ne!(instance_status(&r).await, "deleted");
    assert!(
        !drain(&mut r.audit_rx)
            .iter()
            .any(|row| row.action == Action::DeliveryAutoStoppedAfterSourceEnd)
    );
    r.mock.verify().await;
}

/// The window edge: due at exactly `after`, not a millisecond before, and
/// never with `after` zero (disabled). Without an announced stop there is
/// no `ended_for` at all (`Tracker::ended_for`), so an outage never gets here.
#[test]
fn ended_for_due_only_from_the_window_on() {
    assert!(!ended_for_due(AFTER - Duration::from_millis(1), AFTER));
    assert!(ended_for_due(AFTER, AFTER));
    assert!(ended_for_due(AFTER * 2, AFTER));
    assert!(!ended_for_due(AFTER * 2, Duration::ZERO));
    assert!(!ended_for_due(Duration::ZERO, Duration::ZERO));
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

/// A new delivery instance of the event (the operator's Start), `delivering`,
/// on Hetzner server `hetzner_id`.
async fn restart(r: &Rig, hetzner_id: i64) -> i64 {
    let id = db::create_delivery_instance(
        &r.watch.pool,
        hetzner_id,
        "rs-delivery-evt9396",
        "127.0.0.1",
        "cpx42",
        Some(r.event_id),
        "vps-token-2",
    )
    .await
    .unwrap();
    db::update_delivery_instance_status(&r.watch.pool, id, "delivering")
        .await
        .unwrap();
    db::set_delivering_activated(&r.watch.pool, r.event_id, true)
        .await
        .unwrap();
    id
}

async fn status_of(r: &Rig, instance_id: i64) -> String {
    db::get_delivery_instance(&r.watch.pool, instance_id)
        .await
        .unwrap()
        .unwrap()
        .status
}

fn orch_of(r: &Rig) -> Arc<DeliveryOrchestrator> {
    Arc::clone(&r.watch.auto_stop.as_ref().unwrap().orch)
}

/// Review of #446: after the auto-stop the operator starts the delivery
/// again before OBS publishes. The old window belonged to the stopped
/// instance: the new one stays up.
#[tokio::test]
async fn a_restart_after_the_auto_stop_is_not_stopped_again() {
    let r = rig(1).await;
    let mut tracker = Tracker::default();
    let t0 = Instant::now();
    r.watch.tick_at(&mut tracker, t0, wall(t0)).await;
    assert_eq!(
        r.watch
            .tick_at(&mut tracker, t0 + SETTLE, wall(t0 + SETTLE))
            .await,
        Some(3)
    );
    let announced = t0 + SETTLE;
    r.watch
        .tick_at(&mut tracker, announced + AFTER, wall(announced + AFTER))
        .await;
    assert_eq!(instance_status(&r).await, "deleted", "precondition");

    let new_id = restart(&r, HETZNER_ID + 1).await;
    r.watch
        .tick_at(
            &mut tracker,
            announced + AFTER + SETTLE,
            wall(announced + AFTER + SETTLE),
        )
        .await;
    r.watch
        .tick_at(
            &mut tracker,
            announced + AFTER * 3,
            wall(announced + AFTER * 3),
        )
        .await;

    assert!(
        delivering(&r).await,
        "a re-Start after the auto-stop was stopped by the old window"
    );
    assert_eq!(status_of(&r, new_id).await, "delivering");
    r.mock.verify().await;
}

/// Review of #446: the operator stops the delivery by hand inside the window
/// and starts it again later. The old stop's window must not stop the new
/// delivery.
#[tokio::test]
async fn a_manual_stop_and_restart_drops_the_old_window() {
    let r = rig(1).await;
    let mut tracker = Tracker::default();
    let t0 = Instant::now();
    r.watch.tick_at(&mut tracker, t0, wall(t0)).await;
    assert_eq!(
        r.watch
            .tick_at(&mut tracker, t0 + SETTLE, wall(t0 + SETTLE))
            .await,
        Some(3)
    );
    let announced = t0 + SETTLE;
    r.watch
        .tick_at(
            &mut tracker,
            announced + Duration::from_secs(60),
            wall(announced + Duration::from_secs(60)),
        )
        .await;

    orch_of(&r).stop_delivery(r.event_id).await.unwrap();
    db::set_delivering_activated(&r.watch.pool, r.event_id, false)
        .await
        .unwrap();
    r.watch
        .tick_at(
            &mut tracker,
            announced + Duration::from_secs(120),
            wall(announced + Duration::from_secs(120)),
        )
        .await;
    let new_id = restart(&r, HETZNER_ID + 1).await;
    r.watch
        .tick_at(
            &mut tracker,
            announced + AFTER + Duration::from_secs(60),
            wall(announced + AFTER + Duration::from_secs(60)),
        )
        .await;

    assert!(
        delivering(&r).await,
        "a re-Start after a manual stop was stopped by the old window"
    );
    assert_eq!(status_of(&r, new_id).await, "delivering");
    r.mock.verify().await;
}

/// Review of #446: the auto-stop's `vps_deleted` row names it, not
/// `operator_stop`.
#[tokio::test]
async fn the_auto_stop_deletes_the_vps_with_its_own_reason() {
    let mut r = rig(1).await;
    let mut tracker = Tracker::default();
    let t0 = Instant::now();
    r.watch.tick_at(&mut tracker, t0, wall(t0)).await;
    r.watch
        .tick_at(&mut tracker, t0 + SETTLE, wall(t0 + SETTLE))
        .await;
    r.watch
        .tick_at(&mut tracker, t0 + SETTLE + AFTER, wall(t0 + SETTLE + AFTER))
        .await;

    let rows = drain(&mut r.audit_rx);
    let deleted = rows
        .iter()
        .find(|row| row.action == Action::VpsDeleted)
        .expect("no vps_deleted row");
    assert_eq!(deleted.detail["reason"], "source_end_auto_stop");
    r.mock.verify().await;
}

/// The source end of `instance_id` on its row, `minutes_ago` (chunk 3).
async fn persist_end(pool: &sqlx::SqlitePool, instance_id: i64, minutes_ago: i64) {
    let mark = db::SourceEndMark {
        at: chrono::Utc::now() - chrono::Duration::minutes(minutes_ago),
        chunk_id: 3,
    };
    assert!(
        db::set_delivery_instance_source_end(pool, instance_id, Some(mark))
            .await
            .unwrap()
    );
}

/// The wall clock of a test instant: one fixed mapping per process, so the
/// window measured on the row follows the instants the tests pass.
fn wall(t: Instant) -> chrono::DateTime<chrono::Utc> {
    static BASE: std::sync::LazyLock<(Instant, chrono::DateTime<chrono::Utc>)> =
        std::sync::LazyLock::new(|| (Instant::now(), chrono::Utc::now()));
    let (base_t, base_wall) = *BASE;
    if t >= base_t {
        base_wall + chrono::Duration::from_std(t - base_t).unwrap()
    } else {
        base_wall - chrono::Duration::from_std(base_t - t).unwrap()
    }
}

/// #446 third review: OBS stopped on purpose 40 min ago (on the row), then
/// a publisher came back (the host was restarted meanwhile, so the tracker
/// starts fresh). The watch records the resume, and a later outage with no
/// new deliberate stop never re-reads the old stop and stops the delivery.
#[tokio::test]
async fn a_resumed_stop_is_not_read_back_at_a_later_outage() {
    let mut r = rig(0).await;
    persist_end(&r.watch.pool, r.instance_id, 40).await;
    *r.watch.app.write().await = None;
    let mut tracker = Tracker::default();
    let t0 = Instant::now();

    r.watch.inpoint.set_connected(true);
    r.watch.tick_at(&mut tracker, t0, wall(t0)).await;
    let rows = drain(&mut r.audit_rx);
    let resumed = rows
        .iter()
        .find(|row| row.action == Action::SourceResumed)
        .unwrap_or_else(|| panic!("the resume after a deliberate stop is not recorded: {rows:?}"));
    assert_eq!(resumed.instance_id, Some(r.instance_id));
    assert_eq!(resumed.event_id, Some(r.event_id));

    r.watch.inpoint.set_connected(false);
    r.watch
        .tick_at(&mut tracker, t0 + SETTLE, wall(t0 + SETTLE))
        .await;
    r.watch
        .tick_at(
            &mut tracker,
            t0 + Duration::from_secs(5 * 60),
            wall(t0 + Duration::from_secs(5 * 60)),
        )
        .await;

    assert!(
        delivering(&r).await,
        "an outage after a resumed deliberate stop auto-stopped the delivery"
    );
    assert_ne!(instance_status(&r).await, "deleted");
    r.mock.verify().await;
}

/// The resume is also recorded for a stop the watch announced itself (its
/// row may still sit in the audit channel), and only once per connect.
/// A publisher with no stop before it writes nothing.
#[tokio::test]
async fn the_resume_is_recorded_once_and_only_after_a_stop() {
    let mut r = rig(0).await;
    let mut tracker = Tracker::default();
    let t0 = Instant::now();
    r.watch.inpoint.set_connected(true);
    r.watch.tick_at(&mut tracker, t0, wall(t0)).await;
    assert!(
        !drain(&mut r.audit_rx)
            .iter()
            .any(|row| row.action == Action::SourceResumed),
        "a resume without a stop was recorded"
    );

    r.watch.inpoint.set_connected(false);
    r.watch
        .tick_at(&mut tracker, t0 + SETTLE, wall(t0 + SETTLE))
        .await;
    assert_eq!(
        r.watch
            .tick_at(&mut tracker, t0 + SETTLE * 2, wall(t0 + SETTLE * 2))
            .await,
        Some(3)
    );
    r.watch.inpoint.set_connected(true);
    r.watch
        .tick_at(&mut tracker, t0 + SETTLE * 3, wall(t0 + SETTLE * 3))
        .await;
    r.watch
        .tick_at(&mut tracker, t0 + SETTLE * 4, wall(t0 + SETTLE * 4))
        .await;

    let rows = drain(&mut r.audit_rx);
    assert_eq!(
        rows.iter()
            .filter(|row| row.action == Action::SourceResumed)
            .count(),
        1,
        "{rows:?}"
    );
    r.mock.verify().await;
}

#[path = "source_end_boot_tests.rs"]
mod boot;

#[path = "source_end_column_tests.rs"]
mod column;

#[path = "source_end_settle_tests.rs"]
mod settle;
