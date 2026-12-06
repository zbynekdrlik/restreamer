//! #446 regression: a `failed` delivery instance whose VPS stopped answering
//! must not keep running (and billing) on Hetzner, and the dashboard must not
//! keep showing its event as delivering.
//!
//! 2.12.2026, event 9396: the instance went `failed` after its last host
//! health at 20:51, the VPS ran ~3 days until a manual stop on 5.12., the
//! dashboard still showed receiving + delivering, and the #352 orphan reaper
//! ignored the server because a `failed` row still tracked it.
//!
//! One wiremock server stands in for the Hetzner API, S3 and the VPS HTTP API
//! (same pattern as `delivery_log_reap_tests.rs`).

use std::time::Duration;

use chrono::{TimeZone, Utc};
use rs_core::audit::{Action, AuditRow};
use rs_core::config::Config;
use rs_core::db;
use rs_core::models::WsEvent;
use serde_json::json;
use tokio::sync::{broadcast, mpsc};
use wiremock::matchers::{method, path, path_regex, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::*;
use crate::delivery_log_capture::LogCaptureEnv;

const HETZNER_ID: i64 = 178693452;
const BUCKET: &str = "log-bucket";
const THIS_UUID: &str = "test-uuid-00000000";
const NAME: &str = "rs-delivery-evt9396";

fn server_json(id: i64) -> serde_json::Value {
    json!({
        "id": id,
        "name": NAME,
        "status": "running",
        "public_net": {"ipv4": {"ip": "127.0.0.1"}, "ipv6": {"ip": "::1"}},
        "server_type": {"name": "cpx42", "description": "CPX42"},
        "created": "2026-12-02T16:17:00+00:00",
        "labels": {"app": "restreamer", "client_uuid": THIS_UUID}
    })
}

/// The paginated `GET /servers` list (page 1 -> `servers`, page 2 -> empty).
async fn mount_list(mock: &MockServer, servers: Vec<serde_json::Value>) {
    Mock::given(method("GET"))
        .and(path("/servers"))
        .and(query_param("page", "1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "servers": servers })))
        .mount(mock)
        .await;
    Mock::given(method("GET"))
        .and(path("/servers"))
        .and(query_param("page", "2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "servers": [] })))
        .mount(mock)
        .await;
}

/// VPS health (`health_status`), VPS log 503, S3 log 404, S3 log DELETE 204,
/// and the Hetzner DELETE expected `deletes` times.
async fn mount_vps_and_s3(mock: &MockServer, health_status: u16, deletes: u64) {
    Mock::given(method("GET"))
        .and(path("/api/health"))
        .respond_with(ResponseTemplate::new(health_status))
        .mount(mock)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/logs"))
        .respond_with(ResponseTemplate::new(503))
        .mount(mock)
        .await;
    Mock::given(method("GET"))
        .and(path_regex(format!(r"^/{BUCKET}/delivery-logs/")))
        .respond_with(ResponseTemplate::new(404))
        .mount(mock)
        .await;
    Mock::given(method("DELETE"))
        .and(path_regex(format!(r"^/{BUCKET}/delivery-logs/")))
        .respond_with(ResponseTemplate::new(204))
        .mount(mock)
        .await;
    Mock::given(method("DELETE"))
        .and(path(format!("/servers/{HETZNER_ID}")))
        .respond_with(ResponseTemplate::new(200))
        .expect(deletes)
        .mount(mock)
        .await;
}

/// A delivering event with one instance in `status`, created and last healthy
/// `minutes_since_health` minutes ago.
async fn seed(pool: &sqlx::SqlitePool, status: &str, minutes_since_health: i64) -> (i64, i64) {
    let event_id = db::create_streaming_event(pool, "Koncert vonku-2026-12-02")
        .await
        .unwrap();
    db::update_streaming_event_flags(pool, event_id, true, true)
        .await
        .unwrap();
    let instance_id = db::create_delivery_instance(
        pool,
        HETZNER_ID,
        NAME,
        "127.0.0.1",
        "cpx42",
        Some(event_id),
        "tok",
    )
    .await
    .unwrap();
    db::update_delivery_instance_status(pool, instance_id, status)
        .await
        .unwrap();
    let ago = format!("-{minutes_since_health} minutes");
    sqlx::query(
        "UPDATE delivery_instances SET created_at = datetime('now', ?1, '-5 minutes'), \
         last_health_at = datetime('now', ?1) WHERE id = ?2",
    )
    .bind(&ago)
    .bind(instance_id)
    .execute(pool)
    .await
    .unwrap();
    (event_id, instance_id)
}

async fn pool() -> sqlx::SqlitePool {
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    pool
}

fn orchestrator(
    pool: sqlx::SqlitePool,
    mock: &MockServer,
    dir: &tempfile::TempDir,
) -> (DeliveryOrchestrator, mpsc::Receiver<AuditRow>) {
    let mut config = Config::for_testing();
    config.s3.endpoint = mock.uri();
    config.s3.bucket = BUCKET.to_string();
    let (tx, rx) = mpsc::channel(256);
    let orch = DeliveryOrchestrator::with_base_url(pool, config, &mock.uri())
        .with_audit_tx(tx)
        .with_log_capture_env(LogCaptureEnv {
            vps_http_port: mock.address().port(),
            log_dir: dir.path().to_path_buf(),
        });
    (orch, rx)
}

async fn sweep(orch: &DeliveryOrchestrator, ws: &broadcast::Sender<WsEvent>) {
    tokio::time::timeout(
        Duration::from_secs(60),
        orch.reap_failed_delivery_instances(Some(ws)),
    )
    .await
    .expect("failed-instance sweep stalled");
}

fn drain(rx: &mut mpsc::Receiver<AuditRow>) -> Vec<AuditRow> {
    let mut rows = Vec::new();
    while let Ok(r) = rx.try_recv() {
        rows.push(r);
    }
    rows
}

async fn delivering(pool: &sqlx::SqlitePool, event_id: i64) -> bool {
    db::get_streaming_event_by_id(pool, event_id)
        .await
        .unwrap()
        .unwrap()
        .delivering_activated
}

async fn status(pool: &sqlx::SqlitePool, instance_id: i64) -> String {
    db::get_delivery_instance(pool, instance_id)
        .await
        .unwrap()
        .unwrap()
        .status
}

/// The 9396 case: `failed`, unreachable, no health for hours. The VPS is
/// deleted through the normal stop path (log capture first), the dashboard
/// flag is cleared, and the operator is told.
#[tokio::test]
async fn failed_instance_without_health_is_torn_down_and_the_dashboard_stops_delivering() {
    let mock = MockServer::start().await;
    mount_list(&mock, vec![server_json(HETZNER_ID)]).await;
    mount_vps_and_s3(&mock, 503, 1).await;
    let pool = pool().await;
    let (event_id, instance_id) = seed(&pool, "failed", 3 * 60).await;
    let dir = tempfile::tempdir().unwrap();
    let (orch, mut rx) = orchestrator(pool.clone(), &mock, &dir);
    let (ws, mut ws_rx) = broadcast::channel(16);

    sweep(&orch, &ws).await;

    assert_eq!(
        status(&pool, instance_id).await,
        "deleted",
        "a failed instance with no health for 3 h must be torn down"
    );
    assert!(
        !delivering(&pool, event_id).await,
        "the dashboard must not keep showing a torn-down delivery as delivering"
    );
    let rows = drain(&mut rx);
    let deleted = rows
        .iter()
        .find(|r| r.action == Action::VpsDeleted)
        .expect("no vps_deleted row for the torn-down VPS");
    assert_eq!(deleted.detail["reason"], "failed_no_health");
    assert!(
        rows.iter().any(|r| r.action == Action::DeliveryLogLost),
        "the #449 log capture must run before the delete: {rows:?}"
    );
    let told = rows
        .iter()
        .find(|r| r.action == Action::FailedDeliveryTornDown)
        .expect("the operator was not told about the teardown");
    assert_eq!(told.event_id, Some(event_id));
    assert_eq!(told.detail["hetzner_id"], HETZNER_ID);
    assert!(told.detail["secs_without_health"].as_u64().unwrap() >= 3 * 3600 - 60);
    let mut deactivated = false;
    while let Ok(ev) = ws_rx.try_recv() {
        if let WsEvent::StreamingEvent {
            action, delivering, ..
        } = ev
        {
            deactivated |= action == "delivering_deactivated" && !delivering;
        }
    }
    assert!(
        deactivated,
        "no delivering_deactivated WS event for the dashboard"
    );
    mock.verify().await;
}

/// Never on a blip: a `failed` instance whose VPS still answers its health is
/// kept (it may be pushing the rescue clip), and its health time is refreshed.
#[tokio::test]
async fn failed_instance_that_still_answers_health_is_kept() {
    let mock = MockServer::start().await;
    mount_list(&mock, vec![server_json(HETZNER_ID)]).await;
    mount_vps_and_s3(&mock, 200, 0).await;
    let pool = pool().await;
    let (event_id, instance_id) = seed(&pool, "failed", 3 * 60).await;
    let dir = tempfile::tempdir().unwrap();
    let (orch, mut rx) = orchestrator(pool.clone(), &mock, &dir);
    let (ws, _) = broadcast::channel(16);

    sweep(&orch, &ws).await;

    assert_eq!(status(&pool, instance_id).await, "failed");
    assert!(delivering(&pool, event_id).await);
    let inst = db::get_delivery_instance(&pool, instance_id)
        .await
        .unwrap()
        .unwrap();
    let since =
        rs_core::long_stream::elapsed_secs(inst.last_health_at.as_deref().unwrap(), Utc::now())
            .unwrap();
    assert!(
        since < 60,
        "the answering VPS's health time was not refreshed"
    );
    assert!(
        !drain(&mut rx)
            .iter()
            .any(|r| r.action == Action::FailedDeliveryTornDown)
    );
    mock.verify().await;
}

/// Inside the grace (last health 5 min ago) nothing is touched.
#[tokio::test]
async fn recently_failed_instance_is_left_alone() {
    let mock = MockServer::start().await;
    mount_list(&mock, vec![server_json(HETZNER_ID)]).await;
    mount_vps_and_s3(&mock, 503, 0).await;
    let pool = pool().await;
    let (event_id, instance_id) = seed(&pool, "failed", 5).await;
    let dir = tempfile::tempdir().unwrap();
    let (orch, _rx) = orchestrator(pool.clone(), &mock, &dir);
    let (ws, _) = broadcast::channel(16);

    sweep(&orch, &ws).await;

    assert_eq!(status(&pool, instance_id).await, "failed");
    assert!(delivering(&pool, event_id).await);
    mock.verify().await;
}

/// A live (`delivering`) instance is the health monitor's, never the reaper's.
#[tokio::test]
async fn delivering_instance_is_never_reaped() {
    let mock = MockServer::start().await;
    mount_list(&mock, vec![server_json(HETZNER_ID)]).await;
    mount_vps_and_s3(&mock, 503, 0).await;
    let pool = pool().await;
    let (event_id, instance_id) = seed(&pool, "delivering", 3 * 60).await;
    let dir = tempfile::tempdir().unwrap();
    let (orch, _rx) = orchestrator(pool.clone(), &mock, &dir);
    let (ws, _) = broadcast::channel(16);

    sweep(&orch, &ws).await;

    assert_eq!(status(&pool, instance_id).await, "delivering");
    assert!(delivering(&pool, event_id).await);
    mock.verify().await;
}

/// Fail-closed: a Hetzner list error (host internet down) touches nothing.
#[tokio::test]
async fn hetzner_list_error_touches_nothing() {
    let mock = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/servers"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&mock)
        .await;
    mount_vps_and_s3(&mock, 503, 0).await;
    let pool = pool().await;
    let (event_id, instance_id) = seed(&pool, "failed", 3 * 60).await;
    let dir = tempfile::tempdir().unwrap();
    let (orch, _rx) = orchestrator(pool.clone(), &mock, &dir);
    let (ws, _) = broadcast::channel(16);

    sweep(&orch, &ws).await;

    assert_eq!(status(&pool, instance_id).await, "failed");
    assert!(delivering(&pool, event_id).await);
    mock.verify().await;
}

/// A `failed` row whose server is already gone from Hetzner bills nothing:
/// the row is closed and the dashboard flag cleared, no Hetzner DELETE.
#[tokio::test]
async fn failed_row_without_a_server_is_closed_without_a_delete() {
    let mock = MockServer::start().await;
    mount_list(&mock, vec![]).await;
    mount_vps_and_s3(&mock, 503, 0).await;
    let pool = pool().await;
    let (event_id, instance_id) = seed(&pool, "failed", 3 * 60).await;
    let dir = tempfile::tempdir().unwrap();
    let (orch, _rx) = orchestrator(pool.clone(), &mock, &dir);
    let (ws, _) = broadcast::channel(16);

    sweep(&orch, &ws).await;

    assert_eq!(status(&pool, instance_id).await, "deleted");
    assert!(!delivering(&pool, event_id).await);
    mock.verify().await;
}

#[test]
fn teardown_due_only_for_failed_past_the_grace() {
    let now = Utc.with_ymd_and_hms(2026, 12, 2, 21, 0, 0).unwrap();
    let grace = FAILED_TEARDOWN_GRACE_SECS;
    // Last health 20:51 -> 9 min: inside the grace.
    assert_eq!(
        failed_teardown_due(
            "failed",
            Some("2026-12-02 20:51:00"),
            "2026-12-02 16:17:00",
            now,
            grace
        ),
        None
    );
    // 31 min without health.
    assert_eq!(
        failed_teardown_due(
            "failed",
            Some("2026-12-02 20:29:00"),
            "2026-12-02 16:17:00",
            now,
            grace
        ),
        Some(31 * 60)
    );
    // Exactly the grace counts.
    assert_eq!(
        failed_teardown_due(
            "failed",
            Some("2026-12-02 20:30:00"),
            "2026-12-02 16:17:00",
            now,
            grace
        ),
        Some(30 * 60)
    );
    // Never healthy: counted from creation.
    assert_eq!(
        failed_teardown_due("failed", None, "2026-12-02 20:00:00", now, grace),
        Some(3600)
    );
    // Only `failed` rows.
    for s in [
        "delivering",
        "running",
        "booting",
        "initializing",
        "creating",
        "stopping",
        "deleted",
    ] {
        assert_eq!(
            failed_teardown_due(
                s,
                Some("2026-12-01 00:00:00"),
                "2026-12-01 00:00:00",
                now,
                grace
            ),
            None,
            "{s} must never be reaped"
        );
    }
    // Unparseable times are never torn down (fail-safe).
    assert_eq!(
        failed_teardown_due("failed", Some("garbage"), "garbage", now, grace),
        None
    );
}
