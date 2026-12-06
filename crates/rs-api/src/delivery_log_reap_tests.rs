//! #449 regression: the #307 post-mortem log capture must run BEFORE the
//! per-VPS S3 log object is reaped, on EVERY path that deletes a delivery
//! instance.
//!
//! 5.12.2026, event 9396: the delivery instance was `failed` (VPS
//! unreachable) and the operator stopped it. `stop_delivery` gated the capture
//! on `is_delivery_active(status)`, so a `failed` row skipped it, yet the S3
//! reap ran unconditionally: `delivery-logs/rs-delivery-evt9396.log` (the only
//! copy of the 2.12. VPS log) was deleted with no `Captured VPS logs` line and
//! no `delivery_log_lost` row. The evidence for #449 was lost.
//!
//! The tests drive the real orchestrator paths against one wiremock server
//! that stands in for all three external services (Hetzner API, S3 and the
//! VPS HTTP API). The VPS `GET /api/logs` answers 503, so the HTTP capture
//! source fails deterministically (whatever listens on the host's own :8000)
//! and the capture must fall back to S3. The S3 object answers 404, so
//! the capture ends in the loud `delivery_log_lost` row (no disk write). The
//! assertions: the S3 log GET (capture) happened, it happened BEFORE the S3 log
//! DELETE (reap), and the `delivery_log_lost` audit row was emitted.

use std::time::Duration;

use rs_core::audit::{Action, AuditRow};
use rs_core::config::Config;
use rs_core::db;
use tokio::sync::mpsc;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use crate::delivery::DeliveryOrchestrator;
use crate::delivery_log_capture::LogCaptureEnv;

const HETZNER_ID: i64 = 4242;
const BUCKET: &str = "log-bucket";

fn log_key_path(instance_name: &str) -> String {
    format!("/{BUCKET}/delivery-logs/{instance_name}.log")
}

/// Hetzner DELETE + VPS log GET (503 = VPS down) + S3 log GET (404 = no S3
/// copy) + S3 log DELETE.
async fn mock_services(instance_name: &str) -> MockServer {
    let mock = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/logs"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&mock)
        .await;
    Mock::given(method("DELETE"))
        .and(path(format!("/servers/{HETZNER_ID}")))
        .respond_with(ResponseTemplate::new(200))
        .mount(&mock)
        .await;
    Mock::given(method("GET"))
        .and(path(log_key_path(instance_name)))
        .respond_with(ResponseTemplate::new(404))
        .mount(&mock)
        .await;
    Mock::given(method("DELETE"))
        .and(path(log_key_path(instance_name)))
        .respond_with(ResponseTemplate::new(204))
        .mount(&mock)
        .await;
    mock
}

/// Seed one delivery row with `status` for a fresh event.
async fn seed(pool: &sqlx::SqlitePool, instance_name: &str, status: &str) -> (i64, i64) {
    let event_id = db::create_streaming_event(pool, "evt").await.unwrap();
    let instance_id = db::create_delivery_instance(
        pool,
        HETZNER_ID,
        instance_name,
        // The VPS API port is the mock's (see `orchestrator`): its 503 makes
        // the HTTP capture fail deterministically.
        "127.0.0.1",
        "cx23",
        Some(event_id),
        "tok",
    )
    .await
    .unwrap();
    db::update_delivery_instance_status(pool, instance_id, status)
        .await
        .unwrap();
    (event_id, instance_id)
}

/// The capture env of every test: the VPS HTTP API is the mock (its port),
/// the disk copy goes to `dir`.
pub(crate) fn capture_env(mock: &MockServer, dir: &tempfile::TempDir) -> LogCaptureEnv {
    LogCaptureEnv {
        vps_http_port: mock.address().port(),
        log_dir: dir.path().to_path_buf(),
    }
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
        .with_log_capture_env(capture_env(mock, dir));
    (orch, rx)
}

/// Index of the first request matching `verb` + `p`, if any.
async fn request_index(mock: &MockServer, verb: &str, p: &str) -> Option<usize> {
    mock.received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .position(|r| r.method.as_str() == verb && r.url.path() == p)
}

/// The capture GET must precede the reap DELETE, and the lost row must exist.
async fn assert_captured_before_reap(
    mock: &MockServer,
    rx: &mut mpsc::Receiver<AuditRow>,
    instance_name: &str,
) {
    let key = log_key_path(instance_name);
    assert!(
        request_index(mock, "GET", "/api/logs").await.is_some(),
        "the HTTP capture never asked the mock VPS for its log"
    );
    let capture = request_index(mock, "GET", &key).await;
    let reap = request_index(mock, "DELETE", &key).await;
    assert!(
        capture.is_some(),
        "the #307 capture never read the S3 log copy before the instance was deleted \
         (requests: capture={capture:?} reap={reap:?})"
    );
    if let (Some(c), Some(r)) = (capture, reap) {
        assert!(c < r, "S3 log reaped (#{r}) before it was captured (#{c})");
    }
    let mut lost = 0;
    while let Ok(row) = rx.try_recv() {
        if row.action == Action::DeliveryLogLost {
            lost += 1;
            assert_eq!(row.detail["reason"], "s3_object_missing");
        }
    }
    assert_eq!(lost, 1, "expected exactly one delivery_log_lost audit row");
}

/// The 5.12. path: operator stop of a `failed` instance with an unreachable VPS.
#[tokio::test]
async fn stop_of_a_failed_instance_captures_the_log_before_the_s3_reap() {
    let name = "rs-delivery-evt9396";
    let mock = mock_services(name).await;
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    let (event_id, _) = seed(&pool, name, "failed").await;
    let dir = tempfile::tempdir().unwrap();
    let (orch, mut rx) = orchestrator(pool, &mock, &dir);

    tokio::time::timeout(Duration::from_secs(30), orch.stop_delivery(event_id))
        .await
        .expect("stop_delivery stalled")
        .unwrap();

    assert_captured_before_reap(&mock, &mut rx, name).await;
}

/// The stale-row path: `start_delivery` over a leftover `failed` row deletes
/// the old VPS (#244). The new VPS for the same event uploads to the SAME
/// S3 key, so the old log must be captured here or it is overwritten.
#[tokio::test]
async fn stale_row_cleanup_captures_the_log_before_deleting_the_vps() {
    let name = "rs-delivery-evt9397";
    let mock = mock_services(name).await;
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    let (event_id, instance_id) = seed(&pool, name, "failed").await;
    let dir = tempfile::tempdir().unwrap();
    let (orch, mut rx) = orchestrator(pool.clone(), &mock, &dir);

    // The later spawn errors out on the unmocked S3 wipe; only the stale-row
    // cleanup at the top of start_delivery matters here.
    let _ = tokio::time::timeout(Duration::from_secs(30), orch.start_delivery(event_id)).await;

    let row = db::get_delivery_instance(&pool, instance_id)
        .await
        .unwrap()
        .expect("stale row");
    assert_eq!(row.status, "deleted");
    assert_captured_before_reap(&mock, &mut rx, name).await;
}
