//! #449 review: the capture token must say whether the evidence is safe.
//!
//! * A repeat or racing stop of an instance whose log is already captured
//!   (a `delivery_logs` row exists) and whose S3 copy is already reaped must
//!   not raise a false Error-severity `delivery_log_lost` row.
//! * The S3 copy may be reaped only when the capture really persisted the log
//!   somewhere (DB row or disk file), or when there is nothing to keep (S3
//!   object absent). A log persisted nowhere, or an S3 fetch that errored,
//!   keeps the object: it may be the only copy.
//!
//! The tests call the capture + reap directly against one wiremock server that
//! stands in for the VPS HTTP API (`/api/logs` -> 503, the VPS is down) and S3.

use rs_core::audit::{Action, AuditRow};
use rs_core::config::Config;
use rs_core::db;
use rs_core::models::DeliveryInstance;
use tokio::sync::mpsc;
use wiremock::matchers::{method, path, path_regex};
use wiremock::{Mock, MockServer, ResponseTemplate};

use crate::delivery_log_capture::{
    LogCaptureEnv, capture_delivery_log_before_delete, cleanup_delivery_log_s3,
};

const BUCKET: &str = "log-bucket";
const NAME: &str = "rs-delivery-evt9400";

/// The S3 log object of instance `NAME`, matched by shape: the key carries a
/// per-instance suffix (#449), so the tests do not hard-code it.
fn key_path() -> String {
    format!(r"^/{BUCKET}/delivery-logs/{NAME}-[0-9a-f]{{16}}\.log$")
}

/// VPS down (503) + S3 log GET answering `get` + S3 log DELETE.
async fn mock_with_s3_get(get: ResponseTemplate) -> MockServer {
    let mock = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/logs"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&mock)
        .await;
    Mock::given(method("GET"))
        .and(path_regex(key_path()))
        .respond_with(get)
        .mount(&mock)
        .await;
    Mock::given(method("DELETE"))
        .and(path_regex(key_path()))
        .respond_with(ResponseTemplate::new(204))
        .mount(&mock)
        .await;
    mock
}

async fn seeded_instance() -> (sqlx::SqlitePool, DeliveryInstance) {
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    let event_id = db::create_streaming_event(&pool, "evt").await.unwrap();
    let id = db::create_delivery_instance(
        &pool,
        4242,
        NAME,
        "127.0.0.1",
        "cx23",
        Some(event_id),
        "tok",
    )
    .await
    .unwrap();
    let instance = db::get_delivery_instance(&pool, id)
        .await
        .unwrap()
        .expect("seeded row");
    (pool, instance)
}

fn config(mock: &MockServer) -> Config {
    let mut config = Config::for_testing();
    config.s3.endpoint = mock.uri();
    config.s3.bucket = BUCKET.to_string();
    config
}

fn env(mock: &MockServer, log_dir: std::path::PathBuf) -> LogCaptureEnv {
    LogCaptureEnv {
        vps_http_port: mock.address().port(),
        log_dir,
    }
}

async fn count(mock: &MockServer, verb: &str, key_regex: &str) -> usize {
    let re = regex::Regex::new(key_regex).unwrap();
    mock.received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .filter(|r| r.method.as_str() == verb && re.is_match(r.url.path()))
        .count()
}

fn lost_rows(rx: &mut mpsc::Receiver<AuditRow>) -> usize {
    let mut lost = 0;
    while let Ok(row) = rx.try_recv() {
        if row.action == Action::DeliveryLogLost {
            lost += 1;
        }
    }
    lost
}

/// A regular FILE where the log dir should be, so `create_dir_all` fails.
fn unwritable_dir(dir: &tempfile::TempDir) -> std::path::PathBuf {
    let blocker = dir.path().join("blocker");
    std::fs::write(&blocker, b"x").unwrap();
    blocker
}

async fn drop_log_table(pool: &sqlx::SqlitePool) {
    sqlx::query("DROP TABLE delivery_logs")
        .execute(pool)
        .await
        .unwrap();
}

/// Capture then reap, the order every delete path uses.
async fn capture_and_reap(
    mock: &MockServer,
    pool: &sqlx::SqlitePool,
    instance: &DeliveryInstance,
    env: &LogCaptureEnv,
) -> mpsc::Receiver<AuditRow> {
    let config = config(mock);
    let (tx, rx) = mpsc::channel(64);
    let token = capture_delivery_log_before_delete(&config, Some(&tx), pool, instance, env).await;
    cleanup_delivery_log_s3(&config, token).await;
    rx
}

/// Repeat stop: the log row exists and the S3 copy is gone (404). No capture,
/// no false `delivery_log_lost`, and the token still reaps.
#[tokio::test]
async fn an_already_captured_instance_is_not_reported_lost() {
    let mock = mock_with_s3_get(ResponseTemplate::new(404)).await;
    let (pool, instance) = seeded_instance().await;
    db::insert_delivery_log(&pool, instance.id, instance.event_id, "first stop log")
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();

    let mut rx = capture_and_reap(&mock, &pool, &instance, &env(&mock, dir.path().into())).await;

    assert_eq!(
        lost_rows(&mut rx),
        0,
        "a repeat stop of an already-captured instance raised a false delivery_log_lost"
    );
    assert_eq!(
        count(&mock, "GET", &key_path()).await,
        0,
        "the capture re-read S3 for an instance whose log is already persisted"
    );
    assert_eq!(
        count(&mock, "DELETE", &key_path()).await,
        1,
        "token must still reap"
    );
}

/// The S3 copy was fetched, but neither the DB insert nor the disk write
/// worked: the S3 object is the only copy and must stay.
#[tokio::test]
async fn a_log_persisted_nowhere_keeps_the_s3_object() {
    let mock = mock_with_s3_get(ResponseTemplate::new(200).set_body_string("vps log")).await;
    let (pool, instance) = seeded_instance().await;
    drop_log_table(&pool).await;
    let dir = tempfile::tempdir().unwrap();

    capture_and_reap(&mock, &pool, &instance, &env(&mock, unwritable_dir(&dir))).await;

    assert_eq!(count(&mock, "GET", &key_path()).await, 1, "capture read S3");
    assert_eq!(
        count(&mock, "DELETE", &key_path()).await,
        0,
        "the S3 log was reaped although the capture persisted it nowhere"
    );
}

/// An S3 GET error (not a 404) says nothing about the object: keep it.
#[tokio::test]
async fn an_s3_fetch_error_keeps_the_s3_object() {
    let mock = mock_with_s3_get(ResponseTemplate::new(500)).await;
    let (pool, instance) = seeded_instance().await;
    let dir = tempfile::tempdir().unwrap();

    let mut rx = capture_and_reap(&mock, &pool, &instance, &env(&mock, dir.path().into())).await;

    assert_eq!(lost_rows(&mut rx), 1, "the gap must still be loud");
    assert_eq!(
        count(&mock, "DELETE", &key_path()).await,
        0,
        "the S3 log was reaped although its fetch errored"
    );
}

/// Control: a log persisted to the DB only (disk dir unwritable) is safe.
#[tokio::test]
async fn a_log_persisted_to_the_db_only_is_reaped() {
    let mock = mock_with_s3_get(ResponseTemplate::new(200).set_body_string("vps log")).await;
    let (pool, instance) = seeded_instance().await;
    let dir = tempfile::tempdir().unwrap();

    capture_and_reap(&mock, &pool, &instance, &env(&mock, unwritable_dir(&dir))).await;

    assert_eq!(
        db::get_delivery_log(&pool, instance.id)
            .await
            .unwrap()
            .as_deref(),
        Some("vps log")
    );
    assert_eq!(count(&mock, "DELETE", &key_path()).await, 1);
}

/// Control: a log persisted to disk only (DB insert failed) is safe.
#[tokio::test]
async fn a_log_persisted_to_disk_only_is_reaped() {
    let mock = mock_with_s3_get(ResponseTemplate::new(200).set_body_string("vps log")).await;
    let (pool, instance) = seeded_instance().await;
    drop_log_table(&pool).await;
    let dir = tempfile::tempdir().unwrap();

    capture_and_reap(&mock, &pool, &instance, &env(&mock, dir.path().into())).await;

    assert_eq!(
        std::fs::read_dir(dir.path()).unwrap().count(),
        1,
        "disk copy"
    );
    assert_eq!(count(&mock, "DELETE", &key_path()).await, 1);
}

/// The untagged key a VPS started by a pre-#449 host uploads to.
fn legacy_key_path() -> String {
    format!(r"^/{BUCKET}/delivery-logs/{NAME}\.log$")
}

/// Upgrade gap: a VPS started by an older host uploads to the legacy key
/// `delivery-logs/{name}.log`. The tagged key is 404, so the capture must
/// read the legacy key once, and the reap must delete that key.
#[tokio::test]
async fn a_legacy_key_log_is_captured_and_reaped() {
    let mock = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/logs"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&mock)
        .await;
    Mock::given(method("GET"))
        .and(path_regex(key_path()))
        .respond_with(ResponseTemplate::new(404))
        .mount(&mock)
        .await;
    Mock::given(method("GET"))
        .and(path_regex(legacy_key_path()))
        .respond_with(ResponseTemplate::new(200).set_body_string("legacy vps log"))
        .mount(&mock)
        .await;
    Mock::given(method("DELETE"))
        .and(path_regex(legacy_key_path()))
        .respond_with(ResponseTemplate::new(204))
        .mount(&mock)
        .await;
    let (pool, instance) = seeded_instance().await;
    let dir = tempfile::tempdir().unwrap();

    let mut rx = capture_and_reap(&mock, &pool, &instance, &env(&mock, dir.path().into())).await;

    assert_eq!(
        db::get_delivery_log(&pool, instance.id)
            .await
            .unwrap()
            .as_deref(),
        Some("legacy vps log"),
        "the legacy-key log of an older host's VPS was not captured"
    );
    assert_eq!(lost_rows(&mut rx), 0, "a captured log is not lost");
    assert_eq!(
        count(&mock, "DELETE", &legacy_key_path()).await,
        1,
        "the reap must delete the legacy key it read"
    );
    assert_eq!(count(&mock, "DELETE", &key_path()).await, 0);
}

/// The HTTP ring is only the session head + newest tail; the S3 copy is the
/// whole on-disk file. When S3 holds more, persist S3, then reap it.
#[tokio::test]
async fn a_longer_s3_log_beats_the_http_ring() {
    let mock = MockServer::start().await;
    // Newest-first, as /api/logs answers.
    Mock::given(method("GET"))
        .and(path("/api/logs"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "entries": [
                    {"level": "INFO", "target": "rs_delivery", "message": "tail"},
                    {"level": "INFO", "target": "rs_delivery", "message": "head"},
                ]
            })),
        )
        .mount(&mock)
        .await;
    let full = "head\nincident window line 1\nincident window line 2\ntail";
    Mock::given(method("GET"))
        .and(path_regex(key_path()))
        .respond_with(ResponseTemplate::new(200).set_body_string(full))
        .mount(&mock)
        .await;
    Mock::given(method("DELETE"))
        .and(path_regex(key_path()))
        .respond_with(ResponseTemplate::new(204))
        .mount(&mock)
        .await;
    let (pool, instance) = seeded_instance().await;
    let dir = tempfile::tempdir().unwrap();

    capture_and_reap(&mock, &pool, &instance, &env(&mock, dir.path().into())).await;

    assert_eq!(
        db::get_delivery_log(&pool, instance.id)
            .await
            .unwrap()
            .as_deref(),
        Some(full),
        "the short HTTP ring was persisted although S3 held the full log"
    );
    assert_eq!(count(&mock, "DELETE", &key_path()).await, 1);
}

/// HTTP returned the ring, but the S3 GET errored: the S3 object may be the
/// only FULL copy, so the reap keeps it.
#[tokio::test]
async fn an_s3_error_after_an_http_log_keeps_the_s3_object() {
    let mock = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/logs"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "entries": [{"level": "INFO", "target": "rs_delivery", "message": "ring"}]
            })),
        )
        .mount(&mock)
        .await;
    Mock::given(method("GET"))
        .and(path_regex(key_path()))
        .respond_with(ResponseTemplate::new(500))
        .mount(&mock)
        .await;
    Mock::given(method("DELETE"))
        .and(path_regex(key_path()))
        .respond_with(ResponseTemplate::new(204))
        .mount(&mock)
        .await;
    let (pool, instance) = seeded_instance().await;
    let dir = tempfile::tempdir().unwrap();

    capture_and_reap(&mock, &pool, &instance, &env(&mock, dir.path().into())).await;

    assert_eq!(
        db::get_delivery_log(&pool, instance.id)
            .await
            .unwrap()
            .as_deref(),
        Some("[INFO] rs_delivery ring"),
        "the HTTP log is still persisted"
    );
    assert_eq!(
        count(&mock, "DELETE", &key_path()).await,
        0,
        "the S3 log was reaped although its fetch errored"
    );
}
