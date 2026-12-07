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

use std::sync::Arc;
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
    let instance_id = seed_instance(
        pool,
        HETZNER_ID,
        Some(event_id),
        status,
        minutes_since_health,
    )
    .await;
    (event_id, instance_id)
}

/// One instance row (server `hetzner_id`) in `status` for `event_id`, created
/// and last healthy `minutes_since_health` minutes ago.
async fn seed_instance(
    pool: &sqlx::SqlitePool,
    hetzner_id: i64,
    event_id: Option<i64>,
    status: &str,
    minutes_since_health: i64,
) -> i64 {
    let instance_id = db::create_delivery_instance(
        pool,
        hetzner_id,
        &format!("{NAME}-{hetzner_id}"),
        "127.0.0.1",
        "cpx42",
        event_id,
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
    instance_id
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
) -> (Arc<DeliveryOrchestrator>, mpsc::Receiver<AuditRow>) {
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
    (Arc::new(orch), rx)
}

async fn sweep(orch: &Arc<DeliveryOrchestrator>, ws: &broadcast::Sender<WsEvent>) {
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

/// The instance went `failed` on a host-side loss of contact (2.12.: the
/// host lost the VPS, the VPS kept running) and the event still delivers:
/// a VPS that answers again is RE-ARMED, so normal monitoring resumes. This
/// replaces `failed_instance_that_still_answers_health_is_kept`, which locked
/// in the bug: only refreshing the health time left the row `failed` forever
/// (no monitor, no boot re-arm, never torn down).
#[tokio::test]
async fn failed_instance_that_answers_health_while_the_event_delivers_is_rearmed() {
    let mock = MockServer::start().await;
    mount_list(&mock, vec![server_json(HETZNER_ID)]).await;
    mount_vps_and_s3(&mock, 200, 0).await;
    let pool = pool().await;
    let (event_id, instance_id) = seed(&pool, "failed", 3 * 60).await;
    let dir = tempfile::tempdir().unwrap();
    let (orch, mut rx) = orchestrator(pool.clone(), &mock, &dir);
    let (ws, _) = broadcast::channel(16);

    sweep(&orch, &ws).await;

    assert_eq!(
        status(&pool, instance_id).await,
        "delivering",
        "an answering VPS of a still-delivering event must be re-armed, not left failed"
    );
    assert!(delivering(&pool, event_id).await);
    let monitor = orch
        .poll_handles()
        .lock()
        .await
        .remove(&instance_id)
        .expect("no health monitor was restarted for the re-armed instance");
    monitor.abort();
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
    let rows = drain(&mut rx);
    let rearmed = rows
        .iter()
        .find(|r| r.action == Action::FailedDeliveryRearmed)
        .expect("no failed_delivery_rearmed audit row");
    assert_eq!(rearmed.event_id, Some(event_id));
    assert_eq!(rearmed.instance_id, Some(instance_id));
    assert_eq!(rearmed.detail["hetzner_id"], HETZNER_ID);
    assert!(
        rows.iter()
            .any(|r| r.action == Action::VpsReachable && r.instance_id == Some(instance_id)),
        "the VPS-reachability episode must end with its paired recovery: {rows:?}"
    );
    assert!(
        !rows
            .iter()
            .any(|r| r.action == Action::FailedDeliveryTornDown)
    );
    mock.verify().await;
}

/// An answering VPS whose event no longer delivers (operator stopped it, or
/// deactivated the event) serves nobody: it is torn down.
#[tokio::test]
async fn failed_instance_that_answers_health_after_the_event_stopped_is_torn_down() {
    let mock = MockServer::start().await;
    mount_list(&mock, vec![server_json(HETZNER_ID)]).await;
    mount_vps_and_s3(&mock, 200, 1).await;
    let pool = pool().await;
    let (event_id, instance_id) = seed(&pool, "failed", 3 * 60).await;
    db::update_streaming_event_flags(&pool, event_id, false, false)
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let (orch, mut rx) = orchestrator(pool.clone(), &mock, &dir);
    let (ws, _) = broadcast::channel(16);

    sweep(&orch, &ws).await;

    assert_eq!(status(&pool, instance_id).await, "deleted");
    assert!(orch.poll_handles().lock().await.is_empty());
    let rows = drain(&mut rx);
    assert!(
        rows.iter()
            .any(|r| r.action == Action::FailedDeliveryTornDown),
        "{rows:?}"
    );
    assert!(
        !rows
            .iter()
            .any(|r| r.action == Action::FailedDeliveryRearmed)
    );
    mock.verify().await;
}

/// An answering VPS with no event row behind it is torn down as well.
#[tokio::test]
async fn failed_instance_that_answers_health_without_an_event_is_torn_down() {
    let mock = MockServer::start().await;
    mount_list(&mock, vec![server_json(HETZNER_ID)]).await;
    mount_vps_and_s3(&mock, 200, 1).await;
    let pool = pool().await;
    let instance_id = seed_instance(&pool, HETZNER_ID, None, "failed", 3 * 60).await;
    let dir = tempfile::tempdir().unwrap();
    let (orch, _rx) = orchestrator(pool.clone(), &mock, &dir);
    let (ws, _) = broadcast::channel(16);

    sweep(&orch, &ws).await;

    assert_eq!(status(&pool, instance_id).await, "deleted");
    assert!(orch.poll_handles().lock().await.is_empty());
    mock.verify().await;
}

/// Race with Start / Stop: the row stops being `failed` while the sweep is
/// probing it (here `stop_delivery` writes `stopping` and owns the delete).
/// The sweep claims the row atomically and skips it: no second Hetzner
/// delete, no teardown row, the other path's status stays.
#[tokio::test]
async fn a_concurrent_status_change_makes_the_sweep_skip_the_teardown() {
    let mock = Arc::new(MockServer::start().await);
    mount_list(&mock, vec![server_json(HETZNER_ID)]).await;
    // A slow probe: the concurrent change lands while its answer is pending.
    Mock::given(method("GET"))
        .and(path("/api/health"))
        .respond_with(ResponseTemplate::new(503).set_delay(Duration::from_secs(5)))
        .mount(&mock)
        .await;
    Mock::given(method("DELETE"))
        .and(path(format!("/servers/{HETZNER_ID}")))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&mock)
        .await;
    let pool = pool().await;
    let (event_id, instance_id) = seed(&pool, "failed", 3 * 60).await;
    let dir = tempfile::tempdir().unwrap();
    let (orch, mut rx) = orchestrator(pool.clone(), &mock, &dir);
    let (ws, _) = broadcast::channel(16);

    let changer = {
        let (mock, pool) = (Arc::clone(&mock), pool.clone());
        tokio::spawn(async move {
            // Liveness bound only: wait for the probe, then change the row
            // while its delayed answer is still pending.
            tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    let probed = mock
                        .received_requests()
                        .await
                        .unwrap_or_default()
                        .iter()
                        .any(|r| r.url.path() == "/api/health");
                    if probed {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("the sweep never probed the VPS health");
            db::update_delivery_instance_status(&pool, instance_id, "stopping")
                .await
                .unwrap();
        })
    };

    sweep(&orch, &ws).await;
    changer.await.unwrap();

    assert_eq!(
        status(&pool, instance_id).await,
        "stopping",
        "the sweep overwrote a row another path had taken over"
    );
    assert!(delivering(&pool, event_id).await);
    let rows = drain(&mut rx);
    assert!(
        !rows
            .iter()
            .any(|r| r.action == Action::FailedDeliveryTornDown || r.action == Action::VpsDeleted),
        "{rows:?}"
    );
    mock.verify().await;
}

/// A newer instance row of the same event (an operator restart) owns the
/// event's delivering flag: tearing down the old `failed` row leaves it set.
#[tokio::test]
async fn teardown_keeps_the_delivering_flag_when_a_newer_instance_exists() {
    let mock = MockServer::start().await;
    mount_list(&mock, vec![server_json(HETZNER_ID)]).await;
    mount_vps_and_s3(&mock, 503, 1).await;
    let pool = pool().await;
    let (event_id, old_id) = seed(&pool, "failed", 3 * 60).await;
    // The newer row is `failed` too, but inside the grace (not reaped).
    let _newer = seed_instance(&pool, HETZNER_ID + 1, Some(event_id), "failed", 1).await;
    let dir = tempfile::tempdir().unwrap();
    let (orch, mut rx) = orchestrator(pool.clone(), &mock, &dir);
    let (ws, _) = broadcast::channel(16);

    sweep(&orch, &ws).await;

    assert_eq!(status(&pool, old_id).await, "deleted");
    assert!(
        delivering(&pool, event_id).await,
        "the old row's teardown cleared the flag a newer instance owns"
    );
    let told = drain(&mut rx)
        .into_iter()
        .find(|r| r.action == Action::FailedDeliveryTornDown)
        .expect("no teardown row");
    assert_eq!(told.detail["delivering_cleared"], false);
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

#[test]
fn same_flags_compares_both_flags() {
    let ev = |receiving, delivering| StreamingEvent {
        id: 1,
        name: "e".to_string(),
        received_bytes: 0,
        receiving_activated: receiving,
        delivering_activated: delivering,
        cache_delay_secs: None,
        created_from: None,
        rescue_video_url: None,
    };
    assert!(same_flags(&ev(true, true), &ev(true, true)));
    assert!(!same_flags(&ev(false, true), &ev(true, true)));
    assert!(!same_flags(&ev(true, false), &ev(true, true)));
}

/// Chunks 1..=3 of the event sent, and the deliberate end at chunk 3 on the
/// instance row `minutes_ago` (`delivery_instances.source_ended_at`).
async fn persist_source_end(
    pool: &sqlx::SqlitePool,
    event_id: i64,
    instance_id: i64,
    minutes_ago: i64,
) {
    for n in 0..3 {
        let id = db::insert_chunk(pool, event_id, &format!("/tmp/{n}.bin"), 10, "m", 2000)
            .await
            .unwrap();
        db::set_chunk_sent(pool, id).await.unwrap();
    }
    let mark = db::SourceEndMark {
        at: Utc::now() - chrono::Duration::minutes(minutes_ago),
        chunk_id: 3,
    };
    assert!(
        db::set_delivery_instance_source_end(pool, instance_id, Some(mark))
            .await
            .unwrap()
    );
}

/// The 2.12. case at the next boot, after the architecture rework: the VPS
/// of the failed instance still answers and the event still "delivers", but
/// its source ended on purpose 3 h ago. The sweep never stops inline (a
/// publisher may be reconnecting after the restart) and never re-arms: it
/// hands the instance to the source-end watch, which stops it after the
/// grace. Replaces `failed_instance_whose_source_ended_long_ago_is_stopped_not_rearmed`
/// (an inline stop from the audit-derived state).
#[tokio::test]
async fn failed_instance_whose_source_ended_long_ago_is_handed_to_the_watch() {
    let mock = MockServer::start().await;
    mount_list(&mock, vec![server_json(HETZNER_ID)]).await;
    mount_vps_and_s3(&mock, 200, 0).await;
    let pool = pool().await;
    let (event_id, instance_id) = seed(&pool, "failed", 3 * 60).await;
    persist_source_end(&pool, event_id, instance_id, 3 * 60).await;
    let dir = tempfile::tempdir().unwrap();
    let (orch, mut rx) = orchestrator(pool.clone(), &mock, &dir);
    let (ws, _) = broadcast::channel(16);

    sweep(&orch, &ws).await;

    assert_eq!(
        status(&pool, instance_id).await,
        "failed",
        "the sweep stopped inline or re-armed a delivery whose source ended long ago"
    );
    assert!(delivering(&pool, event_id).await);
    assert!(orch.poll_handles().lock().await.is_empty());
    let rows = drain(&mut rx);
    assert!(
        !rows
            .iter()
            .any(|r| r.action == Action::FailedDeliveryRearmed
                || r.action == Action::DeliveryAutoStoppedAfterSourceEnd
                || r.action == Action::FailedDeliveryTornDown),
        "{rows:?}"
    );
    mock.verify().await;
}

/// Review of #446: a failed row that answers while a NEWER instance of the
/// event exists is not the event's delivery any more. It is torn down, not
/// re-armed next to the newer one.
#[tokio::test]
async fn failed_instance_that_answers_but_is_not_the_newest_is_torn_down() {
    let mock = MockServer::start().await;
    mount_list(&mock, vec![server_json(HETZNER_ID)]).await;
    mount_vps_and_s3(&mock, 200, 1).await;
    let pool = pool().await;
    let (event_id, old_id) = seed(&pool, "failed", 3 * 60).await;
    let newer = seed_instance(&pool, HETZNER_ID + 1, Some(event_id), "delivering", 1).await;
    let dir = tempfile::tempdir().unwrap();
    let (orch, mut rx) = orchestrator(pool.clone(), &mock, &dir);
    let (ws, _) = broadcast::channel(16);

    sweep(&orch, &ws).await;

    assert_eq!(
        status(&pool, old_id).await,
        "deleted",
        "an older failed instance was re-armed next to the newer one"
    );
    assert!(!orch.poll_handles().lock().await.contains_key(&old_id));
    assert_eq!(status(&pool, newer).await, "delivering");
    assert!(delivering(&pool, event_id).await);
    assert!(
        !drain(&mut rx)
            .iter()
            .any(|r| r.action == Action::FailedDeliveryRearmed)
    );
    mock.verify().await;
}

/// The event row as the sweep read it.
async fn event_row(pool: &sqlx::SqlitePool, event_id: i64) -> StreamingEvent {
    db::get_streaming_event_by_id(pool, event_id)
        .await
        .unwrap()
        .unwrap()
}

/// [`DeliveryOrchestrator::clear_delivering_if_no_live_instance`] called
/// directly: whether it cleared, the flag after, and the WS events it sent.
async fn clear_after_teardown(
    pool: &sqlx::SqlitePool,
    event_id: i64,
    torn_down_id: i64,
    before: &StreamingEvent,
) -> (bool, bool, usize) {
    let mock = MockServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let (orch, _rx) = orchestrator(pool.clone(), &mock, &dir);
    let (ws, mut ws_rx) = broadcast::channel(16);
    let cleared = orch
        .clear_delivering_if_no_live_instance(event_id, torn_down_id, before, Some(&ws))
        .await;
    let mut sent = 0;
    while ws_rx.try_recv().is_ok() {
        sent += 1;
    }
    (cleared, delivering(pool, event_id).await, sent)
}

/// The torn-down row itself is still the event's newest non-deleted row (a
/// `stopping` mark): it is not "a newer instance", so the flag is cleared.
/// An older non-live row of the event clears it the same way.
#[tokio::test]
async fn the_torn_down_row_itself_or_an_older_dead_row_does_not_keep_the_flag() {
    for status in ["stopping", "failed"] {
        let pool = self::pool().await;
        let (event_id, instance_id) = seed(&pool, status, 3 * 60).await;
        let before = event_row(&pool, event_id).await;
        assert_eq!(
            clear_after_teardown(&pool, event_id, instance_id, &before).await,
            (true, false, 1),
            "the torn-down `{status}` row kept the flag"
        );
    }
    let pool = self::pool().await;
    let (event_id, older) = seed(&pool, "failed", 3 * 60).await;
    let torn_down = seed_instance(&pool, HETZNER_ID + 1, Some(event_id), "deleted", 1).await;
    assert!(older < torn_down);
    let before = event_row(&pool, event_id).await;
    assert_eq!(
        clear_after_teardown(&pool, event_id, torn_down, &before).await,
        (true, false, 1)
    );
}

/// A live (or spawning) row of the event owns the flag, even when older.
#[tokio::test]
async fn a_live_row_of_the_event_keeps_the_flag() {
    let pool = self::pool().await;
    let (event_id, live) = seed(&pool, "creating", 1).await;
    let torn_down = seed_instance(&pool, HETZNER_ID + 1, Some(event_id), "deleted", 1).await;
    assert!(live < torn_down);
    let before = event_row(&pool, event_id).await;
    assert_eq!(
        clear_after_teardown(&pool, event_id, torn_down, &before).await,
        (false, true, 0)
    );
}

/// An event that no longer delivers is left alone and nobody is told; so is
/// one whose flags changed since the sweep read them (an operator acted).
#[tokio::test]
async fn an_event_not_delivering_or_changed_since_the_read_is_left_alone() {
    let pool = self::pool().await;
    let (event_id, instance_id) = seed(&pool, "deleted", 3 * 60).await;
    db::update_streaming_event_flags(&pool, event_id, true, false)
        .await
        .unwrap();
    let before = event_row(&pool, event_id).await;
    assert_eq!(
        clear_after_teardown(&pool, event_id, instance_id, &before).await,
        (false, false, 0),
        "an event that does not deliver was cleared again"
    );

    let pool = self::pool().await;
    let (event_id, instance_id) = seed(&pool, "deleted", 3 * 60).await;
    let mut before = event_row(&pool, event_id).await;
    before.receiving_activated = false;
    assert_eq!(
        clear_after_teardown(&pool, event_id, instance_id, &before).await,
        (false, true, 0),
        "the flag was cleared although the event changed since the read"
    );
}
