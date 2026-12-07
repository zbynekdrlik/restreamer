//! #446 third review: a stop that dies after it marked the row `stopping`
//! (host power-off during the ~25 s log capture, a DB error, a dropped
//! future) must not leak the VPS, and two concurrent stops of one instance
//! delete it once.
//!
//! One wiremock server stands in for the VPS (`/api/stop`, `/api/logs`), the
//! Hetzner API and S3 (same pattern as `delivery_failed_reaper_tests.rs`).
//! A stop is held inside the log capture by a delayed `/api/logs` answer, so
//! a second caller reads the row while the first is still in flight.

use std::sync::Arc;
use std::time::Duration;

use rs_core::audit::{Action, AuditRow};
use rs_core::config::Config;
use rs_core::db;
use serde_json::json;
use tokio::sync::{broadcast, mpsc};
use wiremock::matchers::{method, path, path_regex};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::*;
use crate::delivery_log_capture::LogCaptureEnv;

const HETZNER_ID: i64 = 178693452;
const BUCKET: &str = "log-bucket";
/// How long `/api/logs` holds a stop inside the log capture.
const HOLD: Duration = Duration::from_secs(3);

struct Rig {
    pool: sqlx::SqlitePool,
    orch: Arc<DeliveryOrchestrator>,
    audit_rx: mpsc::Receiver<AuditRow>,
    mock: MockServer,
    event_id: i64,
    instance_id: i64,
    _dir: tempfile::TempDir,
}

/// A delivering event whose instance has `status`. `/api/logs` answers
/// after `hold`; the Hetzner DELETE is expected `deletes` times.
async fn rig(status: &str, hold: Duration, deletes: u64) -> Rig {
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    let event_id = db::upsert_streaming_event(&pool, "Koncert vonku-2026-12-02")
        .await
        .unwrap();
    db::update_streaming_event_flags(&pool, event_id, true, true)
        .await
        .unwrap();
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
    db::update_delivery_instance_status(&pool, instance_id, status)
        .await
        .unwrap();

    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/stop"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&mock)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/logs"))
        .respond_with(ResponseTemplate::new(503).set_delay(hold))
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
    Mock::given(method("GET"))
        .and(path("/servers"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "servers": [] })))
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
    let (audit_tx, audit_rx) = mpsc::channel(256);
    let orch = DeliveryOrchestrator::with_base_url(pool.clone(), config, &mock.uri())
        .with_audit_tx(audit_tx)
        .with_log_capture_env(LogCaptureEnv {
            vps_http_port: mock.address().port(),
            log_dir: dir.path().to_path_buf(),
        });
    Rig {
        pool,
        orch: Arc::new(orch),
        audit_rx,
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

async fn status(r: &Rig) -> String {
    db::get_delivery_instance(&r.pool, r.instance_id)
        .await
        .unwrap()
        .unwrap()
        .status
}

async fn delivering(r: &Rig) -> bool {
    db::get_streaming_event_by_id(&r.pool, r.event_id)
        .await
        .unwrap()
        .unwrap()
        .delivering_activated
}

/// Start an operator stop and return once it is held inside the log
/// capture (the mock received its `/api/logs` GET).
async fn stop_held_in_capture(r: &Rig) -> tokio::task::JoinHandle<StopOutcome> {
    let orch = Arc::clone(&r.orch);
    let event_id = r.event_id;
    let first = tokio::spawn(async move { orch.stop_delivery(event_id).await.unwrap() });
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let seen = r
                .mock
                .received_requests()
                .await
                .unwrap_or_default()
                .iter()
                .any(|q| q.url.path() == "/api/logs");
            if seen {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the first stop never reached the log capture");
    first
}

/// Two stops of one instance at the same moment: the second reads the row
/// while the first is held inside the capture, and finds it in flight. The
/// VPS is deleted once.
#[tokio::test]
async fn two_concurrent_stops_delete_the_vps_once() {
    let mut r = rig("delivering", HOLD, 1).await;
    let first = stop_held_in_capture(&r).await;

    let second = r.orch.stop_delivery(r.event_id).await.unwrap();
    assert_eq!(
        second,
        StopOutcome::AlreadyStopping,
        "a second stop while the first is in flight must not tear down again"
    );
    assert_eq!(first.await.unwrap(), StopOutcome::Stopped);

    assert_eq!(status(&r).await, "deleted");
    let rows = drain(&mut r.audit_rx);
    assert_eq!(
        rows.iter()
            .filter(|row| row.action == Action::VpsDeleted)
            .count(),
        1,
        "two stops both deleted the VPS: {rows:?}"
    );
    r.mock.verify().await;
}

/// A stop died after it marked the row `stopping` (the host lost power
/// during the capture). The operator presses Stop again: the teardown runs.
#[tokio::test]
async fn an_operator_stop_on_an_orphaned_stopping_row_deletes_the_vps() {
    let mut r = rig("stopping", Duration::ZERO, 1).await;

    let outcome = r.orch.stop_delivery(r.event_id).await.unwrap();

    assert_eq!(outcome, StopOutcome::Stopped);
    assert_eq!(status(&r).await, "deleted");
    assert!(
        drain(&mut r.audit_rx)
            .iter()
            .any(|row| row.action == Action::VpsDeleted)
    );
    r.mock.verify().await;
}

/// A stop of a row that another path already deleted finds no instance:
/// nothing is torn down again and nobody is told.
#[tokio::test]
async fn a_stop_of_an_already_deleted_row_finds_no_instance() {
    let mut r = rig("deleted", Duration::ZERO, 0).await;

    let outcome = r
        .orch
        .stop_instance(r.event_id, r.instance_id, "operator_stop")
        .await
        .unwrap();

    assert_eq!(outcome, StopOutcome::NoInstance);
    assert_eq!(status(&r).await, "deleted");
    assert!(drain(&mut r.audit_rx).is_empty());
    r.mock.verify().await;
}

/// `join` waits for every background stop still running, also one spawned
/// before a later one (spawning prunes only the FINISHED handles).
#[tokio::test]
async fn join_waits_for_an_earlier_background_stop_still_running() {
    let tracker = StopTracker::default();
    let (release, held) = tokio::sync::oneshot::channel::<()>();
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = Arc::clone(&done);
    tracker.spawn(async move {
        let _ = held.await;
        flag.store(true, std::sync::atomic::Ordering::SeqCst);
    });
    tracker.spawn(async {});
    // The first stop ends only after a while: a join that lost its handle
    // returns before it.
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        let _ = release.send(());
    });

    tokio::time::timeout(Duration::from_secs(10), tracker.join())
        .await
        .expect("join never returned");
    assert!(
        done.load(std::sync::atomic::Ordering::SeqCst),
        "join returned while the first background stop still ran"
    );
}

/// The crash case: the row is `stopping`, the VPS alive, the host boots.
/// Boot reconcile finishes the teardown and the dashboard goes idle.
#[tokio::test]
async fn boot_reconcile_finishes_an_orphaned_stop() {
    let r = rig("stopping", Duration::ZERO, 1).await;

    tokio::time::timeout(
        Duration::from_secs(60),
        r.orch.reconcile_delivery_on_boot(broadcast::channel(16).0),
    )
    .await
    .expect("boot reconcile stalled")
    .unwrap();
    tokio::time::timeout(Duration::from_secs(60), r.orch.join_background_stops())
        .await
        .expect("the background stop stalled");

    assert_eq!(
        status(&r).await,
        "deleted",
        "boot left a stopping row (and its VPS) alone"
    );
    assert!(
        !delivering(&r).await,
        "the dashboard still shows it delivering"
    );
    r.mock.verify().await;
}

/// The same orphaned `stopping` row found by the failed-instance sweep (the
/// host stayed up, the stop future was dropped).
#[tokio::test]
async fn the_failed_reaper_finishes_an_orphaned_stop() {
    let r = rig("stopping", Duration::ZERO, 1).await;

    tokio::time::timeout(
        Duration::from_secs(60),
        r.orch.reap_failed_delivery_instances(None),
    )
    .await
    .expect("the sweep stalled");

    assert_eq!(status(&r).await, "deleted");
    r.mock.verify().await;
}

/// A `stopping` row whose stop is still in flight is not an orphan: the
/// sweep leaves it to its owner and the VPS is deleted once.
#[tokio::test]
async fn the_failed_reaper_leaves_a_stop_in_flight_alone() {
    let r = rig("delivering", HOLD, 1).await;
    let first = stop_held_in_capture(&r).await;

    r.orch.reap_failed_delivery_instances(None).await;
    assert_eq!(first.await.unwrap(), StopOutcome::Stopped);

    assert_eq!(status(&r).await, "deleted");
    r.mock.verify().await;
}

/// The auto-stop meets an operator Stop in flight: it stopped nothing, so it
/// writes no `delivery_auto_stopped_after_source_end` row, sends no alert and
/// leaves the flag to the operator's Stop.
#[tokio::test]
async fn an_auto_stop_that_finds_a_stop_in_flight_claims_nothing() {
    let mut r = rig("delivering", HOLD, 1).await;
    let first = stop_held_in_capture(&r).await;
    let event = db::get_streaming_event_by_id(&r.pool, r.event_id)
        .await
        .unwrap()
        .unwrap();

    let (audit_tx, mut auto_rx) = mpsc::channel(16);
    let stopped = r
        .orch
        .stop_after_source_end(
            Some(&audit_tx),
            None,
            &event,
            r.instance_id,
            Duration::from_secs(40 * 60),
            "watch",
        )
        .await;

    assert!(!stopped, "the auto-stop claimed a stop it did not do");
    assert!(delivering(&r).await, "the auto-stop cleared the flag");
    assert!(
        !drain(&mut auto_rx)
            .iter()
            .any(|row| row.action == Action::DeliveryAutoStoppedAfterSourceEnd),
        "the operator is told about an auto-stop that did not happen"
    );
    first.await.unwrap();
    drain(&mut r.audit_rx);
    r.mock.verify().await;
}

/// No instance left to stop: nothing was stopped, nothing is claimed.
#[tokio::test]
async fn an_auto_stop_without_an_instance_claims_nothing() {
    let r = rig("deleted", Duration::ZERO, 0).await;
    let event = db::get_streaming_event_by_id(&r.pool, r.event_id)
        .await
        .unwrap()
        .unwrap();
    let (audit_tx, mut auto_rx) = mpsc::channel(16);

    let stopped = r
        .orch
        .stop_after_source_end(
            Some(&audit_tx),
            None,
            &event,
            r.instance_id,
            Duration::from_secs(40 * 60),
            "boot",
        )
        .await;

    assert!(!stopped);
    assert!(delivering(&r).await);
    assert!(
        !drain(&mut auto_rx)
            .iter()
            .any(|row| row.action == Action::DeliveryAutoStoppedAfterSourceEnd)
    );
    assert_eq!(
        r.orch.stop_delivery(r.event_id).await.unwrap(),
        StopOutcome::NoInstance
    );
    r.mock.verify().await;
}

/// #446 fourth review: the spawn path rewrites the row status on its own
/// (`creating -> booting -> initializing -> delivering`, unconditional
/// writes) and the health monitor writes `failed`. A Stop whose row status
/// changed between its read and its `stopping` mark used to return
/// `AlreadyStopping` and do nothing: the operator's Stop then cleared the
/// flag while the VPS billed on with a live row no sweep ever reaps. A stop
/// of a row that is not `deleted` always tears it down.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_while_the_spawn_rewrites_the_status_still_deletes_the_vps() {
    let r = rig("booting", Duration::ZERO, 1).await;
    let pool = r.pool.clone();
    let instance_id = r.instance_id;
    let spawn_path = tokio::spawn(async move {
        loop {
            for s in ["booting", "initializing"] {
                db::update_delivery_instance_status(&pool, instance_id, s)
                    .await
                    .unwrap();
                tokio::task::yield_now().await;
            }
        }
    });

    let mut outcomes = Vec::new();
    for _ in 0..20 {
        let outcome = r.orch.stop_delivery(r.event_id).await.unwrap();
        outcomes.push(outcome);
        if outcome == StopOutcome::Stopped {
            break;
        }
    }
    spawn_path.abort();

    assert_eq!(
        outcomes.first(),
        Some(&StopOutcome::Stopped),
        "a Stop lost to a status write of the spawn path: {outcomes:?}"
    );
    r.mock.verify().await;
}

/// #446 fourth review: the operator starts again while an auto-stop is held
/// in the log capture of the old instance (Start takes the `stopping` row as
/// stale and creates a new instance). The auto-stop must not clear the
/// delivering flag of the operator's new delivery.
#[tokio::test]
async fn an_auto_stop_keeps_the_flag_of_a_newer_instance_started_meanwhile() {
    let r = rig("delivering", HOLD, 1).await;
    let event = db::get_streaming_event_by_id(&r.pool, r.event_id)
        .await
        .unwrap()
        .unwrap();
    let orch = Arc::clone(&r.orch);
    let (audit_tx, _auto_rx) = mpsc::channel(16);
    let auto = tokio::spawn(async move {
        orch.stop_after_source_end(
            Some(&audit_tx),
            None,
            &event,
            r.instance_id,
            Duration::from_secs(40 * 60),
            "watch",
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        while !r
            .mock
            .received_requests()
            .await
            .unwrap_or_default()
            .iter()
            .any(|q| q.url.path() == "/api/logs")
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the auto-stop never reached the log capture");
    let newer = db::create_delivery_instance(
        &r.pool,
        HETZNER_ID + 1,
        "rs-delivery-evt9396",
        "127.0.0.2",
        "cpx42",
        Some(r.event_id),
        "vps-token-2",
    )
    .await
    .unwrap();
    db::update_delivery_instance_status(&r.pool, newer, "delivering")
        .await
        .unwrap();

    assert!(
        auto.await.unwrap(),
        "the auto-stop did not stop the old one"
    );

    assert_eq!(status(&r).await, "deleted");
    assert!(
        delivering(&r).await,
        "the auto-stop of the old instance cleared the flag of the new delivery"
    );
    r.mock.verify().await;
}

/// #446 fourth review: the verdict (boot, failed reaper, watch) names the
/// instance whose window ran out. A newer instance the operator started
/// after the verdict is never the one stopped: the old one is torn down, the
/// new VPS and the flag stay.
#[tokio::test]
async fn an_auto_stop_stops_only_the_instance_whose_window_ran_out() {
    let r = rig("failed", Duration::ZERO, 1).await;
    let newer = db::create_delivery_instance(
        &r.pool,
        HETZNER_ID + 1,
        "rs-delivery-evt9396",
        "127.0.0.2",
        "cpx42",
        Some(r.event_id),
        "vps-token-2",
    )
    .await
    .unwrap();
    db::update_delivery_instance_status(&r.pool, newer, "delivering")
        .await
        .unwrap();
    let event = db::get_streaming_event_by_id(&r.pool, r.event_id)
        .await
        .unwrap()
        .unwrap();

    let stopped = r
        .orch
        .stop_after_source_end(
            None,
            None,
            &event,
            r.instance_id,
            Duration::from_secs(40 * 60),
            "failed_reaper",
        )
        .await;

    assert!(stopped);
    assert_eq!(status(&r).await, "deleted");
    let newer_row = db::get_delivery_instance(&r.pool, newer)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        newer_row.status, "delivering",
        "the new delivery was stopped"
    );
    let newer_deleted = r
        .mock
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .any(|q| {
            q.method.as_str() == "DELETE" && q.url.path() == format!("/servers/{}", HETZNER_ID + 1)
        });
    assert!(!newer_deleted, "the VPS of the new delivery was deleted");
    assert!(
        delivering(&r).await,
        "the flag of the new delivery was cleared"
    );
    r.mock.verify().await;
}
