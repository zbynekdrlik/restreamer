use axum::body::Body;
use axum::http::Request;
use rs_core::audit::{Action, AuditRow};
use rs_core::config::Config;
use rs_core::models::{ComponentStatus, TlsStatus, WsEvent};
use tokio::sync::{broadcast, mpsc};
use tower::ServiceExt;

use super::*;
use crate::access_tests::req;
use crate::router::build_router;
use std::sync::Arc;

use super::get_status as get_status_handler;

const LAN: &str = "10.77.9.42:54000";

/// A state with a live audit channel (its receiver returned) and the machine
/// file pointed into `dir`.
async fn state_in(dir: &std::path::Path, config: Config) -> (AppState, mpsc::Receiver<AuditRow>) {
    let pool = rs_core::db::create_memory_pool().await.unwrap();
    rs_core::db::run_migrations(&pool).await.unwrap();
    let (ws_tx, _) = broadcast::channel::<WsEvent>(16);
    let (audit_tx, audit_rx) = mpsc::channel(64);
    let mut state = AppState::new(pool, config, ws_tx, audit_tx);
    state.machine_file = dir.join("machine.json");
    (state, audit_rx)
}

fn put(body: &str, peer: &str, ua: &str) -> Request<Body> {
    let mut r = req("PUT", "/api/state", peer, &[("user-agent", ua)]);
    *r.body_mut() = Body::from(body.to_string());
    r
}

async fn send(state: &AppState, request: Request<Body>) -> (StatusCode, serde_json::Value) {
    let resp = build_router(state.clone()).oneshot(request).await.unwrap();
    let code = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .unwrap();
    let json = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
    (code, json)
}

async fn get_status(state: &AppState) -> (StatusCode, serde_json::Value) {
    send(state, req("GET", "/api/status", LAN, &[])).await
}

async fn add_event(state: &AppState, name: &str, receiving: bool, delivering: bool) -> i64 {
    sqlx::query_scalar(
        "INSERT INTO streaming_events (name, receiving_activated, delivering_activated)
         VALUES (?1, ?2, ?3) RETURNING id",
    )
    .bind(name)
    .bind(receiving)
    .bind(delivering)
    .fetch_one(&state.pool)
    .await
    .unwrap()
}

fn drain(rx: &mut mpsc::Receiver<AuditRow>) -> Vec<AuditRow> {
    let mut rows = Vec::new();
    while let Ok(row) = rx.try_recv() {
        if row.action == Action::RigStateChanged {
            rows.push(row);
        }
    }
    rows
}

// --- judge ---------------------------------------------------------------

fn quiet() -> ServiceStatus {
    ServiceStatus {
        inpoint: ComponentStatus {
            state: "disconnected".into(),
            details: serde_json::json!({ "rtmp_bind_error": null }),
        },
        disk_pressure: "ok".into(),
        ..ServiceStatus::default()
    }
}

#[test]
fn nothing_wrong_is_ok_with_no_problems() {
    assert_eq!(judge(&quiet(), &[]), (Health::Ok, vec![]));
}

#[test]
fn each_signal_maps_to_its_health() {
    let mut s = quiet();
    s.inpoint.details["rtmp_bind_error"] = "port 1234 held by obs64".into();
    let (h, p) = judge(&s, &[]);
    assert_eq!(h, Health::Bad);
    assert_eq!(
        p,
        vec!["RTMP ingest cannot listen: port 1234 held by obs64"]
    );

    for (disk, want) in [("critical", Health::Bad), ("warn", Health::Warn)] {
        let mut s = quiet();
        s.disk_pressure = disk.into();
        assert_eq!(judge(&s, &[]).0, want, "disk {disk}");
    }
    for (ep, want) in [
        ("attention", Health::Bad),
        ("recovering", Health::Warn),
        ("degraded", Health::Warn),
        ("live", Health::Ok),
        ("ended", Health::Ok),
    ] {
        let mut s = quiet();
        s.endpoint.state = ep.into();
        assert_eq!(judge(&s, &[]).0, want, "endpoint {ep}");
    }

    let mut s = quiet();
    s.vps_orphan_count = 2;
    assert_eq!(
        judge(&s, &[]),
        (
            Health::Warn,
            vec!["2 orphaned delivery VPS still billing".to_string()]
        )
    );

    let mut s = quiet();
    s.tls = Some(TlsStatus {
        problem: Some("no certificate yet".into()),
        ..TlsStatus::default()
    });
    assert_eq!(
        judge(&s, &[]),
        (Health::Warn, vec!["HTTPS: no certificate yet".to_string()])
    );
    s.tls = Some(TlsStatus::default());
    assert_eq!(
        judge(&s, &[]).0,
        Health::Ok,
        "TLS without a problem is fine"
    );

    assert_eq!(
        judge(&quiet(), &["machine file bad".to_string()]),
        (Health::Warn, vec!["machine file bad".to_string()])
    );
}

#[test]
fn the_worst_problem_decides_and_every_problem_is_listed() {
    let mut s = quiet();
    s.disk_pressure = "warn".into();
    s.endpoint.state = "attention".into();
    let (h, p) = judge(&s, &[]);
    assert_eq!(h, Health::Bad);
    assert_eq!(p.len(), 2);
    assert!(Health::Bad > Health::Warn && Health::Warn > Health::Ok);
}

#[test]
fn the_body_must_name_on_or_off() {
    assert_eq!(parse_state(br#"{"state":"on"}"#), Ok(RigState::On));
    assert_eq!(parse_state(br#"{"state":"off"}"#), Ok(RigState::Off));
    assert!(
        parse_state(br#"{"state":"idle"}"#)
            .unwrap_err()
            .contains("\"idle\"")
    );
    assert!(parse_state(b"off").is_err());
    assert!(parse_state(b"{}").is_err());
}

// --- GET /api/status ------------------------------------------------------

#[tokio::test]
async fn the_status_speaks_contract_2() {
    let dir = tempfile::tempdir().unwrap();
    let (state, _audit) = state_in(dir.path(), Config::for_testing()).await;
    let (code, body) = get_status(&state).await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(body["app"], "restreamer");
    assert_eq!(body["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(body["run_id"], state.run_id.as_str());
    assert!(!state.run_id.is_empty());
    assert_eq!(body["contract"], 2);
    assert_eq!(body["state"], "on");
    assert_eq!(body["switchable"], true);
    assert_eq!(body["health"], "ok");
    assert_eq!(body["problems"], serde_json::json!([]));
    assert!(
        body.get("machine").is_none(),
        "no source = no machine: {body}"
    );
    assert!(
        body.get("ingest_listening").is_none(),
        "no ingest loop in this test"
    );
}

#[tokio::test]
async fn the_machine_comes_from_the_file_then_the_config() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = Config::for_testing();
    config.rig.machine = Some(RigMachine {
        name: "stream-snv".into(),
        addresses: vec!["10.77.9.204".into(), "10.77.7.116".into()],
    });
    let (state, _audit) = state_in(dir.path(), config).await;
    let (_, body) = get_status(&state).await;
    assert_eq!(
        body["machine"],
        serde_json::json!({"name": "stream-snv", "addresses": ["10.77.9.204", "10.77.7.116"]})
    );

    std::fs::write(
        dir.path().join("machine.json"),
        r#"{"name":"mediabox-snv","venue":"snv","addresses":["10.77.9.60"]}"#,
    )
    .unwrap();
    let (_, body) = get_status(&state).await;
    assert_eq!(
        body["machine"],
        serde_json::json!({"name": "mediabox-snv", "addresses": ["10.77.9.60"]})
    );
    assert_eq!(body["health"], "ok");

    std::fs::write(dir.path().join("machine.json"), "garbage").unwrap();
    let (_, body) = get_status(&state).await;
    assert_eq!(
        body["machine"]["name"], "stream-snv",
        "falls back to the config"
    );
    assert_eq!(body["health"], "warn");
    assert!(
        body["problems"][0]
            .as_str()
            .unwrap()
            .contains("machine.json")
    );
}

#[tokio::test]
async fn health_reads_the_existing_signals() {
    let dir = tempfile::tempdir().unwrap();
    let (state, _audit) = state_in(dir.path(), Config::for_testing()).await;
    state
        .inpoint_state
        .set_bind_error("port 1234 is held".into());
    let (_, body) = get_status(&state).await;
    assert_eq!(body["health"], "bad");
    assert_eq!(
        body["problems"],
        serde_json::json!(["RTMP ingest cannot listen: port 1234 is held"])
    );
}

// --- PUT /api/state -------------------------------------------------------

#[tokio::test]
async fn off_then_on_is_applied_persisted_and_logged_with_its_caller() {
    let dir = tempfile::tempdir().unwrap();
    let (state, mut audit) = state_in(dir.path(), Config::for_testing()).await;

    let (code, body) = send(&state, put(r#"{"state":"off"}"#, LAN, "dcontroller/0.1")).await;
    assert_eq!(code, StatusCode::ACCEPTED, "{body}");
    assert_eq!(
        body["state"], "off",
        "the status read back after the change"
    );
    assert_eq!(body["contract"], 2);
    assert_eq!(state.rig.state(), RigState::Off);
    assert_eq!(
        rig_state::get_rig_state(&state.pool).await.unwrap(),
        RigState::Off,
        "off is stored, so it survives a restart"
    );
    let rows = drain(&mut audit);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].detail,
        serde_json::json!({
            "before": "on", "after": "off",
            "remote_addr": LAN, "user_agent": "dcontroller/0.1",
        })
    );

    let (_, body) = get_status(&state).await;
    assert_eq!(body["state"], "off");
    assert_eq!(body["health"], "ok", "an off service that is fine is ok");

    let (code, body) = send(&state, put(r#"{"state":"on"}"#, LAN, "dcontroller/0.1")).await;
    assert_eq!(code, StatusCode::ACCEPTED);
    assert_eq!(body["state"], "on");
    assert_eq!(
        rig_state::get_rig_state(&state.pool).await.unwrap(),
        RigState::On
    );
    let rows = drain(&mut audit);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].detail["before"], "off");
    assert_eq!(rows[0].detail["after"], "on");
}

#[tokio::test]
async fn a_repeated_state_is_accepted_but_not_logged_as_a_change() {
    let dir = tempfile::tempdir().unwrap();
    let (state, mut audit) = state_in(dir.path(), Config::for_testing()).await;
    let (code, body) = send(&state, put(r#"{"state":"on"}"#, LAN, "x")).await;
    assert_eq!(code, StatusCode::ACCEPTED);
    assert_eq!(body["state"], "on");
    assert!(drain(&mut audit).is_empty());
}

#[tokio::test]
async fn off_is_refused_while_an_event_receives_or_delivers() {
    let dir = tempfile::tempdir().unwrap();
    let (state, mut audit) = state_in(dir.path(), Config::for_testing()).await;
    let id = add_event(&state, "Nedela 10:00", true, false).await;
    let follower = state.rig.subscribe();

    let (code, body) = send(&state, put(r#"{"state":"off"}"#, LAN, "x")).await;
    assert_eq!(code, StatusCode::BAD_REQUEST);
    let err = body["error"].as_str().unwrap();
    assert!(err.contains("\"Nedela 10:00\" is receiving"), "{err}");
    assert_eq!(state.rig.state(), RigState::On);
    assert!(
        !follower.has_changed().unwrap(),
        "the ingest never saw an off it had to undo"
    );
    assert_eq!(
        rig_state::get_rig_state(&state.pool).await.unwrap(),
        RigState::On
    );
    assert!(drain(&mut audit).is_empty());

    sqlx::query("UPDATE streaming_events SET receiving_activated = 0, delivering_activated = 1 WHERE id = ?1")
        .bind(id)
        .execute(&state.pool)
        .await
        .unwrap();
    let (code, body) = send(&state, put(r#"{"state":"off"}"#, LAN, "x")).await;
    assert_eq!(code, StatusCode::BAD_REQUEST);
    assert!(body["error"].as_str().unwrap().contains("is delivering"));
    assert!(
        state.rig.begin_delivery_start().is_ok(),
        "a refused off leaves delivery starts allowed"
    );
}

#[tokio::test]
async fn off_is_refused_while_a_delivery_start_runs() {
    let dir = tempfile::tempdir().unwrap();
    let (state, _audit) = state_in(dir.path(), Config::for_testing()).await;
    let start = state.rig.begin_delivery_start().unwrap();
    let (code, body) = send(&state, put(r#"{"state":"off"}"#, LAN, "x")).await;
    assert_eq!(code, StatusCode::BAD_REQUEST);
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("delivery is starting")
    );
    assert_eq!(state.rig.state(), RigState::On);
    drop(start);
}

#[tokio::test]
async fn a_second_change_while_one_runs_is_409() {
    let dir = tempfile::tempdir().unwrap();
    let (state, _audit) = state_in(dir.path(), Config::for_testing()).await;
    let running = state.rig.try_begin_change().unwrap();
    let (code, body) = send(&state, put(r#"{"state":"off"}"#, LAN, "x")).await;
    assert_eq!(code, StatusCode::CONFLICT);
    assert_eq!(body["error"], "another state change is running");
    assert_eq!(state.rig.state(), RigState::On, "nothing queued");
    drop(running);
    let (code, _) = send(&state, put(r#"{"state":"off"}"#, LAN, "x")).await;
    assert_eq!(code, StatusCode::ACCEPTED);
}

#[tokio::test]
async fn a_malformed_body_is_400_with_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let (state, _audit) = state_in(dir.path(), Config::for_testing()).await;
    for body in [r#"{"state":"standby"}"#, "", "off"] {
        let (code, json) = send(&state, put(body, LAN, "x")).await;
        assert_eq!(code, StatusCode::BAD_REQUEST, "body {body:?}");
        assert!(json["error"].is_string(), "body {body:?}: {json}");
    }
    assert_eq!(state.rig.state(), RigState::On);
}

#[tokio::test]
async fn both_routes_refuse_a_tunneled_request() {
    let dir = tempfile::tempdir().unwrap();
    let (state, _audit) = state_in(dir.path(), Config::for_testing()).await;
    let tunnel = [("cf-connecting-ip", "203.0.113.7")];
    let mut r = req("PUT", "/api/state", "127.0.0.1:54321", &tunnel);
    *r.body_mut() = Body::from(r#"{"state":"off"}"#);
    let (code, _) = send(&state, r).await;
    assert_eq!(code, StatusCode::FORBIDDEN);
    assert_eq!(state.rig.state(), RigState::On);
    let (code, _) = send(
        &state,
        req("GET", "/api/status", "127.0.0.1:54321", &tunnel),
    )
    .await;
    assert_eq!(code, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn while_off_no_delivery_starts() {
    let dir = tempfile::tempdir().unwrap();
    let (state, _audit) = state_in(dir.path(), Config::for_testing()).await;
    let id = add_event(&state, "Test", false, false).await;
    let (code, _) = send(&state, put(r#"{"state":"off"}"#, LAN, "x")).await;
    assert_eq!(code, StatusCode::ACCEPTED);

    let mut r = req(
        "POST",
        "/api/v1/delivery/start",
        LAN,
        &[("content-type", "application/json")],
    );
    *r.body_mut() = Body::from(format!(r#"{{"event_id":{id}}}"#));
    let (code, body) = send(&state, r).await;
    assert_eq!(code, StatusCode::CONFLICT);
    assert_eq!(body["error"], "service_off");

    let (code, _) = send(
        &state,
        req(
            "POST",
            &format!("/api/v1/events/{id}/start-stream"),
            LAN,
            &[],
        ),
    )
    .await;
    assert_eq!(code, StatusCode::CONFLICT);
    let ev = rs_core::db::get_streaming_event_by_id(&state.pool, id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        !ev.receiving_activated && !ev.delivering_activated,
        "a refused start sets no event flag"
    );
}

/// The orchestrator follows the switch it was given: no VPS start while off.
#[tokio::test]
async fn the_orchestrator_refuses_a_start_while_off() {
    let pool = rs_core::db::create_memory_pool().await.unwrap();
    rs_core::db::run_migrations(&pool).await.unwrap();
    let mut config = Config::for_testing();
    config.hetzner.api_token = "not-used".into();
    let orch = crate::delivery::DeliveryOrchestrator::new(pool, config).unwrap();
    orch.set_rig(Arc::new(rs_core::rig::RigSwitch::new(RigState::Off)));
    let err = orch.start_delivery(1).await.unwrap_err();
    assert!(err.is::<rs_core::rig::ServiceOff>(), "{err:#}");
}

/// Every flag that makes an event live is refused while off, and none is
/// written.
#[tokio::test]
async fn while_off_no_event_goes_live() {
    let dir = tempfile::tempdir().unwrap();
    let (state, _audit) = state_in(dir.path(), Config::for_testing()).await;
    let id = add_event(&state, "Test", false, false).await;
    let (code, _) = send(&state, put(r#"{"state":"off"}"#, LAN, "x")).await;
    assert_eq!(code, StatusCode::ACCEPTED);
    for path in [
        format!("/api/v1/events/{id}/activate"),
        format!("/api/v1/events/{id}/start-delivering"),
        "/api/v1/actions/toggle-receiving".to_string(),
        "/api/v1/actions/toggle-delivering".to_string(),
    ] {
        let (code, _) = send(&state, req("POST", &path, LAN, &[])).await;
        assert_eq!(code, StatusCode::CONFLICT, "{path}");
    }
    let ev = rs_core::db::get_streaming_event_by_id(&state.pool, id)
        .await
        .unwrap()
        .unwrap();
    assert!(!ev.receiving_activated && !ev.delivering_activated);

    // Back on, the same calls go through (the refusal was the switch).
    let (code, _) = send(&state, put(r#"{"state":"on"}"#, LAN, "x")).await;
    assert_eq!(code, StatusCode::ACCEPTED);
    let (code, _) = send(
        &state,
        req("POST", &format!("/api/v1/events/{id}/activate"), LAN, &[]),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
}

/// A toggle that switches a flag OFF is never refused: off is about not
/// going live, never about stopping.
#[tokio::test]
async fn while_off_a_toggle_that_ends_receiving_still_works() {
    let dir = tempfile::tempdir().unwrap();
    let (state, _audit) = state_in(dir.path(), Config::for_testing()).await;
    let id = add_event(&state, "Test", true, false).await;
    // Off is refused while receiving, so stage the off directly.
    state.rig.begin_off().unwrap().commit();
    let (code, _) = send(
        &state,
        req("POST", "/api/v1/actions/toggle-receiving", LAN, &[]),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    let ev = rs_core::db::get_streaming_event_by_id(&state.pool, id)
        .await
        .unwrap()
        .unwrap();
    assert!(!ev.receiving_activated);
}

/// LAN-only on top of the access gate: a tunneled request is refused even
/// when it reached the handler (a valid Access assertion passes the gate).
#[tokio::test]
async fn a_tunneled_request_that_passed_the_gate_is_still_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (state, _audit) = state_in(dir.path(), Config::for_testing()).await;
    let tunnel = [("cf-connecting-ip", "203.0.113.7")];
    let mut r = req("PUT", "/api/state", "127.0.0.1:54321", &tunnel);
    *r.body_mut() = Body::from(r#"{"state":"off"}"#);
    let resp = put_state(State(state.clone()), r).await;
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    assert_eq!(state.rig.state(), RigState::On);
    let resp = get_status_handler(
        State(state.clone()),
        req("GET", "/api/status", "127.0.0.1:54321", &tunnel),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    // The same handlers answer a LAN caller.
    let resp = get_status_handler(State(state), req("GET", "/api/status", LAN, &[])).await;
    assert_eq!(resp.status(), StatusCode::OK);
}

#[test]
fn an_ingest_that_did_not_follow_is_warned_about() {
    assert_eq!(not_followed(true, true), None);
    assert_eq!(not_followed(true, false), None);
    assert!(not_followed(false, true).unwrap().contains("listener open"));
    assert!(
        not_followed(false, false)
            .unwrap()
            .contains("listener closed")
    );
}

/// The read-back comes after the ingest applied the change: the PUT waits
/// for the listener report it asked for.
#[tokio::test]
async fn the_read_back_waits_for_the_ingest_to_follow() {
    let dir = tempfile::tempdir().unwrap();
    let (state, _audit) = state_in(dir.path(), Config::for_testing()).await;
    state.rig.report_ingest_listening(true);
    // A stand-in for the ingest loop that follows the switch a little late.
    let rig = Arc::clone(&state.rig);
    let ingest = tokio::spawn(async move {
        let mut rx = rig.subscribe();
        for want in [RigState::Off, RigState::On] {
            assert!(rs_core::rig::wait_for_state(&mut rx, want).await);
            tokio::time::sleep(std::time::Duration::from_millis(150)).await;
            rig.report_ingest_listening(want == RigState::On);
        }
    });
    let (code, body) = send(&state, put(r#"{"state":"off"}"#, LAN, "x")).await;
    assert_eq!(code, StatusCode::ACCEPTED);
    assert_eq!(body["ingest_listening"], false, "{body}");
    let (code, body) = send(&state, put(r#"{"state":"on"}"#, LAN, "x")).await;
    assert_eq!(code, StatusCode::ACCEPTED);
    assert_eq!(body["ingest_listening"], true, "{body}");
    ingest.await.unwrap();
}

/// A config change that restarts the OBS client hands the new client the
/// switch: stored off it does not dial, on it does.
#[tokio::test]
async fn a_restarted_obs_client_follows_the_switch() {
    let dir = tempfile::tempdir().unwrap();
    let (state, _audit) = state_in(dir.path(), Config::for_testing()).await;
    state.rig.begin_off().unwrap().commit();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut config = Config::for_testing();
    config.obs = rs_core::config::ObsConfig {
        enabled: true,
        ws_url: format!("ws://127.0.0.1:{port}"),
        ws_password: String::new(),
    };
    state.restart_broadcast_client(&config).await;
    assert!(state.broadcast_client.read().await.is_some());
    let wait = std::time::Duration::from_millis(300);
    assert!(
        tokio::time::timeout(wait, listener.accept()).await.is_err(),
        "no dial while off"
    );
    state.rig.switch_on();
    tokio::time::timeout(std::time::Duration::from_secs(5), listener.accept())
        .await
        .expect("on dials OBS")
        .unwrap();
}

// --- #473: the stream PC streams and records during an event ---------------

fn event(name: &str, receiving: bool, delivering: bool) -> StreamingEvent {
    StreamingEvent {
        id: 1,
        name: name.into(),
        received_bytes: 0,
        receiving_activated: receiving,
        delivering_activated: delivering,
        cache_delay_secs: None,
        created_from: None,
        rescue_video_url: None,
    }
}

const ON_AIR: ObsFacts = ObsFacts {
    app: BroadcastApp::Obs,
    connected: true,
    streaming: true,
    recording: true,
    stopped_deliberately: false,
};

#[test]
fn during_an_event_obs_must_stream_and_record() {
    let ev = event("Nedeľa PP", true, true);
    assert_eq!(judge_event(Some(&ev), Some(&ON_AIR)), Vec::<String>::new());
    assert_eq!(
        judge_event(
            Some(&ev),
            Some(&ObsFacts {
                recording: false,
                ..ON_AIR
            })
        ),
        vec![r#"event "Nedeľa PP": stream OBS is not recording"#]
    );
    assert_eq!(
        judge_event(
            Some(&ev),
            Some(&ObsFacts {
                streaming: false,
                recording: false,
                ..ON_AIR
            })
        ),
        vec![
            r#"event "Nedeľa PP": stream OBS is not streaming"#,
            r#"event "Nedeľa PP": stream OBS is not recording"#
        ]
    );
    assert_eq!(
        judge_event(
            Some(&ev),
            Some(&ObsFacts {
                streaming: false,
                stopped_deliberately: true,
                ..ON_AIR
            })
        ),
        vec![r#"event "Nedeľa PP": stream OBS is not streaming (stopped on purpose)"#]
    );
    assert_eq!(
        judge_event(
            Some(&ev),
            Some(&ObsFacts {
                connected: false,
                ..ON_AIR
            })
        ),
        vec![r#"event "Nedeľa PP": stream OBS does not answer"#]
    );
    assert_eq!(
        judge_event(Some(&ev), None).len(),
        1,
        "no OBS client: cannot check"
    );
}

#[test]
fn receiving_or_delivering_is_an_event_and_e2e_or_idle_is_not() {
    let off = ObsFacts::default();
    for (ev, judged) in [
        (event("PP", true, false), true),
        (event("PP", false, true), true),
        (event("PP", false, false), false),
        (event("E2E-Test", true, true), false),
        (event("E2E-PP-454", true, true), false),
    ] {
        assert_eq!(
            !judge_event(Some(&ev), Some(&off)).is_empty(),
            judged,
            "{ev:?}"
        );
    }
    assert!(judge_event(None, Some(&off)).is_empty(), "no event at all");
}

async fn with_obs(state: &AppState, obs: Option<crate::obs::ObsState>) {
    *state.broadcast_client.write().await =
        obs.map(|s| Arc::new(crate::broadcast_app::BroadcastClient::Fixed(s)));
}

#[tokio::test]
async fn the_status_is_bad_during_an_event_while_obs_does_not_record() {
    let dir = tempfile::tempdir().unwrap();
    let (state, _audit) = state_in(dir.path(), Config::for_testing()).await;
    with_obs(
        &state,
        Some(crate::obs::ObsState {
            connected: true,
            streaming: true,
            recording: false,
            ..Default::default()
        }),
    )
    .await;

    // No event: OBS is not judged, but its facts are there.
    let (_, body) = get_status(&state).await;
    assert_eq!(body["health"], "ok", "{body}");
    assert_eq!(body["event_live"], false);
    assert_eq!(body["obs_streaming"], true);
    assert_eq!(body["obs_recording"], false);

    add_event(&state, "Nedeľa PP", true, false).await;
    let (_, body) = get_status(&state).await;
    assert_eq!(body["health"], "bad", "{body}");
    assert_eq!(body["event_live"], true);
    assert_eq!(
        body["problems"],
        serde_json::json!([r#"event "Nedeľa PP": stream OBS is not recording"#])
    );

    // OBS gone: no facts, and the event says so.
    with_obs(
        &state,
        Some(crate::obs::ObsState {
            connected: false,
            ..Default::default()
        }),
    )
    .await;
    let (_, body) = get_status(&state).await;
    assert_eq!(body["health"], "bad");
    assert!(body.get("obs_streaming").is_none(), "{body}");
    assert_eq!(
        body["problems"],
        serde_json::json!([r#"event "Nedeľa PP": stream OBS does not answer"#])
    );
}

#[tokio::test]
async fn a_ci_event_never_makes_the_status_bad() {
    let dir = tempfile::tempdir().unwrap();
    let (state, _audit) = state_in(dir.path(), Config::for_testing()).await;
    with_obs(&state, Some(crate::obs::ObsState::default())).await;
    add_event(&state, "E2E-Test", true, true).await;
    let (_, body) = get_status(&state).await;
    assert_eq!(body["health"], "ok", "{body}");
    assert_eq!(body["event_live"], false);
}

// --- #473: OBS says it streams, but nothing arrives ------------------------

#[test]
fn bytes_that_stand_still_during_an_event_are_a_problem() {
    let t0 = Instant::now();
    let at = |s: u64| t0 + Duration::from_secs(s);
    let ev = |bytes: i64| StreamingEvent {
        received_bytes: bytes,
        ..event("Nedeľa PP", true, true)
    };
    let mut w = ArrivalWatch::default();
    assert_eq!(w.judge(Some(&ev(10)), Some(&ON_AIR), at(0)), None);
    assert_eq!(w.judge(Some(&ev(10)), Some(&ON_AIR), at(19)), None);
    assert_eq!(
        w.judge(Some(&ev(10)), Some(&ON_AIR), at(20)).as_deref(),
        Some(r#"event "Nedeľa PP": stream OBS says it streams, but nothing has arrived for 20 s"#)
    );
    // It moves again: fine at once, and the time counts from there.
    assert_eq!(w.judge(Some(&ev(11)), Some(&ON_AIR), at(30)), None);
    assert_eq!(w.judge(Some(&ev(11)), Some(&ON_AIR), at(49)), None);
    assert!(w.judge(Some(&ev(11)), Some(&ON_AIR), at(50)).is_some());
    // Another event with the same count starts its own time.
    let other = StreamingEvent { id: 2, ..ev(11) };
    assert_eq!(w.judge(Some(&other), Some(&ON_AIR), at(60)), None);
}

#[test]
fn a_standstill_counts_only_while_obs_streams_into_a_receiving_event() {
    let t0 = Instant::now();
    let late = t0 + Duration::from_secs(60);
    let ev = event("Nedeľa PP", true, true);
    let not_streaming = ObsFacts {
        streaming: false,
        ..ON_AIR
    };
    let gone = ObsFacts {
        connected: false,
        ..ON_AIR
    };
    for (e, obs) in [
        (Some(event("Nedeľa PP", false, true)), Some(ON_AIR)),
        (Some(event("E2E-Test", true, true)), Some(ON_AIR)),
        (None, Some(ON_AIR)),
        (Some(ev.clone()), Some(not_streaming)),
        (Some(ev.clone()), Some(gone)),
        (Some(ev.clone()), None),
    ] {
        let mut w = ArrivalWatch::default();
        assert_eq!(w.judge(Some(&ev), Some(&ON_AIR), t0), None);
        assert_eq!(w.judge(e.as_ref(), obs.as_ref(), late), None, "{e:?}");
        // The pause forgot the old time.
        assert_eq!(w.judge(Some(&ev), Some(&ON_AIR), late), None, "{e:?}");
    }
}

#[tokio::test]
async fn the_status_is_bad_while_nothing_arrives_from_a_streaming_obs() {
    let dir = tempfile::tempdir().unwrap();
    let (state, _audit) = state_in(dir.path(), Config::for_testing()).await;
    with_obs(
        &state,
        Some(crate::obs::ObsState {
            connected: true,
            streaming: true,
            recording: true,
            ..Default::default()
        }),
    )
    .await;
    add_event(&state, "Nedeľa PP", true, false).await;
    let (_, body) = get_status(&state).await;
    assert_eq!(body["health"], "ok", "{body}");

    // The first read was 21 s ago and the count is the same.
    {
        let mut w = state.arrival.lock().unwrap();
        let (_, _, seen) = w.seen.as_mut().expect("the read was kept");
        *seen = seen.checked_sub(Duration::from_secs(21)).unwrap();
    }
    let (_, body) = get_status(&state).await;
    assert_eq!(body["health"], "bad", "{body}");
    let problem = body["problems"][0].as_str().unwrap();
    assert!(
        problem.contains("nothing has arrived for 21 s"),
        "{problem}"
    );
}

// --- #488: the house's program comes from streamer --------------------------

const STREAMER_ON_AIR: ObsFacts = ObsFacts {
    app: BroadcastApp::Streamer,
    ..ON_AIR
};

#[test]
fn during_an_event_streamer_is_judged_by_its_own_name() {
    let ev = event("Nedeľa", true, true);
    let judged = |facts: ObsFacts| judge_event(Some(&ev), Some(&facts));
    assert_eq!(judged(STREAMER_ON_AIR), Vec::<String>::new());
    // It records by a rule of its own and says itself when it cannot.
    let no_recording = ObsFacts {
        recording: false,
        ..STREAMER_ON_AIR
    };
    assert_eq!(judged(no_recording), Vec::<String>::new());
    let outage = ObsFacts {
        streaming: false,
        ..no_recording
    };
    assert_eq!(
        judged(outage),
        [r#"event "Nedeľa": streamer is not streaming"#]
    );
    assert_eq!(
        judged(ObsFacts {
            stopped_deliberately: true,
            ..outage
        }),
        [r#"event "Nedeľa": streamer is not streaming (stopped on purpose)"#]
    );
    assert_eq!(
        judged(ObsFacts {
            connected: false,
            ..outage
        }),
        [r#"event "Nedeľa": streamer does not answer"#]
    );
}

#[test]
fn nothing_that_arrives_from_streamer_is_its_problem() {
    let ev = event("Nedeľa", true, true);
    let mut watch = ArrivalWatch::default();
    let t0 = Instant::now();
    let facts = Some(&STREAMER_ON_AIR);
    assert_eq!(watch.judge(Some(&ev), facts, t0), None);
    assert_eq!(
        watch.judge(Some(&ev), facts, t0 + STANDSTILL).unwrap(),
        r#"event "Nedeľa": streamer says it streams, but nothing has arrived for 20 s"#
    );
}

#[tokio::test]
async fn the_status_names_streamer() {
    let dir = tempfile::tempdir().unwrap();
    let (state, _audit) = state_in(dir.path(), Config::for_testing()).await;
    let connected = crate::obs::ObsState {
        connected: true,
        ..crate::obs::ObsState::of(BroadcastApp::Streamer)
    };
    with_obs(&state, Some(connected)).await;
    add_event(&state, "Nedeľa", true, false).await;
    let (_, body) = get_status(&state).await;
    assert_eq!(body["health"], "bad", "{body}");
    assert_eq!(
        body["problems"],
        serde_json::json!([r#"event "Nedeľa": streamer is not streaming"#])
    );
    assert_eq!(body["obs_streaming"], false);
}
