//! #469: the host relays an ingest sever to its CI event's delivery VPS only:
//! LAN-only, validated, audited, the VPS answer and refusals passed through.

use super::*;
use axum::body::Body;
use axum::http::Request;
use rs_core::config::Config;
use rs_core::db::av_gate::AvGateSessionRow;
use rs_core::models::WsEvent;
use tokio::sync::{broadcast, mpsc};
use tower::ServiceExt;
use wiremock::matchers::{body_json, header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use crate::router::build_router;

const CI_EVENT: &str = "E2E-Test";
const TOKEN: &str = "0123456789abcdef0123456789abcdef-gate";

struct Host {
    state: AppState,
    audit_rx: mpsc::Receiver<AuditRow>,
    _dir: tempfile::TempDir,
}

/// A host whose CI event is `E2E-Test`, with an av-gate token file and a
/// live audit channel; `access_mode` is the router-wide gate.
async fn host(access_mode: &str) -> Host {
    let dir = tempfile::tempdir().unwrap();
    let token_file = dir.path().join("api-token");
    std::fs::write(&token_file, TOKEN).unwrap();
    let mut config = Config::for_testing();
    config.av_gate.event_name = CI_EVENT.to_string();
    config.av_gate.api_token_file = token_file.to_string_lossy().into_owned();
    config.api.access.mode = access_mode.to_string();
    let pool = rs_core::db::create_memory_pool().await.unwrap();
    rs_core::db::run_migrations(&pool).await.unwrap();
    let (ws_tx, _) = broadcast::channel::<WsEvent>(16);
    let (audit_tx, audit_rx) = mpsc::channel(64);
    Host {
        state: AppState::new(pool, config, ws_tx, audit_tx),
        audit_rx,
        _dir: dir,
    }
}

/// Event `name` with a delivery instance in `status`; its id.
async fn event_with_delivery(state: &AppState, name: &str, status: &str) -> i64 {
    let event_id = rs_core::db::upsert_streaming_event(&state.pool, name)
        .await
        .unwrap();
    let id = rs_core::db::create_delivery_instance(
        &state.pool,
        4690 + event_id,
        &format!("rs-delivery-evt{event_id}"),
        "127.0.0.1",
        "cpx22",
        Some(event_id),
        "vps-token",
    )
    .await
    .unwrap();
    rs_core::db::update_delivery_instance_status(&state.pool, id, status)
        .await
        .unwrap();
    event_id
}

fn target(event_id: i64, ingest: &str) -> SeverTarget {
    SeverTarget {
        event_id,
        alias: "e2e rtmp".to_string(),
        ingest: ingest.to_string(),
        requester: "ci".to_string(),
    }
}

/// A VPS that expects exactly `times` sever requests and answers them with
/// `status` + `body`.
async fn vps(status: u16, body: serde_json::Value, times: u64) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(VPS_SEVER_PATH))
        .and(header("authorization", "Bearer vps-token"))
        .and(body_json(serde_json::json!({ "alias": "e2e rtmp" })))
        .respond_with(ResponseTemplate::new(status).set_body_json(body))
        .expect(times)
        .mount(&server)
        .await;
    server
}

/// A VPS that must never be called.
async fn silent_vps() -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&server)
        .await;
    server
}

fn the_audit_row(rx: &mut mpsc::Receiver<AuditRow>) -> AuditRow {
    let row = rx.try_recv().expect("one audit row");
    assert!(rx.try_recv().is_err(), "exactly one audit row");
    row
}

#[tokio::test]
async fn a_sever_on_the_ci_event_reaches_its_vps_and_is_audited() {
    let mut h = host("enforce").await;
    let event_id = event_with_delivery(&h.state, CI_EVENT, "delivering").await;
    let answer =
        serde_json::json!({ "alias": "e2e rtmp", "ingest": "primary", "last_pushed_chunk_id": 41 });
    let server = vps(200, answer.clone(), 1).await;

    let body = relay_sever(
        &h.state,
        &target(event_id, "primary"),
        server.address().port(),
    )
    .await
    .expect("relayed");

    assert_eq!(body, answer);
    let row = the_audit_row(&mut h.audit_rx);
    assert_eq!(row.action, Action::FaultInjectionRequested);
    assert_eq!(row.event_id, Some(event_id));
    assert_eq!(row.endpoint.as_deref(), Some("e2e rtmp"));
    assert_eq!(row.detail["ingest"], "primary");
    assert_eq!(row.detail["requester"], "ci");
    assert_eq!(row.detail["status"], 200);
}

#[tokio::test]
async fn a_church_event_is_refused_without_calling_its_vps() {
    let mut h = host("enforce").await;
    let event_id = event_with_delivery(&h.state, "Nedeľa 10:00", "delivering").await;
    let server = silent_vps().await;

    let (status, msg) = relay_sever(
        &h.state,
        &target(event_id, "primary"),
        server.address().port(),
    )
    .await
    .expect_err("not the CI event");

    assert_eq!(status, StatusCode::CONFLICT);
    assert!(msg.starts_with("fault_injection_disabled"), "{msg}");
    assert_eq!(the_audit_row(&mut h.audit_rx).detail["status"], 409);
}

#[tokio::test]
async fn a_bad_ingest_or_unknown_event_is_refused_without_calling_a_vps() {
    let mut h = host("enforce").await;
    let event_id = event_with_delivery(&h.state, CI_EVENT, "delivering").await;
    let server = silent_vps().await;
    let port = server.address().port();

    let (status, _) = relay_sever(&h.state, &target(event_id, "both"), port)
        .await
        .expect_err("bad ingest");
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(the_audit_row(&mut h.audit_rx).detail["status"], 400);

    let (status, _) = relay_sever(&h.state, &target(event_id + 99, "primary"), port)
        .await
        .expect_err("unknown event");
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(the_audit_row(&mut h.audit_rx).detail["status"], 404);
}

#[tokio::test]
async fn a_vps_refusal_passes_through() {
    let h = host("enforce").await;
    let event_id = event_with_delivery(&h.state, CI_EVENT, "delivering").await;
    let server = vps(409, serde_json::json!({ "error": "no_live_session" }), 1).await;

    let (status, msg) = relay_sever(
        &h.state,
        &target(event_id, "primary"),
        server.address().port(),
    )
    .await
    .expect_err("refused by the VPS");

    assert_eq!(status, StatusCode::CONFLICT);
    assert!(msg.contains("no_live_session"), "{msg}");
}

#[test]
fn only_the_primary_ingest_is_valid() {
    assert!(check_ingest("primary").is_ok());
    for bad in ["backup", "Primary", ""] {
        assert!(check_ingest(bad).is_err(), "'{bad}'");
    }
}

#[test]
fn the_requested_row_carries_the_answer_status() {
    let row = requested_row(&target(7, "primary"), StatusCode::BAD_GATEWAY);
    assert_eq!(row.severity, Severity::Warn);
    assert_eq!(row.source, Source::Operator);
    assert_eq!(
        row.detail,
        serde_json::json!({
            "event_id": 7,
            "alias": "e2e rtmp",
            "ingest": "primary",
            "requester": "ci",
            "status": 502,
        })
    );
}

// ---- the delivery route: LAN-only -------------------------------------------------

fn sever_request(event_id: i64) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/api/v1/delivery/fault/sever-ingest")
        .header("content-type", "application/json")
        .body(Body::from(
            serde_json::json!({ "event_id": event_id, "alias": "e2e rtmp", "ingest": "primary" })
                .to_string(),
        ))
        .unwrap()
}

async fn send(state: &AppState, req: Request<Body>) -> (StatusCode, String) {
    let resp = build_router(state.clone()).oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .unwrap();
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

#[tokio::test]
async fn the_delivery_route_refuses_anything_but_the_lan() {
    // `log_only` lets the router-wide gate pass everything: the route's own
    // LAN check must still refuse.
    let mut h = host("log_only").await;
    let mut tunneled = sever_request(9);
    tunneled
        .headers_mut()
        .insert("cf-connecting-ip", "203.0.113.7".parse().unwrap());
    let (status, body) = send(&h.state, tunneled).await;
    assert_eq!((status, body.as_str()), (StatusCode::FORBIDDEN, "lan_only"));

    let mut public = sever_request(9);
    public
        .extensions_mut()
        .insert(ConnectInfo("8.8.8.8:5000".parse::<SocketAddr>().unwrap()));
    let (status, _) = send(&h.state, public).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(
        h.audit_rx.try_recv().is_err(),
        "a refused origin is not relayed"
    );

    let mut lan = sever_request(9);
    lan.extensions_mut()
        .insert(ConnectInfo("10.77.9.5:5000".parse::<SocketAddr>().unwrap()));
    let (status, _) = send(&h.state, lan).await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "a LAN peer reaches the relay"
    );
    let row = the_audit_row(&mut h.audit_rx);
    assert_eq!(row.detail["requester"], "delivery-api:10.77.9.5:5000");
}

#[test]
fn is_lan_follows_the_access_classification() {
    let headers = HeaderMap::new();
    let lan: SocketAddr = "192.168.1.5:1".parse().unwrap();
    let public: SocketAddr = "8.8.8.8:1".parse().unwrap();
    assert!(is_lan(Some(&lan), &headers));
    assert!(!is_lan(Some(&public), &headers));
}

// ---- the av-gate session route ---------------------------------------------------

async fn session(state: &AppState, id: &str, session_state: &str, event_id: Option<i64>) {
    let mut row = AvGateSessionRow::new_starting(id, "camera-box", "gate", "2026-12-18T00:00:00Z");
    row.state = session_state.to_string();
    row.event_id = event_id;
    store::save(&state.pool, &row).await.unwrap();
}

async fn json_of(resp: Response) -> (StatusCode, serde_json::Value) {
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap_or_default())
}

#[tokio::test]
async fn a_ready_session_severs_an_ingest_of_its_own_event() {
    let mut h = host("enforce").await;
    let event_id = event_with_delivery(&h.state, CI_EVENT, "delivering").await;
    session(&h.state, "s1", "ready", Some(event_id)).await;
    let server = vps(200, serde_json::json!({ "ingest": "primary" }), 1).await;

    let (status, body) = json_of(
        session_fault(
            &h.state,
            "s1",
            "e2e rtmp",
            "primary",
            server.address().port(),
        )
        .await,
    )
    .await;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["ingest"], "primary");
    let row = the_audit_row(&mut h.audit_rx);
    assert_eq!(row.detail["requester"], "av-gate:camera-box");
    assert_eq!(row.event_id, Some(event_id));
}

/// #470: camera-box's script still offers `backup`. It gets a 400 that says
/// why, and nothing is cut: a silent fallback to the only connection would
/// kill the broadcast its measurement runs on.
#[tokio::test]
async fn a_backup_ingest_is_refused_with_a_clear_text() {
    let mut h = host("enforce").await;
    let event_id = event_with_delivery(&h.state, CI_EVENT, "delivering").await;
    session(&h.state, "s1", "ready", Some(event_id)).await;
    let server = silent_vps().await;

    let (status, body) = json_of(
        session_fault(
            &h.state,
            "s1",
            "e2e rtmp",
            "backup",
            server.address().port(),
        )
        .await,
    )
    .await;

    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"], "fault_refused");
    let text = body["detail"].as_str().unwrap();
    assert!(text.contains("no backup ingest any more"), "{text}");
    assert_eq!(the_audit_row(&mut h.audit_rx).detail["status"], 400);
}

#[tokio::test]
async fn a_session_not_on_air_has_nothing_to_sever() {
    let mut h = host("enforce").await;
    let event_id = event_with_delivery(&h.state, CI_EVENT, "delivering").await;
    session(&h.state, "starting", "starting", Some(event_id)).await;
    session(&h.state, "eventless", "ready", None).await;
    let server = silent_vps().await;
    let port = server.address().port();

    for id in ["starting", "eventless"] {
        let (status, body) =
            json_of(session_fault(&h.state, id, "e2e rtmp", "primary", port).await).await;
        assert_eq!(status, StatusCode::CONFLICT, "{id}: {body}");
        assert_eq!(body["error"], "not_ready", "{id}");
    }
    let (status, body) =
        json_of(session_fault(&h.state, "missing", "e2e rtmp", "primary", port).await).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"], "not_found");
    assert!(h.audit_rx.try_recv().is_err(), "nothing was relayed");
}

#[tokio::test]
async fn a_vps_refusal_reaches_the_session_caller_as_fault_refused() {
    let h = host("enforce").await;
    let event_id = event_with_delivery(&h.state, CI_EVENT, "delivering").await;
    session(&h.state, "s1", "ready", Some(event_id)).await;
    let server = vps(409, serde_json::json!({ "error": "no_live_session" }), 1).await;

    let (status, body) = json_of(
        session_fault(
            &h.state,
            "s1",
            "e2e rtmp",
            "primary",
            server.address().port(),
        )
        .await,
    )
    .await;

    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "fault_refused");
    assert!(body["detail"].as_str().unwrap().contains("no_live_session"));
}

fn session_request(auth: Option<&str>, body: &str) -> Request<Body> {
    let mut b = Request::builder()
        .method("POST")
        .uri("/api/v1/av-gate/session/s1/fault")
        .header("content-type", "application/json");
    if let Some(a) = auth {
        b = b.header("authorization", a);
    }
    b.body(Body::from(body.to_string())).unwrap()
}

#[tokio::test]
async fn the_session_route_needs_the_lan_the_token_and_a_valid_body() {
    let h = host("log_only").await;
    let bearer = format!("Bearer {TOKEN}");
    let body = r#"{"alias":"e2e rtmp","ingest":"primary"}"#;

    let (status, _) = send(&h.state, session_request(None, body)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let mut tunneled = session_request(Some(&bearer), body);
    tunneled
        .headers_mut()
        .insert("cf-connecting-ip", "203.0.113.7".parse().unwrap());
    let (status, text) = send(&h.state, tunneled).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{text}");
    assert!(text.contains("lan_only"));

    let (status, text) = send(&h.state, session_request(Some(&bearer), "{}")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{text}");

    let (status, text) = send(&h.state, session_request(Some(&bearer), body)).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "authorized: {text}");
}
