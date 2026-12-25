//! #469: `POST /api/fault/sever_ingest` severs an armed endpoint's live
//! session (a real loopback socket here), audits and answers; it refuses an
//! unknown, unarmed or unconnected endpoint without an audit row.

use super::*;
use crate::ingest_fault::test_sockets::{pair, reads_eof};
use axum::body::Body;
use axum::http::Request;
use rs_core::audit::Action;
use tokio::sync::RwLock;
use tower::ServiceExt;

const TOKEN: &str = "vps-token";

fn state_with(endpoints: Vec<(&str, bool)>) -> Arc<AppState> {
    let mut state = AppState::new_for_test();
    state.auth_token = RwLock::new(Some(TOKEN.to_string()));
    let mut map = std::collections::HashMap::new();
    for (alias, fault_injection) in endpoints {
        let mut cfg = crate::EndpointHandle::stub_for_test(1).config().clone();
        cfg.alias = alias.to_string();
        cfg.fault_injection = fault_injection;
        map.insert(
            alias.to_string(),
            crate::EndpointHandle::stub_with_config_for_test(cfg, 1),
        );
    }
    state.endpoints = RwLock::new(map);
    Arc::new(state)
}

async fn post(
    state: Arc<AppState>,
    token: Option<&str>,
    body: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let mut req = Request::builder()
        .method("POST")
        .uri("/api/fault/sever_ingest")
        .header("content-type", "application/json");
    if let Some(t) = token {
        req = req.header("authorization", format!("Bearer {t}"));
    }
    let req = req.body(Body::from(body.to_string())).unwrap();
    let resp = crate::api::router(state).oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 16)
        .await
        .unwrap();
    let json = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
    (status, json)
}

async fn stats_of(state: &AppState, alias: &str) -> crate::endpoint_stats::Stats {
    state.endpoints.read().await[alias].stats_for_test()
}

fn fault_rows(state: &AppState) -> Vec<crate::audit_ring::RingRow> {
    let (rows, _) = state.audit_ring.since(0);
    rows.into_iter()
        .filter(|r| r.action == Action::FaultInjected)
        .collect()
}

#[tokio::test]
async fn a_sever_of_an_armed_endpoint_cuts_its_session_and_is_audited() {
    let state = state_with(vec![("e2e rtmp", true)]);
    let stats = stats_of(&state, "e2e rtmp").await;
    let (session, mut peer) = pair().await;
    let _reg = {
        let mut s = stats.lock().await;
        s.current_chunk_id = 41;
        s.fault_hook
            .as_ref()
            .expect("armed")
            .register(&session)
            .unwrap()
    };

    let (status, body) = post(
        Arc::clone(&state),
        Some(TOKEN),
        serde_json::json!({ "alias": "e2e rtmp" }),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["alias"], "e2e rtmp");
    assert_eq!(body["ingest"], "primary");
    assert_eq!(body["last_pushed_chunk_id"], 41);
    assert!(body["unix_ms"].as_i64().unwrap() > 1_600_000_000_000);
    assert!(reads_eof(&mut peer).await, "the live session is cut");
    let rows = fault_rows(&state);
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].endpoint.as_deref(), Some("e2e rtmp"));
    assert_eq!(rows[0].detail["ingest"], "primary");
    assert_eq!(rows[0].detail["last_pushed_chunk_id"], 41);
    assert_eq!(rows[0].detail["unix_ms"], body["unix_ms"]);
}

#[tokio::test]
async fn refusals_are_named_and_never_audited() {
    let state = state_with(vec![("armed", true), ("church", false)]);
    for (body, status, error) in [
        (
            serde_json::json!({ "alias": "missing" }),
            StatusCode::NOT_FOUND,
            "not_found",
        ),
        (
            serde_json::json!({ "alias": "church" }),
            StatusCode::CONFLICT,
            "fault_injection_disabled",
        ),
        (
            serde_json::json!({ "alias": "armed" }),
            StatusCode::CONFLICT,
            "no_live_session",
        ),
    ] {
        let (got, json) = post(Arc::clone(&state), Some(TOKEN), body.clone()).await;
        assert_eq!(got, status, "{body} -> {json}");
        assert_eq!(json["error"], error, "{body}");
    }
    assert!(fault_rows(&state).is_empty());
}

#[tokio::test]
async fn a_request_that_names_an_ingest_cuts_nothing() {
    let state = state_with(vec![("armed", true)]);
    let stats = stats_of(&state, "armed").await;
    let hook = stats.lock().await.fault_hook.clone().expect("armed");
    let (session, _peer) = pair().await;
    let _reg = hook.register(&session).unwrap();
    let (status, _) = post(
        Arc::clone(&state),
        Some(TOKEN),
        serde_json::json!({ "alias": "armed", "ingest": "backup" }),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(hook.is_armed(), "the live session is still there");
    assert!(fault_rows(&state).is_empty());
}

#[tokio::test]
async fn the_route_is_behind_the_bearer_gate() {
    let state = state_with(vec![("armed", true)]);
    let (status, _) = post(
        Arc::clone(&state),
        None,
        serde_json::json!({ "alias": "armed" }),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(fault_rows(&state).is_empty());
}
