//! #469: `POST /api/fault/sever_ingest` severs one armed ingest's live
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
    post_at(state, token, "/api/fault/sever_ingest", body).await
}

async fn post_at(
    state: Arc<AppState>,
    token: Option<&str>,
    uri: &str,
    body: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let mut req = Request::builder()
        .method("POST")
        .uri(uri)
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
async fn a_sever_of_the_armed_primary_cuts_its_session_and_is_audited() {
    let state = state_with(vec![("e2e rtmp", true)]);
    let stats = stats_of(&state, "e2e rtmp").await;
    let (session, mut peer) = pair().await;
    let _reg = {
        let mut s = stats.lock().await;
        s.current_chunk_id = 41;
        s.ingest_faults
            .as_ref()
            .expect("armed")
            .hook(Ingest::Primary)
            .register(&session)
            .unwrap()
    };

    let (status, body) = post(
        Arc::clone(&state),
        Some(TOKEN),
        serde_json::json!({ "alias": "e2e rtmp", "ingest": "primary" }),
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
async fn a_sever_of_the_backup_names_the_backups_last_chunk() {
    let state = state_with(vec![("e2e rtmp", true)]);
    let stats = stats_of(&state, "e2e rtmp").await;
    let (session, mut peer) = pair().await;
    let backup = Arc::new(crate::backup_mirror::BackupMirrorState::default());
    backup.note_pushed(0, Some(57));
    let _reg = {
        let mut s = stats.lock().await;
        s.backup_ingest = Some(Arc::clone(&backup));
        s.ingest_faults
            .as_ref()
            .expect("armed")
            .hook(Ingest::Backup)
            .register(&session)
            .unwrap()
    };

    let (status, body) = post(
        Arc::clone(&state),
        Some(TOKEN),
        serde_json::json!({ "alias": "e2e rtmp", "ingest": "backup" }),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["ingest"], "backup");
    assert_eq!(body["last_pushed_chunk_id"], 57);
    assert!(reads_eof(&mut peer).await);
    assert_eq!(fault_rows(&state)[0].detail["ingest"], "backup");
}

#[tokio::test]
async fn refusals_are_named_and_never_audited() {
    let state = state_with(vec![("armed", true), ("church", false)]);
    for (body, status, error) in [
        (
            serde_json::json!({ "alias": "missing", "ingest": "primary" }),
            StatusCode::NOT_FOUND,
            "not_found",
        ),
        (
            serde_json::json!({ "alias": "church", "ingest": "primary" }),
            StatusCode::CONFLICT,
            "fault_injection_disabled",
        ),
        (
            serde_json::json!({ "alias": "armed", "ingest": "backup" }),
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
async fn an_unknown_ingest_name_is_rejected() {
    let state = state_with(vec![("armed", true)]);
    let (status, _) = post(
        state,
        Some(TOKEN),
        serde_json::json!({ "alias": "armed", "ingest": "both" }),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn the_route_is_behind_the_bearer_gate() {
    let state = state_with(vec![("armed", true)]);
    let (status, _) = post(
        Arc::clone(&state),
        None,
        serde_json::json!({ "alias": "armed", "ingest": "primary" }),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(fault_rows(&state).is_empty());
}

#[test]
fn the_last_pushed_chunk_is_read_per_ingest() {
    let mut stats = crate::endpoint_stats::EndpointStats {
        current_chunk_id: 12,
        ..Default::default()
    };
    assert_eq!(last_pushed_chunk_id(&stats, Ingest::Primary), Some(12));
    assert_eq!(
        last_pushed_chunk_id(&stats, Ingest::Backup),
        None,
        "no backup"
    );
    let backup = Arc::new(crate::backup_mirror::BackupMirrorState::default());
    stats.backup_ingest = Some(Arc::clone(&backup));
    assert_eq!(last_pushed_chunk_id(&stats, Ingest::Backup), None);
    backup.note_pushed(0, Some(11));
    assert_eq!(last_pushed_chunk_id(&stats, Ingest::Backup), Some(11));
}

// #469: `POST /api/fault/stall_ingest` holds one armed ingest's sends.

const STALL: &str = "/api/fault/stall_ingest";

fn stall_rows(state: &AppState) -> Vec<crate::audit_ring::RingRow> {
    let (rows, _) = state.audit_ring.since(0);
    rows.into_iter()
        .filter(|r| r.action == Action::FaultStalled)
        .collect()
}

#[tokio::test]
async fn a_stall_of_the_armed_backup_holds_it_and_is_audited() {
    let state = state_with(vec![("e2e rtmp", true)]);
    let stats = stats_of(&state, "e2e rtmp").await;
    let (session, _peer) = pair().await;
    let backup = Arc::new(crate::backup_mirror::BackupMirrorState::default());
    backup.note_pushed(0, Some(57));
    let hook = {
        let mut s = stats.lock().await;
        s.backup_ingest = Some(Arc::clone(&backup));
        s.ingest_faults
            .as_ref()
            .expect("armed")
            .hook(Ingest::Backup)
            .clone()
    };
    let _reg = hook.register(&session).unwrap();

    let (status, body) = post_at(
        Arc::clone(&state),
        Some(TOKEN),
        STALL,
        serde_json::json!({ "alias": "e2e rtmp", "ingest": "backup", "stall_ms": 14_000 }),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["ingest"], "backup");
    assert_eq!(body["stall_ms"], 14_000);
    assert_eq!(body["last_pushed_chunk_id"], 57);
    let until = hook.stall_deadline().expect("the backup's sends are held");
    let left = until - tokio::time::Instant::now();
    assert!(
        left > std::time::Duration::from_millis(13_000)
            && left <= std::time::Duration::from_millis(14_000),
        "held for the asked 14 s, {left:?} left"
    );
    assert!(hook.is_armed(), "a stall cuts nothing");
    let rows = stall_rows(&state);
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].endpoint.as_deref(), Some("e2e rtmp"));
    assert_eq!(rows[0].detail["stall_ms"], 14_000);
    assert_eq!(rows[0].detail["last_pushed_chunk_id"], 57);
    assert_eq!(rows[0].detail["unix_ms"], body["unix_ms"]);
    assert!(
        fault_rows(&state).is_empty(),
        "a stall is no fault_injected row: the death gate pairs those with deaths"
    );
}

#[tokio::test]
async fn stall_refusals_are_named_and_never_audited() {
    let state = state_with(vec![("armed", true), ("church", false)]);
    for (body, status, error) in [
        (
            serde_json::json!({ "alias": "armed", "ingest": "backup", "stall_ms": 999 }),
            StatusCode::BAD_REQUEST,
            "bad_stall_ms",
        ),
        (
            serde_json::json!({ "alias": "armed", "ingest": "backup", "stall_ms": 25_001 }),
            StatusCode::BAD_REQUEST,
            "bad_stall_ms",
        ),
        (
            serde_json::json!({ "alias": "missing", "ingest": "backup", "stall_ms": 5_000 }),
            StatusCode::NOT_FOUND,
            "not_found",
        ),
        (
            serde_json::json!({ "alias": "church", "ingest": "backup", "stall_ms": 5_000 }),
            StatusCode::CONFLICT,
            "fault_injection_disabled",
        ),
        (
            serde_json::json!({ "alias": "armed", "ingest": "backup", "stall_ms": 5_000 }),
            StatusCode::CONFLICT,
            "no_live_session",
        ),
    ] {
        let (got, json) = post_at(Arc::clone(&state), Some(TOKEN), STALL, body.clone()).await;
        assert_eq!(got, status, "{body} -> {json}");
        assert_eq!(json["error"], error, "{body}");
    }
    assert!(stall_rows(&state).is_empty());
    let (status, _) = post_at(
        Arc::clone(&state),
        None,
        STALL,
        serde_json::json!({ "alias": "armed", "ingest": "backup", "stall_ms": 5_000 }),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "behind the bearer gate");
}
