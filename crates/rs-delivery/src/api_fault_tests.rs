//! #469: `POST /api/fault/sever_ingest` severs one armed ingest's live
//! session (a real loopback socket here), audits and answers; it refuses an
//! unknown, unarmed or unconnected endpoint without an audit row.

use super::*;
use axum::body::Body;
use axum::http::Request;
use rs_core::audit::Action;
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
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

async fn pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local addr");
    let client = TcpStream::connect(addr).await.expect("connect");
    let (server, _) = listener.accept().await.expect("accept");
    (client, server)
}

async fn reads_eof(server: &mut TcpStream) -> bool {
    let mut buf = [0u8; 8];
    matches!(
        tokio::time::timeout(Duration::from_secs(5), server.read(&mut buf)).await,
        Ok(Ok(0))
    )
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
