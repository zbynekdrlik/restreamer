//! #437: the VPS `/api/status` endpoint entry carries the producer's live-edge
//! skips ahead.

use crate::api::router;
use crate::{AppState, EndpointHandle};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use std::sync::Arc;
use tower::util::ServiceExt;

const TOKEN: &str = "skips-status-token";

async fn status_json(state: Arc<AppState>) -> serde_json::Value {
    let req = Request::builder()
        .uri("/api/status")
        .header("authorization", format!("Bearer {TOKEN}"))
        .body(Body::empty())
        .unwrap();
    let resp = router(state).oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    serde_json::from_slice(&body).unwrap()
}

async fn state_with(alias: &str, handle: EndpointHandle) -> Arc<AppState> {
    let mut state = AppState::new_for_test();
    state.auth_token = tokio::sync::RwLock::new(Some(TOKEN.to_string()));
    let state = Arc::new(state);
    state
        .endpoints
        .write()
        .await
        .insert(alias.to_string(), handle);
    state
}

/// #437: the endpoint entry carries the producer's live-edge skips ahead.
#[tokio::test]
async fn the_endpoint_entry_carries_its_skips_ahead() {
    let fresh = state_with("clean", EndpointHandle::stub_for_test(1)).await;
    let json = status_json(fresh).await;
    let ep = &json["endpoints"][0];
    assert_eq!(ep["skips_ahead"]["count"], 0, "{ep}");
    assert!(ep["skips_ahead"]["last_at_unix_ms"].is_null());

    let handle = EndpointHandle::stub_for_test(1);
    {
        let stats = handle.stats_for_test();
        let mut s = stats.lock().await;
        s.skips_ahead.note(1_700_000_000_000);
        s.skips_ahead.note(1_700_000_062_000);
    }
    let state = state_with("KS-PP-TEST", handle).await;
    let json = status_json(state).await;
    let ep = &json["endpoints"][0];
    assert_eq!(ep["skips_ahead"]["count"], 2, "{ep}");
    assert_eq!(ep["skips_ahead"]["last_at_unix_ms"], 1_700_000_062_000_i64);
}
