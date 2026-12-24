//! #455: the host's live choice between the rescue clip and silence.

use super::*;
use axum::body::Body;
use axum::http::Request;
use tokio::sync::RwLock;
use tower::ServiceExt;

const TOKEN: &str = "vps-token";

fn state() -> Arc<AppState> {
    let mut state = AppState::new_for_test();
    state.auth_token = RwLock::new(Some(TOKEN.to_string()));
    let handle = crate::EndpointHandle::stub_for_test(1);
    state.endpoints = RwLock::new([("yt".to_string(), handle)].into());
    Arc::new(state)
}

async fn post(state: &Arc<AppState>, token: &str, alias: &str, clip: bool) -> StatusCode {
    let req = Request::builder()
        .method("POST")
        .uri("/api/endpoints/outage_clip")
        .header("content-type", "application/json")
        .header("authorization", format!("Bearer {token}"))
        .body(Body::from(
            serde_json::json!({ "alias": alias, "clip": clip }).to_string(),
        ))
        .unwrap();
    crate::api::router(Arc::clone(state))
        .oneshot(req)
        .await
        .unwrap()
        .status()
}

#[tokio::test]
async fn the_host_switches_an_endpoint_live() {
    let state = state();
    for clip in [false, true, false] {
        assert_eq!(post(&state, TOKEN, "yt", clip).await, StatusCode::OK);
        let endpoints = state.endpoints.read().await;
        assert_eq!(endpoints["yt"].outage_clip(), clip, "for the next outage");
        assert_eq!(
            endpoints["yt"].config().outage_clip,
            clip,
            "and for a respawn of the endpoint"
        );
    }
}

#[tokio::test]
async fn an_unknown_endpoint_and_a_wrong_token_are_refused() {
    let state = state();
    assert_eq!(
        post(&state, TOKEN, "nope", false).await,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        post(&state, "wrong", "yt", false).await,
        StatusCode::UNAUTHORIZED
    );
    assert!(state.endpoints.read().await["yt"].outage_clip());
}

/// An older host sends no `outage_clip`: its endpoints keep the clip.
#[test]
fn a_payload_without_the_choice_keeps_the_clip() {
    let clip = |mut cfg: serde_json::Value, choice: Option<bool>| {
        if let Some(choice) = choice {
            cfg["outage_clip"] = choice.into();
        }
        serde_json::from_value::<crate::api::EndpointConfig>(cfg)
            .unwrap()
            .outage_clip
    };
    let cfg = serde_json::json!({
        "alias": "yt", "service_type": "YT_RTMP", "stream_key": "k",
    });
    assert!(clip(cfg.clone(), None));
    assert!(!clip(cfg, Some(false)));
}
