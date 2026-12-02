//! #444: the endpoint handlers accept a CUSTOM_RTMP endpoint with a valid
//! server URL, refuse a bad one with 400, keep the key masked on the read
//! routes, and never leave a stale URL on a retyped endpoint.

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use rs_core::db;

use crate::handlers::{
    CreateEndpointRequest, UpdateEndpointRequest, create_endpoint, get_endpoint_by_id,
    list_endpoints, update_endpoint,
};
use crate::state::AppState;

const CASTR_KEY: &str = "live_castr0000fixtureKeyWxYz";

async fn state() -> AppState {
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    let (ws_tx, _) = tokio::sync::broadcast::channel(16);
    AppState::new_for_tests(pool, rs_core::config::Config::for_testing(), ws_tx)
}

fn custom(alias: &str, rtmp_url: Option<&str>) -> Json<CreateEndpointRequest> {
    Json(CreateEndpointRequest {
        alias: alias.to_string(),
        service_type: "CUSTOM_RTMP".to_string(),
        stream_key: CASTR_KEY.to_string(),
        is_fast: None,
        rtmp_url: rtmp_url.map(str::to_string),
    })
}

fn no_change() -> UpdateEndpointRequest {
    UpdateEndpointRequest {
        alias: None,
        service_type: None,
        stream_key: None,
        enabled: None,
        is_fast: None,
        rtmp_url: None,
    }
}

async fn create_castr(state: &AppState) -> i64 {
    let (status, Json(body)) = create_endpoint(
        State(state.clone()),
        custom("Castr", Some(" rtmp://fr.castr.io/static/ ")),
    )
    .await
    .expect("a custom endpoint with a valid URL is created");
    assert_eq!(status, StatusCode::CREATED);
    body["id"].as_i64().unwrap()
}

#[tokio::test]
async fn a_custom_endpoint_is_created_listed_with_its_url_and_a_masked_key() {
    let state = state().await;
    let id = create_castr(&state).await;

    let stored = db::get_endpoint_config(&state.pool, id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.service_type, "CUSTOM_RTMP");
    assert_eq!(
        stored.rtmp_url, "rtmp://fr.castr.io/static",
        "the URL is stored normalized"
    );
    assert_eq!(stored.stream_key, CASTR_KEY);

    let Json(list) = list_endpoints(State(state.clone())).await.unwrap();
    let Json(one) = get_endpoint_by_id(State(state.clone()), Path(id))
        .await
        .unwrap();
    for body in [
        serde_json::to_value(&list[0]).unwrap(),
        serde_json::to_value(&one).unwrap(),
    ] {
        assert_eq!(body["rtmp_url"], "rtmp://fr.castr.io/static");
        assert_eq!(body["stream_key"], "***WxYz", "the key stays masked");
        assert!(!body.to_string().contains(CASTR_KEY));
    }
}

#[tokio::test]
async fn a_custom_endpoint_without_a_valid_url_is_a_400_and_stores_nothing() {
    let state = state().await;
    for url in [
        None,
        Some(""),
        Some("https://fr.castr.io/static"),
        Some("rtmp://fr.castr.io"),
        Some("rtmp:///static"),
        Some("rtmp://user:pw@fr.castr.io/static"),
    ] {
        assert_eq!(
            create_endpoint(State(state.clone()), custom("Castr", url))
                .await
                .unwrap_err(),
            StatusCode::BAD_REQUEST,
            "{url:?} must be rejected"
        );
    }
    assert!(
        db::list_endpoint_configs(&state.pool)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn a_fixed_service_ignores_a_sent_url() {
    let state = state().await;
    let req = Json(CreateEndpointRequest {
        service_type: "YT_RTMP".into(),
        ..custom("yt", Some("rtmp://elsewhere.example/live")).0
    });
    let (_, Json(body)) = create_endpoint(State(state.clone()), req).await.unwrap();
    let ep = db::get_endpoint_config(&state.pool, body["id"].as_i64().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ep.rtmp_url, "", "a YT endpoint stores no custom URL");
}

#[tokio::test]
async fn update_keeps_replaces_or_rejects_the_url_and_clears_it_on_retype() {
    let state = state().await;
    let id = create_castr(&state).await;
    let put =
        |req: UpdateEndpointRequest| update_endpoint(State(state.clone()), Path(id), Json(req));
    let url = || async {
        db::get_endpoint_config(&state.pool, id)
            .await
            .unwrap()
            .unwrap()
            .rtmp_url
    };

    // An unrelated edit keeps the stored URL.
    let rename = UpdateEndpointRequest {
        alias: Some("Castr 2".into()),
        ..no_change()
    };
    assert_eq!(put(rename).await, Ok(StatusCode::OK));
    assert_eq!(url().await, "rtmp://fr.castr.io/static");

    // A bad URL is refused and changes nothing.
    let bad = UpdateEndpointRequest {
        rtmp_url: Some("srt://fr.castr.io/static".into()),
        ..no_change()
    };
    assert_eq!(put(bad).await, Err(StatusCode::BAD_REQUEST));
    assert_eq!(url().await, "rtmp://fr.castr.io/static");

    // A new valid URL replaces it.
    let new = UpdateEndpointRequest {
        rtmp_url: Some("rtmps://de.castr.io:443/static".into()),
        ..no_change()
    };
    assert_eq!(put(new).await, Ok(StatusCode::OK));
    assert_eq!(url().await, "rtmps://de.castr.io:443/static");

    // Retyping to a fixed service drops the URL.
    let retype = UpdateEndpointRequest {
        service_type: Some("FB".into()),
        ..no_change()
    };
    assert_eq!(put(retype).await, Ok(StatusCode::OK));
    assert_eq!(url().await, "");

    // Retyping back to CUSTOM_RTMP without a URL is refused.
    let back = UpdateEndpointRequest {
        service_type: Some("CUSTOM_RTMP".into()),
        ..no_change()
    };
    assert_eq!(put(back).await, Err(StatusCode::BAD_REQUEST));
    let ep = db::get_endpoint_config(&state.pool, id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ep.service_type, "FB");
    assert_eq!(ep.alias, "Castr 2");
}
