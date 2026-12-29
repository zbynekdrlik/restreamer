use super::*;
use crate::state::AppState;
use crate::streamer_test_server::{BOUND, MockStreamer, live, whole};
use axum::body::Body;
use axum::http::{Request, header};
use serde_json::json;
use tower::ServiceExt;

fn named(name: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(CLIENT_HEADER, name.parse().unwrap());
    headers
}

#[test]
fn only_the_page_is_a_person() {
    assert_eq!(caller(&named("restreamer-page")), "restreamer-page");
    for tool in ["restreamer-ci", "companion", "page", ""] {
        assert_eq!(caller(&named(tool)), "restreamer-ci", "{tool:?}");
    }
    assert_eq!(caller(&HeaderMap::new()), "restreamer-ci", "no name");
}

#[test]
fn a_refusal_is_said_in_plain_words() {
    let refused = |status, code: &str| {
        let why = NotDone::Refused {
            status,
            code: code.into(),
            message: "why it is so".into(),
        };
        answer(&why, "restreamer-page")
    };
    for (status, code, word) in [
        (403, "people_only", "meno „restreamer-page“"),
        (409, "in_service", "beží prenos"),
        (503, "unavailable", "sa práve spúšťa znova"),
        (501, "not_supported", "vysielať nevie"),
        (400, "bad_request", "odmietol: why it is so (bad_request)"),
        (500, "", "odmietol (HTTP 500)"),
    ] {
        let (said, text) = refused(status, code);
        assert_eq!(said.as_u16(), status, "{code}");
        assert!(text.contains(word), "{code}: {text}");
    }
    assert_eq!(refused(0, "x").0, StatusCode::BAD_GATEWAY, "no such status");

    let (status, text) = answer(&NotDone::SwitchedOff, "x");
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(text.contains("vypnutý"), "{text}");
    let (status, text) = answer(&NotDone::NoAnswer("refused".into()), "x");
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert!(text.contains("neodpovedá"), "{text}");
}

#[tokio::test]
async fn the_config_says_which_application_it_is() {
    let kind = |app, enabled| {
        let mut config = Config::for_testing();
        config.broadcast.app = app;
        config.obs.enabled = enabled;
        let (ws_tx, _) = broadcast::channel(4);
        let (_switch, rig) = watch::channel(RigState::Off);
        BroadcastClient::spawn(&config, ws_tx, rig).map(|c| match c {
            BroadcastClient::Obs(_) => BroadcastApp::Obs,
            BroadcastClient::Streamer(_) => BroadcastApp::Streamer,
            BroadcastClient::Fixed(_) => unreachable!(),
        })
    };
    assert_eq!(kind(BroadcastApp::Obs, false), None);
    assert_eq!(kind(BroadcastApp::Obs, true), Some(BroadcastApp::Obs));
    // The switch of OBS's connection is not streamer's.
    for enabled in [false, true] {
        let app = kind(BroadcastApp::Streamer, enabled);
        assert_eq!(app, Some(BroadcastApp::Streamer));
    }
}

/// restreamer's API in a house with the streamer of `mock`.
async fn house(mock: &MockStreamer) -> (AppState, axum::Router) {
    let pool = rs_core::db::create_memory_pool().await.unwrap();
    rs_core::db::run_migrations(&pool).await.unwrap();
    let mut config = Config::for_testing();
    config.broadcast.app = BroadcastApp::Streamer;
    config.broadcast.streamer_url = mock.url.clone();
    let (ws_tx, _) = broadcast::channel(16);
    let state = AppState::new_for_tests(pool, config, ws_tx);
    (state.clone(), crate::router::build_router(state))
}

async fn send(router: &axum::Router, request: Request<Body>) -> (StatusCode, String) {
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .unwrap();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

fn post(path: &str, client: Option<&str>) -> Request<Body> {
    let mut request = Request::post(path);
    if let Some(name) = client {
        request = request.header(CLIENT_HEADER, name);
    }
    request.body(Body::empty()).unwrap()
}

#[tokio::test]
async fn the_buttons_reach_streamer_and_its_refusal_reaches_the_page() {
    let mock = MockStreamer::start().await;
    let (_state, router) = house(&mock).await;
    let page = Some("restreamer-page");
    let (status, _) = send(&router, post("/api/v1/obs/start-stream", page)).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send(&router, post("/api/v1/obs/stop-stream", None)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        mock.commands(),
        [
            ("restreamer-page".to_string(), json!({ "on": true })),
            ("restreamer-ci".to_string(), json!({ "on": false })),
        ]
    );

    mock.refuse(StatusCode::FORBIDDEN, "people_only", "a tool");
    let (status, text) = send(&router, post("/api/v1/obs/stop-stream", None)).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(text.contains("restreamer-ci"), "{text}");
}

#[tokio::test]
async fn the_status_is_that_of_streamer() {
    let mut mock = MockStreamer::start().await;
    let (_state, router) = house(&mock).await;
    let c = mock.accept().await;
    c.say.send(whole(3, live())).unwrap();
    let read = async {
        loop {
            let get = Request::get("/api/v1/obs/status").body(Body::empty());
            let (status, body) = send(&router, get.unwrap()).await;
            assert_eq!(status, StatusCode::OK);
            let body: serde_json::Value = serde_json::from_str(&body).unwrap();
            if body["connected"] == true {
                return body;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    };
    let body = tokio::time::timeout(BOUND, read).await.unwrap();
    assert_eq!(body["app"], "streamer", "{body}");
    assert_eq!(body["streaming"], true, "{body}");
    assert_eq!(body["wanted"], true, "{body}");
}

/// The page may stand at another name of this computer, so the browser asks
/// first whether it may send its name.
#[tokio::test]
async fn the_page_may_send_its_name() {
    let mock = MockStreamer::start().await;
    let (_state, router) = house(&mock).await;
    let ask = Request::options("/api/v1/obs/stop-stream")
        .header(header::HOST, "stream.lan:8910")
        .header(header::ORIGIN, "http://stream.lan:8910")
        .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
        .header(header::ACCESS_CONTROL_REQUEST_HEADERS, CLIENT_HEADER)
        .body(Body::empty())
        .unwrap();
    let response = router.oneshot(ask).await.unwrap();
    let allowed = response.headers()[header::ACCESS_CONTROL_ALLOW_HEADERS]
        .to_str()
        .unwrap()
        .to_string();
    assert!(allowed.contains(CLIENT_HEADER), "{allowed}");
}

/// The choice in the settings takes effect at once, both ways.
#[tokio::test]
async fn another_application_in_the_config_is_another_client() {
    let mut mock = MockStreamer::start().await;
    let (state, router) = house(&mock).await;
    let mut c = mock.accept().await;
    c.say.send(whole(3, live())).unwrap();
    let mut events = state.ws_tx.subscribe();
    let mut shown = async |expected: (BroadcastApp, bool)| {
        let is_it = |e| matches!(e, WsEvent::ObsStatus { app, connected, .. } if (app, connected) == expected);
        tokio::time::timeout(BOUND, async {
            while !is_it(events.recv().await.unwrap()) {}
        })
        .await
        .unwrap_or_else(|_| panic!("an open page never shows {expected:?}"));
    };
    let patch = |body: serde_json::Value| {
        Request::patch("/api/v1/config")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap()
    };
    let app = || async {
        let client = state.broadcast_client.read().await.clone();
        match client {
            Some(client) => Some(client.get_status().await.app),
            None => None,
        }
    };

    // Something else changes: the connection stays.
    let other = json!({ "delivery": { "long_stream_warn_secs": 9001 } });
    assert_eq!(send(&router, patch(other)).await.0, StatusCode::OK);
    assert!(mock.is_left_alone().await, "the same connection");

    let obs = json!({ "broadcast": { "app": "obs" }, "obs": { "enabled": true } });
    assert_eq!(send(&router, patch(obs)).await.0, StatusCode::OK);
    assert!(c.is_hung_up().await, "streamer is let go");
    assert_eq!(app().await, Some(BroadcastApp::Obs));
    shown((BroadcastApp::Obs, false)).await;

    let back = json!({ "broadcast": { "app": "streamer" } });
    assert_eq!(send(&router, patch(back)).await.0, StatusCode::OK);
    let mut c = mock.accept().await;
    c.say.send(whole(3, live())).unwrap();
    shown((BroadcastApp::Streamer, true)).await;

    // No connection to OBS at all: nobody else tells an open page.
    let off = json!({ "broadcast": { "app": "obs" }, "obs": { "enabled": false } });
    assert_eq!(send(&router, patch(off)).await.0, StatusCode::OK);
    assert!(c.is_hung_up().await);
    assert_eq!(app().await, None);
    shown((BroadcastApp::Obs, false)).await;

    let back = json!({ "broadcast": { "app": "streamer" } });
    assert_eq!(send(&router, patch(back)).await.0, StatusCode::OK);
    mock.accept().await;
    assert_eq!(app().await, Some(BroadcastApp::Streamer));

    let wrong = json!({ "broadcast": { "app": "streamer", "streamer_url": "127.0.0.1" } });
    let (status, why) = send(&router, patch(wrong)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(why.contains("broadcast.streamer_url"), "{why}");
}
