//! #455: the VPS learns during the event which YouTube broadcasts end by
//! themselves, and only those get the rescue clip.

use super::*;
use rs_core::db::{create_memory_pool, run_migrations, youtube_oauth};
use serde_json::json;
use wiremock::matchers::{header, method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

const TEST_KEYS: [(&str, &str, &str); 4] = [
    ("yt ends", "YT_RTMP", "key-ends"),
    ("yt stays", "YT_RTMP", "key-stays"),
    ("yt unseen", "YT_RTMP", "key-unseen"),
    ("fb", "FB", "key-ends"),
];

/// An event in delivery with [`TEST_KEYS`], its VPS in state `vps`.
async fn event(vps: &str) -> SqlitePool {
    let pool = create_memory_pool().await.unwrap();
    run_migrations(&pool).await.unwrap();
    let event_id = db::upsert_streaming_event(&pool, "PP-live").await.unwrap();
    db::set_delivering_activated(&pool, event_id, true)
        .await
        .unwrap();
    for (alias, service, key) in TEST_KEYS {
        let ep = db::v2::create_endpoint_config(&pool, alias, service, key, false)
            .await
            .unwrap();
        db::v2::attach_endpoint_to_event(&pool, event_id, ep)
            .await
            .unwrap();
    }
    let instance = db::create_delivery_instance(
        &pool,
        1,
        "rs-delivery-evt1",
        "127.0.0.1",
        "cpx32",
        Some(event_id),
        "vps-token",
    )
    .await
    .unwrap();
    db::update_delivery_instance_status(&pool, instance, vps)
        .await
        .unwrap();
    pool
}

async fn grant(pool: &SqlitePool, label: &str) {
    youtube_oauth::upsert_oauth_by_label(
        pool,
        label,
        &format!("token-{label}"),
        "refresh",
        "https://oauth2.googleapis.com/token",
        "cid",
        "csec",
        "https://www.googleapis.com/auth/youtube.readonly",
        Some("2099-01-01T00:00:00Z"),
    )
    .await
    .unwrap();
}

/// YouTube: the grants "church" and "twin" are of the one channel that has
/// both broadcasts live; "broken" is refused.
async fn youtube() -> MockServer {
    let server = MockServer::start().await;
    let live = json!({ "items": [
        { "id": "b1", "contentDetails": { "boundStreamId": "s1", "enableAutoStop": true } },
        { "id": "b2", "contentDetails": { "boundStreamId": "s2", "enableAutoStop": false } },
    ]});
    for token in ["token-church", "token-twin"] {
        Mock::given(method("GET"))
            .and(path("/liveBroadcasts"))
            .and(query_param("broadcastStatus", "active"))
            .and(header("authorization", format!("Bearer {token}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(live.clone()))
            .mount(&server)
            .await;
    }
    let stream = |id: &str, key: &str| {
        json!({
            "id": id,
            "snippet": { "title": id },
            "status": { "streamStatus": "active" },
            "cdn": { "ingestionInfo": { "streamName": key } },
        })
    };
    Mock::given(method("GET"))
        .and(path("/liveStreams"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "items": [stream("s1", "key-ends"), stream("s2", "key-stays")]
        })))
        .mount(&server)
        .await;
    Mock::given(header("authorization", "Bearer token-broken"))
        .respond_with(ResponseTemplate::new(403))
        .mount(&server)
        .await;
    server
}

async fn vps(status: u16) -> MockServer {
    let vps = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/endpoints/outage_clip"))
        .and(header("authorization", "Bearer vps-token"))
        .respond_with(ResponseTemplate::new(status))
        .mount(&vps)
        .await;
    vps
}

async fn told(vps: &MockServer) -> Vec<serde_json::Value> {
    let mut told: Vec<serde_json::Value> = vps
        .received_requests()
        .await
        .unwrap()
        .iter()
        .map(|r| serde_json::from_slice(&r.body).unwrap())
        .collect();
    told.sort_by_key(|b| b["alias"].to_string());
    told
}

/// One round against the mocked YouTube.
async fn run(pool: &SqlitePool, youtube: &MockServer, vps: &MockServer) -> anyhow::Result<()> {
    let _g = crate::yt_health_test_env::env_guard().lock().await;
    // SAFETY: every test that reads or writes this variable holds the guard.
    unsafe { std::env::set_var("YOUTUBE_API_BASE", youtube.uri()) };
    let res = round(pool, vps.address().port()).await;
    unsafe { std::env::remove_var("YOUTUBE_API_BASE") };
    res
}

/// A broken grant and a second one of the same channel change nothing; an endpoint no
/// grant sees is left as it was started, and Facebook is never asked about.
#[tokio::test]
async fn the_vps_learns_which_broadcasts_end_by_themselves() {
    let (pool, youtube, vps) = (event("delivering").await, youtube().await, vps(200).await);
    grant(&pool, "broken").await;
    grant(&pool, "church").await;
    grant(&pool, "twin").await;
    run(&pool, &youtube, &vps).await.unwrap();
    assert_eq!(
        told(&vps).await,
        vec![
            json!({ "alias": "yt ends", "clip": true }),
            json!({ "alias": "yt stays", "clip": false }),
        ]
    );
}

/// An old VPS without the route: each endpoint is still tried, no error.
#[tokio::test]
async fn a_vps_that_refuses_does_not_stop_the_round() {
    let (pool, youtube, vps) = (event("delivering").await, youtube().await, vps(404).await);
    grant(&pool, "church").await;
    run(&pool, &youtube, &vps).await.unwrap();
    assert_eq!(told(&vps).await.len(), 2);
}

#[tokio::test]
async fn youtube_is_not_asked_without_a_delivery() {
    let youtube = youtube().await;
    let vps = vps(200).await;
    // No VPS to talk to yet, a stopped delivery, and no event at all.
    let starting = event("creating").await;
    let stopped = event("delivering").await;
    let id = db::get_streaming_event(&stopped).await.unwrap().unwrap().id;
    db::set_delivering_activated(&stopped, id, false)
        .await
        .unwrap();
    let empty = create_memory_pool().await.unwrap();
    run_migrations(&empty).await.unwrap();
    for pool in [&starting, &stopped, &empty] {
        grant(pool, "church").await;
        run(pool, &youtube, &vps).await.unwrap();
    }
    assert!(youtube.received_requests().await.unwrap().is_empty());
    assert!(told(&vps).await.is_empty());
}

#[tokio::test]
async fn the_loop_runs_until_the_service_ends() {
    let pool = create_memory_pool().await.unwrap();
    run_migrations(&pool).await.unwrap();
    let (tx, rx) = broadcast::channel(1);
    let task = tokio::spawn(run_outage_clip(pool, rx));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!task.is_finished(), "it runs for as long as the service");
    tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("the loop must end")
        .unwrap();
}
