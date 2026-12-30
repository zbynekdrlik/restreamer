//! #83: which texts are read from YouTube.

use super::*;
use crate::test_env::env_guard;
use rs_core::db::{create_memory_pool, run_migrations, youtube_oauth as yo};
use serde_json::json;
use wiremock::matchers::{header, method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

async fn signed_in() -> sqlx::SqlitePool {
    let pool = create_memory_pool().await.unwrap();
    run_migrations(&pool).await.unwrap();
    yo::upsert_oauth_by_label(
        &pool,
        "church",
        "TOK",
        "refresh-token",
        "https://oauth2.googleapis.com/token",
        "cid",
        "csec",
        "https://www.googleapis.com/auth/youtube.readonly",
        Some("2099-01-01T00:00:00Z"),
    )
    .await
    .unwrap();
    pool
}

/// YouTube answers `query` on `endpoint` with `items`, exactly once.
async fn answers(
    server: &MockServer,
    endpoint: &str,
    query: &[(&str, &str)],
    items: serde_json::Value,
) {
    let mut mock = Mock::given(method("GET"))
        .and(path(endpoint))
        .and(query_param(
            "part",
            if endpoint == "/channels" {
                "snippet"
            } else {
                "id,snippet"
            },
        ))
        .and(header("authorization", "Bearer TOK"));
    for &(name, value) in query {
        mock = mock.and(query_param(name, value));
    }
    mock.respond_with(ResponseTemplate::new(200).set_body_json(json!({ "items": items })))
        .expect(1)
        .mount(server)
        .await;
}

#[tokio::test]
async fn the_live_and_the_announced_broadcasts_are_read_with_their_texts() {
    let _g = env_guard().lock().await;
    let server = MockServer::start().await;
    unsafe { std::env::set_var("YOUTUBE_API_BASE", server.uri()) };
    let pool = signed_in().await;
    answers(
        &server,
        "/liveBroadcasts",
        &[("broadcastStatus", "active"), ("broadcastType", "all")],
        json!([{ "id": "b1", "snippet": { "title": "Naživo" } }]),
    )
    .await;
    answers(
        &server,
        "/liveBroadcasts",
        &[("broadcastStatus", "upcoming"), ("broadcastType", "all")],
        json!([{ "id": "b2", "snippet": {
            "title": "Nedeľa",
            "description": "Vitajte",
            "scheduledStartTime": "2027-01-03T09:00:00Z",
        } }]),
    )
    .await;

    let texts = broadcast_texts(&pool, "church").await.unwrap();
    assert_eq!(
        texts,
        [
            BroadcastText {
                id: "b1".into(),
                title: "Naživo".into(),
                description: String::new(),
                starts_at: None,
                live: true,
            },
            BroadcastText {
                id: "b2".into(),
                title: "Nedeľa".into(),
                description: "Vitajte".into(),
                starts_at: Some("2027-01-03T09:00:00Z".parse().unwrap()),
                live: false,
            },
        ]
    );
    unsafe { std::env::remove_var("YOUTUBE_API_BASE") };
}

#[tokio::test]
async fn the_name_of_the_channel_is_read() {
    let _g = env_guard().lock().await;
    let server = MockServer::start().await;
    unsafe { std::env::set_var("YOUTUBE_API_BASE", server.uri()) };
    let pool = signed_in().await;
    let mine = json!([{ "snippet": { "title": "Nový domov" } }]);
    answers(&server, "/channels", &[("mine", "true")], mine).await;

    let title = channel_title(&pool, "church").await.unwrap();
    assert_eq!(title.as_deref(), Some("Nový domov"));
    unsafe { std::env::remove_var("YOUTUBE_API_BASE") };
}

#[tokio::test]
async fn a_refused_read_is_an_error_not_an_empty_list() {
    let _g = env_guard().lock().await;
    let server = MockServer::start().await;
    unsafe { std::env::set_var("YOUTUBE_API_BASE", server.uri()) };
    let pool = signed_in().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(403))
        .mount(&server)
        .await;
    assert!(broadcast_texts(&pool, "church").await.is_err());
    assert!(channel_title(&pool, "church").await.is_err());
    unsafe { std::env::remove_var("YOUTUBE_API_BASE") };
}
