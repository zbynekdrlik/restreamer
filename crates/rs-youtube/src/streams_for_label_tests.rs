//! Tests for `list_streams_for_label`: token refresh + correct bearer per label.

use crate::streams::{list_streams_for_label, live_auto_stop};
use crate::test_env::env_guard;
use rs_core::db::youtube_oauth as yo;
use rs_core::db::{create_memory_pool, run_migrations};
use wiremock::matchers::{header, method, path, query_param, query_param_is_missing};
use wiremock::{Mock, MockServer, ResponseTemplate};

async fn pool_with_label(
    label: &str,
    access_token: &str,
    expires_at: Option<&str>,
) -> sqlx::SqlitePool {
    let pool = create_memory_pool().await.unwrap();
    run_migrations(&pool).await.unwrap();
    yo::upsert_oauth_by_label(
        &pool,
        label,
        access_token,
        "refresh-token",
        "https://oauth2.googleapis.com/token",
        "cid",
        "csec",
        "https://www.googleapis.com/auth/youtube.readonly",
        expires_at,
    )
    .await
    .unwrap();
    pool
}

#[tokio::test]
async fn list_streams_for_label_sends_bearer_for_that_label() {
    let _g = env_guard().lock().await;
    let server = MockServer::start().await;
    unsafe {
        std::env::set_var("YOUTUBE_API_BASE", server.uri());
    }

    let pool = pool_with_label("bb", "TOK-BB", Some("2099-01-01T00:00:00Z")).await;

    Mock::given(method("GET"))
        .and(path("/liveStreams"))
        .and(query_param("mine", "true"))
        .and(header("authorization", "Bearer TOK-BB"))
        .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"items":[]}"#))
        .expect(1)
        .mount(&server)
        .await;

    let streams = list_streams_for_label(&pool, "bb").await.unwrap();
    assert!(streams.is_empty());
    unsafe {
        std::env::remove_var("YOUTUBE_API_BASE");
    }
}

#[tokio::test]
async fn list_streams_for_label_refreshes_when_expired() {
    let _g = env_guard().lock().await;
    let server = MockServer::start().await;
    unsafe {
        std::env::set_var("YOUTUBE_API_BASE", server.uri());
    }
    let token_uri = format!("{}/token", server.uri());
    let pool = create_memory_pool().await.unwrap();
    run_migrations(&pool).await.unwrap();
    yo::upsert_oauth_by_label(
        &pool,
        "bb",
        "OLD-TOK",
        "refresh-bb",
        &token_uri,
        "cid",
        "csec",
        "https://www.googleapis.com/auth/youtube.readonly",
        Some("2000-01-01T00:00:00Z"),
    )
    .await
    .unwrap();

    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(ResponseTemplate::new(200).set_body_string(
            r#"{"access_token":"NEW-TOK","expires_in":3600,"token_type":"Bearer"}"#,
        ))
        .expect(1)
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/liveStreams"))
        .and(header("authorization", "Bearer NEW-TOK"))
        .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"items":[]}"#))
        .expect(1)
        .mount(&server)
        .await;

    let _ = list_streams_for_label(&pool, "bb").await.unwrap();

    let row = yo::get_oauth_by_label(&pool, "bb").await.unwrap().unwrap();
    assert_eq!(row.access_token, "NEW-TOK");
    unsafe {
        std::env::remove_var("YOUTUBE_API_BASE");
    }
}

/// #455: the live broadcasts' auto-stop by stream key. A broadcast without a
/// bound stream, with an unknown one or without the setting says nothing.
/// Several broadcasts on one key: one with auto-stop on is enough.
#[tokio::test]
async fn live_auto_stop_maps_the_stream_key_to_the_setting() {
    let _g = env_guard().lock().await;
    let server = MockServer::start().await;
    unsafe {
        std::env::set_var("YOUTUBE_API_BASE", server.uri());
    }
    let pool = pool_with_label("bb", "TOK-BB", Some("2099-01-01T00:00:00Z")).await;
    let live = serde_json::json!({ "items": [
        { "id": "b1", "contentDetails": { "boundStreamId": "s1", "enableAutoStop": true } },
        { "id": "b2", "contentDetails": { "boundStreamId": "s2", "enableAutoStop": false } },
        { "id": "b3", "contentDetails": { "enableAutoStop": true } },
        { "id": "b4", "contentDetails": { "boundStreamId": "elsewhere", "enableAutoStop": true } },
        { "id": "b5", "contentDetails": { "boundStreamId": "s3" } },
        { "id": "b6", "contentDetails": { "boundStreamId": "s1", "enableAutoStop": false } },
        { "id": "b7", "contentDetails": { "boundStreamId": "s1", "enableAutoStop": true } },
    ]});
    Mock::given(method("GET"))
        .and(path("/liveBroadcasts"))
        .and(query_param("broadcastStatus", "active"))
        .and(query_param("broadcastType", "all"))
        .and(query_param_is_missing("mine"))
        .and(header("authorization", "Bearer TOK-BB"))
        .respond_with(ResponseTemplate::new(200).set_body_json(live))
        .expect(1)
        .mount(&server)
        .await;
    let stream = |id: &str, key: &str| {
        serde_json::json!({
            "id": id,
            "snippet": { "title": id },
            "status": { "streamStatus": "active" },
            "cdn": { "ingestionInfo": { "streamName": key } },
        })
    };
    let streams = serde_json::json!({
        "items": [stream("s1", "key-1"), stream("s2", "key-2"), stream("s3", "key-3")]
    });
    Mock::given(method("GET"))
        .and(path("/liveStreams"))
        .and(query_param("mine", "true"))
        .respond_with(ResponseTemplate::new(200).set_body_json(streams))
        .expect(1)
        .mount(&server)
        .await;

    let map = live_auto_stop(&pool, "bb").await.unwrap();
    assert_eq!(
        map,
        [("key-1".to_string(), true), ("key-2".to_string(), false)].into()
    );
    unsafe {
        std::env::remove_var("YOUTUBE_API_BASE");
    }
}

/// Nothing live: the streams are not read (one API unit, not two).
#[tokio::test]
async fn live_auto_stop_reads_no_streams_while_nothing_is_live() {
    let _g = env_guard().lock().await;
    let server = MockServer::start().await;
    unsafe {
        std::env::set_var("YOUTUBE_API_BASE", server.uri());
    }
    let pool = pool_with_label("bb", "TOK-BB", Some("2099-01-01T00:00:00Z")).await;
    Mock::given(method("GET"))
        .and(path("/liveBroadcasts"))
        .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"items":[]}"#))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/liveStreams"))
        .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"items":[]}"#))
        .expect(0)
        .mount(&server)
        .await;
    assert!(live_auto_stop(&pool, "bb").await.unwrap().is_empty());
    unsafe {
        std::env::remove_var("YOUTUBE_API_BASE");
    }
}
