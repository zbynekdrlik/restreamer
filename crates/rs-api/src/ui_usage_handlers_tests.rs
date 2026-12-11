//! #457: the usage-log routes through the real router (the access gate,
//! the CSRF check and the body extraction included), plus the DB side
//! effects.

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use rs_core::config::Config;
use rs_core::db;
use rs_core::models::WsEvent;
use rs_core::ui_usage::{BATCH_REFUSAL, DAYS_REFUSAL, UsageSummary};
use tokio::sync::broadcast;
use tower::ServiceExt;

use crate::router::build_router;
use crate::state::AppState;

const DAY: i64 = 86_400_000;

async fn test_state() -> AppState {
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    let (ws_tx, _) = broadcast::channel::<WsEvent>(16);
    AppState::new_for_tests(pool, Config::for_testing(), ws_tx)
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

async fn post(state: &AppState, content_type: &str, body: String) -> (StatusCode, String) {
    let response = build_router(state.clone())
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/ui-usage")
                .header(header::CONTENT_TYPE, content_type)
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

async fn get(state: &AppState, uri: &str) -> (StatusCode, String) {
    let response = build_router(state.clone())
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

async fn summary(state: &AppState, uri: &str) -> UsageSummary {
    let (status, body) = get(state, uri).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    serde_json::from_str(&body).unwrap()
}

async fn rows_in_table(state: &AppState) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM ui_usage")
        .fetch_one(&state.pool)
        .await
        .unwrap()
}

fn batch(events: &[(i64, &str, &str, &str)]) -> String {
    let events: Vec<_> = events
        .iter()
        .map(|(ts, page, control, kind)| {
            serde_json::json!({"ts_ms": ts, "page": page, "control": control, "kind": kind})
        })
        .collect();
    serde_json::json!({ "events": events }).to_string()
}

#[tokio::test]
async fn a_recorded_batch_reads_back_per_control_in_the_summary() {
    let state = test_state().await;
    let now = now_ms();
    let (status, _) = post(
        &state,
        "application/json",
        batch(&[
            (now - 3 * DAY, "/", "nav-settings", "click"),
            (now - 2000, "/", "nav-settings", "click"),
            (now - 1000, "/settings", "", "page"),
        ]),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    let s = summary(&state, "/api/v1/ui-usage/summary").await;
    assert_eq!(s.days, 400);
    assert_eq!(s.events, 3);
    assert_eq!(s.first_ms, Some(now - 3 * DAY));
    let top = &s.rows[0];
    assert_eq!(
        (top.page.as_str(), top.control.as_str(), top.kind.as_str()),
        ("/", "nav-settings", "click")
    );
    assert_eq!(top.count, 2);
    assert_eq!(top.days_used, 2);
    assert_eq!(top.first_ms, now - 3 * DAY);
    assert_eq!(top.last_ms, now - 2000);
    assert_eq!(top.live, 0);

    // A one-day window leaves the 3-day-old click out.
    let s = summary(&state, "/api/v1/ui-usage/summary?days=1").await;
    assert_eq!(s.days, 1);
    assert_eq!(s.events, 2);
    assert_eq!(s.rows[0].count, 1);
}

#[tokio::test]
async fn a_beacon_sent_as_text_plain_is_taken() {
    let state = test_state().await;
    let now = now_ms();
    let (status, _) = post(
        &state,
        "text/plain;charset=UTF-8",
        batch(&[(now, "/", "nav-uploads", "click")]),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(rows_in_table(&state).await, 1);
}

#[tokio::test]
async fn uses_while_an_event_delivers_are_live_in_the_summary() {
    let state = test_state().await;
    let id = db::create_streaming_event(&state.pool, "Sunday")
        .await
        .unwrap();
    db::set_delivering_activated(&state.pool, id, true)
        .await
        .unwrap();
    let (status, _) = post(
        &state,
        "application/json",
        batch(&[(now_ms(), "/", "start-delivery", "click")]),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let s = summary(&state, "/api/v1/ui-usage/summary").await;
    assert_eq!(s.rows[0].live, 1);
}

#[tokio::test]
async fn a_refused_batch_is_a_400_with_the_fixed_text_and_writes_nothing() {
    let state = test_state().await;
    let now = now_ms();
    // One bad event refuses the whole batch, the good one included.
    let (status, body) = post(
        &state,
        "application/json",
        batch(&[
            (now, "/", "ok", "click"),
            (now, "/", "<script>alert(1)</script>", "hover"),
        ]),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body, BATCH_REFUSAL);
    assert_eq!(rows_in_table(&state).await, 0);
}

#[tokio::test]
async fn a_days_out_of_range_is_a_400_with_the_fixed_text() {
    let state = test_state().await;
    for uri in [
        "/api/v1/ui-usage/summary?days=0",
        "/api/v1/ui-usage/summary?days=401",
        "/api/v1/ui-usage/summary?days=abc",
    ] {
        let (status, body) = get(&state, uri).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}");
        assert_eq!(body, DAYS_REFUSAL, "{uri}");
    }
}

#[tokio::test]
async fn a_post_prunes_rows_past_the_retention() {
    let state = test_state().await;
    let now = now_ms();
    // Seeded directly: a POST caps stamps only from above, but a 401-day-old
    // row is what the prune exists for.
    db::insert_ui_usage_batch(
        &state.pool,
        &[rs_core::ui_usage::UsageEvent {
            ts_ms: now - 401 * DAY,
            page: "/".into(),
            control: "old".into(),
            kind: rs_core::ui_usage::UsageKind::Click,
        }],
    )
    .await
    .unwrap();
    let (status, _) = post(
        &state,
        "application/json",
        batch(&[(now, "/", "new", "click")]),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let left: Vec<String> = sqlx::query_scalar("SELECT control FROM ui_usage")
        .fetch_all(&state.pool)
        .await
        .unwrap();
    assert_eq!(left, vec!["new".to_string()]);
}

#[tokio::test]
async fn an_empty_summary_has_no_first_use() {
    let state = test_state().await;
    let s = summary(&state, "/api/v1/ui-usage/summary").await;
    assert_eq!(s.events, 0);
    assert_eq!(s.first_ms, None);
    assert!(s.rows.is_empty());
    assert_eq!(s.from_ms, s.now_ms - 400 * DAY);
}

#[tokio::test]
async fn a_body_over_the_limit_is_refused_before_it_is_parsed() {
    let state = test_state().await;
    let pad = "x".repeat(super::MAX_BODY_BYTES);
    let body = format!(r#"{{"events":[],"pad":"{pad}"}}"#);
    let (status, _) = post(&state, "application/json", body).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(rows_in_table(&state).await, 0);
}

#[tokio::test]
async fn a_full_batch_under_the_limit_is_taken() {
    let state = test_state().await;
    let long = "\u{e9}".repeat(120);
    let now = now_ms();
    let events: Vec<(i64, &str, &str, &str)> = (0..200)
        .map(|_| (now, long.as_str(), long.as_str(), "click"))
        .collect();
    let (status, body) = post(&state, "application/json", batch(&events)).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    assert_eq!(rows_in_table(&state).await, 200);
}
