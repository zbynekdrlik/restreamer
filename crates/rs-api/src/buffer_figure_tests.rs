use super::*;

fn ep(alias: &str, current: i64, fast: bool) -> DeliveryEndpointMetrics {
    DeliveryEndpointMetrics {
        alias: alias.to_string(),
        alive: true,
        current_chunk_id: current,
        bytes_processed_total: 0,
        chunks_processed: 0,
        chunk_delay_secs: 0.0,
        stall_reason: None,
        ffmpeg_restart_count: 0,
        reconnect_count: 0,
        av_skew_ms: 0,
        fast_delay_target_secs: None,
        skips_ahead: 0,
        last_error: None,
        is_fast: fast,
        delivery_mode: None,
        rescue_eta_secs: None,
        youtube_health: None,
        facebook_health: None,
        lifecycle: rs_core::models::EndpointLifecycle::Live,
    }
}

/// An event with `count` uploaded chunks of 2 s each.
async fn event_with_sent_chunks(count: usize) -> (SqlitePool, i64) {
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    let event_id = db::create_streaming_event(&pool, "buffer").await.unwrap();
    for i in 0..count {
        let id = db::insert_chunk(&pool, event_id, &format!("/tmp/{i}.bin"), 100, "m", 2_000)
            .await
            .unwrap();
        db::set_chunk_sent(&pool, id).await.unwrap();
    }
    (pool, event_id)
}

#[test]
fn without_a_reported_position_there_is_none() {
    assert_eq!(normal_output_position(&[]), None);
    // Placeholders of a server that does not answer yet.
    let eps = [ep("YT", 0, false), ep("FB", 0, false)];
    assert_eq!(normal_output_position(&eps), None);
}

#[test]
fn a_fast_output_says_nothing_about_the_buffer() {
    // A fast output races to chunk 240 while the normal ones still wait.
    assert_eq!(normal_output_position(&[ep("Kiko", 240, true)]), None);
    let eps = [ep("Kiko", 240, true), ep("YT", 0, false)];
    assert_eq!(normal_output_position(&eps), None);
}

#[test]
fn the_position_is_the_newest_chunk_of_the_normal_outputs() {
    let eps = [
        ep("Kiko", 240, true),
        ep("FB", 50, false),
        ep("YT", 60, false),
        ep("BB", 55, false),
    ];
    assert_eq!(normal_output_position(&eps), Some(60));
    assert_eq!(normal_output_position(&[ep("YT", 1, false)]), Some(1));
}

/// #380: 16 chunks (32 s) are uploaded while the server boots. It will begin
/// behind them, so they are no buffer.
#[tokio::test]
async fn chunks_uploaded_before_the_server_answers_are_no_buffer() {
    let (pool, event_id) = event_with_sent_chunks(16).await;
    let placeholders = [ep("YT", 0, false)];
    let secs = buffer_secs(&pool, event_id, normal_output_position(&placeholders), 120).await;
    assert_eq!(secs, 0.0);
}

#[tokio::test]
async fn the_buffer_is_the_content_ahead_of_the_position() {
    let (pool, event_id) = event_with_sent_chunks(16).await;
    assert_eq!(buffer_secs(&pool, event_id, Some(10), 120).await, 12.0);
    assert_eq!(buffer_secs(&pool, event_id, Some(16), 120).await, 0.0);
}

/// #187: at most 1.5x the target.
#[tokio::test]
async fn the_buffer_is_capped() {
    let (pool, event_id) = event_with_sent_chunks(16).await;
    assert_eq!(buffer_secs(&pool, event_id, Some(1), 10).await, 15.0);
}

/// The count beside the seconds follows the same rule (#380).
#[test]
fn chunks_are_counted_from_the_position_and_not_without_one() {
    assert_eq!(chunks_ahead(16, None), 0);
    assert_eq!(chunks_ahead(16, Some(10)), 6);
    assert_eq!(chunks_ahead(16, Some(17)), 0);
}
