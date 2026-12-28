//! The buffer figure of the dashboard: how many seconds of the broadcast lie
//! between the outputs and the newest uploaded chunk.
//!
//! Before the delivery server answers there is no buffer: a start is strict
//! live-edge (#174), so the server begins behind everything uploaded so far.
//! Counting those chunks showed the operator a buffer that fell to 0 at the
//! server's init (#380).

use rs_core::db;
use rs_core::models::DeliveryEndpointMetrics;
use sqlx::SqlitePool;

/// Newest chunk a normal (non-fast) output has reached; `None` until the server
/// has reported one. Fast outputs run near the live edge and say nothing about
/// the buffer.
pub(crate) fn normal_output_position(endpoints: &[DeliveryEndpointMetrics]) -> Option<i64> {
    endpoints
        .iter()
        .filter(|m| !m.is_fast)
        .map(|m| m.current_chunk_id)
        .max()
        .filter(|id| *id > 0)
}

/// Uploaded chunks ahead of `position`, 0 without one.
pub(crate) fn chunks_ahead(sent: i64, position: Option<i64>) -> i64 {
    position.map_or(0, |p| (sent - p).max(0))
}

/// Seconds of uploaded content ahead of `position`, 0 without one. At most
/// 1.5x the target: a genuine surplus stays visible, a sum of old sessions
/// does not (#187).
pub(crate) async fn buffer_secs(
    pool: &SqlitePool,
    event_id: i64,
    position: Option<i64>,
    target_delay_secs: u64,
) -> f64 {
    let Some(position) = position else {
        return 0.0;
    };
    let cap = target_delay_secs as f64 * 1.5;
    db::get_cache_duration_secs(pool, event_id, position)
        .await
        .unwrap_or(0.0)
        .min(cap)
}

#[cfg(test)]
#[path = "buffer_figure_tests.rs"]
mod tests;
