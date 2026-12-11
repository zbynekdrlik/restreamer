//! #457: the dashboard's usage log over HTTP (`rs_core::ui_usage`).
//!
//! - `POST /api/v1/ui-usage` takes one batch the dashboard recorded. The
//!   body is read as bytes whatever its content type: `navigator.sendBeacon`
//!   sends its string as `text/plain`, which axum's `Json` would refuse. A
//!   batch is taken whole or refused whole (400 with a fixed text, nothing
//!   written); a stored one is a 204. Each POST also prunes at most
//!   `PRUNE_LIMIT` rows older than the retention, so the table never needs
//!   a task of its own.
//! - `GET /api/v1/ui-usage/summary?days=N` (1..=400, default 400): over the
//!   last N days up to now, per page, control and kind the count, the
//!   distinct days used, the first and last use and the uses while an event
//!   was delivering (`live`). A `days` out of range is a 400 with a fixed
//!   text.

use axum::Json;
use axum::body::Bytes;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use rs_core::db;
use rs_core::ui_usage::{
    PRUNE_LIMIT, UsageSummary, parse_batch, parse_days, prune_cutoff, window_start,
};
use serde::Deserialize;
use tracing::{debug, info, warn};

use crate::state::AppState;

/// The largest body `POST /api/v1/ui-usage` reads (the route's
/// `DefaultBodyLimit`): a full batch (200 events, page and control at most
/// 120 characters each, up to 4 bytes per character) is under 220 KiB.
pub const MAX_BODY_BYTES: usize = 256 * 1024;

/// `POST /api/v1/ui-usage`.
pub async fn post_ui_usage(State(state): State<AppState>, body: Bytes) -> Response {
    let now_ms = chrono::Utc::now().timestamp_millis();
    let batch = match parse_batch(&body, now_ms) {
        Ok(batch) => batch,
        Err(refusal) => {
            warn!(
                bytes = body.len(),
                "ui usage: a batch was refused - nothing written"
            );
            return (StatusCode::BAD_REQUEST, refusal).into_response();
        }
    };
    let live = match db::insert_ui_usage_batch(&state.pool, &batch.events).await {
        Ok(live) => live,
        Err(e) => {
            warn!(%e, "ui usage: a batch could not be stored");
            let why = format!("the ui usage log could not be written: {e}");
            return (StatusCode::INTERNAL_SERVER_ERROR, why).into_response();
        }
    };
    debug!(
        events = batch.events.len(),
        live, "ui usage: a batch was recorded"
    );
    match db::prune_ui_usage(&state.pool, prune_cutoff(now_ms), PRUNE_LIMIT).await {
        Ok(0) => {}
        Ok(pruned) => info!(pruned, "ui usage: expired rows pruned"),
        // The batch is stored; the next POST retries the prune.
        Err(e) => warn!(%e, "ui usage: the prune failed"),
    }
    StatusCode::NO_CONTENT.into_response()
}

/// The query, as text: parsed by `parse_days`, so a refusal never repeats
/// what was sent.
#[derive(Debug, Deserialize)]
pub struct SummaryQuery {
    pub days: Option<String>,
}

/// `GET /api/v1/ui-usage/summary?days=N`.
pub async fn get_ui_usage_summary(
    State(state): State<AppState>,
    Query(query): Query<SummaryQuery>,
) -> Response {
    let days = match parse_days(query.days.as_deref()) {
        Ok(days) => days,
        Err(refusal) => return (StatusCode::BAD_REQUEST, refusal).into_response(),
    };
    let now_ms = chrono::Utc::now().timestamp_millis();
    let from_ms = window_start(now_ms, days);
    match db::ui_usage_summary_rows(&state.pool, from_ms, now_ms).await {
        Ok(rows) => Json(UsageSummary::from_rows(now_ms, days, rows)).into_response(),
        Err(e) => {
            warn!(%e, "ui usage: the summary could not be read");
            let why = format!("the ui usage log could not be read: {e}");
            (StatusCode::INTERNAL_SERVER_ERROR, why).into_response()
        }
    }
}

#[cfg(test)]
#[path = "ui_usage_handlers_tests.rs"]
mod tests;
