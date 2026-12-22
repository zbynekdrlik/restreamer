//! `POST /api/endpoints/outage_clip` (#455): the host chooses, live, whether
//! an endpoint shows the rescue clip during an outage or sends nothing.
//!
//! Live, because the host learns only during the event whether YouTube ends
//! the broadcast by itself after a lost signal (auto-stop): the broadcast is
//! often bound to the stream after the delivery started. Such a broadcast
//! needs the clip, or it ends for good.

use std::sync::Arc;

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use serde::Deserialize;

use crate::AppState;

#[derive(Debug, Deserialize)]
pub struct OutageClipRequest {
    pub alias: String,
    pub clip: bool,
}

/// 200 for a known endpoint (it applies from the next outage on), else 404.
pub async fn set_outage_clip(
    State(state): State<Arc<AppState>>,
    Json(req): Json<OutageClipRequest>,
) -> StatusCode {
    let mut endpoints = state.endpoints.write().await;
    let Some(handle) = endpoints.get_mut(&req.alias) else {
        return StatusCode::NOT_FOUND;
    };
    let was = handle.set_outage_clip(req.clip);
    tracing::info!(alias = %req.alias, was, clip = req.clip, "outage clip set by the host (#455)");
    StatusCode::OK
}

#[cfg(test)]
#[path = "api_outage_clip_tests.rs"]
mod tests;
