//! `POST /api/fault/sever_ingest` (#469): the CI E2E gate severs the push
//! session of one endpoint mid-stream, behind the bearer gate, and only on an
//! endpoint the host armed (`fault_injection`, the CI event). See
//! `ingest_fault.rs`. Kept out of `api.rs`, which is near the 1000-line cap.

use std::sync::Arc;

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use serde::Deserialize;

use crate::AppState;
use crate::chunk_push_log::INGEST;
use crate::ingest_fault::{SeverOutcome, fault_injected_line, fault_injected_row, sever};

/// Unknown fields are refused: a caller that still names an ingest must not
/// cut the only connection by accident (#470).
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeverIngestRequest {
    pub alias: String,
}

type Answer = (StatusCode, Json<serde_json::Value>);

fn refusal(status: StatusCode, error: &str) -> Answer {
    (status, Json(serde_json::json!({ "error": error })))
}

/// The answer to a refused sever, or `None` when the session was cut.
fn refused(outcome: SeverOutcome, alias: &str) -> Option<Answer> {
    match outcome {
        SeverOutcome::Severed => None,
        SeverOutcome::Disabled => {
            tracing::info!(alias, "fault: sever refused, endpoint not armed (#469)");
            Some(refusal(StatusCode::CONFLICT, "fault_injection_disabled"))
        }
        SeverOutcome::NoLiveSession => {
            tracing::info!(alias, "fault: sever refused, no live session (#469)");
            Some(refusal(StatusCode::CONFLICT, "no_live_session"))
        }
        SeverOutcome::Failed(e) => {
            tracing::warn!(alias, error = %e, "fault: sever failed (#469)");
            Some((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": "sever_failed", "detail": e })),
            ))
        }
    }
}

/// 200 `{alias, ingest, last_pushed_chunk_id, unix_ms}` after the sever;
/// 404 `not_found` for an unknown alias; 409 `fault_injection_disabled` for an
/// endpoint the host did not arm; 409 `no_live_session` when it has no live
/// session; 500 `sever_failed` when the shutdown call failed.
pub async fn sever_ingest(
    State(state): State<Arc<AppState>>,
    Json(req): Json<SeverIngestRequest>,
) -> Answer {
    let stats = match state.endpoints.read().await.get(&req.alias) {
        Some(handle) => handle.stats().await,
        None => return refusal(StatusCode::NOT_FOUND, "not_found"),
    };
    if let Some(answer) = refused(sever(stats.fault_hook.as_ref()), &req.alias) {
        return answer;
    }
    let last = stats.current_chunk_id;
    let unix_ms = crate::endpoint_stats::unix_ms_now();
    state
        .audit_ring
        .push_parts(fault_injected_row(&req.alias, last, unix_ms));
    tracing::warn!("{}", fault_injected_line(&req.alias, last, unix_ms));
    (
        StatusCode::OK,
        Json(serde_json::json!({
            "alias": req.alias,
            "ingest": INGEST,
            "last_pushed_chunk_id": last,
            "unix_ms": unix_ms,
        })),
    )
}

#[cfg(test)]
#[path = "api_fault_tests.rs"]
mod tests;
