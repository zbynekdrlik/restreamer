//! `POST /api/fault/sever_ingest` (#469): the CI E2E gate severs one ingest
//! (primary or YouTube backup) of one endpoint mid-stream, behind the bearer
//! gate, and only on an endpoint the host armed (`fault_injection`, the CI
//! event). See `ingest_fault.rs`. Kept out of `api.rs`, which is near the
//! 1000-line cap.

use std::sync::Arc;

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use serde::Deserialize;

use crate::AppState;
use crate::chunk_push_log::Ingest;
use crate::endpoint_stats::EndpointStats;
use crate::ingest_fault::{SeverOutcome, fault_injected_line, fault_injected_row, sever};

#[derive(Debug, Deserialize)]
pub struct SeverIngestRequest {
    pub alias: String,
    pub ingest: Ingest,
}

/// The chunk id `ingest` of the endpoint pushed last: the consumer's chunk for
/// the primary, the mirror's for the backup (`None` before one).
pub(crate) fn last_pushed_chunk_id(stats: &EndpointStats, ingest: Ingest) -> Option<i64> {
    match ingest {
        Ingest::Primary => Some(stats.current_chunk_id),
        Ingest::Backup => stats
            .backup_ingest
            .as_ref()
            .and_then(|b| b.snapshot().last_chunk_id),
    }
}

fn refusal(status: StatusCode, error: &str) -> (StatusCode, Json<serde_json::Value>) {
    (status, Json(serde_json::json!({ "error": error })))
}

/// 200 `{alias, ingest, last_pushed_chunk_id, unix_ms}` after the sever;
/// 404 `not_found` for an unknown alias; 409 `fault_injection_disabled` for an
/// endpoint the host did not arm; 409 `no_live_session` when that ingest has
/// no live session; 500 `sever_failed` when the shutdown call failed.
pub async fn sever_ingest(
    State(state): State<Arc<AppState>>,
    Json(req): Json<SeverIngestRequest>,
) -> (StatusCode, Json<serde_json::Value>) {
    let stats = {
        let endpoints = state.endpoints.read().await;
        match endpoints.get(&req.alias) {
            Some(handle) => handle.stats().await,
            None => return refusal(StatusCode::NOT_FOUND, "not_found"),
        }
    };
    let ingest = req.ingest.label();
    match sever(stats.ingest_faults.as_deref(), req.ingest) {
        SeverOutcome::Severed => {}
        SeverOutcome::Disabled => {
            tracing::info!(alias = %req.alias, ingest, "fault: sever refused, endpoint not armed (#469)");
            return refusal(StatusCode::CONFLICT, "fault_injection_disabled");
        }
        SeverOutcome::NoLiveSession => {
            tracing::info!(alias = %req.alias, ingest, "fault: sever refused, no live session (#469)");
            return refusal(StatusCode::CONFLICT, "no_live_session");
        }
        SeverOutcome::Failed(e) => {
            tracing::warn!(alias = %req.alias, ingest, error = %e, "fault: sever failed (#469)");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": "sever_failed", "detail": e })),
            );
        }
    }
    let last = last_pushed_chunk_id(&stats, req.ingest);
    let unix_ms = crate::endpoint_stats::unix_ms_now();
    state
        .audit_ring
        .push_parts(fault_injected_row(&req.alias, req.ingest, last, unix_ms));
    tracing::warn!(
        "{}",
        fault_injected_line(&req.alias, req.ingest, last, unix_ms)
    );
    (
        StatusCode::OK,
        Json(serde_json::json!({
            "alias": req.alias,
            "ingest": ingest,
            "last_pushed_chunk_id": last,
            "unix_ms": unix_ms,
        })),
    )
}

#[cfg(test)]
#[path = "api_fault_tests.rs"]
mod tests;
