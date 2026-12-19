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
use crate::ingest_fault::{
    FaultOutcome, STALL_MS, fault_injected_line, fault_injected_row, fault_stalled_line,
    fault_stalled_row, sever, stall,
};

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
type Answer = (StatusCode, Json<serde_json::Value>);

/// The stats of `alias`, or the 404 answer.
async fn endpoint_stats(state: &AppState, alias: &str) -> Result<EndpointStats, Answer> {
    let endpoints = state.endpoints.read().await;
    match endpoints.get(alias) {
        Some(handle) => Ok(handle.stats().await),
        None => Err(refusal(StatusCode::NOT_FOUND, "not_found")),
    }
}

/// The answer to a refused fault, or `None` when it was injected.
fn refused(outcome: FaultOutcome, alias: &str, ingest: &str, fault: &str) -> Option<Answer> {
    match outcome {
        FaultOutcome::Injected => None,
        FaultOutcome::Disabled => {
            tracing::info!(
                alias,
                ingest,
                fault,
                "fault: refused, endpoint not armed (#469)"
            );
            Some(refusal(StatusCode::CONFLICT, "fault_injection_disabled"))
        }
        FaultOutcome::NoLiveSession => {
            tracing::info!(
                alias,
                ingest,
                fault,
                "fault: refused, no live session (#469)"
            );
            Some(refusal(StatusCode::CONFLICT, "no_live_session"))
        }
        FaultOutcome::Failed(e) => {
            tracing::warn!(alias, ingest, fault, error = %e, "fault: failed (#469)");
            Some((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": format!("{fault}_failed"), "detail": e })),
            ))
        }
    }
}

pub async fn sever_ingest(
    State(state): State<Arc<AppState>>,
    Json(req): Json<SeverIngestRequest>,
) -> Answer {
    let stats = match endpoint_stats(&state, &req.alias).await {
        Ok(stats) => stats,
        Err(answer) => return answer,
    };
    let ingest = req.ingest.label();
    let outcome = sever(stats.ingest_faults.as_deref(), req.ingest);
    if let Some(answer) = refused(outcome, &req.alias, ingest, "sever") {
        return answer;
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

#[derive(Debug, Deserialize)]
pub struct StallIngestRequest {
    pub alias: String,
    pub ingest: Ingest,
    pub stall_ms: u64,
}

/// `POST /api/fault/stall_ingest` (#469): hold one ingest's sends for
/// `stall_ms` without cutting it. The CI gate stalls the YouTube backup past
/// its queue bound while the primary runs on (the #467 backup-only gap).
pub async fn stall_ingest(
    State(state): State<Arc<AppState>>,
    Json(req): Json<StallIngestRequest>,
) -> Answer {
    if !STALL_MS.contains(&req.stall_ms) {
        return refusal(StatusCode::BAD_REQUEST, "bad_stall_ms");
    }
    let stats = match endpoint_stats(&state, &req.alias).await {
        Ok(stats) => stats,
        Err(answer) => return answer,
    };
    let ingest = req.ingest.label();
    let outcome = stall(
        stats.ingest_faults.as_deref(),
        req.ingest,
        std::time::Duration::from_millis(req.stall_ms),
    );
    if let Some(answer) = refused(outcome, &req.alias, ingest, "stall") {
        return answer;
    }
    let last = last_pushed_chunk_id(&stats, req.ingest);
    let unix_ms = crate::endpoint_stats::unix_ms_now();
    state.audit_ring.push_parts(fault_stalled_row(
        &req.alias,
        req.ingest,
        req.stall_ms,
        last,
        unix_ms,
    ));
    tracing::warn!(
        "{}",
        fault_stalled_line(&req.alias, req.ingest, req.stall_ms, last, unix_ms)
    );
    (
        StatusCode::OK,
        Json(serde_json::json!({
            "alias": req.alias,
            "ingest": ingest,
            "stall_ms": req.stall_ms,
            "last_pushed_chunk_id": last,
            "unix_ms": unix_ms,
        })),
    )
}

#[cfg(test)]
#[path = "api_fault_tests.rs"]
mod tests;
