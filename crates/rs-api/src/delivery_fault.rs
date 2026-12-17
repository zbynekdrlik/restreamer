//! Host relay of the #469 ingest fault injection.
//!
//! On 17.12.2026 a YouTube primary ingest died mid-chunk and its reconnect
//! shifted it 1.4 s against the backup ingest (#467). No CI gate ever killed
//! an ingest, so the CI E2E gate now severs one through these routes:
//!
//! - `POST /api/v1/delivery/fault/sever-ingest` `{event_id, alias, ingest}`
//! - `POST /api/v1/av-gate/session/{id}/fault` `{alias, ingest}` (the av-gate
//!   session's event; av-gate auth, `ready` sessions only)
//!
//! Both are LAN-only, accept only the host's CI event (`av_gate.event_name`,
//! the event whose endpoints the host armed with `fault_injection`), and
//! forward to the event's delivery VPS (`POST /api/fault/sever_ingest`). The
//! VPS refuses an unarmed endpoint on its own as well. Every forwarded
//! request is audited on the host as `fault_injection_requested`; the VPS
//! audits the sever itself as `fault_injected` (mirrored here).

use std::net::SocketAddr;

use axum::Extension;
use axum::Json;
use axum::body::Bytes;
use axum::extract::{ConnectInfo, Path as UrlPath, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use rs_core::audit::{Action, AuditRow, Severity, Source};
use rs_core::db::av_gate as store;
use serde::Deserialize;

use crate::access::{Origin, classify};
use crate::av_gate::SessionState;
use crate::delivery_fast_delay::{VPS_API_PORT, forward_to_event_vps};
use crate::delivery_helpers::fault_injection_enabled;
use crate::state::AppState;

/// The VPS route that severs one ingest.
pub const VPS_SEVER_PATH: &str = "/api/fault/sever_ingest";

#[derive(Debug, Deserialize)]
pub struct SeverIngestRequest {
    pub event_id: i64,
    pub alias: String,
    pub ingest: String,
}

/// One relayed sever: the event, the endpoint, the ingest, who asked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeverTarget {
    pub event_id: i64,
    pub alias: String,
    pub ingest: String,
    pub requester: String,
}

/// The ingest names the VPS accepts.
pub(crate) fn valid_ingest(ingest: &str) -> bool {
    matches!(ingest, "primary" | "backup")
}

/// Validate, check the CI event, forward. `Err((status, message))` maps onto
/// the HTTP answer.
async fn forward_sever(
    state: &AppState,
    target: &SeverTarget,
    vps_port: u16,
) -> Result<serde_json::Value, (StatusCode, String)> {
    if !valid_ingest(&target.ingest) {
        return Err((
            StatusCode::BAD_REQUEST,
            format!(
                "ingest must be 'primary' or 'backup', not '{}'",
                target.ingest
            ),
        ));
    }
    let event = rs_core::db::get_streaming_event_by_id(&state.pool, target.event_id)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                format!("no event {}", target.event_id),
            )
        })?;
    if !fault_injection_enabled(&event.name, &state.config.av_gate.event_name) {
        return Err((
            StatusCode::CONFLICT,
            format!(
                "fault_injection_disabled: event '{}' is not the CI event",
                event.name
            ),
        ));
    }
    forward_to_event_vps(
        &state.pool,
        target.event_id,
        VPS_SEVER_PATH,
        &serde_json::json!({ "alias": target.alias, "ingest": target.ingest }),
        vps_port,
    )
    .await
}

/// The host audit row of one relayed sever request (`status` = the HTTP
/// status the caller got).
pub(crate) fn requested_row(target: &SeverTarget, status: StatusCode) -> AuditRow {
    AuditRow {
        severity: Severity::Warn,
        source: Source::Operator,
        event_id: Some(target.event_id),
        instance_id: None,
        endpoint: Some(target.alias.clone()),
        action: Action::FaultInjectionRequested,
        detail: serde_json::json!({
            "event_id": target.event_id,
            "alias": target.alias,
            "ingest": target.ingest,
            "requester": target.requester,
            "status": status.as_u16(),
        }),
        ts_override: None,
    }
}

/// Relay one sever to the event's VPS on `vps_port`, then audit and log it.
pub async fn relay_sever(
    state: &AppState,
    target: &SeverTarget,
    vps_port: u16,
) -> Result<serde_json::Value, (StatusCode, String)> {
    let result = forward_sever(state, target, vps_port).await;
    let status = match &result {
        Ok(_) => StatusCode::OK,
        Err((status, _)) => *status,
    };
    rs_core::audit::record(&state.audit_tx, requested_row(target, status));
    match &result {
        Ok(body) => tracing::warn!(
            event_id = target.event_id,
            requester = %target.requester,
            vps = %body,
            "fault_injection_requested alias={} ingest={} (#469): severed",
            target.alias,
            target.ingest
        ),
        Err((status, msg)) => tracing::warn!(
            event_id = target.event_id,
            requester = %target.requester,
            %status,
            "fault_injection_requested alias={} ingest={} (#469): refused: {msg}",
            target.alias,
            target.ingest
        ),
    }
    result
}

/// The peer and headers decide whether a request is from the LAN.
pub(crate) fn is_lan(peer: Option<&SocketAddr>, headers: &HeaderMap) -> bool {
    classify(peer, headers) == Origin::Local
}

/// `POST /api/v1/delivery/fault/sever-ingest`: LAN-only.
pub async fn delivery_sever_ingest(
    State(state): State<AppState>,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
    Json(req): Json<SeverIngestRequest>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let addr = peer.as_ref().map(|Extension(ConnectInfo(a))| *a);
    if !is_lan(addr.as_ref(), &headers) {
        tracing::warn!("fault injection: refused a request from outside the LAN (#469)");
        return Err((StatusCode::FORBIDDEN, "lan_only".to_string()));
    }
    let target = SeverTarget {
        event_id: req.event_id,
        alias: req.alias,
        ingest: req.ingest,
        requester: addr.map_or_else(
            || "delivery-api".to_string(),
            |a| format!("delivery-api:{a}"),
        ),
    };
    relay_sever(&state, &target, VPS_API_PORT).await.map(Json)
}

#[derive(Debug, Deserialize)]
struct SessionFaultRequest {
    alias: String,
    ingest: String,
}

fn av_gate_error(status: StatusCode, code: &str, detail: impl Into<String>) -> Response {
    (
        status,
        Json(serde_json::json!({ "error": code, "detail": detail.into() })),
    )
        .into_response()
}

/// `POST /api/v1/av-gate/session/{id}/fault` `{alias, ingest}`: the av-gate
/// auth (LAN + token), then [`session_fault`].
pub async fn av_gate_session_fault(
    State(state): State<AppState>,
    peer: crate::av_gate_handlers::Peer,
    headers: HeaderMap,
    UrlPath(id): UrlPath<String>,
    body: Bytes,
) -> Response {
    if let Err(denied) = crate::av_gate_handlers::authorize(&state, &peer, &headers).await {
        return denied.into_response();
    }
    let req: SessionFaultRequest = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(e) => return av_gate_error(StatusCode::BAD_REQUEST, "bad_request", e.to_string()),
    };
    session_fault(&state, &id, &req.alias, &req.ingest, VPS_API_PORT).await
}

/// Sever `ingest` of endpoint `alias` of av-gate session `id`'s event: 200
/// the VPS answer; 404 `not_found`; 409 `not_ready` (the session is not on
/// air, so it has no delivery to cut); a relay refusal as `fault_refused`
/// with its status.
pub(crate) async fn session_fault(
    state: &AppState,
    id: &str,
    alias: &str,
    ingest: &str,
    vps_port: u16,
) -> Response {
    let row = match store::get(&state.pool, id).await {
        Ok(Some(row)) => row,
        Ok(None) => return av_gate_error(StatusCode::NOT_FOUND, "not_found", id),
        Err(e) => {
            return av_gate_error(StatusCode::INTERNAL_SERVER_ERROR, "internal", e.to_string());
        }
    };
    let event_id = match row.event_id {
        Some(event_id) if row.state == SessionState::Ready.as_str() => event_id,
        _ => {
            return av_gate_error(
                StatusCode::CONFLICT,
                "not_ready",
                format!("session {id} is '{}'", row.state),
            );
        }
    };
    let target = SeverTarget {
        event_id,
        alias: alias.to_string(),
        ingest: ingest.to_string(),
        requester: format!("av-gate:{}", row.requester),
    };
    match relay_sever(state, &target, vps_port).await {
        Ok(body) => Json(body).into_response(),
        Err((status, msg)) => av_gate_error(status, "fault_refused", msg),
    }
}

#[cfg(test)]
#[path = "delivery_fault_tests.rs"]
mod tests;
