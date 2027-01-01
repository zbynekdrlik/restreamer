use axum::Json;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use serde::{Deserialize, Serialize};
use tracing::error;

use rs_core::config::Config;
use rs_core::config_redact;
use rs_core::db;
use rs_core::log_buffer::LogEntry;
use rs_core::models::{ChunkStats, ComponentStatus, ServiceStatus, StreamingEvent, WsEvent};

use crate::state::AppState;

// Event-lifecycle handlers (create/list/get/delete + activate/deactivate/
// start-delivering) live in handlers_events.rs; endpoint CRUD + event<->endpoint
// links live in handlers_endpoints.rs. Both are child modules re-exported here so
// `handlers::<name>` call sites and router registration are unchanged (#341).
#[path = "handlers_events.rs"]
mod events;
pub use events::*;

#[path = "handlers_endpoints.rs"]
mod endpoints;
pub use endpoints::*;

pub async fn health() -> StatusCode {
    StatusCode::OK
}

pub async fn get_status(State(state): State<AppState>) -> Result<Json<ServiceStatus>, StatusCode> {
    service_status(&state).await.map(Json)
}

/// The `/api/v1/status` body. Also the input of the rig-service contract's
/// `GET /api/status` health (#463, `rig_contract`).
pub(crate) async fn service_status(state: &AppState) -> Result<ServiceStatus, StatusCode> {
    let event = db::get_streaming_event(&state.pool).await.map_err(|e| {
        error!("Failed to get streaming event: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    let rtmp_connected = state.inpoint_state.is_connected();
    // Compute how long the RTMP publisher has been "stable". Used by the
    // dashboard to gate the Start-Delivering button until the ingest has
    // been up for `RTMP_STABLE_REQUIRED_SECS` (15s). Zero when no
    // publisher is connected.
    let rtmp_stable_secs = state.rtmp_stable_since.stable_secs();
    let inpoint = ComponentStatus {
        state: if rtmp_connected {
            "connected".into()
        } else {
            "disconnected".into()
        },
        details: serde_json::json!({
            "rtmp_connected": rtmp_connected,
            "rtmp_stable_secs": rtmp_stable_secs,
            // #354: live ingest A/V skew + latched banner flag (read through
            // the shared InpointState the chunker writes). The dashboard shows
            // the red "restart OBS" banner + gates the Start-Delivering button;
            // the server enforces the gate too.
            "ingest_skew_ms": state.inpoint_state.ingest_skew_ms(),
            "ingest_skew_active": state.inpoint_state.ingest_skew_active(),
            // #106: human-readable RTMP listener bind error (e.g. port 1234 held
            // by another process). null when the listener is healthy. Drives the
            // dashboard's red bind-failure banner.
            "rtmp_bind_error": state.inpoint_state.bind_error(),
            // #368: every frame gap reaching the ingest, counted since start
            // (arrival gaps >= 300 ms, frames the publisher dropped).
            "ingest_gaps": state.inpoint_state.ingest_gaps().snapshot(),
        }),
    };

    // #228: derive endpoint + delivery summary from the cached delivery status
    // (refreshed every 2s by the broadcast loop). After an app restart
    // mid-event the loop repopulates the cache within one poll, so the summary
    // reflects true health instead of an empty (false-RED) Default.
    let (endpoint, delivery) = match state.cached_delivery.read() {
        Ok(c) => crate::status_summary::summarize_delivery(&c),
        Err(_) => (ComponentStatus::default(), ComponentStatus::default()),
    };

    // #231: expose the local chunk-store disk-pressure level so the dashboard
    // can show a dedicated banner (warn at 80%, critical at 90%). The disk
    // monitor publishes the level into this shared atomic every 10s.
    let disk_pressure = rs_endpoint::disk_pressure::DiskPressure::from_u8(
        state
            .disk_pressure_level
            .load(std::sync::atomic::Ordering::Relaxed),
    )
    .as_str()
    .to_string();

    // #278 + #84: read the LIVE config (config_live) once so a runtime config
    // patch is reflected in both the S3-region flag and the long-stream
    // threshold. #352 vps_orphan_count is written by the runtime orphan reaper
    // and inlined in the struct below to keep this file under the 1000-line cap.
    let (s3_region_standard, long_stream_warn_secs) = state
        .config_live
        .read()
        .map(|c| (c.s3_region_is_standard(), c.delivery.long_stream_warn_secs))
        .unwrap_or((true, 0));

    // #84: warn when the current delivery has been running longer than the
    // operator threshold. Computed live (auto-clears when delivery stops)
    // through the shared rs-core helper so the Tauri IPC path matches exactly.
    let long_stream_warning = rs_core::long_stream::is_long_running_now(
        &state.pool,
        event.as_ref(),
        long_stream_warn_secs,
    )
    .await;

    Ok(ServiceStatus {
        inpoint,
        endpoint,
        delivery,
        streaming_event: event,
        disk_pressure,
        s3_region_standard,
        vps_orphan_count: state
            .vps_orphan_count
            .load(std::sync::atomic::Ordering::Relaxed),
        long_stream_warning,
        tls: state.tls.snapshot(),
    })
}

pub async fn get_streaming_event(
    State(state): State<AppState>,
) -> Result<Json<Option<StreamingEvent>>, StatusCode> {
    let event = db::get_streaming_event(&state.pool).await.map_err(|e| {
        error!("Failed to get streaming event: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    Ok(Json(event))
}

pub async fn delete_streaming_event(
    State(state): State<AppState>,
) -> Result<StatusCode, StatusCode> {
    let event = db::get_streaming_event(&state.pool).await.map_err(|e| {
        error!("Failed to get streaming event: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    if let Some(event) = event {
        db::delete_streaming_event(&state.pool, event.id)
            .await
            .map_err(|e| {
                error!("Failed to delete streaming event {}: {e}", event.id);
                StatusCode::INTERNAL_SERVER_ERROR
            })?;
    }

    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
pub struct PaginationParams {
    #[serde(default)]
    pub offset: Option<i64>,
    #[serde(default)]
    pub limit: Option<i64>,
}

const MAX_PAGINATION_LIMIT: i64 = 500;

pub async fn get_chunks(
    State(state): State<AppState>,
    axum::extract::Query(params): axum::extract::Query<PaginationParams>,
) -> Result<Json<Vec<rs_core::models::ChunkRecord>>, StatusCode> {
    let offset = params.offset.unwrap_or(0).max(0);
    let limit = params.limit.unwrap_or(50).min(MAX_PAGINATION_LIMIT);
    let chunks = db::get_chunks_paginated(&state.pool, offset, limit)
        .await
        .map_err(|e| {
            error!("Failed to get chunks: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    Ok(Json(chunks))
}

pub async fn get_chunk_stats(
    State(state): State<AppState>,
) -> Result<Json<ChunkStats>, StatusCode> {
    let chunk_duration_ms = state.config.inpoint.chunk_duration_ms;
    let stats = db::get_chunk_stats(&state.pool, chunk_duration_ms)
        .await
        .map_err(|e| {
            error!("Failed to get chunk stats: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    Ok(Json(stats))
}

pub async fn delete_chunks(State(state): State<AppState>) -> Result<Json<u64>, StatusCode> {
    let deleted = db::delete_all_chunks(&state.pool).await.map_err(|e| {
        error!("Failed to delete chunks: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    Ok(Json(deleted))
}

pub async fn action_restart_inpoint(
    State(state): State<AppState>,
) -> Result<StatusCode, StatusCode> {
    match &state.inpoint_restart_tx {
        Some(tx) => {
            tx.send(()).await.map_err(|_| {
                error!("Inpoint restart channel closed");
                StatusCode::INTERNAL_SERVER_ERROR
            })?;
            tracing::info!("Inpoint restart requested via API");
            Ok(StatusCode::OK)
        }
        None => Ok(StatusCode::SERVICE_UNAVAILABLE),
    }
}

pub async fn action_restart_endpoint(
    State(state): State<AppState>,
) -> Result<StatusCode, StatusCode> {
    match &state.endpoint_restart_tx {
        Some(tx) => {
            tx.send(()).await.map_err(|_| {
                error!("Endpoint restart channel closed");
                StatusCode::INTERNAL_SERVER_ERROR
            })?;
            tracing::info!("Endpoint restart requested via API");
            Ok(StatusCode::OK)
        }
        None => Ok(StatusCode::SERVICE_UNAVAILABLE),
    }
}

/// #463: a flag that makes an event live (receiving or delivering) is
/// refused while the service is switched off, and an off is refused while
/// the returned guard is held: hold it until the flag is written.
pub(crate) fn live_flag_guard(
    state: &AppState,
    what: &str,
) -> Result<rs_core::rig::StartGuard, StatusCode> {
    state.rig.begin_delivery_start().map_err(|_| {
        tracing::warn!("{what} refused: the service is switched off");
        StatusCode::CONFLICT
    })
}

pub async fn action_toggle_receiving(
    State(state): State<AppState>,
) -> Result<StatusCode, StatusCode> {
    let event = db::get_streaming_event(&state.pool).await.map_err(|e| {
        error!("Failed to get streaming event: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    let event = event.ok_or(StatusCode::NOT_FOUND)?;

    let new_receiving = !event.receiving_activated;
    let _live = if new_receiving {
        Some(live_flag_guard(&state, "toggle receiving on")?)
    } else {
        None
    };
    db::set_receiving_activated(&state.pool, event.id, new_receiving)
        .await
        .map_err(|e| {
            error!("Failed to update receiving flag: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    if let Err(e) = state.ws_tx.send(WsEvent::StreamingEvent {
        action: "toggled_receiving".to_string(),
        name: Some(event.name),
        receiving: new_receiving,
        delivering: event.delivering_activated,
    }) {
        tracing::debug!("No WS subscribers for StreamingEvent: {e}");
    }

    Ok(StatusCode::OK)
}

pub async fn action_toggle_delivering(
    State(state): State<AppState>,
) -> Result<StatusCode, StatusCode> {
    let event = db::get_streaming_event(&state.pool).await.map_err(|e| {
        error!("Failed to get streaming event: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    let event = event.ok_or(StatusCode::NOT_FOUND)?;

    let new_delivering = !event.delivering_activated;
    let _live = if new_delivering {
        Some(live_flag_guard(&state, "toggle delivering on")?)
    } else {
        None
    };
    db::set_delivering_activated(&state.pool, event.id, new_delivering)
        .await
        .map_err(|e| {
            error!("Failed to update delivering flag: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    if let Err(e) = state.ws_tx.send(WsEvent::StreamingEvent {
        action: "toggled_delivering".to_string(),
        name: Some(event.name),
        receiving: event.receiving_activated,
        delivering: new_delivering,
    }) {
        tracing::debug!("No WS subscribers for StreamingEvent: {e}");
    }

    Ok(StatusCode::OK)
}

/// `GET /api/v1/config` — the config as the dashboard sees it, with every
/// credential masked.
///
/// Redaction is deny-by-default ([`rs_core::config_redact`], #336): a field is
/// masked because its NAME looks like a credential, not because someone
/// remembered to add it to a list. The previous hardcoded list silently leaked
/// two credentials that were added to `Config` after it was written.
pub async fn get_config(
    State(state): State<AppState>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let config_arc = state
        .config_live
        .read()
        .map(|c| c.clone())
        .unwrap_or_else(|_| state.config.clone());
    // Serializing `Config` cannot fail in practice (no non-string map keys, no
    // floats) — mapped to a 500 rather than unwrapped, because a panic in a
    // handler is never the better failure mode.
    let mut value = serde_json::to_value(&*config_arc).map_err(|e| {
        error!("Failed to serialize config: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    config_redact::redact_secrets(&mut value);
    Ok(Json(value))
}

pub async fn patch_config(
    State(state): State<AppState>,
    Json(updates): Json<serde_json::Value>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let not_saved = || (StatusCode::INTERNAL_SERVER_ERROR, String::new());
    let current_config = state
        .config_live
        .read()
        .map(|c| c.clone())
        .unwrap_or_else(|_| state.config.clone());

    let current = serde_json::to_value(&*current_config).map_err(|e| {
        error!("Failed to serialize current config: {e}");
        not_saved()
    })?;

    // Capture the list of top-level sections patched for the audit row.
    // We only record top-level keys (e.g. "obs", "s3") rather than deep
    // paths because the per-leaf diff is surfaced via WsEvent elsewhere.
    let patched_fields: Vec<String> = match &updates {
        serde_json::Value::Object(map) => map.keys().cloned().collect(),
        _ => Vec::new(),
    };

    let mut merged = merge_json(current.clone(), updates);

    // Two things at once (#336, #273): restore credentials the client echoed
    // back as the mask, so a dashboard round-trip cannot overwrite a real
    // credential with "***"; and refuse any change to `api.access`, because a
    // door that can be unlocked through the door it guards is not a lock.
    config_redact::sanitize_patch(&mut merged, &current);

    let new_config: Config = serde_json::from_value(merged).map_err(|e| {
        tracing::warn!("Invalid config update: {e}");
        (StatusCode::BAD_REQUEST, format!("invalid config: {e}"))
    })?;

    new_config.validate().map_err(|e| {
        tracing::warn!("Config validation failed: {e}");
        (StatusCode::BAD_REQUEST, e.to_string())
    })?;

    if let Some(path) = &state.config_path {
        new_config.save(path).map_err(|e| {
            error!("Failed to save config: {e}");
            not_saved()
        })?;
        tracing::info!("Config saved to {}", path.display());
    }

    match state.config_live.write() {
        Ok(mut live) => {
            *live = std::sync::Arc::new(new_config.clone());
        }
        Err(e) => {
            error!("Config lock poisoned, runtime config diverges from saved file: {e}");
            return Err(not_saved());
        }
    }

    // Another application, or another way to it: another client.
    if new_config.obs != current_config.obs || new_config.broadcast != current_config.broadcast {
        state.restart_broadcast_client(&new_config).await;
        tracing::info!(
            "Client of {} restarted due to config change",
            new_config.broadcast.app.name()
        );
    }

    let mut response = serde_json::to_value(&new_config).map_err(|e| {
        error!("Failed to serialize config: {e}");
        not_saved()
    })?;
    config_redact::redact_secrets(&mut response);

    // Audit: record config change. Only top-level section names are recorded,
    // never values, so the audit row carries no credential material.
    rs_core::audit::record(
        &state.audit_tx,
        rs_core::audit::AuditRow {
            severity: rs_core::audit::Severity::Info,
            source: rs_core::audit::Source::Operator,
            event_id: None,
            instance_id: None,
            endpoint: None,
            action: rs_core::audit::Action::ConfigChanged,
            detail: serde_json::json!({ "patched_fields": patched_fields }),
            ts_override: None,
        },
    );

    Ok(Json(response))
}

/// Maximum recursion depth for JSON merge to prevent stack overflow from malicious input.
const MAX_MERGE_DEPTH: usize = 10;

/// Recursively merge a JSON patch into a base object with depth limit.
fn merge_json(base: serde_json::Value, patch: serde_json::Value) -> serde_json::Value {
    merge_json_inner(base, patch, 0)
}

fn merge_json_inner(
    base: serde_json::Value,
    patch: serde_json::Value,
    depth: usize,
) -> serde_json::Value {
    if depth >= MAX_MERGE_DEPTH {
        return patch;
    }
    match (base, patch) {
        (serde_json::Value::Object(mut base_map), serde_json::Value::Object(patch_map)) => {
            for (key, value) in patch_map {
                let existing = base_map.remove(&key).unwrap_or(serde_json::Value::Null);
                base_map.insert(key, merge_json_inner(existing, value, depth + 1));
            }
            serde_json::Value::Object(base_map)
        }
        (_, patch) => patch,
    }
}

/// Maximum number of log entries returned per request.
const MAX_LOG_ENTRIES: usize = 200;

#[derive(Serialize, Deserialize)]
pub struct LogsResponse {
    pub entries: Vec<LogEntry>,
}

pub async fn get_logs_inpoint(
    State(state): State<AppState>,
    axum::extract::Query(params): axum::extract::Query<LogQueryParams>,
) -> Json<LogsResponse> {
    let limit = params.limit.unwrap_or(100).min(MAX_LOG_ENTRIES);
    let entries = state.log_buffer.recent("rs_inpoint", limit);
    Json(LogsResponse { entries })
}

pub async fn get_logs_endpoint(
    State(state): State<AppState>,
    axum::extract::Query(params): axum::extract::Query<LogQueryParams>,
) -> Json<LogsResponse> {
    let limit = params.limit.unwrap_or(100).min(MAX_LOG_ENTRIES);
    let entries = state.log_buffer.recent("rs_endpoint", limit);
    Json(LogsResponse { entries })
}

#[derive(Deserialize)]
pub struct LogQueryParams {
    #[serde(default)]
    pub limit: Option<usize>,
}

// Delivery handlers are in delivery_handlers.rs

// --- The application that sends the program: OBS or streamer (#488) ---
// The addresses keep the name `obs` from the time before streamer.

pub async fn obs_status(
    State(state): State<AppState>,
) -> Result<Json<crate::obs::ObsState>, StatusCode> {
    let client = state.broadcast_client.read().await.clone();
    match client {
        Some(client) => Ok(Json(client.get_status().await)),
        None => Err(StatusCode::SERVICE_UNAVAILABLE),
    }
}

pub async fn obs_start_stream(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<StatusCode, (StatusCode, String)> {
    broadcast(&state, &headers, true).await
}

pub async fn obs_stop_stream(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<StatusCode, (StatusCode, String)> {
    broadcast(&state, &headers, false).await
}

async fn broadcast(
    state: &AppState,
    headers: &HeaderMap,
    on: bool,
) -> Result<StatusCode, (StatusCode, String)> {
    let client = state.broadcast_client.read().await.clone();
    let Some(client) = client else {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            "OBS integration not enabled".to_string(),
        ));
    };
    let by = crate::broadcast_app::caller(headers);
    client.broadcast(on, by).await.map(|()| StatusCode::OK)
}

// --- Test hooks for CI E2E ---

pub async fn test_s3_block(State(state): State<AppState>) -> StatusCode {
    state.upload_fault.block(true);
    tracing::warn!("S3 uploads BLOCKED (test hook)");
    StatusCode::OK
}

pub async fn test_s3_unblock(State(state): State<AppState>) -> StatusCode {
    state.upload_fault.block(false);
    tracing::warn!("S3 uploads UNBLOCKED (test hook)");
    StatusCode::OK
}

/// The storage does not take the next chunk for a minute (#459).
pub async fn test_s3_hold_next(State(state): State<AppState>) -> StatusCode {
    state.upload_fault.hold_next();
    tracing::warn!("the next chunk's S3 upload will be HELD (test hook)");
    StatusCode::OK
}

// Stream control handlers (start_stream, stop_stream, update_event) are in stream_handlers.rs

#[cfg(test)]
#[path = "handlers_tests.rs"]
mod tests;
