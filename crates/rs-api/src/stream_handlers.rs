//! Stream control handlers: start/stop stream, update event.
//! Split from handlers.rs to keep files under 1000 lines.

use std::sync::Arc;

use axum::Json;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use serde::Deserialize;
use tracing::error;

use rs_core::db;
use rs_core::models::{DeliveryEndpointMetrics, WsEvent};
use rs_endpoint::s3::S3Client;

use crate::rescue_video_cleanup::cleanup_orphaned_rescue_video;
use crate::state::AppState;

/// Query params for `POST /events/{id}/start-stream` (#354: `force` is the
/// emergency override for the ingest-skew gate below).
#[derive(Debug, Deserialize, Default)]
pub struct StartStreamQuery {
    #[serde(default)]
    pub force: bool,
}

/// The status of a refused start, and why, for the operator. An empty text:
/// the page shows the status.
type Refusal = (StatusCode, String);

fn bare(status: StatusCode) -> Refusal {
    (status, String::new())
}

pub async fn start_stream(
    State(state): State<AppState>,
    axum::extract::Path(id): axum::extract::Path<i64>,
    Query(query): Query<StartStreamQuery>,
) -> Result<StatusCode, Refusal> {
    // #463: switched off = nothing starts (no event flags, no VPS). Held for
    // the whole handler, so an off cannot land between the flags and the VPS.
    let _start_guard = state.rig.begin_delivery_start().map_err(|_| {
        tracing::warn!("start stream for event {id} refused: the service is off");
        let why = "Restreamer je práve vypnutý.".to_string();
        (StatusCode::CONFLICT, why)
    })?;
    // Verify event exists
    let event = db::get_streaming_event_by_id(&state.pool, id)
        .await
        .map_err(|e| {
            error!("Failed to get event {id}: {e}");
            bare(StatusCode::INTERNAL_SERVER_ERROR)
        })?
        .ok_or_else(|| bare(StatusCode::NOT_FOUND))?;

    // Enforce single-event: check if any other event is active
    let all_events = db::list_streaming_events(&state.pool).await.map_err(|e| {
        error!("Failed to list events: {e}");
        bare(StatusCode::INTERNAL_SERVER_ERROR)
    })?;
    for evt in &all_events {
        if evt.id != id && (evt.receiving_activated || evt.delivering_activated) {
            let why = format!("Ešte beží vysielanie „{}“. Najprv ho zastav.", evt.name);
            return Err((StatusCode::CONFLICT, why));
        }
    }

    // #370: the delivery is already live (or still spawning): a second start
    // changes nothing. It used to clear this event's chunk rows below and
    // spawn a second poll_and_init whose failure marked the LIVE instance
    // "failed", so the next start deleted it as a stale row.
    let live = db::get_delivery_instance_by_event(&state.pool, id)
        .await
        .map_err(|e| {
            error!("Failed to read the delivery instance of event {id}: {e}");
            bare(StatusCode::INTERNAL_SERVER_ERROR)
        })?
        .filter(|inst| crate::delivery_helpers::is_delivery_or_spawning(&inst.status));
    if let Some(inst) = live {
        tracing::info!(
            event_id = id,
            instance_id = inst.id,
            status = %inst.status,
            "Stream already running for this event; second start is a no-op"
        );
        // Idempotent: keeps the dashboard flags consistent with the live VPS.
        db::update_streaming_event_flags(&state.pool, id, true, true)
            .await
            .map_err(|e| {
                error!("Failed to set the stream flags of event {id}: {e}");
                bare(StatusCode::INTERNAL_SERVER_ERROR)
            })?;
        return Ok(StatusCode::OK);
    }

    // Set both flags
    db::update_streaming_event_flags(&state.pool, id, true, true)
        .await
        .map_err(|e| {
            error!("Failed to start stream for event {id}: {e}");
            bare(StatusCode::INTERNAL_SERVER_ERROR)
        })?;

    // Clear stale chunks from prior sessions so buffer starts at 0%
    let deleted = db::delete_chunks_for_event(&state.pool, id)
        .await
        .unwrap_or(0);
    if deleted > 0 {
        tracing::info!("Cleared {deleted} stale chunks for event {id}");
    }

    // Broadcast WS event
    if let Err(e) = state.ws_tx.send(WsEvent::StreamingEvent {
        action: "start_stream".to_string(),
        name: Some(event.name.clone()),
        receiving: true,
        delivering: true,
    }) {
        tracing::debug!("No WS subscribers: {e}");
    }

    // Broadcast activity feed event
    if let Err(e) = state.ws_tx.send(WsEvent::ActivityFeed {
        timestamp: chrono::Utc::now().to_rfc3339(),
        severity: "info".to_string(),
        message: format!("Stream started: {}", event.name),
        source: "system".to_string(),
    }) {
        tracing::debug!("No WS subscribers for ActivityFeed: {e}");
    }

    // Audit: record EventStarted. Fires even if delivery fails downstream.
    rs_core::audit::record(
        &state.audit_tx,
        rs_core::audit::AuditRow {
            severity: rs_core::audit::Severity::Info,
            source: rs_core::audit::Source::Operator,
            event_id: Some(id),
            instance_id: None,
            endpoint: None,
            action: rs_core::audit::Action::EventStarted,
            detail: serde_json::json!({ "event_name": event.name }),
            ts_override: None,
        },
    );

    // Ingest A/V-skew gate (#354): refuse to spin up a paid VPS while the
    // SOURCE (OBS) is feeding video/audio desynced past the operator
    // threshold -- viewers would hear the sound beside the picture. This is
    // the REAL production "Start Delivering" path (the operator dashboard's
    // ControlBar button calls THIS endpoint, not `POST /delivery/start` --
    // that HTTP handler is unreachable from the current UI and only tested
    // directly; the ingest-skew AND the pre-existing rtmp-stable checks live
    // there too, but neither one actually gates this call site without this
    // block). `force=true` is the deliberate emergency override (audited).
    // The event itself stays marked receiving/delivering-activated even when
    // this blocks the VPS -- mirrors the existing `delivery_orchestrator ==
    // None` fallthrough below (Hetzner not configured), which has always
    // left the event activated with no VPS.
    if state.inpoint_state.ingest_skew_active() && !query.force {
        let skew_ms = state.inpoint_state.ingest_skew_ms();
        let app = state.broadcast_app();
        let why = format!(
            "Zvuk a obraz {} sú rozídené o ~{} s. Reštartuj stream {}.",
            app.from_it(),
            (skew_ms.abs() as f64 / 1000.0).round(),
            app.in_it()
        );
        error!(
            event_id = id,
            skew_ms, "Refusing to start delivery VPS -- ingest A/V skew is active (#354)"
        );
        if let Err(e) = state.ws_tx.send(WsEvent::ActivityFeed {
            timestamp: chrono::Utc::now().to_rfc3339(),
            severity: "error".to_string(),
            message: format!("Delivery VPS NOT started -- {why}"),
            source: "delivery".to_string(),
        }) {
            tracing::debug!("No WS subscribers for ActivityFeed: {e}");
        }
        return Err((StatusCode::BAD_REQUEST, why));
    }
    if state.inpoint_state.ingest_skew_active() && query.force {
        rs_core::audit::record(
            &state.audit_tx,
            rs_core::audit::AuditRow {
                severity: rs_core::audit::Severity::Warn,
                source: rs_core::audit::Source::Operator,
                event_id: Some(id),
                instance_id: None,
                endpoint: None,
                action: rs_core::audit::Action::IngestSkewDetected,
                detail: serde_json::json!({
                    "skew_ms": state.inpoint_state.ingest_skew_ms(),
                    "threshold_ms": state.config.inpoint.skew_threshold_ms,
                    "state": "override",
                }),
                ts_override: None,
            },
        );
    }

    // Start delivery VPS if orchestrator is available
    if let Some(orch) = state.delivery_orchestrator.as_ref() {
        match orch.start_delivery(id).await {
            Ok(result) => {
                let (instance_id, event_name) = (result.instance_id, event.name.clone());
                let (auth_token, poll_handles, orch) = (
                    result.auth_token.clone(),
                    orch.poll_handles(),
                    Arc::clone(orch),
                );
                let cached_delivery = state.cached_delivery.clone();
                let ws_tx_clone = state.ws_tx.clone();
                let handle = tokio::spawn(async move {
                    if let Err(e) = orch
                        .poll_and_init(instance_id, id, &event_name, &auth_token)
                        .await
                    {
                        tracing::error!(
                            "Background poll_and_init failed for instance {instance_id}: {e}"
                        );
                        if let Err(e) =
                            db::update_delivery_instance_status(orch.pool(), instance_id, "failed")
                                .await
                        {
                            tracing::error!("Failed to mark instance {instance_id} as failed: {e}");
                        }
                        orch.poll_handles().lock().await.remove(&instance_id);
                        return;
                    }

                    // Transition to health monitoring loop with auto-restart
                    tracing::info!(event_id = id, "Delivery health monitor started");
                    orch.monitor_delivery_health(id, instance_id, cached_delivery, ws_tx_clone)
                        .await;
                    orch.poll_handles().lock().await.remove(&instance_id);
                });
                poll_handles.lock().await.insert(instance_id, handle);

                if let Err(e) = state.ws_tx.send(WsEvent::ActivityFeed {
                    timestamp: chrono::Utc::now().to_rfc3339(),
                    severity: "info".to_string(),
                    message: "Delivery VPS creation started".to_string(),
                    source: "delivery".to_string(),
                }) {
                    tracing::debug!("No WS subscribers for ActivityFeed: {e}");
                }

                // Send immediate placeholder DeliveryStatus + PipelineState
                // so the dashboard shows endpoint cards and cache bar right away
                let configured = db::get_event_endpoints(&state.pool, id)
                    .await
                    .unwrap_or_default();
                let placeholder_eps: Vec<DeliveryEndpointMetrics> = configured
                    .iter()
                    .map(|ep| DeliveryEndpointMetrics {
                        alias: ep.alias.clone(),
                        alive: false,
                        current_chunk_id: 0,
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
                        is_fast: ep.is_fast,
                        delivery_mode: None,
                        rescue_eta_secs: None,
                        youtube_health: None,
                        facebook_health: None,
                        // Configured but not yet live => Pending (gray).
                        lifecycle: rs_core::models::EndpointLifecycle::Pending,
                    })
                    .collect();
                let _ = state.ws_tx.send(WsEvent::DeliveryStatus {
                    instance_name: result.name.clone(),
                    status: "creating".to_string(),
                    server_ip: None,
                    endpoint_count: placeholder_eps.len() as u32,
                    endpoints: placeholder_eps,
                });
                let target_delay = event
                    .cache_delay_secs
                    .map(|s| s as u64)
                    .unwrap_or(state.config.delivery.delivery_delay_secs);
                let _ = state.ws_tx.send(WsEvent::PipelineState {
                    state: "buffering".to_string(),
                    event_id: Some(id),
                    event_name: Some(event.name.clone()),
                    target_delay_secs: target_delay,
                    session_start: Some(chrono::Utc::now().to_rfc3339()),
                    local_buffer_chunks: 0,
                    s3_queue_chunks: 0,
                    cache_duration_secs: 0.0,
                });
            }
            Err(e) => {
                error!("Failed to start delivery VPS: {e}");
                if let Err(e) = state.ws_tx.send(WsEvent::ActivityFeed {
                    timestamp: chrono::Utc::now().to_rfc3339(),
                    severity: "error".to_string(),
                    message: format!("Delivery VPS start failed: {e}"),
                    source: "delivery".to_string(),
                }) {
                    tracing::debug!("No WS subscribers for ActivityFeed: {e}");
                }
                // Don't fail the whole start_stream — receiving still works
            }
        }
    }

    Ok(StatusCode::OK)
}

pub async fn stop_stream(
    State(state): State<AppState>,
    axum::extract::Path(id): axum::extract::Path<i64>,
) -> Result<StatusCode, StatusCode> {
    let event = db::get_streaming_event_by_id(&state.pool, id)
        .await
        .map_err(|e| {
            error!("Failed to get event {id}: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?
        .ok_or(StatusCode::NOT_FOUND)?;

    // Deactivate both flags
    db::deactivate_event(&state.pool, id).await.map_err(|e| {
        error!("Failed to stop stream for event {id}: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    // Stop delivery VPS if running
    if let Some(orch) = state.delivery_orchestrator.as_ref() {
        if let Err(e) = orch.stop_delivery(id).await {
            error!("Failed to stop delivery for event {id}: {e}");
            return Err(StatusCode::INTERNAL_SERVER_ERROR);
        }
    }

    // Broadcast WS event
    if let Err(e) = state.ws_tx.send(WsEvent::StreamingEvent {
        action: "stop_stream".to_string(),
        name: Some(event.name.clone()),
        receiving: false,
        delivering: false,
    }) {
        tracing::debug!("No WS subscribers: {e}");
    }

    // Broadcast activity feed
    if let Err(e) = state.ws_tx.send(WsEvent::ActivityFeed {
        timestamp: chrono::Utc::now().to_rfc3339(),
        severity: "info".to_string(),
        message: format!("Stream stopped: {}", event.name),
        source: "system".to_string(),
    }) {
        tracing::debug!("No WS subscribers for ActivityFeed: {e}");
    }

    // Audit: record EventStopped after successful deactivation.
    rs_core::audit::record(
        &state.audit_tx,
        rs_core::audit::AuditRow {
            severity: rs_core::audit::Severity::Info,
            source: rs_core::audit::Source::Operator,
            event_id: Some(id),
            instance_id: None,
            endpoint: None,
            action: rs_core::audit::Action::EventStopped,
            detail: serde_json::json!({ "event_name": event.name }),
            ts_override: None,
        },
    );

    Ok(StatusCode::OK)
}

#[derive(Deserialize)]
pub struct UpdateEventRequest {
    pub name: Option<String>,
    pub cache_delay_secs: Option<i64>,
    pub rescue_video_url: Option<String>,
}

pub async fn update_event(
    State(state): State<AppState>,
    axum::extract::Path(id): axum::extract::Path<i64>,
    Json(req): Json<UpdateEventRequest>,
) -> Result<StatusCode, StatusCode> {
    let existing = db::get_streaming_event_by_id(&state.pool, id)
        .await
        .map_err(|e| {
            error!("Failed to get event {id}: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?
        .ok_or(StatusCode::NOT_FOUND)?;

    let new_name = req.name.as_deref().unwrap_or(&existing.name);
    if new_name.trim().is_empty() {
        return Err(StatusCode::BAD_REQUEST);
    }

    // Merge: preserve existing cache_delay_secs if not provided in request
    let new_delay = req.cache_delay_secs.or(existing.cache_delay_secs);
    let new_rescue_url = req
        .rescue_video_url
        .clone()
        .or(existing.rescue_video_url.clone());

    db::update_streaming_event(&state.pool, id, new_name, new_delay, new_rescue_url.clone())
        .await
        .map_err(|e| {
            error!("Failed to update event {id}: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    // #115: best-effort delete of the old S3 rescue video if it changed.
    // Never fails the request -- a stray S3 object is tech debt, not a
    // correctness problem.
    match S3Client::new(&state.config.s3) {
        Ok(s3_client) => {
            cleanup_orphaned_rescue_video(
                &state.pool,
                &s3_client,
                existing.rescue_video_url.as_deref(),
                new_rescue_url.as_deref(),
                None,
                Some(id),
            )
            .await;
        }
        Err(e) => error!("Failed to create S3 client for rescue video cleanup (event {id}): {e}"),
    }

    // Broadcast WS event
    if let Err(e) = state.ws_tx.send(WsEvent::StreamingEvent {
        action: "updated".to_string(),
        name: Some(new_name.to_string()),
        receiving: existing.receiving_activated,
        delivering: existing.delivering_activated,
    }) {
        tracing::debug!("No WS subscribers: {e}");
    }

    Ok(StatusCode::OK)
}
