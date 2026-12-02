//! Endpoint start-up checks that must pass BEFORE anything is fetched or
//! pushed (#192).
//!
//! The service type is parsed ONCE here and the parsed [`ServiceType`] is
//! handed to the warmup loop and the consumer. An unknown type never falls
//! back to `ServiceType::TestFile`: since #192 that is a real loopback
//! accept-and-discard sink, so a fallback would "deliver" into a black hole
//! while the endpoint looks alive. Instead the endpoint refuses to start,
//! and says so where the operator looks: an error log line, `last_error` +
//! `stall_reason` in the VPS status, and the start-failure audit row the
//! host mirrors into `audit_log`.

use std::sync::Arc;

use rs_core::endpoint_lifecycle::{
    INVALID_RTMP_URL_STALL, REFUSED_DELIVERY_MODE, UNKNOWN_SERVICE_TYPE_STALL,
};
use rs_ffmpeg::ServiceType;

use crate::api::EndpointConfig;
use crate::audit_ring::AuditRing;
use crate::endpoint_audit;
use crate::endpoint_stats::Stats;

// `stall_reason` + `delivery_mode` of a refused endpoint come from rs-core,
// whose `EndpointLifecycle::compute` paints that mode Attention (the
// operator must fix the endpoint; it never starts by itself). The mode also
// replaces the seeded "warmup", so the dashboard never shows a WARMUP badge
// next to `alive: false`.

/// Parse the endpoint's service type, or refuse the start loudly and return
/// `None` (the caller returns without fetching or pushing anything).
pub(crate) async fn service_type_or_refuse(
    ep_cfg: &EndpointConfig,
    stats: &Stats,
    audit_ring: &Option<Arc<AuditRing>>,
) -> Option<ServiceType> {
    let err = match ep_cfg.service_type.parse::<ServiceType>() {
        Ok(service_type) => return Some(service_type),
        Err(err) => err,
    };
    tracing::error!(
        alias = %ep_cfg.alias,
        service_type = %ep_cfg.service_type,
        "Endpoint NOT started: {err} -- refusing to deliver it anywhere (#192)"
    );
    {
        let mut s = stats.lock().await;
        s.last_error = Some(format!("endpoint not started: {err}"));
        s.stall_reason = Some(UNKNOWN_SERVICE_TYPE_STALL.to_string());
        s.delivery_mode = REFUSED_DELIVERY_MODE.to_string();
    }
    endpoint_audit::emit_unknown_service_type(
        audit_ring,
        &ep_cfg.alias,
        &ep_cfg.service_type,
        &err,
    );
    None
}

/// #444: the stream key the push machinery gets for this endpoint. For a
/// `CUSTOM_RTMP` endpoint that is the FULL push URL
/// (`<validated rtmp_url>/<stream_key>`, see `ServiceType::CustomRtmp`);
/// every other type keeps its key (its URL is fixed per service). `Err`
/// names why a custom endpoint's server URL is unusable.
pub(crate) fn resolve_push_key(
    ep_cfg: &EndpointConfig,
    service_type: ServiceType,
) -> Result<String, &'static str> {
    if service_type != ServiceType::CustomRtmp {
        return Ok(ep_cfg.stream_key.clone());
    }
    let server = rs_core::custom_rtmp::validate_server_url(&ep_cfg.rtmp_url)?;
    Ok(rs_core::custom_rtmp::push_url(&server, &ep_cfg.stream_key))
}

/// The config the endpoint pushes with (`stream_key` replaced by
/// [`resolve_push_key`]), or `None` after refusing the start loudly, exactly
/// like an unknown service type: error log, `last_error` + `stall_reason =
/// "invalid_rtmp_url"` + `delivery_mode = "refused"` in the VPS status, and
/// an `EndpointFfmpegRestartFailed` row with `phase: "rtmp_url"`. The URL
/// itself is never logged (it may sit next to the key).
pub(crate) async fn push_config_or_refuse(
    mut ep_cfg: EndpointConfig,
    service_type: ServiceType,
    stats: &Stats,
    audit_ring: &Option<Arc<AuditRing>>,
) -> Option<EndpointConfig> {
    let err = match resolve_push_key(&ep_cfg, service_type) {
        Ok(push_key) => {
            if service_type == ServiceType::CustomRtmp {
                tracing::info!(
                    alias = %ep_cfg.alias,
                    key_len = ep_cfg.stream_key.len(),
                    "Custom RTMP endpoint: server URL valid, pushing to <server url>/<key> (#444)"
                );
            }
            ep_cfg.stream_key = push_key;
            return Some(ep_cfg);
        }
        Err(err) => err,
    };
    tracing::error!(
        alias = %ep_cfg.alias,
        url_len = ep_cfg.rtmp_url.len(),
        "Endpoint NOT started: {err} -- custom RTMP endpoint refused (#444)"
    );
    {
        let mut s = stats.lock().await;
        s.last_error = Some(format!("endpoint not started: {err}"));
        s.stall_reason = Some(INVALID_RTMP_URL_STALL.to_string());
        s.delivery_mode = REFUSED_DELIVERY_MODE.to_string();
    }
    endpoint_audit::emit_invalid_rtmp_url(audit_ring, &ep_cfg.alias, err);
    None
}
