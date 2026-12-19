//! What a destination gets during an outage longer than the buffer (#455).
//!
//! Owner request 2026-12-08: YouTube gets nothing, so the recording has no
//! outage graphic in the middle. Every other service keeps the rescue clip:
//! Facebook ends a live video whose signal stops.
//!
//! One exception on YouTube: a broadcast with auto-stop on ends for good
//! about a minute after the signal stops, so it gets the clip. Whether a
//! broadcast has it is read during the event (the operator creates and binds
//! it at any time), with every YouTube grant of this box: a grant also sees
//! the stream of an endpoint that is not linked to it. The VPS is told at
//! once, not at the outage: the box may have no internet then. A broadcast
//! no grant sees gets nothing: hardly any of ours has auto-stop on (5 of 485
//! on 2026-12-19), and stream-pp has no grant for the church channels.

use std::collections::HashMap;
use std::time::Duration;

use rs_core::db;
use rs_core::models::EndpointConfig;
use sqlx::SqlitePool;
use tokio::sync::broadcast;

use crate::delivery_helpers::is_delivery_active;

/// Up to 2 API units per grant each time: at most 180 an hour with the 3
/// grants of stream-snv, of 10,000 a day.
const TICK: Duration = Duration::from_secs(120);

/// Whether `ep` sends nothing during an outage, unless its broadcast has
/// auto-stop on.
pub(crate) fn is_silent(ep: &EndpointConfig) -> bool {
    ep.service_type == "YT_RTMP"
}

/// Auto-stop of the broadcasts that are live now, by stream key, over every
/// grant of this box. A grant that cannot be read is left out.
async fn auto_stop(pool: &SqlitePool) -> anyhow::Result<HashMap<String, bool>> {
    let mut all = HashMap::new();
    for grant in db::youtube_oauth::list_oauths(pool).await? {
        if crate::delivery_status::youtube_quota_tracker()
            .acquire(2)
            .is_err()
        {
            tracing::warn!("outage clip: YouTube quota exhausted (#455)");
            break;
        }
        match rs_youtube::streams::live_auto_stop(pool, &grant.label).await {
            Ok(keys) => {
                for (key, auto_stop) in keys {
                    *all.entry(key).or_default() |= auto_stop;
                }
            }
            Err(e) => {
                tracing::warn!(label = %grant.label, "outage clip: cannot read auto-stop: {e} (#455)");
            }
        }
    }
    Ok(all)
}

/// `POST {vps}/api/endpoints/outage_clip`.
async fn tell(vps: &str, auth_token: &str, alias: &str, clip: bool) -> reqwest::Result<()> {
    reqwest::Client::new()
        .post(format!("{vps}/api/endpoints/outage_clip"))
        .bearer_auth(auth_token)
        .json(&serde_json::json!({ "alias": alias, "clip": clip }))
        .timeout(Duration::from_secs(10))
        .send()
        .await?
        .error_for_status()
        .map(drop)
}

/// Tell the VPS of the event delivered now about every destination whose
/// broadcast a grant sees. The same answer again changes nothing there, so
/// no state is kept here, and a new VPS learns it on the next round.
async fn round(pool: &SqlitePool, vps_port: u16) -> anyhow::Result<()> {
    let event = db::get_streaming_event(pool).await?;
    let Some(event) = event.filter(|e| e.delivering_activated) else {
        return Ok(());
    };
    let instance = db::get_delivery_instance_by_event(pool, event.id).await?;
    let Some(vps) = instance.filter(|i| is_delivery_active(&i.status)) else {
        return Ok(());
    };
    let mut endpoints = db::v2::get_event_endpoints(pool, event.id).await?;
    endpoints.retain(is_silent);
    if endpoints.is_empty() {
        return Ok(());
    }
    let auto_stop = auto_stop(pool).await?;
    let base = format!("http://{}:{vps_port}", vps.ipv4);
    for ep in endpoints {
        let Some(&clip) = auto_stop.get(&ep.stream_key) else {
            continue;
        };
        if clip {
            tracing::warn!(
                endpoint = %ep.alias,
                "outage clip: this broadcast has auto-stop on, so an outage shows the clip (#455)"
            );
        }
        if let Err(e) = tell(&base, &vps.auth_token, &ep.alias, clip).await {
            tracing::warn!(endpoint = %ep.alias, "outage clip: the VPS did not take it: {e} (#455)");
        }
    }
    Ok(())
}

/// Keeps the VPS told for as long as the service runs.
pub async fn run_outage_clip(pool: SqlitePool, mut shutdown: broadcast::Receiver<()>) {
    let mut tick = tokio::time::interval(TICK);
    loop {
        tokio::select! {
            _ = tick.tick() => {
                if let Err(e) = round(&pool, crate::delivery_fast_delay::VPS_API_PORT).await {
                    tracing::warn!("outage clip: {e:#} (#455)");
                }
            }
            _ = shutdown.recv() => break,
        }
    }
}

#[cfg(test)]
#[path = "outage_clip_tests.rs"]
mod tests;
