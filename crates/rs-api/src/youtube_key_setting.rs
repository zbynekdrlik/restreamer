//! #476: is the resolution of an endpoint's YouTube key variable or fixed?
//!
//! On a key fixed to a resolution (2160p) YouTube breaks the finished video
//! whenever a dropped ingest returns next to its twin (5 of 5 test broadcasts,
//! 24.12.2026); a variable key is better, not loss-free (see the rule file
//! `youtube-backup-ingest.md`). So the dashboard names every such endpoint, and
//! the backup ingest is not switched on for it.
//!
//! A key's setting never changes, so one probe of the connected channels is
//! kept for [`CACHE_TTL`].

use std::sync::{LazyLock, Mutex, PoisonError};
use std::time::{Duration, Instant};

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use rs_core::models::EndpointConfig;
use rs_youtube::streams::LiveStream;
use serde::Serialize;

use crate::delivery_helpers::VpsEndpointSwitches;
use crate::state::AppState;

const CACHE_TTL: Duration = Duration::from_secs(600);

/// How long a delivery start waits for YouTube. No answer = unknown.
const START_LOOKUP_MAX: Duration = Duration::from_secs(5);

const YOUTUBE: &str = "YT_RTMP";
const VARIABLE: &str = "variable";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeySetting {
    Variable,
    /// The fixed values, as YouTube names them: `2160p 30fps`.
    Fixed(String),
    /// No connected channel lists the key, or YouTube did not answer.
    Unknown,
}

pub fn key_setting(key: &str, streams: &[LiveStream]) -> KeySetting {
    if key.is_empty() {
        return KeySetting::Unknown;
    }
    let cdn = streams.iter().filter_map(|s| s.cdn.as_ref()).find(|c| {
        c.ingestion_info
            .as_ref()
            .and_then(|i| i.stream_name.as_deref())
            == Some(key)
    });
    let Some((resolution, frame_rate)) =
        cdn.and_then(|c| Some((c.resolution.as_deref()?, c.frame_rate.as_deref()?)))
    else {
        return KeySetting::Unknown;
    };
    let fixed: Vec<&str> = [resolution, frame_rate]
        .into_iter()
        .filter(|v| *v != VARIABLE)
        .collect();
    if fixed.is_empty() {
        KeySetting::Variable
    } else {
        KeySetting::Fixed(fixed.join(" "))
    }
}

/// Whether the backup ingest may run on a key with this setting. An unknown
/// one may: go-live must not depend on YouTube's API.
pub fn backup_allowed(setting: &KeySetting) -> bool {
    !matches!(setting, KeySetting::Fixed(_))
}

type CacheEntry = Option<(Instant, Vec<LiveStream>)>;
static CACHE: LazyLock<Mutex<CacheEntry>> = LazyLock::new(|| Mutex::new(None));

fn cache_lock() -> std::sync::MutexGuard<'static, CacheEntry> {
    CACHE.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The streams of all connected channels. A probe in which a channel failed
/// is used, but not kept.
async fn connected_streams(pool: &sqlx::SqlitePool) -> Vec<LiveStream> {
    if let Some((at, streams)) = cache_lock().as_ref() {
        if crate::cache_ttl::is_fresh(at.elapsed(), CACHE_TTL) {
            return streams.clone();
        }
    }
    let (grants, all_ok) = crate::oauth_stream_keys::probe_grants(pool).await;
    let streams: Vec<LiveStream> = grants.into_iter().flat_map(|(_, s)| s).collect();
    if all_ok {
        *cache_lock() = Some((Instant::now(), streams.clone()));
    }
    streams
}

/// `switches` for each of `endpoints`, with the backup ingest off where the
/// endpoint's key is known to be fixed. YouTube is asked only when the backup
/// is on and there is a YouTube endpoint.
pub(crate) async fn switches_per_endpoint(
    pool: &sqlx::SqlitePool,
    endpoints: &[EndpointConfig],
    switches: VpsEndpointSwitches,
) -> Vec<VpsEndpointSwitches> {
    if !switches.youtube_backup_ingest || !endpoints.iter().any(|e| e.service_type == YOUTUBE) {
        return vec![switches; endpoints.len()];
    }
    let streams = tokio::time::timeout(START_LOOKUP_MAX, connected_streams(pool))
        .await
        .unwrap_or_else(|_| {
            tracing::warn!("YouTube did not answer in time: key settings unknown (#476)");
            Vec::new()
        });
    endpoints
        .iter()
        .map(|ep| {
            let setting = key_setting(&ep.stream_key, &streams);
            let backup = if ep.service_type == YOUTUBE && !backup_allowed(&setting) {
                tracing::warn!(
                    endpoint = %ep.alias,
                    ?setting,
                    "backup ingest not started: the YouTube key has a fixed resolution (#476)"
                );
                false
            } else {
                true
            };
            VpsEndpointSwitches {
                youtube_backup_ingest: backup,
                ..switches
            }
        })
        .collect()
}

/// One endpoint's verdict for the dashboard. Never carries the key.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct EndpointKeySetting {
    pub endpoint_id: i64,
    pub alias: String,
    /// `variable`, `fixed` or `unknown`.
    pub verdict: &'static str,
    /// The fixed values of a `fixed` key.
    pub setting: Option<String>,
}

/// `GET /youtube/key-settings`: every enabled YouTube endpoint.
pub async fn list(
    State(state): State<AppState>,
) -> Result<Json<Vec<EndpointKeySetting>>, StatusCode> {
    let endpoints = rs_core::db::v2::list_endpoint_configs(&state.pool)
        .await
        .map_err(|e| {
            tracing::error!("youtube key settings: endpoint list failed: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    let streams = connected_streams(&state.pool).await;
    let verdicts = endpoints
        .into_iter()
        .filter(|e| e.enabled && e.service_type == YOUTUBE)
        .map(|e| {
            let (verdict, setting) = match key_setting(&e.stream_key, &streams) {
                KeySetting::Variable => (VARIABLE, None),
                KeySetting::Fixed(s) => ("fixed", Some(s)),
                KeySetting::Unknown => ("unknown", None),
            };
            EndpointKeySetting {
                endpoint_id: e.id,
                alias: e.alias,
                verdict,
                setting,
            }
        })
        .collect();
    Ok(Json(verdicts))
}

#[cfg(test)]
#[path = "youtube_key_setting_tests.rs"]
mod tests;
