//! #444: a CUSTOM_RTMP endpoint pushes to `<rtmp_url>/<stream_key>`, and
//! one with a missing / malformed server URL refuses to start loudly.
//!
//! Drives the REAL `endpoint_loop` (fast path, ffmpeg pusher) with a factory
//! that records what it was asked to spawn, so the test sees the exact
//! service type + push URL the consumer hands to the push backend.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use rs_core::audit::{Action, Severity};
use rs_core::models::PusherKind;
use rs_ffmpeg::ServiceType;
use tokio::sync::{Mutex, watch};

use crate::api::EndpointConfig;
use crate::audit_ring::AuditRing;
use crate::buffer_state::BufferState;
use crate::endpoint_rtmp_url::{build_backup_rtmp_url, build_rtmp_url};
use crate::endpoint_start::resolve_push_key;
use crate::endpoint_stats::{EndpointStats, Stats};
use crate::endpoint_task::{OutputProcess, OutputProcessFactory, endpoint_loop};

struct CountingFetcher {
    calls: Arc<AtomicU32>,
}

impl crate::endpoint_task::ChunkFetcher for CountingFetcher {
    async fn fetch_chunk_with_meta(
        &self,
        _chunk_id: i64,
    ) -> Result<Option<(Vec<u8>, i64)>, String> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(Some((vec![0u8; 64], 2_000)))
    }

    async fn chunk_duration_ms(&self, _chunk_id: i64) -> Result<Option<i64>, String> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(Some(2_000))
    }
}

type Spawned = Arc<StdMutex<Vec<(ServiceType, String)>>>;

/// Records every spawn request and refuses it (nothing really runs).
struct RecordingFactory {
    spawned: Spawned,
}

impl OutputProcessFactory for RecordingFactory {
    fn spawn(
        &self,
        service_type: ServiceType,
        stream_key: &str,
        _alias: &str,
    ) -> Result<Box<dyn OutputProcess>, String> {
        self.spawned
            .lock()
            .unwrap()
            .push((service_type, stream_key.to_string()));
        Err("recording factory never spawns".to_string())
    }
}

fn custom_cfg(rtmp_url: &str) -> EndpointConfig {
    EndpointConfig {
        alias: "castr".to_string(),
        service_type: "CUSTOM_RTMP".to_string(),
        stream_key: "live_abc".to_string(),
        is_fast: true,
        chunk_format: "flv".to_string(),
        start_chunk_id: None,
        pusher: PusherKind::Ffmpeg,
        youtube_backup_ingest: true,
        fault_injection: false,
        outage_clip: true,
        rtmp_url: rtmp_url.to_string(),
    }
}

struct Run {
    stats: EndpointStats,
    rows: Vec<crate::audit_ring::RingRow>,
    fetches: u32,
    spawned: Vec<(ServiceType, String)>,
}

/// Run the endpoint until it asked for a spawn (or returned), then stop it.
async fn run(cfg: EndpointConfig) -> Run {
    let ring = AuditRing::new(100);
    let stats: Stats = Arc::new(Mutex::new(EndpointStats::default()));
    let calls = Arc::new(AtomicU32::new(0));
    let spawned: Spawned = Arc::new(StdMutex::new(Vec::new()));
    let (stop_tx, stop_rx) = watch::channel(false);
    let task = tokio::spawn(endpoint_loop(
        CountingFetcher {
            calls: calls.clone(),
        },
        RecordingFactory {
            spawned: spawned.clone(),
        },
        cfg,
        1,
        0,
        stop_rx,
        stats.clone(),
        None,
        Arc::new(BufferState::new()),
        Some(ring.clone()),
    ));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while spawned.lock().unwrap().is_empty()
        && !task.is_finished()
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = stop_tx.send(true);
    let finished = tokio::time::timeout(Duration::from_secs(10), task).await;
    assert!(finished.is_ok(), "the endpoint must stop on request");
    let stats = stats.lock().await.clone();
    let (rows, _) = ring.since(0);
    let spawned = spawned.lock().unwrap().clone();
    Run {
        stats,
        rows,
        fetches: calls.load(Ordering::Relaxed),
        spawned,
    }
}

#[test]
fn the_push_key_of_a_custom_endpoint_is_its_full_url() {
    assert_eq!(
        resolve_push_key(
            &custom_cfg("rtmp://fr.castr.io/static/"),
            ServiceType::CustomRtmp
        ),
        Ok("rtmp://fr.castr.io/static/live_abc".to_string())
    );
    assert_eq!(
        resolve_push_key(&custom_cfg(""), ServiceType::CustomRtmp),
        Err("the server URL is empty")
    );
    assert_eq!(
        resolve_push_key(&custom_cfg("http://x/live"), ServiceType::CustomRtmp),
        Err("the server URL must start with rtmp:// or rtmps://")
    );
}

#[test]
fn a_fixed_service_keeps_its_key_and_ignores_rtmp_url() {
    let cfg = EndpointConfig {
        service_type: "YT_RTMP".to_string(),
        ..custom_cfg("not a url")
    };
    assert_eq!(
        resolve_push_key(&cfg, ServiceType::YtRtmp),
        Ok("live_abc".to_string())
    );
}

#[test]
fn the_custom_url_is_dialed_verbatim_and_has_no_backup_ingest() {
    let url = "rtmps://ingest.example.com:443/app/live_abc";
    assert_eq!(build_rtmp_url(ServiceType::CustomRtmp, url), url);
    assert_eq!(build_backup_rtmp_url(ServiceType::CustomRtmp, url), None);
}

#[tokio::test]
async fn a_custom_endpoint_pushes_to_its_server_url_plus_key() {
    let r = run(custom_cfg("rtmp://fr.castr.io/static")).await;
    assert!(
        r.fetches > 0,
        "a valid custom endpoint must start its pipeline"
    );
    assert_eq!(
        r.spawned.first(),
        Some(&(
            ServiceType::CustomRtmp,
            "rtmp://fr.castr.io/static/live_abc".to_string()
        )),
        "the push backend must get the full custom push URL"
    );
    assert_ne!(r.stats.stall_reason.as_deref(), Some("invalid_rtmp_url"));
}

#[tokio::test]
async fn a_custom_endpoint_with_a_bad_url_refuses_to_start() {
    let r = run(custom_cfg("rtmp://fr.castr.io")).await;
    assert_eq!(r.fetches, 0, "a refused endpoint must not touch S3");
    assert!(r.spawned.is_empty(), "a refused endpoint must not push");
    assert_eq!(r.stats.stall_reason.as_deref(), Some("invalid_rtmp_url"));
    assert_eq!(r.stats.delivery_mode, "refused");
    assert_eq!(
        r.stats.last_error.as_deref(),
        Some("endpoint not started: the server URL has no application path (e.g. /live)")
    );
    let refusals: Vec<_> = r
        .rows
        .iter()
        .filter(|row| {
            row.action == Action::EndpointFfmpegRestartFailed
                && row.detail.get("phase").and_then(|v| v.as_str()) == Some("rtmp_url")
        })
        .collect();
    assert_eq!(refusals.len(), 1, "one refusal row, got {:?}", r.rows);
    assert_eq!(refusals[0].severity, Severity::Error);
    assert_eq!(refusals[0].endpoint.as_deref(), Some("castr"));
    assert!(
        !refusals[0].detail.to_string().contains("castr.io"),
        "the row names the rule, never the URL: {}",
        refusals[0].detail
    );
}
