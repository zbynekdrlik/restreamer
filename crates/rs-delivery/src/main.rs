/// Delivery binary — runs on Hetzner VPS to pull S3 chunks and pipe to ffmpeg.
///
/// Provides a minimal Axum API on :8000 for health, init, status, and stop.
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

use rs_core::log_buffer::LogBuffer;
use sqlx::SqlitePool;
use tracing_subscriber::prelude::*;

mod api;
mod api_fast_delay;
mod api_fault;
mod api_outage_clip;
mod api_source;
mod audit_ring;
pub mod backup_mirror;
pub mod buffer_state;
pub(crate) mod chunk_push_log;
mod clock_endpoint;
pub mod db;
mod disk_cache;
mod disk_cache_fetcher;
mod disk_cache_push_sample;
pub mod endpoint_audit;
mod endpoint_ffmpeg_impl;
pub(crate) mod endpoint_producer;
// Producer-respawn decision helper (C3 #237) extracted from `endpoint_task`'s
// `endpoint_loop` so that file stays under the 1000-line CI cap.
pub(crate) mod endpoint_respawn;
pub(crate) mod endpoint_rtmp_url;
// Start-up checks before the first fetch/push: parse the service type once,
// refuse an unknown one loudly (#192).
pub(crate) mod endpoint_start;
pub mod endpoint_stats;
pub mod endpoint_task;
mod fast_delay;
mod fast_delay_audit;
mod fast_keepalive;
mod ffmpeg_reason;
pub(crate) mod ingest_fault;
mod ingest_rest;
pub(crate) mod outage_silence;
mod producer_lag;
pub(crate) mod pushable;
pub mod refill;
pub mod refill_audit;
pub mod rescue;
pub mod rescue_audit;
pub mod rescue_default;
pub mod rescue_segments;
mod resource_sample;
pub mod rtmp_push_telemetry;
pub mod rust_rescue_push;
mod s3_fetch;
pub mod s3_fetch_profile;
mod source_end;
mod source_end_tail;
mod test_file_sink;
pub(crate) mod warmup_gate;
pub(crate) mod warmup_push;

#[cfg(test)]
mod api_update_start_tests;
#[cfg(test)]
mod backup_status_tests;
#[cfg(test)]
mod test_file_sink_lifecycle_tests;
#[cfg(test)]
mod vps_log_tests;

pub use audit_ring::AuditRing;
pub use disk_cache::DiskCache;
pub use endpoint_task::EndpointHandle;

/// #424: the VPS log keeps its first entries (init, warmup, the
/// warmup-to-content switch) for the whole event, next to the newest tail.
/// Head + tail + the gap line = 20000, exactly what the host's post-mortem
/// capture asks for (`/api/logs?limit=20000`, rs-api `delivery_log_capture`).
/// ~5 lines/s with a CI-sized endpoint set: the head covers the first ~30 min.
pub(crate) const VPS_LOG_HEAD_ENTRIES: usize = 10000;
/// The rolling tail of the VPS log (the newest entries).
pub(crate) const VPS_LOG_TAIL_ENTRIES: usize = 9999;

/// The VPS in-memory log served by `/api/logs` and captured by the host at
/// delivery stop.
pub(crate) fn vps_log_buffer() -> LogBuffer {
    LogBuffer::with_head(VPS_LOG_HEAD_ENTRIES, VPS_LOG_TAIL_ENTRIES)
}

/// In-memory audit ring capacity (last N rows retained for /api/status
/// `?since=<cursor>` polling).
const AUDIT_RING_CAP: usize = 500;

/// Application state shared across API handlers.
pub struct AppState {
    pub endpoints: RwLock<HashMap<String, EndpointHandle>>,
    pub version: &'static str,
    pub ready: RwLock<bool>,
    /// Bearer token for authenticating API requests. Set via DELIVERY_AUTH_TOKEN
    /// env var or via the /api/init endpoint.
    pub auth_token: RwLock<Option<String>>,
    /// S3 config stored after /api/init for use by /api/endpoints/add.
    pub s3_config: RwLock<Option<api::S3Config>>,
    /// Event identifier stored after /api/init for use by /api/endpoints/add.
    pub event_identifier: RwLock<Option<String>>,
    /// Delivery delay in milliseconds, stored after /api/init.
    pub delivery_delay_ms: RwLock<u64>,
    /// Rescue video URL stored after /api/init for use by /api/endpoints/add.
    pub rescue_video_url: RwLock<Option<String>>,
    /// In-memory log buffer for /api/logs endpoint.
    pub log_buffer: LogBuffer,
    /// SQLite pool for chunk metadata tracking.
    pub db_pool: SqlitePool,
    /// In-memory audit ring for host-side `?since=<cursor>` polling.
    pub audit_ring: Arc<AuditRing>,
    /// Per-event disk cache shared across all endpoints. Constructed
    /// once in `init_endpoints` and held for the lifetime of the
    /// delivery session. `None` until init runs. Issue #174.
    pub disk_cache: RwLock<Option<Arc<DiskCache>>>,
    /// Latest VPS resource sample (CPU/RAM/disk), refreshed ~1/min by
    /// `resource_sample::run_sampler`. Exposed on `/api/status` so the host
    /// reads current usage live; `None` until the first sample lands. #353.
    pub latest_resource_sample: RwLock<Option<resource_sample::ResourceSample>>,
    /// #192: the TEST_FILE loopback RTMP sink. Runs exactly while the
    /// endpoint set holds a TEST_FILE endpoint (`api::reconcile_test_file_sink`
    /// after every endpoint-set change). Production binds `127.0.0.1:1935`
    /// (the address `build_rtmp_url(TestFile, ..)` dials); `new_for_test`
    /// binds an ephemeral port, because other unit tests in this binary
    /// assume 1935 is REFUSED.
    pub test_file_sink: test_file_sink::TestFileSinkSlot,
}

impl AppState {
    /// Synchronous test constructor — no async DB init, no /var/log writes.
    /// Suitable for handler-level unit tests that only touch `endpoints` and
    /// `audit_ring` (e.g., api_update_start_tests).
    #[cfg(test)]
    pub fn new_for_test() -> Self {
        let audit_ring = AuditRing::new(AUDIT_RING_CAP);
        // connect_lazy never fails on in-memory SQLite; no migrations needed
        // for update_start tests (they don't touch the DB).
        let db_pool = sqlx::SqlitePool::connect_lazy("sqlite::memory:")
            .expect("connect_lazy on in-memory SQLite is infallible");
        Self {
            endpoints: RwLock::new(std::collections::HashMap::new()),
            version: env!("CARGO_PKG_VERSION"),
            ready: RwLock::new(true),
            auth_token: RwLock::new(None),
            s3_config: RwLock::new(None),
            event_identifier: RwLock::new(None),
            delivery_delay_ms: RwLock::new(0),
            rescue_video_url: RwLock::new(None),
            log_buffer: LogBuffer::new(100),
            db_pool,
            audit_ring,
            disk_cache: RwLock::new(None),
            latest_resource_sample: RwLock::new(None),
            test_file_sink: test_file_sink::TestFileSinkSlot::new("127.0.0.1:0"),
        }
    }

    pub async fn new() -> Self {
        let db_pool = crate::db::init_pool()
            .await
            .expect("failed to init VPS SQLite");
        let auth_token = std::env::var("DELIVERY_AUTH_TOKEN").ok();
        let audit_ring = AuditRing::new(AUDIT_RING_CAP);
        // Best-effort JSONL persistence (ignored on systems without /var/log).
        audit_ring.set_jsonl_path("/var/log/rs-delivery/audit.jsonl");
        Self {
            endpoints: RwLock::new(HashMap::new()),
            version: env!("CARGO_PKG_VERSION"),
            ready: RwLock::new(true),
            auth_token: RwLock::new(auth_token),
            s3_config: RwLock::new(None),
            event_identifier: RwLock::new(None),
            delivery_delay_ms: RwLock::new(0),
            rescue_video_url: RwLock::new(None),
            log_buffer: vps_log_buffer(),
            db_pool,
            audit_ring,
            disk_cache: RwLock::new(None),
            latest_resource_sample: RwLock::new(None),
            test_file_sink: test_file_sink::TestFileSinkSlot::production(),
        }
    }
}

#[tokio::main]
async fn main() {
    let state = Arc::new(AppState::new().await);

    let capture_layer = rs_core::log_capture::LogCaptureLayer::new(state.log_buffer.clone());
    let fmt_layer = tracing_subscriber::fmt::layer().with_filter(
        tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
    );
    tracing_subscriber::registry()
        .with(capture_layer)
        .with(fmt_layer)
        .init();

    // First meaningful log line — a stale-binary incident (2026-06-10) is now
    // one `grep` away from diagnosis.
    tracing::info!(version = env!("CARGO_PKG_VERSION"), "rs-delivery starting");

    // #353: sample VPS CPU/RAM/disk ~1/min into the audit ring. The host
    // mirrors these rows into stream.lan's `audit_log`, so the numbers outlive
    // the VPS and can back a data-driven server-type (tier) choice.
    tokio::spawn(resource_sample::run_sampler(state.clone(), "/".to_string()));

    let app = api::router(state);

    let addr = "0.0.0.0:8000";
    tracing::info!("Delivery service starting on {addr}");
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("failed to bind to 0.0.0.0:8000");
    axum::serve(listener, app)
        .await
        .expect("delivery server error");
}
