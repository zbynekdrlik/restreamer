//! #445: the warmup in front of an endpoint's content, by how the endpoint
//! started.
//!
//! An event start (`/api/init`) runs the cold-start warmup
//! (`rescue::run_warmup_loop`): the "starting soon" clip plays while the
//! delay of chunks accumulates. A mid-run add (`/api/endpoints/add`) joins an
//! event whose delay is usually already on S3 and in the VPS disk cache.

use crate::endpoint_task::ChunkFetcher;

/// How an endpoint task started. Carried on `BufferState::start_kind`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StartKind {
    /// `/api/init` (and the start-chunk respawn): the cold-start warmup.
    #[default]
    EventStart,
    /// `/api/endpoints/add` while the event is already delivering.
    MidRunAdd,
}

/// The warmup before the content pusher starts. Returns `true` when the
/// endpoint was stopped during it (same contract as `run_warmup_loop`).
#[allow(clippy::too_many_arguments)]
pub async fn run_warmup<F: ChunkFetcher>(
    fetcher: &F,
    alias: &str,
    ep_cfg: &crate::api::EndpointConfig,
    svc_type: rs_ffmpeg::ServiceType,
    start_chunk_id: i64,
    delivery_delay_ms: u64,
    rescue_video_url: Option<&str>,
    stats: &crate::endpoint_task::Stats,
    stop_rx: &mut tokio::sync::watch::Receiver<bool>,
    audit_ring: Option<&std::sync::Arc<crate::audit_ring::AuditRing>>,
    _kind: StartKind,
) -> bool {
    crate::rescue::run_warmup_loop(
        fetcher,
        alias,
        ep_cfg,
        svc_type,
        start_chunk_id,
        delivery_delay_ms,
        rescue_video_url,
        stats,
        stop_rx,
        audit_ring,
    )
    .await
}

/// `run_warmup` with the warmup clip's pusher injected (tests).
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_warmup_with_pusher<
    F: ChunkFetcher,
    P: crate::pushable::Pushable + Send + 'static,
>(
    fetcher: &F,
    alias: &str,
    ep_cfg: &crate::api::EndpointConfig,
    start_chunk_id: i64,
    delivery_delay_ms: u64,
    stats: &crate::endpoint_task::Stats,
    stop_rx: &mut tokio::sync::watch::Receiver<bool>,
    audit_ring: Option<&std::sync::Arc<crate::audit_ring::AuditRing>>,
    _kind: StartKind,
    pusher: Option<P>,
) -> bool {
    crate::rescue::run_warmup_loop_with_pusher(
        fetcher,
        alias,
        ep_cfg,
        start_chunk_id,
        delivery_delay_ms,
        None,
        stats,
        stop_rx,
        audit_ring,
        pusher,
    )
    .await
}

#[cfg(test)]
#[path = "warmup_gate_tests.rs"]
mod tests;
