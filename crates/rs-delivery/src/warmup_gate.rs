//! #445: the warmup in front of an endpoint's content, by how the endpoint
//! started.
//!
//! An event start (`/api/init`) runs the cold-start warmup
//! (`rescue::run_warmup_loop`): the "starting soon" clip plays while the
//! delay of chunks accumulates. A mid-run add (`/api/endpoints/add`) joins an
//! event whose delay is usually already on S3 and in the VPS disk cache.
//! It first checks that buffer, one duration probe per chunk from its start
//! chunk (durations the running endpoints' cache holds cost no S3 call). When
//! the whole delay is ahead, the content starts at once at the same start
//! chunk: no clip, no `warmup` mode or countdown, no clip `finish()`. When it
//! is not (start chunk not on S3 yet, a probe error, a shorter buffer), the
//! cold-start warmup runs exactly as before. Pacing is untouched: the content
//! pusher sends at real time from the start chunk either way.

use crate::endpoint_task::ChunkFetcher;

/// Upper bound on the buffer probes: a delay is a few hundred chunks at
/// most, and a run of zero-duration chunks must not loop forever.
const MAX_PREBUFFER_PROBES: u32 = 4096;

/// What the buffer check found.
#[derive(Debug, PartialEq, Eq)]
enum Prebuffer {
    /// `buffered_ms >= delay` over `chunks` chunks from the start chunk.
    Ready { buffered_ms: u64, chunks: u32 },
    /// The delay is not (yet) ahead: run the cold warmup.
    NotReady,
    /// The endpoint was stopped during the check.
    Stopped,
}

async fn probe_prebuffer<F: ChunkFetcher>(
    fetcher: &F,
    alias: &str,
    start_chunk_id: i64,
    delivery_delay_ms: u64,
    stop_rx: &tokio::sync::watch::Receiver<bool>,
) -> Prebuffer {
    let mut buffered_ms: u64 = 0;
    for n in 0..MAX_PREBUFFER_PROBES {
        if *stop_rx.borrow() {
            return Prebuffer::Stopped;
        }
        let chunk_id = start_chunk_id + i64::from(n);
        match fetcher.chunk_duration_ms(chunk_id).await {
            Ok(Some(ms)) => {
                buffered_ms += ms.max(0) as u64;
                if buffered_ms >= delivery_delay_ms {
                    return Prebuffer::Ready {
                        buffered_ms,
                        chunks: n + 1,
                    };
                }
            }
            Ok(None) => {
                tracing::info!(
                    alias,
                    chunk_id,
                    buffered_ms,
                    "mid-run add: chunk not on S3 yet, delay not buffered, cold warmup (#445)"
                );
                return Prebuffer::NotReady;
            }
            Err(e) => {
                tracing::warn!(
                    alias,
                    chunk_id,
                    buffered_ms,
                    "mid-run add: buffer probe failed, cold warmup: {e} (#445)"
                );
                return Prebuffer::NotReady;
            }
        }
    }
    Prebuffer::NotReady
}

/// The mid-run-add shortcut. `Some(stopped)` when it decided the warmup
/// (buffer ready, or a stop), `None` to run the cold warmup.
#[allow(clippy::too_many_arguments)]
async fn mid_run_add_prebuffered<F: ChunkFetcher>(
    fetcher: &F,
    alias: &str,
    start_chunk_id: i64,
    delivery_delay_ms: u64,
    stats: &crate::endpoint_task::Stats,
    stop_rx: &tokio::sync::watch::Receiver<bool>,
    audit_ring: Option<&std::sync::Arc<crate::audit_ring::AuditRing>>,
) -> Option<bool> {
    match probe_prebuffer(fetcher, alias, start_chunk_id, delivery_delay_ms, stop_rx).await {
        Prebuffer::Ready {
            buffered_ms,
            chunks,
        } => {
            tracing::info!(
                alias,
                start_chunk_id,
                buffered_ms,
                chunks,
                "mid-run add: delay already buffered, content starts without the warmup clip (#445)"
            );
            {
                let mut s = stats.lock().await;
                s.delivery_mode = "normal".to_string();
                s.rescue_eta_secs = None;
            }
            // Closes the fetcher's DiskCachePrefillStarted bracket, like the
            // cold warmup's buffer-target row.
            if let Some(ring) = audit_ring {
                ring.push_parts(crate::audit_ring::RingRowParts {
                    severity: rs_core::audit::Severity::Info,
                    source: rs_core::audit::Source::Vps,
                    endpoint: Some(alias.to_string()),
                    action: rs_core::audit::Action::DiskCachePrefillReady,
                    detail: serde_json::json!({
                        "alias": alias,
                        "already_buffered": true,
                        "buffered_ms": buffered_ms,
                        "chunks": chunks,
                        "start_chunk_id": start_chunk_id,
                    }),
                });
            }
            Some(false)
        }
        Prebuffer::Stopped => Some(true),
        Prebuffer::NotReady => None,
    }
}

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
    kind: StartKind,
) -> bool {
    if kind == StartKind::MidRunAdd
        && let Some(stopped) = mid_run_add_prebuffered(
            fetcher,
            alias,
            start_chunk_id,
            delivery_delay_ms,
            stats,
            stop_rx,
            audit_ring,
        )
        .await
    {
        return stopped;
    }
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
    kind: StartKind,
    pusher: Option<P>,
) -> bool {
    if kind == StartKind::MidRunAdd
        && let Some(stopped) = mid_run_add_prebuffered(
            fetcher,
            alias,
            start_chunk_id,
            delivery_delay_ms,
            stats,
            stop_rx,
            audit_ring,
        )
        .await
    {
        return stopped;
    }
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
