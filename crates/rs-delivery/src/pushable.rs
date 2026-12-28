//! The `Pushable` RTMP-push abstraction.
//!
//! A minimal interface over `rs_rtmp_push::RtmpPusher` so the consumer's
//! normal-delivery push (`handle_rust_push`) AND the rescue push loop
//! (`rust_rescue_push`) can be driven by a recording mock in tests instead
//! of a concrete `RtmpPusher` that dials a real RTMP server.
//!
//! This trait used to live as `pub(super) trait Pushable` inside
//! `endpoint_task::consumer_helpers`. It was hoisted here (#239) so
//! `rust_rescue_push` — which sits OUTSIDE the `endpoint_task` module tree —
//! can be made generic over it and accept an injected recording pusher. The
//! existing `consumer_helpers::Pushable` name is preserved as a re-export so
//! the consumer-path code and its tests keep compiling unchanged.
//!
//! [`build_endpoint_pusher`] is the ONE place a live, rescue or warmup pusher
//! is built: one RTMP connection per output (#470).

use rs_ffmpeg::ServiceType;
use rs_rtmp_push::{FaultHook, PushError, PusherConfig, RtmpPusher};

use crate::endpoint_rtmp_url::build_rtmp_url;
use crate::endpoint_stats::Stats;

/// Minimal RTMP-push interface needed by the consumer push path and the
/// rescue push loop. Extracted as a trait so unit tests can substitute a
/// mock that records every pushed payload (proving rescue clip bytes are
/// actually pushed) without standing up a real RTMP server.
pub(crate) trait Pushable {
    fn push_flv_bytes(
        &mut self,
        data: &[u8],
    ) -> impl std::future::Future<Output = Result<(), PushError>> + Send;
    fn close(&mut self) -> impl std::future::Future<Output = ()> + Send;
    /// #424: end the publish for good without losing its tail (unpublish,
    /// wait for the queued bytes, close). `close` stays the reconnect hook.
    fn finish(&mut self) -> impl std::future::Future<Output = ()> + Send;
    fn reconnect_count(&self) -> u32;
    /// Current signed content-PTS A/V skew in ms (positive = audio behind
    /// video). Surfaced to per-endpoint telemetry (issue #257).
    fn av_skew_ms(&self) -> i64;
    /// Drain the absolute A/V invariant guard edges (#367) recorded by the
    /// pushes since the last call; the consumer audits each one. Required
    /// (no default): a pusher that silently returned nothing would make
    /// its violations invisible.
    fn take_av_invariant_events(&mut self) -> Vec<rs_rtmp_push::AvInvariantEvent>;
    /// #368: when the upstream last acknowledged our bytes on the current
    /// session (RTMP Acknowledgement), so the death row's
    /// `time_since_last_upstream_ack_ms` is measured. `None` = no ack seen.
    fn last_upstream_ack_at(&self) -> Option<std::time::Instant> {
        None
    }
    /// #424: first/last outgoing media ts of the last successful push, for
    /// the per-chunk push log. `None` = unknown (a mock) or nothing sent.
    fn last_wire_span(&self) -> Option<rs_rtmp_push::WireSpan> {
        None
    }
    /// #449: first/last outgoing media ts the LATEST push put on the wire,
    /// kept when that push failed or was cancelled (the death row's
    /// `first_ts` / `last_ts`). `None` = unknown (a mock) or nothing sent.
    fn attempt_wire_span(&self) -> Option<rs_rtmp_push::WireSpan> {
        None
    }
    /// #449: the ingest address (IP:port) the latest connect attempt dialled,
    /// kept after the session died (the death rows' `peer_addr`). `None` =
    /// unknown (a mock) or never dialled.
    fn peer_addr(&self) -> Option<std::net::SocketAddr> {
        None
    }
    /// #449: the ingest address of a session that connected since the last
    /// call, once, for the per-session connect log line.
    fn take_connected_peer(&mut self) -> Option<std::net::SocketAddr> {
        None
    }
    /// #437: the next payload does not continue the previous one (a chunk-id
    /// gap): start a new wire mapping so the content jump is a clean cut,
    /// never a wire-ts jump that pacing sleeps out. A mock ignores it.
    fn begin_new_mapping(&mut self) {}
    /// #455: whether this pusher still puts bytes on a wire. `false` only for
    /// an outage without the clip (`outage_silence`) whose publish ended: its
    /// "pushes" must not count as successful ones.
    fn sends(&self) -> bool {
        true
    }
    /// #455: whether viewers see the rescue clip this pusher is handed.
    fn shows_clip(&self) -> bool {
        true
    }
}

impl Pushable for RtmpPusher {
    async fn push_flv_bytes(&mut self, data: &[u8]) -> Result<(), PushError> {
        RtmpPusher::push_flv_bytes(self, data).await
    }

    async fn close(&mut self) {
        RtmpPusher::close(self).await
    }

    async fn finish(&mut self) {
        RtmpPusher::finish(self, rs_rtmp_push::FINISH_MAX_WAIT).await;
    }

    fn reconnect_count(&self) -> u32 {
        RtmpPusher::reconnect_count(self)
    }

    fn av_skew_ms(&self) -> i64 {
        RtmpPusher::av_skew_ms(self)
    }

    fn take_av_invariant_events(&mut self) -> Vec<rs_rtmp_push::AvInvariantEvent> {
        RtmpPusher::take_av_invariant_events(self)
    }

    fn last_upstream_ack_at(&self) -> Option<std::time::Instant> {
        RtmpPusher::last_upstream_ack_at(self)
    }

    fn last_wire_span(&self) -> Option<rs_rtmp_push::WireSpan> {
        RtmpPusher::last_wire_span(self)
    }

    fn attempt_wire_span(&self) -> Option<rs_rtmp_push::WireSpan> {
        RtmpPusher::attempt_wire_span(self)
    }

    fn peer_addr(&self) -> Option<std::net::SocketAddr> {
        RtmpPusher::peer_addr(self)
    }

    fn take_connected_peer(&mut self) -> Option<std::net::SocketAddr> {
        RtmpPusher::take_connected_peer(self)
    }

    fn begin_new_mapping(&mut self) {
        RtmpPusher::begin_new_mapping(self)
    }
}

/// #437: does the next payload continue the previous LIVE chunk?
///
/// Fed the S3 chunk id of every live chunk, once (a rescue / warmup clip
/// segment, a keepalive freeze and a re-send are no live chunks and leave the
/// last id alone). A chunk whose id is not the previous one + 1 is a gap: the
/// pusher must start a new wire mapping before it. It belongs to ONE pusher:
/// a freshly built pusher starts with a fresh one.
#[derive(Debug, Default)]
pub(crate) struct ChunkContinuity {
    last_live_id: Option<i64>,
}

impl ChunkContinuity {
    /// Tell `pusher` to start a new mapping when live chunk `chunk_id`, its
    /// next payload, does not continue the previous one.
    pub(crate) fn begin_chunk(&mut self, pusher: &mut impl Pushable, chunk_id: i64) {
        if self.is_gap(chunk_id) {
            pusher.begin_new_mapping();
        }
    }

    /// Record `chunk_id` as the next live chunk; `true` when it is a gap.
    fn is_gap(&mut self, chunk_id: i64) -> bool {
        let gap = self
            .last_live_id
            .is_some_and(|last| chunk_id != last.saturating_add(1));
        self.last_live_id = Some(chunk_id);
        gap
    }
}

/// Everything needed to build one endpoint's pusher.
/// No `Debug`: the stream key must not reach a log.
#[derive(Clone)]
pub struct PushTarget {
    pub alias: String,
    pub service_type: ServiceType,
    pub stream_key: String,
}

impl PushTarget {
    /// The target of endpoint `ep_cfg` (whose service type the caller parsed
    /// once).
    pub fn for_endpoint(ep_cfg: &crate::api::EndpointConfig, service_type: ServiceType) -> Self {
        Self {
            alias: ep_cfg.alias.clone(),
            service_type,
            stream_key: ep_cfg.stream_key.clone(),
        }
    }
}

/// THE one place a live, rescue or warmup pusher is built (#368). Nothing
/// connects here: the pusher dials on its first chunk. An endpoint of the
/// host's CI event gets its fault hook (#469).
pub(crate) async fn build_endpoint_pusher(target: &PushTarget, stats: &Stats) -> RtmpPusher {
    let fault_hook = stats.lock().await.fault_hook.clone();
    endpoint_pusher(target, fault_hook)
}

fn endpoint_pusher(target: &PushTarget, fault_hook: Option<FaultHook>) -> RtmpPusher {
    let mut pusher = RtmpPusher::new(
        build_rtmp_url(target.service_type, &target.stream_key),
        PusherConfig::default(),
    );
    if let Some(hook) = fault_hook {
        pusher.set_fault_hook(hook);
    }
    pusher
}

#[cfg(test)]
#[path = "pushable_tests.rs"]
mod tests;
