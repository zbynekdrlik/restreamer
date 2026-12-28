//! `EndpointHandle` — the owning handle for a spawned per-endpoint delivery
//! task. Extracted from `endpoint_task.rs` to keep that file under the
//! 1000-line file-size gate (CI `file-size` job). Included via `#[path]` as
//! `mod endpoint_handle` inside `endpoint_task.rs`, so `super::` reaches the
//! sibling `endpoint_loop` fn and the `FfmpegProcessFactory` re-export.
//! `EndpointHandle` is re-exported at the `endpoint_task` level so the
//! existing `crate::endpoint_task::EndpointHandle` (and `crate::EndpointHandle`
//! via main.rs) import paths keep resolving unchanged. Pure move — no logic
//! change.

use std::sync::Arc;

use tokio::sync::{Mutex, watch};
use tokio::task::JoinHandle;

use super::{
    BufferState, EndpointStats, FfmpegProcessFactory, Stats, endpoint_loop, initial_delivery_mode,
    initial_endpoint_stats,
};
use crate::api::EndpointConfig;
use crate::audit_ring::AuditRing;

pub struct EndpointHandle {
    task: JoinHandle<()>,
    stop_tx: watch::Sender<bool>,
    stats: Stats,
    start_chunk_id: i64,
    cfg: crate::api::EndpointConfig,
    /// Shared producer/consumer buffer state. Retained so `/api/status` can
    /// surface `producer_active` per endpoint (#284 disambiguation
    /// telemetry: rescue-gate state visible without log access).
    buffer_state: Arc<BufferState>,
}

impl EndpointHandle {
    /// Spawn an endpoint task backed by the shared per-event `DiskCache`.
    /// `disk_cache` is required: if construction failed at /api/init, the
    /// orchestrator already received a 500 and never reaches here.
    #[allow(clippy::too_many_arguments)]
    pub fn spawn(
        ep_cfg: EndpointConfig,
        start_chunk_id: i64,
        delivery_delay_ms: u64,
        rescue_video_url: Option<String>,
        audit_ring: Option<Arc<AuditRing>>,
        disk_cache: Arc<crate::disk_cache::DiskCache>,
        start_kind: crate::warmup_gate::StartKind,
    ) -> Self {
        let (stop_tx, stop_rx) = watch::channel(false);
        let initial_mode = initial_delivery_mode(
            rescue_video_url.is_some(),
            ep_cfg.is_fast,
            delivery_delay_ms,
        );
        let stats: Stats = Arc::new(Mutex::new(EndpointStats {
            // #469: the CI event's endpoints get a severable session.
            fault_hook: crate::ingest_fault::hook_for(&ep_cfg),
            ..initial_endpoint_stats(start_chunk_id, initial_mode)
        }));
        let buffer_state = Arc::new(BufferState {
            start_kind,
            outage_clip: ep_cfg.outage_clip.into(),
            refill_secs: crate::rescue::refill_secs(ep_cfg.is_fast),
            ..BufferState::with_source_end(disk_cache.source_end.clone())
        });
        // Fast endpoints skip the delay entirely.
        let effective_delay = if ep_cfg.is_fast { 0 } else { delivery_delay_ms };
        let window = disk_cache.window_chunks;
        let fetcher = crate::disk_cache_fetcher::DiskCacheFetcher::new(
            disk_cache,
            ep_cfg.alias.clone(),
            start_chunk_id,
            window,
            60,
            audit_ring.clone(),
        );
        tracing::info!(alias = %ep_cfg.alias, window, "DiskCacheFetcher wired");
        // Clone for the spawned task so the original survives for the
        // EndpointHandle's `cfg` field. `cfg` powers the `config()` accessor
        // used by api::update_start_handler when it tears down and respawns
        // this endpoint with a new start_chunk_id (#189).
        let cfg = ep_cfg.clone();
        let task = tokio::spawn(endpoint_loop(
            fetcher,
            FfmpegProcessFactory,
            ep_cfg,
            start_chunk_id,
            effective_delay,
            stop_rx,
            stats.clone(),
            rescue_video_url,
            Arc::clone(&buffer_state),
            audit_ring,
        ));
        Self {
            task,
            stop_tx,
            stats,
            start_chunk_id,
            cfg,
            buffer_state,
        }
    }

    /// #284: whether the producer is actively finding new chunks. `false`
    /// while the producer is stalled — the exact state that opens the
    /// consumer's rescue gate (`!producer_active`).
    pub fn producer_active(&self) -> bool {
        self.buffer_state
            .producer_active
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// #294/#295: the fast endpoint's current ratcheted read-delay target
    /// (seconds), or `None` for a non-fast endpoint / before the first
    /// producer fetch. Surfaced on the dashboard so a HELD ratcheted buffer
    /// renders healthy relative to its own target instead of tripping a stale
    /// absolute 8s ceiling (#295). 0 = unset -> `None`.
    ///
    /// #437: an operator target the producer has not adopted yet wins, so it
    /// shows at once, even while the producer (or an outage) still holds the
    /// old one.
    pub fn fast_delay_target_secs(&self) -> Option<u64> {
        use std::sync::atomic::Ordering::Relaxed;
        let pending = self.buffer_state.fast_delay_requested_secs.load(Relaxed);
        match pending {
            0 => match self.buffer_state.fast_delay_target_secs.load(Relaxed) {
                0 => None,
                v => Some(v),
            },
            v => Some(v),
        }
    }

    /// #437: the operator sets this fast endpoint's read-delay target live.
    /// Clamped to `[FAST_DELAY_FLOOR_SECS, FAST_DELAY_CEILING_SECS]`, shown
    /// at once on `/api/status` (a pending request wins there), and adopted
    /// by the producer on its next fetch (a respawned one too). Returns `(from,
    /// to)` for the audit row, or `None` for a non-fast endpoint (it has no
    /// read-delay target).
    pub fn request_fast_delay(&self, secs: u64) -> Option<(u64, u64)> {
        use std::sync::atomic::Ordering::Relaxed;
        if !self.cfg.is_fast {
            return None;
        }
        let to = secs.clamp(
            crate::fast_delay::FAST_DELAY_FLOOR_SECS,
            crate::fast_delay::FAST_DELAY_CEILING_SECS,
        );
        let from = self
            .fast_delay_target_secs()
            .unwrap_or(crate::fast_delay::FAST_DELAY_FLOOR_SECS);
        self.buffer_state
            .fast_delay_requested_secs
            .store(to, Relaxed);
        Some((from, to))
    }

    /// #455: whether the next outage shows the rescue clip or sends nothing.
    pub fn outage_clip(&self) -> bool {
        self.buffer_state
            .outage_clip
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// #455: choose what the next outage sends ([`Self::outage_clip`]). Kept in the config too, so a respawn (`update_start`) goes on with it.
    /// Returns the choice it replaces.
    pub fn set_outage_clip(&mut self, clip: bool) -> bool {
        self.buffer_state
            .outage_clip
            .store(clip, std::sync::atomic::Ordering::Relaxed);
        std::mem::replace(&mut self.cfg.outage_clip, clip)
    }

    pub fn start_chunk_id(&self) -> i64 {
        self.start_chunk_id
    }

    pub fn config(&self) -> &crate::api::EndpointConfig {
        &self.cfg
    }

    pub fn is_alive(&self) -> bool {
        !self.task.is_finished()
    }

    pub async fn stats(&self) -> EndpointStats {
        self.stats.lock().await.clone()
    }

    pub async fn stop(self) {
        let _ = self.stop_tx.send(true);
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), self.task).await;
    }

    /// Test-only: the shared stats handle, so a test can put state in it.
    #[cfg(test)]
    pub(crate) fn stats_for_test(&self) -> Stats {
        Arc::clone(&self.stats)
    }

    /// Test-only stub: creates a no-op EndpointHandle with the given start_chunk_id.
    /// Used by api_update_start_tests to seed AppState without a real DiskCache.
    #[cfg(test)]
    pub fn stub_for_test(start_chunk_id: i64) -> Self {
        let cfg = crate::api::EndpointConfig {
            alias: "stub".to_string(),
            service_type: "TEST_FILE".to_string(),
            stream_key: String::new(),
            is_fast: false,
            chunk_format: "flv".to_string(),
            start_chunk_id: None,
            pusher: Default::default(),
            fault_injection: false,
            outage_clip: true,
            rtmp_url: String::new(),
        };
        Self::stub_with_config_for_test(cfg, start_chunk_id)
    }

    /// Test-only stub carrying a caller-chosen config (#192: the TEST_FILE
    /// sink lifecycle keys off `config().service_type`, and the test-path
    /// `update_start` respawn must keep the endpoint's real config, exactly
    /// like the production respawn does).
    #[cfg(test)]
    pub fn stub_with_config_for_test(cfg: crate::api::EndpointConfig, start_chunk_id: i64) -> Self {
        let (stop_tx, _stop_rx) = watch::channel(false);
        let task = tokio::spawn(async {});
        let stats = Arc::new(Mutex::new(EndpointStats {
            fault_hook: crate::ingest_fault::hook_for(&cfg),
            ..crate::endpoint_stats::initial_endpoint_stats(start_chunk_id, "normal".to_string())
        }));
        Self {
            task,
            stop_tx,
            stats,
            start_chunk_id,
            cfg,
            buffer_state: Arc::new(BufferState::new()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn producer_active_reflects_shared_buffer_state() {
        let h = EndpointHandle::stub_for_test(1);
        assert!(
            h.producer_active(),
            "fresh BufferState defaults to producer_active=true"
        );
        h.buffer_state
            .producer_active
            .store(false, std::sync::atomic::Ordering::Relaxed);
        assert!(
            !h.producer_active(),
            "accessor must reflect the shared rescue-gate flag (#284)"
        );
    }

    struct NoS3;

    #[async_trait::async_trait]
    impl crate::disk_cache::S3Backend for NoS3 {
        async fn fetch(
            &self,
            _chunk_id: i64,
        ) -> Result<Option<crate::disk_cache::download_service::FetchedChunk>, String> {
            Ok(None)
        }
    }

    /// #445: `spawn` hands its start kind to the endpoint's buffer state,
    /// which the warmup reads (`/api/endpoints/add` spawns a `MidRunAdd`).
    #[tokio::test]
    async fn spawn_records_the_start_kind_in_the_buffer_state() {
        use crate::warmup_gate::StartKind;
        let tmp = tempfile::tempdir().unwrap();
        let cache = Arc::new(
            crate::disk_cache::DiskCache::new(
                crate::disk_cache::DiskCacheConfig {
                    cache_dir: tmp.path().to_path_buf(),
                    eviction_interval_secs: 3600,
                    ..Default::default()
                },
                Arc::new(NoS3),
                "evt".to_string(),
                None,
            )
            .await
            .unwrap(),
        );
        for kind in [StartKind::MidRunAdd, StartKind::EventStart] {
            let mut cfg = EndpointHandle::stub_for_test(1).cfg;
            // #455: and the outage choice of its config.
            let clip = kind == StartKind::EventStart;
            cfg.outage_clip = clip;
            let h = EndpointHandle::spawn(cfg, 1, 120_000, None, None, Arc::clone(&cache), kind);
            assert_eq!(h.buffer_state.start_kind, kind);
            assert_eq!(h.outage_clip(), clip);
            h.stop().await;
        }
    }

    /// #469: a spawned endpoint of the host's CI event (`fault_injection`)
    /// gets a severable session; no other endpoint does.
    #[tokio::test]
    async fn spawn_arms_the_fault_hook_only_for_a_fault_injection_endpoint() {
        let tmp = tempfile::tempdir().unwrap();
        let cache = Arc::new(
            crate::disk_cache::DiskCache::new(
                crate::disk_cache::DiskCacheConfig {
                    cache_dir: tmp.path().to_path_buf(),
                    eviction_interval_secs: 3600,
                    ..Default::default()
                },
                Arc::new(NoS3),
                "evt".to_string(),
                None,
            )
            .await
            .unwrap(),
        );
        for armed in [true, false] {
            let mut cfg = EndpointHandle::stub_for_test(1).cfg;
            cfg.fault_injection = armed;
            let h = EndpointHandle::spawn(
                cfg,
                1,
                120_000,
                None,
                None,
                Arc::clone(&cache),
                crate::warmup_gate::StartKind::EventStart,
            );
            assert_eq!(h.stats().await.fault_hook.is_some(), armed, "armed={armed}");
            h.stop().await;
        }
    }

    /// #467: a control output (`is_fast`) has no two-minute buffer to fill, so
    /// it does not wait two minutes for one after an outage.
    #[tokio::test]
    async fn spawn_gives_only_a_fast_output_the_short_return() {
        let tmp = tempfile::tempdir().unwrap();
        let cache = Arc::new(
            crate::disk_cache::DiskCache::new(
                crate::disk_cache::DiskCacheConfig {
                    cache_dir: tmp.path().to_path_buf(),
                    eviction_interval_secs: 3600,
                    ..Default::default()
                },
                Arc::new(NoS3),
                "evt".to_string(),
                None,
            )
            .await
            .unwrap(),
        );
        for (is_fast, secs) in [(true, 10), (false, 120)] {
            let mut cfg = EndpointHandle::stub_for_test(1).cfg;
            cfg.is_fast = is_fast;
            let kind = crate::warmup_gate::StartKind::EventStart;
            let h = EndpointHandle::spawn(cfg, 1, 120_000, None, None, Arc::clone(&cache), kind);
            assert_eq!(h.buffer_state.refill_secs, secs, "is_fast={is_fast}");
            h.stop().await;
        }
    }

    fn fast_stub() -> EndpointHandle {
        let mut cfg = EndpointHandle::stub_for_test(1).cfg;
        cfg.is_fast = true;
        EndpointHandle::stub_with_config_for_test(cfg, 1)
    }

    /// #437: the operator's live target is clamped, published at once and
    /// queued for the producer; a non-fast endpoint has none.
    #[tokio::test]
    async fn the_operator_target_is_clamped_published_and_queued() {
        use std::sync::atomic::Ordering::Relaxed;
        let h = fast_stub();
        assert_eq!(
            h.request_fast_delay(30),
            Some((5, 30)),
            "unset reads as the floor"
        );
        assert_eq!(h.fast_delay_target_secs(), Some(30));
        assert_eq!(h.buffer_state.fast_delay_requested_secs.load(Relaxed), 30);
        assert_eq!(
            h.request_fast_delay(1),
            Some((30, 5)),
            "clamped to the floor"
        );
        assert_eq!(
            h.request_fast_delay(500),
            Some((5, 120)),
            "clamped to the ceiling"
        );
        assert_eq!(h.buffer_state.fast_delay_requested_secs.load(Relaxed), 120);
        // The producer still publishes its old 9 s: the pending 120 wins.
        h.buffer_state.fast_delay_target_secs.store(9, Relaxed);
        assert_eq!(h.fast_delay_target_secs(), Some(120));
        // Adopted (request consumed): the published target shows.
        h.buffer_state.fast_delay_requested_secs.store(0, Relaxed);
        assert_eq!(h.fast_delay_target_secs(), Some(9));

        let normal = EndpointHandle::stub_for_test(1);
        assert_eq!(normal.request_fast_delay(30), None);
        assert_eq!(normal.fast_delay_target_secs(), None, "untouched");
        assert_eq!(
            normal.buffer_state.fast_delay_requested_secs.load(Relaxed),
            0
        );
    }
}
