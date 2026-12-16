//! #459 — the disk-cache prefetch walk of `DiskCacheFetcher`.
//!
//! Every chunk read starts a walk over `[id+1, id+window]` that asks the
//! `DownloadService` for the chunks not on disk yet. These tests run the REAL
//! `DiskCacheFetcher` + `DownloadService` + `ChunkRegistry` over mock S3
//! backends (the external network boundary only, per test-strictness):
//!
//! - `a_hung_chunk_does_not_hold_back_the_prefetch_of_later_chunks`: one GET
//!   that never ends must not stop the chunks after it from being cached.
//!   Pre-#459 the walk awaited each chunk in order, so a single stuck object
//!   held back the whole window for every endpoint (10.12., chunks 808/867).
//! - `the_walk_stops_at_the_live_edge`: a live-edge endpoint must not GET the
//!   ~60 not-yet-uploaded chunks of its window on every read. Pre-#459 it
//!   issued one 404 GET per missing chunk, one after another, every read.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use crate::disk_cache::download_service::FetchedChunk;
use crate::disk_cache::{ChunkAvailability, DiskCache, DiskCacheConfig, S3Backend};
use crate::disk_cache_fetcher::DiskCacheFetcher;
use crate::endpoint_task::ChunkFetcher;

/// Liveness bound for waiting on ONE expected event (a chunk landing, a GET
/// being issued). It only catches a hang; no assertion depends on the
/// latency (load-robust-tests).
const LIVENESS: Duration = Duration::from_secs(10);

/// GETs per chunk id, shared by the mock backends.
#[derive(Default)]
struct GetCounts(std::sync::Mutex<HashMap<i64, u32>>);

impl GetCounts {
    fn hit(&self, id: i64) {
        *self.0.lock().unwrap().entry(id).or_insert(0) += 1;
    }
    fn of(&self, id: i64) -> u32 {
        self.0.lock().unwrap().get(&id).copied().unwrap_or(0)
    }
    /// Total GETs for every id `>= from`.
    fn from(&self, from: i64) -> u32 {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|(id, _)| **id >= from)
            .map(|(_, n)| *n)
            .sum()
    }
}

fn chunk() -> FetchedChunk {
    FetchedChunk {
        data: vec![0u8; 64],
        duration_ms: 2000,
        host_emit_ts: None,
        s3_upload_complete_ts: None,
    }
}

/// Every chunk exists; the GET of `hung` never ends (the 10.12. stuck
/// object: headers, then nothing).
struct HungChunkBackend {
    hung: i64,
    gets: GetCounts,
}

#[async_trait::async_trait]
impl S3Backend for HungChunkBackend {
    async fn fetch(&self, chunk_id: i64) -> Result<Option<FetchedChunk>, String> {
        self.gets.hit(chunk_id);
        if chunk_id == self.hung {
            std::future::pending::<()>().await;
        }
        Ok(Some(chunk()))
    }
}

/// Chunks `<= edge` exist; everything after the live edge is a clean 404.
struct LiveEdgeBackend {
    edge: i64,
    gets: GetCounts,
}

#[async_trait::async_trait]
impl S3Backend for LiveEdgeBackend {
    async fn fetch(&self, chunk_id: i64) -> Result<Option<FetchedChunk>, String> {
        self.gets.hit(chunk_id);
        if chunk_id <= self.edge {
            Ok(Some(chunk()))
        } else {
            Ok(None)
        }
    }
}

async fn cache(
    backend: Arc<dyn S3Backend>,
    tmp: &tempfile::TempDir,
    window: i64,
) -> Arc<DiskCache> {
    let cfg = DiskCacheConfig {
        cache_dir: tmp.path().to_path_buf(),
        window_chunks: window,
        s3_ingress_cap_mbit: 10_000,  // never bandwidth-limited in tests
        eviction_interval_secs: 3600, // keep the sweeper quiet
        read_stall_timeout_secs: 60,
        download_queue_capacity: 200,
    };
    Arc::new(
        DiskCache::new(cfg, backend, "prefetch-evt".to_string(), None)
            .await
            .expect("DiskCache::new"),
    )
}

fn is_available(cache: &DiskCache, id: i64) -> bool {
    matches!(
        cache.registry.peek(id),
        Some(ChunkAvailability::Available { .. })
    )
}

/// Polls `cond` until it holds; panics with `what` after `LIVENESS`.
async fn wait_until(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + LIVENESS;
    while !cond() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{what}: not reached within the {LIVENESS:?} liveness bound"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn a_hung_chunk_does_not_hold_back_the_prefetch_of_later_chunks() {
    let tmp = tempfile::tempdir().unwrap();
    let backend = Arc::new(HungChunkBackend {
        hung: 3,
        gets: GetCounts::default(),
    });
    let cache = cache(backend.clone(), &tmp, 6).await;
    let fetcher = DiskCacheFetcher::new(Arc::clone(&cache), "buffered".into(), 1, 6, 60, None);

    let first = fetcher
        .fetch_chunk_with_meta(1)
        .await
        .expect("chunk 1 reads");
    assert!(first.is_some(), "chunk 1 exists");

    // The walk from chunk 1 covers 2..=7. Chunk 3 never arrives; the chunks
    // after it must be cached anyway.
    wait_until("chunks 4..=7 cached past the hung chunk 3", || {
        (4..=7).all(|id| is_available(&cache, id))
    })
    .await;
    assert!(
        is_available(&cache, 2),
        "chunk 2 (before the hung one) is cached too"
    );
    assert_eq!(
        cache.registry.peek(3),
        Some(ChunkAvailability::InFlight),
        "the hung chunk stays in flight; its GET is still running"
    );
    assert_eq!(
        backend.gets.of(3),
        1,
        "one GET for the hung chunk, no pile-up"
    );
}

#[tokio::test]
async fn the_walk_stops_at_the_live_edge() {
    const EDGE: i64 = 10;
    const WINDOW: i64 = 60;
    const READS: u32 = 5;

    let tmp = tempfile::tempdir().unwrap();
    let backend = Arc::new(LiveEdgeBackend {
        edge: EDGE,
        gets: GetCounts::default(),
    });
    let cache = cache(backend.clone(), &tmp, WINDOW).await;
    let fetcher = DiskCacheFetcher::new(Arc::clone(&cache), "fast".into(), EDGE, WINDOW, 60, None);

    // Settled after read `n`: the walk of read `n` has probed the first
    // missing chunk (EDGE + 1) and no GET of the window is still running.
    let settled = |n: u32| {
        backend.gets.of(EDGE + 1) >= n
            && cache.registry.peek(EDGE + 1) == Some(ChunkAvailability::NotFound)
            && (EDGE + 1..=EDGE + WINDOW)
                .all(|id| cache.registry.peek(id) != Some(ChunkAvailability::InFlight))
    };

    let got = fetcher
        .fetch_chunk_with_meta(EDGE)
        .await
        .expect("edge read");
    assert!(got.is_some(), "the live-edge chunk exists");
    wait_until("first walk settled", || settled(1)).await;
    let beyond_after_first = backend.gets.from(EDGE + 2);

    for n in 2..=READS {
        let got = fetcher
            .fetch_chunk_with_meta(EDGE)
            .await
            .expect("edge read");
        assert!(got.is_some(), "the live-edge chunk exists");
        wait_until("walk settled", || settled(n)).await;
    }

    let beyond = backend.gets.from(EDGE + 2);
    assert!(
        beyond_after_first <= 8,
        "the first walk may probe at most a capped batch of unknown chunks, \
         got {beyond_after_first} GETs past chunk {}",
        EDGE + 1
    );
    assert_eq!(
        beyond,
        beyond_after_first,
        "once chunk {} is known to be missing, later walks must stop there \
         instead of GETting the rest of the window",
        EDGE + 1
    );
    assert!(
        backend.gets.of(EDGE + 1) >= READS,
        "every walk re-probes the live edge"
    );
}

#[test]
fn walk_step_skips_cached_and_running_chunks_and_stops_at_a_404() {
    use crate::disk_cache_fetcher::{WalkStep, walk_step};
    assert_eq!(
        walk_step(Some(&ChunkAvailability::Available { size_bytes: 1 })),
        WalkStep::Skip
    );
    assert_eq!(
        walk_step(Some(&ChunkAvailability::InFlight)),
        WalkStep::Skip
    );
    assert_eq!(walk_step(None), WalkStep::Kick);
    assert_eq!(
        walk_step(Some(&ChunkAvailability::Failed {
            error: "503".into()
        })),
        WalkStep::Kick
    );
    assert_eq!(walk_step(Some(&ChunkAvailability::Evicted)), WalkStep::Kick);
    assert_eq!(
        walk_step(Some(&ChunkAvailability::NotFound)),
        WalkStep::KickAndStop
    );
}

/// One walk starts exactly `PREFETCH_KICKS_PER_WALK` fetches when the whole
/// window is unknown, and exactly the chunks up to the first known 404.
#[tokio::test]
async fn one_walk_starts_a_capped_batch_and_ends_at_the_first_404() {
    use crate::disk_cache_fetcher::{PREFETCH_KICKS_PER_WALK, prefetch_walk};

    let tmp = tempfile::tempdir().unwrap();
    let backend = Arc::new(HungChunkBackend {
        hung: i64::MAX,
        gets: GetCounts::default(),
    });
    let cache = cache(backend.clone(), &tmp, 30).await;
    let svc = &cache.download_service;

    // An unknown window: the cap ends the walk.
    let kicks = prefetch_walk(svc, &cache.registry, 100, 30).await;
    assert_eq!(kicks, PREFETCH_KICKS_PER_WALK);
    wait_until("the capped batch is fetched", || {
        (101..=108).all(|id| is_available(&cache, id))
    })
    .await;
    assert_eq!(
        backend.gets.from(109),
        0,
        "nothing past the capped batch is asked for"
    );

    // A known 404 three chunks in: the walk starts 2 missing ones + the probe.
    cache.registry.mark_not_found(203);
    let kicks = prefetch_walk(svc, &cache.registry, 200, 30).await;
    assert_eq!(kicks, 3, "201, 202, and the 404 probe of 203");
    wait_until("201..=203 fetched", || {
        (201..=203).all(|id| backend.gets.of(id) == 1)
    })
    .await;
    assert_eq!(backend.gets.from(204), 0, "the walk ends at the 404");

    // Chunks already cached are skipped and do not count toward the cap.
    let kicks = prefetch_walk(svc, &cache.registry, 100, 9).await;
    assert_eq!(kicks, 1, "101..=108 are cached, only 109 is started");
}
