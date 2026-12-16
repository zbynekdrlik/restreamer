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

/// Reads `id` (each read starts a prefetch walk) until `cond` holds; panics
/// with `what` after `LIVENESS`. The chunk must exist.
async fn read_until(
    fetcher: &DiskCacheFetcher,
    id: i64,
    what: &str,
    mut cond: impl FnMut() -> bool,
) {
    let deadline = tokio::time::Instant::now() + LIVENESS;
    loop {
        let got = fetcher.fetch_chunk_with_meta(id).await.expect("read");
        assert!(got.is_some(), "chunk {id} exists");
        if cond() {
            return;
        }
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

    // Every read starts a walk over 2..=7 (as an output re-reading its
    // position would). Chunk 3 never arrives; the chunks after it must be
    // cached anyway. A walk may start only a capped batch of fetches, so the
    // window can take more than one read.
    read_until(
        &fetcher,
        1,
        "chunks 4..=7 cached past the hung chunk 3",
        || (4..=7).all(|id| is_available(&cache, id)),
    )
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

/// Chunks `<= edge` exist except `hole`, which is a clean 404 (an upload
/// still retrying, or lost); everything after the live edge is a 404 too.
struct HoleBackend {
    edge: i64,
    hole: i64,
    gets: GetCounts,
}

#[async_trait::async_trait]
impl S3Backend for HoleBackend {
    async fn fetch(&self, chunk_id: i64) -> Result<Option<FetchedChunk>, String> {
        self.gets.hit(chunk_id);
        if chunk_id <= self.edge && chunk_id != self.hole {
            Ok(Some(chunk()))
        } else {
            Ok(None)
        }
    }
}

/// Review of #459: a 404 BELOW a chunk known to be on S3 is a hole, not the
/// live edge. The walk must prefetch the chunks after it, or a buffered
/// output keeps no cushion past the hole until it reads past it.
#[tokio::test]
async fn a_404_hole_below_the_known_edge_does_not_stop_the_prefetch() {
    const EDGE: i64 = 10;
    const HOLE: i64 = 5;

    let tmp = tempfile::tempdir().unwrap();
    let backend = Arc::new(HoleBackend {
        edge: EDGE,
        hole: HOLE,
        gets: GetCounts::default(),
    });
    let cache = cache(backend.clone(), &tmp, 10).await;
    // The live-edge output has read chunk 10, so it is known to exist.
    let live = DiskCacheFetcher::new(Arc::clone(&cache), "fast".into(), EDGE, 10, 60, None);
    let got = live.fetch_chunk_with_meta(EDGE).await.expect("edge read");
    assert!(got.is_some(), "the live-edge chunk exists");
    // An earlier probe already found the hole missing.
    cache.registry.mark_not_found(HOLE);

    let buffered = DiskCacheFetcher::new(Arc::clone(&cache), "buffered".into(), 1, 10, 60, None);
    read_until(&buffered, 1, "chunks 6..=9 cached past the hole", || {
        (HOLE + 1..EDGE).all(|id| is_available(&cache, id))
    })
    .await;
    assert!(
        (2..HOLE).all(|id| is_available(&cache, id)),
        "the chunks before the hole are cached too"
    );
}

/// Chunk `1` and `demand` exist; every other GET never ends (an S3 outage).
struct OutageBackend {
    demand: i64,
    gets: GetCounts,
}

#[async_trait::async_trait]
impl S3Backend for OutageBackend {
    async fn fetch(&self, chunk_id: i64) -> Result<Option<FetchedChunk>, String> {
        self.gets.hit(chunk_id);
        if chunk_id != 1 && chunk_id != self.demand {
            std::future::pending::<()>().await;
        }
        Ok(Some(chunk()))
    }
}

/// Review of #459: in an S3 outage the prefetch walks of buffered outputs
/// must not take every GET permit. The live-edge output has no cushion; its
/// own fetch must start at once, not queue behind a window of stuck
/// prefetch GETs.
#[tokio::test]
async fn prefetch_in_an_outage_leaves_get_permits_for_an_outputs_own_fetch() {
    const DEMAND: i64 = 50;
    // Half of the event's 8 GET permits (`disk_cache::MAX_CONCURRENT_GETS`).
    const PREFETCH_SHARE: usize = 4;

    let tmp = tempfile::tempdir().unwrap();
    let backend = Arc::new(OutageBackend {
        demand: DEMAND,
        gets: GetCounts::default(),
    });
    let cache = cache(backend.clone(), &tmp, 20).await;
    let buffered = DiskCacheFetcher::new(Arc::clone(&cache), "buffered".into(), 1, 20, 60, None);

    // A buffered output keeps reading its cached chunk; every read walks
    // the window 2..=21, whose GETs all hang.
    for _ in 0..10 {
        let got = buffered.fetch_chunk_with_meta(1).await.expect("read");
        assert!(got.is_some(), "chunk 1 is cached");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let stuck = (2..=21).filter(|id| backend.gets.of(*id) > 0).count();
    assert!(
        stuck <= PREFETCH_SHARE,
        "prefetch started {stuck} GETs that hang; at most {PREFETCH_SHARE} may run"
    );

    // The live-edge output's own fetch must get a permit and finish.
    tokio::time::timeout(LIVENESS, cache.download_service.request_chunk(DEMAND))
        .await
        .expect("an output's own fetch must not wait behind stuck prefetch GETs");
    assert!(is_available(&cache, DEMAND), "the demanded chunk is cached");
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
fn walk_step_skips_cached_and_running_chunks_and_stops_at_the_edge() {
    use crate::disk_cache_fetcher::{WalkStep, walk_step};
    for below in [false, true] {
        assert_eq!(
            walk_step(Some(&ChunkAvailability::Available { size_bytes: 1 }), below),
            WalkStep::Skip
        );
        assert_eq!(
            walk_step(Some(&ChunkAvailability::InFlight), below),
            WalkStep::Skip
        );
        assert_eq!(walk_step(None, below), WalkStep::Kick);
        assert_eq!(
            walk_step(
                Some(&ChunkAvailability::Failed {
                    error: "503".into()
                }),
                below
            ),
            WalkStep::Kick
        );
        assert_eq!(
            walk_step(Some(&ChunkAvailability::Evicted), below),
            WalkStep::Kick
        );
    }
    assert_eq!(
        walk_step(Some(&ChunkAvailability::NotFound), false),
        WalkStep::KickAndStop,
        "a 404 with no higher chunk known is the live edge"
    );
    assert_eq!(
        walk_step(Some(&ChunkAvailability::NotFound), true),
        WalkStep::Kick,
        "a 404 below a known chunk is a hole"
    );
}

#[test]
fn below_is_strict_and_false_with_no_known_chunk() {
    use crate::disk_cache_fetcher::below;
    assert!(below(9, Some(10)));
    assert!(!below(10, Some(10)), "the known chunk itself is not below");
    assert!(!below(11, Some(10)));
    assert!(!below(9, None), "no known chunk: nothing is below");
}

/// Waits until no chunk in `ids` has a fetch running.
async fn wait_idle(cache: &DiskCache, ids: std::ops::RangeInclusive<i64>) {
    wait_until("the started fetches end", || {
        ids.clone()
            .all(|id| cache.registry.peek(id) != Some(ChunkAvailability::InFlight))
    })
    .await;
}

/// One walk starts at most `PREFETCH_MAX_IN_FLIGHT` fetches, stops at a
/// 404 above every known chunk, and walks on past a 404 hole below one.
#[tokio::test]
async fn one_walk_is_capped_stops_at_the_edge_and_passes_a_hole() {
    use crate::disk_cache_fetcher::{PREFETCH_MAX_IN_FLIGHT, prefetch_walk};
    assert_eq!(PREFETCH_MAX_IN_FLIGHT, 4, "half of the 8 GET permits");

    let tmp = tempfile::tempdir().unwrap();
    let backend = Arc::new(HungChunkBackend {
        hung: i64::MAX,
        gets: GetCounts::default(),
    });
    let cache = cache(backend.clone(), &tmp, 30).await;
    let svc = &cache.download_service;

    // An unknown window: the cap ends the walk.
    let kicks = prefetch_walk(svc, &cache.registry, 100, 30).await;
    assert_eq!(kicks, PREFETCH_MAX_IN_FLIGHT);
    wait_until("the capped batch is fetched", || {
        (101..=104).all(|id| is_available(&cache, id))
    })
    .await;
    assert_eq!(
        backend.gets.from(105),
        0,
        "nothing past the capped batch is asked for"
    );

    // Cached chunks are skipped: the next walk starts the next batch.
    let kicks = prefetch_walk(svc, &cache.registry, 100, 30).await;
    assert_eq!(kicks, PREFETCH_MAX_IN_FLIGHT, "105..=108");
    wait_idle(&cache, 105..=108).await;
    assert_eq!(backend.gets.of(105), 1);
    assert_eq!(backend.gets.from(109), 0);

    // A 404 above every known chunk (108) is the edge: 2 missing + the probe.
    cache.registry.mark_not_found(203);
    let kicks = prefetch_walk(svc, &cache.registry, 200, 30).await;
    assert_eq!(kicks, 3, "201, 202, and the 404 probe of 203");
    wait_idle(&cache, 201..=203).await;
    assert_eq!(backend.gets.of(203), 1, "the edge is probed again");
    assert_eq!(backend.gets.from(204), 0, "the walk ends at the edge");

    // A 404 below a known chunk (310) is a hole: the walk goes on past it.
    for id in [301, 302, 303, 310] {
        cache.registry.mark_available(id, 64);
    }
    cache.registry.mark_not_found(304);
    let kicks = prefetch_walk(svc, &cache.registry, 300, 9).await;
    assert_eq!(kicks, 4, "the hole 304, then 305..=307 up to the cap");
    wait_idle(&cache, 304..=309).await;
    assert_eq!(backend.gets.of(304), 1, "the hole is fetched again");
    assert_eq!(backend.gets.of(307), 1, "the walk passed the hole");
    assert_eq!(backend.gets.of(308), 0, "the cap ended the walk");
}

/// The cap counts every running fetch event-wide; a chunk already running
/// is never refused, and an output's own (uncapped) kick always starts.
#[tokio::test]
async fn the_prefetch_kick_is_refused_only_when_the_cap_is_full() {
    const DEMAND: i64 = 50;
    let tmp = tempfile::tempdir().unwrap();
    let backend = Arc::new(OutageBackend {
        demand: DEMAND,
        gets: GetCounts::default(),
    });
    let cache = cache(backend.clone(), &tmp, 20).await;
    let svc = &cache.download_service;

    for id in 2..=4 {
        assert!(svc.kick_chunk_if_room(id, 4).await, "room for chunk {id}");
    }
    assert!(svc.kick_chunk_if_room(5, 4).await, "the 4th fetch fits");
    assert!(
        !svc.kick_chunk_if_room(6, 4).await,
        "a 5th fetch is refused while 4 run"
    );
    assert!(
        svc.kick_chunk_if_room(2, 4).await,
        "a chunk already running is never refused"
    );
    assert!(
        svc.kick_chunk(DEMAND).await.is_some(),
        "an uncapped kick starts"
    );
    wait_until("the demanded chunk is cached", || {
        is_available(&cache, DEMAND)
    })
    .await;
    assert_eq!(backend.gets.of(6), 0, "the refused chunk was not fetched");
}
