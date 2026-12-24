//! #445: a mid-run add whose delay is already buffered goes straight to
//! content: no warmup clip, no warmup mode, one probe per buffered chunk.

use super::*;
use crate::api::EndpointConfig;
use crate::audit_ring::AuditRing;
use crate::endpoint_task::{EndpointStats, Stats};
use rs_core::models::PusherKind;
use rs_rtmp_push::PushError;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::{Mutex, watch};

type Log = Arc<std::sync::Mutex<Vec<&'static str>>>;

/// Records every push / close / finish of the warmup clip's pusher.
struct Rec {
    log: Log,
}

impl crate::pushable::Pushable for Rec {
    async fn push_flv_bytes(&mut self, _data: &[u8]) -> Result<(), PushError> {
        self.log.lock().unwrap().push("push");
        tokio::time::sleep(Duration::from_millis(400)).await;
        Ok(())
    }

    async fn close(&mut self) {
        self.log.lock().unwrap().push("close");
    }

    async fn finish(&mut self) {
        self.log.lock().unwrap().push("finish");
    }

    fn reconnect_count(&self) -> u32 {
        0
    }

    fn av_skew_ms(&self) -> i64 {
        0
    }

    fn take_av_invariant_events(&mut self) -> Vec<rs_rtmp_push::AvInvariantEvent> {
        Vec::new()
    }
}

/// Chunks `>= first` exist; chunk `first + k` appears on S3 only once
/// `k * 2 s - ahead_ms` of (virtual) time has passed, i.e. `ahead_ms` of
/// content is already there at t=0. Every probe is counted.
struct Fetcher {
    first: i64,
    ahead_ms: u64,
    t0: tokio::time::Instant,
    probes: AtomicU64,
}

impl Fetcher {
    fn new(first: i64, ahead_ms: u64) -> Self {
        Self {
            first,
            ahead_ms,
            t0: tokio::time::Instant::now(),
            probes: AtomicU64::new(0),
        }
    }
}

impl ChunkFetcher for Fetcher {
    async fn fetch_chunk_with_meta(
        &self,
        _chunk_id: i64,
    ) -> Result<Option<(Vec<u8>, i64)>, String> {
        unreachable!("the warmup only probes durations")
    }

    async fn chunk_duration_ms(&self, chunk_id: i64) -> Result<Option<i64>, String> {
        self.probes.fetch_add(1, Ordering::SeqCst);
        if chunk_id < self.first {
            return Ok(None);
        }
        let k = (chunk_id - self.first) as u64;
        let appears_at_ms = (k * 2000).saturating_sub(self.ahead_ms);
        if self.t0.elapsed().as_millis() as u64 >= appears_at_ms {
            Ok(Some(2000))
        } else {
            Ok(None)
        }
    }
}

fn cfg(alias: &str) -> EndpointConfig {
    EndpointConfig {
        alias: alias.to_string(),
        service_type: "YT_RTMP".to_string(),
        stream_key: "test-key".to_string(),
        is_fast: false,
        chunk_format: "flv".to_string(),
        start_chunk_id: None,
        pusher: PusherKind::Rust,
        youtube_backup_ingest: false,
        fault_injection: false,
        outage_clip: true,
        rtmp_url: String::new(),
    }
}

struct Outcome {
    stopped: bool,
    log: Vec<&'static str>,
    stats: EndpointStats,
    ring: Arc<AuditRing>,
    probes: u64,
}

/// Aborts the test process after 30 s of REAL time: a mutant that makes the
/// probe loop spin stops the paused clock, so a virtual-time bound would
/// never fire (mutation-killable-code.md).
fn watchdog() -> std::sync::mpsc::Sender<()> {
    let (tx, rx) = std::sync::mpsc::channel::<()>();
    std::thread::spawn(move || {
        if rx.recv_timeout(Duration::from_secs(30))
            == Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        {
            eprintln!("warmup_gate test still running after 30 s of real time -- aborting");
            std::process::abort();
        }
    });
    tx
}

async fn run(kind: StartKind, ahead_ms: u64) -> Outcome {
    let _wd = watchdog();
    let fetcher = Fetcher::new(100, ahead_ms);
    let log: Log = Arc::default();
    let stats: Stats = Arc::new(Mutex::new(EndpointStats::default()));
    let ring = AuditRing::new(64);
    let (_stop_tx, mut stop_rx) = watch::channel(false);
    let stopped = tokio::time::timeout(
        Duration::from_secs(600),
        run_warmup_with_pusher(
            &fetcher,
            "added mid-run",
            &cfg("added mid-run"),
            100,
            120_000,
            &stats,
            &mut stop_rx,
            Some(&ring),
            kind,
            Some(Rec {
                log: Arc::clone(&log),
            }),
        ),
    )
    .await
    .expect("the warmup ends within the bound");
    let stats = stats.lock().await.clone();
    let log = log.lock().unwrap().clone();
    Outcome {
        stopped,
        log,
        stats,
        ring,
        probes: fetcher.probes.load(Ordering::SeqCst),
    }
}

fn prefill_ready_rows(ring: &AuditRing) -> Vec<serde_json::Value> {
    ring.since(0)
        .0
        .into_iter()
        .filter(|r| r.action == rs_core::audit::Action::DiskCachePrefillReady)
        .map(|r| r.detail)
        .collect()
}

/// The 2.12. shape: the delay (120 s = 60 chunks) is already on S3 when the
/// endpoint is added. No clip is published, the dashboard never shows the
/// warmup, and the buffer is verified with one probe per chunk.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_mid_run_add_with_the_delay_buffered_goes_straight_to_content() {
    let start = tokio::time::Instant::now();
    let out = run(StartKind::MidRunAdd, 200_000).await;

    assert!(!out.stopped);
    assert!(
        out.log.is_empty(),
        "no warmup clip may be published for an already-buffered add: {:?}",
        out.log
    );
    assert_eq!(out.stats.delivery_mode, "normal");
    assert_eq!(out.stats.rescue_eta_secs, None);
    assert_eq!(out.probes, 60, "one probe per buffered chunk, no more");
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "no wait for new chunks: {:?}",
        start.elapsed()
    );
    let rows = prefill_ready_rows(&out.ring);
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["already_buffered"], true, "{rows:?}");
    assert_eq!(rows[0]["buffered_ms"], 120_000, "{rows:?}");
}

/// A mid-run add whose delay is NOT buffered yet (only 20 s ahead) keeps the
/// cold warmup: the clip plays until the delay has accumulated.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_mid_run_add_without_the_buffer_keeps_the_cold_warmup() {
    let out = run(StartKind::MidRunAdd, 20_000).await;

    assert!(!out.stopped);
    assert!(out.log.contains(&"push"), "{:?}", out.log);
    assert!(out.log.contains(&"finish"), "{:?}", out.log);
    assert_eq!(out.stats.delivery_mode, "normal");
    let rows = prefill_ready_rows(&out.ring);
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_ne!(rows[0]["already_buffered"], true, "{rows:?}");
}

/// An event start is unchanged: the clip runs even when chunks exist.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn an_event_start_keeps_the_warmup_clip() {
    let out = run(StartKind::EventStart, 200_000).await;

    assert!(!out.stopped);
    assert!(out.log.contains(&"finish"), "{:?}", out.log);
}

/// The buffer check reports how many chunks from the start chunk it took to
/// cover the delay (the `chunks` of the prefill-ready row).
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn the_buffer_check_counts_the_chunks_that_cover_the_delay() {
    let _wd = watchdog();
    let fetcher = Fetcher::new(100, 200_000);
    let (_stop_tx, stop_rx) = watch::channel(false);
    let found = probe_prebuffer(&fetcher, "a", 100, 6_000, &stop_rx).await;
    assert_eq!(
        found,
        Prebuffer::Ready {
            buffered_ms: 6_000,
            chunks: 3
        }
    );
    assert_eq!(fetcher.probes.load(Ordering::SeqCst), 3);
    let one = probe_prebuffer(&fetcher, "a", 100, 2_000, &stop_rx).await;
    assert_eq!(
        one,
        Prebuffer::Ready {
            buffered_ms: 2_000,
            chunks: 1
        }
    );
}
