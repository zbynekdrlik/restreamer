//! The keepalive freeze push and the retry of a failed freeze or rescue clip
//! push (#467, #470).
//!
//! Before #467 the escalation tick (every second once its deadline passed, a
//! trickling producer) cut the freeze push and started it again. Now a freeze
//! push runs to its end across the ticks; only a real chunk, a stop, the
//! source end or an escalation cuts it. A failed push is retried after a
//! short backoff, a hung one fails at the write timeout.
//!
//! Virtual time (`start_paused`).

use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::sync::atomic::Ordering;
use std::time::Duration;

use rs_rtmp_push::PushError;
use tokio::sync::{Mutex, mpsc, watch};

use super::super::consumer_helpers::Pushable;
use super::super::{KeepaliveOutcome, keepalive_until_chunk};
use crate::buffer_state::BufferState;
use crate::endpoint_stats::{EndpointStats, Stats};
use crate::endpoint_task::PrefetchedChunk;

#[derive(Debug, Clone, PartialEq, Eq)]
enum Ev {
    /// A push started, with its payload.
    Push(Vec<u8>),
    /// `close`: the session is dropped (a reconnect follows).
    Close,
}

/// A pusher whose every push takes `push_time` (a freeze longer than the
/// escalation poll) and plays back `results` (Ok once empty).
struct Slow {
    log: Arc<StdMutex<Vec<Ev>>>,
    push_time: Duration,
    results: Vec<Result<(), PushError>>,
}

impl Pushable for Slow {
    async fn push_flv_bytes(&mut self, data: &[u8]) -> Result<(), PushError> {
        self.log.lock().unwrap().push(Ev::Push(data.to_vec()));
        tokio::time::sleep(self.push_time).await;
        if self.results.is_empty() {
            Ok(())
        } else {
            self.results.remove(0)
        }
    }
    async fn close(&mut self) {
        self.log.lock().unwrap().push(Ev::Close);
    }
    fn reconnect_count(&self) -> u32 {
        0
    }
    fn av_skew_ms(&self) -> i64 {
        0
    }
    async fn finish(&mut self) {}
    fn take_av_invariant_events(&mut self) -> Vec<rs_rtmp_push::AvInvariantEvent> {
        Vec::new()
    }
}

/// Aborts the test process when a test runs 30 s of REAL time: a mutant
/// that spins stalls the paused clock (mutation-killable-code.md).
struct Watchdog(#[allow(dead_code)] std::sync::mpsc::Sender<()>);

fn watchdog() -> Watchdog {
    let (tx, rx) = std::sync::mpsc::channel::<()>();
    std::thread::spawn(move || {
        if rx.recv_timeout(Duration::from_secs(30))
            == Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        {
            eprintln!("keepalive freeze test still running after 30 s of real time -- aborting");
            std::process::abort();
        }
    });
    Watchdog(tx)
}

const FREEZE: [u8; 3] = [7, 7, 7];

/// Run the bridge of a trickling producer (never escalates; the deadline
/// passes after 1 s, then the tick fires every second) with `pusher`, and
/// hand it a real chunk after `chunk_after`.
async fn bridge<P: Pushable + Send + 'static>(
    pusher: P,
    chunk_after: Duration,
) -> KeepaliveOutcome {
    bridge_in(pusher, chunk_after, Arc::new(BufferState::new())).await
}

/// `bridge` on the buffer state `bs` (it records the producer's gap).
async fn bridge_in<P: Pushable + Send + 'static>(
    pusher: P,
    chunk_after: Duration,
    bs: Arc<BufferState>,
) -> KeepaliveOutcome {
    let mut pusher = pusher;
    let (tx, mut rx) = mpsc::channel::<PrefetchedChunk>(4);
    let (_stop_tx, mut stop_rx) = watch::channel(false);
    let stats: Stats = Arc::new(Mutex::new(EndpointStats::default()));
    bs.producer_active.store(true, Ordering::Relaxed);
    let last: Option<Arc<Vec<u8>>> = Some(Arc::new(FREEZE.to_vec()));
    let task = tokio::spawn(async move {
        keepalive_until_chunk(
            &mut pusher,
            &mut rx,
            &last,
            "ep",
            &None,
            &mut stop_rx,
            &stats,
            &bs,
            3,
            Duration::from_secs(1),
        )
        .await
    });
    tokio::time::sleep(chunk_after).await;
    tx.send(PrefetchedChunk {
        chunk_id: 4,
        data: vec![4],
        duration_ms: 2_000,
    })
    .await
    .expect("the bridge takes the chunk");
    tokio::time::timeout(Duration::from_secs(60), task)
        .await
        .expect("the bridge ends with the chunk")
        .expect("the bridge task")
}

#[tokio::test(start_paused = true)]
async fn a_freeze_push_runs_to_its_end_across_the_escalation_ticks() {
    let _wd = watchdog();
    let log = Arc::new(StdMutex::new(Vec::new()));
    let pusher = Slow {
        log: Arc::clone(&log),
        push_time: Duration::from_millis(2_500),
        results: Vec::new(),
    };

    // Pushes start at 0, 2.5 and 5 s; ticks at 1, 2, ... 6 s; the chunk at 6 s.
    let outcome = bridge(pusher, Duration::from_secs(6)).await;

    assert!(matches!(outcome, KeepaliveOutcome::Chunk(c) if c.chunk_id == 4));
    let freeze = FREEZE.to_vec();
    assert_eq!(
        *log.lock().unwrap(),
        vec![
            Ev::Push(freeze.clone()),
            Ev::Push(freeze.clone()),
            Ev::Push(freeze),
        ],
        "one push per freeze, never a restart per tick; the chunk cuts the \
         third push"
    );
}

fn broken_pipe() -> PushError {
    PushError::RemoteClosed(std::io::Error::from(std::io::ErrorKind::BrokenPipe))
}

#[tokio::test(start_paused = true)]
async fn a_failed_freeze_push_is_retried_after_the_backoff() {
    let _wd = watchdog();
    let log = Arc::new(StdMutex::new(Vec::new()));
    let pusher = Slow {
        log: Arc::clone(&log),
        push_time: Duration::from_millis(400),
        results: vec![Err(broken_pipe())],
    };

    // The first push fails at 0.4 s, the bridge waits 0.5 s, the second push
    // runs 0.9-1.3 s; the chunk lands at 1.4 s, while the third push runs.
    let outcome = bridge(pusher, Duration::from_millis(1_400)).await;

    assert!(matches!(outcome, KeepaliveOutcome::Chunk(_)));
    let freeze = FREEZE.to_vec();
    assert_eq!(
        *log.lock().unwrap(),
        vec![
            Ev::Push(freeze.clone()),
            Ev::Push(freeze.clone()),
            Ev::Push(freeze),
        ],
        "a failed push closes nothing itself: the pusher reconnects on the next one"
    );
}

#[tokio::test(start_paused = true)]
async fn a_real_chunk_cuts_the_freeze_push() {
    let _wd = watchdog();
    let log = Arc::new(StdMutex::new(Vec::new()));
    let pusher = Slow {
        log: Arc::clone(&log),
        push_time: Duration::from_secs(2),
        results: Vec::new(),
    };
    let bs = Arc::new(BufferState::new());
    let started = tokio::time::Instant::now();

    let outcome = bridge_in(pusher, Duration::from_millis(500), Arc::clone(&bs)).await;

    assert!(matches!(outcome, KeepaliveOutcome::Chunk(c) if c.chunk_id == 4));
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "the chunk cuts the freeze, got {:?}",
        started.elapsed()
    );
    assert_eq!(*log.lock().unwrap(), vec![Ev::Push(FREEZE.to_vec())]);
    assert_eq!(
        bs.starvation_gap_ms.load(Ordering::Relaxed),
        500,
        "the producer's gap ends when the chunk arrives"
    );
}

/// A freeze push that never ends (a session that died with no RST: the
/// write blocks until the kernel gives up, ~15 min) fails at the consumer's
/// write timeout: its session is closed and the next push reconnects.
#[tokio::test(start_paused = true)]
async fn a_hung_freeze_push_is_dropped_at_the_write_timeout() {
    let _wd = watchdog();
    let log = Arc::new(StdMutex::new(Vec::new()));
    let pusher = Slow {
        log: Arc::clone(&log),
        push_time: Duration::from_secs(3_600),
        results: Vec::new(),
    };

    // The push fails at WRITE_TIMEOUT_SECS, the next one starts 0.5 s later.
    let after = Duration::from_secs(crate::endpoint_task::WRITE_TIMEOUT_SECS + 1);
    let outcome = bridge(pusher, after).await;

    assert!(matches!(outcome, KeepaliveOutcome::Chunk(c) if c.chunk_id == 4));
    assert_eq!(
        *log.lock().unwrap(),
        vec![
            Ev::Push(FREEZE.to_vec()),
            Ev::Close,
            Ev::Push(FREEZE.to_vec()),
        ],
        "the hung push is dropped and its session closed before the next one"
    );
}

/// The rescue clip waits the same backoff after a failed segment: a rejecting
/// ingest gets two tries a second, not a busy loop.
#[tokio::test(start_paused = true)]
async fn a_failed_rescue_segment_is_retried_after_the_backoff() {
    let _wd = watchdog();
    let log = Arc::new(StdMutex::new(Vec::new()));
    let refused = Slow {
        log: Arc::clone(&log),
        push_time: Duration::from_millis(10),
        results: (0..100).map(|_| Err(broken_pipe())).collect(),
    };
    let stats: Stats = Arc::new(Mutex::new(EndpointStats::default()));
    let bs = Arc::new(BufferState::new());
    bs.producer_active.store(false, Ordering::Relaxed);
    let (stop_tx, stop_rx) = watch::channel(false);
    let task = tokio::spawn(async move {
        let mut stop_rx = stop_rx;
        crate::rust_rescue_push::rust_rescue_push_with_pusher(
            refused,
            "ep",
            crate::rescue_segments::RescueClipSource::Fixed(Arc::new(FREEZE.to_vec())),
            bs,
            stats,
            &mut stop_rx,
            crate::rust_rescue_push::RescuePushMode::Outage,
        )
        .await
    });

    // Tries at 0, 0.51 and 1.02 s; the stop lands between two of them.
    tokio::time::sleep(Duration::from_millis(1_300)).await;
    stop_tx.send(true).expect("the rescue loop listens");
    let stopped = tokio::time::timeout(Duration::from_secs(60), task)
        .await
        .expect("the rescue loop ends on the stop")
        .expect("the rescue task");

    assert!(stopped, "the stop ends it");
    assert_eq!(log.lock().unwrap().len(), 3);
}
