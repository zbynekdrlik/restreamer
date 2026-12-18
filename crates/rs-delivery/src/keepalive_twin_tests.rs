//! #467: the keepalive freeze keeps the primary and the YouTube backup
//! ingest on one timeline.
//!
//! The tee offers the backup every payload the primary STARTS. Before #467
//! the escalation tick (every second once its deadline passed, a trickling
//! producer) cut the freeze push and started it again: the backup got a
//! whole freeze per second while the primary sent one second of each. Now a
//! freeze push runs to its end across the ticks, and a push a real chunk or
//! an error cuts maps its unsent rest (`skip_unsent`), as the backup sent
//! all of it.
//!
//! Virtual time only (`start_paused`).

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
    /// `skip_unsent` with its payload.
    SkipUnsent(Vec<u8>),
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
    async fn close(&mut self) {}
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
    fn skip_unsent(&mut self, data: &[u8]) {
        self.log.lock().unwrap().push(Ev::SkipUnsent(data.to_vec()));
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
            eprintln!("keepalive twin test still running after 30 s of real time -- aborting");
            std::process::abort();
        }
    });
    Watchdog(tx)
}

const FREEZE: [u8; 3] = [7, 7, 7];

/// Run the bridge of a trickling producer (never escalates; the deadline
/// passes after 1 s, then the tick fires every second) with `pusher`, and
/// hand it a real chunk after `chunk_after`.
async fn bridge(pusher: Slow, chunk_after: Duration) -> KeepaliveOutcome {
    let mut pusher = pusher;
    let (tx, mut rx) = mpsc::channel::<PrefetchedChunk>(4);
    let (_stop_tx, mut stop_rx) = watch::channel(false);
    let stats: Stats = Arc::new(Mutex::new(EndpointStats::default()));
    let bs = Arc::new(BufferState::new());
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
            Ev::Push(freeze.clone()),
            Ev::SkipUnsent(freeze),
        ],
        "one push per freeze, never a restart per tick; the chunk cuts the \
         third push, whose unsent rest the backup sends"
    );
}

#[tokio::test(start_paused = true)]
async fn a_failed_freeze_push_maps_its_unsent_rest_before_the_next_one() {
    let _wd = watchdog();
    let log = Arc::new(StdMutex::new(Vec::new()));
    let pusher = Slow {
        log: Arc::clone(&log),
        push_time: Duration::from_millis(400),
        results: vec![Err(PushError::RemoteClosed(std::io::Error::from(
            std::io::ErrorKind::BrokenPipe,
        )))],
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
            Ev::SkipUnsent(freeze.clone()),
            Ev::Push(freeze.clone()),
            Ev::Push(freeze.clone()),
            Ev::SkipUnsent(freeze),
        ],
        "a failed freeze push maps its unsent rest before the next freeze"
    );
}

#[tokio::test(start_paused = true)]
async fn a_freeze_push_that_ended_leaves_nothing_unsent_to_map() {
    let _wd = watchdog();
    let log = Arc::new(StdMutex::new(Vec::new()));
    let pusher = Slow {
        log: Arc::clone(&log),
        push_time: Duration::from_millis(400),
        results: Vec::new(),
    };

    // Pushes at 0, 0.4, 0.8 s; the chunk at 1.0 s cuts the third.
    let _ = bridge(pusher, Duration::from_millis(1_000)).await;

    let pushes = log
        .lock()
        .unwrap()
        .iter()
        .filter(|e| matches!(e, Ev::Push(_)))
        .count();
    let skips = log
        .lock()
        .unwrap()
        .iter()
        .filter(|e| matches!(e, Ev::SkipUnsent(_)))
        .count();
    assert_eq!(
        (pushes, skips),
        (3, 1),
        "only the push the chunk cut maps an unsent rest"
    );
}
