//! #467: the keepalive freeze and the rescue clip keep the primary and the
//! YouTube backup ingest on one timeline.
//!
//! The tee offers the backup every payload the primary STARTS. Before #467
//! the escalation tick (every second once its deadline passed, a trickling
//! producer) cut the freeze push and started it again: the backup got a
//! whole freeze per second while the primary sent one second of each. Now a
//! freeze push runs to its end across the ticks, and a push a real chunk or
//! an error cuts maps its unsent rest (`skip_unsent`), as the backup sent
//! all of it.
//!
//! On a mirrored endpoint a real chunk lets the freeze run out (the backup
//! carries all of it, so the chunk resumes at the same wire ts on both, with
//! no pacing pause), and a failed freeze or rescue segment is retried no
//! faster than real time: every attempt maps the whole payload on both
//! ingests, so the next one waits until the primary's pacing clock reaches
//! the end of its mapped timeline.
//!
//! Virtual time (`start_paused`), except the one test that maps a glitched
//! freeze on a real pusher.

use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::sync::atomic::Ordering;
use std::time::Duration;

use rs_rtmp_push::{PushError, PusherConfig, RtmpPusher};
use tokio::sync::{Mutex, mpsc, watch};

use super::super::consumer_helpers::Pushable;
use super::super::{KeepaliveOutcome, keepalive_until_chunk};
use crate::backup_mirror::{BackupMirror, TeePusher};
use crate::buffer_state::BufferState;
use crate::endpoint_stats::{EndpointStats, Stats};
use crate::endpoint_task::PrefetchedChunk;

#[derive(Debug, Clone, PartialEq, Eq)]
enum Ev {
    /// A push started, with its payload.
    Push(Vec<u8>),
    /// `skip_unsent` with its payload.
    SkipUnsent(Vec<u8>),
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
async fn bridge<P: Pushable + Send + 'static>(
    pusher: P,
    chunk_after: Duration,
) -> KeepaliveOutcome {
    bridge_with(pusher, FREEZE.to_vec(), chunk_after).await
}

/// `bridge` with `freeze` as the last delivered chunk.
async fn bridge_with<P: Pushable + Send + 'static>(
    pusher: P,
    freeze: Vec<u8>,
    chunk_after: Duration,
) -> KeepaliveOutcome {
    bridge_in(pusher, freeze, chunk_after, Arc::new(BufferState::new())).await
}

/// `bridge_with` on the buffer state `bs` (it records the producer's gap).
async fn bridge_in<P: Pushable + Send + 'static>(
    pusher: P,
    freeze: Vec<u8>,
    chunk_after: Duration,
    bs: Arc<BufferState>,
) -> KeepaliveOutcome {
    let mut pusher = pusher;
    let (tx, mut rx) = mpsc::channel::<PrefetchedChunk>(4);
    let (_stop_tx, mut stop_rx) = watch::channel(false);
    let stats: Stats = Arc::new(Mutex::new(EndpointStats::default()));
    bs.producer_active.store(true, Ordering::Relaxed);
    let last: Option<Arc<Vec<u8>>> = Some(Arc::new(freeze));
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

/// A tee over `primary` whose backup ingest is a pusher that logs every
/// payload it is offered into `backup_log` and sends it at once.
fn mirrored<P: Pushable + Send + 'static>(
    primary: P,
    backup_log: &Arc<StdMutex<Vec<Ev>>>,
) -> TeePusher<P> {
    let backup = Slow {
        log: Arc::clone(backup_log),
        push_time: Duration::ZERO,
        results: Vec::new(),
    };
    TeePusher::new(
        primary,
        Some(BackupMirror::spawn(backup, "ep".to_string(), None)),
    )
}

/// `Slow` with the wire timeline an `RtmpPusher` keeps: every attempt maps
/// its whole payload (`span` of media, sent or not) right after the last
/// one, on a pacing clock that starts with the first attempt.
struct Timed {
    inner: Slow,
    span: Duration,
    end: Option<tokio::time::Instant>,
}

fn timed(inner: Slow, span_ms: u64) -> Timed {
    Timed {
        inner,
        span: Duration::from_millis(span_ms),
        end: None,
    }
}

impl Pushable for Timed {
    async fn push_flv_bytes(&mut self, data: &[u8]) -> Result<(), PushError> {
        self.end = Some(self.end.unwrap_or_else(tokio::time::Instant::now) + self.span);
        self.inner.push_flv_bytes(data).await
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
        self.inner.skip_unsent(data);
    }
    fn timeline_end_at(&self) -> Option<tokio::time::Instant> {
        self.end
    }
}

/// A freeze payload whose media spans `span_ms`: an FLV with an audio tag
/// at 0 and one at `span_ms`.
fn freeze_of(span_ms: u32) -> Vec<u8> {
    flv_audio(&[0, span_ms])
}

/// An FLV with one audio tag at each of `ts`.
fn flv_audio(ts: &[u32]) -> Vec<u8> {
    let mut out = vec![b'F', b'L', b'V', 1, 0x05, 0, 0, 0, 9, 0, 0, 0, 0];
    for &ts in ts {
        let body = [0xAF, 0x01, 0x21, 0x10];
        out.extend_from_slice(&[0x08, 0, 0, body.len() as u8]);
        out.extend_from_slice(&ts.to_be_bytes()[1..]);
        out.extend_from_slice(&[0, 0, 0, 0]);
        out.extend_from_slice(&body);
        out.extend_from_slice(&(11 + body.len() as u32).to_be_bytes());
    }
    out
}

/// A pusher whose every connect is refused (a dead or rejecting ingest).
fn refused(log: &Arc<StdMutex<Vec<Ev>>>) -> Slow {
    Slow {
        log: Arc::clone(log),
        push_time: Duration::from_millis(10),
        results: (0..100)
            .map(|_| {
                Err(PushError::RemoteClosed(std::io::Error::from(
                    std::io::ErrorKind::ConnectionRefused,
                )))
            })
            .collect(),
    }
}

fn count(log: &Arc<StdMutex<Vec<Ev>>>, push: bool) -> usize {
    log.lock()
        .unwrap()
        .iter()
        .filter(|e| matches!(e, Ev::Push(_)) == push)
        .count()
}

/// The backup carries the whole freeze, so the primary must not cut it for
/// the real chunk: it would map the rest and sleep it out in pacing (up to
/// ~2 s with no data on the wire, the 25.11 pause), or send the chunk early
/// and leave the backup's timeline (the 17.12 cuts).
#[tokio::test(start_paused = true)]
async fn a_mirrored_bridge_lets_the_freeze_run_out_before_the_real_chunk() {
    let _wd = watchdog();
    let log = Arc::new(StdMutex::new(Vec::new()));
    let backup_log = Arc::new(StdMutex::new(Vec::new()));
    let primary = Slow {
        log: Arc::clone(&log),
        push_time: Duration::from_secs(2),
        results: Vec::new(),
    };
    let started = tokio::time::Instant::now();

    let outcome = bridge(mirrored(primary, &backup_log), Duration::from_millis(500)).await;

    assert!(matches!(outcome, KeepaliveOutcome::Chunk(c) if c.chunk_id == 4));
    assert!(
        started.elapsed() >= Duration::from_secs(2),
        "the chunk waits for the freeze push to end, got {:?}",
        started.elapsed()
    );
    assert_eq!(
        *log.lock().unwrap(),
        vec![Ev::Push(FREEZE.to_vec())],
        "the freeze runs out: nothing of it is unsent"
    );
}

/// Every connect is refused: each attempt maps a whole 2 s freeze on both
/// ingests (the primary its unsent rest, the backup the offered copy). A
/// retry every 0.5 s ran both mappings ahead of real time.
#[tokio::test(start_paused = true)]
async fn a_mirrored_bridge_retries_a_failed_freeze_no_faster_than_real_time() {
    let _wd = watchdog();
    let log = Arc::new(StdMutex::new(Vec::new()));
    let backup_log = Arc::new(StdMutex::new(Vec::new()));

    // The chunk lands between two attempts, never on one (6 s).
    let _ = bridge_with(
        mirrored(timed(refused(&log), 2_000), &backup_log),
        freeze_of(2_000),
        Duration::from_secs(5),
    )
    .await;

    let pushes = count(&log, true);
    assert_eq!(
        pushes, 3,
        "one attempt per freeze span of wall time (at 0, 2 and 4 s)"
    );
    assert_eq!(
        count(&backup_log, true),
        pushes,
        "the backup is offered each attempt once"
    );
    assert_eq!(
        count(&log, false),
        pushes,
        "each failed attempt maps its unsent freeze"
    );
}

/// The rescue clip on a mirrored endpoint: a failed segment maps its unsent
/// rest (the backup carries all of it) and is retried no faster than real
/// time.
#[tokio::test(start_paused = true)]
async fn a_mirrored_rescue_clip_retries_a_failed_segment_no_faster_than_real_time() {
    let _wd = watchdog();
    let log = Arc::new(StdMutex::new(Vec::new()));
    let backup_log = Arc::new(StdMutex::new(Vec::new()));
    let tee = mirrored(timed(refused(&log), 2_000), &backup_log);
    let stats: Stats = Arc::new(Mutex::new(EndpointStats::default()));
    let bs = Arc::new(BufferState::new());
    bs.producer_active.store(false, Ordering::Relaxed);
    let (stop_tx, stop_rx) = watch::channel(false);
    let task = tokio::spawn(async move {
        let mut stop_rx = stop_rx;
        crate::rust_rescue_push::rust_rescue_push_with_pusher(
            tee,
            "ep",
            crate::rescue_segments::RescueClipSource::Fixed(Arc::new(freeze_of(2_000))),
            bs,
            stats,
            &mut stop_rx,
            crate::rust_rescue_push::RescuePushMode::Outage,
        )
        .await
    });

    // Between two attempts: at 6 s the stop could cut a fourth attempt
    // before its error, so before its `skip_unsent`.
    tokio::time::sleep(Duration::from_secs(5)).await;
    stop_tx.send(true).expect("the rescue loop listens");
    let stopped = tokio::time::timeout(Duration::from_secs(60), task)
        .await
        .expect("the rescue loop ends on the stop")
        .expect("the rescue task");

    assert!(stopped, "the stop ends it");
    let pushes = count(&log, true);
    assert_eq!(
        pushes, 3,
        "one attempt per segment span of wall time (at 0, 2 and 4 s)"
    );
    assert_eq!(
        count(&log, false),
        pushes,
        "each failed segment maps its unsent rest"
    );
}

/// A held chunk ends the producer's gap when it ARRIVES; the freeze it then
/// waits for is no part of the gap. Recorded when the bridge returned, the
/// gap grew by up to a freeze span, and the fast read-delay controller
/// ratchets on it for the whole session (#294).
#[tokio::test(start_paused = true)]
async fn a_mirrored_bridge_records_the_gap_the_chunk_ended() {
    let _wd = watchdog();
    let backup_log = Arc::new(StdMutex::new(Vec::new()));
    let primary = Slow {
        log: Arc::new(StdMutex::new(Vec::new())),
        push_time: Duration::from_secs(2),
        results: Vec::new(),
    };
    let bs = Arc::new(BufferState::new());

    let _ = bridge_in(
        mirrored(primary, &backup_log),
        FREEZE.to_vec(),
        Duration::from_millis(500),
        Arc::clone(&bs),
    )
    .await;

    let gap = bs.starvation_gap_ms.load(Ordering::Relaxed);
    assert!(
        (500..2_000).contains(&gap),
        "the gap ends when the chunk arrives (0.5 s), not when the freeze \
         ran out (2 s), got {gap} ms"
    );
}

/// Without a backup nothing else carries the freeze: a real chunk cuts it
/// at once, and its unsent rest maps nothing.
#[tokio::test(start_paused = true)]
async fn a_tee_without_a_backup_cuts_the_freeze_for_the_real_chunk() {
    let _wd = watchdog();
    let log = Arc::new(StdMutex::new(Vec::new()));
    let primary = Slow {
        log: Arc::clone(&log),
        push_time: Duration::from_secs(2),
        results: Vec::new(),
    };
    let started = tokio::time::Instant::now();

    let outcome = bridge(TeePusher::new(primary, None), Duration::from_millis(500)).await;

    assert!(matches!(outcome, KeepaliveOutcome::Chunk(c) if c.chunk_id == 4));
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "the chunk cuts the freeze, got {:?}",
        started.elapsed()
    );
    assert_eq!(*log.lock().unwrap(), vec![Ev::Push(FREEZE.to_vec())]);
}

/// The freeze replays the last real chunk, which can carry a far-forward
/// glitch tag (the chunker writes it as is). The pusher's mapping clamps it,
/// so a refused attempt maps ~2 s; the next one waits for THAT timeline,
/// never the raw ts span (ten minutes here, a primary kept off the wire).
/// Real time: a real pusher whose every connect is refused.
#[tokio::test]
async fn a_mirrored_retry_follows_the_mapped_timeline_not_a_glitched_ts() {
    let _wd = watchdog();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a probe port");
    let addr = listener.local_addr().expect("probe addr");
    drop(listener);
    let primary = RtmpPusher::new(
        format!("rtmp://{addr}/live/x"),
        PusherConfig {
            keep_mapping_on_reconnect: true,
            ..PusherConfig::default()
        },
    );
    let backup_log = Arc::new(StdMutex::new(Vec::new()));

    let _ = bridge_with(
        mirrored(primary, &backup_log),
        flv_audio(&[0, 1_000, 2_000, 600_000]),
        Duration::from_secs(5),
    )
    .await;

    let attempts = count(&backup_log, true);
    assert!(
        (2..=3).contains(&attempts),
        "one attempt per ~2 s of mapped timeline (at 0, 2 and 4 s), got {attempts}"
    );
}

/// A freeze push that never ends (a session that died with no RST: the
/// write blocks until the kernel gives up, ~15 min) must not hold a real
/// chunk, and with it both ingests, beyond the consumer's write timeout:
/// the push is dropped at `WRITE_TIMEOUT_SECS`, the session closed, the
/// unsent rest mapped, and the held chunk goes on (third review of #467).
#[tokio::test(start_paused = true)]
async fn a_hung_mirrored_freeze_push_lets_the_held_chunk_go_at_the_write_timeout() {
    let _wd = watchdog();
    let log = Arc::new(StdMutex::new(Vec::new()));
    let backup_log = Arc::new(StdMutex::new(Vec::new()));
    let primary = Slow {
        log: Arc::clone(&log),
        push_time: Duration::from_secs(3_600),
        results: Vec::new(),
    };
    let started = tokio::time::Instant::now();

    let outcome = bridge(mirrored(primary, &backup_log), Duration::from_millis(500)).await;

    assert!(matches!(outcome, KeepaliveOutcome::Chunk(c) if c.chunk_id == 4));
    assert_eq!(
        started.elapsed(),
        Duration::from_secs(crate::endpoint_task::WRITE_TIMEOUT_SECS),
        "the chunk goes on at the write timeout"
    );
    assert_eq!(
        *log.lock().unwrap(),
        vec![
            Ev::Push(FREEZE.to_vec()),
            Ev::SkipUnsent(FREEZE.to_vec()),
            Ev::Close
        ],
        "the hung push maps its unsent rest and its session is closed"
    );
}
