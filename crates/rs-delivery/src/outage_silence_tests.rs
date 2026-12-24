//! #455: an outage without the clip. The freeze tail goes out on the live
//! publish, the publish ends, and nothing is sent until the rescue loop
//! exits; that loop's own rules stay as they are.

use std::sync::Mutex as StdMutex;

use tokio::sync::{Mutex, watch};

use super::*;
use crate::endpoint_stats::{EndpointStats, Stats};
use crate::rescue_segments::RescueClipSource;
use crate::rust_rescue_push::{RescuePushMode, rust_rescue_push_with_pusher};

const CLIP: &[u8] = b"the rescue clip";

const SPAN: rs_rtmp_push::WireSpan = rs_rtmp_push::WireSpan {
    first_ts_ms: 1,
    last_ts_ms: 1_000,
};

#[derive(Debug, Clone, PartialEq, Eq)]
enum Did {
    Push(Vec<u8>),
    Close,
    Finish,
}

#[derive(Clone, Copy)]
enum Upstream {
    Takes,
    Refuses,
    Hangs,
    HangsAtTheEnd,
}

/// The endpoint's live publish: records what reaches it, paced like a
/// one-second segment.
struct Live {
    did: Arc<StdMutex<Vec<Did>>>,
    upstream: Upstream,
}

impl Pushable for Live {
    async fn push_flv_bytes(&mut self, data: &[u8]) -> Result<(), PushError> {
        self.did.lock().unwrap().push(Did::Push(data.to_vec()));
        match self.upstream {
            Upstream::Takes | Upstream::HangsAtTheEnd => {
                tokio::time::sleep(Duration::from_secs(1)).await;
                Ok(())
            }
            Upstream::Refuses => Err(PushError::Timeout),
            Upstream::Hangs => std::future::pending().await,
        }
    }
    async fn close(&mut self) {
        self.did.lock().unwrap().push(Did::Close);
    }
    async fn finish(&mut self) {
        self.did.lock().unwrap().push(Did::Finish);
        // Like the real one: a full send buffer blocks its unpublish too.
        if let Upstream::Hangs | Upstream::HangsAtTheEnd = self.upstream {
            std::future::pending().await
        }
    }
    fn reconnect_count(&self) -> u32 {
        7
    }
    fn av_skew_ms(&self) -> i64 {
        -3
    }
    fn take_av_invariant_events(&mut self) -> Vec<rs_rtmp_push::AvInvariantEvent> {
        vec![rs_rtmp_push::AvInvariantEvent::Restored { delta_ms: 5 }]
    }
    fn last_wire_span(&self) -> Option<rs_rtmp_push::WireSpan> {
        Some(SPAN)
    }
}

fn live(upstream: Upstream) -> (Option<Live>, Arc<StdMutex<Vec<Did>>>) {
    let did = Arc::new(StdMutex::new(Vec::new()));
    let live = Live {
        did: Arc::clone(&did),
        upstream,
    };
    (Some(live), did)
}

fn seg(n: u8) -> Vec<u8> {
    vec![n; 3]
}

#[tokio::test(start_paused = true)]
async fn the_tail_goes_out_then_the_publish_ends_then_nothing() {
    let (live, did) = live(Upstream::Takes);
    let mut p = Silence::new("ep", live, vec![seg(1), seg(2)]);
    assert!(p.sends());
    assert_eq!((p.reconnect_count(), p.av_skew_ms()), (7, -3));
    for _ in 0..2 {
        p.push_flv_bytes(CLIP).await.unwrap();
        assert!(p.sends(), "the tail is still on the wire");
    }
    let started = tokio::time::Instant::now();
    for _ in 0..5 {
        p.push_flv_bytes(CLIP).await.unwrap();
        assert!(!p.sends(), "the publish ended");
    }
    assert_eq!(started.elapsed(), TICK * 5, "a silent push takes one tick");
    p.finish().await;
    assert_eq!(
        *did.lock().unwrap(),
        vec![Did::Push(seg(1)), Did::Push(seg(2)), Did::Finish],
        "the tail in order, one end, never the clip"
    );
    assert_eq!((p.reconnect_count(), p.av_skew_ms()), (0, 0));
    assert!(!p.shows_clip());
}

#[tokio::test(start_paused = true)]
async fn a_failed_tail_push_ends_the_publish_at_once() {
    let (live, did) = live(Upstream::Refuses);
    let mut p = Silence::new("ep", live, vec![seg(1), seg(2)]);
    p.push_flv_bytes(CLIP).await.unwrap();
    p.push_flv_bytes(CLIP).await.unwrap();
    assert_eq!(
        *did.lock().unwrap(),
        vec![Did::Push(seg(1))],
        "no second segment and no goodbye on a publish that failed"
    );
}

#[tokio::test(start_paused = true)]
async fn a_dead_session_never_holds_the_outage() {
    let (live, did) = live(Upstream::Hangs);
    let mut p = Silence::new("ep", live, vec![seg(1), seg(2)]);
    let started = tokio::time::Instant::now();
    p.push_flv_bytes(CLIP).await.unwrap();
    assert_eq!(started.elapsed(), PUSH_TIMEOUT + TICK);
    assert!(!p.sends());
    assert_eq!(*did.lock().unwrap(), vec![Did::Push(seg(1))]);

    // It died after the tail: its end is bounded too.
    let (live, did) = self::live(Upstream::HangsAtTheEnd);
    let mut p = Silence::new("ep", live, vec![seg(1)]);
    p.push_flv_bytes(CLIP).await.unwrap();
    let started = tokio::time::Instant::now();
    p.push_flv_bytes(CLIP).await.unwrap();
    assert_eq!(started.elapsed(), END_TIMEOUT + TICK);
    assert!(!p.sends());
    assert_eq!(*did.lock().unwrap(), vec![Did::Push(seg(1)), Did::Finish]);
}

#[tokio::test(start_paused = true)]
async fn an_endpoint_without_a_publish_just_waits() {
    let mut p = Silence::<Live>::new("ep", None, vec![seg(1)]);
    assert!(!p.sends());
    let started = tokio::time::Instant::now();
    p.push_flv_bytes(CLIP).await.unwrap();
    assert_eq!(started.elapsed(), TICK);
}

/// `finish` ends a publish whose tail was not sent yet (a stop).
#[tokio::test(start_paused = true)]
async fn finish_ends_the_live_publish_once() {
    let (live, did) = live(Upstream::Takes);
    let mut p = Silence::new("ep", live, vec![seg(1)]);
    p.finish().await;
    p.finish().await;
    assert_eq!(*did.lock().unwrap(), vec![Did::Finish]);
    assert!(!p.sends());
}

/// What the live session measured is passed on while there is one.
#[tokio::test(start_paused = true)]
async fn the_live_sessions_measurements_pass_through() {
    let (live, _) = live(Upstream::Takes);
    let mut p = Silence::new("ep", live, vec![seg(1)]);
    assert_eq!(p.last_wire_span(), Some(SPAN));
    assert!(matches!(
        p.take_av_invariant_events()[..],
        [rs_rtmp_push::AvInvariantEvent::Restored { delta_ms: 5 }]
    ));
    p.finish().await;
    assert_eq!(p.last_wire_span(), None);
    assert!(p.take_av_invariant_events().is_empty());
}

/// The rescue loop force-closes a pusher by `close`: it must reach the live
/// session, and find nothing once the publish has ended.
#[tokio::test(start_paused = true)]
async fn close_reaches_the_live_session() {
    let (live, did) = live(Upstream::Takes);
    let mut p = Silence::new("ep", live, vec![seg(1)]);
    p.close().await;
    assert_eq!(*did.lock().unwrap(), vec![Did::Close]);
    p.finish().await;
    p.close().await;
    assert_eq!(*did.lock().unwrap(), vec![Did::Close, Did::Finish]);
}

#[test]
fn only_an_endpoint_without_the_clip_holds_a_tail() {
    let chunk = Some(Arc::new(crate::source_end_tail::tests::sample_chunk()));
    let bs = BufferState::new();
    assert!(
        tail_for(&bs, "ep", &chunk, &chunk).is_empty(),
        "the clip is the default"
    );
    bs.outage_clip.store(false, Ordering::Relaxed);
    assert_eq!(
        tail_for(&bs, "ep", &chunk, &chunk).len() as u64,
        OUTAGE_TAIL.as_secs(),
        "one segment per second"
    );
}

/// Through the real rescue loop: shown as "silent", recovers by the same
/// rule as the clip, counts the chunks that came during the tail, and never
/// reports a push that did not happen.
#[tokio::test(start_paused = true)]
async fn the_rescue_loop_runs_silently_and_recovers_as_with_the_clip() {
    let (live, did) = live(Upstream::Takes);
    let tail: Vec<_> = (0..12).map(seg).collect();
    let bs = Arc::new(BufferState::new());
    bs.producer_active.store(false, Ordering::Relaxed);
    let stats: Stats = Arc::new(Mutex::new(EndpointStats::default()));
    let (_stop, mut stop_rx) = watch::channel(false);
    let (task_bs, task_stats) = (Arc::clone(&bs), Arc::clone(&stats));
    let pusher = Silence::new("ep", live, tail.clone());
    let task = tokio::spawn(async move {
        rust_rescue_push_with_pusher(
            pusher,
            "ep",
            RescueClipSource::Fixed(Arc::new(CLIP.to_vec())),
            task_bs,
            task_stats,
            &mut stop_rx,
            RescuePushMode::Outage,
        )
        .await
    });

    tokio::time::sleep(Duration::from_millis(6_500)).await;
    {
        let mut s = stats.lock().await;
        assert_eq!(s.delivery_mode, "silent");
        assert!(s.last_push_ok_unix_ms.is_some(), "the tail is a real push");
        s.last_push_ok_unix_ms = None;
    }
    // A whole backlog arrives while the tail still runs, then nothing more
    // fits into the prefetch channel.
    for id in 1..=10 {
        bs.note_sent(id);
    }
    tokio::time::sleep(Duration::from_secs(10)).await;
    stats.lock().await.last_push_ok_unix_ms = None;
    tokio::time::sleep(Duration::from_secs(60)).await;
    {
        let s = stats.lock().await;
        assert_eq!(s.delivery_mode, "silent", "the producer is still stalled");
        assert_eq!(s.last_push_ok_unix_ms, None, "nothing is sent");
    }

    bs.producer_active.store(true, Ordering::Relaxed);
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert_eq!(stats.lock().await.delivery_mode, "recovering");
    let stopped = tokio::time::timeout(Duration::from_secs(90), task)
        .await
        .expect("120 s of an active producer end the outage")
        .unwrap();
    assert!(!stopped, "recovered, not stopped");
    let mut want: Vec<_> = tail.into_iter().map(Did::Push).collect();
    want.push(Did::Finish);
    assert_eq!(*did.lock().unwrap(), want);
}
