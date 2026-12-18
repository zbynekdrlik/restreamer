//! #467: a pusher that does NOT send some chunks its twin ingest sent must
//! still put every later chunk at the twin's wire timestamps.
//!
//! The YouTube backup ingest drops the stale chunks of its full queue when
//! it falls behind (#437), and any push can die mid-chunk. Before #467 the
//! backup then started a NEW mapping of its own (base: its own last output
//! plus 1) while the primary kept its mapping, and the two ingests carried
//! every later chunk at different wire ts. `RtmpPusher::skip_flv_bytes`
//! (the dropped chunk's `timeline_skeleton`) and `RtmpPusher::skip_unsent`
//! (the rest of a cut-off chunk) map those tags without sending them, so the
//! next chunk sent, and the first chunk after a SHARED new mapping (the
//! consumer skipped ids), go out exactly where the twin has them.
//!
//! Runs against the real xiu server, which records the wire timestamps the
//! receiver actually sees. Chunker-shaped chunks: the AAC sequence header at
//! FLV ts 0 first (an AVC config makes xiu parse the synthetic NALUs and
//! drop the session).

mod common;
use common::*;

#[path = "common/av_flv.rs"]
mod av_flv;
use av_flv::*;

use rs_rtmp_push::{
    FaultHook, PushError, PusherConfig, RtmpPusher, SharedPacingClock, WireSpan, timeline_skeleton,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::Mutex;

/// One chunk of a scenario: content ts span in ms and its publisher session.
#[derive(Clone, Copy)]
struct Chunk {
    from: u32,
    to: u32,
    session: u8,
}

const S1: u8 = 0x71;
/// A new publisher: the content ts restart at 0 inside the skipped chunks.
const S2: u8 = 0x72;

// Short chunks: the skipped ones put a hole of ~0.8 s into the wire, which
// this pusher (unlike a lagging backup) waits out in pacing, and xiu drops a
// publisher idle for 2 s.
const A: Chunk = Chunk {
    from: 0,
    to: 180,
    session: S1,
};
/// Chunks B-E are the ones a lagging backup's full queue drops; D restarts
/// the content ts (a new publisher), so the twin re-anchors inside them.
const DROPPED: [Chunk; 4] = [
    Chunk {
        from: 200,
        to: 380,
        session: S1,
    },
    Chunk {
        from: 400,
        to: 580,
        session: S1,
    },
    Chunk {
        from: 0,
        to: 180,
        session: S2,
    },
    Chunk {
        from: 200,
        to: 380,
        session: S2,
    },
];
const F: Chunk = Chunk {
    from: 400,
    to: 580,
    session: S2,
};
/// The chunk after a SHARED gap (the consumer skipped chunk G, 600-780).
const H: Chunk = Chunk {
    from: 800,
    to: 980,
    session: S2,
};

fn chunker_chunk(c: Chunk) -> Vec<u8> {
    let mut tags = vec![(0, FLV_AUDIO, vec![0xAF, 0x00, 0x12, 0x10])];
    tags.extend(av_tags(c.from, c.from, c.to, c.session));
    to_flv(&tags)
}

/// Media tags of chunk `c`.
fn media_of(c: Chunk) -> usize {
    av_tags(c.from, c.from, c.to, c.session).len()
}

/// How many media tags of chunk `c` the server recorded (`av_flv::body`
/// ends with the session marker and the content ts).
fn recorded_of(recorded: &[RecordedTag], c: Chunk) -> usize {
    recorded
        .iter()
        .filter(|r| {
            // A media body is at least 7 bytes; the AAC header has 4.
            let Some(tail) = r.body.len().checked_sub(5).filter(|_| r.body.len() >= 7) else {
                return false;
            };
            let tail = &r.body[tail..];
            let ts = u32::from_be_bytes([tail[1], tail[2], tail[3], tail[4]]);
            matches!(r.tag_type, FLV_AUDIO | FLV_VIDEO)
                && tail[0] == c.session
                && (c.from..=c.to).contains(&ts)
        })
        .count()
}

fn twin_config() -> PusherConfig {
    PusherConfig {
        keep_mapping_on_reconnect: true,
        ..PusherConfig::default()
    }
}

async fn free_addr() -> std::net::SocketAddr {
    let probe = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind probe listener");
    probe.local_addr().expect("probe local_addr")
}

async fn handshake(pusher: &mut RtmpPusher, sub_ready: tokio::sync::oneshot::Receiver<()>) {
    pusher.push_flv_bytes(&[]).await.expect("handshake failed");
    tokio::time::timeout(Duration::from_secs(5), sub_ready)
        .await
        .expect("subscriber did not signal within 5s")
        .expect("sub_ready channel dropped");
}

/// Wait (bounded) until the recording server holds `n` media tags of `c`.
async fn wait_recorded(recorded: &Mutex<Vec<RecordedTag>>, c: Chunk, n: usize) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while recorded_of(&recorded.lock().await, c) < n {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the server did not record {n} tags of the chunk within 10 s"));
}

/// Where one chunk went on the wire: the pusher's span and the wire ts the
/// receiver recorded for its keyframe.
#[derive(Debug, PartialEq, Eq)]
struct OnWire {
    span: WireSpan,
    key: u32,
}

async fn on_wire(pusher: &RtmpPusher, recorded: &Mutex<Vec<RecordedTag>>, c: Chunk) -> OnWire {
    let span = pusher.last_wire_span().expect("span of the chunk");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let rec = recorded.lock().await;
            let t = c.from.to_be_bytes();
            let found = rec.iter().any(|r| {
                let tail = &r.body[r.body.len().saturating_sub(5)..];
                r.tag_type == FLV_VIDEO && tail == [c.session, t[0], t[1], t[2], t[3]]
            });
            if found {
                return;
            }
            drop(rec);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the chunk's keyframe was not recorded within 10 s");
    let key = wire_ts(&recorded.lock().await, FLV_VIDEO, c.session, c.from);
    OnWire { span, key }
}

/// What a pusher of the queue-drop scenario put on the wire.
#[derive(Debug, PartialEq, Eq)]
struct Run {
    a: OnWire,
    f: OnWire,
    h: OnWire,
}

/// The primary: every chunk, then the shared gap, then H.
async fn sends_everything() -> Run {
    let (url, recorded, _server, sub_ready) = spawn_recording_xiu_server().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut pusher = RtmpPusher::new(url, twin_config());
    handshake(&mut pusher, sub_ready).await;
    push_within(&mut pusher, &chunker_chunk(A), "twin: A").await;
    let a = on_wire(&pusher, &recorded, A).await;
    for c in DROPPED {
        push_within(&mut pusher, &chunker_chunk(c), "twin: B-E").await;
    }
    push_within(&mut pusher, &chunker_chunk(F), "twin: F").await;
    let f = on_wire(&pusher, &recorded, F).await;
    pusher.begin_new_mapping();
    push_within(&mut pusher, &chunker_chunk(H), "twin: H").await;
    let h = on_wire(&pusher, &recorded, H).await;
    assert_eq!(
        pusher.regression_reanchor_count(),
        1,
        "D re-anchors the twin"
    );
    Run { a, f, h }
}

/// The lagging backup: A, then B-E only as dropped skeletons, then F, the
/// shared gap and H.
async fn skips_the_dropped_chunks() -> (Run, usize, u32) {
    let (url, recorded, _server, sub_ready) = spawn_recording_xiu_server().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut pusher = RtmpPusher::new(url, twin_config());
    handshake(&mut pusher, sub_ready).await;
    push_within(&mut pusher, &chunker_chunk(A), "skipper: A").await;
    let a = on_wire(&pusher, &recorded, A).await;
    for c in DROPPED {
        pusher.skip_flv_bytes(&timeline_skeleton(&chunker_chunk(c)));
    }
    push_within(&mut pusher, &chunker_chunk(F), "skipper: F").await;
    let f = on_wire(&pusher, &recorded, F).await;
    pusher.begin_new_mapping();
    push_within(&mut pusher, &chunker_chunk(H), "skipper: H").await;
    let h = on_wire(&pusher, &recorded, H).await;
    wait_recorded(&recorded, H, media_of(H)).await;
    // TCP keeps the order: a dropped chunk sent before F would be here now.
    let rec = recorded.lock().await;
    let dropped_on_wire = DROPPED.iter().map(|c| recorded_of(&rec, *c)).sum();
    (
        Run { a, f, h },
        dropped_on_wire,
        pusher.av_invariant_violation_count(),
    )
}

#[tokio::test]
async fn a_backup_that_dropped_chunks_sends_the_next_ones_at_the_twins_wire_ts() {
    let (twin, (got, dropped_on_wire, av_violations)) =
        tokio::join!(sends_everything(), skips_the_dropped_chunks());

    assert_eq!(got.a, twin.a, "both open alike");
    assert_eq!(
        dropped_on_wire, 0,
        "the dropped chunks never reach the wire"
    );
    assert_eq!(
        got.f, twin.f,
        "the chunk after the dropped ones (a content re-anchor among them) goes \
         out at the twin's wire ts, on the unchanged mapping"
    );
    assert!(
        got.f.span.first_ts_ms > got.a.span.last_ts_ms,
        "forward on the wire: {:?} after {:?}",
        got.f,
        got.a
    );
    assert_eq!(
        got.h, twin.h,
        "a shared new mapping starts from the twin's base"
    );
    assert_eq!(av_violations, 0, "the A/V invariant guard stays silent");
}

/// The cut-off scenario's chunks (one publisher session).
const CUT_A: Chunk = Chunk {
    from: 0,
    to: 480,
    session: 0x73,
};
/// A long chunk, so the sever lands well inside it.
const CUT_B: Chunk = Chunk {
    from: 500,
    to: 2_980,
    session: 0x73,
};
/// The chunk after a shared gap right behind B (the consumer skipped C).
const CUT_D: Chunk = Chunk {
    from: 3_500,
    to: 3_980,
    session: 0x73,
};
/// Tags of chunk B the server must have recorded before the sever.
const B_TAGS_BEFORE_SEVER: usize = 20;

/// The twin that sent all of B: D's span after the shared gap.
async fn twin_after_the_gap() -> OnWire {
    let (url, recorded, _server, sub_ready) = spawn_recording_xiu_server().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut pusher = RtmpPusher::new(url, twin_config());
    handshake(&mut pusher, sub_ready).await;
    push_within(&mut pusher, &chunker_chunk(CUT_A), "twin: A").await;
    push_within(&mut pusher, &chunker_chunk(CUT_B), "twin: B").await;
    pusher.begin_new_mapping();
    push_within(&mut pusher, &chunker_chunk(CUT_D), "twin: D").await;
    on_wire(&pusher, &recorded, CUT_D).await
}

/// A, B cut off by a severed session, `skip_unsent(B)`, the reconnect, the
/// shared gap, D.
async fn cut_off_after_the_gap() -> (PushError, usize, OnWire) {
    let addr = free_addr().await;
    let url = format!("rtmp://{addr}/live/cut");
    let (rec_a, server_a, sub_ready_a) = spawn_recording_xiu_server_at(addr).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let hook = FaultHook::new();
    let mut pusher = RtmpPusher::new(url, twin_config());
    pusher.set_fault_hook(hook.clone());
    handshake(&mut pusher, sub_ready_a).await;
    push_within(&mut pusher, &chunker_chunk(CUT_A), "cut: A").await;

    let severing = {
        let (hook, rec_a) = (hook.clone(), Arc::clone(&rec_a));
        async move {
            wait_recorded(&rec_a, CUT_B, B_TAGS_BEFORE_SEVER).await;
            hook.sever().expect("sever the live session");
        }
    };
    let b = chunker_chunk(CUT_B);
    let (pushed, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(pusher.push_flv_bytes(&b), severing)
    })
    .await
    .expect("the severed push neither failed nor finished within 10 s");
    let err = pushed.expect_err("the push of B must fail when its session is severed");
    tokio::time::sleep(Duration::from_millis(200)).await;
    let recorded_of_b = recorded_of(&rec_a.lock().await, CUT_B);

    // The twin sent all of B: map the rest, then the consumer's close.
    pusher.skip_unsent(&b);
    pusher.close().await;
    server_a.abort();
    tokio::time::sleep(Duration::from_millis(400)).await;
    let (rec_b, _server_b, sub_ready_b) = spawn_recording_xiu_server_at(addr).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    handshake(&mut pusher, sub_ready_b).await;
    pusher.begin_new_mapping();
    push_within(&mut pusher, &chunker_chunk(CUT_D), "cut: D").await;
    let d = on_wire(&pusher, &rec_b, CUT_D).await;
    (err, recorded_of_b, d)
}

#[tokio::test]
async fn a_pusher_cut_off_mid_chunk_starts_a_shared_new_mapping_from_the_twins_base() {
    let (twin_d, (err, recorded_of_b, got_d)) =
        tokio::join!(twin_after_the_gap(), cut_off_after_the_gap());

    assert!(matches!(err, PushError::RemoteClosed(_)), "{err:?}");
    assert!(
        recorded_of_b >= B_TAGS_BEFORE_SEVER && recorded_of_b < media_of(CUT_B),
        "the session must die MID-chunk: {recorded_of_b} of {} tags of B recorded",
        media_of(CUT_B)
    );
    assert_eq!(
        got_d, twin_d,
        "after the cut, the shared new mapping must start from the base of the \
         twin that sent all of B"
    );
}

/// A pusher of `clock` on its own recording server, handshaken.
async fn on_clock(clock: &SharedPacingClock) -> (RtmpPusher, tokio::task::JoinHandle<()>) {
    let (url, _recorded, server, sub_ready) = spawn_recording_xiu_server().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut pusher = RtmpPusher::new(url, twin_config());
    pusher.share_pacing_clock(clock.clone());
    handshake(&mut pusher, sub_ready).await;
    (pusher, server)
}

/// The twins pace on ONE clock (third review of #467). Each pusher used to
/// anchor its pacing after its own connect, so a backup that connected
/// later had every wire ts it shares with the primary due later by that
/// much: after each queue drop it idled the difference. A twin that
/// connects 300 ms after the other now paces on the first one's clock: the
/// same chunk at the same wire ts ends at the same instant on both.
#[tokio::test]
async fn a_twin_that_connects_later_paces_on_the_clock_of_the_first() {
    let clock = SharedPacingClock::default();
    let (mut first, _first_server) = on_clock(&clock).await;
    push_within(&mut first, &chunker_chunk(A), "first: A").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (mut later, _later_server) = on_clock(&clock).await;
    push_within(&mut later, &chunker_chunk(A), "later: A").await;

    assert_eq!(later.last_wire_span(), first.last_wire_span());
    assert!(first.timeline_end_at().is_some());
    assert_eq!(
        later.timeline_end_at(),
        first.timeline_end_at(),
        "the later twin has the chunk due when the first one has it"
    );
}
