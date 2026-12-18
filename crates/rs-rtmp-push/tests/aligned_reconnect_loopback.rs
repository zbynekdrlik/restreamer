//! #467: a YouTube endpoint pushes every chunk twice, to the primary and to
//! the backup ingest, with two pushers that map the same chunk to the same
//! wire timestamps. On 17.12.2026 the primary died 1.4 s into chunk 2834,
//! reconnected and started a NEW mapping at its last output + 1: from then on
//! it put every chunk 1.4 s later on the wire than the backup did, for the
//! rest of the event. YouTube lost 65 s of that channel's archive in the
//! minutes after.
//!
//! A pusher built with `keep_mapping_on_reconnect` keeps its mapping across
//! the reconnect, so the chunk after the dead one goes out at exactly the wire
//! timestamps of a twin that never broke. A plain pusher (Facebook, no twin)
//! keeps the old reconnect mapping.
//!
//! Runs against the real xiu server, which records the wire timestamps the
//! receiver actually sees.

mod common;
use common::*;

#[path = "common/av_flv.rs"]
mod av_flv;
use av_flv::*;

use rs_rtmp_push::{PusherConfig, RtmpPusher, WireSpan};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::Mutex;

/// The three chunks of the scenario, content ts in ms (one chunker session).
const A: (u32, u32) = (0, 480);
const B: (u32, u32) = (500, 980);
/// The part of chunk B the dying pusher put on the wire before its session
/// broke (the 1.4 s of chunk 2834, scaled down).
const B_SENT: (u32, u32) = (500, 780);
const C: (u32, u32) = (1_000, 1_480);
const SESSION: u8 = 0x67;

fn chunk((from, to): (u32, u32)) -> Vec<u8> {
    av_chunk(from, from, to, SESSION)
}

/// A chunk as the chunker really writes it: the codec sequence header first,
/// at FLV ts 0, then the media. Only the AAC config: with an AVC config xiu
/// parses the synthetic video NALUs and closes the session; the header path
/// in the pusher is the same for both tracks.
fn chunker_chunk((from, to): (u32, u32)) -> Vec<u8> {
    let mut tags = vec![(0, FLV_AUDIO, vec![0xAF, 0x00, 0x12, 0x10])];
    tags.extend(av_tags(from, from, to, SESSION));
    to_flv(&tags)
}

/// Which chunk shape a scenario pushes.
#[derive(Clone, Copy)]
enum Shape {
    MediaOnly,
    Chunker,
}

fn chunk_of(shape: Shape, c: (u32, u32)) -> Vec<u8> {
    match shape {
        Shape::MediaOnly => chunk(c),
        Shape::Chunker => chunker_chunk(c),
    }
}

fn config(keep_mapping_on_reconnect: bool) -> PusherConfig {
    PusherConfig {
        keep_mapping_on_reconnect,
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

/// Wait (bounded) until the recording server holds `n` tags.
async fn wait_recorded(recorded: &Mutex<Vec<RecordedTag>>, n: usize) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while recorded.lock().await.len() < n {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the server did not record {n} tags within 10 s"));
}

fn tags_of(c: (u32, u32)) -> usize {
    av_tags(c.0, c.0, c.1, SESSION).len()
}

/// The twin that never broke: A, B and C on one session.
async fn twin(keep: bool, shape: Shape) -> (WireSpan, WireSpan, u32) {
    let (url, recorded, _server, sub_ready) = spawn_recording_xiu_server().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut pusher = RtmpPusher::new(url, config(keep));
    handshake(&mut pusher, sub_ready).await;
    push_within(&mut pusher, &chunk_of(shape, A), "twin: chunk A").await;
    let a = pusher.last_wire_span().expect("twin: chunk A span");
    push_within(&mut pusher, &chunk_of(shape, B), "twin: chunk B").await;
    push_within(&mut pusher, &chunk_of(shape, C), "twin: chunk C").await;
    let c = pusher.last_wire_span().expect("twin: chunk C span");
    wait_recorded(&recorded, tags_of(A) + tags_of(B) + tags_of(C)).await;
    let c_key = wire_ts(&recorded.lock().await, FLV_VIDEO, SESSION, C.0);
    (a, c, c_key)
}

/// What the dying pusher put on the wire: chunk A, the sent part of B, then
/// (after the session broke and a new server took the reconnect) chunk C.
struct Broken {
    first: WireSpan,
    b_sent: WireSpan,
    c: WireSpan,
    c_key_on_wire: u32,
    reconnects: u32,
    av_violations: u32,
}

async fn broken(keep: bool, shape: Shape) -> Broken {
    let addr = free_addr().await;
    let url = format!("rtmp://{addr}/live/aligned");
    let (_rec_a, server_a, sub_ready_a) = spawn_recording_xiu_server_at(addr).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut pusher = RtmpPusher::new(url, config(keep));
    handshake(&mut pusher, sub_ready_a).await;
    push_within(&mut pusher, &chunk_of(shape, A), "broken: chunk A").await;
    let first = pusher.last_wire_span().expect("broken: chunk A span");
    push_within(
        &mut pusher,
        &chunk_of(shape, B_SENT),
        "broken: the sent part of B",
    )
    .await;
    let b_sent = pusher
        .last_wire_span()
        .expect("broken: span of the sent part");

    // The session breaks mid-B; the consumer closes it and the next chunk
    // reconnects (a new server on the same port takes the publish).
    server_a.abort();
    pusher.close().await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    let (rec_b, _server_b, sub_ready_b): (Arc<Mutex<Vec<RecordedTag>>>, _, _) =
        spawn_recording_xiu_server_at(addr).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    handshake(&mut pusher, sub_ready_b).await;
    push_within(
        &mut pusher,
        &chunk_of(shape, C),
        "broken: chunk C after the reconnect",
    )
    .await;
    let c = pusher.last_wire_span().expect("broken: chunk C span");
    wait_recorded(&rec_b, tags_of(C)).await;
    let c_key_on_wire = wire_ts(&rec_b.lock().await, FLV_VIDEO, SESSION, C.0);
    Broken {
        first,
        b_sent,
        c,
        c_key_on_wire,
        reconnects: pusher.reconnect_count(),
        av_violations: pusher.av_invariant_violation_count(),
    }
}

#[tokio::test]
async fn a_twin_pusher_puts_the_chunk_after_a_reconnect_on_the_wire_exactly_like_its_unbroken_twin()
{
    let (twin_first, twin_c, twin_c_key) = twin(true, Shape::MediaOnly).await;
    let got = broken(true, Shape::MediaOnly).await;

    assert_eq!(
        got.first, twin_first,
        "before the break both twins map chunk A alike"
    );
    assert_eq!(
        got.first.first_ts_ms, 1,
        "a fresh pusher still opens its first mapping at wire ts 1"
    );
    assert_eq!(got.reconnects, 1, "exactly one reconnect expected");
    assert_eq!(
        got.c,
        twin_c,
        "the chunk after the reconnect must go out at the unbroken twin's wire \
         timestamps (the backup ingest's), not shifted by the {} ms of the dead \
         chunk that were already sent",
        B_SENT.1 - B_SENT.0
    );
    assert_eq!(
        got.c_key_on_wire, twin_c_key,
        "the receiver records chunk C's keyframe at the twin's wire ts"
    );
    assert!(
        got.c.first_ts_ms > got.b_sent.last_ts_ms,
        "the new session still continues the wire (no step back): {:?} after {:?}",
        got.c,
        got.b_sent
    );
    assert_eq!(
        got.av_violations, 0,
        "the wire A/V invariant guard must stay silent across the reconnect"
    );
}

#[tokio::test]
async fn a_plain_pusher_still_starts_a_new_mapping_after_a_reconnect() {
    let got = broken(false, Shape::MediaOnly).await;

    assert_eq!(got.reconnects, 1, "exactly one reconnect expected");
    assert_eq!(
        got.c.first_ts_ms,
        got.b_sent.last_ts_ms + 1,
        "without a twin, the first chunk after a reconnect continues at the \
         last output + 1 (the pre-#467 mapping, Facebook keeps it)"
    );
    assert_eq!(u64::from(got.c_key_on_wire), got.c.first_ts_ms);
}

/// #469, first CI run (dev run 50203104217): the chunker opens every chunk
/// with the codec sequence headers at FLV ts 0, and a fresh session sends them
/// again. On the kept mapping they went out at wire ts 1 (the mapping's base),
/// so the primary's chunk 282 opened at 1 on the wire while its backup twin
/// had it at 516001: YouTube got a new session that starts 516 s before its
/// first frame. The headers must ride at the wire ts of the chunk's first
/// media tag, exactly where the twin's chunk starts.
#[tokio::test]
async fn the_sequence_headers_after_a_reconnect_ride_at_the_twins_chunk_start() {
    let (_, twin_c, twin_c_key) = twin(true, Shape::Chunker).await;
    let got = broken(true, Shape::Chunker).await;

    assert_eq!(got.reconnects, 1, "exactly one reconnect expected");
    assert_eq!(
        got.c, twin_c,
        "chunk C, sequence headers included, must open at the unbroken twin's \
         wire ts after the reconnect (twin {twin_c:?})"
    );
    assert_eq!(got.c_key_on_wire, twin_c_key);
    assert!(
        got.c.first_ts_ms > got.b_sent.last_ts_ms,
        "no step back on the wire: {:?} after {:?}",
        got.c,
        got.b_sent
    );
}

/// The headers of a plain pusher's reconnect keep opening its new mapping.
#[tokio::test]
async fn a_plain_pusher_sends_the_sequence_headers_at_its_new_mapping_base() {
    let got = broken(false, Shape::Chunker).await;

    assert_eq!(got.reconnects, 1, "exactly one reconnect expected");
    assert_eq!(got.c.first_ts_ms, got.b_sent.last_ts_ms + 1);
    assert_eq!(u64::from(got.c_key_on_wire), got.c.first_ts_ms);
}
