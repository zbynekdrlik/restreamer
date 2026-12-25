//! What a reconnect does to the wire timestamps (#367, #469): the first chunk
//! after it opens a new mapping at the last output + 1, its codec sequence
//! headers included.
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
use tokio::sync::Mutex;

/// Content ts in ms of the scenario's chunks (one chunker session).
const A: (u32, u32) = (0, 480);
/// The part of chunk B (500 to 980) the dying pusher put on the wire before
/// its session broke.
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

/// What the dying pusher put on the wire: chunk A, the sent part of B, then
/// (after the session broke and a new server took the reconnect) chunk C.
struct Broken {
    a: WireSpan,
    b_sent: WireSpan,
    c: WireSpan,
    c_key_on_wire: u32,
    reconnects: u32,
}

async fn broken(shape: Shape) -> Broken {
    let addr = free_addr().await;
    let url = format!("rtmp://{addr}/live/reconnect");
    let (_rec_a, server_a, sub_ready_a) = spawn_recording_xiu_server_at(addr).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut pusher = RtmpPusher::new(url, PusherConfig::default());
    handshake(&mut pusher, sub_ready_a).await;
    push_within(&mut pusher, &chunk_of(shape, A), "broken: chunk A").await;
    let a = pusher.last_wire_span().expect("broken: chunk A span");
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
        a,
        b_sent,
        c,
        c_key_on_wire,
        reconnects: pusher.reconnect_count(),
    }
}

#[tokio::test]
async fn the_chunk_after_a_reconnect_opens_a_new_mapping_after_the_last_output() {
    let got = broken(Shape::MediaOnly).await;

    assert_eq!(
        got.a.first_ts_ms, 1,
        "a fresh pusher opens its first mapping at wire ts 1"
    );
    assert_eq!(got.reconnects, 1, "exactly one reconnect expected");
    assert_eq!(
        got.c.first_ts_ms,
        got.b_sent.last_ts_ms + 1,
        "the first chunk after a reconnect continues at the last output + 1"
    );
    assert_eq!(
        got.c.last_ts_ms - got.c.first_ts_ms,
        u64::from(C.1 - C.0),
        "and keeps its own length on the wire"
    );
    assert_eq!(u64::from(got.c_key_on_wire), got.c.first_ts_ms);
}

/// The chunker opens every chunk with the codec sequence headers at FLV ts 0,
/// and a fresh session sends them again (#469): they open the new mapping
/// where the chunk's first media tag does.
#[tokio::test]
async fn the_sequence_headers_after_a_reconnect_open_the_new_mapping() {
    let got = broken(Shape::Chunker).await;

    assert_eq!(got.reconnects, 1, "exactly one reconnect expected");
    assert_eq!(got.c.first_ts_ms, got.b_sent.last_ts_ms + 1);
    assert_eq!(u64::from(got.c_key_on_wire), got.c.first_ts_ms);
}
