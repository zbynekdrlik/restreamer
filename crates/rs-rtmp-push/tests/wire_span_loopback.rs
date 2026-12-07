//! #424: `RtmpPusher::last_wire_span` reports the outgoing timestamps the
//! last push really put on the wire (the VPS per-chunk push log reads it).

mod common;
use common::*;

#[path = "common/av_flv.rs"]
mod av_flv;
use av_flv::*;

use rs_rtmp_push::{PusherConfig, RtmpPusher, WireSpan};
use std::time::Duration;

/// Tags of `av_chunk(f, f, f + 480, _)`: 13 video (every 40 ms) + 25 audio
/// (every 20 ms).
const TAGS_PER_CHUNK: usize = 38;

/// Tags of chunk 2 the server must have recorded before the cut test drops
/// the push future.
const CUT_AFTER: usize = 5;

/// Wait (bounded) until the recording server holds `n` tags: the server
/// records asynchronously, and a starved runner may lag behind the push.
async fn wait_recorded(recorded: &tokio::sync::Mutex<Vec<RecordedTag>>, n: usize) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while recorded.lock().await.len() < n {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the server did not record {n} tags within 10 s"));
}

#[tokio::test]
async fn the_wire_span_is_what_each_push_put_on_the_wire() {
    let (url, recorded, _server, sub_ready) = spawn_recording_xiu_server().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut pusher = RtmpPusher::new(url, PusherConfig::default());
    assert_eq!(pusher.last_wire_span(), None, "nothing pushed yet");
    pusher.push_flv_bytes(&[]).await.expect("handshake failed");
    tokio::time::timeout(Duration::from_secs(5), sub_ready)
        .await
        .expect("subscriber did not signal within 5s")
        .expect("sub_ready channel dropped");
    assert_eq!(pusher.last_wire_span(), None, "a handshake sends no media");

    push_within(&mut pusher, &av_chunk(0, 0, 480, 1), "chunk 1").await;
    let first = pusher.last_wire_span().expect("chunk 1 span");
    wait_recorded(&recorded, TAGS_PER_CHUNK).await;
    let rec = recorded.lock().await;
    assert_eq!(rec.len(), TAGS_PER_CHUNK);
    assert_eq!(
        first,
        WireSpan {
            first_ts_ms: u64::from(rec[0].timestamp_ms),
            last_ts_ms: u64::from(rec.iter().map(|r| r.timestamp_ms).max().unwrap()),
        },
        "chunk 1: the first tag sent and the highest one"
    );
    drop(rec);

    push_within(&mut pusher, &av_chunk(500, 500, 980, 1), "chunk 2").await;
    let second = pusher.last_wire_span().expect("chunk 2 span");
    wait_recorded(&recorded, 2 * TAGS_PER_CHUNK).await;
    let rec = recorded.lock().await;
    assert_eq!(
        second,
        WireSpan {
            first_ts_ms: u64::from(rec[TAGS_PER_CHUNK].timestamp_ms),
            last_ts_ms: u64::from(rec.iter().map(|r| r.timestamp_ms).max().unwrap()),
        },
        "chunk 2 has its own span, not chunk 1's"
    );
    assert!(
        second.first_ts_ms > first.last_ts_ms,
        "{first:?} {second:?}"
    );
    assert_eq!(
        second.first_ts_ms,
        u64::from(wire_ts(&rec, FLV_VIDEO, 1, 500)),
        "chunk 2 opens with its keyframe"
    );
}

/// #449: a push cut off mid-chunk (the consumer's write timeout drops the
/// future) keeps the span it already put on the wire in `attempt_wire_span`,
/// so the death row can name the wire position of the chunk that died.
/// `last_wire_span` stays the SUCCESS-only span of the per-chunk push log.
#[tokio::test]
async fn a_push_cut_off_mid_chunk_keeps_its_attempt_span() {
    let (url, recorded, _server, sub_ready) = spawn_recording_xiu_server().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut pusher = RtmpPusher::new(url, PusherConfig::default());
    assert_eq!(pusher.attempt_wire_span(), None, "nothing pushed yet");
    pusher.push_flv_bytes(&[]).await.expect("handshake failed");
    tokio::time::timeout(Duration::from_secs(5), sub_ready)
        .await
        .expect("subscriber did not signal within 5s")
        .expect("sub_ready channel dropped");
    assert_eq!(
        pusher.attempt_wire_span(),
        None,
        "a handshake sends no media"
    );

    push_within(&mut pusher, &av_chunk(0, 0, 480, 1), "chunk 1").await;
    let first = pusher.last_wire_span().expect("chunk 1 span");
    assert_eq!(
        pusher.attempt_wire_span(),
        Some(first),
        "a successful push: the attempt span is the pushed span"
    );
    wait_recorded(&recorded, TAGS_PER_CHUNK).await;

    // Chunk 2 carries 10 s of media paced at real time. Cut the push (drop
    // its future, like the consumer's write timeout) once the server has
    // RECORDED `CUT_AFTER` of its tags: a count, never a wall-clock window,
    // so a starved runner cannot let zero or all of chunk 2 out (#382 rule).
    // The bound only catches a hang.
    let chunk2 = av_chunk(500, 500, 10_500, 1);
    let watch = async {
        while recorded.lock().await.len() < TAGS_PER_CHUNK + CUT_AFTER {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let cut = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::select! {
            res = pusher.push_flv_bytes(&chunk2) => Some(res),
            () = watch => None,
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("liveness: the server never recorded {CUT_AFTER} tags of chunk 2 within 30 s")
    });
    assert!(
        cut.is_none(),
        "the 10 s chunk finished before the server recorded {CUT_AFTER} of its tags: {cut:?}"
    );
    assert_eq!(
        pusher.last_wire_span(),
        None,
        "a push that did not finish has no success span"
    );
    let attempt = pusher
        .attempt_wire_span()
        .expect("the cut push already put media on the wire");
    let rec = recorded.lock().await;
    assert_eq!(
        attempt.first_ts_ms,
        u64::from(rec[TAGS_PER_CHUNK].timestamp_ms),
        "the attempt span opens with chunk 2's first tag on the wire"
    );
    assert!(
        attempt.first_ts_ms > first.last_ts_ms,
        "{first:?} {attempt:?}"
    );
    let recorded_max = u64::from(rec.iter().map(|r| r.timestamp_ms).max().unwrap());
    assert!(
        attempt.last_ts_ms >= recorded_max,
        "the attempt span covers every tag the server got: {attempt:?} max {recorded_max}"
    );
    assert!(
        attempt.last_ts_ms < attempt.first_ts_ms + 9_000,
        "only part of chunk 2 went out: {attempt:?}"
    );
}
