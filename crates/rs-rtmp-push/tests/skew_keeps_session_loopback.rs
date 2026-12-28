//! #369: a sound/picture skew that comes with the content must not cost the
//! connection. Since #367 a new connection has the same relation of the two
//! tracks, so a reconnect only cuts the broadcast and never repairs anything.

mod common;
use common::*;

#[path = "common/av_flv.rs"]
mod av_flv;
use av_flv::*;

use rs_rtmp_push::{AvEvent, PusherConfig, RtmpPusher};
use std::time::Duration;

/// How far the picture ends up ahead of the sound: over the 4 s limit. It gets
/// there in steps, because the test server drops a publisher silent for 2 s.
const LEADS_MS: [u32; 7] = [0, 1_500, 3_000, 4_500, 4_500, 4_500, 4_500];

/// Chunk `n` (200 ms of content) with the picture `lead` ms ahead of the sound.
fn chunk(n: u32, lead: u32) -> Vec<u8> {
    let from = n * 200;
    let mut tags = av_tags(from, from, from + 180, 0x0A);
    for tag in tags.iter_mut().filter(|t| t.1 == FLV_VIDEO) {
        tag.0 += lead;
    }
    to_flv(&tags)
}

#[tokio::test]
async fn a_lasting_skew_in_the_content_keeps_the_session() {
    let (url, recorded, _server, sub_ready) = spawn_recording_xiu_server().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut pusher = RtmpPusher::new(url, PusherConfig::default());
    pusher.push_flv_bytes(&[]).await.expect("handshake failed");
    tokio::time::timeout(Duration::from_secs(5), sub_ready)
        .await
        .expect("subscriber did not signal within 5s")
        .expect("sub_ready channel dropped");

    for (n, lead) in (0..).zip(LEADS_MS) {
        push_within(&mut pusher, &chunk(n, lead), "chunk with a skew").await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;

    assert_eq!(pusher.reconnect_count(), 0, "one connection for all of it");
    assert_eq!(
        pusher.take_av_events(),
        [AvEvent::SkewExceeded { skew_ms: 4_500 }],
        "reported once"
    );
    assert_eq!(pusher.av_skew_ms(), 4_500);
    let rec = recorded.lock().await;
    let first = wire_ts(&rec, FLV_AUDIO, 0x0A, 0);
    let last = wire_ts(&rec, FLV_AUDIO, 0x0A, 1_380);
    assert_eq!(last - first, 1_380, "the sound went on without a cut");
}
