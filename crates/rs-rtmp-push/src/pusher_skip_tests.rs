//! Unit tests for `pusher_skip.rs` (#467). The wire proof (a skip keeps a
//! pusher at its unbroken twin's wire ts on the real xiu server) is
//! `tests/skip_mapping_loopback.rs`.

use super::*;
use crate::PusherConfig;
use crate::flv::{FLV_TAG_AUDIO, FLV_TAG_SCRIPT, FLV_TAG_VIDEO};
use tokio::time::Instant;

/// One FLV tag: (type, ts, body).
type Tag = (u8, u32, Vec<u8>);

/// Serialize `tags` into an FLV file (header, tags, PreviousTagSize after
/// each), the way the chunker writes one.
fn flv(tags: &[Tag]) -> Vec<u8> {
    let mut out = vec![b'F', b'L', b'V', 1, 0x05, 0, 0, 0, 9, 0, 0, 0, 0];
    for (tag_type, ts, body) in tags {
        let size = body.len() as u32;
        out.push(*tag_type);
        out.extend_from_slice(&size.to_be_bytes()[1..]);
        out.extend_from_slice(&(ts & 0x00FF_FFFF).to_be_bytes()[1..]);
        out.push((ts >> 24) as u8);
        out.extend_from_slice(&[0, 0, 0]);
        out.extend_from_slice(body);
        out.extend_from_slice(&(11 + size).to_be_bytes());
    }
    out
}

fn video(ts: u32) -> Tag {
    (FLV_TAG_VIDEO, ts, vec![0x27, 0x01, 0, 0, 0, 0xAB, 0xCD])
}

fn audio(ts: u32) -> Tag {
    (FLV_TAG_AUDIO, ts, vec![0xAF, 0x01, 0x21, 0x10, 0x04])
}

/// A chunker-shaped chunk: the AAC sequence header at ts 0, then video
/// every 40 ms and audio every 20 ms over `from..=to`.
fn chunker_chunk(from: u32, to: u32) -> Vec<u8> {
    let mut tags = vec![(FLV_TAG_AUDIO, 0, vec![0xAF, 0x00, 0x12, 0x10])];
    let mut media: Vec<Tag> = (from..=to).step_by(40).map(video).collect();
    media.extend((from..=to).step_by(20).map(audio));
    media.sort_by_key(|(ty, ts, _)| (*ts, *ty == FLV_TAG_AUDIO));
    tags.extend(media);
    flv(&tags)
}

/// A pusher whose session opened its first mapping (base 1) and set its
/// pacing anchor, as `push_flv_bytes` does on the first connect, 10 s ago:
/// a backup only drops chunks it lags behind, so its pacing clock is ahead
/// of everything these tests map.
fn connected_pusher() -> RtmpPusher {
    let mut p = RtmpPusher::new("rtmp://x:1935/a/b".into(), PusherConfig::default());
    p.state.pacing_anchor = Some(
        Instant::now()
            .checked_sub(std::time::Duration::from_secs(10))
            .expect("the test host has been up for 10 s"),
    );
    p.begin_new_mapping();
    p
}

/// The mapping state two pushers must share to stay in step.
#[derive(Debug, PartialEq, Eq)]
struct Mapping {
    base: u64,
    origin: Option<u32>,
    last_audio: u64,
    last_video: u64,
    last_output: u64,
    last_audio_in: Option<u32>,
    last_video_in: Option<u32>,
    reanchors: u32,
}

fn mapping(p: &RtmpPusher) -> Mapping {
    Mapping {
        base: p.state.base_ms,
        origin: p.state.origin_ts,
        last_audio: p.state.last_audio_output_ts_ms,
        last_video: p.state.last_video_output_ts_ms,
        last_output: p.state.last_output_ts_ms,
        last_audio_in: p.state.last_audio_xiu_ts,
        last_video_in: p.state.last_video_xiu_ts,
        reanchors: p.state.regression_reanchor_count,
    }
}

#[test]
fn a_skeleton_keeps_every_tag_with_its_type_ts_and_header_flag() {
    let full = flv(&[
        (FLV_TAG_SCRIPT, 0, vec![0x02, 0x00, 0x0A, b'o', b'n', b'M']),
        (FLV_TAG_AUDIO, 0, vec![0xAF, 0x00, 0x12, 0x10]),
        video(40),
        audio(60),
        (FLV_TAG_VIDEO, 0x0123_4567, vec![0x17]),
        (FLV_TAG_AUDIO, 0x0123_4580, Vec::new()),
    ]);
    let want = flv(&[
        (FLV_TAG_SCRIPT, 0, vec![0x02, 0x00]),
        (FLV_TAG_AUDIO, 0, vec![0xAF, 0x00]),
        (FLV_TAG_VIDEO, 40, vec![0x27, 0x01]),
        (FLV_TAG_AUDIO, 60, vec![0xAF, 0x01]),
        (FLV_TAG_VIDEO, 0x0123_4567, vec![0x17]),
        (FLV_TAG_AUDIO, 0x0123_4580, Vec::new()),
    ]);
    assert_eq!(
        timeline_skeleton(&full),
        want,
        "same tags, same order, same ts (incl. the extension byte), bodies cut to 2 bytes"
    );
}

#[test]
fn a_skeleton_holds_the_tags_a_push_would_send_and_nothing_of_a_bad_chunk() {
    let mut cut = flv(&[video(0), audio(20)]);
    // A third tag whose declared body runs past the end: a push stops there.
    cut.extend_from_slice(&[FLV_TAG_VIDEO, 0, 0, 50, 0, 0, 40, 0, 0, 0, 0, 0x27]);
    assert_eq!(
        timeline_skeleton(&cut),
        flv(&[
            (FLV_TAG_VIDEO, 0, vec![0x27, 0x01]),
            (FLV_TAG_AUDIO, 20, vec![0xAF, 0x01]),
        ])
    );
    assert!(timeline_skeleton(b"FLV").is_empty(), "too short to parse");
    assert!(
        timeline_skeleton(b"XYZ\x01\x05\0\0\0\x09\0\0\0\0").is_empty(),
        "not FLV"
    );
}

#[test]
fn a_skip_maps_like_a_push_and_a_skeleton_like_its_chunk() {
    // Audio ends at x60, video at x40: the two tracks keep their own last.
    let a = chunker_chunk(1_000, 1_470);
    let b = chunker_chunk(1_500, 1_970);
    let mut full = connected_pusher();
    full.skip_flv_bytes(&a);
    assert_eq!(
        mapping(&full),
        Mapping {
            base: 1,
            origin: Some(1_000),
            last_audio: 461,
            last_video: 441,
            last_output: 461,
            last_audio_in: Some(1_460),
            last_video_in: Some(1_440),
            reanchors: 0,
        },
        "wire = base + (ts - origin) per track; the AAC header at ts 0 maps nothing"
    );
    full.skip_flv_bytes(&b);
    assert_eq!(full.state.last_audio_output_ts_ms, 961);
    assert_eq!(full.state.last_video_output_ts_ms, 941);

    let mut skel = connected_pusher();
    skel.skip_flv_bytes(&timeline_skeleton(&a));
    skel.skip_flv_bytes(&timeline_skeleton(&b));
    assert_eq!(mapping(&skel), mapping(&full));
}

#[test]
fn a_content_reanchor_inside_skipped_chunks_is_replayed() {
    // A new publisher restarts the content ts at 0 inside the skipped run:
    // the pushers that sent it re-anchored there (base = max output + 1),
    // so the one that skipped it must too.
    let mut p = connected_pusher();
    p.skip_flv_bytes(&chunker_chunk(60_000, 60_470));
    p.skip_flv_bytes(&timeline_skeleton(&chunker_chunk(0, 470)));
    let m = mapping(&p);
    assert_eq!((m.base, m.origin, m.reanchors), (462, Some(0), 1));
    assert_eq!((m.last_audio, m.last_video), (922, 902));
}

#[test]
fn a_pusher_without_a_timeline_skips_nothing() {
    let mut p = RtmpPusher::new("rtmp://x:1935/a/b".into(), PusherConfig::default());
    p.skip_flv_bytes(&chunker_chunk(0, 480));
    p.skip_unsent(&chunker_chunk(0, 480));
    assert_eq!(
        mapping(&p),
        Mapping {
            base: 0,
            origin: None,
            last_audio: 0,
            last_video: 0,
            last_output: 0,
            last_audio_in: None,
            last_video_in: None,
            reanchors: 0,
        },
        "the first real push opens the mapping together with its pacing anchor"
    );
}

#[test]
fn skip_unsent_maps_the_rest_of_the_cut_chunk_once() {
    let chunk = chunker_chunk(0, 480);
    let tags: Vec<_> = FlvTagIter::new(&chunk).expect("flv").collect();
    // The push died while it was on the video tag at ts 240.
    let cut = tags
        .iter()
        .position(|t| t.tag_type == FLV_TAG_VIDEO && t.timestamp_ms == 240)
        .expect("video at 240");
    let mut p = connected_pusher();
    p.unsent_from = cut;
    p.skip_unsent(&chunk);
    let once = mapping(&p);
    assert_eq!(
        (once.origin, once.last_audio, once.last_video),
        (Some(240), 241, 241),
        "only the tags from the cut on are mapped (a fresh mapping pins there)"
    );
    p.skip_unsent(&chunk);
    assert_eq!(mapping(&p), once, "a second call maps nothing");

    let mut whole = connected_pusher();
    whole.unsent_from = 0;
    whole.skip_unsent(&chunk);
    assert_eq!(
        (whole.state.origin_ts, whole.state.last_audio_output_ts_ms),
        (Some(0), 481),
        "a push that sent nothing (a failed connect) maps the whole chunk"
    );
}

/// A pusher like `connected_pusher`, its pacing clock `ago` in.
fn connected_since(ago: std::time::Duration) -> RtmpPusher {
    let mut p = connected_pusher();
    p.state.pacing_anchor = Some(
        Instant::now()
            .checked_sub(ago)
            .expect("the test host has been up that long"),
    );
    p
}

/// A backup only drops chunks it lags behind, so a dropped chunk normally
/// keeps its mapping behind real time. One that would run it ahead (offered
/// faster than real time) is not mapped: the pusher leaves the twin's
/// timeline with a new mapping instead of a pacing pause.
#[test]
fn a_dropped_chunk_that_would_run_ahead_of_real_time_starts_a_new_mapping() {
    // The pacing clock is ~1 s in: the first two 480 ms chunks fit behind
    // it, the third would put the wire ~0.5 s ahead of it.
    let mut p = connected_since(std::time::Duration::from_secs(1));
    p.skip_flv_bytes(&chunker_chunk(0, 480));
    p.skip_flv_bytes(&timeline_skeleton(&chunker_chunk(500, 980)));
    assert_eq!(p.state.last_output_ts_ms, 981, "behind real time: mapped");

    p.skip_flv_bytes(&timeline_skeleton(&chunker_chunk(1_000, 1_480)));

    assert_eq!(
        mapping(&p),
        Mapping {
            base: 982,
            origin: None,
            last_audio: 981,
            last_video: 981,
            last_output: 981,
            last_audio_in: None,
            last_video_in: None,
            reanchors: 0,
        },
        "nothing of the third chunk is mapped; the next push opens a new \
         mapping at the last output + 1"
    );
}

/// Residual R1 of the first #467 lane: the primary's first connect is
/// refused while the backup carries the chunk. The primary must still map
/// it, on the timeline a first session opens (base 1), or it starts its
/// wire at 1 when the backup is already a chunk further.
#[tokio::test]
async fn a_failed_first_connect_opens_the_timeline_its_twin_carried() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a probe port");
    let addr = listener.local_addr().expect("probe addr");
    drop(listener);
    let chunk = chunker_chunk(0, 480);
    let mut p = RtmpPusher::new(
        format!("rtmp://{addr}/live/x"),
        PusherConfig {
            keep_mapping_on_reconnect: true,
            ..PusherConfig::default()
        },
    );
    assert!(
        p.push_flv_bytes(&chunk).await.is_err(),
        "nothing listens on {addr}"
    );

    p.skip_unsent(&chunk);

    let mut twin = connected_pusher();
    twin.skip_flv_bytes(&chunk);
    assert_eq!(
        mapping(&p),
        mapping(&twin),
        "the chunk the backup carried is on the primary's timeline too"
    );
    assert!(
        p.state.pacing_anchor.is_some(),
        "the timeline opens at the failed attempt"
    );
}

/// A push future dropped before its first poll never started: the tee did
/// not offer its payload to the backup either, so nothing is unsent.
#[test]
fn a_push_dropped_before_it_started_leaves_nothing_unsent() {
    let chunk = chunker_chunk(0, 480);
    let mut p = connected_pusher();
    drop(p.push_flv_bytes(&chunk));

    p.skip_unsent(&chunk);

    assert_eq!(
        mapping(&p),
        mapping(&connected_pusher()),
        "no push ran, so no tag of it is mapped"
    );
}

#[test]
fn a_dropped_chunk_maps_on_time_up_to_the_pacing_clock() {
    assert!(maps_on_time(980, 981), "behind the clock");
    assert!(
        maps_on_time(981, 981),
        "exactly at the clock: no pacing sleep"
    );
    assert!(!maps_on_time(982, 981), "1 ms ahead: a pacing sleep");
}

#[test]
fn the_media_span_runs_from_the_first_to_the_last_media_tag() {
    // The AAC header at ts 0 and a script tag at ts 9_000 never move a
    // mapping; the media runs 100..=580.
    let mut tags = vec![
        (FLV_TAG_AUDIO, 0, vec![0xAF, 0x00, 0x12, 0x10]),
        (FLV_TAG_SCRIPT, 9_000, vec![0x02, 0x00]),
    ];
    tags.extend([video(100), audio(120), audio(580), video(540)]);
    assert_eq!(
        flv_media_span(&flv(&tags)),
        std::time::Duration::from_millis(480)
    );
    assert_eq!(
        flv_media_span(&flv(&[video(300)])),
        std::time::Duration::ZERO,
        "one media tag spans nothing"
    );
    assert_eq!(
        flv_media_span(&flv(&[(FLV_TAG_AUDIO, 0, vec![0xAF, 0x00])])),
        std::time::Duration::ZERO,
        "no media at all"
    );
    assert_eq!(flv_media_span(b"XYZ"), std::time::Duration::ZERO, "not FLV");
}

#[test]
fn the_timeline_ends_where_the_pacing_clock_reaches_the_last_output() {
    let mut p = connected_pusher();
    let anchor = p.state.pacing_anchor.expect("anchored");
    p.skip_flv_bytes(&chunker_chunk(0, 480));
    assert_eq!(
        p.timeline_end_at(),
        Some(anchor + std::time::Duration::from_millis(481))
    );
    let fresh = RtmpPusher::new("rtmp://x:1935/a/b".into(), PusherConfig::default());
    assert_eq!(fresh.timeline_end_at(), None, "no timeline yet");
}
