use super::*;

fn base() -> Url {
    Url::parse("https://example.com/live/index.m3u8?x=1").unwrap()
}

/// What YouTube's audio playlist looked like on 19.12.2026 (the long
/// addresses are cut).
const LIVE: &str = "#EXTM3U
#EXT-X-VERSION:3
#EXT-X-TARGETDURATION:5
#EXT-X-MEDIA-SEQUENCE:1709162
#EXT-X-DISCONTINUITY-SEQUENCE:317
#EXT-X-PROGRAM-DATE-TIME:2026-12-19T08:35:45.017+00:00
#EXTINF:5.0,
https://rr4---sn.example.com/videoplayback/sq/1709162/file/seg.ts
#EXT-X-DATERANGE:ID=\"ad\",CLASS=\"CUEPOINT-AD\",DURATION=60.0
#EXTINF:5.0,
https://rr4---sn.example.com/videoplayback/sq/1709163/file/seg.ts
";

#[test]
fn the_segments_are_numbered() {
    let p = parse(LIVE, &base()).unwrap();
    let got: Vec<_> = p
        .segments
        .iter()
        .map(|s| (s.seq, s.url.path(), s.end_ms))
        .collect();
    // 08:35:45.017 UTC, and 5 s for each segment.
    let start = 1_797_669_345_017;
    assert_eq!(
        got,
        [
            (
                1_709_162,
                "/videoplayback/sq/1709162/file/seg.ts",
                Some(start + 5000)
            ),
            (
                1_709_163,
                "/videoplayback/sq/1709163/file/seg.ts",
                Some(start + 10_000)
            ),
        ]
    );
    assert!(!p.ended);
}

#[test]
fn an_address_can_be_relative_and_the_end_is_marked() {
    let text =
        "#EXTM3U\r\n#EXT-X-MEDIA-SEQUENCE:7\r\n#EXTINF:5,\r\na.aac\r\n\r\n#EXT-X-ENDLIST\r\n";
    let p = parse(text, &base()).unwrap();
    assert_eq!(p.segments[0].url.as_str(), "https://example.com/live/a.aac");
    assert_eq!(p.segments[0].end_ms, None, "no clock");
    assert!(p.ended);
}

#[test]
fn a_playlist_without_segments_yet_is_fine() {
    let p = parse("#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:0\n", &base());
    assert_eq!(p, Some(Playlist::default()));
}

#[test]
fn anything_else_is_no_playlist() {
    for text in [
        "",
        "<html>Sorry</html>",
        "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1\nhttps://example.com/v.m3u8\n",
        "#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:x\n",
        "#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:1\n#EXTINF:x,\na.ts\n",
        "#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:1\nhttp://[broken\n",
    ] {
        assert_eq!(parse(text, &base()), None, "{text:?}");
    }
}
