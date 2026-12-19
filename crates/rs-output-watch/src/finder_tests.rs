use super::*;

#[test]
fn the_answer_is_a_status_and_an_address() {
    let ok = answer("is_live\nhttps://example.com/a.m3u8\n").unwrap();
    assert_eq!(ok.as_str(), "https://example.com/a.m3u8");
    for (out, why) in [
        ("", "yt-dlp: no answer"),
        ("is_live\n", "yt-dlp: no sound playlist"),
        ("is_live\nNA\n", "yt-dlp: no sound playlist"),
        (
            "is_live\nhttps://example.com/videoplayback?id=1.m3u8\n",
            "yt-dlp: no sound playlist",
        ),
        (
            "post_live\nhttps://example.com/videoplayback?id=1\n",
            "the broadcast is not live (post_live)",
        ),
        (
            "was_live\nhttps://example.com/a.m3u8\n",
            "the broadcast is not live (was_live)",
        ),
    ] {
        assert_eq!(answer(out), Err(why.into()));
    }
}

#[test]
fn the_broadcast_is_in_the_address_of_its_control_room() {
    let of = video_of_room;
    let id = Some("DXfirv_vT-E");
    let video = "https://studio.youtube.com/video/DXfirv_vT-E";
    assert_eq!(of(&format!("{video}/livestreaming")), id);
    assert_eq!(of(&format!("{video}/livestreaming?c=UCv-prX")), id);
    assert_eq!(of(video), None);
    assert_eq!(of(&format!("{video}/edit")), None, "an old video");
    for no in [
        "https://studio.youtube.com/channel/UCQ1jTDLx8dCk7NTPqVOISbw/livestreaming/dashboard",
        "https://studio.youtube.com/video/short/livestreaming",
        "https://studio.youtube.com/video/--exec=rm%20x/livestreaming",
        "https://www.facebook.com/live/producer/v2/1695957785368832/dashboard",
        "",
    ] {
        assert_eq!(of(no), None, "{no}");
    }
}

#[cfg(unix)]
mod run {
    use super::*;

    /// A `yt-dlp` that runs this Python code.
    async fn find(code: &str) -> Result<Url, String> {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("yt-dlp");
        std::fs::write(&file, code).unwrap();
        YtDlp { file }.find("DXfirv_vT-E").await
    }

    #[tokio::test]
    async fn asks_for_the_sound_of_the_broadcast() {
        let code = "import sys\n\
            assert sys.argv[-1] == 'https://www.youtube.com/watch?v=DXfirv_vT-E'\n\
            assert sys.argv[sys.argv.index('-f') + 1].startswith('234/233/')\n\
            print('is_live\\nhttps://example.com/a.m3u8')";
        let url = find(code).await.unwrap();
        assert_eq!(url.as_str(), "https://example.com/a.m3u8");
    }

    #[tokio::test]
    async fn the_reason_of_a_refusal_is_its_last_line() {
        let code = "import sys\n\
            sys.exit('WARNING: x\\nERROR: [youtube] This live event will begin in 2 hours.\\n')";
        let why = "yt-dlp: [youtube] This live event will begin in 2 hours.";
        assert_eq!(find(code).await, Err(why.into()));
        let silent = "raise SystemExit(1)";
        assert_eq!(find(silent).await, Err("yt-dlp: it said nothing".into()));
    }
}
