use super::*;

fn tracker() -> SkewTracker {
    SkewTracker::new(MAX_AV_SKEW_MS)
}

/// One 2 s chunk as the chunker stamps it (30 fps video, AAC audio), each
/// track from its own start. Returns the edge its end made.
fn feed_chunk(t: &mut SkewTracker, video_start: u32, audio_start: u32) -> Option<SkewEvent> {
    for i in 0..=2_000 / 33 {
        t.observe_video(video_start + i * 33);
    }
    for i in 0..=2_000 / 21 {
        t.observe_audio(audio_start + i * 21);
    }
    t.evaluate_chunk()
}

/// Both tracks at ts 0: the baseline is 0.
fn aligned() -> SkewTracker {
    let mut t = tracker();
    t.observe_video(0);
    t.observe_audio(0);
    assert_eq!(t.evaluate_chunk(), None);
    t
}

/// One chunk that ends with a skew of exactly `skew_ms`, with the sound at `a`.
fn chunk_with_skew(t: &mut SkewTracker, a: u32, skew_ms: i64) -> Option<SkewEvent> {
    t.observe_audio(a);
    t.observe_video((i64::from(a) + skew_ms) as u32);
    let edge = t.evaluate_chunk();
    assert_eq!(t.last_skew_ms(), skew_ms);
    edge
}

/// The 2026-06-19 incident: aligned at first, then the sound falls 25.5 s
/// behind the picture. Reported once, after the debounce, for as long as it
/// lasts.
#[test]
fn a_desync_that_appears_mid_stream_is_reported_once() {
    const LAG_MS: u32 = 25_500;
    let mut t = tracker();
    for n in 0..3 {
        assert_eq!(feed_chunk(&mut t, n * 2_000, n * 2_000), None);
        assert!(t.last_skew_ms().abs() <= 66, "aligned");
        assert!(!t.is_active());
    }
    let edges: Vec<_> = (3..13)
        .map(|n| feed_chunk(&mut t, n * 2_000 + LAG_MS, n * 2_000))
        .collect();
    let mut expected = vec![None; 10];
    expected[SKEW_DEBOUNCE_CHUNKS as usize - 1] = Some(SkewEvent::Detected);
    assert_eq!(edges, expected);
    assert!((t.last_skew_ms() - i64::from(LAG_MS)).abs() <= 66);
    assert!(t.is_active());
}

/// The publisher's own constant offset, there from the first chunk, folds
/// into the baseline however large it is.
#[test]
fn a_constant_offset_from_the_start_is_never_reported() {
    let mut t = tracker();
    for n in 0..15 {
        assert_eq!(feed_chunk(&mut t, n * 2_000 + 20_000, n * 2_000), None);
        assert!(t.last_skew_ms().abs() <= 66);
    }
}

/// A single chunk over the limit is a straddle, not a desync, and the count
/// starts over after a good one.
#[test]
fn only_chunks_in_a_row_count() {
    let mut t = aligned();
    for n in 0..10 {
        let skew = if n % 3 == 2 { 0 } else { 9_000 };
        assert_eq!(chunk_with_skew(&mut t, (n + 1) * 10_000, skew), None);
    }
}

/// Without the other track there is nothing to compare.
#[test]
fn a_stream_with_one_track_has_no_skew() {
    for observe in [SkewTracker::observe_audio, SkewTracker::observe_video] {
        let mut t = tracker();
        for n in 0..10 {
            observe(&mut t, n * 10_000);
            assert_eq!(t.evaluate_chunk(), None);
            assert_eq!(t.last_skew_ms(), 0);
        }
    }
}

/// Positive: the sound is behind. Negative: the picture is. Both are reported.
#[test]
fn the_sign_says_which_track_is_behind() {
    for skew in [5_000, -5_000] {
        let mut t = aligned();
        let edges: Vec<_> = (1..=SKEW_DEBOUNCE_CHUNKS)
            .map(|n| chunk_with_skew(&mut t, n * 10_000, skew))
            .collect();
        assert_eq!(edges, [None, None, Some(SkewEvent::Detected)]);
    }
}

/// The absolute offset stays readable; the skew waits for a baseline.
#[test]
fn raw_skew_is_the_absolute_offset() {
    let mut t = tracker();
    t.observe_video(10_000);
    t.observe_audio(0);
    assert_eq!(t.raw_skew_ms(), 10_000);
    assert_eq!(t.current_skew_ms(), 0);
}

/// Exactly the limit is still fine, one ms more is not.
#[test]
fn the_limit_itself_is_not_over() {
    let mut t = aligned();
    for n in 1..=2 * SKEW_DEBOUNCE_CHUNKS {
        assert_eq!(chunk_with_skew(&mut t, n * 1_000, MAX_AV_SKEW_MS), None);
    }
    let edges: Vec<_> = (1..=SKEW_DEBOUNCE_CHUNKS)
        .map(|n| chunk_with_skew(&mut t, 10_000 + n * 1_000, MAX_AV_SKEW_MS + 1))
        .collect();
    assert_eq!(edges, [None, None, Some(SkewEvent::Detected)]);
}

/// A reported skew ends at 80 % of the limit, once; hovering between that and
/// the limit neither ends it nor reports it again.
#[test]
fn a_reported_skew_ends_at_eighty_percent_of_the_limit() {
    let mut t = aligned();
    for n in 1..=SKEW_DEBOUNCE_CHUNKS {
        chunk_with_skew(&mut t, n * 10_000, MAX_AV_SKEW_MS + 1);
    }
    assert!(t.is_active());
    for n in 4..8 {
        assert_eq!(chunk_with_skew(&mut t, n * 10_000, 3_201), None);
    }
    assert_eq!(
        chunk_with_skew(&mut t, 80_000, 3_200),
        Some(SkewEvent::Cleared)
    );
    assert!(!t.is_active());
    assert_eq!(chunk_with_skew(&mut t, 90_000, 0), None);
    // The next one is reported again.
    let edges: Vec<_> = (10..13)
        .map(|n| chunk_with_skew(&mut t, n * 10_000, 5_000))
        .collect();
    assert_eq!(edges, [None, None, Some(SkewEvent::Detected)]);
}

/// A new session measures from its own baseline, with the same limit. It hands
/// back a skew it was reporting, and nothing when there was none.
#[test]
fn a_reset_starts_over() {
    let mut t = aligned();
    chunk_with_skew(&mut t, 10_000, 5_000);
    assert_eq!(t.reset_tracks(), None, "nothing was reported yet");
    assert_eq!((t.raw_skew_ms(), t.last_skew_ms()), (0, 0));

    // 30 s apart from the start: the new baseline. Then 5 s more.
    assert_eq!(feed_chunk(&mut t, 30_000, 0), None);
    let edges: Vec<_> = (1..=SKEW_DEBOUNCE_CHUNKS)
        .map(|n| feed_chunk(&mut t, 35_000 + n * 2_000, n * 2_000))
        .collect();
    assert_eq!(edges, [None, None, Some(SkewEvent::Detected)]);

    let reported = t.last_skew_ms();
    assert_eq!(t.reset_tracks(), Some(reported));
    assert!(!t.is_active());
    assert_eq!(t.reset_tracks(), None);
}
