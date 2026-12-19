use super::*;

/// ffmpeg's AAC-LC of a 440 Hz tone: 0.5 s, 44.1 kHz, stereo.
const TONE: &[u8] = include_bytes!("../tests/fixtures/tone-440hz-44100-stereo.aac");
const CD: Format = Format {
    rate: 44_100,
    channels: 2,
};

/// How many periods a signal has per second.
fn hz(samples: &[f32], rate: u32) -> f32 {
    let ups = samples
        .windows(2)
        .filter(|w| w[0] < 0.0 && w[1] >= 0.0)
        .count();
    ups as f32 * rate as f32 / samples.len() as f32
}

#[test]
fn reads_the_format_of_an_rtmp_sequence_header() {
    let f = |asc: &[u8]| Format::from_asc(asc).map(|f| (f.rate, f.channels));
    assert_eq!(f(&[0x11, 0x90]), Some((48_000, 2)));
    assert_eq!(f(&[0x12, 0x10, 0x56, 0xE5]), Some((44_100, 2)));
    assert_eq!(f(&[0x11, 0x88]), Some((48_000, 1)));
    assert_eq!(f(&[0x11, 0xB0]), None, "5.1 is not ours");
    assert_eq!(f(&[0x17, 0x90]), None, "no such rate");
    assert_eq!(f(&[0x11]), None);
}

#[test]
fn a_tone_comes_out_as_it_went_in() {
    let frames: Vec<_> = adts_frames(TONE).collect();
    assert!(frames.len() >= 22, "{}", frames.len());
    assert!(frames.iter().all(|(f, _)| *f == CD));
    let (mut d, mut pcm) = (Decoder::new(CD).unwrap(), Vec::new());
    assert_eq!(d.format(), CD);
    for (_, frame) in &frames {
        d.decode(frame, &mut pcm);
    }
    assert_eq!(pcm.len(), frames.len() * FRAME);
    let middle = &pcm[4 * FRAME..20 * FRAME];
    assert!((hz(middle, 44_100) - 440.0).abs() < 5.0);
    let loud = middle.iter().fold(0.0f32, |m, s| m.max(s.abs()));
    assert!((0.2..0.5).contains(&loud), "{loud}");
}

#[test]
fn a_broken_frame_is_silence_of_the_same_length() {
    let (mut d, mut pcm) = (Decoder::new(CD).unwrap(), vec![0.5]);
    d.decode(&[0xFF; 40], &mut pcm);
    d.decode(&[], &mut pcm);
    assert_eq!(pcm.len(), 1 + 2 * FRAME);
    assert_eq!(pcm[0], 0.5);
    assert!(pcm[1..].iter().all(|s| *s == 0.0));
}

#[test]
fn the_id3_tag_of_an_hls_segment_is_skipped() {
    let n = adts_frames(TONE).count();
    // Seven bits a byte: 0x01 0x02 is 130.
    let mut seg = b"ID3\x04\0\0\0\0\x01\x02".to_vec();
    seg.resize(10 + 130, 0xFF);
    seg.extend(TONE);
    assert_eq!(adts_frames(&seg).count(), n);
    assert_eq!(adts_frames(b"ID3\x04\0\0\0\0\x01\x02").count(), 0);
}

#[test]
fn the_split_stops_at_what_is_no_frame() {
    let frames: Vec<_> = adts_frames(TONE).collect();
    let first = 7 + frames[0].1.len();
    let mut cut = TONE[..first].to_vec();
    assert_eq!(adts_frames(&cut).count(), 1);
    cut.extend([0x47; 100]);
    assert_eq!(adts_frames(&cut).count(), 1);
    assert_eq!(adts_frames(&TONE[..first - 1]).count(), 0, "cut short");
    assert_eq!(adts_frames(&[]).count(), 0);
    // A header that claims less than itself must not loop.
    assert_eq!(adts_frames(&[0xFF, 0xF1, 0x50, 0x80, 0, 0, 0]).count(), 0);
}

#[test]
fn a_frame_with_a_checksum_has_a_longer_header() {
    let (_, frame) = adts_frames(TONE).next().unwrap();
    let len = frame.len() + 9;
    let mut f = vec![0xFF, 0xF0, TONE[2], TONE[3] & 0xFC | (len >> 11) as u8];
    f.extend([(len >> 3) as u8, (len << 5) as u8 | 0x1F, 0xFC, 1, 2]);
    f.extend(frame);
    assert_eq!(adts_frames(&f).next(), Some((CD, frame)));
}
