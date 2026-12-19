use super::*;
use crate::aac::adts_frames;

const NOTES: &[u8] = include_bytes!("../tests/fixtures/notes-30s-44100-mono.aac");
/// 44.1 kHz, mono.
const HEADER: [u8; 4] = [0xAE, 0, 0x12, 0x08];

fn tag(frame: &[u8]) -> Vec<u8> {
    [&[0xAE, 1], frame].concat()
}

#[test]
fn hears_the_audio_tags_of_the_ingest() {
    let program = Program::default();
    let mut ear = program.ear();
    let frames: Vec<_> = adts_frames(NOTES).map(|(_, f)| tag(f)).collect();
    ear.hear(0, &frames[0]);
    assert_eq!(program.read().end(), 0, "no header yet");
    ear.hear(0, &HEADER);
    for f in &frames[..431] {
        ear.hear(0, f);
    }
    // 431 * 1024 / 44100 = 10.007 s.
    assert_eq!(program.read().end(), 499);
    // The same header again (a GOP cache replay) changes nothing.
    ear.hear(0, &HEADER);
    ear.hear(43, &frames[0]);
    assert_eq!(program.read().end(), 550, "44 frames later");
}

#[test]
fn another_codec_is_not_heard() {
    let program = Program::default();
    let mut ear = program.ear();
    ear.hear(0, &HEADER);
    for t in [&[0x2F, 1, 2, 3][..], &[], &[0xAF], &[0xAF, 2, 9]] {
        ear.hear(0, t);
    }
    assert_eq!(program.read().end(), 0);
}
