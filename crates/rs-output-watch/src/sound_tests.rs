use super::*;
use crate::aac::adts_frames;
use crate::history::dot;
use crate::print::{BANDS, RATE};

/// 30 s of made-up notes: no second sounds like another.
const NOTES: &[u8] = include_bytes!("../tests/fixtures/notes-30s-44100-mono.aac");
const TONE: &[u8] = include_bytes!("../tests/fixtures/tone-440hz-44100-stereo.aac");

#[test]
fn fifty_prints_for_every_second() {
    let (mut ear, mut out) = (Ear::default(), Vec::new());
    for (format, frame) in adts_frames(NOTES) {
        ear.set_format(format);
        ear.hear(frame, &mut out);
    }
    assert!(
        (29 * RATE..=31 * RATE).contains(&out.len()),
        "{}",
        out.len()
    );
    assert!(out.iter().any(|p| p.iter().any(|x| *x > 1.0)));
}

#[test]
fn a_missed_frame_keeps_the_place() {
    let frames: Vec<_> = adts_frames(NOTES).collect();
    let hear = |lost: std::ops::Range<usize>| {
        let (mut ear, mut out) = (Ear::default(), Vec::new());
        ear.set_format(frames[0].0);
        for (i, (_, f)) in frames.iter().enumerate() {
            if i == lost.start {
                ear.miss(lost.len() as u32, &mut out);
            }
            if !lost.contains(&i) {
                ear.hear(f, &mut out);
            }
        }
        out
    };
    let (all, some) = (hear(0..0), hear(100..140));
    assert_eq!(all.len(), some.len());
    // AAC fills some bands with random noise: alike, not equal.
    let like = |r: std::ops::Range<usize>| {
        let (a, b) = (&all[r.clone()], &some[r]);
        dot(a, b) / (dot(a, a) * dot(b, b)).sqrt()
    };
    assert!(like(0..110) > 0.99);
    assert!(like(170..all.len()) > 0.99, "the same again after the hole");
    // 40 frames are 0.93 s; the sound fades in the first of them.
    assert_eq!(some[125..155], [[0.0; BANDS]; 30]);
}

#[test]
fn a_new_format_starts_anew_and_the_same_one_does_not() {
    let (mut ear, mut out) = (Ear::default(), Vec::new());
    ear.hear(&[1, 2, 3], &mut out);
    ear.miss(100, &mut out);
    assert!(out.is_empty(), "nothing is known about the stream yet");
    for (format, frame) in adts_frames(NOTES).take(50) {
        ear.set_format(format);
        ear.hear(frame, &mut out);
    }
    let one = out.len();
    assert!((55..=60).contains(&one), "{one}");
    for (format, frame) in adts_frames(TONE) {
        ear.set_format(format);
        ear.hear(frame, &mut out);
    }
    assert!((22..=27).contains(&(out.len() - one)), "{}", out.len());
}
