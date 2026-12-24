use super::*;
use crate::print::BANDS;

fn print(x: usize) -> Print {
    let mut p = [0.0; BANDS];
    p[x % BANDS] = 1.0 + x as f32;
    p
}

#[test]
fn keeps_the_last_prints_at_their_place() {
    let mut h = History::new(10);
    for i in 0..20 {
        h.push(&[print(i)]);
    }
    assert_eq!((h.start(), h.end()), (0, 20));
    h.push(&[print(20)]);
    assert_eq!((h.start(), h.end()), (11, 21));
    let w = h.window(12, 3).unwrap();
    assert_eq!(w.prints, [print(12), print(13), print(14)]);
    assert_eq!(w.energy, 13.0 * 13.0 + 14.0 * 14.0 + 15.0 * 15.0);
}

#[test]
fn a_window_needs_all_its_prints() {
    let mut h = History::new(10);
    h.push(&(0..21).map(print).collect::<Vec<_>>());
    assert!(h.window(10, 3).is_none(), "its first one is gone");
    assert!(h.window(-1, 3).is_none());
    assert!(h.window(11, 10).is_some());
    assert!(h.window(12, 10).is_none(), "its last one is not here yet");
}

#[test]
fn the_score_does_not_know_loudness() {
    let mut h = History::new(10);
    let half = print(3).map(|x| x / 2.0);
    h.push(&[print(3), half, print(4), [0.0; BANDS]]);
    let w = |at| h.window(at, 1).unwrap();
    assert!((w(0).score(&w(1)) - 1.0).abs() < 1e-5);
    assert_eq!(w(0).score(&w(2)), 0.0);
    assert_eq!(w(0).score(&w(3)), 0.0, "silence is like nothing");
}

#[test]
fn dot_adds_up_every_band_of_every_print() {
    let (a, b) = ([[2.0; BANDS]; 3], [[3.0; BANDS]; 3]);
    assert_eq!(dot(&a, &b), 2.0 * 3.0 * (3 * BANDS) as f32);
}
