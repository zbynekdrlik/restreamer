use super::*;
use crate::print::BANDS;

/// `n` prints of a sound that is like no other `seed`'s.
fn sound(seed: u64, n: usize) -> Vec<Print> {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..n)
        .map(|_| {
            std::array::from_fn(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                (x >> 40) as f32 / (1u64 << 23) as f32 - 1.0
            })
        })
        .collect()
}

const SILENCE: Print = [0.0; BANDS];

/// The same sound after another encoder.
fn encoded(prints: &[Print]) -> Vec<Print> {
    let noise = sound(99, prints.len());
    prints
        .iter()
        .zip(&noise)
        .map(|(p, n)| std::array::from_fn(|b| 0.8 * p[b] + 0.5 * n[b]))
        .collect()
}

fn history(prints: &[Print]) -> History {
    let mut h = History::new(KEEP);
    h.push(prints);
    h
}

/// The jumps of an output made of these parts, one second at a time.
fn jumps(program: &[Print], parts: &[&[Print]]) -> (Vec<Jump>, Tracker) {
    let (h, mut t) = (history(program), Tracker::default());
    let out = encoded(&parts.concat());
    let j = out.chunks(RATE).flat_map(|s| t.push(s, &h)).collect();
    (j, t)
}

/// The place of a change is right within this many prints.
fn close(a: u64, b: u64) {
    assert!(a.abs_diff(b) <= 5, "{a} is not close to {b}");
}

#[test]
fn an_output_that_plays_on_never_jumps() {
    let p = sound(1, 4000);
    let (j, t) = jumps(&p, &[&p[1000..]]);
    assert_eq!(j, []);
    assert_eq!(t.place(), Some(1000));
    assert_eq!(t.unmatched_secs(), 0.0);
}

#[test]
fn a_missing_passage_is_a_skip() {
    let p = sound(1, 5000);
    let (j, t) = jumps(&p, &[&p[500..2000], &p[2600..4600]]);
    assert_eq!(j.len(), 1, "{j:?}");
    assert_eq!(j[0].kind, Kind::Skip);
    assert!((j[0].secs - 12.0).abs() < 0.1, "{j:?}");
    assert!(j[0].between < 0.1, "{j:?}");
    close(j[0].output, 1500);
    close(j[0].program, 2600);
    assert_eq!(t.place(), Some(1100));
}

#[test]
fn a_passage_played_again_is_a_repeat() {
    let p = sound(1, 4000);
    let (j, t) = jumps(&p, &[&p[500..2000], &p[1700..3500]]);
    assert_eq!(j.len(), 1, "{j:?}");
    assert_eq!(j[0].kind, Kind::Repeat);
    assert!((j[0].secs - 6.0).abs() < 0.1, "{j:?}");
    close(j[0].output, 1500);
    close(j[0].program, 1700);
    assert_eq!(t.place(), Some(200));
}

/// The history starts empty when Restreamer restarts during an event, and the
/// output is minutes behind: its sound is not in there yet. A later verse of
/// the same song is, and matches. Seen on the archive of 20.12.2026.
#[test]
fn a_verse_heard_before_the_history_began_is_no_repeat() {
    let verse = sound(5, 700);
    let mut p = sound(1, 4000);
    p[1000..1700].copy_from_slice(&verse);
    let (j, t) = jumps(&p, &[&verse, &p[..900]]);
    assert_eq!(j, []);
    assert_eq!(t.place(), Some(-700));
}

/// Over a minute at one place is no verse: that was the program.
#[test]
fn a_repeat_after_a_long_match_is_told_even_from_the_start_of_the_history() {
    let long = sound(5, 3500);
    let mut p = sound(1, 6000);
    p[1000..4500].copy_from_slice(&long);
    let (j, _) = jumps(&p, &[&long, &p[..900]]);
    assert_eq!(j.len(), 1, "{j:?}");
    assert_eq!(j[0].kind, Kind::Repeat);
}

/// How long a verse may be, and where the history has to begin.
#[test]
fn the_edges_of_a_verse_before_the_history() {
    // The output plays `lead` of something else, `len` of the verse, then the
    // program from `on`.
    let told = |lead: usize, len: usize, on: usize| {
        let (verse, other) = (sound(5, len), sound(7, lead));
        let mut p = sound(1, 6000);
        p[1500..1500 + len].copy_from_slice(&verse);
        exact(&p, &[&other, &verse, &p[on..on + 900]]).len()
    };
    // The last window that still matches ends one step after the verse: 59 s
    // are a verse, 60 s are the program.
    assert_eq!((told(0, 2900, 0), told(0, 2950, 0)), (0, 1));
    // The time counts from where the verse was found.
    assert_eq!(told(1500, 2000, 0), 0);
    // The history begins just where the output began: nothing was unseen.
    assert_eq!((told(0, 700, 699), told(0, 700, 700)), (0, 1));
}

/// The rescue graphic, or a picture that froze; nothing of the program is
/// lost.
#[test]
fn something_else_in_between_is_a_pause() {
    let p = sound(1, 4000);
    for other in [sound(7, 500), vec![SILENCE; 500]] {
        let (j, _) = jumps(&p, &[&p[500..2000], &other, &p[2000..3500]]);
        assert_eq!(j.len(), 1, "{j:?}");
        assert_eq!(j[0].kind, Kind::Pause);
        assert!((j[0].secs - 10.0).abs() < 0.2, "{j:?}");
        assert_eq!((j[0].moved, j[0].between), (-10.0, j[0].secs));
        close(j[0].output, 2000);
        close(j[0].program, 2000);
    }
}

/// The length of what is missing is only sure without the stretch in between:
/// that can be the program too, too weak to tell.
#[test]
fn other_sound_before_a_skip_is_told_beside_it() {
    let p = sound(1, 4000);
    for gap in [100, 300] {
        let (j, _) = jumps(&p, &[&p[500..2000], &vec![SILENCE; gap], &p[2500..3500]]);
        assert_eq!(j.len(), 1, "{j:?}");
        assert_eq!(j[0].kind, Kind::Skip);
        let between = gap as f32 / 50.0;
        assert_eq!(j[0].secs, 10.0 - between, "{j:?}");
        assert_eq!(j[0].moved, j[0].secs);
        assert!((j[0].between - between).abs() < 0.2, "{j:?}");
    }
    // 4 s of nothing, then 2 s too far: the longer one gives it its name.
    let (j, _) = jumps(&p, &[&p[500..2000], &[SILENCE; 200], &p[2100..3500]]);
    assert_eq!(j.len(), 1, "{j:?}");
    assert_eq!((j[0].kind, j[0].moved), (Kind::Pause, -2.0));
    assert!((j[0].secs - 4.0).abs() < 0.2, "{j:?}");
    // 2 s of nothing, then 6 s back.
    let (j, _) = jumps(&p, &[&p[500..2000], &[SILENCE; 100], &p[1700..3500]]);
    assert_eq!(j.len(), 1, "{j:?}");
    assert_eq!((j[0].kind, j[0].moved), (Kind::Repeat, -8.0));
    assert!((j[0].secs - 6.0).abs() < 0.2, "{j:?}");
}

#[test]
fn a_small_shift_is_followed_without_a_word() {
    let p = sound(1, 4000);
    let (j, t) = jumps(&p, &[&p[500..2000], &p[2010..3500]]);
    assert_eq!(j, []);
    assert_eq!(t.place(), Some(510));
}

/// A clip in a loop is at many places: no place is better than a wrong one.
#[test]
fn a_loop_has_no_place_and_no_jump() {
    let (clip, p) = (sound(3, 300), sound(1, 2000));
    let program = [&clip[..], &clip, &clip, &clip, &clip, &p].concat();
    let (j, t) = jumps(&program, &[&clip, &clip, &clip]);
    assert_eq!(j, []);
    assert_eq!(t.place(), None);
    assert_eq!(t.unmatched_secs(), 18.0);
    // Then the program itself: one place, and still no jump.
    let (j, t) = jumps(&program, &[&clip, &clip, &clip, &p]);
    assert_eq!(j, []);
    assert_eq!(t.place(), Some(600));
}

#[test]
fn a_foreign_sound_has_no_place() {
    let (j, t) = jumps(&sound(1, 3000), &[&sound(2, 1000)]);
    assert_eq!(j, []);
    assert_eq!(t.place(), None);
    assert_eq!(t.unmatched_secs(), 20.0);
}

/// A few seconds that sound like another place: it takes three windows in
/// a row.
#[test]
fn a_short_echo_of_another_place_is_no_jump() {
    let p = sound(1, 4000);
    let (j, t) = jumps(&p, &[&p[500..2000], &p[3000..3150], &p[2150..3500]]);
    assert_eq!(j, []);
    assert_eq!(t.place(), Some(500));
}

/// The first window is looked up at once, and the third one decides.
#[test]
fn a_place_takes_three_windows() {
    let p = sound(1, 1000);
    let mut t = Tracker::default();
    t.push(&p[100..399], &history(&p));
    assert_eq!(t.place(), None, "two windows and 49 prints");
    t.push(&p[399..400], &history(&p));
    assert_eq!(t.place(), Some(100));
}

/// The jumps of an output made of these parts, as it is.
fn exact(program: &[Print], parts: &[&[Print]]) -> Vec<Jump> {
    Tracker::default().push(&parts.concat(), &history(program))
}

/// A silence that both places have belongs to neither of them.
#[test]
fn the_edges_of_a_jump_are_exact() {
    let (a, b, c) = (sound(1, 1000), sound(2, 500), sound(4, 1000));
    let pause = vec![SILENCE; 100];
    let p = [&a[..], &pause, &b, &pause, &c].concat();
    let jump = Jump {
        kind: Kind::Skip,
        secs: 12.0,
        moved: 12.0,
        between: 2.0,
        output: 1100,
        program: 1700,
    };
    assert_eq!(exact(&p, &[&a, &pause, &c]), [jump]);
}

/// Another sound, and then the program goes on 0.2 s too early: a pause and
/// nothing else.
#[test]
fn a_small_shift_gives_no_jump_its_name() {
    let (p, other) = (sound(1, 3000), sound(7, 100));
    let pause = Jump {
        kind: Kind::Pause,
        secs: 2.0,
        moved: -2.2,
        between: 2.0,
        output: 1100,
        program: 990,
    };
    assert_eq!(exact(&p, &[&p[..1000], &other, &p[990..]]), [pause]);
    assert_eq!(exact(&p, &[&p[..1000], &other[..10], &p[990..]]), []);
}

/// Sound that changes slowly is like itself a moment later: that is no other
/// place.
#[test]
fn a_slow_sound_has_one_place() {
    let slow: Vec<Print> = sound(1, 60).iter().flat_map(|x| vec![*x; 20]).collect();
    let mut t = Tracker::default();
    t.push(&slow[200..800], &history(&slow));
    assert_eq!(t.place(), Some(200));
}

/// The same 1.5 s four times: 4 s of it can be at two places.
#[test]
fn two_places_close_to_each_other_are_no_place() {
    let beat = sound(3, 75).repeat(4);
    let p = [&sound(1, 500)[..], &beat, &sound(2, 500)].concat();
    let mut out = History::new(KEEP);
    out.push(&beat[..WINDOW]);
    let win = out.window(0, WINDOW).unwrap();
    assert_eq!(search(&win, 0, &history(&p)), None);
}

/// Live on 19.12.2026, on music made of loops: the output was 5 s ahead of the
/// program we had, and its last loop was taken for a repeat of an earlier one.
#[test]
fn an_output_ahead_of_the_program_is_not_looked_up() {
    let p = [sound(9, 200), sound(1, 600), sound(2, 600), sound(1, 600)].concat();
    let (mut h, mut t) = (History::new(KEEP), Tracker::default());
    h.push(&p[..450]);
    for at in (200..1700).step_by(RATE) {
        h.push(&p[at + 250..at + 250 + RATE]);
        assert_eq!(t.push(&p[at..at + RATE], &h), [], "behind, {at}");
    }
    // The ingest stops, the output plays on.
    assert_eq!(t.push(&p[1700..], &h), []);
    for at in (800..1300).step_by(RATE) {
        assert_eq!(t.push(&p[at..at + RATE], &h), [], "ahead, {at}");
    }
    assert_eq!((t.place(), h.end()), (Some(200), 1950));
}

#[test]
fn silence_says_nothing() {
    let p = [sound(1, 1000), vec![SILENCE; 1000], sound(2, 1000)].concat();
    let (j, t) = jumps(&p, &[&p[..3000]]);
    assert_eq!(j, []);
    assert_eq!(t.place(), Some(0));
    let (h, mut t) = (history(&p), Tracker::default());
    assert_eq!(t.push(&[SILENCE; 500], &h), []);
    assert_eq!(t.place(), None);
}

/// The noise of an encoder in a silent passage must not be looked up; a quiet
/// speaker must.
#[test]
fn how_quiet_a_sound_may_be() {
    let p = sound(1, 1000);
    let place = |gain: f32| {
        let mut t = Tracker::default();
        let out: Vec<Print> = p[200..800].iter().map(|x| x.map(|v| v * gain)).collect();
        t.push(&out, &history(&p));
        t.place()
    };
    // `sound` has an energy of about 1070 in a window.
    assert_eq!(place(0.3), Some(200), "96");
    assert_eq!(place(0.15), None, "24");
}

/// Ten onsets per second are an energy of exactly 40 in every window.
#[test]
fn the_quietest_sound_that_is_looked_up() {
    let at = sound(7, 12 * RATE);
    let p: Vec<Print> = (0..at.len())
        .map(|i| {
            let mut x = SILENCE;
            if i % 5 == 0 {
                x[(at[i][0].abs() * BANDS as f32) as usize % BANDS] = 1.0;
            }
            x
        })
        .collect();
    let mut t = Tracker::default();
    t.push(&p, &history(&p));
    assert_eq!(t.output.window(0, WINDOW).unwrap().energy, QUIET);
    assert_eq!(t.place(), Some(0));
}

#[test]
fn the_size_of_the_pieces_does_not_matter() {
    let p = sound(1, 4000);
    let h = history(&p);
    let out = encoded(&[&p[500..1500], &p[2000..3500]].concat());
    let run = |piece: usize| {
        let mut t = Tracker::default();
        let j: Vec<Jump> = out.chunks(piece).flat_map(|s| t.push(s, &h)).collect();
        (j, t.place())
    };
    assert_eq!(run(out.len()), run(7));
    assert_eq!(run(out.len()).0.len(), 1);
}

/// YouTube shows the program up to some minutes after the ingest got it.
#[test]
fn a_quarter_of_an_hour_is_kept() {
    let mut t = Tracker::default();
    t.push(&vec![SILENCE; KEEP], &History::new(1));
    assert_eq!(KEEP, 15 * 60 * 50);
    assert_eq!((t.output.start(), t.end()), (0, 45_000));
}
