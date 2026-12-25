//! Follows where in our program one output is, and tells when it jumps.
//!
//! An output window (4 s) is looked up in the program's history. While the
//! output plays on, its place (`program slot - output slot`) stays the same.

use serde::Serialize;

use crate::history::{History, dot};
use crate::print::{Print, RATE};

/// How much sound is kept: the program is ingested minutes before YouTube
/// shows it, and a pause can last some minutes more.
pub const KEEP: usize = 15 * 60 * RATE;

const WINDOW: usize = 4 * RATE;
const STEP: u64 = RATE as u64;

/// Two windows of the same sound score at least this after YouTube's encoder.
/// Measured on the service of 17.12.2026 and on news of 19.12.2026: the same
/// sound 0.85-1, a window's best place in other sound up to 0.39.
const MATCH: f32 = 0.6;

/// Print by print, two sounds at a known place are the same when they are at
/// least this alike. Lower than [`MATCH`]: there is no best of 45000 places to
/// beat, and a passage that matches weakly is still no other sound.
const LIKE: f32 = 0.4;

/// A new place counts only when no other place comes this close: a clip that
/// plays in a loop matches in every round, in some rounds better than in others
/// (where the slots lie: 0.85-1).
const MARGIN: f32 = 0.25;

/// Windows in a row (1 s apart) that must agree on a new place.
const CONFIRM: u32 = 3;

/// A shift up to this is followed silently (rounding, a trimmed frame).
const NEAR: i64 = RATE as i64 / 5;

/// With no idea where the output is, the whole history is searched only every
/// so many steps (45000 places cost ~40 ms of CPU).
const SEARCH_EVERY: u64 = 3;

/// A verse of a song is like another one for less than this.
const VERSE: u64 = 60 * RATE as u64;

/// The energy of a window of 4 s with at least some sound in it.
const QUIET: f32 = WINDOW as f32 * 0.2;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    /// A passage of the program is missing in the output.
    Skip,
    /// A passage plays again.
    Repeat,
    /// Something else, or nothing, played for a while.
    Pause,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Jump {
    pub kind: Kind,
    /// How much is missing (at least) or played again; how long a
    /// [`Kind::Pause`] took.
    pub secs: f32,
    /// How far the output moved forward in the program.
    pub moved: f32,
    /// How long it played something in between that is not at either place.
    pub between: f32,
    /// Where the program goes on, in prints since the start of the output.
    pub output: u64,
    /// The same moment in the program.
    pub program: u64,
}

struct Candidate {
    place: i64,
    /// The output window that found it.
    at: u64,
    seen: u32,
}

pub struct Tracker {
    output: History,
    next: u64,
    place: Option<i64>,
    /// The output window that found `place`.
    found: u64,
    /// The end of the last window that matched `place`.
    good_until: u64,
    candidate: Option<Candidate>,
    lost_steps: u64,
}

impl Default for Tracker {
    fn default() -> Self {
        Self {
            output: History::new(KEEP),
            next: 0,
            place: None,
            found: 0,
            good_until: 0,
            candidate: None,
            lost_steps: 0,
        }
    }
}

impl Tracker {
    /// Takes the next prints of the output.
    pub fn push(&mut self, prints: &[Print], program: &History) -> Vec<Jump> {
        self.output.push(prints);
        let mut jumps = Vec::new();
        let ready = (self.output.end() + 1).saturating_sub(WINDOW as u64);
        for at in (self.next..ready).step_by(STEP as usize) {
            jumps.extend(self.step(at, program));
            self.next = at + STEP;
        }
        jumps
    }

    /// `program slot - output slot`, once known.
    pub fn place(&self) -> Option<i64> {
        self.place
    }

    /// How many prints of the output came so far.
    pub fn end(&self) -> u64 {
        self.output.end()
    }

    /// Seconds of output since a window last matched.
    pub fn unmatched_secs(&self) -> f32 {
        (self.output.end() - self.good_until) as f32 / RATE as f32
    }

    fn step(&mut self, at: u64, program: &History) -> Option<Jump> {
        let win = self.output.window(at as i64, WINDOW)?;
        if win.energy < QUIET {
            return None;
        }
        // The best place within `NEAR` of `place`, when it matches.
        let near = |place: i64| {
            (place - NEAR..=place + NEAR)
                .filter_map(|p| Some((win.score(&program.window(at as i64 + p, WINDOW)?), p)))
                .max_by(|a, b| a.0.total_cmp(&b.0))
                .filter(|(score, _)| *score >= MATCH)
                .map(|(_, p)| p)
        };
        let end = at + WINDOW as u64;
        if self
            .place
            .is_some_and(|p| end as i64 + p > program.end() as i64)
        {
            // Our program has not come this far (the ingest stopped): what is
            // like it earlier may be another round of the same music.
            return None;
        }
        if let Some(p) = self.place.and_then(near) {
            self.place = Some(p);
            self.good_until = end;
            self.candidate = None;
            self.lost_steps = 0;
            return None;
        }
        if let Some(c) = &mut self.candidate {
            if near(c.place).is_none() {
                self.candidate = None;
                return None;
            }
            c.seen += 1;
            if c.seen < CONFIRM {
                return None;
            }
            let (new, found) = (c.place, c.at);
            let jump = self.place.and_then(|old| self.jump(old, new, end, program));
            self.place = Some(new);
            self.found = found;
            self.good_until = end;
            self.candidate = None;
            self.lost_steps = 0;
            return jump;
        }
        self.lost_steps += 1;
        if self.lost_steps % SEARCH_EVERY == 1 {
            let found = search(&win, at, program);
            self.candidate = found.map(|place| Candidate { place, at, seen: 1 });
        }
        None
    }

    /// What happened between the old place and the new one, which holds at the
    /// `end` of what was heard.
    fn jump(&self, old: i64, new: i64, end: u64, program: &History) -> Option<Jump> {
        // The old place holds until the sum of "more alike than not" is the
        // highest; the new one holds from where its sum from the end is.
        let like = |t: u64, place: i64| {
            let o = self.output.window(t as i64, 1)?;
            let p = program.window(t as i64 + place, 1)?;
            Some(dot(o.prints, p.prints) - LIKE * o.energy.midpoint(p.energy))
        };
        let held = self.good_until.saturating_sub(WINDOW as u64);
        let (mut sum, mut top, mut ended) = (0.0, 0.0, held);
        for t in held..end {
            sum += like(t, old).unwrap_or(0.0);
            if sum > top {
                top = sum;
                ended = t + 1;
            }
        }
        let (mut sum, mut top, mut began) = (0.0, 0.0, end);
        for t in (ended..end).rev() {
            sum += like(t, new).unwrap_or(0.0);
            if sum > top {
                top = sum;
                began = t;
            }
        }
        let between = (began - ended) as i64;
        let moved = new - old;
        let (kind, slots) = if moved >= NEAR {
            (Kind::Skip, moved)
        } else if -moved > between + NEAR {
            (Kind::Repeat, -moved - between)
        } else {
            (Kind::Pause, between)
        };
        // When the old place was found, the history did not reach back to the new
        // one (Restreamer had just started): the old one was only a like verse.
        let unseen = self.found as i64 + new < program.start() as i64;
        if kind == Kind::Repeat && unseen && self.good_until - self.found < VERSE {
            return None;
        }
        let secs = |slots: i64| slots as f32 / RATE as f32;
        (slots > NEAR).then_some(Jump {
            kind,
            secs: secs(slots),
            moved: secs(moved),
            between: secs(between),
            output: began,
            program: began.saturating_add_signed(new),
        })
    }
}

/// The one place in the whole history where `win` matches.
fn search(win: &crate::history::Window<'_>, at: u64, program: &History) -> Option<i64> {
    let last = program.end().checked_sub(WINDOW as u64)?;
    let first = program.start().max(last.saturating_sub(KEEP as u64));
    let scores: Vec<f32> = (first..=last)
        .filter_map(|s| Some(win.score(&program.window(s as i64, WINDOW)?)))
        .collect();
    let best = (0..scores.len()).max_by(|a, b| scores[*a].total_cmp(&scores[*b]))?;
    let apart = RATE / 2;
    let runner_up = scores
        .iter()
        .enumerate()
        .filter(|(i, _)| i.abs_diff(best) >= apart)
        .map(|(_, s)| *s)
        .fold(0.0, f32::max);
    (scores[best] >= MATCH && scores[best] - runner_up >= MARGIN)
        .then(|| (first + best as u64) as i64 - at as i64)
}

#[cfg(test)]
#[path = "tracker_tests.rs"]
mod tests;
