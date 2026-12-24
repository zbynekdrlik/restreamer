//! The last minutes of prints, addressed by their place since the start.

use crate::print::Print;

/// Prints `start()..end()`; older ones are dropped.
pub struct History {
    keep: usize,
    first: u64,
    prints: Vec<Print>,
    /// `energy[i]` = the energy of all prints before `prints[i]`.
    energy: Vec<f64>,
}

impl History {
    /// Keeps at least the last `keep` prints.
    pub fn new(keep: usize) -> Self {
        Self {
            keep,
            first: 0,
            prints: Vec::new(),
            energy: vec![0.0],
        }
    }

    pub fn start(&self) -> u64 {
        self.first
    }

    pub fn end(&self) -> u64 {
        self.first + self.prints.len() as u64
    }

    pub fn push(&mut self, prints: &[Print]) {
        for p in prints {
            let e =
                self.energy[self.prints.len()] + f64::from(p.iter().map(|x| x * x).sum::<f32>());
            self.prints.push(*p);
            self.energy.push(e);
        }
        // In big steps: a drain moves everything that stays.
        if self.prints.len() > 2 * self.keep {
            let old = self.prints.len() - self.keep;
            self.prints.drain(..old);
            self.energy.drain(..old);
            self.first += old as u64;
        }
    }

    /// The `len` prints from `at`, when all of them are here.
    pub fn window(&self, at: i64, len: usize) -> Option<Window<'_>> {
        let from = usize::try_from(at.checked_sub_unsigned(self.first)?).ok()?;
        let prints = self.prints.get(from..from + len)?;
        Some(Window {
            prints,
            energy: (self.energy[from + len] - self.energy[from]) as f32,
        })
    }
}

#[derive(Clone, Copy)]
pub struct Window<'a> {
    pub prints: &'a [Print],
    pub energy: f32,
}

impl Window<'_> {
    /// How alike two windows are: 1 = the same sound, around 0 = unrelated.
    pub fn score(&self, other: &Self) -> f32 {
        dot(self.prints, other.prints) / (self.energy * other.energy).sqrt().max(1e-6)
    }
}

pub fn dot(a: &[Print], b: &[Print]) -> f32 {
    a.iter()
        .zip(b)
        .map(|(x, y)| x.iter().zip(y).map(|(p, q)| p * q).sum::<f32>())
        .sum()
}

#[cfg(test)]
#[path = "history_tests.rs"]
mod tests;
