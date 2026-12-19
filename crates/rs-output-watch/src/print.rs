//! The fingerprint of a sound: 50 times per second, how much louder each of 16
//! bands got. Onsets survive another codec, bitrate and gain; levels do not.

use std::sync::Arc;

use rustfft::num_complex::Complex32;
use rustfft::{Fft, FftPlanner};

/// Prints per second of sound.
pub const RATE: usize = 50;
pub const BANDS: usize = 16;

pub type Print = [f32; BANDS];

/// The bands cover speech and music that every AAC rendition keeps.
const LOW_HZ: f32 = 100.0;
const HIGH_HZ: f32 = 4000.0;

/// Power added to every band (samples are -1..1): codec noise in a silence
/// must not look like onsets.
const FLOOR: f32 = 1e-3;

/// Turns the mono samples of one stream into prints.
pub struct Printer {
    hop: usize,
    edges: [usize; BANDS + 1],
    window: Vec<f32>,
    fft: Arc<dyn Fft<f32>>,
    samples: Vec<f32>,
    last: Option<Print>,
}

impl Printer {
    pub fn new(sample_rate: u32) -> Self {
        let hop = sample_rate as usize / RATE;
        let len = 2 * hop;
        let hz = sample_rate as f32 / len as f32;
        let edges = std::array::from_fn(|i| {
            let f = LOW_HZ * (HIGH_HZ / LOW_HZ).powf(i as f32 / BANDS as f32);
            // The lowest bands are narrower than one FFT bin: each gets its own.
            ((f / hz) as usize).max(2 + i)
        });
        let window = (0..len)
            .map(|i| 0.5 - 0.5 * (std::f32::consts::TAU * i as f32 / len as f32).cos())
            .collect();
        Self {
            hop,
            edges,
            window,
            fft: FftPlanner::new().plan_fft_forward(len),
            samples: Vec::new(),
            last: None,
        }
    }

    /// Takes the next `samples` and appends every finished print to `out`.
    pub fn push(&mut self, samples: &[f32], out: &mut Vec<Print>) {
        for piece in samples.chunks(self.hop) {
            self.samples.extend_from_slice(piece);
            // One print at most: a piece is no longer than the hop.
            if self.samples.len() >= self.window.len() {
                out.push(self.print());
                self.samples.drain(..self.hop);
            }
        }
    }

    /// The print of the first window of `samples`.
    fn print(&mut self) -> Print {
        let mut b: Vec<Complex32> = self
            .samples
            .iter()
            .zip(&self.window)
            .map(|(s, w)| Complex32::new(s * w, 0.0))
            .collect();
        self.fft.process(&mut b);
        let level: Print = std::array::from_fn(|i| {
            let p: f32 = b[self.edges[i]..self.edges[i + 1]]
                .iter()
                .map(|c| c.norm_sqr())
                .sum();
            (p / self.hop as f32 + FLOOR).ln()
        });
        let last = self.last.replace(level).unwrap_or(level);
        std::array::from_fn(|i| level[i] - last[i])
    }
}

#[cfg(test)]
#[path = "print_tests.rs"]
mod tests;
