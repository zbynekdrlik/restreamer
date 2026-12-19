//! AAC frames in, prints out: the same way for the program and the outputs.

use crate::aac::{Decoder, FRAME, Format};
use crate::print::{Print, Printer};

/// The ear for one stream of AAC frames.
#[derive(Default)]
pub struct Ear {
    stream: Option<(Decoder, Printer)>,
    samples: Vec<f32>,
}

impl Ear {
    /// The frames from here on have this format.
    pub fn set_format(&mut self, format: Format) {
        if self.stream.as_ref().map(|(d, _)| d.format()) != Some(format) {
            self.stream = Decoder::new(format).map(|d| (d, Printer::new(format.rate)));
        }
    }

    /// Appends the prints that `frame` completes to `out`.
    pub fn hear(&mut self, frame: &[u8], out: &mut Vec<Print>) {
        if let Some((decoder, printer)) = &mut self.stream {
            self.samples.clear();
            decoder.decode(frame, &mut self.samples);
            printer.push(&self.samples, out);
        }
    }

    /// This many frames never came: silence keeps the place.
    pub fn miss(&mut self, frames: u32, out: &mut Vec<Print>) {
        if let Some((_, printer)) = &mut self.stream {
            printer.push(&vec![0.0; frames as usize * FRAME], out);
        }
    }
}

#[cfg(test)]
#[path = "sound_tests.rs"]
mod tests;
