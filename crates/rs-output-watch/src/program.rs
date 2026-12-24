//! What we ingested: the sound of the program, as prints.

use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard};

use crate::aac::Format;
use crate::history::History;
use crate::sound::Ear;
use crate::tracker::KEEP;

/// The last minutes of the program, shared by all watches.
#[derive(Clone)]
pub struct Program(Arc<RwLock<History>>);

impl Default for Program {
    fn default() -> Self {
        Self(Arc::new(RwLock::new(History::new(KEEP))))
    }
}

impl Program {
    pub fn read(&self) -> RwLockReadGuard<'_, History> {
        self.0.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// The one writer: feed it every audio tag of the ingest.
    pub fn ear(&self) -> ProgramEar {
        ProgramEar {
            program: self.clone(),
            ear: Ear::default(),
        }
    }
}

pub struct ProgramEar {
    program: Program,
    ear: Ear,
}

impl ProgramEar {
    /// The next FLV/RTMP audio tag, after `lost` tags that did not get here.
    /// Any other codec than AAC is not heard.
    pub fn hear(&mut self, lost: u32, tag: &[u8]) {
        let mut prints = Vec::new();
        self.ear.miss(lost, &mut prints);
        match tag {
            [0xA0..=0xAF, 0, asc @ ..] => {
                if let Some(format) = Format::from_asc(asc) {
                    self.ear.set_format(format);
                }
            }
            [0xA0..=0xAF, 1, frame @ ..] => self.ear.hear(frame, &mut prints),
            _ => {}
        }
        if !prints.is_empty() {
            let mut h = self
                .program
                .0
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            h.push(&prints);
        }
    }
}

#[cfg(test)]
#[path = "program_tests.rs"]
mod tests;
