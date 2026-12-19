//! The audio tags of the ingest, for one listener beside the delivery (#467):
//! the output watch compares them with what YouTube gives out.
//!
//! The writer is the `MediaReceiver` on the ingest thread. It never waits: a
//! listener that is behind misses tags, and is told how many.

use std::sync::OnceLock;
use std::sync::atomic::{AtomicU32, Ordering};

use tokio::sync::mpsc;

/// About 20 s of sound.
const QUEUE: usize = 1000;

#[derive(Debug, PartialEq)]
pub struct SoundTag {
    /// How many tags were missed since the last one.
    pub lost: u32,
    /// The RTMP audio tag, its two header bytes included.
    pub data: Vec<u8>,
}

#[derive(Debug, Default)]
pub struct IngestSound {
    listener: OnceLock<mpsc::Sender<SoundTag>>,
    lost: AtomicU32,
}

impl IngestSound {
    /// The tags from now on. `None`: somebody listens already.
    pub fn listen(&self) -> Option<mpsc::Receiver<SoundTag>> {
        let (tx, rx) = mpsc::channel(QUEUE);
        self.listener.set(tx).ok().map(|()| rx)
    }

    /// The next tag of the ingest; nothing happens without a listener.
    pub fn offer(&self, tag: &[u8]) {
        let Some(tx) = self.listener.get() else {
            return;
        };
        match tx.try_reserve() {
            Ok(place) => place.send(SoundTag {
                lost: self.lost.swap(0, Ordering::Relaxed),
                data: tag.to_vec(),
            }),
            Err(_) => {
                self.lost.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_listener_gets_every_tag() {
        let s = IngestSound::default();
        s.offer(&[1]);
        let mut rx = s.listen().unwrap();
        assert!(s.listen().is_none());
        s.offer(&[2]);
        s.offer(&[3, 4]);
        let tag = |data: &[u8]| SoundTag {
            lost: 0,
            data: data.to_vec(),
        };
        assert_eq!(rx.try_recv().unwrap(), tag(&[2]));
        assert_eq!(rx.try_recv().unwrap(), tag(&[3, 4]));
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn every_clone_of_the_ingest_state_has_the_same_sound() {
        let state = crate::models::InpointState::new();
        let mut rx = state.sound().listen().unwrap();
        state.clone().sound().offer(&[7]);
        assert_eq!(rx.try_recv().unwrap().data, [7]);
    }

    #[test]
    fn a_slow_listener_is_told_what_it_missed() {
        let s = IngestSound::default();
        let mut rx = s.listen().unwrap();
        for _ in 0..QUEUE + 7 {
            s.offer(&[1]);
        }
        let got: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
        assert_eq!(got.len(), QUEUE);
        assert!(got.iter().all(|t| t.lost == 0));
        s.offer(&[2]);
        s.offer(&[3]);
        assert_eq!(rx.try_recv().unwrap().lost, 7);
        assert_eq!(rx.try_recv().unwrap().lost, 0);
    }
}
