//! Which chunks the storage does not give out (#459).
//!
//! The storage can stop answering for ONE key, for minutes, on every
//! connection, while the chunks before and after it come at once (31.12.2026,
//! chunk 141). Asking the same key again does not help, so the server names
//! such a chunk and the streaming computer sends it directly
//! (`api_chunks.rs`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::time::Duration;

use tokio::time::Instant;

/// A chunk asked for this long without getting it is named. The storage
/// gives a chunk out in well under a second, a slow one in 2-3 s.
pub(crate) const OVERDUE: Duration = Duration::from_secs(5);

/// At most this many chunks are named at once.
pub(crate) const MAX_NAMED: usize = 8;

/// Since when each chunk is asked for that is not on disk.
#[derive(Default)]
pub struct Missing {
    since: Mutex<BTreeMap<i64, Instant>>,
}

impl Missing {
    /// A fetch of the chunk starts. The first one counts.
    pub fn asked(&self, chunk_id: i64) {
        self.since
            .lock()
            .unwrap()
            .entry(chunk_id)
            .or_insert_with(Instant::now);
    }

    /// The chunk is on disk.
    pub fn got(&self, chunk_id: i64) {
        self.since.lock().unwrap().remove(&chunk_id);
    }

    /// The chunks among `needed` asked for at least [`OVERDUE`] ago, lowest
    /// first. The others are forgotten: every output is past them.
    pub fn overdue(&self, needed: &BTreeSet<i64>) -> Vec<i64> {
        let mut since = self.since.lock().unwrap();
        since.retain(|id, _| needed.contains(id));
        since
            .iter()
            .filter(|(_, asked)| asked.elapsed() >= OVERDUE)
            .map(|(id, _)| *id)
            .take(MAX_NAMED)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_chunk_is_named_once_it_was_asked_for_long_enough() {
        let missing = Missing::default();
        let needed = BTreeSet::from([7, 8]);
        missing.asked(7);
        tokio::time::advance(OVERDUE - Duration::from_millis(1)).await;
        assert!(missing.overdue(&needed).is_empty());
        // Asked again: the first time counts.
        missing.asked(7);
        missing.asked(8);
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(missing.overdue(&needed), vec![7]);
        missing.got(7);
        assert!(missing.overdue(&needed).is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_chunk_nobody_needs_any_more_is_forgotten() {
        let missing = Missing::default();
        missing.asked(7);
        tokio::time::advance(OVERDUE).await;
        assert!(missing.overdue(&BTreeSet::from([8])).is_empty());
        assert!(
            missing.overdue(&BTreeSet::from([7])).is_empty(),
            "needed again, it must be asked for again first"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_lowest_chunks_come_first_and_not_all_at_once() {
        let missing = Missing::default();
        let needed: BTreeSet<i64> = (1..=20).collect();
        for id in (1..=20).rev() {
            missing.asked(id);
        }
        tokio::time::advance(OVERDUE).await;
        assert_eq!(missing.overdue(&needed), (1..=8).collect::<Vec<_>>());
    }
}
