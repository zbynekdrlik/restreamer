//! ChunkRegistry — in-memory chunk-availability tracker with async wake.
//!
//! Owns the source of truth for "is chunk N on disk and ready to read?".
//! `DownloadService` calls `mark_available` after the file rename;
//! `DiskCacheFetcher` calls `wait_for_chunk` to block until ready.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

#[derive(Debug, Clone, PartialEq)]
pub enum ChunkAvailability {
    Available {
        size_bytes: u64,
    },
    NotFound,
    InFlight,
    Evicted,
    /// Terminal failure: the download task gave up this ATTEMPT after a
    /// bounded number of consecutive S3 errors (#284). Waiters wake
    /// immediately instead of blocking on an InFlight slot forever; the
    /// OUTER retry loops (producer backoff, prefetch re-request) own any
    /// further retries — `mark_in_flight` resets this state on the next
    /// request, so the system as a whole never gives up on transient
    /// errors (#184), while no single fetch can park its caller.
    Failed {
        error: String,
    },
}

/// Per-chunk slot. The Notify wakes any pending `wait_for_chunk` once
/// `state` transitions to a terminal value (Available / NotFound /
/// Evicted / Failed).
struct Slot {
    state: ChunkAvailability,
    notify: Arc<Notify>,
}

impl Slot {
    /// A fetch ended without the chunk. A chunk that is on disk stays
    /// available: the streaming computer handed it over while the fetch still
    /// hung (#459).
    fn fail(&mut self, outcome: ChunkAvailability) {
        if !matches!(self.state, ChunkAvailability::Available { .. }) {
            self.state = outcome;
        }
    }
}

pub struct ChunkRegistry {
    inner: Mutex<BTreeMap<i64, Slot>>,
}

impl ChunkRegistry {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(BTreeMap::new()),
        })
    }

    /// Mark a chunk as available on disk with the given byte size.
    /// Wakes all pending waiters. Safe to call from both sync and async contexts.
    pub fn mark_available(self: &Arc<Self>, chunk_id: i64, size_bytes: u64) {
        let notify = {
            let mut g = self.inner.lock().unwrap();
            let slot = g.entry(chunk_id).or_insert_with(|| Slot {
                state: ChunkAvailability::InFlight,
                notify: Arc::new(Notify::new()),
            });
            slot.state = ChunkAvailability::Available { size_bytes };
            Arc::clone(&slot.notify)
        };
        notify.notify_waiters();
    }

    pub fn mark_not_found(self: &Arc<Self>, chunk_id: i64) {
        let notify = {
            let mut g = self.inner.lock().unwrap();
            let slot = g.entry(chunk_id).or_insert_with(|| Slot {
                state: ChunkAvailability::InFlight,
                notify: Arc::new(Notify::new()),
            });
            slot.fail(ChunkAvailability::NotFound);
            Arc::clone(&slot.notify)
        };
        notify.notify_waiters();
    }

    /// Mark a chunk's CURRENT fetch attempt as failed after bounded retries
    /// (#284). Wakes all pending waiters so callers surface the error to
    /// their own retry/rescue logic instead of blocking indefinitely.
    pub fn mark_failed(self: &Arc<Self>, chunk_id: i64, error: String) {
        let notify = {
            let mut g = self.inner.lock().unwrap();
            let slot = g.entry(chunk_id).or_insert_with(|| Slot {
                state: ChunkAvailability::InFlight,
                notify: Arc::new(Notify::new()),
            });
            slot.fail(ChunkAvailability::Failed { error });
            Arc::clone(&slot.notify)
        };
        notify.notify_waiters();
    }

    pub fn mark_evicted(self: &Arc<Self>, chunk_id: i64) {
        let notify = {
            let mut g = self.inner.lock().unwrap();
            let slot = g.entry(chunk_id).or_insert_with(|| Slot {
                state: ChunkAvailability::InFlight,
                notify: Arc::new(Notify::new()),
            });
            slot.state = ChunkAvailability::Evicted;
            Arc::clone(&slot.notify)
        };
        notify.notify_waiters();
    }

    /// Set the slot to InFlight, ALWAYS — even if a previous fetch
    /// already terminated (NotFound / Evicted). Without this active
    /// reset, the fetcher's evicted-chunk refetch (or any re-request)
    /// against a chunk that previously 404'd would observe stale NotFound
    /// state via `wait_for_chunk` and never block on the new in-flight
    /// fetch (#184).
    pub fn mark_in_flight(self: &Arc<Self>, chunk_id: i64) {
        let mut g = self.inner.lock().unwrap();
        let slot = g.entry(chunk_id).or_insert_with(|| Slot {
            state: ChunkAvailability::InFlight,
            notify: Arc::new(Notify::new()),
        });
        slot.state = ChunkAvailability::InFlight;
    }

    pub fn exists(&self, chunk_id: i64) -> bool {
        // Synchronous best-effort check: callers use this as a fast-path
        // skip before issuing async wait. Uses try_lock to avoid blocking;
        // returns false on contention rather than wait.
        match self.inner.try_lock() {
            Ok(g) => matches!(
                g.get(&chunk_id).map(|s| &s.state),
                Some(ChunkAvailability::Available { .. })
            ),
            Err(_) => false,
        }
    }

    /// Block until the chunk reaches a terminal state. Returns the state.
    ///
    /// Race-safe pattern: the `Notified` future is created and `enable`d
    /// BEFORE the state check, so concurrent `mark_*` calls cannot fire
    /// `notify_waiters()` in the gap and lose the wake.
    pub async fn wait_for_chunk(self: &Arc<Self>, chunk_id: i64) -> ChunkAvailability {
        loop {
            // 1. Get-or-create the slot's Notify Arc, drop the lock immediately.
            let notify_arc = {
                let mut g = self.inner.lock().unwrap();
                let slot = g.entry(chunk_id).or_insert_with(|| Slot {
                    state: ChunkAvailability::InFlight,
                    notify: Arc::new(Notify::new()),
                });
                Arc::clone(&slot.notify)
            };

            // 2. Register the waiter BEFORE checking state. `enable` polls the
            //    future once so any subsequent `notify_waiters` reaches it.
            let notified = notify_arc.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            // 3. Check state under the lock again. If terminal, return now;
            //    any concurrent `notify_waiters` either already woke us
            //    (we just don't await) or transitioned the state we now see.
            {
                let g = self.inner.lock().unwrap();
                if let Some(slot) = g.get(&chunk_id) {
                    if !matches!(slot.state, ChunkAvailability::InFlight) {
                        return slot.state.clone();
                    }
                }
            }

            // 4. Still InFlight — wait for the wake. If `mark_*` fired between
            //    steps 2 and 3, the Notified holds the wake permit and this
            //    returns immediately, then we re-check on the next iteration.
            notified.await;
        }
    }

    /// The highest chunk id known to be on S3: the highest slot that is
    /// `Available` (#459: a 404 below it is a hole, not the live edge).
    /// `None` when no chunk is available yet, or the lock is contended.
    pub fn max_available(&self) -> Option<i64> {
        let g = self.inner.try_lock().ok()?;
        g.iter()
            .rev()
            .find(|(_, s)| matches!(s.state, ChunkAvailability::Available { .. }))
            .map(|(id, _)| *id)
    }

    /// Non-blocking snapshot of the chunk's current state. Returns None
    /// if the registry has no record of this chunk_id yet, or if the
    /// internal lock is contended (matches `exists`'s try_lock pattern).
    /// Used by tests + production code that needs to peek without
    /// awaiting a terminal state.
    pub fn peek(&self, chunk_id: i64) -> Option<ChunkAvailability> {
        match self.inner.try_lock() {
            Ok(g) => g.get(&chunk_id).map(|s| s.state.clone()),
            Err(_) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn max_available_is_the_highest_available_slot() {
        let r = ChunkRegistry::new();
        assert_eq!(r.max_available(), None, "nothing available yet");
        r.mark_available(5, 1);
        r.mark_available(9, 1);
        r.mark_not_found(12);
        r.mark_in_flight(11);
        r.mark_failed(10, "x".into());
        assert_eq!(
            r.max_available(),
            Some(9),
            "404 / running / failed slots above it do not count"
        );
        r.mark_evicted(9);
        assert_eq!(r.max_available(), Some(5));
    }

    #[test]
    fn a_fetch_that_ends_late_does_not_take_a_chunk_away() {
        // #459: the chunk was handed over while its fetch still hung.
        let r = ChunkRegistry::new();
        r.mark_in_flight(5);
        r.mark_available(5, 10);
        r.mark_failed(5, "timed out".into());
        assert!(r.exists(5));
        r.mark_not_found(5);
        assert!(r.exists(5));
        // A new fetch (its file was evicted) may fail again.
        r.mark_in_flight(5);
        r.mark_not_found(5);
        assert_eq!(r.peek(5), Some(ChunkAvailability::NotFound));
    }

    #[tokio::test]
    async fn wait_for_chunk_returns_immediately_when_already_available() {
        let r = ChunkRegistry::new();
        r.mark_available(42, 1024);
        let got = tokio::time::timeout(Duration::from_millis(50), r.wait_for_chunk(42))
            .await
            .expect("should not block");
        assert!(matches!(
            got,
            ChunkAvailability::Available { size_bytes: 1024 }
        ));
    }

    #[tokio::test]
    async fn wait_for_chunk_blocks_until_mark_available() {
        let r = ChunkRegistry::new();
        let r2 = r.clone();
        let waiter = tokio::spawn(async move { r2.wait_for_chunk(7).await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!waiter.is_finished(), "must block until mark_available");
        r.mark_available(7, 2048);
        let got = tokio::time::timeout(Duration::from_millis(100), waiter)
            .await
            .expect("must wake")
            .expect("task panicked");
        assert!(matches!(
            got,
            ChunkAvailability::Available { size_bytes: 2048 }
        ));
    }

    #[tokio::test]
    async fn mark_failed_wakes_waiters_and_returns_failed() {
        // #284: bounded-attempt exhaustion must WAKE waiters (pre-fix the
        // slot stayed InFlight forever and waiters parked indefinitely).
        let r = ChunkRegistry::new();
        let r2 = r.clone();
        let waiter = tokio::spawn(async move { r2.wait_for_chunk(9).await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!waiter.is_finished(), "must block while InFlight");
        r.mark_failed(9, "s3 exploded".to_string());
        let got = tokio::time::timeout(Duration::from_millis(100), waiter)
            .await
            .expect("mark_failed must wake waiters")
            .expect("task panicked");
        match got {
            ChunkAvailability::Failed { error } => assert_eq!(error, "s3 exploded"),
            other => panic!("expected Failed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn mark_in_flight_resets_failed_state() {
        // #184/#284: a retry against a previously-Failed chunk must block
        // on the NEW fetch, not observe the stale Failed terminal state.
        let r = ChunkRegistry::new();
        r.mark_failed(5, "first attempt failed".to_string());
        r.mark_in_flight(5);
        assert_eq!(r.peek(5), Some(ChunkAvailability::InFlight));
    }

    #[tokio::test]
    async fn wait_for_chunk_returns_not_found_when_marked() {
        let r = ChunkRegistry::new();
        r.mark_not_found(99);
        let got = r.wait_for_chunk(99).await;
        assert!(matches!(got, ChunkAvailability::NotFound));
    }

    #[tokio::test]
    async fn wait_for_chunk_returns_evicted_after_eviction() {
        let r = ChunkRegistry::new();
        r.mark_available(5, 1000);
        r.mark_evicted(5);
        let got = r.wait_for_chunk(5).await;
        assert!(matches!(got, ChunkAvailability::Evicted));
    }

    #[tokio::test]
    async fn concurrent_waiters_all_wake_on_single_mark_available() {
        let r = ChunkRegistry::new();
        let mut handles = Vec::new();
        for _ in 0..6 {
            let r2 = r.clone();
            handles.push(tokio::spawn(async move { r2.wait_for_chunk(11).await }));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        r.mark_available(11, 512);
        for h in handles {
            let got = tokio::time::timeout(Duration::from_millis(100), h)
                .await
                .expect("waiter must wake")
                .expect("task panicked");
            assert!(matches!(
                got,
                ChunkAvailability::Available { size_bytes: 512 }
            ));
        }
    }

    #[test]
    fn exists_returns_false_for_unknown_chunk() {
        let r = ChunkRegistry::new();
        assert!(!r.exists(404));
    }

    #[test]
    fn exists_returns_true_after_mark_available() {
        let r = ChunkRegistry::new();
        r.mark_available(7, 100);
        assert!(r.exists(7));
    }
}
