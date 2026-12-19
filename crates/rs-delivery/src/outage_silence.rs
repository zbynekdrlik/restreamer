//! An outage without the rescue clip (#455).
//!
//! Owner request 2026-12-08: when the source drops and the buffer runs out,
//! a YouTube endpoint sends nothing, so the recording of the broadcast has
//! no outage graphic in the middle. The rescue state machine stays as it is
//! (`rust_rescue_push`: exit conditions, cushion, stats, audit rows); only
//! its pusher differs. [`Silence`] takes over the live publish, holds a
//! freeze tail on it, ends it, and from then on sends nothing.
//!
//! The tail: YouTube drops the last 9-14 s it received before an unpublish
//! (#424, `source_end_tail`). That loss must fall on padding, not on the
//! program. The keepalive already froze the live session for about 6 s
//! before the outage was confirmed; [`OUTAGE_TAIL`] adds the rest.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use rs_rtmp_push::PushError;

use crate::buffer_state::BufferState;
use crate::pushable::Pushable;

/// With the ~6 s the keepalive held, 18 s of padding: above the 14.3 s the
/// longest measured loss took.
pub(crate) const OUTAGE_TAIL: Duration = Duration::from_secs(12);

/// How long one silent "push" takes: the rescue loop re-checks its exit
/// conditions once per push.
const TICK: Duration = Duration::from_secs(1);

/// A dead session that never errors would block its write for ~15 min
/// (#467), and with it the rescue loop's exit.
const PUSH_TIMEOUT: Duration = Duration::from_secs(crate::endpoint_task::WRITE_TIMEOUT_SECS);

/// The end of the publish on such a session hangs the same way: its
/// unpublish is a write that nothing else bounds.
const END_TIMEOUT: Duration = crate::warmup_push::WARMUP_STOP_MAX_WAIT;

/// The freeze tail an outage starts with, or none when the endpoint shows the
/// clip (it publishes on a session of its own).
pub(crate) fn tail_for(
    buffer_state: &BufferState,
    alias: &str,
    last_chunk: &Option<Arc<Vec<u8>>>,
    keyframe_chunk: &Option<Arc<Vec<u8>>>,
) -> Vec<Vec<u8>> {
    if buffer_state.outage_clip.load(Ordering::Relaxed) {
        return Vec::new();
    }
    crate::source_end_tail::tail_for(alias, last_chunk, keyframe_chunk, OUTAGE_TAIL)
}

/// A pusher for the rescue loop that never sends the clip it is handed.
pub(crate) struct Silence<P: Pushable> {
    live: Option<P>,
    tail: VecDeque<Vec<u8>>,
    alias: String,
}

impl<P: Pushable> Silence<P> {
    /// Takes over the endpoint's `live` publish, if it has one, with the
    /// `tail` to hold on it before it ends.
    pub(crate) fn new(alias: &str, live: Option<P>, tail: Vec<Vec<u8>>) -> Self {
        Self {
            live,
            tail: tail.into(),
            alias: alias.to_string(),
        }
    }
}

impl<P: Pushable + Send> Pushable for Silence<P> {
    async fn push_flv_bytes(&mut self, _clip: &[u8]) -> Result<(), PushError> {
        if let (Some(live), Some(segment)) = (self.live.as_mut(), self.tail.pop_front()) {
            let push = tokio::time::timeout(PUSH_TIMEOUT, live.push_flv_bytes(&segment));
            match push.await.unwrap_or(Err(PushError::Timeout)) {
                Ok(()) => return Ok(()),
                Err(e) => {
                    tracing::warn!(
                        alias = %self.alias,
                        "outage freeze tail push failed: {e}; dropping the publish (#455)"
                    );
                    // No goodbye: the link may be dead.
                    self.tail.clear();
                }
            }
        }
        if self.live.is_some() {
            self.finish().await;
            tracing::info!(
                alias = %self.alias,
                "outage: publish ended, sending nothing until the source is back (#455)"
            );
        }
        tokio::time::sleep(TICK).await;
        Ok(())
    }

    async fn close(&mut self) {
        if let Some(live) = self.live.as_mut() {
            live.close().await;
        }
    }

    async fn finish(&mut self) {
        let Some(mut live) = self.live.take() else {
            return;
        };
        if tokio::time::timeout(END_TIMEOUT, live.finish())
            .await
            .is_err()
        {
            tracing::warn!(
                alias = %self.alias,
                "outage: the publish did not end in {END_TIMEOUT:?}, dropping it (#455)"
            );
        }
    }

    fn reconnect_count(&self) -> u32 {
        self.live.as_ref().map_or(0, Pushable::reconnect_count)
    }

    fn av_skew_ms(&self) -> i64 {
        self.live.as_ref().map_or(0, Pushable::av_skew_ms)
    }

    fn take_av_invariant_events(&mut self) -> Vec<rs_rtmp_push::AvInvariantEvent> {
        self.live
            .as_mut()
            .map_or_else(Vec::new, Pushable::take_av_invariant_events)
    }

    fn last_wire_span(&self) -> Option<rs_rtmp_push::WireSpan> {
        self.live.as_ref().and_then(Pushable::last_wire_span)
    }

    fn sends(&self) -> bool {
        self.live.is_some()
    }

    fn shows_clip(&self) -> bool {
        false
    }
}

#[cfg(test)]
#[path = "outage_silence_tests.rs"]
mod tests;
