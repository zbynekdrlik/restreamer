//! Ingest-side A/V-skew monitor (#354).
//!
//! ## Why this exists — measure the desync at the SOURCE, before it ships
//!
//! The 2026-08-30 live incidents (events SNV-stream-2026-08-30 / 9359) fed the
//! ingest with video tens of seconds AHEAD of audio (an OBS-side pipeline
//! drift). The ONLY A/V-skew measurement that existed was CONSUMER-side
//! (`rs_rtmp_push::skew::SkewTracker` inside each VPS pusher): every endpoint
//! independently dropped its connection over it, again and again (148
//! `endpoint_rtmp_push_died` rows in 25 min), so the fault was only ever
//! visible DOWNSTREAM, never named at its SOURCE. Since #369 the pushers only
//! report a skew, and this monitor is the one that alerts.
//!
//! This monitor reuses the EXACT same `SkewTracker` measurement at the INGEST
//! (the chunker on stream.lan), observing the identical chunker-stamped
//! content-PTS the VPS pusher's own tracker later reads from the SAME FLV
//! bytes. That makes the source-desync distinguishable from the
//! chunker-internal re-anchor gap (#146/#255) in future incidents, and lets
//! the operator be warned + `Start Delivering` be gated before it is sent.
//!
//! **Caveat — NOT necessarily the identical NUMBER as the VPS's `av_skew_ms`
//! on a long-running stream.** Both trackers baseline (zero) at their OWN
//! first both-tracks chunk — this monitor at RTMP publish, the VPS pusher's
//! at ITS connect, which can be much later (VPS creation + catch-up read).
//! If skew SLOWLY accumulates from a benign relative-clock drift over the
//! session (rather than the sudden multi-second jump the incidents actually
//! showed), the two trackers measure that drift over different windows and
//! can disagree. This is a documentation/precision note, not a known false
//! positive: the debounce threshold (2000 ms default) is far above ordinary
//! frame-timestamp jitter, and `constant_startup_offset_never_detects` proves
//! a fixed baseline offset never trips this monitor on its own. A rate-based
//! criterion would be immune to this even in the slow-drift case; out of
//! scope for #354 (the incidents were sudden jumps, not slow drift).
//!
//! ## Diagnostic ONLY — never a recovery actuator
//!
//! The source is OBS, which is owned by a separate project (camera-box) and
//! must never be restarted/reconnected from here. The monitor only MEASURES +
//! LATCHES an operator-facing "sustained over threshold" state; the remedy
//! ("restart the stream in OBS") is the operator's.

pub use rs_rtmp_push::SkewEvent;
use rs_rtmp_push::SkewTracker;

/// Result of evaluating one chunk boundary: the current baseline-relative
/// skew (ms, signed; positive = audio behind video) and an optional latch
/// transition. `event == None` on every chunk that does not flip the latch.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub struct SkewTransition {
    pub skew_ms: i64,
    pub event: Option<SkewEvent>,
}

/// Ingest-side A/V-skew monitor: `rs_rtmp_push::SkewTracker` with the
/// operator's threshold and the operator's log lines.
///
/// It is fed the SAME chunker-stamped input PTS the pushers' trackers get. A
/// CONSTANT offset present from the first chunk folds into the baseline; only
/// a desync that APPEARS/GROWS mid-stream is reported. The absolute
/// (no-baseline) check is the chunker's A/V invariant guard.
pub struct IngestSkewMonitor {
    tracker: SkewTracker,
    /// Operator alert threshold (ms). Deliberately BELOW the pushers'
    /// `MAX_AV_SKEW_MS` (4000), so the operator is warned early.
    threshold_ms: i64,
}

impl IngestSkewMonitor {
    /// Create a monitor with the given operator alert threshold (ms).
    pub fn new(threshold_ms: i64) -> Self {
        Self {
            tracker: SkewTracker::new(threshold_ms),
            threshold_ms,
        }
    }

    /// Observe one input VIDEO tag timestamp (chunker-stamped content PTS).
    pub fn observe_video(&mut self, ts: u32) {
        self.tracker.observe_video(ts);
    }

    /// Observe one input AUDIO tag timestamp (chunker-stamped content PTS).
    pub fn observe_audio(&mut self, ts: u32) {
        self.tracker.observe_audio(ts);
    }

    /// The current baseline-relative skew (ms, signed). 0 until both tracks
    /// are present and a baseline is captured; re-zeroed on `reset()`.
    pub fn skew_ms(&self) -> i64 {
        self.tracker.last_skew_ms()
    }

    /// Whether the sustained-over-threshold latch is currently set.
    pub fn is_active(&self) -> bool {
        self.tracker.is_active()
    }

    /// Reset on a fresh RTMP session / OBS republish re-anchor (mirrors the
    /// chunker's `start_new_session`): skew re-measures from the new common
    /// origin and the banner clears.
    ///
    /// Returns the skew the latch was holding when this reset CLEARED an
    /// active latch, so the caller records the recovery (#367 review B1:
    /// a latch cleared without an `IngestSkewRecovered` row left the outage
    /// notifier's episode open, and the next desync was never alerted).
    /// `None` when no latch was set.
    pub fn reset(&mut self) -> Option<i64> {
        self.tracker.reset_tracks()
    }

    /// Evaluate at the END of one chunk: the current skew plus any latch
    /// transition.
    pub fn evaluate_chunk(&mut self) -> SkewTransition {
        let event = self.tracker.evaluate_chunk();
        let skew_ms = self.tracker.last_skew_ms();
        match event {
            Some(SkewEvent::Detected) => tracing::warn!(
                skew_ms,
                threshold_ms = self.threshold_ms,
                "ingest A/V skew DETECTED — source (OBS) audio/video desynced"
            ),
            Some(SkewEvent::Cleared) => {
                tracing::info!(skew_ms, "ingest A/V skew CLEARED — source realigned");
            }
            None => {}
        }
        SkewTransition { skew_ms, event }
    }
}

#[cfg(test)]
#[path = "ingest_skew_tests.rs"]
mod tests;
