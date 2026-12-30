//! Cross-track A/V-skew detection (#257, #354, #369).
//!
//! The absolute guard (`av_invariant.rs`) sees what the PIPELINE puts between
//! sound and picture. This one watches the content itself: a skew that appears
//! or grows mid-stream, i.e. a drift of the source. It only reports. Since
//! #367 both tracks go through one shared origin and base, so a new connection
//! has the same relation as the old one: a reconnect would cut the broadcast
//! and repair nothing (#369).
//!
//! ## Why CONTENT-PTS, not container-output-ts
//!
//! The skew is computed from the INPUT FLV tag timestamps, the ones the
//! chunker stamped, before the pusher maps them onto the wire, as each track's
//! progress from a common origin. On the 2026-06-19 incident the wire
//! timestamps of the two tracks looked aligned while the content was ~25.5 s
//! apart.

/// The push-side limit (ms). Well above a benign straddle at a chunk boundary
/// (under 100 ms), far below the 25_500 ms of the 2026-06-19 incident.
pub const MAX_AV_SKEW_MS: i64 = 4_000;

/// Consecutive chunks over the limit before the skew is reported: one chunk
/// can carry a transient straddle at a keyframe boundary.
pub const SKEW_DEBOUNCE_CHUNKS: u32 = 3;

/// An edge of the "skew over the limit" state.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum SkewEvent {
    /// Over the limit for `SKEW_DEBOUNCE_CHUNKS` chunks in a row.
    Detected,
    /// Measured back within 80 % of the limit after a `Detected`.
    Cleared,
}

/// Cross-track skew tracker. Measures the content-PTS skew between audio and
/// video using a SINGLE shared origin (post-#255 the chunker stamps both tracks
/// on one shared epoch, so their input PTS live on the same clock — content
/// that is coincident has equal audio and video PTS). Exposes the signed
/// `last_skew_ms` (positive = audio behind video, the incident direction) and
/// the edges of the state "over the limit".
///
/// Why a SHARED origin, not per-track origins: per-track origins each cancel
/// their own track's first-tag value, which would also cancel the very
/// inter-track offset we are trying to detect (audio's first tag landing
/// 25.5 s behind video's would just become each track's "0"). Anchoring BOTH
/// tracks to one shared origin keeps the offset visible: `video_max_abs −
/// audio_max_abs` is the live content skew on the shared epoch.
pub struct SkewTracker {
    /// The limit (ms) the state is about.
    limit_ms: i64,
    /// First input timestamp seen on EITHER track this session — the shared
    /// epoch reference. Both tracks measure absolute progress from here.
    shared_origin: Option<u32>,
    /// Largest AUDIO input ts (relative to `shared_origin`) seen, or `None`
    /// until the first audio tag. MUST allow NEGATIVE values: when the shared
    /// origin is pinned by the OTHER track's first tag, this track's relative
    /// position can be negative (it started before the shared origin). The
    /// first observed value SEEDS the max — a default of 0 would wrongly clamp
    /// a genuinely-negative position to 0 and silently zero the inter-track
    /// offset (the bug that made `raw_skew_ms` read 0 for a real offset).
    audio_max_abs: Option<i64>,
    /// Largest VIDEO input ts (relative to `shared_origin`) seen, or `None`
    /// until the first video tag. Allows negatives for the same reason as
    /// `audio_max_abs`.
    video_max_abs: Option<i64>,
    /// Whether at least one AUDIO tag has been observed this session.
    audio_seen: bool,
    /// Whether at least one VIDEO tag has been observed this session.
    video_seen: bool,
    /// Consecutive chunks over the limit.
    consecutive_over: u32,
    /// Reported as over the limit and not back yet.
    active: bool,
    /// Steady-state A/V offset captured on the first chunk where BOTH tracks
    /// are present. The skew that matters is the DEVIATION from this baseline,
    /// not the absolute offset: a CONSTANT offset present from the first chunk
    /// is the publisher's own (e.g. a device/encoder init lag), and one the
    /// PIPELINE makes is caught by the absolute `av_invariant` guard. The
    /// 2026-06-19 incident skew APPEARED mid-stream: a CHANGE, which is what
    /// the baseline-relative metric detects.
    /// `None` until both tracks seen; cleared on `reset_tracks`.
    baseline_skew_ms: Option<i64>,
    /// Skew at the last chunk boundary of this session. 0 until both tracks
    /// were seen.
    last_skew_ms: i64,
}

impl SkewTracker {
    /// A tracker whose limit is `limit_ms`.
    pub fn new(limit_ms: i64) -> Self {
        Self {
            limit_ms,
            shared_origin: None,
            audio_max_abs: None,
            video_max_abs: None,
            audio_seen: false,
            video_seen: false,
            consecutive_over: 0,
            active: false,
            baseline_skew_ms: None,
            last_skew_ms: 0,
        }
    }

    /// Pin the shared epoch on the first input tag of EITHER track, then return
    /// the input ts relative to it.
    fn rel(&mut self, input_ts: u32) -> i64 {
        let origin = *self.shared_origin.get_or_insert(input_ts);
        (input_ts as i64) - (origin as i64)
    }

    /// Observe one input AUDIO tag timestamp (pre-re-anchor, content PTS).
    pub fn observe_audio(&mut self, input_ts: u32) {
        self.audio_seen = true;
        let rel = self.rel(input_ts);
        // Seed on the first tag (even if negative), then keep the running max.
        self.audio_max_abs = Some(match self.audio_max_abs {
            Some(cur) => cur.max(rel),
            None => rel,
        });
    }

    /// Observe one input VIDEO tag timestamp (pre-re-anchor, content PTS).
    pub fn observe_video(&mut self, input_ts: u32) {
        self.video_seen = true;
        let rel = self.rel(input_ts);
        // Seed on the first tag (even if negative), then keep the running max.
        self.video_max_abs = Some(match self.video_max_abs {
            Some(cur) => cur.max(rel),
            None => rel,
        });
    }

    /// Start over for a new session or a new mapping: the skew is measured
    /// from a new baseline. Returns the skew it was reporting, if any: nobody
    /// measured that one back in sync.
    pub fn reset_tracks(&mut self) -> Option<i64> {
        let reported = self.active.then_some(self.last_skew_ms);
        *self = Self::new(self.limit_ms);
        reported
    }

    /// `true` once BOTH tracks have produced at least one tag this session.
    /// An A/V skew is only meaningful when both tracks are present — an
    /// audio-only or video-only stream has nothing to compare and must never
    /// count (the other track's `max_abs` stays 0 and would otherwise read as a
    /// huge spurious skew once the present track advances past the limit).
    fn both_tracks_seen(&self) -> bool {
        self.audio_seen && self.video_seen
    }

    /// Raw signed content-PTS offset on the shared epoch:
    /// `video_max_abs − audio_max_abs`. Positive means audio is BEHIND video
    /// (the 2026-06-19 incident direction). This is the ABSOLUTE offset; the
    /// guard and telemetry use the baseline-RELATIVE deviation
    /// (`current_skew_ms`) instead, so a benign constant startup domain gap
    /// doesn't read as a desync.
    pub fn raw_skew_ms(&self) -> i64 {
        // A track not yet seen contributes 0 (no position). Once seen, use its
        // true relative max (which may be negative when the shared origin was
        // pinned by the other track). The difference is the absolute
        // content-PTS offset between the two tracks on the shared epoch.
        self.video_max_abs.unwrap_or(0) - self.audio_max_abs.unwrap_or(0)
    }

    /// Baseline-relative content-PTS skew: the DEVIATION of the current raw
    /// offset from the steady-state baseline. 0 until both tracks are seen and
    /// the baseline is captured. This is what the guard reports and what
    /// telemetry surfaces — a benign constant domain offset folds into the
    /// baseline and reads ~0; only a desync that APPEARS mid-stream (the
    /// incident signature) produces a non-zero deviation.
    pub fn current_skew_ms(&self) -> i64 {
        match self.baseline_skew_ms {
            Some(baseline) => self.raw_skew_ms() - baseline,
            None => 0,
        }
    }

    /// Skew at the last chunk boundary of this session (telemetry).
    pub fn last_skew_ms(&self) -> i64 {
        self.last_skew_ms
    }

    /// Whether the skew is reported as over the limit.
    pub fn is_active(&self) -> bool {
        self.active
    }

    /// Call at the END of each chunk: measures the skew and returns the edge
    /// this chunk made, if any.
    pub fn evaluate_chunk(&mut self) -> Option<SkewEvent> {
        // A constant offset that is there from the first chunk with both
        // tracks is the publisher's own and folds into the baseline.
        if self.both_tracks_seen() && self.baseline_skew_ms.is_none() {
            self.baseline_skew_ms = Some(self.raw_skew_ms());
        }
        let skew = self.current_skew_ms();
        self.last_skew_ms = skew;

        if skew.abs() > self.limit_ms {
            self.consecutive_over = self.consecutive_over.saturating_add(1);
        } else {
            self.consecutive_over = 0;
        }
        // Back only at 80 % of the limit: a skew hovering right at it would
        // otherwise alert again every few chunks.
        let back = skew.abs() <= self.limit_ms - self.limit_ms / 5;
        if !self.active && self.consecutive_over >= SKEW_DEBOUNCE_CHUNKS {
            self.active = true;
            Some(SkewEvent::Detected)
        } else if self.active && back {
            self.active = false;
            Some(SkewEvent::Cleared)
        } else {
            None
        }
    }
}

#[cfg(test)]
#[path = "skew_tests.rs"]
mod tests;
