//! #467: keep a pusher's wire mapping in step with its twin ingest across
//! chunks it does not send.
//!
//! The two pushers of a YouTube endpoint (primary and backup ingest) must
//! put every chunk at the same wire ts. They do as long as their mapping
//! state (`PusherState`: base, origin, last outputs, last input ts) evolves
//! alike, and it does only when both map the same tags in the same order.
//! Two things break that:
//!
//! - the backup's queue drops chunks it fell too far behind on (#437): the
//!   backup never maps them, while the primary pushed them;
//! - a push dies or is cut off mid-chunk: the last outputs stop at the tag
//!   that failed (#124 per-tag bookkeeping), while the twin sent the whole
//!   chunk.
//!
//! Either way the next new mapping (base = max(last outputs) + 1) differs
//! from the twin's, and the two ingests carry every later chunk at different
//! wire ts (the 17.12.2026 failover cut class). [`RtmpPusher::skip_flv_bytes`]
//! and [`RtmpPusher::skip_unsent`] map such tags exactly as a push would
//! (`map_media_tag`, same outlier clamp, same content re-anchor, same origin
//! pin, same bookkeeping) but send nothing: no session, no pacing, no codec
//! header dedupe, no wire span, no chunk-end checks.
//!
//! What is mapped without sending puts the wire ahead of what this pusher
//! sent, and its next push waits it out in pacing (at real time, on the
//! twins' timeline and their one pacing clock, [`SharedPacingClock`]). It
//! never runs ahead of real time as long as every
//! payload is offered no faster than real time: a loop that re-pushes after
//! a failed push waits until [`RtmpPusher::timeline_end_at`] first. A
//! dropped chunk is always mapped: the live consumer offers the backup each
//! chunk up to a chunk before the primary starts it, so a skeleton can map
//! ahead of the backup's pacing clock legitimately.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use tokio::time::Instant;

use super::{RtmpPusher, is_media, track_of};
use crate::flv::{FlvTag, FlvTagIter};

/// Body bytes a timeline skeleton keeps per tag: `body[1]` is the codec
/// sequence-header flag (`is_media_seq_header`), the only body byte the
/// mapping reads.
const SKELETON_BODY_BYTES: usize = 2;

/// FLV header (9 bytes) plus the first PreviousTagSize (4 bytes).
const FLV_PREFIX_BYTES: usize = 9 + 4;

/// #467: the timeline of FLV chunk `bytes` without its payload: the same
/// tags in the same order, each with its type and ts and a body cut to its
/// first [`SKELETON_BODY_BYTES`]. That is everything the wire mapping reads,
/// so [`RtmpPusher::skip_flv_bytes`] maps a skeleton exactly like the full
/// chunk. A 2 s 4K chunk (~5 MB) becomes a few KB, so a backup queue can
/// keep the timeline of every chunk it drops.
///
/// The tags are the ones a push would send: up to the first malformed tag.
/// An unparsable chunk has no timeline: the skeleton is empty.
pub fn timeline_skeleton(bytes: &[u8]) -> Vec<u8> {
    let Ok(tags) = FlvTagIter::new(bytes) else {
        return Vec::new();
    };
    let mut out = bytes[..FLV_PREFIX_BYTES].to_vec();
    for tag in tags {
        let body = &tag.body[..tag.body.len().min(SKELETON_BODY_BYTES)];
        let size = body.len() as u32;
        let ts = tag.timestamp_ms.to_be_bytes();
        out.push(tag.tag_type);
        out.extend_from_slice(&size.to_be_bytes()[1..]);
        // FLV ts: the low 24 bits, then the high 8 bits (extension byte).
        out.extend_from_slice(&[ts[1], ts[2], ts[3], ts[0]]);
        out.extend_from_slice(&[0, 0, 0]);
        out.extend_from_slice(body);
        out.extend_from_slice(&(11 + size).to_be_bytes());
    }
    out
}

/// #467: the ONE pacing clock of a mirrored endpoint's two pushers: the
/// instant the first of them anchored its pacing. The twins map every chunk
/// to the same wire ts, so they must also pace those ts on the same clock:
/// each one anchored after its own connect, and a backup that connected
/// later had every chunk due later by that much (after each queue drop it
/// idled the difference; past ~6 s its queue overflowed for good, and it
/// sent 2 s in every 10).
#[derive(Clone, Debug, Default)]
pub struct SharedPacingClock(Arc<OnceLock<Instant>>);

impl RtmpPusher {
    /// #467: pace on `clock`, shared with the twin ingest's pusher (the one
    /// factory gives both pushers of a mirrored endpoint the same clock).
    pub fn share_pacing_clock(&mut self, clock: SharedPacingClock) {
        self.pacing_clock = Some(clock);
    }

    /// #467: whether this pusher and `other` pace on one shared clock.
    pub fn shares_pacing_clock_with(&self, other: &RtmpPusher) -> bool {
        match (&self.pacing_clock, &other.pacing_clock) {
            (Some(a), Some(b)) => Arc::ptr_eq(&a.0, &b.0),
            _ => false,
        }
    }

    /// #467: map a chunk this pusher did NOT try to send (a backup that
    /// dropped it from its full queue; a [`timeline_skeleton`] is enough)
    /// onto its wire timeline, exactly as a push would, so the next chunk it
    /// sends goes out where its twin ingest has it.
    ///
    /// The chunk can map ahead of this pusher's pacing clock (a look-ahead
    /// chunk): the next push then waits until its tags fall due on the clock
    /// the twins share ([`SharedPacingClock`]), when they fall due on the
    /// twin too. A pusher with no timeline yet maps nothing: its first push
    /// opens its mapping and anchors its pacing.
    pub fn skip_flv_bytes(&mut self, chunk: &[u8]) {
        if self.state.pacing_anchor.is_none() {
            tracing::info!("rtmp_push: no wire timeline yet, a dropped chunk maps nothing (#467)");
            return;
        }
        let Ok(tags) = FlvTagIter::new(chunk) else {
            return;
        };
        let tags: Vec<_> = tags.collect();
        self.map_tags(&tags, 0, "a dropped chunk");
    }

    /// #467: map the rest of `chunk`, the chunk of the latest
    /// [`RtmpPusher::push_flv_bytes`], after that push failed or was cut off:
    /// from the tag it did not get on the wire. The pusher's mapping then
    /// holds what a full push of the chunk would leave, as its twin's does.
    ///
    /// A pusher whose first connect failed has no timeline yet: it opens one
    /// with the base a first session takes (1), on the twins' shared pacing
    /// clock (the start of that attempt when no twin anchored before), so it
    /// stays on the timeline of the twin that carried the chunk.
    /// That is exact when the chunk is the twin's first one too (the twins
    /// start together); a pusher that lost an earlier chunk its twin did not
    /// carry opens behind. A second call maps nothing, and so does a call
    /// with no push started.
    pub fn skip_unsent(&mut self, chunk: &[u8]) {
        let from = std::mem::replace(&mut self.unsent_from, usize::MAX);
        let Ok(tags) = FlvTagIter::new(chunk) else {
            return;
        };
        let tags: Vec<_> = tags.collect();
        if !tags.iter().skip(from).any(is_media) {
            return;
        }
        if self.state.pacing_anchor.is_none() {
            if let Some(at) = self.attempt_started_at {
                self.anchor_pacing(at);
            }
            self.state.begin_new_mapping();
        }
        self.map_tags(&tags, from, "the unsent rest of a failed push");
    }

    /// #467: the pacing anchor, set to `at` when this pusher has none, or
    /// to the shared clock's instant when its twin anchored first. Never
    /// moves once set.
    pub(super) fn anchor_pacing(&mut self, at: Instant) -> Instant {
        if let Some(anchor) = self.state.pacing_anchor {
            return anchor;
        }
        let anchor = match &self.pacing_clock {
            Some(clock) => *clock.0.get_or_init(|| at),
            None => at,
        };
        // Once per pusher; behind_ms > 0: the twin anchored first.
        tracing::info!(
            behind_ms = at.saturating_duration_since(anchor).as_millis() as u64,
            shared = self.pacing_clock.is_some(),
            "rtmp_push: pacing clock anchored (#467)"
        );
        self.state.pacing_anchor = Some(anchor);
        anchor
    }

    /// #467: when this pusher's pacing clock reaches the end of its mapped
    /// timeline (its last output). After a failed push mapped its unsent
    /// rest, the next push of a re-pushing loop starts no earlier. `None`
    /// without a timeline.
    pub fn timeline_end_at(&self) -> Option<Instant> {
        self.state
            .pacing_anchor
            .map(|anchor| anchor + Duration::from_millis(self.state.last_output_ts_ms))
    }

    /// Map the media tags `tags[from..]` without sending them.
    fn map_tags(&mut self, tags: &[FlvTag<'_>], from: usize, what: &str) {
        // Codec headers and script tags never move the mapping.
        for i in from..tags.len() {
            if is_media(&tags[i]) {
                let output_ts = self.map_media_tag(tags, i, false);
                self.note_output(track_of(tags[i].tag_type), output_ts);
            }
        }
        tracing::info!(
            what,
            from,
            tags = tags.len(),
            last_output_ts_ms = self.state.last_output_ts_ms,
            shared_base = self.state.base_ms,
            "rtmp_push: mapped tags without sending them, in step with the twin ingest (#467)"
        );
    }
}

#[cfg(test)]
#[path = "pusher_skip_tests.rs"]
mod tests;
