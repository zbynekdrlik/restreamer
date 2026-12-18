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
//! Mapping without sending must never put the wire ahead of the pacing
//! clock, or the next push sleeps the surplus out (a pause on the wire). A
//! dropped chunk that would is not mapped (a new mapping instead), and a
//! loop that re-pushes after a failed push waits until
//! [`RtmpPusher::timeline_end_at`] and the payload's [`flv_media_span`].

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

/// #467: how far mapping FLV chunk `bytes` moves a wire mapping at least:
/// from its first to its last media tag (codec headers and script tags
/// excluded). Zero for an unparsable chunk or one with fewer than two media
/// tags. A loop that re-pushes a payload after a failed push (keepalive
/// freeze, rescue clip) waits at least this long from the attempt's start,
/// so its twin ingest is never offered payloads faster than real time.
pub fn flv_media_span(bytes: &[u8]) -> Duration {
    let Ok(tags) = FlvTagIter::new(bytes) else {
        return Duration::ZERO;
    };
    let (mut first, mut last) = (u32::MAX, 0);
    for tag in tags.filter(is_media) {
        first = first.min(tag.timestamp_ms);
        last = last.max(tag.timestamp_ms);
    }
    Duration::from_millis(u64::from(last.saturating_sub(first)))
}

/// #467: a dropped chunk keeps the pusher on its pacing clock when the
/// mapping it leaves ends at or before `due_ms`, the clock's elapsed time.
fn maps_on_time(last_output_ms: u64, due_ms: u64) -> bool {
    last_output_ms <= due_ms
}

impl RtmpPusher {
    /// #467: map a chunk this pusher did NOT try to send (a backup that
    /// dropped it from its full queue; a [`timeline_skeleton`] is enough)
    /// onto its wire timeline, exactly as a push would, so the next chunk it
    /// sends goes out where its twin ingest has it.
    ///
    /// A backup drops only chunks it lags behind, so this normally keeps the
    /// mapping behind its pacing clock. A chunk whose mapping would end ahead
    /// of the clock (offered faster than real time) is not mapped: the pusher
    /// starts a new mapping at its last output + 1 instead and leaves its
    /// twin's timeline, rather than sleep the surplus out in pacing (no
    /// pacing pause, ever). A pusher with no timeline yet maps nothing: its
    /// first push opens its mapping and its pacing clock together.
    pub fn skip_flv_bytes(&mut self, chunk: &[u8]) {
        let Some(anchor) = self.state.pacing_anchor else {
            tracing::info!("rtmp_push: no wire timeline yet, a dropped chunk maps nothing (#467)");
            return;
        };
        let Ok(tags) = FlvTagIter::new(chunk) else {
            return;
        };
        let tags: Vec<_> = tags.collect();
        let before = self.state.clone();
        self.map_tags(&tags, 0, "a dropped chunk");
        let due_ms = anchor.elapsed().as_millis() as u64;
        if !maps_on_time(self.state.last_output_ts_ms, due_ms) {
            tracing::warn!(
                would_end_at_ms = self.state.last_output_ts_ms,
                due_ms,
                "rtmp_push: a dropped chunk would run the wire ahead of real time; a new \
                 mapping instead, off the twin ingest's timeline (#467)"
            );
            self.state = before;
            self.begin_new_mapping();
        }
    }

    /// #467: map the rest of `chunk`, the chunk of the latest
    /// [`RtmpPusher::push_flv_bytes`], after that push failed or was cut off:
    /// from the tag it did not get on the wire. The pusher's mapping then
    /// holds what a full push of the chunk would leave, as its twin's does.
    ///
    /// A pusher whose first connect failed has no timeline yet: it opens one
    /// at the start of that attempt, with the base a first session takes
    /// (1), so it stays on the timeline of the twin that carried the chunk.
    /// A second call maps nothing, and so does a call with no push started.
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
            self.state.pacing_anchor = self.attempt_started_at;
            self.state.begin_new_mapping();
        }
        self.map_tags(&tags, from, "the unsent rest of a failed push");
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
