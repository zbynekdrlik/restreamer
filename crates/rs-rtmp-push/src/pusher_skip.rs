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

use super::{RtmpPusher, is_media, track_of};
use crate::flv::FlvTagIter;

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

impl RtmpPusher {
    /// #467: map a chunk this pusher does NOT send (a backup that dropped it
    /// from its full queue; a [`timeline_skeleton`] is enough) onto its wire
    /// timeline, exactly as a push would. The next chunk it does send then
    /// goes out where its twin ingest has it.
    pub fn skip_flv_bytes(&mut self, chunk: &[u8]) {
        self.map_unsent(chunk, 0);
    }

    /// #467: map the rest of `chunk`, the chunk of the latest
    /// [`RtmpPusher::push_flv_bytes`], after that push failed or was cut off:
    /// from the tag it did not get on the wire. The pusher's mapping then
    /// holds what a full push of the chunk would leave, as its twin's does.
    /// A second call maps nothing.
    pub fn skip_unsent(&mut self, chunk: &[u8]) {
        let from = std::mem::replace(&mut self.unsent_from, usize::MAX);
        self.map_unsent(chunk, from);
    }

    /// Map the media tags of `chunk` from index `from` without sending them.
    ///
    /// A pusher that has no timeline yet (never connected, so no pacing
    /// anchor) maps nothing: its first real push opens its mapping and its
    /// anchor together. Mapping skipped chunks first would set the anchor
    /// at that push with the output ts already far ahead, and the pusher
    /// would sleep out the skipped duration.
    fn map_unsent(&mut self, chunk: &[u8], from: usize) {
        if self.state.pacing_anchor.is_none() {
            tracing::info!("rtmp_push: no wire timeline yet, the skipped tags open nothing (#467)");
            return;
        }
        let Ok(tags) = FlvTagIter::new(chunk) else {
            return;
        };
        let tags: Vec<_> = tags.collect();
        // Codec headers and script tags never move the mapping.
        for i in from..tags.len() {
            if is_media(&tags[i]) {
                let output_ts = self.map_media_tag(&tags, i, false);
                self.note_output(track_of(tags[i].tag_type), output_ts);
            }
        }
        tracing::info!(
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
