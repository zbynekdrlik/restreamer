//! #424: one VPS log line per pushed chunk and ingest.
//!
//! The go-live repeat (camera-box av-gate) could be neither confirmed nor
//! ruled out from the VPS side: nothing logged which chunk each ingest
//! (primary / YouTube backup) pushed when, at which outgoing timestamps. Every
//! successful chunk push now logs, under the `chunk_push` target:
//!
//! `chunk_push alias=<a> ingest=<primary|backup> chunk_id=<id|-> first_ts=<ms>
//! last_ts=<ms> start_unix_ms=<ms> end_unix_ms=<ms>`
//!
//! `first_ts` / `last_ts` are the WIRE timestamps (`rs_rtmp_push::WireSpan`),
//! `chunk_id=-` marks a rescue / warmup clip segment (no S3 chunk). The two
//! ingests have their own wire mappings, so the same chunk id shows both
//! mappings side by side.

use rs_rtmp_push::WireSpan;

/// Which ingest pushed the chunk (also the ingest a #469 fault request
/// names: `"primary"` / `"backup"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Ingest {
    Primary,
    Backup,
}

impl Ingest {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Ingest::Primary => "primary",
            Ingest::Backup => "backup",
        }
    }
}

/// The log line of one push, or `None` when the push put no media on the wire
/// (a failed push, an empty payload).
pub(crate) fn chunk_push_line(
    alias: &str,
    ingest: Ingest,
    chunk_id: Option<i64>,
    span: Option<WireSpan>,
    start_unix_ms: i64,
    end_unix_ms: i64,
) -> Option<String> {
    let span = span?;
    let chunk = chunk_id.map_or_else(|| "-".to_string(), |id| id.to_string());
    Some(format!(
        "chunk_push alias={alias} ingest={} chunk_id={chunk} first_ts={} last_ts={} start_unix_ms={start_unix_ms} end_unix_ms={end_unix_ms}",
        ingest.label(),
        span.first_ts_ms,
        span.last_ts_ms,
    ))
}

/// #449: the log line of a newly connected push session, naming the ingest
/// address (IP:port) it dialled, or `None` when no new session connected.
/// With it, several channels dropping together can be told apart: one
/// YouTube ingest IP (an ingest-server event) or several (the route).
pub(crate) fn session_connected_line(
    alias: &str,
    ingest: Ingest,
    peer: Option<std::net::SocketAddr>,
) -> Option<String> {
    let peer = peer?;
    Some(format!(
        "push_connect alias={alias} ingest={} peer_addr={peer}",
        ingest.label()
    ))
}

/// #469: the log line of the #467 decision "the backup carries the failed
/// chunk, no re-send". It carries `alias` and `chunk_id` in the message text,
/// because the VPS log capture keeps only the message: the CI ingest fault
/// gate (`scripts/ci/ingest_fault_gate.py`) parses it by its suffix.
pub(crate) fn backup_carries_line(alias: &str, chunk_id: i64) -> String {
    format!(
        "rtmp_push: the backup ingest carries the failed chunk at the same wire timestamps: \
         no re-send, the primary resumes with the next chunk on its unchanged mapping \
         (#467): alias={alias} chunk_id={chunk_id}"
    )
}

/// #469: the log line of the #368 re-send of a failed chunk on the fresh
/// session (same `alias=.. chunk_id=..` suffix as [`backup_carries_line`]).
pub(crate) fn resend_line(alias: &str, chunk_id: i64) -> String {
    format!(
        "rtmp_push: re-sending the failed chunk on the fresh session (#368): \
         alias={alias} chunk_id={chunk_id}"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_connect_line_names_alias_ingest_and_peer_address() {
        let peer: std::net::SocketAddr = "142.250.180.204:1935".parse().unwrap();
        assert_eq!(
            session_connected_line("YT NLCH 4K", Ingest::Backup, Some(peer)).as_deref(),
            Some("push_connect alias=YT NLCH 4K ingest=backup peer_addr=142.250.180.204:1935")
        );
        assert_eq!(
            session_connected_line("YT NLCH 4K", Ingest::Primary, Some(peer)).as_deref(),
            Some("push_connect alias=YT NLCH 4K ingest=primary peer_addr=142.250.180.204:1935")
        );
        assert_eq!(
            session_connected_line("YT NLCH 4K", Ingest::Primary, None),
            None
        );
    }

    const SPAN: WireSpan = WireSpan {
        first_ts_ms: 41_000,
        last_ts_ms: 41_980,
    };

    #[test]
    fn a_primary_chunk_line_carries_id_wire_span_and_wall_times() {
        assert_eq!(
            chunk_push_line(
                "e2e rtmp",
                Ingest::Primary,
                Some(29),
                Some(SPAN),
                1_793_139_500_000,
                1_793_139_500_990,
            )
            .as_deref(),
            Some(
                "chunk_push alias=e2e rtmp ingest=primary chunk_id=29 first_ts=41000 last_ts=41980 start_unix_ms=1793139500000 end_unix_ms=1793139500990"
            )
        );
    }

    #[test]
    fn a_backup_clip_segment_has_no_chunk_id() {
        assert_eq!(
            chunk_push_line("yt", Ingest::Backup, None, Some(SPAN), 5, 7).as_deref(),
            Some(
                "chunk_push alias=yt ingest=backup chunk_id=- first_ts=41000 last_ts=41980 start_unix_ms=5 end_unix_ms=7"
            )
        );
    }

    #[test]
    fn a_push_with_nothing_on_the_wire_logs_nothing() {
        assert_eq!(
            chunk_push_line("yt", Ingest::Primary, Some(3), None, 5, 7),
            None
        );
    }

    /// #469: the CI ingest fault gate parses these two lines; its fixtures
    /// (`tests/ci/test_ingest_fault_gate.py`) carry these exact strings.
    #[test]
    fn the_resend_decision_lines_end_with_alias_and_chunk_id() {
        assert_eq!(
            backup_carries_line("e2e rtmp", 2834),
            "rtmp_push: the backup ingest carries the failed chunk at the same wire timestamps: \
             no re-send, the primary resumes with the next chunk on its unchanged mapping \
             (#467): alias=e2e rtmp chunk_id=2834"
        );
        assert_eq!(
            resend_line("e2e rtmp", 2834),
            "rtmp_push: re-sending the failed chunk on the fresh session (#368): \
             alias=e2e rtmp chunk_id=2834"
        );
    }
}
