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

/// #469: one line of each kind the CI ingest fault gate
/// (`scripts/ci/ingest_fault_gate.py`) parses. The Python suite asserts its
/// fixtures and regexes agree with the same file, so a format change here
/// fails both sides until they agree again.
/// #467/#469: the backup's queue was full, so its stale chunks became
/// timeline skeletons: mapped, never sent. The CI gate's stall check reads it,
/// so the alias and ids sit in the MESSAGE (the VPS log capture keeps only the
/// message) and the line ends with `alias=<a> chunk_id=<id>` like the other
/// decision lines.
pub(crate) fn backup_dropped_line(alias: &str, dropped: usize, chunk_id: Option<i64>) -> String {
    let chunk = chunk_id.map_or_else(|| "-".to_string(), |id| id.to_string());
    format!(
        "backup ingest behind by a full queue: its stale chunks are mapped without being sent, \
         the backup goes on at the primary's wire timestamps (#437, #467): \
         dropped={dropped} alias={alias} chunk_id={chunk}"
    )
}

#[cfg(test)]
pub(crate) fn ci_gate_golden(kind: &str) -> serde_json::Value {
    let all: serde_json::Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/ci/fixtures/vps_log_lines.json"
    )))
    .expect("the golden file is JSON");
    all.get(kind)
        .cloned()
        .unwrap_or_else(|| panic!("no golden line '{kind}'"))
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

    /// #469: the CI gate's golden lines are exactly what the VPS writes.
    #[test]
    fn the_ci_gate_golden_lines_are_what_the_vps_writes() {
        let push = ci_gate_golden("chunk_push");
        let span = WireSpan {
            first_ts_ms: push["first_ts"].as_u64().expect("first_ts"),
            last_ts_ms: push["last_ts"].as_u64().expect("last_ts"),
        };
        assert_eq!(push["ingest"], "primary");
        assert_eq!(
            chunk_push_line(
                push["alias"].as_str().expect("alias"),
                Ingest::Primary,
                push["chunk_id"].as_i64(),
                Some(span),
                push["start_unix_ms"].as_i64().expect("start"),
                push["end_unix_ms"].as_i64().expect("end"),
            )
            .as_deref(),
            push["line"].as_str()
        );
        for (kind, build) in [
            (
                "backup_carries",
                backup_carries_line as fn(&str, i64) -> String,
            ),
            ("resend", resend_line),
        ] {
            let g = ci_gate_golden(kind);
            assert_eq!(
                build(
                    g["alias"].as_str().expect("alias"),
                    g["chunk_id"].as_i64().expect("chunk_id")
                ),
                g["line"].as_str().expect("line"),
                "{kind}"
            );
        }
    }

    /// #469: the CI gate's stall check reads the queue-drop line (golden
    /// file `tests/ci/fixtures/vps_log_lines.json`).
    #[test]
    fn the_ci_gate_golden_drop_line_is_what_the_mirror_writes() {
        let g = ci_gate_golden("backup_dropped");
        assert_eq!(
            backup_dropped_line(
                g["alias"].as_str().expect("alias"),
                g["dropped"].as_u64().expect("dropped") as usize,
                g["chunk_id"].as_i64(),
            ),
            g["line"].as_str().expect("line")
        );
        assert!(
            backup_dropped_line("yt", 1, None).ends_with("dropped=1 alias=yt chunk_id=-"),
            "a clip segment has no chunk id"
        );
    }

    /// #469: the CI ingest fault gate parses these two lines (golden file
    /// `tests/ci/fixtures/vps_log_lines.json`).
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
