//! #424: one VPS log line per pushed chunk.
//!
//! The go-live repeat (camera-box av-gate) could be neither confirmed nor
//! ruled out from the VPS side: nothing logged which chunk was pushed when, at
//! which outgoing timestamps. Every successful chunk push now logs, under the
//! `chunk_push` target:
//!
//! `chunk_push alias=<a> ingest=primary chunk_id=<id|-> first_ts=<ms>
//! last_ts=<ms> start_unix_ms=<ms> end_unix_ms=<ms>`
//!
//! `first_ts` / `last_ts` are the WIRE timestamps (`rs_rtmp_push::WireSpan`),
//! `chunk_id=-` marks a rescue / warmup clip segment (no S3 chunk).

use rs_rtmp_push::WireSpan;

/// The ingest every push goes to, as the log lines and the #469 fault rows
/// name it: one connection per output (#470). YouTube calls it the primary
/// ingest.
pub(crate) const INGEST: &str = "primary";

/// The log line of one push, or `None` when the push put no media on the wire
/// (a failed push, an empty payload).
pub(crate) fn chunk_push_line(
    alias: &str,
    chunk_id: Option<i64>,
    span: Option<WireSpan>,
    start_unix_ms: i64,
    end_unix_ms: i64,
) -> Option<String> {
    let span = span?;
    let chunk = chunk_id.map_or_else(|| "-".to_string(), |id| id.to_string());
    Some(format!(
        "chunk_push alias={alias} ingest={INGEST} chunk_id={chunk} first_ts={} last_ts={} start_unix_ms={start_unix_ms} end_unix_ms={end_unix_ms}",
        span.first_ts_ms, span.last_ts_ms,
    ))
}

/// #449: the log line of a newly connected push session, naming the ingest
/// address (IP:port) it dialled, or `None` when no new session connected.
/// With it, several channels dropping together can be told apart: one
/// YouTube ingest IP (an ingest-server event) or several (the route).
pub(crate) fn session_connected_line(
    alias: &str,
    peer: Option<std::net::SocketAddr>,
) -> Option<String> {
    let peer = peer?;
    Some(format!(
        "push_connect alias={alias} ingest={INGEST} peer_addr={peer}"
    ))
}

/// #469: the log line of the #368 re-send of a failed chunk on the fresh
/// session. `alias` and `chunk_id` sit in the message text, because the VPS
/// log capture keeps only the message: the CI ingest fault gate
/// (`scripts/ci/ingest_fault_gate.py`) parses it by its suffix.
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
            session_connected_line("YT NLCH 4K", Some(peer)).as_deref(),
            Some("push_connect alias=YT NLCH 4K ingest=primary peer_addr=142.250.180.204:1935")
        );
        assert_eq!(session_connected_line("YT NLCH 4K", None), None);
    }

    const SPAN: WireSpan = WireSpan {
        first_ts_ms: 41_000,
        last_ts_ms: 41_980,
    };

    #[test]
    fn a_chunk_line_carries_id_wire_span_and_wall_times() {
        assert_eq!(
            chunk_push_line(
                "e2e rtmp",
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
    fn a_clip_segment_has_no_chunk_id() {
        assert_eq!(
            chunk_push_line("yt", None, Some(SPAN), 5, 7).as_deref(),
            Some(
                "chunk_push alias=yt ingest=primary chunk_id=- first_ts=41000 last_ts=41980 start_unix_ms=5 end_unix_ms=7"
            )
        );
    }

    #[test]
    fn a_push_with_nothing_on_the_wire_logs_nothing() {
        assert_eq!(chunk_push_line("yt", Some(3), None, 5, 7), None);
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
                push["chunk_id"].as_i64(),
                Some(span),
                push["start_unix_ms"].as_i64().expect("start"),
                push["end_unix_ms"].as_i64().expect("end"),
            )
            .as_deref(),
            push["line"].as_str()
        );
        let resend = ci_gate_golden("resend");
        assert_eq!(
            resend_line(
                resend["alias"].as_str().expect("alias"),
                resend["chunk_id"].as_i64().expect("chunk_id")
            ),
            resend["line"].as_str().expect("line")
        );
    }

    /// #469: the CI ingest fault gate parses this line (golden file
    /// `tests/ci/fixtures/vps_log_lines.json`).
    #[test]
    fn the_resend_line_ends_with_alias_and_chunk_id() {
        assert_eq!(
            resend_line("e2e rtmp", 2834),
            "rtmp_push: re-sending the failed chunk on the fresh session (#368): \
             alias=e2e rtmp chunk_id=2834"
        );
    }
}
