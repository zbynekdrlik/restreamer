//! Per-endpoint audit emission helpers for the VPS delivery worker.
//!
//! Isolated from `endpoint_task.rs` to keep that file under the
//! 1000-line file-size gate. Every call site below becomes a no-op when
//! `audit_ring` is `None` (tests) so the consumer loop doesn't care.

use std::sync::Arc;

use rs_core::audit::{Action, Severity, Source};

use crate::audit_ring::AuditRing;
use crate::ffmpeg_reason::ReasonClass;

/// One row in the ffmpeg restart audit log. Captures process-death
/// details so operators can diagnose patterns (e.g. all restarts after
/// exactly 65s = upstream session timeout).
#[derive(Debug, Clone, serde::Serialize)]
pub struct FfmpegRestartRecord {
    pub timestamp_ms: i64,
    pub chunk_id: i64,
    pub lifetime_secs: u64,
    /// Serialized `ReasonClass` (e.g. "youtube_rtmp_closed").
    pub reason: String,
    pub stderr_tail: Option<String>,
    pub backoff_secs: u64,
}

/// Audit record emitted on every reconnect of an endpoint using
/// `PusherKind::Rust`. Mirrors `FfmpegRestartRecord` so the dashboard can
/// render either source uniformly. See spec sec 5.5.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RtmpPushAuditRecord {
    pub timestamp_ms: i64,
    pub chunk_id: i64,
    pub reconnect_count: u32,
    /// Short error code from the RTMP server (e.g. "NetStream.Publish.BadName")
    /// or the error variant name for local failures.
    pub error_display: String,
    pub backoff_ms: u64,
}

/// Cap on the per-endpoint restart history ring buffer.
pub const RESTART_HISTORY_CAP: usize = 100;

/// Per-class consecutive-death counter feeding `ffmpeg_reason::reconnect_floor`.
/// Resets to 1 when the class changes so (e.g.) `NetworkTimeout` -> `YoutubeRtmpClosed`
/// starts a fresh backoff ladder instead of carrying the old exponent.
#[derive(Debug, Clone, Copy, Default)]
pub struct EndpointRestartState {
    pub consecutive_same_class: u32,
    pub last_class: Option<ReasonClass>,
}

impl EndpointRestartState {
    pub fn new() -> Self {
        Self::default()
    }

    /// Called after each ffmpeg death. Returns updated state.
    pub fn advance(self, class: ReasonClass) -> Self {
        let count = if self.last_class == Some(class) {
            self.consecutive_same_class.saturating_add(1)
        } else {
            1
        };
        Self {
            consecutive_same_class: count,
            last_class: Some(class),
        }
    }
}

/// Audit row emitted when ffmpeg is successfully spawned for an endpoint.
/// First spawn uses `EndpointStarted`; any subsequent successful spawn
/// (after a death handled by the consumer loop) uses `EndpointAliveTransition`.
pub fn emit_spawn_success(
    audit_ring: &Option<Arc<AuditRing>>,
    alias: &str,
    service_type: &str,
    stream_key_len: usize,
    was_dead: bool,
) {
    let Some(ring) = audit_ring else { return };
    let action = if was_dead {
        Action::EndpointAliveTransition
    } else {
        Action::EndpointStarted
    };
    ring.push(
        Severity::Info,
        Source::Ffmpeg,
        Some(alias.to_string()),
        action,
        serde_json::json!({
            "service_type": service_type,
            "stream_key_len": stream_key_len,
        }),
    );
}

/// Audit row emitted when ffmpeg exits. Captures classifier output +
/// stderr tail so operators can reconstruct why each endpoint went red
/// without needing a live process attached.
#[allow(clippy::too_many_arguments)]
pub fn emit_ffmpeg_died(
    audit_ring: &Option<Arc<AuditRing>>,
    alias: &str,
    lifetime_secs: u64,
    reason: &str,
    stderr_tail: Option<&str>,
    backoff_secs: u64,
    consecutive_same_class: u32,
) {
    let Some(ring) = audit_ring else { return };
    ring.push(
        Severity::Warn,
        Source::Ffmpeg,
        Some(alias.to_string()),
        Action::EndpointFfmpegDied,
        serde_json::json!({
            "lifetime_secs": lifetime_secs,
            "reason": reason,
            "stderr_tail": stderr_tail,
            "backoff_secs": backoff_secs,
            "consecutive_same_class": consecutive_same_class,
        }),
    );
}

/// Audit row emitted when `FfmpegProcess::spawn` itself fails (missing
/// binary, permission denied, OS resource exhaustion, …). Distinct from
/// `EndpointFfmpegDied` which is about a process that ran and then exited.
pub fn emit_spawn_failed(
    audit_ring: &Option<Arc<AuditRing>>,
    alias: &str,
    consecutive_failures: u32,
    error: &str,
) {
    let Some(ring) = audit_ring else { return };
    ring.push(
        Severity::Error,
        Source::Ffmpeg,
        Some(alias.to_string()),
        Action::EndpointFfmpegRestartFailed,
        serde_json::json!({
            "consecutive_failures": consecutive_failures,
            "error": error,
        }),
    );
}

/// Audit row emitted when the per-endpoint S3 fetcher can't be constructed
/// at all (bad bucket config, invalid credentials, …). Uses the same
/// `EndpointFfmpegRestartFailed` action with a `phase` tag so operators
/// can distinguish it from in-loop spawn failures.
pub fn emit_s3_fetcher_init_failed(audit_ring: &Option<Arc<AuditRing>>, alias: &str, error: &str) {
    let Some(ring) = audit_ring else { return };
    ring.push(
        Severity::Error,
        Source::Vps,
        Some(alias.to_string()),
        Action::EndpointFfmpegRestartFailed,
        serde_json::json!({
            "phase": "s3_fetcher_init",
            "error": error,
        }),
    );
}

/// Audit row emitted when an endpoint REFUSES to start because its service
/// type is unknown (#192). Same `EndpointFfmpegRestartFailed` start-failure
/// action as [`emit_s3_fetcher_init_failed`], tagged `phase: "service_type"`.
/// Before #192 such an endpoint fell back to TEST_FILE, the loopback discard
/// sink, and silently "delivered" into it.
pub fn emit_unknown_service_type(
    audit_ring: &Option<Arc<AuditRing>>,
    alias: &str,
    service_type: &str,
    error: &str,
) {
    let Some(ring) = audit_ring else { return };
    ring.push(
        Severity::Error,
        Source::Vps,
        Some(alias.to_string()),
        Action::EndpointFfmpegRestartFailed,
        serde_json::json!({
            "phase": "service_type",
            "service_type": service_type,
            "error": error,
        }),
    );
}

/// #444: a CUSTOM_RTMP endpoint refused to start because its server URL is
/// missing or malformed. Same action as the unknown-service-type refusal
/// (the host mirrors it into `audit_log`), with `phase: "rtmp_url"`. The URL
/// is not copied into the row: only the rule that failed.
pub fn emit_invalid_rtmp_url(audit_ring: &Option<Arc<AuditRing>>, alias: &str, error: &str) {
    let Some(ring) = audit_ring else { return };
    ring.push(
        Severity::Error,
        Source::Vps,
        Some(alias.to_string()),
        Action::EndpointFfmpegRestartFailed,
        serde_json::json!({
            "phase": "rtmp_url",
            "service_type": rs_core::custom_rtmp::CUSTOM_RTMP_SERVICE_TYPE,
            "error": error,
        }),
    );
}

/// Audit row emitted when the VPS rs-delivery cannot fetch a chunk from S3
/// (Hetzner 503/504, network blip, etc.). Issue #173 — operator could
/// previously not distinguish "all endpoints stuck because of upstream S3
/// hiccup" from "our code wedged" without digging through each endpoint's
/// last_error. Caller must apply rate-limiting per error_class so a 30 s
/// outage doesn't flood the audit log.
///
/// `error_class` is the bucketed cause ("504", "503", "timeout", "conn",
/// "other") so the dashboard can color-code without parsing free-text.
pub fn emit_s3_fetch_failed(
    audit_ring: &Option<Arc<AuditRing>>,
    alias: &str,
    chunk_id: i64,
    error_class: &str,
    error_msg: &str,
    backoff_secs: u64,
) {
    let Some(ring) = audit_ring else { return };
    ring.push(
        Severity::Warn,
        Source::Vps,
        Some(alias.to_string()),
        Action::S3FetchFailed,
        serde_json::json!({
            "chunk_id": chunk_id,
            "error_class": error_class,
            "error_msg": error_msg,
            "backoff_secs": backoff_secs,
        }),
    );
}

/// One audit row per minute per error_class for VPS S3 fetch failures
/// (issue #173). 60 s matches the host-side `crates/rs-endpoint/src/uploader.rs`
/// rate-limiter on the upload side.
pub const S3_FETCH_AUDIT_WINDOW_SECS: u64 = 60;

/// Per-class rate-limiter for S3-fetch audit rows. Owned by the
/// producer task; drop with the task. Keeps the producer hot path
/// branch-free (one HashMap lookup) while ensuring a sustained outage
/// emits one row per minute per class instead of a flood.
#[derive(Default)]
pub struct S3FetchAuditLimiter {
    last: std::collections::HashMap<&'static str, std::time::Instant>,
}

impl S3FetchAuditLimiter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Emit an audit row for an S3 fetch failure if the rate-limit
    /// window for this error_class has elapsed (or this is the first
    /// hit). Bucketing happens via [`classify_s3_fetch_error`].
    pub fn try_emit(
        &mut self,
        audit_ring: &Option<Arc<AuditRing>>,
        alias: &str,
        chunk_id: i64,
        error_msg: &str,
        backoff_secs: u64,
    ) {
        let class = classify_s3_fetch_error(error_msg);
        let now = std::time::Instant::now();
        let should_emit = match self.last.get(class) {
            Some(t) => t.elapsed().as_secs() >= S3_FETCH_AUDIT_WINDOW_SECS,
            None => true,
        };
        if should_emit {
            emit_s3_fetch_failed(audit_ring, alias, chunk_id, class, error_msg, backoff_secs);
            self.last.insert(class, now);
        }
    }
}

/// Bucket a free-text S3 fetch error into a small set of stable classes
/// for the audit row's rate-limiter key + dashboard categorization.
/// Mirrors the pattern in `crates/rs-endpoint/src/uploader.rs::classify_upload_error`.
///
/// #459: everything from the ` [peer ` note on is an address (`s3_fetch.rs`
/// `peer_note` / `no_peer_note`), never the cause, so it is not classified:
/// an IPv6 group `503` must not turn a timeout into a 503. The chunk ids the
/// texts carry (`on chunk 1503`, `(chunk 504)`) are not status codes either.
pub fn classify_s3_fetch_error(msg: &str) -> &'static str {
    let cause = msg.split(" [peer ").next().unwrap_or(msg);
    let m = without_chunk_ids(cause).to_ascii_lowercase();
    if m.contains("504") || m.contains("gateway timeout") {
        "504"
    } else if m.contains("503") || m.contains("service unavailable") {
        "503"
    } else if m.contains("timeout") || m.contains("timed out") {
        "timeout"
    } else if m.contains("connection") || m.contains("reset") || m.contains("refused") {
        "conn"
    } else {
        "other"
    }
}

/// `msg` with the digits of every `chunk <id>` replaced by `#` (#459 review).
fn without_chunk_ids(msg: &str) -> String {
    const MARK: &str = "chunk ";
    // One pass over the pieces between the marks: no hand-advanced cursor,
    // so no mutant of the arithmetic can loop forever (a `find` + `split_at`
    // loop hung as a TIMEOUT in the PR mutation gate, run 50181566896).
    let mut pieces = msg.split(MARK);
    let mut out = String::with_capacity(msg.len());
    out.push_str(pieces.next().unwrap_or_default());
    for piece in pieces {
        out.push_str(MARK);
        let id_len = piece.len() - piece.trim_start_matches(|c: char| c.is_ascii_digit()).len();
        if id_len > 0 {
            out.push('#');
        }
        out.push_str(&piece[id_len..]);
    }
    out
}

/// Audit row emitted when the Rust RTMP pusher disconnects. Uses its OWN
/// `Action::EndpointRtmpPushDied` variant so the dashboard activity feed
/// can render the correct icon/label — operators watching the rust path
/// should see "rust pusher reconnected" immediately, not the misleading
/// "ffmpeg died" that would appear if both backends shared
/// `EndpointFfmpegDied` (#103 4-h soak feedback).
///
/// No production callers remain -- superseded by `emit_rtmp_push_died_detailed`.
/// Retained under `#[cfg(test)]` for mutation-killing tests.
#[cfg(test)]
pub fn emit_rtmp_push_died(
    audit_ring: &Option<Arc<AuditRing>>,
    alias: &str,
    error_display: &str,
    backoff_ms: u64,
    reconnect_count: u32,
) {
    let Some(ring) = audit_ring else { return };
    ring.push(
        Severity::Warn,
        Source::Vps,
        Some(alias.to_string()),
        Action::EndpointRtmpPushDied,
        serde_json::json!({
            "backend": "rust_rtmp_push",
            "error": error_display,
            "backoff_ms": backoff_ms,
            "reconnect_count": reconnect_count,
        }),
    );
}

/// #449: the chunk a push died on, for the death rows. `chunk_id` is `None`
/// for a rescue / warmup clip segment; `wire_span` is what the dead push
/// already put on the wire (`Pushable::attempt_wire_span`), `None` when it
/// sent no media. Both land in the detail as `chunk_id` / `first_ts` /
/// `last_ts` (null when unknown), the same names as the #424 `chunk_push`
/// log line, so several endpoints' deaths line up by chunk. `peer_addr` is
/// the ingest IP:port the dead session dialled (`Pushable::peer_addr`),
/// `None` when it never dialled: several channels dying on one ingest IP
/// point at YouTube, on several at the route.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DeathChunk {
    pub chunk_id: Option<i64>,
    pub wire_span: Option<rs_rtmp_push::WireSpan>,
    pub peer_addr: Option<std::net::SocketAddr>,
}

impl DeathChunk {
    /// Add `chunk_id` / `first_ts` / `last_ts` to a death row's detail.
    pub fn insert_into(&self, detail: &mut serde_json::Value) {
        let Some(obj) = detail.as_object_mut() else {
            return;
        };
        obj.insert("chunk_id".into(), serde_json::json!(self.chunk_id));
        obj.insert(
            "first_ts".into(),
            serde_json::json!(self.wire_span.map(|s| s.first_ts_ms)),
        );
        obj.insert(
            "last_ts".into(),
            serde_json::json!(self.wire_span.map(|s| s.last_ts_ms)),
        );
        obj.insert(
            "peer_addr".into(),
            serde_json::json!(self.peer_addr.map(|a| a.to_string())),
        );
    }
}

/// Detailed variant of `emit_rtmp_push_died` that merges
/// `RtmpPushTelemetry` + close-buffer + pipeline depth into the audit
/// detail JSON. Phase 1 telemetry -- see spec section 5.3 and issue #176.
#[allow(clippy::too_many_arguments)]
pub fn emit_rtmp_push_died_detailed(
    audit_ring: &Option<Arc<AuditRing>>,
    alias: &str,
    error_display: &str,
    backoff_ms: u64,
    reconnect_count: u32,
    telemetry: &crate::rtmp_push_telemetry::RtmpPushTelemetry,
    close_first_bytes: &[u8],
    chunks_buffered_in_pipeline: u32,
    chunk: DeathChunk,
) {
    let Some(ring) = audit_ring else { return };
    let mut detail = telemetry.snapshot(close_first_bytes);
    chunk.insert_into(&mut detail);
    if let Some(obj) = detail.as_object_mut() {
        obj.insert("backend".into(), serde_json::json!("rust_rtmp_push"));
        obj.insert("error".into(), serde_json::json!(error_display));
        obj.insert("backoff_ms".into(), serde_json::json!(backoff_ms));
        obj.insert("reconnect_count".into(), serde_json::json!(reconnect_count));
        obj.insert(
            "chunks_buffered_in_pipeline".into(),
            serde_json::json!(chunks_buffered_in_pipeline),
        );
    }
    ring.push(
        Severity::Warn,
        Source::Vps,
        Some(alias.to_string()),
        Action::EndpointRtmpPushDied,
        detail,
    );
}

/// #236: emitted ONCE when a Rust-pusher endpoint crosses
/// `DEAD_TARGET_ZERO_BYTE_THRESHOLD` consecutive zero-byte-since-connect
/// deaths -- the remote session/broadcast is bound-but-dead (e.g. an
/// expired FB persistent-key `live_video`) rather than a transient outage.
/// Distinct from `emit_rtmp_push_died`/`emit_rtmp_push_died_detailed`
/// (which fire on EVERY reconnect): this is the classification event, so
/// the caller emits it only at the threshold transition. Severity::Error
/// -- this is the row that tells the operator "stop waiting, go recreate
/// the broadcast", not a routine reconnect.
pub fn emit_endpoint_dead_target(
    audit_ring: &Option<Arc<AuditRing>>,
    alias: &str,
    message: &str,
    consecutive_zero_byte_deaths: u32,
    backoff_ms: u64,
) {
    let Some(ring) = audit_ring else { return };
    ring.push(
        Severity::Error,
        Source::Vps,
        Some(alias.to_string()),
        Action::EndpointDeadTarget,
        serde_json::json!({
            "backend": "rust_rtmp_push",
            "message": message,
            "consecutive_zero_byte_deaths": consecutive_zero_byte_deaths,
            "backoff_ms": backoff_ms,
        }),
    );
}

/// Audit one edge of the pusher's two A/V guards (`RtmpPusher::take_av_events`).
/// Both are edge-triggered, so an episode is one row and its end one more; the
/// host mirror copies them into `audit_log`.
///
/// - #367 `AvInvariantViolated` / `AvInvariantRestored` (`stage: "push"`): this
///   endpoint's WIRE relation of sound and picture differs from the chunk's
///   content relation. The outage notifier alerts the operator.
/// - #369 `EndpointAvSkewExceeded` / `EndpointAvSkewCleared`: the content
///   itself drifted apart. The ingest guard has already alerted.
pub fn emit_av_event(
    audit_ring: &Option<Arc<AuditRing>>,
    alias: &str,
    event: &rs_rtmp_push::AvEvent,
) {
    use rs_rtmp_push::{AvEvent, AvInvariantEvent};
    let Some(ring) = audit_ring else { return };
    let skew = |skew_ms: i64| {
        serde_json::json!({
            "skew_ms": skew_ms,
            "limit_ms": rs_rtmp_push::MAX_AV_SKEW_MS,
        })
    };
    let (severity, action, detail) = match *event {
        AvEvent::Invariant(AvInvariantEvent::Violated(v)) => {
            rs_core::audit::av_invariant_violated_row(
                rs_core::audit::AV_STAGE_PUSH,
                v.a_rel_ms,
                v.v_rel_ms,
                v.delta_ms,
                rs_rtmp_push::AV_INVARIANT_TOLERANCE_MS,
            )
        }
        AvEvent::Invariant(AvInvariantEvent::Restored { delta_ms }) => {
            rs_core::audit::av_invariant_restored_row(rs_core::audit::AV_STAGE_PUSH, delta_ms)
        }
        AvEvent::SkewExceeded { skew_ms } => (
            Severity::Warn,
            Action::EndpointAvSkewExceeded,
            skew(skew_ms),
        ),
        AvEvent::SkewCleared { skew_ms } => {
            (Severity::Info, Action::EndpointAvSkewCleared, skew(skew_ms))
        }
    };
    ring.push(
        severity,
        Source::Vps,
        Some(alias.to_string()),
        action,
        detail,
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    // --- classify_s3_fetch_error (issue #173) ---

    #[test]
    fn classify_s3_504_gateway_timeout() {
        assert_eq!(classify_s3_fetch_error("S3 fetch error: status 504"), "504");
        assert_eq!(
            classify_s3_fetch_error("upstream returned Gateway Timeout"),
            "504"
        );
    }

    #[test]
    fn classify_s3_503_service_unavailable() {
        assert_eq!(classify_s3_fetch_error("S3 fetch error: status 503"), "503");
        assert_eq!(classify_s3_fetch_error("Service Unavailable"), "503");
    }

    #[test]
    fn classify_s3_timeout() {
        assert_eq!(classify_s3_fetch_error("operation timed out"), "timeout");
        assert_eq!(classify_s3_fetch_error("connect TIMEOUT"), "timeout");
    }

    /// Review of #459: the error texts name the chunk (`on chunk 1503`,
    /// `(chunk 504)`). A chunk id is not a status code.
    #[test]
    fn classify_s3_ignores_the_chunk_id() {
        assert_eq!(
            classify_s3_fetch_error(
                "disk_cache bounded attempts exhausted on chunk 1503: S3 fetch error: \
                 reqwest: error sending request: operation timed out"
            ),
            "timeout"
        );
        assert_eq!(
            classify_s3_fetch_error(
                "S3 fetch error: reqwest: error decoding response body: \
                 connection reset (chunk 504)"
            ),
            "conn"
        );
        assert_eq!(
            classify_s3_fetch_error("disk_cache stall on chunk 2504: status 503"),
            "503"
        );
    }

    #[test]
    fn without_chunk_ids_masks_only_the_id_after_chunk() {
        assert_eq!(
            without_chunk_ids("on chunk 1503: status 503 (chunk 504)"),
            "on chunk #: status 503 (chunk #)"
        );
        assert_eq!(without_chunk_ids("chunk size 503"), "chunk size 503");
        assert_eq!(without_chunk_ids("no id here"), "no id here");
    }

    /// #459: the `[peer ...]` note an S3 error carries names an address. An
    /// IPv6 group such as `503` or `504` in it must not re-bucket the cause.
    #[test]
    fn classify_s3_ignores_the_peer_note() {
        assert_eq!(
            classify_s3_fetch_error(
                "reqwest: error sending request: operation timed out \
                 [peer none: connect failed; dns 2a01:503::1 ipv6]"
            ),
            "timeout"
        );
        assert_eq!(
            classify_s3_fetch_error("reqwest: connection reset [peer [2a01:504:b001::1]:443 ipv6]"),
            "conn"
        );
        assert_eq!(
            classify_s3_fetch_error("status 503 [peer 88.198.120.64:443 ipv4]"),
            "503"
        );
    }

    #[test]
    fn classify_s3_connection() {
        assert_eq!(classify_s3_fetch_error("connection refused"), "conn");
        assert_eq!(classify_s3_fetch_error("connection reset by peer"), "conn");
    }

    #[test]
    fn classify_s3_other_falls_through() {
        // Any unrecognized error → "other". Mutant killer for any
        // catch-all branch flip.
        assert_eq!(
            classify_s3_fetch_error("some weird hetzner-specific phrase"),
            "other"
        );
    }

    #[test]
    fn classify_s3_504_priority_over_timeout() {
        // Boundary: a 504 message that also contains "timeout" must
        // classify as "504" (the more specific code wins). Kills a
        // mutant that swaps the branch order.
        assert_eq!(
            classify_s3_fetch_error("status 504 - request timed out at gateway"),
            "504"
        );
    }

    #[test]
    fn emit_rtmp_push_died_detailed_includes_telemetry_fields() {
        use crate::rtmp_push_telemetry::RtmpPushTelemetry;

        let ring = AuditRing::new(64);
        let mut tel = RtmpPushTelemetry::new();
        tel.note_send("Audio", 100);
        tel.note_chunk_pushed();
        let close_buf = [0x00, 0xC0, 0x00, 0x03];

        emit_rtmp_push_died_detailed(
            &Some(Arc::clone(&ring)),
            "FB-NewLevel",
            "upstream closed connection mid-stream: unexpected end of file",
            3000,
            2840,
            &tel,
            &close_buf,
            0, // chunks_buffered_in_pipeline
            DeathChunk::default(),
        );

        let (rows, _) = ring.since(0i64);
        assert_eq!(rows.len(), 1);
        let detail = &rows[0].detail;
        assert_eq!(detail["backend"], "rust_rtmp_push");
        assert_eq!(detail["reconnect_count"], 2840);
        assert_eq!(detail["bytes_sent_since_connect"], 100);
        assert_eq!(detail["chunks_pushed"], 1);
        assert_eq!(detail["last_rtmp_message_type_sent"], "Audio");
        assert_eq!(detail["upstream_close_first_bytes_hex"], "00c00003");
        assert_eq!(detail["chunks_buffered_in_pipeline"], 0);
    }

    // --- emit_endpoint_dead_target (#236) ---

    #[test]
    fn emit_endpoint_dead_target_appends_error_severity_row() {
        let ring = AuditRing::new(64);
        emit_endpoint_dead_target(
            &Some(Arc::clone(&ring)),
            "FB-NewLevel",
            "DEAD_TARGET: FB broadcast expired/killed -- recreate the live broadcast on Facebook (stream key stays the same)",
            5,
            30_000,
        );

        let (rows, _) = ring.since(0i64);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].severity, Severity::Error);
        assert_eq!(rows[0].source, Source::Vps);
        assert_eq!(rows[0].action, Action::EndpointDeadTarget);
        assert_eq!(rows[0].endpoint.as_deref(), Some("FB-NewLevel"));
        let detail = &rows[0].detail;
        assert_eq!(detail["backend"], "rust_rtmp_push");
        assert_eq!(
            detail["message"],
            "DEAD_TARGET: FB broadcast expired/killed -- recreate the live broadcast on Facebook (stream key stays the same)"
        );
        assert_eq!(detail["consecutive_zero_byte_deaths"], 5);
        assert_eq!(detail["backoff_ms"], 30_000);
    }

    #[test]
    fn emit_endpoint_dead_target_with_none_ring_is_no_op() {
        emit_endpoint_dead_target(&None, "test-alias", "DEAD_TARGET: x", 5, 30_000);
        // If we get here without panic the test passes.
    }

    // --- emit_av_event (#367, #369: the pusher's two A/V guards) ---

    #[test]
    fn emit_av_invariant_violation_appends_warn_row_with_relation_detail() {
        use rs_rtmp_push::{
            AV_INVARIANT_TOLERANCE_MS, AvEvent, AvInvariantEvent, AvInvariantViolation,
        };
        let ring = AuditRing::new(64);
        emit_av_event(
            &Some(Arc::clone(&ring)),
            "YT NLW 4k",
            &AvEvent::Invariant(AvInvariantEvent::Violated(AvInvariantViolation {
                a_rel_ms: 3_300,
                v_rel_ms: 4_000,
                delta_ms: -700,
            })),
        );
        let (rows, _) = ring.since(0i64);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].severity, Severity::Warn);
        assert_eq!(rows[0].source, Source::Vps);
        assert_eq!(rows[0].action, Action::AvInvariantViolated);
        assert_eq!(rows[0].endpoint.as_deref(), Some("YT NLW 4k"));
        let d = &rows[0].detail;
        assert_eq!(d["stage"], "push");
        assert_eq!(d["a_rel_ms"], 3_300);
        assert_eq!(d["v_rel_ms"], 4_000);
        assert_eq!(d["delta_ms"], -700);
        assert_eq!(d["tolerance_ms"], AV_INVARIANT_TOLERANCE_MS);
    }

    #[test]
    fn emit_av_invariant_restored_appends_info_row() {
        use rs_rtmp_push::{AvEvent, AvInvariantEvent};
        let ring = AuditRing::new(64);
        emit_av_event(
            &Some(Arc::clone(&ring)),
            "YT NLW 4k",
            &AvEvent::Invariant(AvInvariantEvent::Restored { delta_ms: 3 }),
        );
        let (rows, _) = ring.since(0i64);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].severity, Severity::Info);
        assert_eq!(rows[0].action, Action::AvInvariantRestored);
        assert_eq!(rows[0].detail["stage"], "push");
        assert_eq!(rows[0].detail["delta_ms"], 3);
    }

    /// #369: a skew that came with the content is a row, on both its edges.
    #[test]
    fn a_skew_of_the_content_is_audited_when_it_starts_and_when_it_ends() {
        use rs_rtmp_push::AvEvent;
        let ring = AuditRing::new(64);
        for event in [
            AvEvent::SkewExceeded { skew_ms: 4_500 },
            AvEvent::SkewCleared { skew_ms: -20 },
        ] {
            emit_av_event(&Some(Arc::clone(&ring)), "YT NLW 4k", &event);
        }
        let (rows, _) = ring.since(0i64);
        let seen: Vec<_> = rows
            .iter()
            .map(|r| (r.severity, r.action, r.detail.clone()))
            .collect();
        assert_eq!(
            seen,
            [
                (
                    Severity::Warn,
                    Action::EndpointAvSkewExceeded,
                    serde_json::json!({ "skew_ms": 4_500, "limit_ms": 4_000 }),
                ),
                (
                    Severity::Info,
                    Action::EndpointAvSkewCleared,
                    serde_json::json!({ "skew_ms": -20, "limit_ms": 4_000 }),
                ),
            ]
        );
        assert!(
            rows.iter()
                .all(|r| r.endpoint.as_deref() == Some("YT NLW 4k"))
        );
    }
}
