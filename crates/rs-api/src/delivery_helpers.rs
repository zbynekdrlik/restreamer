//! Small pure helpers used by the delivery orchestrator.
//!
//! Kept in a separate file so `delivery.rs` stays under the 1000-line file-size gate.

use std::path::PathBuf;

use rs_core::config::Config;
use rs_core::models::{EndpointConfig, PusherKind};

/// Build the per-endpoint JSON object embedded in the `/api/init` payload sent
/// to the rs-delivery VPS. The `pusher` field MUST be included so the VPS
/// honors the per-endpoint backend selection (#103) — without it, the VPS-side
/// `EndpointConfig` deserializer falls back to `PusherKind::default()`. The
/// default is `Rust` post-#196 (was `Ffmpeg` until v0.17.0), so even with the
/// landmine removed it's worth being explicit: a stale VPS binary deserializing
/// against the OLD `PusherKind` definition still honors the operator's choice.
pub(crate) fn build_endpoint_init_entry(
    ep: &EndpointConfig,
    chunk_format: &str,
    start_chunk_id: i64,
) -> serde_json::Value {
    serde_json::json!({
        "alias": ep.alias,
        "service_type": ep.service_type,
        "stream_key": ep.stream_key,
        "is_fast": ep.is_fast,
        "chunk_format": chunk_format,
        "start_chunk_id": start_chunk_id,
        "pusher": ep.pusher,
        // #444: the server URL of a CUSTOM_RTMP endpoint (empty otherwise);
        // the VPS pushes to `<rtmp_url>/<stream_key>`.
        "rtmp_url": ep.rtmp_url,
    })
}

/// The per-endpoint switches the host sends with every VPS endpoint entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct VpsEndpointSwitches {
    /// #368: the `delivery.youtube_backup_ingest` switch; always on for the
    /// CI event (#470).
    pub youtube_backup_ingest: bool,
    /// #469: arm the VPS ingest fault hooks (the CI event only).
    pub fault_injection: bool,
}

impl VpsEndpointSwitches {
    /// The switches of the endpoints of the event being delivered: its config
    /// ones, and for the CI event the choice of the A/V-gate session that runs
    /// it (`"backup": false` = only the primary ingest, #476).
    pub(crate) async fn for_delivery(
        pool: &sqlx::SqlitePool,
        config: &Config,
        event_id: i64,
        event_name: &str,
    ) -> Self {
        let mut switches = Self::for_event(config, event_name);
        // Only the CI event has sessions.
        if switches.fault_injection {
            match rs_core::db::av_gate::backup_declined(pool, event_id).await {
                Ok(true) => {
                    tracing::info!(
                        event_id,
                        "backup ingest off: the A/V-gate session declined it"
                    );
                    switches.youtube_backup_ingest = false;
                }
                Ok(false) => {}
                Err(e) => tracing::warn!(event_id, "reading the A/V-gate session failed: {e}"),
            }
        }
        switches
    }

    /// The switches the config gives event `event_name`.
    fn for_event(config: &Config, event_name: &str) -> Self {
        let ci_event = fault_injection_enabled(event_name, &config.av_gate.event_name);
        Self {
            // #470: the owner keeps the backup off on both boxes. The CI event
            // runs it anyway, or nothing would test it until it goes back on.
            youtube_backup_ingest: config.delivery.youtube_backup_ingest || ci_event,
            fault_injection: ci_event,
        }
    }
}

/// #469: an event's endpoints are severable only when it is the host's CI
/// event (`av_gate.event_name`, "E2E-Test": immutable through
/// `PATCH /api/v1/config`). Every church event never gets the hooks.
pub(crate) fn fault_injection_enabled(event_name: &str, ci_event_name: &str) -> bool {
    !ci_event_name.is_empty() && event_name == ci_event_name
}

/// #368: the per-endpoint VPS entry the host sends (`/api/init`,
/// `/api/endpoints/add`): `build_endpoint_init_entry` plus
/// `youtube_backup_ingest` (the `delivery.youtube_backup_ingest` switch;
/// the VPS applies it to YouTube endpoints only, the others have no backup
/// ingest), `fault_injection` (#469) and `outage_clip` (#455).
pub(crate) fn build_vps_endpoint_entry(
    ep: &EndpointConfig,
    chunk_format: &str,
    start_chunk_id: i64,
    switches: VpsEndpointSwitches,
) -> serde_json::Value {
    let mut entry = build_endpoint_init_entry(ep, chunk_format, start_chunk_id);
    entry["youtube_backup_ingest"] = serde_json::json!(switches.youtube_backup_ingest);
    entry["fault_injection"] = serde_json::json!(switches.fault_injection);
    entry["outage_clip"] = serde_json::json!(!crate::outage_clip::is_silent(ep));
    entry
}

/// Returns the wire string a `PusherKind` serializes to. Used by audit and
/// dashboard payloads that want a stable lowercase tag.
#[allow(dead_code)]
pub(crate) fn pusher_wire_tag(p: PusherKind) -> &'static str {
    match p {
        PusherKind::Ffmpeg => "ffmpeg",
        PusherKind::Rust => "rust",
    }
}

/// Returns true if the DB-side status represents a live delivery instance
/// that we can talk to over HTTP.
pub(crate) fn is_delivery_active(status: &str) -> bool {
    matches!(
        status,
        "booting" | "initializing" | "delivering" | "running"
    )
}

/// Wider predicate than `is_delivery_active`: returns true when the row
/// represents a VPS that is either currently serving traffic OR being
/// spawned. `start_delivery` uses this to decide whether to short-circuit
/// (reuse existing row) vs. mark the row deleted and spawn fresh.
///
/// `creating` is included because an in-flight spawn shouldn't be raced
/// by a second `start_delivery` call. Anything else (`stopping`,
/// `failed`, `stopped`, `deleted`, unknown future statuses) is stale and
/// safe to clean up.
pub(crate) fn is_delivery_or_spawning(status: &str) -> bool {
    status == "creating" || is_delivery_active(status)
}

/// Where a delivery starts once S3 has been listed (#174, #472).
///
/// `target` is the strict live edge of the new session (latest sent + 1),
/// `first_in_s3` the first chunk key at or after it, and `session_max` the
/// newest chunk row of the event (sent or not), read AFTER the listing. A key
/// that no row of this session can have written is a stray of a cleared
/// session (an upload that raced the start's wipe), never the start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LiveEdgeStart {
    /// Start at the target: the next chunk is not in S3 yet.
    Target,
    /// #174: DB rows the S3 copy lacks; start at the first key of the session.
    Advance(i64),
    /// #472: the first key lies beyond the session; start at the target.
    IgnoreStray(i64),
}

pub(crate) fn live_edge_start(
    target: i64,
    first_in_s3: Option<i64>,
    session_max: Option<i64>,
) -> LiveEdgeStart {
    match first_in_s3 {
        Some(actual) if actual == target => LiveEdgeStart::Target,
        Some(actual) if actual <= session_max.unwrap_or(0) => LiveEdgeStart::Advance(actual),
        Some(actual) => LiveEdgeStart::IgnoreStray(actual),
        None => LiveEdgeStart::Target,
    }
}

/// Build the filename for a disk-persisted VPS log capture. Uses a
/// timestamp prefix so files sort chronologically in a directory listing.
pub(crate) fn delivery_log_filename(
    instance_id: i64,
    event_id: Option<i64>,
    unix_secs: u64,
) -> String {
    let evt = event_id
        .map(|e| e.to_string())
        .unwrap_or_else(|| "_".to_string());
    format!("{unix_secs}-evt{evt}-inst{instance_id}.log")
}

/// Pure helper: write `log_text` to `{dir}/{filename}`, creating `dir`
/// if missing. Returns the full path on success so tests can assert the
/// content landed where expected.
pub(crate) fn write_delivery_log_to_dir(
    dir: &std::path::Path,
    filename: &str,
    log_text: &str,
) -> std::io::Result<PathBuf> {
    std::fs::create_dir_all(dir)?;
    let path = dir.join(filename);
    std::fs::write(&path, log_text)?;
    Ok(path)
}

/// Persist VPS log text to disk as a companion to the DB row. Failure is
/// logged, not propagated; the return value says whether the file was
/// written (#449: the S3 copy is reaped only when the log landed somewhere).
pub(crate) fn persist_delivery_log_to_disk(
    dir: &std::path::Path,
    instance_id: i64,
    event_id: Option<i64>,
    log_text: &str,
) -> bool {
    let unix_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let filename = delivery_log_filename(instance_id, event_id, unix_secs);

    match write_delivery_log_to_dir(dir, &filename, log_text) {
        Ok(path) => {
            tracing::info!(
                path = %path.display(),
                bytes = log_text.len(),
                "VPS logs persisted to disk"
            );
            true
        }
        Err(e) => {
            tracing::warn!(
                dir = %dir.display(),
                filename,
                "VPS log disk write failed: {e}"
            );
            false
        }
    }
}

/// Permanent (non-retryable) Hetzner API errors. 401/403 = bad token,
/// 404 = server doesn't exist. Burning the 5-minute retry window for
/// these is wasted time + masks the real misconfig (#174 review
/// finding 4).
///
/// Patterns are anchored on word boundaries to avoid false positives
/// from log lines that happen to contain the digit triple, e.g.
/// "fetch chunk 4012 failed" or "x-ratelimit-remaining: 401" (#174
/// review-of-review finding 1).
pub fn is_permanent_hetzner_error(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    has_status_code(&lower, "401")
        || has_status_code(&lower, "403")
        || has_status_code(&lower, "404")
        || lower.contains("unauthorized")
        || lower.contains("forbidden")
        || lower.contains("not_found")
        || lower.contains("not found")
        || lower.contains("invalid_token")
        || lower.contains("invalid api token")
        || lower.contains("token_invalid")
}

/// True if `code` (e.g. "401") appears as an HTTP status code in `msg`,
/// not as a substring of a longer number or identifier. The code must
/// be bordered on BOTH sides by either: end-of-string, a non-ASCII-digit
/// non-ASCII-alphabetic character (whitespace, punctuation), OR specific
/// HTTP-context tokens. Anchoring prevents false positives like the
/// "401" inside chunk-id "4012", req-id "abc40134", or rate-limit
/// header "401-burst-window".
fn has_status_code(msg: &str, code: &str) -> bool {
    let bytes = msg.as_bytes();
    let code_bytes = code.as_bytes();
    let mut start = 0usize;
    while let Some(off) = msg[start..].find(code) {
        let i = start + off;
        let prev = if i == 0 { None } else { Some(bytes[i - 1]) };
        let next_idx = i + code_bytes.len();
        let next = if next_idx >= bytes.len() {
            None
        } else {
            Some(bytes[next_idx])
        };
        if !is_token_continuation(prev) && !is_token_continuation(next) {
            return true;
        }
        start = i + 1;
    }
    false
}

/// True if `b` is a byte that would extend the digit triple into a
/// longer token (digit, letter, or `-`). End-of-string and punctuation
/// like `:`, `_`, ` ` do NOT continue the token.
fn is_token_continuation(b: Option<u8>) -> bool {
    match b {
        None => false,
        Some(c) => c.is_ascii_digit() || c.is_ascii_alphabetic() || c == b'-',
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stray_key_beyond_the_session_never_becomes_the_start() {
        // #472, stream-pp 18.12.2026: target 63, the only key at or after it
        // was 3577 from the cleared morning session.
        assert_eq!(
            live_edge_start(63, Some(3577), Some(62)),
            LiveEdgeStart::IgnoreStray(3577)
        );
        assert_eq!(
            live_edge_start(10, Some(15), Some(14)),
            LiveEdgeStart::IgnoreStray(15),
            "one past the newest row is already no row of this session"
        );
        assert_eq!(
            live_edge_start(1, Some(40), None),
            LiveEdgeStart::IgnoreStray(40),
            "an event with no rows has no key of its own"
        );
    }

    #[test]
    fn a_key_of_the_session_still_advances_the_start() {
        // #174: rows the S3 copy lacks; start at the first key that exists.
        assert_eq!(
            live_edge_start(10, Some(12), Some(14)),
            LiveEdgeStart::Advance(12)
        );
        assert_eq!(
            live_edge_start(10, Some(14), Some(14)),
            LiveEdgeStart::Advance(14),
            "the newest row's own key is the session's"
        );
    }

    #[test]
    fn the_target_stays_when_s3_has_nothing_ahead_or_has_the_target() {
        assert_eq!(live_edge_start(63, None, Some(62)), LiveEdgeStart::Target);
        assert_eq!(
            live_edge_start(63, Some(63), Some(63)),
            LiveEdgeStart::Target
        );
    }

    #[test]
    fn is_delivery_active_live_states() {
        assert!(is_delivery_active("booting"));
        assert!(is_delivery_active("initializing"));
        assert!(is_delivery_active("delivering"));
        assert!(is_delivery_active("running"));
    }

    #[test]
    fn is_delivery_active_dead_states() {
        assert!(!is_delivery_active("creating"));
        assert!(!is_delivery_active("stopping"));
        assert!(!is_delivery_active("deleted"));
        assert!(!is_delivery_active("failed"));
        assert!(!is_delivery_active(""));
    }

    #[test]
    fn is_delivery_or_spawning_includes_creating_plus_active() {
        // Reuse-existing-row states: must short-circuit start_delivery.
        for s in [
            "creating",
            "booting",
            "initializing",
            "delivering",
            "running",
        ] {
            assert!(
                is_delivery_or_spawning(s),
                "{s} must short-circuit start_delivery"
            );
        }
    }

    #[test]
    fn is_delivery_or_spawning_excludes_stale_states() {
        // Stale states: must fall through to spawn fresh. Includes the
        // bug states from #165 (`failed`, `stopped`, `stopping`) plus
        // `deleted` and any unknown future status.
        for s in [
            "stopping",
            "failed",
            "stopped",
            "deleted",
            "unknown_future_status",
            "",
        ] {
            assert!(
                !is_delivery_or_spawning(s),
                "{s} must NOT short-circuit start_delivery (would block fresh spawn)"
            );
        }
    }

    #[test]
    fn delivery_log_filename_with_event() {
        assert_eq!(
            delivery_log_filename(42, Some(9279), 1_744_632_900),
            "1744632900-evt9279-inst42.log"
        );
    }

    #[test]
    fn delivery_log_filename_without_event() {
        assert_eq!(
            delivery_log_filename(7, None, 1_000_000_000),
            "1000000000-evt_-inst7.log"
        );
    }

    #[test]
    fn write_delivery_log_creates_missing_dir_and_file() {
        let tmp = std::env::temp_dir()
            .join(format!("restreamer-log-test-{}", std::process::id()))
            .join("nested");
        let _ = std::fs::remove_dir_all(tmp.parent().unwrap());

        let path = write_delivery_log_to_dir(&tmp, "probe.log", "hello\nworld").expect("write ok");
        assert_eq!(path, tmp.join("probe.log"));
        let read_back = std::fs::read_to_string(&path).expect("read ok");
        assert_eq!(read_back, "hello\nworld");

        std::fs::remove_dir_all(tmp.parent().unwrap()).ok();
    }

    fn make_endpoint(alias: &str, pusher: PusherKind) -> EndpointConfig {
        EndpointConfig {
            id: 1,
            alias: alias.to_string(),
            service_type: "youtube_hls".to_string(),
            stream_key: "key-xyz".to_string(),
            enabled: true,
            position_last: 0,
            delivered_bytes: 0,
            is_fast: false,
            pusher,
            prefetch_chunks: None,
            youtube_oauth_id: None,
            rtmp_url: String::new(),
            created_at: "2026-04-27T00:00:00Z".to_string(),
            updated_at: "2026-04-27T00:00:00Z".to_string(),
        }
    }

    #[test]
    fn init_entry_includes_pusher_rust() {
        // Regression for #103: VPS init payload MUST include the per-endpoint
        // pusher field. Without it, the VPS-side EndpointConfig deserializer
        // falls back to PusherKind::Ffmpeg via #[serde(default)] and the
        // operator's "pusher='rust'" choice is silently lost.
        let ep = make_endpoint("e2e rtmp", PusherKind::Rust);
        let v = build_endpoint_init_entry(&ep, "flv", 42);
        assert_eq!(
            v["pusher"], "rust",
            "pusher field must be present and 'rust'"
        );
        assert_eq!(v["alias"], "e2e rtmp");
        assert_eq!(v["start_chunk_id"], 42);
        assert_eq!(v["chunk_format"], "flv");
    }

    #[test]
    fn init_entry_includes_pusher_ffmpeg() {
        let ep = make_endpoint("FB-Zbynek", PusherKind::Ffmpeg);
        let v = build_endpoint_init_entry(&ep, "flv", 7);
        assert_eq!(
            v["pusher"], "ffmpeg",
            "pusher field must be present and 'ffmpeg'"
        );
    }

    #[test]
    fn init_entry_pusher_field_is_never_missing() {
        // Belt-and-braces: assert the JSON key exists for both variants. A
        // missing key (rather than wrong value) is the exact failure mode the
        // VPS silently absorbs via #[serde(default)].
        for p in [PusherKind::Ffmpeg, PusherKind::Rust] {
            let ep = make_endpoint("any", p);
            let v = build_endpoint_init_entry(&ep, "flv", 0);
            let obj = v.as_object().expect("init entry must be a JSON object");
            assert!(
                obj.contains_key("pusher"),
                "init entry missing 'pusher' field for {p:?}"
            );
        }
    }

    /// #368: the VPS learns the backup-ingest switch per endpoint, on both
    /// paths that send an endpoint (init and mid-stream add).
    #[test]
    fn vps_endpoint_entry_carries_the_youtube_backup_switch() {
        let ep = make_endpoint("e2e rtmp", PusherKind::Rust);
        for on in [true, false] {
            let switches = VpsEndpointSwitches {
                youtube_backup_ingest: on,
                fault_injection: !on,
            };
            let v = build_vps_endpoint_entry(&ep, "flv", 42, switches);
            assert_eq!(v["youtube_backup_ingest"], on);
            assert_eq!(
                v["fault_injection"], !on,
                "#469: the two switches stay apart"
            );
            assert_eq!(v["pusher"], "rust", "the init entry is kept whole");
            assert_eq!(v["start_chunk_id"], 42);
            assert_eq!(v["alias"], "e2e rtmp");
        }
    }

    /// #455: an outage sends nothing to YouTube; Facebook and the others keep
    /// the rescue clip.
    #[test]
    fn vps_endpoint_entry_keeps_the_outage_clip_off_youtube() {
        let switches = VpsEndpointSwitches {
            youtube_backup_ingest: false,
            fault_injection: false,
        };
        let mut ep = make_endpoint("any", PusherKind::Rust);
        for (service, clip) in [("YT_RTMP", false), ("FB", true), ("CUSTOM_RTMP", true)] {
            ep.service_type = service.to_string();
            let v = build_vps_endpoint_entry(&ep, "flv", 42, switches);
            assert_eq!(v["outage_clip"], clip, "{service}");
        }
    }

    /// #469: only the host's CI event arms the VPS fault hooks.
    #[test]
    fn only_the_ci_event_arms_fault_injection() {
        let mut config = Config::for_testing();
        config.av_gate.event_name = "E2E-Test".to_string();
        config.delivery.youtube_backup_ingest = true;
        assert_eq!(
            VpsEndpointSwitches::for_event(&config, "E2E-Test"),
            VpsEndpointSwitches {
                youtube_backup_ingest: true,
                fault_injection: true
            }
        );
        assert_eq!(
            VpsEndpointSwitches::for_event(&config, "Nedeľa 10:00"),
            VpsEndpointSwitches {
                youtube_backup_ingest: true,
                fault_injection: false
            }
        );
        config.delivery.youtube_backup_ingest = false;
        // #470: the boxes run without the backup; the CI gate still tests it.
        assert!(VpsEndpointSwitches::for_event(&config, "E2E-Test").youtube_backup_ingest);
        assert!(!VpsEndpointSwitches::for_event(&config, "Nedeľa 10:00").youtube_backup_ingest);
        assert!(fault_injection_enabled("E2E-Test", "E2E-Test"));
        assert!(!fault_injection_enabled("E2E-Test-2", "E2E-Test"));
        assert!(
            !fault_injection_enabled("", ""),
            "an unset CI event name arms nothing"
        );
    }

    /// #476: a session that declined the backup runs the CI event on the
    /// primary alone, whatever the config says. Only while it drives the event:
    /// once it waits for its video, another run may own the event.
    #[tokio::test]
    async fn a_running_session_can_decline_the_backup() {
        use rs_core::db::av_gate::{AvGateSessionRow, save};
        let pool = rs_core::db::create_memory_pool().await.unwrap();
        rs_core::db::run_migrations(&pool).await.unwrap();
        let mut config = Config::for_testing();
        config.av_gate.event_name = "E2E-Test".to_string();
        config.delivery.youtube_backup_ingest = true;
        let backup = async |id: i64, name: &str| {
            let s = VpsEndpointSwitches::for_delivery(&pool, &config, id, name).await;
            assert_eq!(s.fault_injection, name == "E2E-Test");
            s.youtube_backup_ingest
        };
        assert!(backup(9, "E2E-Test").await, "no session");
        let mut row = AvGateSessionRow::new_starting("s", "r", "t", "2026-12-25T10:00:00.000Z");
        row.event_id = Some(9);
        save(&pool, &row).await.unwrap();
        assert!(backup(9, "E2E-Test").await, "a session that wants it");
        row.backup = false;
        for (state, on) in [
            ("starting", false),
            ("ready", false),
            ("processing", true),
            ("done", true),
            ("failed", true),
        ] {
            row.state = state.to_string();
            save(&pool, &row).await.unwrap();
            assert_eq!(backup(9, "E2E-Test").await, on, "{state}");
        }
        row.state = "ready".to_string();
        save(&pool, &row).await.unwrap();
        assert!(backup(10, "E2E-Test").await, "a session of another event");
        assert!(backup(9, "Sunday").await, "never a real event");
    }

    /// #444: the custom server URL travels to the VPS on init AND add, and
    /// the VPS-side config parses it.
    #[test]
    fn vps_endpoint_entry_carries_the_custom_rtmp_url() {
        let mut ep = make_endpoint("castr", PusherKind::Rust);
        ep.service_type = "CUSTOM_RTMP".to_string();
        ep.rtmp_url = "rtmp://fr.castr.io/static".to_string();
        let switches = VpsEndpointSwitches {
            youtube_backup_ingest: true,
            fault_injection: false,
        };
        let v = build_vps_endpoint_entry(&ep, "flv", 42, switches);
        assert_eq!(v["rtmp_url"], "rtmp://fr.castr.io/static");
        assert_eq!(v["service_type"], "CUSTOM_RTMP");
        assert_eq!(
            build_endpoint_init_entry(&ep, "flv", 1)["rtmp_url"],
            v["rtmp_url"]
        );
        let plain = build_endpoint_init_entry(&make_endpoint("yt", PusherKind::Rust), "flv", 1);
        assert_eq!(plain["rtmp_url"], "");
    }

    #[test]
    fn pusher_wire_tag_matches_serde_rename() {
        assert_eq!(pusher_wire_tag(PusherKind::Ffmpeg), "ffmpeg");
        assert_eq!(pusher_wire_tag(PusherKind::Rust), "rust");
    }

    #[test]
    fn permanent_hetzner_error_classifies_4xx() {
        assert!(is_permanent_hetzner_error("API returned 401 Unauthorized"));
        assert!(is_permanent_hetzner_error("403 Forbidden"));
        assert!(is_permanent_hetzner_error("404 not found"));
        assert!(is_permanent_hetzner_error("invalid_token"));
        assert!(is_permanent_hetzner_error("status code: 404"));
        assert!(is_permanent_hetzner_error("HTTP 403 Forbidden"));
        assert!(is_permanent_hetzner_error("status_code=401"));
    }

    #[test]
    fn transient_hetzner_error_does_not_match_permanent() {
        assert!(!is_permanent_hetzner_error("503 Service Unavailable"));
        assert!(!is_permanent_hetzner_error("500 Internal Server Error"));
        assert!(!is_permanent_hetzner_error(
            "connection timed out after 30s"
        ));
        assert!(!is_permanent_hetzner_error("dns lookup failure"));
    }

    #[test]
    fn permanent_classifier_does_not_match_unrelated_digit_triples() {
        // Substring "401" inside a chunk-id or rate-limit header is NOT a
        // permanent classification (#174 review-of-review #1).
        assert!(!is_permanent_hetzner_error(
            "fetch chunk 4012 failed: connection reset"
        ));
        assert!(!is_permanent_hetzner_error(
            "rate limit header: x-ratelimit-remaining=401-burst-window"
        ));
        assert!(!is_permanent_hetzner_error("req-id: abc40134"));
        assert!(!is_permanent_hetzner_error("retry: 1404 attempts left"));
    }
}
