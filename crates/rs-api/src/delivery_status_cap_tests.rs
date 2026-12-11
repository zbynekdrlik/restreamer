//! Unit tests for `cap_endpoint_delay_secs` — the per-endpoint dashboard
//! delay-number cap (FIX B, #232).
//!
//! Before this cap, the per-endpoint `chunk_delay_secs` was the raw output of
//! `get_cache_duration_secs` (sum of every sent chunk above the read position).
//! A fast/behind endpoint — or one whose `current_chunk_id` momentarily reads 0
//! — showed the whole S3 backlog (e.g. 7800s). These tests lock the bounded
//! behavior for both endpoint classes.

use crate::delivery_status::cap_endpoint_delay_secs;

#[test]
fn delayed_endpoint_caps_at_target_times_1_5() {
    // target = 120s → cap = 180s. A 7800s ghost must be clamped to 180.
    assert_eq!(cap_endpoint_delay_secs(7800.0, false, 120, 0), 180.0);
}

#[test]
fn delayed_endpoint_passes_value_below_cap_unchanged() {
    // 90s of buffer under a 120s target (cap 180) is a legitimate value.
    assert_eq!(cap_endpoint_delay_secs(90.0, false, 120, 874), 90.0);
}

#[test]
fn fast_endpoint_caps_at_small_constant() {
    // Fast endpoint (delivery_delay == 0): a 7800s raw value is meaningless.
    // Must clamp to the fast cap, NOT to 1.5*0 = 0.
    //
    // #295: the cap was 30.0, set when a fast endpoint was assumed to sit at
    // 2-5s near-live. The #294 controller ratchets the read-delay up and HOLDS
    // it, legitimately reaching the 120s ceiling, so a 30s cap silently clipped
    // real values and hid from the operator what the endpoint was holding. The
    // cap now matches the controller ceiling — still bounded, still ghost-proof.
    assert_eq!(cap_endpoint_delay_secs(7800.0, true, 0, 0), 120.0);
    // A legitimately ratcheted value that the old 30s cap would have clipped
    // now passes through intact — the whole point of #295.
    assert_eq!(cap_endpoint_delay_secs(45.0, true, 0, 874), 45.0);
    assert_eq!(cap_endpoint_delay_secs(120.0, true, 0, 874), 120.0);
}

#[test]
fn fast_endpoint_passes_small_value_unchanged() {
    // A genuinely near-live fast endpoint shows its real small buffer.
    assert_eq!(cap_endpoint_delay_secs(5.0, true, 0, 874), 5.0);
}

#[test]
fn zero_target_falls_back_to_fast_cap_even_when_not_flagged_fast() {
    // Defensive: a garbage/zero target on a non-fast endpoint must not yield a
    // 1.5*0 = 0 cap that would zero out a real value. Fall back to the fast cap
    // so the number is bounded but never collapses to 0.
    assert_eq!(cap_endpoint_delay_secs(7800.0, false, 0, 0), 120.0);
    // Below the fast cap → unchanged.
    assert_eq!(cap_endpoint_delay_secs(12.0, false, 0, 874), 12.0);
}

#[test]
fn negative_raw_is_floored_to_zero() {
    // get_cache_duration_secs cannot return negative, but the cap must never
    // surface a negative delay to the dashboard regardless.
    assert_eq!(cap_endpoint_delay_secs(-5.0, false, 120, 874), 0.0);
    assert_eq!(cap_endpoint_delay_secs(-5.0, true, 0, 874), 0.0);
}

/// #454: a delayed endpoint never skips content after an outage, so it can
/// legitimately sit minutes behind live. With a real read position the sum
/// above it is that real backlog, and the dashboard must show it (run
/// 48251147102: 418 s real, 180 s shown). Only a position of 0 is the ghost.
#[test]
fn delayed_endpoint_with_a_real_position_shows_its_whole_backlog() {
    assert_eq!(cap_endpoint_delay_secs(418.0, false, 120, 874), 418.0);
    // The ghost (position 0 sums the whole S3 history) stays capped.
    assert_eq!(cap_endpoint_delay_secs(7800.0, false, 120, 0), 180.0);
}

/// #437: the VPS entry's skips ahead and backup ingest reach the host; an
/// older VPS (no fields) reads as 0 skips and no backup.
#[test]
fn the_vps_stream_health_states_are_parsed() {
    use crate::delivery_status::parse_stream_health;
    let entry = serde_json::json!({
        "skips_ahead": { "count": 25, "last_at_unix_ms": 1_700_000_000_000_i64 },
        "backup_ingest": {
            "connected": true, "reconnect_count": 1, "chunks_pushed": 372,
            "dropped_chunks": 75, "last_error": null, "last_chunk_id": 1806
        }
    });
    let (skips, backup) = parse_stream_health(&entry);
    assert_eq!(skips, 25);
    assert_eq!(
        backup,
        Some(rs_core::models::BackupIngestMetrics {
            connected: true,
            chunks_pushed: 372,
            dropped_chunks: 75,
            last_chunk_id: Some(1806),
        })
    );
    assert_eq!(parse_stream_health(&serde_json::json!({})), (0, None));
    assert_eq!(
        parse_stream_health(&serde_json::json!({ "backup_ingest": null })).1,
        None
    );
    assert_eq!(
        parse_stream_health(&serde_json::json!({ "backup_ingest": { "bogus": 1 } })).1,
        None,
        "an unreadable backup_ingest is none (and logged)"
    );
}
