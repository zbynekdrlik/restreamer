//! #469: an endpoint's ingest fault hooks, on real loopback sockets.

use super::test_sockets::{pair, reads_eof};
use super::*;

fn cfg(fault_injection: bool) -> crate::api::EndpointConfig {
    let mut cfg = crate::EndpointHandle::stub_for_test(1).config().clone();
    cfg.fault_injection = fault_injection;
    cfg
}

#[tokio::test]
async fn only_an_endpoint_of_the_ci_event_gets_fault_hooks() {
    assert!(faults_for(&cfg(true)).is_some());
    assert!(faults_for(&cfg(false)).is_none());
}

/// An init/add entry from a host that predates #469 (or any event but the CI
/// one) carries no `fault_injection`: the endpoint is unarmed.
#[test]
fn an_endpoint_entry_without_fault_injection_is_unarmed() {
    let base = serde_json::json!({"alias": "yt", "service_type": "YT_RTMP", "stream_key": "k"});
    let plain: crate::api::EndpointConfig = serde_json::from_value(base.clone()).expect("parse");
    assert!(!plain.fault_injection);
    assert!(faults_for(&plain).is_none());
    let mut armed = base;
    armed["fault_injection"] = serde_json::json!(true);
    let armed: crate::api::EndpointConfig = serde_json::from_value(armed).expect("parse");
    assert!(faults_for(&armed).is_some());
}

#[tokio::test]
async fn a_sever_cuts_exactly_the_named_ingest() {
    let faults = IngestFaults::default();
    let (primary, mut primary_peer) = pair().await;
    let (backup, mut backup_peer) = pair().await;
    let _p = faults.hook(Ingest::Primary).register(&primary).unwrap();
    let _b = faults.hook(Ingest::Backup).register(&backup).unwrap();

    assert_eq!(
        sever(Some(&faults), Ingest::Primary),
        FaultOutcome::Injected
    );

    assert!(reads_eof(&mut primary_peer).await, "the primary is cut");
    assert!(
        faults.hook(Ingest::Backup).is_armed(),
        "the backup is untouched"
    );
    assert_eq!(sever(Some(&faults), Ingest::Backup), FaultOutcome::Injected);
    assert!(reads_eof(&mut backup_peer).await, "then the backup is cut");
}

#[tokio::test]
async fn a_second_sever_before_the_reconnect_finds_no_live_session() {
    let faults = IngestFaults::default();
    let (primary, _peer) = pair().await;
    let _p = faults.hook(Ingest::Primary).register(&primary).unwrap();
    assert_eq!(
        sever(Some(&faults), Ingest::Primary),
        FaultOutcome::Injected
    );
    assert_eq!(
        sever(Some(&faults), Ingest::Primary),
        FaultOutcome::NoLiveSession
    );
    assert_eq!(
        sever(Some(&faults), Ingest::Backup),
        FaultOutcome::NoLiveSession,
        "a backup that never connected has nothing to sever"
    );
}

#[test]
fn an_endpoint_without_hooks_refuses() {
    assert_eq!(sever(None, Ingest::Primary), FaultOutcome::Disabled);
    assert_eq!(sever(None, Ingest::Backup), FaultOutcome::Disabled);
}

#[test]
fn the_audit_row_names_the_endpoint_ingest_and_last_chunk() {
    let row = fault_injected_row("e2e rtmp", Ingest::Backup, Some(41), 1_793_139_500_000);
    assert_eq!(row.action, Action::FaultInjected);
    assert_eq!(row.severity, Severity::Warn);
    assert_eq!(row.source, Source::Vps);
    assert_eq!(row.endpoint.as_deref(), Some("e2e rtmp"));
    assert_eq!(
        row.detail,
        serde_json::json!({
            "alias": "e2e rtmp",
            "ingest": "backup",
            "last_pushed_chunk_id": 41,
            "unix_ms": 1_793_139_500_000_i64,
        })
    );
    let none = fault_injected_row("yt", Ingest::Primary, None, 5);
    assert_eq!(none.detail["ingest"], "primary");
    assert!(none.detail["last_pushed_chunk_id"].is_null());
}

/// #469: the golden line the CI gate's Python suite parses is what the
/// handler logs.
#[test]
fn the_ci_gate_golden_fault_line_is_what_the_vps_writes() {
    let g = crate::chunk_push_log::ci_gate_golden("fault_injected");
    let ingest: Ingest = serde_json::from_value(g["ingest"].clone()).expect("ingest");
    assert_eq!(
        fault_injected_line(
            g["alias"].as_str().expect("alias"),
            ingest,
            g["last_pushed_chunk_id"].as_i64(),
            g["unix_ms"].as_i64().expect("unix_ms"),
        ),
        g["line"].as_str().expect("line")
    );
}

#[test]
fn the_log_line_carries_the_alias_in_the_message_text() {
    assert_eq!(
        fault_injected_line("e2e rtmp", Ingest::Primary, Some(29), 1_793_139_500_000),
        "fault_injected alias=e2e rtmp ingest=primary last_pushed_chunk_id=29 unix_ms=1793139500000 (#469)"
    );
    assert_eq!(
        fault_injected_line("yt", Ingest::Backup, None, 7),
        "fault_injected alias=yt ingest=backup last_pushed_chunk_id=- unix_ms=7 (#469)"
    );
}

#[tokio::test(start_paused = true)]
async fn a_stall_holds_exactly_the_named_ingest_and_cuts_nothing() {
    let faults = IngestFaults::default();
    let (primary, _primary_peer) = pair().await;
    let (backup, _backup_peer) = pair().await;
    let _p = faults.hook(Ingest::Primary).register(&primary).unwrap();
    let _b = faults.hook(Ingest::Backup).register(&backup).unwrap();
    let t0 = tokio::time::Instant::now();

    assert_eq!(
        stall(
            Some(&faults),
            Ingest::Backup,
            std::time::Duration::from_millis(14_000)
        ),
        FaultOutcome::Injected
    );

    assert_eq!(
        faults.hook(Ingest::Backup).stall_deadline(),
        Some(t0 + std::time::Duration::from_millis(14_000))
    );
    assert_eq!(
        faults.hook(Ingest::Primary).stall_deadline(),
        None,
        "the primary is untouched"
    );
    assert!(
        faults.hook(Ingest::Backup).is_armed(),
        "a stall cuts nothing"
    );
}

#[tokio::test]
async fn a_stall_needs_hooks_and_a_live_session() {
    let d = std::time::Duration::from_secs(5);
    assert_eq!(stall(None, Ingest::Backup, d), FaultOutcome::Disabled);
    let faults = IngestFaults::default();
    assert_eq!(
        stall(Some(&faults), Ingest::Backup, d),
        FaultOutcome::NoLiveSession
    );
}

#[test]
fn a_stall_stays_between_one_second_and_the_backup_write_timeout() {
    assert!(!STALL_MS.contains(&999));
    assert!(STALL_MS.contains(&1_000));
    assert!(STALL_MS.contains(&25_000));
    assert!(!STALL_MS.contains(&25_001));
    assert!(
        *STALL_MS.end() < crate::backup_mirror::BACKUP_WRITE_TIMEOUT.as_millis() as u64,
        "a stall must never reach the write timeout, or it kills the session"
    );
}

#[test]
fn the_stall_row_names_the_endpoint_ingest_length_and_last_chunk() {
    let row = fault_stalled_row("e2e rtmp", Ingest::Backup, 14_000, Some(41), 9);
    assert_eq!(row.action, Action::FaultStalled);
    assert_eq!(row.severity, Severity::Warn);
    assert_eq!(row.source, Source::Vps);
    assert_eq!(row.endpoint.as_deref(), Some("e2e rtmp"));
    assert_eq!(
        row.detail,
        serde_json::json!({
            "alias": "e2e rtmp",
            "ingest": "backup",
            "stall_ms": 14_000,
            "last_pushed_chunk_id": 41,
            "unix_ms": 9,
        })
    );
}

/// #469: the golden stall line the CI gate's Python suite parses is what the
/// handler logs.
#[test]
fn the_ci_gate_golden_stall_line_is_what_the_vps_writes() {
    let g = crate::chunk_push_log::ci_gate_golden("fault_stalled");
    let ingest: Ingest = serde_json::from_value(g["ingest"].clone()).expect("ingest");
    assert_eq!(
        fault_stalled_line(
            g["alias"].as_str().expect("alias"),
            ingest,
            g["stall_ms"].as_u64().expect("stall_ms"),
            g["last_pushed_chunk_id"].as_i64(),
            g["unix_ms"].as_i64().expect("unix_ms"),
        ),
        g["line"].as_str().expect("line")
    );
    assert_eq!(
        fault_stalled_line("yt", Ingest::Primary, 1_000, None, 7),
        "fault_stalled alias=yt ingest=primary stall_ms=1000 last_pushed_chunk_id=- unix_ms=7 (#469)"
    );
}
