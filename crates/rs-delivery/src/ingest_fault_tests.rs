//! #469: an endpoint's fault hook, on real loopback sockets.

use super::test_sockets::{pair, reads_eof};
use super::*;

fn cfg(fault_injection: bool) -> crate::api::EndpointConfig {
    let mut cfg = crate::EndpointHandle::stub_for_test(1).config().clone();
    cfg.fault_injection = fault_injection;
    cfg
}

#[tokio::test]
async fn only_an_endpoint_of_the_ci_event_gets_a_fault_hook() {
    assert!(hook_for(&cfg(true)).is_some());
    assert!(hook_for(&cfg(false)).is_none());
}

/// An init/add entry from a host that predates #469 (or any event but the CI
/// one) carries no `fault_injection`: the endpoint is unarmed.
#[test]
fn an_endpoint_entry_without_fault_injection_is_unarmed() {
    let base = serde_json::json!({"alias": "yt", "service_type": "YT_RTMP", "stream_key": "k"});
    let plain: crate::api::EndpointConfig = serde_json::from_value(base.clone()).expect("parse");
    assert!(!plain.fault_injection);
    assert!(hook_for(&plain).is_none());
    let mut armed = base;
    armed["fault_injection"] = serde_json::json!(true);
    let armed: crate::api::EndpointConfig = serde_json::from_value(armed).expect("parse");
    assert!(hook_for(&armed).is_some());
}

#[tokio::test]
async fn a_sever_cuts_the_live_session_once() {
    let hook = FaultHook::default();
    let (session, mut peer) = pair().await;
    let _reg = hook.register(&session).unwrap();

    assert_eq!(sever(Some(&hook)), SeverOutcome::Severed);
    assert!(reads_eof(&mut peer).await, "the session is cut");
    assert_eq!(
        sever(Some(&hook)),
        SeverOutcome::NoLiveSession,
        "a second sever before the reconnect finds nothing to cut"
    );
}

#[test]
fn an_endpoint_that_never_connected_has_nothing_to_sever() {
    assert_eq!(
        sever(Some(&FaultHook::default())),
        SeverOutcome::NoLiveSession
    );
}

#[test]
fn an_endpoint_without_a_hook_refuses() {
    assert_eq!(sever(None), SeverOutcome::Disabled);
}

#[test]
fn the_audit_row_names_the_endpoint_ingest_and_last_chunk() {
    let row = fault_injected_row("e2e rtmp", 41, 1_793_139_500_000);
    assert_eq!(row.action, Action::FaultInjected);
    assert_eq!(row.severity, Severity::Warn);
    assert_eq!(row.source, Source::Vps);
    assert_eq!(row.endpoint.as_deref(), Some("e2e rtmp"));
    assert_eq!(
        row.detail,
        serde_json::json!({
            "alias": "e2e rtmp",
            "ingest": "primary",
            "last_pushed_chunk_id": 41,
            "unix_ms": 1_793_139_500_000_i64,
        })
    );
}

/// #469: the golden line the CI gate's Python suite parses is what the
/// handler logs, with the alias in the message text.
#[test]
fn the_ci_gate_golden_fault_line_is_what_the_vps_writes() {
    let g = crate::chunk_push_log::ci_gate_golden("fault_injected");
    assert_eq!(g["ingest"], "primary");
    assert_eq!(
        fault_injected_line(
            g["alias"].as_str().expect("alias"),
            g["last_pushed_chunk_id"].as_i64().expect("chunk id"),
            g["unix_ms"].as_i64().expect("unix_ms"),
        ),
        g["line"].as_str().expect("line")
    );
    assert_eq!(
        fault_injected_line("e2e rtmp", 29, 1_793_139_500_000),
        "fault_injected alias=e2e rtmp ingest=primary last_pushed_chunk_id=29 unix_ms=1793139500000 (#469)"
    );
}
