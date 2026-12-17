//! #469: an endpoint's ingest fault hooks, on real loopback sockets.

use super::*;
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};

async fn pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local addr");
    let client = TcpStream::connect(addr).await.expect("connect");
    let (server, _) = listener.accept().await.expect("accept");
    (client, server)
}

async fn reads_eof(server: &mut TcpStream) -> bool {
    let mut buf = [0u8; 8];
    matches!(
        tokio::time::timeout(Duration::from_secs(5), server.read(&mut buf)).await,
        Ok(Ok(0))
    )
}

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

#[tokio::test]
async fn a_sever_cuts_exactly_the_named_ingest() {
    let faults = IngestFaults::default();
    let (primary, mut primary_peer) = pair().await;
    let (backup, mut backup_peer) = pair().await;
    let _p = faults.hook(Ingest::Primary).register(&primary).unwrap();
    let _b = faults.hook(Ingest::Backup).register(&backup).unwrap();

    assert_eq!(sever(Some(&faults), Ingest::Primary), SeverOutcome::Severed);

    assert!(reads_eof(&mut primary_peer).await, "the primary is cut");
    assert!(
        faults.hook(Ingest::Backup).is_armed(),
        "the backup is untouched"
    );
    assert_eq!(sever(Some(&faults), Ingest::Backup), SeverOutcome::Severed);
    assert!(reads_eof(&mut backup_peer).await, "then the backup is cut");
}

#[tokio::test]
async fn a_second_sever_before_the_reconnect_finds_no_live_session() {
    let faults = IngestFaults::default();
    let (primary, _peer) = pair().await;
    let _p = faults.hook(Ingest::Primary).register(&primary).unwrap();
    assert_eq!(sever(Some(&faults), Ingest::Primary), SeverOutcome::Severed);
    assert_eq!(
        sever(Some(&faults), Ingest::Primary),
        SeverOutcome::NoLiveSession
    );
    assert_eq!(
        sever(Some(&faults), Ingest::Backup),
        SeverOutcome::NoLiveSession,
        "a backup that never connected has nothing to sever"
    );
}

#[test]
fn an_endpoint_without_hooks_refuses() {
    assert_eq!(sever(None, Ingest::Primary), SeverOutcome::Disabled);
    assert_eq!(sever(None, Ingest::Backup), SeverOutcome::Disabled);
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
