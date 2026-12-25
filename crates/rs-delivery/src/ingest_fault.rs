//! #469: the fault hook of one endpoint's push session, armed only for the
//! host's CI event.
//!
//! On 17.12.2026 a YouTube push died mid-chunk and its reconnect broke the
//! broadcast (#467); no CI gate ever killed an ingest. The host now sets
//! `fault_injection` on the endpoints of its CI event only. For those,
//! `EndpointHandle::spawn` puts a [`FaultHook`] into the endpoint stats, the
//! one pusher factory (`pushable::build_endpoint_pusher`) installs it on the
//! pusher, and `POST /api/fault/sever_ingest` ([`sever`]) cuts the live
//! session the way the network did: its in-flight write fails.
//!
//! A sever is audited (`fault_injected`, [`fault_injected_row`]) and logged
//! ([`fault_injected_line`], alias in the MESSAGE text: the VPS log capture
//! keeps only the message). The CI death gate excuses exactly one
//! `endpoint_rtmp_push_died` row per sever, keyed on that audit row.

use rs_core::audit::{Action, Severity, Source};
use rs_rtmp_push::{FaultHook, SeverError};

use crate::audit_ring::RingRowParts;
use crate::chunk_push_log::INGEST;

/// The fault hook of an endpoint configured with `fault_injection` (the
/// host's CI event); `None` (nothing severable) for every other.
pub(crate) fn hook_for(cfg: &crate::api::EndpointConfig) -> Option<FaultHook> {
    cfg.fault_injection.then(FaultHook::default)
}

/// What a sever request did.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SeverOutcome {
    /// The live session was shut down.
    Severed,
    /// The endpoint has no fault hook (not the CI event).
    Disabled,
    /// No live session (not connected yet, between sessions, a ffmpeg
    /// endpoint).
    NoLiveSession,
    /// The shutdown call itself failed.
    Failed(String),
}

/// Sever the live session of an endpoint with `hook` (if armed).
pub(crate) fn sever(hook: Option<&FaultHook>) -> SeverOutcome {
    let Some(hook) = hook else {
        return SeverOutcome::Disabled;
    };
    match hook.sever() {
        Ok(()) => SeverOutcome::Severed,
        Err(SeverError::NoSession) => SeverOutcome::NoLiveSession,
        Err(SeverError::Io(e)) => SeverOutcome::Failed(e.to_string()),
    }
}

/// The audit row of a sever (copied into the host audit log, where the CI
/// death gate reads it).
pub(crate) fn fault_injected_row(
    alias: &str,
    last_pushed_chunk_id: i64,
    unix_ms: i64,
) -> RingRowParts {
    RingRowParts {
        severity: Severity::Warn,
        source: Source::Vps,
        endpoint: Some(alias.to_string()),
        action: Action::FaultInjected,
        detail: serde_json::json!({
            "alias": alias,
            "ingest": INGEST,
            "last_pushed_chunk_id": last_pushed_chunk_id,
            "unix_ms": unix_ms,
        }),
    }
}

/// The VPS log line of a sever, read by the CI gate's log check
/// (`scripts/ci/ingest_fault_gate.py`).
pub(crate) fn fault_injected_line(alias: &str, last_pushed_chunk_id: i64, unix_ms: i64) -> String {
    format!(
        "fault_injected alias={alias} ingest={INGEST} last_pushed_chunk_id={last_pushed_chunk_id} unix_ms={unix_ms} (#469)"
    )
}

/// Real loopback sockets for the fault tests of this module and of
/// `api_fault` (one copy, #469).
#[cfg(test)]
pub(crate) mod test_sockets {
    use std::time::Duration;
    use tokio::io::AsyncReadExt;
    use tokio::net::{TcpListener, TcpStream};

    /// A connected (client, server) pair on 127.0.0.1.
    pub(crate) async fn pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let client = TcpStream::connect(addr).await.expect("connect");
        let (server, _) = listener.accept().await.expect("accept");
        (client, server)
    }

    /// The peer of a severed socket reads EOF within 5 s.
    pub(crate) async fn reads_eof(server: &mut TcpStream) -> bool {
        let mut buf = [0u8; 8];
        matches!(
            tokio::time::timeout(Duration::from_secs(5), server.read(&mut buf)).await,
            Ok(Ok(0))
        )
    }
}

#[cfg(test)]
#[path = "ingest_fault_tests.rs"]
mod tests;
