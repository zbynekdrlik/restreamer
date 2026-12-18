//! #469: the fault hooks of one endpoint's two ingests (primary and YouTube
//! backup), armed only for the host's CI event.
//!
//! On 17.12.2026 a YouTube primary died mid-chunk and its reconnect shifted
//! it 1.4 s against the backup (#467); no CI gate ever killed an ingest. The
//! host now sets `fault_injection` on the endpoints of its CI event only. For
//! those, `EndpointHandle::spawn` puts an [`IngestFaults`] into the endpoint
//! stats, the one pusher factory (`backup_mirror::build_endpoint_pusher`)
//! installs its hooks on the primary and backup pushers, and
//! `POST /api/fault/sever_ingest` ([`sever`]) cuts one ingest's live session
//! the way the network did: its in-flight write fails.
//!
//! A sever is audited (`fault_injected`, [`fault_injected_row`]) and logged
//! ([`fault_injected_line`], alias in the MESSAGE text: the VPS log capture
//! keeps only the message). The CI death gate excuses exactly one
//! `endpoint_rtmp_push_died` row per primary sever, keyed on that audit row.

use std::sync::Arc;

use rs_core::audit::{Action, Severity, Source};
use rs_rtmp_push::{FaultHook, SeverError};

use crate::audit_ring::RingRowParts;
use crate::chunk_push_log::Ingest;

/// The fault hooks of one endpoint: one per ingest.
#[derive(Debug, Default)]
pub struct IngestFaults {
    primary: FaultHook,
    backup: FaultHook,
}

impl IngestFaults {
    /// The hook every session of `ingest`'s pusher registers on.
    pub(crate) fn hook(&self, ingest: Ingest) -> &FaultHook {
        match ingest {
            Ingest::Primary => &self.primary,
            Ingest::Backup => &self.backup,
        }
    }
}

/// The fault hooks of an endpoint configured with `fault_injection` (the
/// host's CI event); `None` (no hooks, nothing severable) for every other.
pub(crate) fn faults_for(cfg: &crate::api::EndpointConfig) -> Option<Arc<IngestFaults>> {
    cfg.fault_injection
        .then(|| Arc::new(IngestFaults::default()))
}

/// What a sever or stall request did.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FaultOutcome {
    /// The ingest's live session was shut down, or its sends are held.
    Injected,
    /// The endpoint has no fault hooks (not the CI event).
    Disabled,
    /// No live session of that ingest (not connected yet, between sessions,
    /// a ffmpeg / TEST_FILE endpoint, or no backup).
    NoLiveSession,
    /// The shutdown call itself failed (a sever only).
    Failed(String),
}

/// Sever `ingest` of an endpoint with `faults` (its `IngestFaults`, if armed).
pub(crate) fn sever(faults: Option<&IngestFaults>, ingest: Ingest) -> FaultOutcome {
    let Some(faults) = faults else {
        return FaultOutcome::Disabled;
    };
    match faults.hook(ingest).sever() {
        Ok(()) => FaultOutcome::Injected,
        Err(SeverError::NoSession) => FaultOutcome::NoLiveSession,
        Err(SeverError::Io(e)) => FaultOutcome::Failed(e.to_string()),
    }
}

/// The audit row of a sever (mirrored to the host audit log, where the CI
/// death gate reads it).
/// What a stall may last (#469): long enough for the YouTube backup to fall
/// past its queue bound (4 chunks of ~2 s), short enough that the stalled push
/// stays inside the 30 s backup write timeout and kills nothing.
pub(crate) const STALL_MS: std::ops::RangeInclusive<u64> = 1_000..=25_000;

/// Hold one ingest's live sends for `duration` (#469): nothing is cut.
pub(crate) fn stall(
    faults: Option<&IngestFaults>,
    ingest: Ingest,
    duration: std::time::Duration,
) -> FaultOutcome {
    let Some(faults) = faults else {
        return FaultOutcome::Disabled;
    };
    match faults.hook(ingest).stall(duration) {
        Ok(()) => FaultOutcome::Injected,
        Err(SeverError::NoSession) => FaultOutcome::NoLiveSession,
        Err(SeverError::Io(e)) => FaultOutcome::Failed(e.to_string()),
    }
}

pub(crate) fn fault_stalled_row(
    alias: &str,
    ingest: Ingest,
    stall_ms: u64,
    last_pushed_chunk_id: Option<i64>,
    unix_ms: i64,
) -> RingRowParts {
    RingRowParts {
        severity: Severity::Warn,
        source: Source::Vps,
        endpoint: Some(alias.to_string()),
        action: Action::FaultStalled,
        detail: serde_json::json!({
            "alias": alias,
            "ingest": ingest.label(),
            "stall_ms": stall_ms,
            "last_pushed_chunk_id": last_pushed_chunk_id,
            "unix_ms": unix_ms,
        }),
    }
}

/// The VPS log line of a stall; the CI gate's stall check parses it.
pub(crate) fn fault_stalled_line(
    alias: &str,
    ingest: Ingest,
    stall_ms: u64,
    last_pushed_chunk_id: Option<i64>,
    unix_ms: i64,
) -> String {
    let chunk = last_pushed_chunk_id.map_or_else(|| "-".to_string(), |id| id.to_string());
    format!(
        "fault_stalled alias={alias} ingest={} stall_ms={stall_ms} last_pushed_chunk_id={chunk} unix_ms={unix_ms} (#469)",
        ingest.label()
    )
}

pub(crate) fn fault_injected_row(
    alias: &str,
    ingest: Ingest,
    last_pushed_chunk_id: Option<i64>,
    unix_ms: i64,
) -> RingRowParts {
    RingRowParts {
        severity: Severity::Warn,
        source: Source::Vps,
        endpoint: Some(alias.to_string()),
        action: Action::FaultInjected,
        detail: serde_json::json!({
            "alias": alias,
            "ingest": ingest.label(),
            "last_pushed_chunk_id": last_pushed_chunk_id,
            "unix_ms": unix_ms,
        }),
    }
}

/// The VPS log line of a sever, read by the CI gate's log check
/// (`scripts/ci/ingest_fault_gate.py`).
pub(crate) fn fault_injected_line(
    alias: &str,
    ingest: Ingest,
    last_pushed_chunk_id: Option<i64>,
    unix_ms: i64,
) -> String {
    let chunk = last_pushed_chunk_id.map_or_else(|| "-".to_string(), |id| id.to_string());
    format!(
        "fault_injected alias={alias} ingest={} last_pushed_chunk_id={chunk} unix_ms={unix_ms} (#469)",
        ingest.label()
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
