//! Delivery VPS create with a Hetzner location fallback (#441).
//!
//! Hetzner answers `412 - error during placement` when a location has no
//! capacity for the server type (29.11.2026: cpx22/32/42 unavailable in
//! fsn1, available in nbg1 and hel1). The create tries `hetzner.location`
//! first, then `hetzner.fallback_locations`, and writes the outcome to the
//! audit table.

use std::collections::HashMap;

use rs_cloud::hetzner::{HetznerClient, Server};
use rs_core::audit::{Action, AuditRow, Severity, Source};
use tokio::sync::mpsc;

/// One delivery VPS create request (everything but the location).
pub(crate) struct VpsCreateRequest<'a> {
    pub name: &'a str,
    pub server_type: &'a str,
    pub server_type_source: &'a str,
    pub image: &'a str,
    pub ssh_keys: &'a [String],
    pub user_data: &'a str,
    pub labels: HashMap<String, String>,
}

fn audit(
    tx: Option<&mpsc::Sender<AuditRow>>,
    event_id: i64,
    sev: Severity,
    action: Action,
    detail: serde_json::Value,
) {
    if let Some(tx) = tx {
        rs_core::audit::record(
            tx,
            AuditRow {
                severity: sev,
                source: Source::Delivery,
                event_id: Some(event_id),
                instance_id: None,
                endpoint: None,
                action,
                detail,
                ts_override: None,
            },
        );
    }
}

/// Create the delivery VPS. Returns the server and the location it was
/// created in.
pub(crate) async fn create_delivery_server(
    hetzner: &HetznerClient,
    hz: &rs_core::config::HetznerConfig,
    audit_tx: Option<&mpsc::Sender<AuditRow>>,
    event_id: i64,
    req: VpsCreateRequest<'_>,
) -> anyhow::Result<(Server, String)> {
    audit(
        audit_tx,
        event_id,
        Severity::Info,
        Action::VpsCreating,
        serde_json::json!({
            "server_type": req.server_type,
            "server_type_source": req.server_type_source,
            "datacenter": hz.location,
        }),
    );
    let server = hetzner
        .create_server(
            req.name,
            req.server_type,
            &hz.location,
            req.image,
            req.ssh_keys,
            req.user_data,
            req.labels,
        )
        .await
        .map_err(|e| anyhow::anyhow!("Hetzner create_server failed: {e}"))?;
    Ok((server, hz.location.clone()))
}

#[cfg(test)]
#[path = "delivery_vps_create_tests.rs"]
mod tests;
