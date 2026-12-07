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

/// Create the delivery VPS in the first location with capacity
/// (`rs_cloud::location_order`). Returns the server and the location it was
/// created in.
///
/// Audit rows: `VpsLocationUnavailable` (warn) per location without capacity,
/// with Hetzner's error text; `VpsCreating` once the server exists, its
/// `datacenter` being the location actually used; `VpsCreateFailed` (error)
/// when no VPS was created. Only a capacity error moves on
/// (`rs_cloud::is_location_unavailable`); any other error stops at once.
/// Each location keeps `create_server`'s own transient retry and its
/// adopt-on-409 (one deterministic name, so never two servers).
pub(crate) async fn create_delivery_server(
    hetzner: &HetznerClient,
    hz: &rs_core::config::HetznerConfig,
    audit_tx: Option<&mpsc::Sender<AuditRow>>,
    event_id: i64,
    req: VpsCreateRequest<'_>,
) -> anyhow::Result<(Server, String)> {
    let order = rs_cloud::location_order(&hz.location, &hz.fallback_locations);
    let mut tried: Vec<String> = Vec::new();
    let mut last_err: Option<rs_cloud::CloudError> = None;
    for location in &order {
        tried.push(location.clone());
        match hetzner
            .create_server(
                req.name,
                req.server_type,
                location,
                req.image,
                req.ssh_keys,
                req.user_data,
                req.labels.clone(),
            )
            .await
        {
            Ok(server) => {
                tracing::info!(
                    event_id,
                    hetzner_id = server.id,
                    location = %location,
                    ?tried,
                    "delivery VPS created"
                );
                audit(
                    audit_tx,
                    event_id,
                    Severity::Info,
                    Action::VpsCreating,
                    serde_json::json!({
                        "server_type": req.server_type,
                        "server_type_source": req.server_type_source,
                        "datacenter": location,
                        "configured_datacenter": hz.location,
                        "tried": tried,
                    }),
                );
                return Ok((server, location.clone()));
            }
            Err(e) if rs_cloud::is_location_unavailable(&e) => {
                tracing::warn!(
                    event_id,
                    location = %location,
                    server_type = req.server_type,
                    error = %e,
                    "Hetzner location has no capacity for the delivery VPS, trying the next (#441)"
                );
                audit(
                    audit_tx,
                    event_id,
                    Severity::Warn,
                    Action::VpsLocationUnavailable,
                    serde_json::json!({
                        "location": location,
                        "error": e.to_string(),
                        "server_type": req.server_type,
                    }),
                );
                last_err = Some(e);
            }
            Err(e) => {
                last_err = Some(e);
                break;
            }
        }
    }
    let error = match last_err {
        Some(e) => format!("Hetzner create_server failed: {e}"),
        None => "Hetzner create_server failed: no location configured".to_string(),
    };
    tracing::error!(event_id, ?tried, "{error}");
    audit(
        audit_tx,
        event_id,
        Severity::Error,
        Action::VpsCreateFailed,
        serde_json::json!({
            "error": error,
            "tried": tried,
            "server_type": req.server_type,
        }),
    );
    Err(anyhow::anyhow!(error))
}

#[cfg(test)]
#[path = "delivery_vps_create_tests.rs"]
mod tests;
