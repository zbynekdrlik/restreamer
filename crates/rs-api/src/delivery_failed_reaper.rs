//! #446: tear down a delivery VPS whose instance is `failed` and has had no
//! successful health for [`FAILED_TEARDOWN_GRACE_SECS`].
//!
//! A `poll_and_init` error writes `failed` (event Start in `stream_handlers.rs`,
//! boot reconcile in `delivery_recovery.rs`) and returns without deleting the
//! server. Nothing polls a `failed` row again (the health monitor exits on a
//! non-active status) and the #352 orphan reaper counts every non-deleted row
//! as tracked, so the VPS billed until someone stopped it by hand: event 9396
//! ran ~3 days (2.12. -> 5.12.2026) while the dashboard still showed it
//! delivering.
//!
//! Each sweep (on the #352 reaper timer):
//! - lists this install's Hetzner servers first; a list error skips the sweep
//!   (fail-closed: the host may simply be offline);
//! - picks the `failed` rows with no successful health for the grace period
//!   ([`failed_teardown_due`]);
//! - probes the VPS health once: a VPS that answers is kept (it may still push
//!   the rescue clip), only its health time is refreshed;
//! - tears the rest down through the normal cleanup path (#449 log capture,
//!   Hetzner delete, row `deleted`, `vps_deleted` row), or just closes the row
//!   when its server is already gone;
//! - clears the event's `delivering_activated` flag (no other live instance)
//!   so the dashboard goes idle, and writes `failed_delivery_torn_down` (a
//!   standalone Discord heads-up).

use std::collections::HashSet;
use std::time::Duration;

use chrono::{DateTime, Utc};
use rs_core::audit::{Action, AuditRow, Severity, Source};
use rs_core::db;
use rs_core::models::{DeliveryInstance, WsEvent};
use tokio::sync::broadcast;
use tracing::{error, info, warn};

use crate::delivery::DeliveryOrchestrator;
use crate::delivery_helpers::is_delivery_or_spawning;

/// How long a `failed` instance may go without a successful health before it
/// is torn down. Far above the monitor's 90 s unreachable threshold and any
/// rescue window: a VPS silent this long while the host reaches the Hetzner
/// API is dead, not blipping.
pub(crate) const FAILED_TEARDOWN_GRACE_SECS: u64 = 30 * 60;

/// The `vps_deleted` reason of a reaper teardown.
pub(crate) const FAILED_TEARDOWN_TRIGGER: &str = "failed_no_health";

/// Seconds the `failed` instance has gone without a successful health (since
/// `last_health_at`, else since `created_at`), when that is at least
/// `grace_secs`; `None` when it must be left alone. Only `failed` rows
/// qualify, and an unparseable time is never torn down (fail-safe).
pub(crate) fn failed_teardown_due(
    status: &str,
    last_health_at: Option<&str>,
    created_at: &str,
    now: DateTime<Utc>,
    grace_secs: u64,
) -> Option<u64> {
    if status != "failed" {
        return None;
    }
    let since = last_health_at.unwrap_or(created_at);
    let secs = rs_core::long_stream::elapsed_secs(since, now)?;
    (secs >= grace_secs).then_some(secs)
}

impl DeliveryOrchestrator {
    /// One sweep over the `failed` delivery instances (see the module doc).
    pub async fn reap_failed_delivery_instances(&self, ws_tx: Option<&broadcast::Sender<WsEvent>>) {
        let rows = match db::list_delivery_instances(self.pool()).await {
            Ok(rows) => rows,
            Err(e) => {
                warn!("failed-instance reaper: DB list failed, skipping this sweep: {e}");
                return;
            }
        };
        let now = Utc::now();
        let due: Vec<(DeliveryInstance, u64)> = rows
            .into_iter()
            .filter_map(|r| {
                let secs = failed_teardown_due(
                    &r.status,
                    r.last_health_at.as_deref(),
                    &r.created_at,
                    now,
                    FAILED_TEARDOWN_GRACE_SECS,
                )?;
                Some((r, secs))
            })
            .collect();
        if due.is_empty() {
            return;
        }

        let uuid = self.config().client_uuid.clone();
        if uuid.is_empty() {
            warn!("failed-instance reaper: client_uuid is empty, refusing to sweep (#137)");
            return;
        }
        let selector = format!("app=restreamer,client_uuid={uuid}");
        let existing: HashSet<i64> = match self.hetzner().list_servers(Some(&selector)).await {
            Ok(servers) => servers.into_iter().map(|s| s.id).collect(),
            Err(e) => {
                warn!(
                    "failed-instance reaper: Hetzner list_servers failed, touching nothing \
                     this sweep (host may be offline): {e}"
                );
                return;
            }
        };

        for (inst, secs) in due {
            self.reap_one_failed(&inst, secs, existing.contains(&inst.hetzner_id), ws_tx)
                .await;
        }
    }

    async fn reap_one_failed(
        &self,
        inst: &DeliveryInstance,
        secs_without_health: u64,
        server_exists: bool,
        ws_tx: Option<&broadcast::Sender<WsEvent>>,
    ) {
        let event_id = inst.event_id.unwrap_or_default();
        if server_exists && self.vps_answers_health(inst).await {
            warn!(
                event_id,
                instance_id = inst.id,
                hetzner_id = inst.hetzner_id,
                "failed-instance reaper: the VPS of a failed instance still answers its \
                 health; NOT tearing it down (it may be pushing the rescue clip), \
                 health time refreshed (#446)"
            );
            if let Err(e) = db::update_delivery_instance_health(self.pool(), inst.id).await {
                error!(
                    instance_id = inst.id,
                    "failed-instance reaper: health update failed: {e}"
                );
            }
            return;
        }

        warn!(
            event_id,
            instance_id = inst.id,
            hetzner_id = inst.hetzner_id,
            secs_without_health,
            server_exists,
            "failed-instance reaper: tearing down a failed delivery instance with no \
             health past the grace (#446)"
        );
        if server_exists {
            self.cleanup_orphan_delivery_vps(inst.id, event_id, FAILED_TEARDOWN_TRIGGER)
                .await;
        } else if let Err(e) =
            db::update_delivery_instance_status(self.pool(), inst.id, "deleted").await
        {
            error!(
                instance_id = inst.id,
                "failed-instance reaper: row close failed: {e}"
            );
            return;
        }

        let delivering_cleared = match inst.event_id {
            Some(id) => self.clear_delivering_if_no_live_instance(id, ws_tx).await,
            None => false,
        };

        if let Some(tx) = self.audit_tx() {
            rs_core::audit::record(
                tx,
                AuditRow {
                    severity: Severity::Warn,
                    source: Source::Delivery,
                    event_id: inst.event_id,
                    instance_id: Some(inst.id),
                    endpoint: None,
                    action: Action::FailedDeliveryTornDown,
                    detail: serde_json::json!({
                        "hetzner_id": inst.hetzner_id,
                        "last_health_at": inst.last_health_at,
                        "secs_without_health": secs_without_health,
                        "server_existed": server_exists,
                        "delivering_cleared": delivering_cleared,
                    }),
                    ts_override: None,
                },
            );
        }
    }

    /// One health GET against the VPS (the monitor's request, 10 s timeout).
    async fn vps_answers_health(&self, inst: &DeliveryInstance) -> bool {
        let url = format!(
            "http://{}:{}/api/health",
            inst.ipv4,
            self.log_capture_env().vps_http_port
        );
        match reqwest::Client::new()
            .get(url)
            .bearer_auth(&inst.auth_token)
            .timeout(Duration::from_secs(10))
            .send()
            .await
        {
            Ok(resp) => resp.status().is_success(),
            Err(e) => {
                info!(
                    instance_id = inst.id,
                    "failed-instance reaper: health probe failed: {e}"
                );
                false
            }
        }
    }

    /// Clear the event's `delivering_activated` flag unless another instance
    /// of it is live or spawning, and tell the dashboard. Returns whether the
    /// flag was cleared.
    async fn clear_delivering_if_no_live_instance(
        &self,
        event_id: i64,
        ws_tx: Option<&broadcast::Sender<WsEvent>>,
    ) -> bool {
        match db::get_delivery_instance_by_event(self.pool(), event_id).await {
            Ok(Some(other)) if is_delivery_or_spawning(&other.status) => return false,
            Ok(_) => {}
            Err(e) => {
                error!(
                    event_id,
                    "failed-instance reaper: instance read failed: {e}"
                );
                return false;
            }
        }
        let event = match db::get_streaming_event_by_id(self.pool(), event_id).await {
            Ok(Some(e)) if e.delivering_activated => e,
            Ok(_) => return false,
            Err(e) => {
                error!(event_id, "failed-instance reaper: event read failed: {e}");
                return false;
            }
        };
        if let Err(e) = db::set_delivering_activated(self.pool(), event_id, false).await {
            error!(
                event_id,
                "failed-instance reaper: delivering flag clear failed: {e}"
            );
            return false;
        }
        if let Some(tx) = ws_tx {
            let _ = tx.send(WsEvent::StreamingEvent {
                action: "delivering_deactivated".to_string(),
                name: None,
                receiving: event.receiving_activated,
                delivering: false,
            });
        }
        true
    }
}

#[cfg(test)]
#[path = "delivery_failed_reaper_tests.rs"]
mod tests;
