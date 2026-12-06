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
//! Each sweep (on the #352 reaper timer) first finishes the teardowns of
//! dead stops (`stopping` rows with no stop in flight,
//! `delivery_stop.rs`), then:
//! - lists this install's Hetzner servers first; a list error skips the sweep
//!   (fail-closed: the host may simply be offline);
//! - picks the `failed` rows with no successful health for the grace period
//!   ([`failed_teardown_due`]);
//! - probes the VPS health once. A VPS that answers while its event still
//!   delivers is RE-ARMED (`failed -> delivering`, health monitor restarted,
//!   `failed_delivery_rearmed`): the 2.12. loss was host-side and the VPS kept
//!   running, so normal monitoring resumes. Not re-armed: a row that is not
//!   the event's newest instance (torn down), and one whose source ended on
//!   purpose longer than the auto-stop window ago (the instance row's
//!   `source_ended_at`): handed to the source-end watch, which stops it
//!   unless a publisher comes back within the grace (the 2.12. case at the
//!   next boot; never an inline stop; the sweep skips a handed-over row). An
//!   answering VPS whose event no longer delivers (or has no event row) is
//!   torn down like a silent one;
//! - claims the row atomically (`failed -> deleted`) before any teardown, so a
//!   concurrent Start stale-row cleanup, Stop or re-arm wins and the sweep
//!   skips it;
//! - tears it down through the normal cleanup path (#449 log capture, Hetzner
//!   delete, row `deleted`, `vps_deleted` row), or just closes the row when its
//!   server is already gone;
//! - clears the event's `delivering_activated` flag (no newer or live
//!   instance, flags unchanged since the sweep read them) so the dashboard
//!   goes idle, and writes `failed_delivery_torn_down` (a standalone Discord
//!   heads-up).
//!
//! A healthy VPS whose source ended (#408 `ended`) is NOT stopped here: the
//! host's source-end watch stops it after the window
//! (`source_end_auto_stop.rs`, owner decision on #446).

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use rs_core::audit::{Action, AuditRow, Severity, Source};
use rs_core::db;
use rs_core::models::{DeliveryInstance, StreamingEvent, WsEvent};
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
    pub async fn reap_failed_delivery_instances(
        self: &Arc<Self>,
        ws_tx: Option<&broadcast::Sender<WsEvent>>,
    ) {
        // A `stopping` row with no stop in flight is a teardown a dead stop
        // left behind (#446 third review): finish it first.
        self.resume_orphaned_stops(ws_tx).await;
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
            if self.source_end_handoffs().contains(inst.id) {
                info!(
                    instance_id = inst.id,
                    "failed-instance reaper: handed to the source-end watch, skipping (#446)"
                );
                continue;
            }
            self.reap_one_failed(&inst, secs, existing.contains(&inst.hetzner_id), ws_tx)
                .await;
        }
    }

    async fn reap_one_failed(
        self: &Arc<Self>,
        inst: &DeliveryInstance,
        secs_without_health: u64,
        server_exists: bool,
        ws_tx: Option<&broadcast::Sender<WsEvent>>,
    ) {
        let event_id = inst.event_id.unwrap_or_default();
        // The event as the sweep found it: the delivering flag is cleared
        // below only if nobody changed the flags meanwhile.
        let event_before = match self.event_of(inst).await {
            Ok(event) => event,
            Err(e) => {
                warn!(
                    event_id,
                    instance_id = inst.id,
                    "failed-instance reaper: event read failed, skipping this row: {e}"
                );
                return;
            }
        };

        if server_exists && self.vps_answers_health(inst).await {
            // Re-read after the probe: the operator may have stopped meanwhile.
            match self.event_of(inst).await {
                Ok(Some(event)) if event.delivering_activated => {
                    match self.answering_failed_verdict(inst).await {
                        Some(Answering::Rearm) => {
                            self.rearm_failed(inst, secs_without_health, ws_tx).await;
                            return;
                        }
                        Some(Answering::SourceEnded) => {
                            // Never inline: the source-end watch stops it
                            // unless a publisher comes back within the grace.
                            self.hand_off_source_end(
                                event.id,
                                inst.id,
                                crate::source_end_auto_stop::HandoffKind::FailedReaper,
                            );
                            return;
                        }
                        Some(Answering::NotNewest) => warn!(
                            event_id,
                            instance_id = inst.id,
                            hetzner_id = inst.hetzner_id,
                            "failed-instance reaper: the VPS of a failed instance answers, but a \
                             newer instance of its event exists: tearing it down (#446)"
                        ),
                        None => return,
                    }
                }
                Ok(_) => warn!(
                    event_id,
                    instance_id = inst.id,
                    hetzner_id = inst.hetzner_id,
                    "failed-instance reaper: the VPS of a failed instance answers, but its \
                     event no longer delivers (or is gone): tearing it down (#446)"
                ),
                Err(e) => {
                    warn!(
                        event_id,
                        instance_id = inst.id,
                        "failed-instance reaper: event read failed, skipping this row: {e}"
                    );
                    return;
                }
            }
        }

        // Claim the row before any teardown: Start's stale-row cleanup, Stop
        // or a re-arm may have taken it while the probe ran. Only the winner
        // of `failed -> deleted` deletes the VPS.
        match db::claim_delivery_instance_status(self.pool(), inst.id, "failed", "deleted").await {
            Ok(true) => {}
            Ok(false) => {
                info!(
                    event_id,
                    instance_id = inst.id,
                    "failed-instance reaper: the row is no longer failed (another path took \
                     it), skipping the teardown"
                );
                return;
            }
            Err(e) => {
                error!(
                    instance_id = inst.id,
                    "failed-instance reaper: row claim failed: {e}"
                );
                return;
            }
        }

        warn!(
            event_id,
            instance_id = inst.id,
            hetzner_id = inst.hetzner_id,
            secs_without_health,
            server_exists,
            "failed-instance reaper: tearing down a failed delivery instance (#446)"
        );
        if server_exists {
            self.cleanup_orphan_delivery_vps(inst.id, event_id, FAILED_TEARDOWN_TRIGGER)
                .await;
        }

        let delivering_cleared = match (inst.event_id, event_before.as_ref()) {
            (Some(id), Some(before)) => {
                self.clear_delivering_if_no_live_instance(id, inst.id, before, ws_tx)
                    .await
            }
            _ => false,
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

    /// What to do with a `failed` instance whose VPS answers while its event
    /// still delivers (#446 review): re-arm it only when it is the event's
    /// newest instance and its source did not end on purpose longer than the
    /// auto-stop window ago. `None`: a DB read failed, skip the row.
    async fn answering_failed_verdict(&self, inst: &DeliveryInstance) -> Option<Answering> {
        let event_id = inst.event_id?;
        match db::get_delivery_instance_by_event(self.pool(), event_id).await {
            Ok(Some(newest)) if newest.id == inst.id => {}
            Ok(_) => return Some(Answering::NotNewest),
            Err(e) => {
                warn!(
                    event_id,
                    instance_id = inst.id,
                    "failed-instance reaper: newest-instance read failed, skipping this row: {e}"
                );
                return None;
            }
        }
        Some(match self.source_end_window_over(event_id, inst.id).await {
            Some(_) => Answering::SourceEnded,
            None => Answering::Rearm,
        })
    }

    /// The instance's event row (`None` without an event id or row).
    async fn event_of(&self, inst: &DeliveryInstance) -> anyhow::Result<Option<StreamingEvent>> {
        match inst.event_id {
            Some(id) => Ok(db::get_streaming_event_by_id(self.pool(), id).await?),
            None => Ok(None),
        }
    }

    /// Put a `failed` instance whose VPS answers again, of an event that still
    /// delivers, back under normal monitoring: `failed -> delivering`
    /// (claimed, so a concurrent Start / Stop wins), health refreshed, the
    /// health monitor restarted and tracked in `poll_handles` (Stop aborts
    /// it), `vps_reachable` closes the reachability episode the loss opened,
    /// and `failed_delivery_rearmed` records it.
    pub(crate) async fn rearm_failed(
        self: &Arc<Self>,
        inst: &DeliveryInstance,
        secs_without_health: u64,
        ws_tx: Option<&broadcast::Sender<WsEvent>>,
    ) {
        let Some(event_id) = inst.event_id else {
            return;
        };
        // One lock over check, claim, spawn and insert: the task's own
        // `remove` cannot run before its handle is in the map.
        let handles = self.poll_handles();
        let mut handles = handles.lock().await;
        if handles.contains_key(&inst.id) {
            info!(
                event_id,
                instance_id = inst.id,
                "failed-instance reaper: a delivery task is already tracked for this \
                 instance, not re-arming"
            );
            return;
        }
        match db::claim_delivery_instance_status(self.pool(), inst.id, "failed", "delivering").await
        {
            Ok(true) => {}
            Ok(false) => {
                info!(
                    event_id,
                    instance_id = inst.id,
                    "failed-instance reaper: the row is no longer failed, not re-arming"
                );
                return;
            }
            Err(e) => {
                error!(
                    instance_id = inst.id,
                    "failed-instance reaper: re-arm claim failed: {e}"
                );
                return;
            }
        }
        if let Err(e) = db::update_delivery_instance_health(self.pool(), inst.id).await {
            error!(
                instance_id = inst.id,
                "failed-instance reaper: health update failed: {e}"
            );
        }
        warn!(
            event_id,
            instance_id = inst.id,
            hetzner_id = inst.hetzner_id,
            secs_without_health,
            "failed-instance reaper: the VPS of a failed instance answers and its event \
             still delivers: re-armed, health monitor restarted (#446)"
        );

        let orch = Arc::clone(self);
        let instance_id = inst.id;
        let ws = ws_tx.cloned().unwrap_or_else(|| broadcast::channel(1).0);
        let cached = Arc::new(std::sync::RwLock::new(
            crate::state::CachedDeliveryStatus::default(),
        ));
        let handle = tokio::spawn(async move {
            orch.monitor_delivery_health(event_id, instance_id, cached, ws)
                .await;
            orch.poll_handles().lock().await.remove(&instance_id);
        });
        handles.insert(instance_id, handle);
        drop(handles);

        if let Some(tx) = self.audit_tx() {
            rs_core::audit::record(
                tx,
                crate::delivery_monitor::vps_reachable_row(event_id, instance_id, 0),
            );
            rs_core::audit::record(
                tx,
                AuditRow {
                    severity: Severity::Warn,
                    source: Source::Delivery,
                    event_id: Some(event_id),
                    instance_id: Some(instance_id),
                    endpoint: None,
                    action: Action::FailedDeliveryRearmed,
                    detail: serde_json::json!({
                        "hetzner_id": inst.hetzner_id,
                        "last_health_at": inst.last_health_at,
                        "secs_without_health": secs_without_health,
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

    /// Clear the event's `delivering_activated` flag after the teardown of
    /// instance `torn_down_id`, and tell the dashboard. Left alone when a
    /// newer instance row of the event exists or another one is live or
    /// spawning (an operator restart owns the flag), or when the event's flags
    /// changed since the sweep read them (`before`). Returns whether the flag
    /// was cleared.
    pub(crate) async fn clear_delivering_if_no_live_instance(
        &self,
        event_id: i64,
        torn_down_id: i64,
        before: &StreamingEvent,
        ws_tx: Option<&broadcast::Sender<WsEvent>>,
    ) -> bool {
        match db::get_delivery_instance_by_event(self.pool(), event_id).await {
            Ok(Some(other))
                if other.id > torn_down_id || is_delivery_or_spawning(&other.status) =>
            {
                return false;
            }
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
            Ok(Some(e)) if e.delivering_activated && same_flags(&e, before) => e,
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

/// The verdict on an answering `failed` instance of a delivering event.
#[derive(Debug, PartialEq)]
enum Answering {
    /// The event's newest instance, source not ended past the window.
    Rearm,
    /// Its source ended on purpose longer than the window ago: hand it to
    /// the source-end watch (#446 rework, never an inline stop).
    SourceEnded,
    /// A newer instance of the event exists: tear this one down.
    NotNewest,
}

/// The receiving / delivering flags are unchanged between two reads.
pub(crate) fn same_flags(now: &StreamingEvent, before: &StreamingEvent) -> bool {
    now.receiving_activated == before.receiving_activated
        && now.delivering_activated == before.delivering_activated
}

#[cfg(test)]
#[path = "delivery_failed_reaper_tests.rs"]
mod tests;
