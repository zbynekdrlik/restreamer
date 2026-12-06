//! Stopping a delivery instance: POST /api/stop, #449 log capture, Hetzner
//! delete, row `deleted`, `vps_deleted` audit row.
//!
//! #446 third review: concurrent stops of one instance are deduplicated IN
//! MEMORY ([`StopTracker`], a guard that leaves the set on drop), never by a
//! persistent claim. The row is still marked `stopping` while a stop runs,
//! but that mark is only a fact for recovery: a stop that dies after it
//! (host power-off during the ~25 s capture, a DB error, a dropped future)
//! leaves a `stopping` row with no owner in this process. Boot reconcile and
//! the failed-instance sweep finish such a teardown
//! ([`DeliveryOrchestrator::resume_orphaned_stops`]), and an operator Stop on
//! it runs the teardown again. Before, every later Stop returned Ok, and
//! boot reconcile, the failed reaper and the #352 orphan reaper all skipped
//! the row, so the VPS billed on.

use std::collections::HashSet;
use std::future::Future;
use std::sync::Mutex;
use std::time::Duration;

use rs_core::audit::{Action, AuditRow, Severity, Source};
use rs_core::db;
use rs_core::models::WsEvent;
use tokio::sync::broadcast;
use tokio::task::JoinHandle;
use tracing::{error, info, warn};

use crate::delivery::DeliveryOrchestrator;
use crate::delivery_helpers::is_delivery_active;

/// The `vps_deleted` reason of a teardown finished for a dead stop.
pub const ORPHANED_STOP_REASON: &str = "orphaned_stop";

/// What a stop did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopOutcome {
    /// This call tore the instance down (log capture, VPS delete, row `deleted`).
    Stopped,
    /// Another stop of the same instance is in flight in this process (or
    /// another path deleted the row under this one): nothing was done.
    AlreadyStopping,
    /// The event has no instance left to stop.
    NoInstance,
}

/// The stops in flight in this process, and the stops boot reconcile spawned.
#[derive(Default)]
pub struct StopTracker {
    in_flight: Mutex<HashSet<i64>>,
    background: Mutex<Vec<JoinHandle<()>>>,
}

/// Holds one instance in the in-flight set; leaves it on drop (also when the
/// stop future is dropped or returns early with an error).
pub(crate) struct InFlight<'a> {
    tracker: &'a StopTracker,
    instance_id: i64,
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        lock(&self.tracker.in_flight).remove(&self.instance_id);
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl StopTracker {
    /// Enter `instance_id` into the in-flight set; `None` when a stop of it
    /// is already in flight.
    pub(crate) fn claim(&self, instance_id: i64) -> Option<InFlight<'_>> {
        // The set lock is released before a guard exists: `then_some` would
        // build (and on `false` drop) the guard while the lock is still held,
        // and its `Drop` re-locks the set (a self-deadlock).
        let entered = lock(&self.in_flight).insert(instance_id);
        if !entered {
            return None;
        }
        Some(InFlight {
            tracker: self,
            instance_id,
        })
    }

    /// Run `task` in the background, tracked (boot must not wait ~25 s of
    /// log capture plus the Hetzner delete before the #352 sweep).
    pub(crate) fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) {
        let mut background = lock(&self.background);
        background.retain(|h| !h.is_finished());
        background.push(tokio::spawn(task));
    }

    /// Wait for every tracked background stop (tests).
    #[cfg(test)]
    pub(crate) async fn join(&self) {
        loop {
            let handles: Vec<_> = lock(&self.background).drain(..).collect();
            if handles.is_empty() {
                return;
            }
            for h in handles {
                if let Err(e) = h.await {
                    error!("background stop task failed: {e}");
                }
            }
        }
    }
}

impl DeliveryOrchestrator {
    /// Stop delivery for an event: POST /api/stop, then delete Hetzner server.
    ///
    /// Race note: a concurrent `start_delivery` that sees the row `stopping`
    /// (not in `is_delivery_or_spawning`) classifies it as stale and rewrites
    /// it to `deleted`. Harmless: the stop captured `instance.hetzner_id`
    /// before either write, so the OLD VPS still gets deleted on Hetzner.
    pub async fn stop_delivery(&self, event_id: i64) -> anyhow::Result<StopOutcome> {
        self.stop_delivery_with_reason(event_id, "operator_stop")
            .await
    }

    /// [`Self::stop_delivery`] whose `vps_deleted` row carries `reason`
    /// (#446: `source_end_auto_stop`). Stops the event's newest non-deleted
    /// instance, also one left `stopping` by a stop that died.
    pub async fn stop_delivery_with_reason(
        &self,
        event_id: i64,
        reason: &str,
    ) -> anyhow::Result<StopOutcome> {
        match db::get_delivery_instance_by_event(self.pool(), event_id).await? {
            Some(instance) => self.stop_instance(event_id, instance.id, reason).await,
            None => Ok(StopOutcome::NoInstance),
        }
    }

    /// Tear down instance `instance_id` of `event_id`, unless a stop of it is
    /// already in flight in this process ([`StopOutcome::AlreadyStopping`])
    /// or it is gone ([`StopOutcome::NoInstance`]).
    pub(crate) async fn stop_instance(
        &self,
        event_id: i64,
        instance_id: i64,
        reason: &str,
    ) -> anyhow::Result<StopOutcome> {
        let Some(_in_flight) = self.stops().claim(instance_id) else {
            info!(
                event_id,
                instance_id, reason, "stop_delivery: a stop of this instance is in flight"
            );
            return Ok(StopOutcome::AlreadyStopping);
        };
        // Read the row only inside the in-flight slot: a stop that finished
        // just before this one already wrote `deleted`.
        let instance = match db::get_delivery_instance(self.pool(), instance_id).await? {
            Some(i) if i.status != "deleted" => i,
            _ => {
                info!(
                    event_id,
                    instance_id, reason, "stop_delivery: the instance is already deleted"
                );
                return Ok(StopOutcome::NoInstance);
            }
        };
        // Abort any running poll_and_init background task for this instance
        // first: it rewrites the status on its own and must not overwrite the
        // `stopping` mark below.
        if let Some(handle) = self.poll_handles().lock().await.remove(&instance.id) {
            handle.abort();
            info!(
                instance_id = instance.id,
                "Aborted poll_and_init background task"
            );
        }
        // The `stopping` mark: if this stop dies, the row says a teardown was
        // started and boot / the failed sweep finish it. Any status but
        // `deleted` is overwritten (#446 fourth review): the spawn path and
        // the health monitor write the status unconditionally, and a CAS from
        // the status read above lost to them, so an operator Stop deleted
        // nothing. A `deleted` row belongs to the failed reaper's claim or
        // Start's stale-row cleanup, which delete the VPS themselves.
        if !db::mark_delivery_instance_stopping(self.pool(), instance.id).await? {
            info!(
                event_id,
                instance_id,
                reason,
                "stop_delivery: the row was deleted under the stop, another path owns it"
            );
            return Ok(StopOutcome::AlreadyStopping);
        }
        info!(
            event_id,
            instance_id,
            reason,
            from = %instance.status,
            "stop_delivery: tearing the instance down"
        );

        // Clear cached endpoint configs for this event
        self.forget_endpoint_fast_cache(event_id).await;

        // Best-effort: tell rs-delivery to stop endpoints
        if is_delivery_active(&instance.status) {
            let client = reqwest::Client::new();
            let delivery_url = format!("http://{}:8000", instance.ipv4);
            let _ = client
                .post(format!("{delivery_url}/api/stop"))
                .json(&serde_json::json!({"alias": null}))
                .timeout(Duration::from_secs(10))
                .send()
                .await;
        }

        // Capture VPS logs before deletion for post-mortem analysis (#307).
        // Tries the live VPS HTTP endpoint first, then falls back to the S3 copy
        // the VPS uploads every 15s (which survives an unreachable/dead VPS —
        // the exact 2026-07-22 gap), and emits a loud `delivery_log_lost` audit
        // row only when BOTH sources fail. Best-effort: deletion proceeds either
        // way. Runs for EVERY status (#449): a `failed` instance is exactly the
        // one whose S3 copy is the last evidence, and the reap below needs the
        // token this returns. Cost: for an unreachable VPS the capture adds up
        // to ~10 s (HTTP timeout) + 15 s (S3 GET timeout) before the Hetzner
        // delete below. Accepted: the evidence is worth ~25 s of VPS billing.
        let captured = crate::delivery_log_capture::capture_delivery_log_before_delete(
            self.config(),
            self.audit_tx(),
            self.pool(),
            &instance,
            self.log_capture_env(),
        )
        .await;

        // Delete Hetzner server
        let mut delete_reason = reason;
        if let Err(e) = self.hetzner().delete_server(instance.hetzner_id).await {
            error!(
                hetzner_id = instance.hetzner_id,
                "Failed to delete Hetzner server: {e}"
            );
            delete_reason = "delete_error";
        }

        db::update_delivery_instance_status(self.pool(), instance.id, "deleted").await?;
        info!(
            hetzner_id = instance.hetzner_id,
            event_id, "Delivery instance stopped and deleted"
        );

        // #307: reap the per-VPS S3 log object now that the instance is gone so
        // the delivery-logs/ prefix (outside the event prefixes the chunk-wipe
        // targets) does not accumulate. Runs after capture above, so the disk
        // post-mortem copy already exists.
        crate::delivery_log_capture::cleanup_delivery_log_s3(self.config(), captured).await;

        // Audit: VPS destroyed.
        if let Some(tx) = self.audit_tx() {
            rs_core::audit::record(
                tx,
                AuditRow {
                    severity: Severity::Info,
                    source: Source::Delivery,
                    event_id: Some(event_id),
                    instance_id: Some(instance.id),
                    endpoint: None,
                    action: Action::VpsDeleted,
                    detail: serde_json::json!({
                        "hetzner_id": instance.hetzner_id,
                        "ipv4": instance.ipv4,
                        "reason": delete_reason,
                    }),
                    ts_override: None,
                },
            );
        }

        Ok(StopOutcome::Stopped)
    }

    /// Finish every teardown a dead stop left behind: a `stopping` row with
    /// no stop of it in flight in this process (a crash, a DB error, a
    /// dropped future, or older code). A row whose stop is in flight is left
    /// to it by the in-flight claim of `stop_instance`. The VPS is deleted (log capture
    /// best-effort), the row `deleted`, and the event's `delivering_activated`
    /// cleared when no newer or live instance exists. Boot reconcile and the
    /// failed-instance sweep call it.
    pub(crate) async fn resume_orphaned_stops(&self, ws_tx: Option<&broadcast::Sender<WsEvent>>) {
        let rows = match db::list_delivery_instances(self.pool()).await {
            Ok(rows) => rows,
            Err(e) => {
                warn!("orphaned stops: DB list failed, retrying on the next sweep: {e}");
                return;
            }
        };
        for inst in rows.into_iter().filter(|r| r.status == "stopping") {
            let event_id = inst.event_id.unwrap_or_default();
            let before = match inst.event_id {
                Some(id) => db::get_streaming_event_by_id(self.pool(), id)
                    .await
                    .unwrap_or_else(|e| {
                        warn!(event_id, "orphaned stops: event read failed: {e}");
                        None
                    }),
                None => None,
            };
            // A stop of it still in flight in this process owns the row:
            // `stop_instance` then returns `AlreadyStopping` and does nothing.
            info!(
                event_id,
                instance_id = inst.id,
                hetzner_id = inst.hetzner_id,
                "orphaned stops: a stopping row, finishing its teardown unless a stop of \
                 it is in flight (#446)"
            );
            match self
                .stop_instance(event_id, inst.id, ORPHANED_STOP_REASON)
                .await
            {
                Ok(StopOutcome::Stopped) => {
                    warn!(
                        event_id,
                        instance_id = inst.id,
                        hetzner_id = inst.hetzner_id,
                        "orphaned stops: a stop had died after marking the row stopping, its \
                         teardown is finished (#446)"
                    );
                    if let Some(before) = before.as_ref() {
                        let cleared = self
                            .clear_delivering_if_no_live_instance(event_id, inst.id, before, ws_tx)
                            .await;
                        info!(
                            event_id,
                            instance_id = inst.id,
                            delivering_cleared = cleared,
                            "orphaned stops: teardown finished"
                        );
                    }
                }
                Ok(outcome) => info!(
                    event_id,
                    instance_id = inst.id,
                    ?outcome,
                    "orphaned stops: nothing to finish (a live stop owns it, or it is gone)"
                ),
                Err(e) => error!(
                    event_id,
                    instance_id = inst.id,
                    "orphaned stops: teardown failed, retrying on the next sweep: {e}"
                ),
            }
        }
    }

    /// Wait for the background stops boot reconcile spawned (tests).
    #[cfg(test)]
    pub(crate) async fn join_background_stops(&self) {
        self.stops().join().await;
    }
}

#[cfg(test)]
#[path = "delivery_stop_tests.rs"]
mod tests;
