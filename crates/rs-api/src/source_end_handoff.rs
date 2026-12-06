//! #446: the source-end watch settles the instances boot reconcile and the
//! failed-instance reaper handed to it ([`crate::source_end_auto_stop::Handoffs`]).
//!
//! Per hand-off, every tick:
//! - a publisher is connected: the source is back. The instance is re-armed
//!   the way its hand-off skipped (boot: the normal boot re-arm; failed
//!   reaper: `rearm_failed`), and the watch clears the row's end;
//! - inside [`HANDOFF_GRACE`]: nothing yet;
//! - the instance is gone, `stopping` (a stop owns it, or the orphaned-stop
//!   sweep finishes it) or its event no longer delivers: dropped;
//! - the row's end no longer lasts the window: re-armed, dropped;
//! - otherwise: stopped (`stop_after_source_end`, trigger `boot` /
//!   `failed_reaper`). A stop in flight elsewhere (`AlreadyStopping`) or a
//!   failed stop keeps the hand-off: the next tick checks again.

use std::time::Instant;

use chrono::{DateTime, Utc};
use rs_core::audit::AuditRow;
use rs_core::db;
use tokio::sync::mpsc;
use tracing::{error, info, warn};

use crate::delivery_stop::StopOutcome;
use crate::source_end_auto_stop::{
    AutoStop, HANDOFF_GRACE, Handoff, HandoffKind, ended_for, ended_for_due,
};

impl AutoStop {
    /// Settle every hand-off once (see the module doc). `publisher`: a
    /// publisher is connected to the ingest now.
    pub async fn settle_handoffs(
        &self,
        audit_tx: &mpsc::Sender<AuditRow>,
        now: Instant,
        wall: DateTime<Utc>,
        publisher: bool,
    ) {
        for entry in self.orch.source_end_handoffs().snapshot() {
            self.settle_one(audit_tx, entry, now, wall, publisher).await;
        }
    }

    async fn settle_one(
        &self,
        audit_tx: &mpsc::Sender<AuditRow>,
        (instance_id, h): (i64, Handoff),
        now: Instant,
        wall: DateTime<Utc>,
        publisher: bool,
    ) {
        let handoffs = self.orch.source_end_handoffs();
        if !publisher && now.saturating_duration_since(h.at) < HANDOFF_GRACE {
            return;
        }
        let pool = self.orch.pool();
        let instance = match db::get_delivery_instance(pool, instance_id).await {
            Ok(Some(i)) if i.status != "deleted" && i.status != "stopping" => i,
            Ok(other) => {
                info!(
                    event_id = h.event_id,
                    instance_id,
                    status = other.map(|i| i.status),
                    "source end: a handed-off instance is gone or a stop owns it, dropping it"
                );
                handoffs.remove(instance_id);
                return;
            }
            Err(e) => {
                warn!(
                    instance_id,
                    "source end: hand-off instance read failed: {e}"
                );
                return;
            }
        };
        let event = match db::get_streaming_event_by_id(pool, h.event_id).await {
            Ok(Some(e)) if e.delivering_activated => e,
            Ok(_) => {
                info!(
                    event_id = h.event_id,
                    instance_id, "source end: the handed-off event no longer delivers, dropping it"
                );
                handoffs.remove(instance_id);
                return;
            }
            Err(e) => {
                warn!(instance_id, "source end: hand-off event read failed: {e}");
                return;
            }
        };
        let over = if publisher {
            None
        } else {
            match db::get_delivery_instance_source_end(pool, instance_id).await {
                Ok(mark) => mark
                    .map(|m| ended_for(&m, wall))
                    .filter(|d| ended_for_due(*d, self.after)),
                Err(e) => {
                    warn!(instance_id, "source end: hand-off end read failed: {e}");
                    return;
                }
            }
        };
        let Some(ended_for) = over else {
            // The source is back (or the end no longer counts): the
            // delivery is wanted, re-arm what the hand-off skipped.
            handoffs.remove(instance_id);
            info!(
                event_id = h.event_id,
                instance_id,
                publisher,
                kind = ?h.kind,
                "source end: the handed-off delivery is wanted again, re-arming it"
            );
            match h.kind {
                HandoffKind::Boot => {
                    if let Err(e) = self
                        .orch
                        .rearm_on_boot(&event, &instance, self.ws_tx.clone())
                        .await
                    {
                        error!(
                            instance_id,
                            "source end: re-arming the handed-off boot delivery failed: {e}"
                        );
                    }
                }
                HandoffKind::FailedReaper => {
                    if instance.status == "failed" {
                        self.orch
                            .rearm_failed(&instance, 0, Some(&self.ws_tx))
                            .await;
                    }
                }
            }
            return;
        };
        match self
            .orch
            .stop_after_source_end_outcome(
                Some(audit_tx),
                Some(&self.ws_tx),
                &event,
                instance_id,
                ended_for,
                h.kind.trigger(),
            )
            .await
        {
            Some(StopOutcome::Stopped) | Some(StopOutcome::NoInstance) => {
                handoffs.remove(instance_id);
            }
            Some(StopOutcome::AlreadyStopping) | None => {}
        }
    }
}
