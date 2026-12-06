//! #446 (owner decision 6.12.2026): a deliberate OBS stop (#408) that lasts
//! `delivery.source_end_auto_stop_secs` (default 30 min) stops the delivery.
//!
//! On 2.12.2026 the operator ended the program in OBS but never stopped the
//! event in restreamer; the delivery VPS then billed ~3 days. The #408 watch
//! already knows the program ended on purpose. When no publisher comes back
//! within the window, it stops the delivery through the normal stop path.

use std::sync::Arc;
use std::time::{Duration, Instant};

use rs_core::audit::{Action, AuditRow, Severity, Source};
use rs_core::db;
use rs_core::models::{StreamingEvent, WsEvent};
use sqlx::SqlitePool;
use tokio::sync::{broadcast, mpsc};
use tracing::{error, warn};

use crate::delivery::DeliveryOrchestrator;

/// What the watch needs to stop a delivery itself.
pub struct AutoStop {
    /// How long a deliberate stop must last; zero disables the auto-stop.
    pub after: Duration,
    pub orch: Arc<DeliveryOrchestrator>,
    pub ws_tx: broadcast::Sender<WsEvent>,
}

/// Whether the deliberate stop announced at `ended_at` has lasted `after`.
/// Never without an announced stop (an outage keeps the rescue path), never
/// with `after` zero (disabled).
pub fn auto_stop_due(ended_at: Option<Instant>, now: Instant, after: Duration) -> bool {
    !after.is_zero() && ended_at.is_some_and(|at| now.saturating_duration_since(at) >= after)
}

impl AutoStop {
    /// Stops the delivery of `event` like the operator's Stop does
    /// (`stop_delivery`: #449 log capture, VPS delete, row `deleted`, then
    /// `delivering_activated` cleared and the dashboard told), and writes
    /// `delivery_auto_stopped_after_source_end`. Returns whether it stopped;
    /// a failed stop is retried on the next tick.
    pub async fn stop(
        &self,
        pool: &SqlitePool,
        audit_tx: &mpsc::Sender<AuditRow>,
        event: &StreamingEvent,
        ended_for: Duration,
    ) -> bool {
        warn!(
            event = event.id,
            ended_for_secs = ended_for.as_secs(),
            after_secs = self.after.as_secs(),
            "source end: OBS stopped on purpose and nothing came back, stopping the \
             delivery (#446)"
        );
        if let Err(e) = self.orch.stop_delivery(event.id).await {
            error!(
                event = event.id,
                "source end: auto-stop of the delivery failed: {e}"
            );
            return false;
        }
        if let Err(e) = db::set_delivering_activated(pool, event.id, false).await {
            error!(
                event = event.id,
                "source end: clearing delivering_activated failed: {e}"
            );
            return false;
        }
        let _ = self.ws_tx.send(WsEvent::StreamingEvent {
            action: "delivering_deactivated".to_string(),
            name: None,
            receiving: event.receiving_activated,
            delivering: false,
        });
        rs_core::audit::record(
            audit_tx,
            AuditRow {
                severity: Severity::Warn,
                source: Source::Delivery,
                event_id: Some(event.id),
                instance_id: None,
                endpoint: None,
                action: Action::DeliveryAutoStoppedAfterSourceEnd,
                detail: serde_json::json!({
                    "after_secs": self.after.as_secs(),
                    "ended_for_secs": ended_for.as_secs(),
                }),
                ts_override: None,
            },
        );
        true
    }
}

#[cfg(test)]
#[path = "source_end_auto_stop_tests.rs"]
mod tests;
