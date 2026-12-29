//! #446 (owner decision 6.12.2026): a deliberate OBS stop (#408) that lasts
//! `delivery.source_end_auto_stop_secs` (default 30 min) stops the delivery.
//!
//! On 2.12.2026 the operator ended the program in OBS but never stopped the
//! event in restreamer; the delivery VPS then billed ~3 days. The #408 watch
//! already knows the program ended on purpose. When no publisher comes back
//! within the window, it stops the delivery through the normal stop path.
//!
//! The window belongs to ONE delivery instance (a re-Start is a new one) and
//! survives a host restart: it is computed from the instance's row
//! (`delivery_instances.source_ended_at`, `source_end_mark.rs`), which the
//! watch alone writes and clears.
//!
//! On 2.12. the rig was switched off 14 min after the stop. At the next boot,
//! boot reconcile and the failed-instance reaper find the row's end over the
//! window. They never stop inline (a publisher may be reconnecting after a
//! deploy restart) and do not re-arm (boot's re-init would push rescue):
//! they HAND the instance to the watch ([`Handoffs`]), which stops it only
//! when no publisher came back within [`HANDOFF_GRACE`], and re-arms it when
//! one did.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use rs_core::audit::{Action, AuditRow, Severity, Source};
use rs_core::db::{self, SourceEndMark};
use rs_core::models::{StreamingEvent, WsEvent};
use tokio::sync::{broadcast, mpsc};
use tracing::{error, info, warn};

use crate::delivery::DeliveryOrchestrator;
use crate::delivery_stop::StopOutcome;

/// The `vps_deleted` reason of an auto-stop.
pub const AUTO_STOP_REASON: &str = "source_end_auto_stop";

/// How long a publisher has to come back before a persisted end that is
/// already over the window stops the delivery (a deploy restart drops it
/// for seconds).
pub const HANDOFF_GRACE: Duration = Duration::from_secs(60);

/// What the watch needs to stop a delivery itself.
pub struct AutoStop {
    /// How long a deliberate stop must last; zero disables the auto-stop.
    pub after: Duration,
    pub orch: Arc<DeliveryOrchestrator>,
    pub ws_tx: broadcast::Sender<WsEvent>,
}

/// Whether a deliberate stop that has lasted `ended_for` has lasted `after`
/// (`after` zero: never).
pub fn ended_for_due(ended_for: Duration, after: Duration) -> bool {
    !after.is_zero() && ended_for >= after
}

/// How long the end `mark` has lasted at `wall` (zero for an end in the
/// future, a clock step back).
pub fn ended_for(mark: &SourceEndMark, wall: DateTime<Utc>) -> Duration {
    (wall - mark.at).to_std().unwrap_or(Duration::ZERO)
}

/// Who handed an instance to the watch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandoffKind {
    /// Boot reconcile (the instance was not re-armed).
    Boot,
    /// The failed-instance reaper (the row stays `failed`).
    FailedReaper,
}

impl HandoffKind {
    /// The `trigger` of the auto-stop row.
    pub fn trigger(self) -> &'static str {
        match self {
            HandoffKind::Boot => "boot",
            HandoffKind::FailedReaper => "failed_reaper",
        }
    }
}

/// One instance handed to the watch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Handoff {
    pub event_id: i64,
    pub at: Instant,
    pub kind: HandoffKind,
}

/// The instances boot reconcile and the failed reaper handed to the watch.
#[derive(Debug, Default)]
pub struct Handoffs {
    map: Mutex<HashMap<i64, Handoff>>,
}

impl Handoffs {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<i64, Handoff>> {
        self.map.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Hand `instance_id` over; an earlier hand-off of it keeps its time.
    pub fn insert(&self, instance_id: i64, handoff: Handoff) {
        self.lock().entry(instance_id).or_insert(handoff);
    }

    pub fn contains(&self, instance_id: i64) -> bool {
        self.lock().contains_key(&instance_id)
    }

    pub fn remove(&self, instance_id: i64) -> Option<Handoff> {
        self.lock().remove(&instance_id)
    }

    pub(crate) fn snapshot(&self) -> Vec<(i64, Handoff)> {
        self.lock().iter().map(|(id, h)| (*id, *h)).collect()
    }
}

impl DeliveryOrchestrator {
    /// The configured auto-stop window (`0` disables it).
    pub fn source_end_window(&self) -> Duration {
        Duration::from_secs(self.config().delivery.source_end_auto_stop_secs)
    }

    /// How long the row's source end of `instance_id` has lasted, when it has
    /// lasted the configured window and no publisher is connected (`None`
    /// otherwise, when the auto-stop is disabled, or on a DB error: never
    /// act on a guess). Boot reconcile and the failed reaper then hand the
    /// instance to the watch instead of re-arming it.
    pub async fn source_end_window_over(
        &self,
        event_id: i64,
        instance_id: i64,
    ) -> Option<Duration> {
        if self.publisher_connected() {
            info!(
                event_id,
                instance_id, "source end: a publisher is connected, the source end does not count"
            );
            return None;
        }
        let mark = match db::get_delivery_instance_source_end(self.pool(), instance_id).await {
            Ok(mark) => mark?,
            Err(e) => {
                warn!(
                    event_id,
                    instance_id, "source end: reading the instance's source end failed: {e}"
                );
                return None;
            }
        };
        let ended_for = ended_for(&mark, Utc::now());
        ended_for_due(ended_for, self.source_end_window()).then_some(ended_for)
    }

    /// Hand `instance_id` of `event_id` to the source-end watch.
    pub(crate) fn hand_off_source_end(&self, event_id: i64, instance_id: i64, kind: HandoffKind) {
        warn!(
            event_id,
            instance_id,
            ?kind,
            grace_secs = HANDOFF_GRACE.as_secs(),
            "source end: the source ended on purpose longer than the auto-stop window ago, \
             handing the delivery to the source-end watch (stopped unless a publisher \
             comes back within the grace)"
        );
        self.source_end_handoffs().insert(
            instance_id,
            Handoff {
                event_id,
                at: Instant::now(),
                kind,
            },
        );
    }

    /// Stops delivery instance `instance_id` of `event` like the operator's
    /// Stop does (`stop_instance`: #449 log capture, VPS delete with reason
    /// [`AUTO_STOP_REASON`], row `deleted`), clears `delivering_activated`
    /// and tells the dashboard (not when a newer or live instance of the
    /// event exists: an operator who started again meanwhile owns the flag),
    /// and writes `delivery_auto_stopped_after_source_end` (with the
    /// configured window). `trigger` names the caller (`watch`, `boot`,
    /// `failed_reaper`). Only the instance whose window ran out is stopped,
    /// never a newer one the operator started after the verdict (#446 fourth
    /// review). Returns whether it stopped: only a [`StopOutcome::Stopped`]
    /// clears the flag, tells the dashboard and writes the row. A stop
    /// already in flight, or no instance, claims nothing.
    #[allow(clippy::too_many_arguments)]
    pub async fn stop_after_source_end(
        &self,
        audit_tx: Option<&mpsc::Sender<AuditRow>>,
        ws_tx: Option<&broadcast::Sender<WsEvent>>,
        event: &StreamingEvent,
        instance_id: i64,
        ended_for: Duration,
        trigger: &str,
    ) -> bool {
        self.stop_after_source_end_outcome(audit_tx, ws_tx, event, instance_id, ended_for, trigger)
            .await
            == Some(StopOutcome::Stopped)
    }

    /// [`DeliveryOrchestrator::stop_after_source_end`] with the stop's
    /// outcome: `None` when the stop failed (retry), otherwise whether it
    /// stopped, met a stop in flight, or found no instance (#446 fifth
    /// review: the watch's window is over in all three).
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn stop_after_source_end_outcome(
        &self,
        audit_tx: Option<&mpsc::Sender<AuditRow>>,
        ws_tx: Option<&broadcast::Sender<WsEvent>>,
        event: &StreamingEvent,
        instance_id: i64,
        ended_for: Duration,
        trigger: &str,
    ) -> Option<StopOutcome> {
        let after = self.source_end_window();
        warn!(
            event = event.id,
            instance_id,
            ended_for_secs = ended_for.as_secs(),
            trigger,
            "source end: the broadcast was ended on purpose and nothing came back, stopping the \
             delivery (#446)"
        );
        match self
            .stop_instance(event.id, instance_id, AUTO_STOP_REASON)
            .await
        {
            Ok(StopOutcome::Stopped) => {}
            Ok(outcome) => {
                info!(
                    event = event.id,
                    instance_id,
                    trigger,
                    ?outcome,
                    "source end: the auto-stop stopped nothing, claiming nothing"
                );
                return Some(outcome);
            }
            Err(e) => {
                error!(
                    event = event.id,
                    instance_id, trigger, "source end: auto-stop of the delivery failed: {e}"
                );
                return None;
            }
        }
        // The VPS is gone: from here on the stop is claimed whatever the flag
        // does. The flag is read again AFTER the teardown (~25 s): an operator
        // Start meanwhile created a newer instance and keeps it.
        let delivering_cleared = match db::get_streaming_event_by_id(self.pool(), event.id).await {
            Ok(Some(now)) => {
                self.clear_delivering_if_no_live_instance(event.id, instance_id, &now, ws_tx)
                    .await
            }
            Ok(None) => false,
            Err(e) => {
                error!(
                    event = event.id,
                    "source end: reading the event after the auto-stop failed: {e}"
                );
                false
            }
        };
        if let Some(tx) = audit_tx {
            rs_core::audit::record(
                tx,
                AuditRow {
                    severity: Severity::Warn,
                    source: Source::Delivery,
                    event_id: Some(event.id),
                    instance_id: Some(instance_id),
                    endpoint: None,
                    action: Action::DeliveryAutoStoppedAfterSourceEnd,
                    detail: serde_json::json!({
                        "after_secs": after.as_secs(),
                        "ended_for_secs": ended_for.as_secs(),
                        "trigger": trigger,
                        "delivering_cleared": delivering_cleared,
                    }),
                    ts_override: None,
                },
            );
        }
        Some(StopOutcome::Stopped)
    }
}

impl AutoStop {
    /// The watch's auto-stop: [`DeliveryOrchestrator::stop_after_source_end`]
    /// with the watch's audit channel and window. `None`: the stop failed
    /// and is retried on the next tick; any outcome ends the window.
    pub async fn stop(
        &self,
        audit_tx: &mpsc::Sender<AuditRow>,
        event: &StreamingEvent,
        instance_id: i64,
        ended_for: Duration,
    ) -> Option<StopOutcome> {
        info!(
            event = event.id,
            after_secs = self.after.as_secs(),
            "source end: the auto-stop window ran out"
        );
        self.orch
            .stop_after_source_end_outcome(
                Some(audit_tx),
                Some(&self.ws_tx),
                event,
                instance_id,
                ended_for,
                "watch",
            )
            .await
    }
}

#[cfg(test)]
#[path = "source_end_auto_stop_tests.rs"]
mod tests;
