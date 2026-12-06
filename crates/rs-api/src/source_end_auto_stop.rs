//! #446 (owner decision 6.12.2026): a deliberate OBS stop (#408) that lasts
//! `delivery.source_end_auto_stop_secs` (default 30 min) stops the delivery.
//!
//! On 2.12.2026 the operator ended the program in OBS but never stopped the
//! event in restreamer; the delivery VPS then billed ~3 days. The #408 watch
//! already knows the program ended on purpose. When no publisher comes back
//! within the window, it stops the delivery through the normal stop path.
//!
//! The window belongs to ONE delivery instance (a re-Start is a new one) and
//! survives a host restart: the `source_stopped_deliberately` audit row of
//! the instance carries its start. A publisher that connects again writes a
//! `source_resumed` row for the instance; the stop counts only while it is
//! the newer of the two.
//! On 2.12. the rig was switched off 14 min after the stop, so the boot
//! reconcile and the failed-instance reaper read it back
//! ([`DeliveryOrchestrator::source_end_window_over`]) and stop the delivery
//! instead of re-arming it.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use rs_core::audit::{Action, AuditRow, Severity, Source};
use rs_core::db;
use rs_core::models::{StreamingEvent, WsEvent};
use sqlx::SqlitePool;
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

/// How long ago the persisted deliberate end of `instance_id` was, when it
/// is the newest of the instance's `source_stopped_deliberately` /
/// `source_resumed` rows; `None` without one, after a resume, with an
/// unreadable time, or on a DB error (never stop on a guess). The chunk
/// records are no proof either way: the boot prunes sent chunks older than
/// an hour and a wipe restarts the sequence at 1.
pub async fn persisted_source_end(
    pool: &SqlitePool,
    event_id: i64,
    instance_id: i64,
    now: DateTime<Utc>,
) -> Option<Duration> {
    let end = match db::audit::last_deliberate_source_end(pool, event_id, instance_id).await {
        Ok(end) => end?,
        Err(e) => {
            warn!(
                event_id,
                instance_id, "source end: reading the persisted deliberate stop failed: {e}"
            );
            return None;
        }
    };
    let secs = rs_core::long_stream::elapsed_secs(&end.ts, now)?;
    Some(Duration::from_secs(secs))
}

/// #446 fifth review: upgraded while OBS was already stopped on purpose. The
/// stop row of the older release (no `resume_tracked`) never counts for boot
/// or the failed reaper, so without this the delivery billed until the
/// operator's Stop. The watch calls it when it seeds an instance whose
/// publisher it has not seen and that has no publisher now: such a row, still
/// the instance's newest stop/resume row, is adopted as a new-shape stop row
/// written now, and the window starts now (`Some(ZERO)`). Never from the old
/// row's time: the deploy restart itself drops the publisher for a few
/// seconds, and an old stop would then stop a live program at once.
/// `None`: nothing to adopt, or a DB / channel error (logged).
pub async fn adopt_untracked_stop(
    pool: &SqlitePool,
    audit_tx: &mpsc::Sender<AuditRow>,
    event_id: i64,
    instance_id: i64,
) -> Option<Duration> {
    let old = match db::audit::last_untracked_deliberate_stop(pool, event_id, instance_id).await {
        Ok(old) => old?,
        Err(e) => {
            warn!(
                event_id,
                instance_id, "source end: reading an old-release deliberate stop failed: {e}"
            );
            return None;
        }
    };
    info!(
        event_id,
        instance_id,
        old_ts = %old.ts,
        ended_at_chunk_id = old.ended_at_chunk_id,
        "source end: adopting a deliberate stop of the older release, no publisher is back, \
         the auto-stop window starts now"
    );
    let mut detail = db::audit::deliberate_stop_detail(old.ended_at_chunk_id);
    detail["adopted_from_ts"] = serde_json::Value::String(old.ts);
    let row = AuditRow {
        severity: Severity::Info,
        source: Source::Delivery,
        event_id: Some(event_id),
        instance_id: Some(instance_id),
        endpoint: None,
        action: Action::SourceStoppedDeliberately,
        detail,
        ts_override: None,
    };
    if let Err(e) = rs_core::audit::record_awaited(audit_tx, row).await {
        error!(
            event_id,
            instance_id, "source end: writing the adopted deliberate stop failed: {e}"
        );
        return None;
    }
    Some(Duration::ZERO)
}

impl DeliveryOrchestrator {
    /// The configured auto-stop window (`0` disables it).
    pub fn source_end_window(&self) -> Duration {
        Duration::from_secs(self.config().delivery.source_end_auto_stop_secs)
    }

    /// How long the persisted deliberate stop of `instance_id` has lasted,
    /// when it has lasted the configured window (`None` otherwise, or when
    /// the auto-stop is disabled). Boot reconcile and the failed-instance
    /// reaper stop such a delivery instead of re-arming it.
    pub async fn source_end_window_over(
        &self,
        event_id: i64,
        instance_id: i64,
    ) -> Option<Duration> {
        // #446 fifth review: a publisher is connected, so the source is back
        // (the watch records the resume on its first tick): never a stop.
        if self.publisher_connected() {
            info!(
                event_id,
                instance_id,
                "source end: a publisher is connected, a persisted deliberate stop does not count"
            );
            return None;
        }
        let ended_for =
            persisted_source_end(self.pool(), event_id, instance_id, Utc::now()).await?;
        ended_for_due(ended_for, self.source_end_window()).then_some(ended_for)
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
            "source end: OBS stopped on purpose and nothing came back, stopping the \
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
