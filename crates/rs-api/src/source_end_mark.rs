//! #446 (architecture rework, 6.12.2026): the deliberate source end of a
//! delivery instance lives on its row (`delivery_instances.source_ended_at`,
//! `source_ended_chunk_id`), never in the audit log, which is a lossy trail.
//!
//! The source-end watch is the only writer. It keeps a DESIRED state
//! (`Tracker::desired`): the end the VPS accepted, `None` once a publisher
//! connects. Every tick reads the row, and while the two differ it rewrites
//! the row (a plain awaited UPDATE). A failed write therefore heals on the
//! next tick with no retry flag of its own; the desired state keeps the
//! original acceptance time, so the window never restarts on a heal.

use chrono::{DateTime, Utc};
use rs_core::audit::{Action, AuditRow, Severity, Source};
use rs_core::db::{self, SourceEndMark};
use rs_core::models::{DeliveryInstance, StreamingEvent};
use tracing::{error, info, warn};

use crate::source_end::{SourceEndWatch, Tracker};

impl SourceEndWatch {
    /// The row's source end of `instance_id`, after one reconcile step: when
    /// the tracker wants another value for this instance, it is written now
    /// and the desired value is returned (also when the write failed: the
    /// next tick retries it). A desired value of an older instance is
    /// dropped. `Err`: the row could not be read.
    pub(crate) async fn reconcile_mark(
        &self,
        tracker: &mut Tracker,
        instance_id: i64,
    ) -> Result<Option<SourceEndMark>, ()> {
        let stored = match db::get_delivery_instance_source_end(&self.pool, instance_id).await {
            Ok(stored) => stored,
            Err(e) => {
                warn!(
                    instance_id,
                    "source end: reading the instance's source end failed: {e}"
                );
                return Err(());
            }
        };
        let (event_id, desired) = match tracker.desired {
            Some(d) if d.instance_id == instance_id => (d.event_id, d.mark),
            Some(d) => {
                info!(
                    instance_id = d.instance_id,
                    newest = instance_id,
                    desired = ?d.mark,
                    "source end: dropping the desired source end of an older instance"
                );
                tracker.desired = None;
                return Ok(stored);
            }
            None => return Ok(stored),
        };
        if desired == stored {
            tracker.desired = None;
            return Ok(stored);
        }
        match db::set_delivery_instance_source_end(&self.pool, instance_id, desired).await {
            Ok(_) => {
                info!(
                    instance_id,
                    ?desired,
                    ?stored,
                    "source end: the instance's source end is written"
                );
                tracker.desired = None;
                if desired.is_none() {
                    self.trail(
                        Some(event_id),
                        instance_id,
                        Action::SourceResumed,
                        serde_json::json!({ "stopped_at": stored.map(|m| m.at) }),
                    );
                }
            }
            Err(e) => error!(
                instance_id,
                ?desired,
                "source end: writing the instance's source end failed, retrying next tick: {e}"
            ),
        }
        Ok(desired)
    }

    /// A publisher is connected. On the first tick of a connect, the event's
    /// current instance is to have no source end; while that write is owed,
    /// every tick retries it. A DB read error re-queues the connect.
    pub(crate) async fn resume(&self, tracker: &mut Tracker) {
        if tracker.take_resume() {
            let event = match db::get_streaming_event(&self.pool).await {
                Ok(event) => event.filter(|e| e.delivering_activated),
                Err(e) => {
                    warn!("source end: reading the event for the resume failed: {e}");
                    tracker.requeue_resume();
                    return;
                }
            };
            let Some(event) = event else {
                return;
            };
            match db::get_delivery_instance_by_event(&self.pool, event.id).await {
                Ok(Some(instance)) => tracker.want(event.id, instance.id, None),
                Ok(None) => return,
                Err(e) => {
                    warn!(
                        event = event.id,
                        "source end: reading the instance for the resume failed: {e}"
                    );
                    tracker.requeue_resume();
                    return;
                }
            }
        }
        if let Some(d) = tracker.desired {
            let _ = self.reconcile_mark(tracker, d.instance_id).await;
        }
    }

    /// Upgrade adoption: the release before the rework kept the end in the
    /// audit log only, so a delivery whose OBS was already stopped on purpose
    /// has no row end. With OBS reporting its stream output stopped (checked
    /// by the caller, as are: a `delivering` instance that existed when the
    /// watch started, no publisher since) the end is set NOW: never from an
    /// older time, a deploy restart drops the publisher for seconds. Needs a
    /// sent chunk (the end to record). Returns the desired end.
    pub(crate) async fn adopt(
        &self,
        tracker: &mut Tracker,
        event: &StreamingEvent,
        instance: &DeliveryInstance,
        last_sent_chunk: Option<i64>,
        wall: DateTime<Utc>,
    ) -> Option<SourceEndMark> {
        let chunk_id = last_sent_chunk?;
        let mark = SourceEndMark { at: wall, chunk_id };
        info!(
            event = event.id,
            instance = instance.id,
            chunk_id,
            "source end: no publisher since the start and OBS reports its stream output \
             stopped, adopting the end now (upgrade, #446)"
        );
        tracker.want(event.id, instance.id, Some(mark));
        let mark = self.reconcile_mark(tracker, instance.id).await.ok()?;
        self.trail(
            Some(event.id),
            instance.id,
            Action::SourceStoppedDeliberately,
            serde_json::json!({ "ended_at_chunk_id": chunk_id, "adopted": true }),
        );
        mark
    }

    /// An Info trail row (decisions never read it).
    fn trail(
        &self,
        event_id: Option<i64>,
        instance_id: i64,
        action: Action,
        detail: serde_json::Value,
    ) {
        rs_core::audit::record(
            &self.audit_tx,
            AuditRow {
                severity: Severity::Info,
                source: Source::Delivery,
                event_id,
                instance_id: Some(instance_id),
                endpoint: None,
                action,
                detail,
                ts_override: None,
            },
        );
    }
}
