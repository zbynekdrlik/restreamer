//! A deliberate OBS stop is the end of the program, not an outage (#408).
//!
//! The VPS decides rescue only from chunk exhaustion, so before #408 an
//! operator who stopped the stream in OBS got the outage clip and outage
//! alerts on every destination once the buffer ran out. The host knows more:
//! the obs-websocket stays connected and reports the stream output STOPPED
//! after STOPPING (`obs::stopped_deliberately_after`). This watch announces
//! the last chunk on S3 to the VPS (`POST /api/source`); every endpoint plays
//! its buffer out to that chunk, then stops sending instead of entering
//! rescue. When OBS publishes again, the next chunk resumes them on the VPS
//! side.
//!
//! #446: the watch also owns the instance's persisted source end
//! (`delivery_instances.source_ended_at`, `source_end_mark.rs`) and stops a
//! delivery whose end lasted the auto-stop window
//! (`source_end_auto_stop.rs`).

use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use rs_core::audit::{Action, AuditRow, Severity, Source};
use rs_core::db::{self, SourceEndMark};
use rs_core::models::InpointState;
use sqlx::SqlitePool;
use tracing::{info, warn};

use crate::broadcast_app::SharedClient;
use crate::source_end_auto_stop::{HANDOFF_GRACE, ended_for, ended_for_due};

/// How long the ingest must be gone before the end is announced: the
/// chunker's final chunk is flushed, recorded and queued for upload by then.
/// A fast endpoint enters rescue no earlier than ~10 s after its last chunk,
/// so the announcement (this + one 2 s tick + the HTTP call) lands first.
pub const SETTLE: Duration = Duration::from_secs(2);

/// How often the watch looks.
const TICK: Duration = Duration::from_secs(2);

/// How close the OBS stop and the ingest disconnect must be to be one event.
/// OBS reports STOPPED within a second or two of closing its RTMP session,
/// and the watch sees the disconnect within one tick. An OBS stop from long
/// before says nothing about another publisher (CI's ffmpeg) dropping now.
pub const MATCH_WINDOW: Duration = Duration::from_secs(10);

/// What one tick sees.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Inputs {
    pub event_id: i64,
    pub obs_connected: bool,
    /// When OBS stopped on purpose, if it did (`ObsState::stopped_at`).
    pub obs_stopped_at: Option<Instant>,
    /// Whether the broadcast is asked for, where the application says it
    /// (streamer, #488; `ObsState::wanted`).
    pub wanted: Option<bool>,
    /// Since when the event's delivery instance exists.
    pub delivered_since: Option<Instant>,
    pub pending_uploads: i64,
    pub last_sent_chunk: Option<i64>,
}

/// The announcement state of one stop of one event.
#[derive(Debug, Default)]
struct Announce {
    event_id: Option<i64>,
    disconnected_since: Option<Instant>,
    /// OBS was seen connected and stopped on purpose at this disconnect.
    /// Latched: an operator who stops and then quits OBS within seconds
    /// (the websocket is gone at the announcing tick) still stopped on purpose.
    deliberate_seen: bool,
    announced: Option<i64>,
    /// The broadcast is asked for again (streamer, #488), and the VPS still
    /// holds the end: told every tick until it knows.
    withdraw: bool,
}

/// The source end an instance's row is to hold (#446).
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Desired {
    pub event_id: i64,
    pub instance_id: i64,
    pub mark: Option<SourceEndMark>,
}

/// The watch's memory between ticks.
#[derive(Debug, Default)]
pub struct Tracker {
    stop: Announce,
    /// The first tick (#446: the start grace, the adoption cut-off).
    started: Option<(Instant, DateTime<Utc>)>,
    /// A publisher was connected at some tick since the watch started:
    /// an upgrade adoption never applies then (#446).
    publisher_seen: bool,
    /// The wall time of the last tick that saw a publisher: an end older
    /// than it is stale (a clear that failed or was never due) and is
    /// cleared instead of counted.
    last_publisher: Option<DateTime<Utc>>,
    /// A publisher is connected (set on its first tick).
    connected: bool,
    /// A connect whose clear of the instance's source end is still to be
    /// queued (one DB read per connect).
    resume_pending: bool,
    /// The desired source end of an instance that the row does not hold
    /// yet: rewritten every tick until it does (#446).
    pub(crate) desired: Option<Desired>,
}

impl Tracker {
    /// A publisher is connected: no end, and the next disconnect settles anew.
    /// The first tick of a connect queues the clear of the source end.
    pub fn publisher_connected(&mut self) {
        if !self.connected {
            self.connected = true;
            self.resume_pending = true;
        }
        self.publisher_seen = true;
        self.stop.disconnected_since = None;
        self.stop.deliberate_seen = false;
        self.stop.announced = None;
        self.stop.withdraw = false;
    }

    /// No publisher is connected (the next connect is a new one).
    pub fn publisher_gone(&mut self) {
        self.connected = false;
    }

    /// Record the first tick.
    pub(crate) fn started_at(&mut self, now: Instant, wall: DateTime<Utc>) {
        self.started.get_or_insert((now, wall));
    }

    /// The watch has run for [`HANDOFF_GRACE`]: a publisher that a restart
    /// dropped had its time to come back.
    pub(crate) fn past_start_grace(&self, now: Instant) -> bool {
        self.started
            .is_some_and(|(at, _)| now.saturating_duration_since(at) >= HANDOFF_GRACE)
    }

    /// Whether an instance created at `created_at` may be adopted: it
    /// existed when the watch started and no publisher was seen since.
    pub(crate) fn may_adopt(&self, created_at: &str) -> bool {
        !self.publisher_seen
            && self.started.is_some_and(|(_, wall)| {
                rs_core::long_stream::elapsed_secs(created_at, wall).is_some()
            })
    }

    pub(crate) fn take_resume(&mut self) -> bool {
        std::mem::take(&mut self.resume_pending)
    }

    pub(crate) fn requeue_resume(&mut self) {
        self.resume_pending = true;
    }

    /// The source end of `instance_id` (of `event_id`) should be `mark`.
    pub(crate) fn want(&mut self, event_id: i64, instance_id: i64, mark: Option<SourceEndMark>) {
        self.desired = Some(Desired {
            event_id,
            instance_id,
            mark,
        });
    }

    /// The chunk to announce as the end of the source now, if any, while
    /// no publisher is connected.
    ///
    /// The source has ended when the ingest has been gone for `SETTLE`, OBS
    /// was seen connected and stopped on purpose within `MATCH_WINDOW` of
    /// that disconnect, and every chunk of the event is on S3. The end is
    /// the last uploaded chunk; it is announced again when a late chunk
    /// raised it.
    ///
    /// streamer says itself what is asked for (#488), so its end counts also
    /// when it came during an outage, long after the disconnect. Before any
    /// publisher was seen (restreamer started anew) it counts when it is
    /// younger than the delivery. Asked for again is no end.
    pub fn due(&mut self, now: Instant, i: &Inputs) -> Option<i64> {
        let s = &mut self.stop;
        if s.event_id != Some(i.event_id) {
            *s = Announce {
                event_id: Some(i.event_id),
                ..Announce::default()
            };
        }
        let since = *s.disconnected_since.get_or_insert(now);
        let stop_caused_it = i.obs_stopped_at.is_some_and(|at| {
            let late = at.saturating_duration_since(since);
            let early = since.saturating_duration_since(at);
            match i.wanted {
                Some(_) if self.publisher_seen => early <= MATCH_WINDOW,
                Some(_) => i.delivered_since.is_some_and(|began| began <= at),
                None => late.max(early) <= MATCH_WINDOW,
            }
        });
        s.deliberate_seen |= i.obs_connected && stop_caused_it;
        if i.wanted == Some(true) {
            s.deliberate_seen = false;
            s.withdraw |= s.announced.take().is_some();
        }
        if now.saturating_duration_since(since) < SETTLE
            || !s.deliberate_seen
            || i.pending_uploads > 0
        {
            return None;
        }
        let last = i.last_sent_chunk?;
        (s.announced != Some(last)).then_some(last)
    }

    /// The VPS accepted `chunk` as the end. Returns whether this is the
    /// first announcement of this stop (the one that is recorded).
    pub fn accepted(&mut self, chunk: i64) -> bool {
        self.stop.withdraw = false;
        self.stop.announced.replace(chunk).is_none()
    }
}

/// `POST {vps}/api/source {ended_at_chunk_id}`; `None` withdraws the end. An
/// old VPS without the route
/// answers 404: it keeps the pre-#408 behaviour, and the error is logged.
pub async fn announce(
    vps_base_url: &str,
    auth_token: &str,
    ended_at: Option<i64>,
) -> Result<(), String> {
    let resp = reqwest::Client::new()
        .post(format!("{vps_base_url}/api/source"))
        .bearer_auth(auth_token)
        .json(&serde_json::json!({ "ended_at_chunk_id": ended_at }))
        .timeout(Duration::from_secs(5))
        .send()
        .await
        .map_err(|e| e.without_url().to_string())?;
    if resp.status().is_success() {
        Ok(())
    } else {
        Err(format!("VPS answered {}", resp.status()))
    }
}

/// Everything the watch reads.
pub struct SourceEndWatch {
    pub pool: SqlitePool,
    pub inpoint: InpointState,
    pub app: SharedClient,
    pub audit_tx: tokio::sync::mpsc::Sender<AuditRow>,
    /// rs-delivery's port (8000); tests point it at a mock VPS.
    pub vps_port: u16,
    /// #446: stop the delivery after a deliberate stop that lasted
    /// `AutoStop::after`; `None` never does.
    pub auto_stop: Option<crate::source_end_auto_stop::AutoStop>,
}

impl SourceEndWatch {
    pub async fn run(self) {
        let mut tracker = Tracker::default();
        loop {
            tokio::time::sleep(TICK).await;
            self.tick(&mut tracker, Instant::now()).await;
        }
    }

    /// [`SourceEndWatch::tick_at`] now.
    pub async fn tick(&self, tracker: &mut Tracker, now: Instant) -> Option<i64> {
        self.tick_at(tracker, now, Utc::now()).await
    }

    /// One look at `now` (wall clock `wall`): settle the boot / failed-reaper
    /// hand-offs, keep the instance's source end in the row, stop a delivery
    /// whose end lasted the window, and announce the end when it is due.
    /// Returns the chunk the VPS accepted, if any.
    pub async fn tick_at(
        &self,
        tracker: &mut Tracker,
        now: Instant,
        wall: DateTime<Utc>,
    ) -> Option<i64> {
        tracker.started_at(now, wall);
        let publisher = self.inpoint.is_connected();
        if let Some(auto) = &self.auto_stop {
            auto.settle_handoffs(&self.audit_tx, now, wall, publisher)
                .await;
        }
        // The common case, every 2 s of a live event: no DB read, but once
        // per connect (the clear of the source end) and while a write of it
        // is still owed.
        if publisher {
            tracker.publisher_connected();
            tracker.last_publisher = Some(wall);
            self.resume(tracker).await;
            return None;
        }
        tracker.publisher_gone();
        let event = db::get_streaming_event(&self.pool)
            .await
            .ok()
            .flatten()
            .filter(|e| e.delivering_activated)?;
        let obs = match self.app.read().await.clone() {
            Some(client) => client.get_status().await,
            None => crate::obs::ObsState::default(),
        };
        let instance = db::get_delivery_instance_by_event(&self.pool, event.id)
            .await
            .ok()
            .flatten();
        let delivered_for = instance
            .as_ref()
            .and_then(|i| rs_core::long_stream::elapsed_secs(&i.created_at, wall));
        let inputs = Inputs {
            event_id: event.id,
            obs_connected: obs.connected,
            obs_stopped_at: obs.stopped_at.filter(|_| obs.stopped_deliberately),
            wanted: obs.wanted,
            delivered_since: delivered_for.and_then(|s| now.checked_sub(Duration::from_secs(s))),
            // A failed read counts as "still uploading": never announce early.
            pending_uploads: db::get_pending_chunk_count_for_event(&self.pool, event.id)
                .await
                .unwrap_or(1),
            last_sent_chunk: db::get_last_sent_sequence_for_event(&self.pool, event.id)
                .await
                .ok()
                .flatten(),
        };
        let due = tracker.due(now, &inputs);
        let instance = instance?;
        // #446: the row's source end, healed toward the desired state. A
        // read error skips the tick (never stop on a guess).
        let mut mark = self.reconcile_mark(tracker, instance.id).await.ok()?;
        if let (Some(m), Some(seen)) = (mark, tracker.last_publisher) {
            if m.at <= seen {
                warn!(
                    event = event.id,
                    instance = instance.id,
                    ended_at = %m.at,
                    publisher_seen = %seen,
                    "source end: the row's end is older than a publisher this watch saw, \
                     clearing it"
                );
                tracker.want(event.id, instance.id, None);
                mark = self.reconcile_mark(tracker, instance.id).await.ok()?;
            }
        }
        let base = format!("http://{}:{}", instance.ipv4, self.vps_port);
        if obs.wanted == Some(true) {
            if mark.is_some() {
                info!(
                    event = event.id,
                    instance = instance.id,
                    "source end: the broadcast is asked for again, clearing the end"
                );
                tracker.stop.withdraw = true;
                tracker.want(event.id, instance.id, None);
                mark = self.reconcile_mark(tracker, instance.id).await.ok()?;
            }
            if tracker.stop.withdraw {
                match announce(&base, &instance.auth_token, None).await {
                    Ok(()) => tracker.stop.withdraw = false,
                    Err(e) => warn!(
                        event = event.id,
                        "source end: withdrawing it from the VPS failed: {e}"
                    ),
                }
            }
        }
        if mark.is_none()
            && self.auto_stop.is_some()
            && instance.status == "delivering"
            && tracker.may_adopt(&instance.created_at)
            && obs.stream_output_stopped()
        {
            mark = self
                .adopt(tracker, &event, &instance, inputs.last_sent_chunk, wall)
                .await;
        }
        if let (Some(auto), Some(m)) = (&self.auto_stop, mark) {
            let ended_for = ended_for(&m, wall);
            if ended_for_due(ended_for, auto.after)
                && instance.status != "stopping"
                && !auto.orch.source_end_handoffs().contains(instance.id)
                && tracker.past_start_grace(now)
            {
                // Any outcome keeps the row's end: a stop in flight that
                // fails before it marks the row, or a failed stop, is
                // retried next tick; a `stopping` / deleted row ends it.
                auto.stop(&self.audit_tx, &event, instance.id, ended_for)
                    .await;
                return None;
            }
        }
        let ended_at = due?;
        if let Err(e) = announce(&base, &instance.auth_token, Some(ended_at)).await {
            warn!(
                event = event.id,
                ended_at, "source end: announcing to the VPS failed: {e}"
            );
            return None;
        }
        info!(
            event = event.id,
            ended_at,
            "source end: the broadcast was ended on purpose, endpoints play out to chunk {ended_at}"
        );
        if tracker.accepted(ended_at) {
            // #446: the first acceptance starts the window, unless the row
            // already holds an end of this instance (the earlier one wins).
            if mark.is_none() {
                tracker.want(
                    event.id,
                    instance.id,
                    Some(SourceEndMark {
                        at: wall,
                        chunk_id: ended_at,
                    }),
                );
                // A failed write is retried by the next tick's reconcile.
                let _ = self.reconcile_mark(tracker, instance.id).await;
            }
            rs_core::audit::record(
                &self.audit_tx,
                AuditRow {
                    severity: Severity::Info,
                    source: Source::Delivery,
                    event_id: Some(event.id),
                    instance_id: Some(instance.id),
                    endpoint: None,
                    action: Action::SourceStoppedDeliberately,
                    detail: serde_json::json!({ "ended_at_chunk_id": ended_at }),
                    ts_override: None,
                },
            );
        }
        Some(ended_at)
    }
}

#[cfg(test)]
#[path = "source_end_tests.rs"]
mod tests;
