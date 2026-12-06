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

use std::sync::Arc;
use std::time::{Duration, Instant};

use rs_core::audit::{Action, AuditRow, Severity, Source};
use rs_core::db;
use rs_core::models::InpointState;
use sqlx::SqlitePool;
use tokio::sync::RwLock;
use tracing::{error, info, warn};

use crate::obs::ObsClient;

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
    pub pending_uploads: i64,
    pub last_sent_chunk: Option<i64>,
}

/// The announcement state of one stop.
#[derive(Debug, Default)]
pub struct Tracker {
    event_id: Option<i64>,
    disconnected_since: Option<Instant>,
    /// OBS was seen connected and stopped on purpose at this disconnect.
    /// Latched: an operator who stops and then quits OBS within seconds
    /// (the websocket is gone at the announcing tick) still stopped on purpose.
    deliberate_seen: bool,
    announced: Option<i64>,
    /// When the VPS first accepted this stop's end (#446 auto-stop window).
    ended_at: Option<Instant>,
    /// The delivery instance the window belongs to: a re-Start (a new
    /// instance) never inherits it (#446 review).
    ended_instance: Option<i64>,
    /// How long the stop had already lasted when `ended_at` was taken: a
    /// window read back from its persisted row after a host restart.
    ended_carry: Duration,
    /// The instance whose persisted stop was already read back, or whose
    /// publisher was seen (#446: never re-seeded from its old row then).
    seeded_for: Option<i64>,
    /// A publisher is connected (set on its first tick).
    connected: bool,
    /// A connect whose `source_resumed` record is still to be written: the
    /// instance of the in-memory window it ended, if any (#446).
    pending_resume: Option<Option<i64>>,
}

impl Tracker {
    /// A publisher is connected: no end, and the next disconnect settles anew.
    /// The first tick of a connect queues the #446 resume record
    /// ([`Tracker::pending_resume`]) with the instance of the window it ends.
    /// `seeded_for` stays: a persisted stop is never read back again for an
    /// instance whose publisher was seen after it.
    pub fn publisher_connected(&mut self) {
        if !self.connected {
            self.connected = true;
            self.pending_resume = Some(self.ended_instance);
        }
        self.disconnected_since = None;
        self.deliberate_seen = false;
        self.announced = None;
        self.end_window();
    }

    /// No publisher is connected (the next connect is a new one).
    pub fn publisher_gone(&mut self) {
        self.connected = false;
        self.pending_resume = None;
    }

    /// The connect whose resume is still to be recorded: `Some(window)`,
    /// with the instance whose in-memory window it ended, if any.
    pub fn pending_resume(&self) -> Option<Option<i64>> {
        self.pending_resume
    }

    /// The resume of the current connect was handled for `seen` (the
    /// delivering event and its current instance, if there is one): that
    /// instance is never seeded from its old persisted stop again. The
    /// tracker takes the event on here, so the next disconnect of the same
    /// event keeps `seeded_for` (a fresh tracker after a host restart has
    /// no event yet).
    pub fn resume_noted(&mut self, seen: Option<(i64, i64)>) {
        self.pending_resume = None;
        if let Some((event_id, instance_id)) = seen {
            if self.event_id != Some(event_id) {
                *self = Tracker {
                    event_id: Some(event_id),
                    connected: true,
                    ..Tracker::default()
                };
            }
            self.seeded_for = Some(instance_id);
        }
    }

    /// Drop the auto-stop window (a publisher came back, or it fired).
    pub fn end_window(&mut self) {
        self.ended_at = None;
        self.ended_instance = None;
        self.ended_carry = Duration::ZERO;
    }

    /// The chunk to announce as the end of the source now, if any, while
    /// no publisher is connected.
    ///
    /// The source has ended when the ingest has been gone for `SETTLE`, OBS
    /// was seen connected and stopped on purpose within `MATCH_WINDOW` of
    /// that disconnect, and every chunk of the event is on S3. The end is
    /// the last uploaded chunk; it is announced again when a late chunk
    /// raised it.
    pub fn due(&mut self, now: Instant, i: &Inputs) -> Option<i64> {
        if self.event_id != Some(i.event_id) {
            *self = Tracker {
                event_id: Some(i.event_id),
                ..Tracker::default()
            };
        }
        let since = *self.disconnected_since.get_or_insert(now);
        let obs_stop_caused_it = i.obs_stopped_at.is_some_and(|at| {
            at.saturating_duration_since(since)
                .max(since.saturating_duration_since(at))
                <= MATCH_WINDOW
        });
        self.deliberate_seen |= i.obs_connected && obs_stop_caused_it;
        if now.saturating_duration_since(since) < SETTLE
            || !self.deliberate_seen
            || i.pending_uploads > 0
        {
            return None;
        }
        let last = i.last_sent_chunk?;
        (self.announced != Some(last)).then_some(last)
    }

    /// The VPS accepted `chunk` as the end. Returns whether this is the
    /// first announcement of this stop (the one the audit row records).
    pub fn accepted(&mut self, chunk: i64) -> bool {
        self.announced.replace(chunk).is_none()
    }

    /// [`Tracker::accepted`] at `now` by the VPS of `instance_id`: the first
    /// announcement of a stop also starts the #446 auto-stop window of that
    /// instance.
    pub fn accepted_at(&mut self, chunk: i64, now: Instant, instance_id: i64) -> bool {
        let first = self.accepted(chunk);
        if first {
            self.ended_at = Some(now);
            self.ended_instance = Some(instance_id);
            self.ended_carry = Duration::ZERO;
        }
        first
    }

    /// Whether the persisted stop of `instance_id` is still to be read back
    /// (once per instance, and only while it has no window of its own).
    pub fn needs_seed(&self, instance_id: i64) -> bool {
        self.seeded_for != Some(instance_id) && self.ended_instance != Some(instance_id)
    }

    /// The persisted stop of `instance_id` was read back: it had lasted
    /// `ended_for` at `now` (`None`: there is none, or the source came back).
    pub fn seed(&mut self, instance_id: i64, now: Instant, ended_for: Option<Duration>) {
        self.seeded_for = Some(instance_id);
        if let Some(carry) = ended_for {
            self.ended_at = Some(now);
            self.ended_instance = Some(instance_id);
            self.ended_carry = carry;
        }
    }

    /// How long the deliberate stop of `instance_id` has lasted at `now`;
    /// `None` while that instance has no announced stop (#446).
    pub fn ended_for(&self, instance_id: i64, now: Instant) -> Option<Duration> {
        if self.ended_instance != Some(instance_id) {
            return None;
        }
        let at = self.ended_at?;
        Some(now.saturating_duration_since(at) + self.ended_carry)
    }
}

/// `POST {vps}/api/source {ended_at_chunk_id}`. An old VPS without the route
/// answers 404: it keeps the pre-#408 behaviour, and the error is logged.
pub async fn announce(vps_base_url: &str, auth_token: &str, ended_at: i64) -> Result<(), String> {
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
    pub obs: Arc<RwLock<Option<Arc<ObsClient>>>>,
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

    /// [`SourceEndWatch::tick`] at wall-clock time `wall`.
    pub async fn tick_at(
        &self,
        tracker: &mut Tracker,
        now: Instant,
        _wall: chrono::DateTime<chrono::Utc>,
    ) -> Option<i64> {
        self.tick(tracker, now).await
    }

    /// One look: announce the end when it is due. Returns the chunk the VPS
    /// accepted, if any.
    pub async fn tick(&self, tracker: &mut Tracker, now: Instant) -> Option<i64> {
        // The common case, every 2 s of a live event: no DB read at all, but
        // once per connect (#446: the resume record).
        if self.inpoint.is_connected() {
            tracker.publisher_connected();
            if let Some(window) = tracker.pending_resume() {
                if let Some(seen) = self.note_resumed(window).await {
                    tracker.resume_noted(seen);
                }
            }
            return None;
        }
        tracker.publisher_gone();
        let event = db::get_streaming_event(&self.pool)
            .await
            .ok()
            .flatten()
            .filter(|e| e.delivering_activated)?;
        let obs = match self.obs.read().await.clone() {
            Some(client) => client.get_status().await,
            None => crate::obs::ObsState::default(),
        };
        let inputs = Inputs {
            event_id: event.id,
            obs_connected: obs.connected,
            obs_stopped_at: obs.stopped_at.filter(|_| obs.stopped_deliberately),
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
        let instance = db::get_delivery_instance_by_event(&self.pool, event.id)
            .await
            .ok()
            .flatten()?;
        // #446: a deliberate stop that lasted the window stops the delivery.
        // The window is the current instance's: its own announcement, or its
        // persisted one read back after a host restart.
        if let Some(auto) = &self.auto_stop {
            if tracker.needs_seed(instance.id) {
                let persisted = crate::source_end_auto_stop::persisted_source_end(
                    &self.pool,
                    event.id,
                    instance.id,
                    chrono::Utc::now(),
                )
                .await;
                // #446 fifth review: a stop row of the release before the
                // resume record, with no publisher back (this tick sees none
                // and none was seen for the instance), starts the window now.
                let persisted = match persisted {
                    Some(ended_for) => Some(ended_for),
                    None => {
                        crate::source_end_auto_stop::adopt_untracked_stop(
                            &self.pool,
                            &self.audit_tx,
                            event.id,
                            instance.id,
                        )
                        .await
                    }
                };
                if let Some(ended_for) = persisted {
                    info!(
                        event = event.id,
                        instance = instance.id,
                        ended_for_secs = ended_for.as_secs(),
                        "source end: resuming the auto-stop window of a persisted deliberate stop"
                    );
                }
                tracker.seed(instance.id, now, persisted);
            }
            if let Some(ended_for) = tracker.ended_for(instance.id, now) {
                if crate::source_end_auto_stop::ended_for_due(ended_for, auto.after) {
                    // Stopped, a stop already in flight (it owns the
                    // teardown) or no instance left: the window is over.
                    // Only a failed stop is retried on the next tick.
                    if auto
                        .stop(&self.audit_tx, &event, instance.id, ended_for)
                        .await
                        .is_some()
                    {
                        tracker.end_window();
                    }
                    return None;
                }
            }
        }
        let ended_at = due?;
        let base = format!("http://{}:{}", instance.ipv4, self.vps_port);
        if let Err(e) = announce(&base, &instance.auth_token, ended_at).await {
            warn!(
                event = event.id,
                ended_at, "source end: announcing to the VPS failed: {e}"
            );
            return None;
        }
        info!(
            event = event.id,
            ended_at, "source end: OBS stopped on purpose, endpoints play out to chunk {ended_at}"
        );
        if tracker.accepted_at(ended_at, now, instance.id) {
            // #446 fifth review: awaited, never dropped by a full channel
            // (a later boot reads it back to stop the delivery).
            let row = AuditRow {
                severity: Severity::Info,
                source: Source::Delivery,
                event_id: Some(event.id),
                instance_id: Some(instance.id),
                endpoint: None,
                action: Action::SourceStoppedDeliberately,
                detail: db::audit::deliberate_stop_detail(ended_at),
                ts_override: None,
            };
            if let Err(e) = rs_core::audit::record_awaited(&self.audit_tx, row).await {
                error!(
                    event = event.id,
                    instance = instance.id,
                    "source end: writing the deliberate stop row failed: {e}"
                );
            }
        }
        Some(ended_at)
    }

    /// #446: a publisher connected. When the event's current delivery
    /// instance has a deliberate stop (the in-memory `window` of that
    /// instance, or its persisted row with no resume after it), write a
    /// `source_resumed` row for it: after a host restart, the boot reconcile,
    /// the failed reaper and the watch then know the stop no longer counts.
    /// Returns the event and instance handled (`Some(None)`: no delivering
    /// event or no instance), `None` on a DB error (retried next tick).
    async fn note_resumed(&self, window: Option<i64>) -> Option<Option<(i64, i64)>> {
        let event = match db::get_streaming_event(&self.pool).await {
            Ok(event) => event.filter(|e| e.delivering_activated),
            Err(e) => {
                warn!("source end: reading the event for the resume failed: {e}");
                return None;
            }
        };
        let Some(event) = event else {
            return Some(None);
        };
        let instance = match db::get_delivery_instance_by_event(&self.pool, event.id).await {
            Ok(Some(instance)) => instance,
            Ok(None) => return Some(None),
            Err(e) => {
                warn!(
                    event = event.id,
                    "source end: reading the instance for the resume failed: {e}"
                );
                return None;
            }
        };
        let stopped_at = if window == Some(instance.id) {
            // The watch's own announcement: its row may still sit in the
            // audit channel, ahead of this one.
            Some(None)
        } else {
            match db::audit::last_deliberate_source_end(&self.pool, event.id, instance.id).await {
                Ok(end) => end.map(|end| Some(end.ts)),
                Err(e) => {
                    warn!(
                        event = event.id,
                        instance = instance.id,
                        "source end: reading the persisted stop for the resume failed: {e}"
                    );
                    return None;
                }
            }
        };
        if let Some(stopped_at) = stopped_at {
            info!(
                event = event.id,
                instance = instance.id,
                ?stopped_at,
                "source end: a publisher is back after a deliberate stop, recording the resume"
            );
            // #446 fifth review: awaited, never dropped by a full channel (a
            // lost resume makes a later boot stop a wanted delivery), and in
            // the channel's order after the stop row it closes.
            let row = AuditRow {
                severity: Severity::Info,
                source: Source::Delivery,
                event_id: Some(event.id),
                instance_id: Some(instance.id),
                endpoint: None,
                action: Action::SourceResumed,
                detail: serde_json::json!({ "stopped_at": stopped_at }),
                ts_override: None,
            };
            if let Err(e) = rs_core::audit::record_awaited(&self.audit_tx, row).await {
                error!(
                    event = event.id,
                    instance = instance.id,
                    "source end: writing the resume row failed, retrying next tick: {e}"
                );
                return None;
            }
        }
        Some(Some((event.id, instance.id)))
    }
}

#[cfg(test)]
#[path = "source_end_tests.rs"]
mod tests;
