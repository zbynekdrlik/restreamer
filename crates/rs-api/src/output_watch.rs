//! Which YouTube outputs are watched (#467): every normal-speed YouTube
//! destination of the event that is being delivered, at the broadcast its
//! control room showed last. `rs_output_watch` does the watching.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use rs_core::audit::{Action, AuditRow, Severity, Source};
use rs_core::db;
use rs_core::models::EndpointConfig;
use rs_output_watch::finder::{YtDlp, is_video_id, video_of_room};
use rs_output_watch::program::Program;
use rs_output_watch::tracker::Kind;
use rs_output_watch::watch::{Report, Status, Timing, Watch};
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, mpsc};

use crate::state::AppState;

/// How often the watched outputs are compared with the event.
const TICK: Duration = Duration::from_secs(15);

const NO_BROADCAST: &str = "no control room has shown this broadcast yet";

/// An output that should be watched now.
#[derive(Debug, Clone, PartialEq)]
struct Wanted {
    event_id: i64,
    endpoint_id: i64,
    alias: String,
    /// The broadcast, when it is known.
    video: Option<String>,
}

struct Running {
    wanted: Wanted,
    status: Arc<Mutex<Status>>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for Running {
    fn drop(&mut self) {
        if let Some(t) = &self.task {
            t.abort();
        }
    }
}

#[derive(Default)]
pub struct OutputWatch {
    program: Program,
    /// By endpoint id.
    running: Mutex<BTreeMap<i64, Running>>,
    /// Broadcasts told over the API, for a destination without a room. Each
    /// is forgotten with the event it was watched in.
    told: Mutex<BTreeMap<i64, String>>,
}

/// One output in `GET /api/v1/output-watch`.
#[derive(Debug, Serialize)]
pub struct OutputView {
    pub endpoint_id: i64,
    pub alias: String,
    #[serde(flatten)]
    pub status: Status,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl OutputWatch {
    /// The broadcast of an endpoint: the one told over the API, else the one
    /// of `room`, the page its control room showed last.
    fn video(&self, endpoint_id: i64, room: Option<&str>) -> Option<String> {
        let told = lock(&self.told).get(&endpoint_id).cloned();
        told.or_else(|| room.and_then(video_of_room).map(String::from))
    }

    /// Watches exactly `wanted` from now on; what is watched already goes on,
    /// also while its room shows another page of Studio.
    fn set(&self, mut wanted: Vec<Wanted>, start: impl Fn(&Wanted, &str) -> Running) {
        let mut running = lock(&self.running);
        for r in running.values() {
            let same = wanted
                .iter_mut()
                .find(|w| (w.event_id, w.endpoint_id) == (r.wanted.event_id, r.wanted.endpoint_id));
            if let Some(w) = same {
                w.video = w.video.take().or_else(|| r.wanted.video.clone());
            } else {
                lock(&self.told).remove(&r.wanted.endpoint_id);
            }
        }
        running.retain(|_, r| wanted.contains(&r.wanted));
        for w in wanted {
            running.entry(w.endpoint_id).or_insert_with(|| {
                w.video.as_deref().map_or_else(
                    || Running {
                        wanted: w.clone(),
                        status: Arc::new(Mutex::new(Status {
                            unknown: Some(NO_BROADCAST.into()),
                            ..Status::default()
                        })),
                        task: None,
                    },
                    |video| start(&w, video),
                )
            });
        }
    }

    fn views(&self) -> Vec<OutputView> {
        lock(&self.running)
            .values()
            .map(|r| OutputView {
                endpoint_id: r.wanted.endpoint_id,
                alias: r.wanted.alias.clone(),
                status: lock(&r.status).clone(),
            })
            .collect()
    }
}

/// Whether an endpoint's output can be compared: a fast one jumps to the live
/// edge by design.
fn is_watched(e: &EndpointConfig) -> bool {
    e.service_type == "YT_RTMP" && !e.is_fast
}

/// The outputs to watch of the event that is delivered now.
async fn wanted(state: &AppState) -> anyhow::Result<Vec<Wanted>> {
    let event = db::get_streaming_event(&state.pool).await?;
    let Some(event) = event.filter(|e| e.delivering_activated) else {
        return Ok(Vec::new());
    };
    let endpoints = db::v2::get_event_endpoints(&state.pool, event.id).await?;
    let outputs = endpoints.into_iter().filter(is_watched).map(|e| {
        let room = state.control_rooms.saved_url(e.id);
        Wanted {
            event_id: event.id,
            endpoint_id: e.id,
            video: state.output_watch.video(e.id, room.as_deref()),
            alias: e.alias,
        }
    });
    Ok(outputs.collect())
}

/// What a jump means, for the log.
fn describe(r: &Report) -> String {
    let what = match r.kind {
        Kind::Skip => format!("YouTube left out {:.1} s of our program", r.secs),
        Kind::Repeat => format!("YouTube played {:.1} s of our program again", r.secs),
        Kind::Pause => return format!("YouTube played something else for {:.1} s", r.secs),
    };
    if r.between_secs < 0.5 {
        return what;
    }
    format!("{what}, after {:.1} s of something else", r.between_secs)
}

fn jump_row(w: &Wanted, r: &Report) -> AuditRow {
    AuditRow {
        severity: Severity::Warn,
        source: Source::Delivery,
        event_id: Some(w.event_id),
        instance_id: None,
        endpoint: Some(w.alias.clone()),
        action: Action::OutputJump,
        detail: serde_json::json!({
            "video": w.video,
            "at_ms": r.at_ms,
            "kind": r.kind,
            "secs": r.secs,
            "between_secs": r.between_secs,
        }),
        ts_override: None,
    }
}

/// One round: watch what the event delivers now.
async fn round(state: &AppState, finder: &YtDlp, timing: Timing) -> anyhow::Result<()> {
    let wanted = wanted(state).await?;
    state.output_watch.set(wanted, |w, video| {
        let program = state.output_watch.program.clone();
        let watch = Watch::new(timing, finder.clone(), program, video);
        let status = watch.status();
        tracing::info!("output watch: {} at broadcast {video} (#467)", w.alias);
        let output = w.clone();
        let audit: mpsc::Sender<AuditRow> = state.audit_tx.clone();
        let task = tokio::spawn(async move {
            watch
                .run(move |r| {
                    tracing::warn!("output watch: {}: {} (#467)", output.alias, describe(r));
                    rs_core::audit::record(&audit, jump_row(&output, r));
                })
                .await;
        });
        Running {
            wanted: w.clone(),
            status,
            task: Some(task),
        }
    });
    Ok(())
}

/// Hears the ingest and keeps the watches in step with the event.
pub async fn run_output_watch(state: AppState, shutdown: broadcast::Receiver<()>) {
    let file = std::env::current_exe()
        .ok()
        .and_then(|exe| crate::delivery_binary::find_bundled(&exe, "yt-dlp"))
        .unwrap_or_else(|| "yt-dlp".into());
    supervise(state, YtDlp { file }, Timing::default(), TICK, shutdown).await;
}

/// Keeps the prints of the ingested program, in a thread of its own: a search
/// in them holds the next print back for some 10 ms, too long for a runtime
/// thread. It ends with the process.
fn hear_ingest(state: &AppState) -> std::io::Result<()> {
    let Some(mut sound) = state.inpoint_state.sound().listen() else {
        return Err(std::io::Error::other("somebody listens already"));
    };
    let mut ear = state.output_watch.program.ear();
    std::thread::Builder::new()
        .name("output-watch-ear".into())
        .spawn(move || {
            while let Some(tag) = sound.blocking_recv() {
                ear.hear(tag.lost, &tag.data);
            }
        })
        .map(drop)
}

async fn supervise(
    state: AppState,
    finder: YtDlp,
    timing: Timing,
    tick: Duration,
    mut shutdown: broadcast::Receiver<()>,
) {
    if let Err(e) = hear_ingest(&state) {
        tracing::error!("output watch: cannot hear the ingest: {e} (#467)");
        return;
    }
    let mut tick = tokio::time::interval(tick);
    loop {
        tokio::select! {
            _ = tick.tick() => {
                if let Err(e) = round(&state, &finder, timing).await {
                    tracing::warn!("output watch: cannot read the event: {e:#} (#467)");
                }
            }
            _ = shutdown.recv() => break,
        }
    }
    state
        .output_watch
        .set(Vec::new(), |_, _| unreachable!("nothing is wanted"));
}

/// `GET /api/v1/output-watch`: the outputs of the event delivered now.
pub async fn list(State(state): State<AppState>) -> Json<Vec<OutputView>> {
    Json(state.output_watch.views())
}

#[derive(Debug, Deserialize)]
pub struct Broadcast {
    /// The YouTube video id; `None`: the one of the control room again.
    pub video: Option<String>,
}

/// `PUT /api/v1/output-watch/{endpoint_id}`: the broadcast of a destination
/// that has no control room. Kept until that event ends.
pub async fn set(
    State(state): State<AppState>,
    Path(endpoint_id): Path<i64>,
    Json(b): Json<Broadcast>,
) -> Result<StatusCode, (StatusCode, &'static str)> {
    let mut told = lock(&state.output_watch.told);
    let Some(video) = b.video else {
        told.remove(&endpoint_id);
        return Ok(StatusCode::NO_CONTENT);
    };
    if !is_video_id(&video) {
        return Err((StatusCode::BAD_REQUEST, "not a YouTube video id"));
    }
    told.insert(endpoint_id, video);
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
#[path = "output_watch_tests.rs"]
mod tests;
