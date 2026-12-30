//! #83: grammar mistakes in the titles and descriptions of our channels,
//! shown to the operator on the dashboard. Reading only: nothing is corrected
//! on YouTube, and no message is sent anywhere (owner, 28.12.2026).
//!
//! Every [`TICK`] the announced and the live broadcasts of every sign-in are
//! read. A text not seen before goes to [`crate::text_check_ai`]; its result
//! is stored under the text's hash, so a text with a result is not paid again.
//! The box without an OpenRouter key does none of it.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use chrono::{DateTime, TimeDelta, Utc};
use rs_core::db;
use rs_core::text_check::Mistake;
use rs_youtube::quota::QuotaTracker;
use rs_youtube::texts::{self, BroadcastText};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::SqlitePool;
use tokio::sync::broadcast;

use crate::state::AppState;
use crate::text_check_ai::{API_URL, Checker, MODEL, Problem};

/// 15 minutes. 2 API units per sign-in each time: with the 9 of stream-snv
/// about 1 700 a day of 10,000.
const TICK: Duration = Duration::from_secs(900);

/// Units of the day this check leaves alone: the health of a running broadcast
/// is read from the same budget and comes first.
const RESERVE: u32 = 3_000;

/// An announced broadcast whose start passed this long ago never came.
const ABANDONED_AFTER: TimeDelta = TimeDelta::days(1);

/// A result nobody needs any more. A text still shown then is checked again.
const KEEP_RESULTS: TimeDelta = TimeDelta::days(180);

/// The longest word put aside.
const MAX_IGNORED: usize = 200;

/// What the last round read, shared by the loop and the handlers.
#[derive(Default)]
pub struct TextCheck(Mutex<Seen>);

#[derive(Default, Clone)]
struct Seen {
    checked_at: Option<DateTime<Utc>>,
    problem: Option<Problem>,
    /// By sign-in. One that cannot be read keeps what it had.
    channels: BTreeMap<String, Channel>,
}

#[derive(Default, Clone)]
struct Channel {
    name: Option<String>,
    unread: bool,
    texts: Vec<BroadcastText>,
}

impl Seen {
    /// Every broadcast once (two sign-ins can see one channel), with the name
    /// of its channel.
    fn texts(&self) -> impl Iterator<Item = (&str, &BroadcastText)> {
        let mut ids = HashSet::new();
        self.channels
            .iter()
            .flat_map(|(label, c)| {
                let name = c.name.as_deref().unwrap_or(label);
                c.texts.iter().map(move |t| (name, t))
            })
            .filter(move |(_, t)| ids.insert(t.id.as_str()))
    }
}

impl TextCheck {
    fn seen(&self) -> Seen {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn put(&self, seen: Seen) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = seen;
    }
}

/// What a result is stored under. A new model checks every text again.
fn hash(text: &BroadcastText) -> String {
    let whole = serde_json::json!([MODEL, text.title, text.description]).to_string();
    format!("{:x}", Sha256::digest(whole))
}

/// Whether viewers see this text now or will.
fn is_current(text: &BroadcastText, now: DateTime<Utc>) -> bool {
    text.live || text.starts_at.is_some_and(|t| t > now - ABANDONED_AFTER)
}

fn take(quota: &QuotaTracker, units: u32) -> anyhow::Result<()> {
    anyhow::ensure!(
        quota.remaining() >= RESERVE + units,
        "the rest of YouTube's daily limit is left to the running broadcasts"
    );
    Ok(quota.acquire(units)?)
}

async fn read_texts(
    pool: &SqlitePool,
    quota: &QuotaTracker,
    label: &str,
) -> anyhow::Result<Vec<BroadcastText>> {
    take(quota, texts::TEXTS_UNITS)?;
    Ok(texts::broadcast_texts(pool, label).await?)
}

async fn read_name(
    pool: &SqlitePool,
    quota: &QuotaTracker,
    label: &str,
) -> anyhow::Result<Option<String>> {
    take(quota, texts::TITLE_UNITS)?;
    Ok(texts::channel_title(pool, label).await?)
}

/// The channels as they are now, `before` where YouTube does not answer.
async fn read_channels(
    pool: &SqlitePool,
    quota: &QuotaTracker,
    before: &BTreeMap<String, Channel>,
    now: DateTime<Utc>,
) -> anyhow::Result<BTreeMap<String, Channel>> {
    let ours = db::av_gate::test_broadcast_ids(pool).await?;
    let mut channels = BTreeMap::new();
    for grant in db::youtube_oauth::list_oauths(pool).await? {
        // The empty row a new database starts with.
        if grant.refresh_token.is_empty() {
            continue;
        }
        let mut channel = before.get(&grant.label).cloned().unwrap_or_default();
        match read_texts(pool, quota, &grant.label).await {
            Ok(mut texts) => {
                texts.retain(|t| is_current(t, now) && !ours.contains(&t.id));
                if channel.name.is_none() && !texts.is_empty() {
                    channel.name = read_name(pool, quota, &grant.label)
                        .await
                        .unwrap_or_else(|e| {
                            tracing::warn!(label = %grant.label, "text check: no channel name: {e:#} (#83)");
                            None
                        });
                }
                channel.texts = texts;
                channel.unread = false;
            }
            Err(e) => {
                tracing::warn!(label = %grant.label, "text check: cannot read the channel: {e:#} (#83)");
                channel.unread = true;
            }
        }
        channels.insert(grant.label, channel);
    }
    Ok(channels)
}

/// Check every text of `seen` that has no result yet; what stopped it.
async fn check_new(
    pool: &SqlitePool,
    checker: &Checker,
    key: &str,
    seen: &Seen,
) -> anyhow::Result<Option<Problem>> {
    let mut problem = None;
    let new: HashMap<String, &BroadcastText> = seen.texts().map(|(_, t)| (hash(t), t)).collect();
    for (hash, text) in new {
        if db::text_check::get_text_check(pool, &hash).await?.is_some() {
            continue;
        }
        match checker.check(key, &text.title, &text.description).await {
            Ok(mistakes) => {
                db::text_check::put_text_check(pool, &hash, &mistakes, Utc::now()).await?;
            }
            Err(e) => {
                tracing::warn!(broadcast = %text.id, "text check: not checked: {e} (#83)");
                problem = Some(e.problem);
                if e.problem.is_final() {
                    break;
                }
            }
        }
    }
    Ok(problem)
}

/// One round. Off without a key; idle while the rig is off.
async fn round(
    state: &AppState,
    checker: &Checker,
    quota: &QuotaTracker,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    let key = key(state);
    if key.is_empty() || !state.rig.is_on() {
        return Ok(());
    }
    let mut seen = state.text_check.seen();
    seen.channels = read_channels(&state.pool, quota, &seen.channels, now).await?;
    seen.problem = check_new(&state.pool, checker, &key, &seen).await?;
    seen.checked_at = Some(now);
    state.text_check.put(seen);
    db::text_check::prune_text_checks(&state.pool, now - KEEP_RESULTS).await?;
    Ok(())
}

fn key(state: &AppState) -> String {
    let config = state
        .config_live
        .read()
        .unwrap_or_else(PoisonError::into_inner);
    config.text_check.api_key.trim().to_string()
}

/// Checks the texts for as long as the service runs.
pub async fn run_text_check(state: AppState, mut shutdown: broadcast::Receiver<()>) {
    let checker = Checker::new(API_URL);
    let quota = crate::delivery_status::youtube_quota_tracker();
    let mut tick = tokio::time::interval(TICK);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = tick.tick() => {
                if let Err(e) = round(&state, &checker, quota, Utc::now()).await {
                    tracing::warn!("text check: {e:#} (#83)");
                }
            }
            _ = shutdown.recv() => break,
        }
    }
}

/// What the panel shows.
#[derive(Debug, Serialize)]
pub struct View {
    /// Whether this box checks at all.
    enabled: bool,
    checked_at: Option<DateTime<Utc>>,
    problem: Option<Problem>,
    /// The channels YouTube did not let us read.
    unread: Vec<String>,
    /// How many texts have a result.
    checked: usize,
    /// The ones with mistakes.
    broadcasts: Vec<Broadcast>,
}

#[derive(Debug, Serialize)]
struct Broadcast {
    id: String,
    channel: String,
    title: String,
    live: bool,
    mistakes: Vec<Mistake>,
}

/// `GET /api/v1/text-check`.
pub async fn get_text_check(State(state): State<AppState>) -> Result<Json<View>, StatusCode> {
    let seen = state.text_check.seen();
    let mut view = View {
        enabled: !key(&state).is_empty(),
        checked_at: seen.checked_at,
        problem: seen.problem,
        unread: seen
            .channels
            .iter()
            .filter(|(_, c)| c.unread)
            .map(|(label, c)| c.name.clone().unwrap_or_else(|| label.clone()))
            .collect(),
        checked: 0,
        broadcasts: Vec::new(),
    };
    for (channel, text) in seen.texts() {
        let Some(mistakes) = result_of(&state.pool, text).await.map_err(|e| {
            tracing::error!("text check: {e} (#83)");
            StatusCode::INTERNAL_SERVER_ERROR
        })?
        else {
            continue;
        };
        view.checked += 1;
        if !mistakes.is_empty() {
            view.broadcasts.push(Broadcast {
                id: text.id.clone(),
                channel: channel.to_string(),
                title: text.title.clone(),
                live: text.live,
                mistakes,
            });
        }
    }
    Ok(Json(view))
}

/// The mistakes of `text` the operator did not put aside; `None` = no result.
async fn result_of(
    pool: &SqlitePool,
    text: &BroadcastText,
) -> rs_core::error::Result<Option<Vec<Mistake>>> {
    match db::text_check::get_text_check(pool, &hash(text)).await? {
        Some(mistakes) => db::text_check::without_ignored(pool, mistakes)
            .await
            .map(Some),
        None => Ok(None),
    }
}

#[derive(Debug, Deserialize)]
pub struct Ignored {
    wrong: String,
}

/// `POST /api/v1/text-check/ignored`: these words are no mistake.
pub async fn ignore(State(state): State<AppState>, Json(body): Json<Ignored>) -> StatusCode {
    let wrong = body.wrong.trim();
    if wrong.is_empty() || wrong.chars().count() > MAX_IGNORED {
        return StatusCode::BAD_REQUEST;
    }
    match db::text_check::ignore_in_text_check(&state.pool, wrong).await {
        Ok(()) => {
            tracing::info!(
                wrong,
                "text check: the operator says it is no mistake (#83)"
            );
            StatusCode::NO_CONTENT
        }
        Err(e) => {
            tracing::error!("text check: {e} (#83)");
            StatusCode::INTERNAL_SERVER_ERROR
        }
    }
}

#[cfg(test)]
#[path = "text_check_tests.rs"]
mod tests;
