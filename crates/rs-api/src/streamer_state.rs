//! What streamer says over its WebSocket (its API v1,
//! `zbynekdrlik/streamer` `docs/API.md`) and what it means here (#488). Pure:
//! the connection is in `streamer.rs`.

use std::time::{Duration, Instant};

use rs_core::broadcast::BroadcastApp;
use serde::Deserialize;

use crate::obs::ObsState;

/// v1 only grows: unknown messages are passed over, unknown fields too, and
/// the words of a state stay text.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub(crate) enum Message {
    /// The whole state: the first message, and the answer to `{"type":"state"}`.
    State { state: Whole },
    /// The new values of the fields that are different.
    Change { rev: u64, set: Changed },
    /// Every second.
    Alive { rev: u64 },
    #[serde(other)]
    Other,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub(crate) struct Whole {
    pub rev: u64,
    pub broadcast: Broadcast,
    pub recording: Recording,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub(crate) struct Changed {
    pub broadcast: Option<Broadcast>,
    pub recording: Option<Recording>,
}

/// `on` is what was asked for, `state` what is.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Broadcast {
    pub on: bool,
    /// Who asked last. Missing: nobody yet, or streamer has forgotten it, so
    /// `on: false` without it is no wanted end.
    pub by: Option<String>,
    /// When they asked, in ms since 1970 by streamer's clock.
    pub since_ms: Option<u64>,
    pub state: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub(crate) struct Recording {
    pub state: String,
}

/// What a message means for the connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Next {
    /// The state is another one now.
    Changed,
    Nothing,
    /// Something was missed: ask for the whole state.
    AskState,
}

#[derive(Debug)]
struct Seen {
    rev: u64,
    broadcast: Broadcast,
    recording: Recording,
    /// When the broadcast was ended on purpose, if it is.
    ended_at: Option<Instant>,
}

/// streamer as one connection to it has seen it.
#[derive(Debug, Default)]
pub(crate) struct View {
    seen: Option<Seen>,
}

impl View {
    /// Take in `msg`, read at `now` (`wall_ms` by the computer's clock).
    pub fn take(&mut self, msg: Message, now: Instant, wall_ms: u64) -> Next {
        let before = self.seen.as_ref();
        let seen = match (msg, before) {
            (Message::State { state }, _) => {
                let ended_at = match before {
                    Some(seen) if seen.broadcast == state.broadcast => seen.ended_at,
                    _ => ended_at_by_clock(&state.broadcast, now, wall_ms),
                };
                Seen {
                    rev: state.rev,
                    broadcast: state.broadcast,
                    recording: state.recording,
                    ended_at,
                }
            }
            (Message::Change { rev, set }, Some(seen)) if rev == seen.rev + 1 => {
                let broadcast = set.broadcast.unwrap_or_else(|| seen.broadcast.clone());
                let ended_at = match ended_on_purpose(&broadcast) {
                    // Seen as it happened. Ending it again ends nothing.
                    true if !ended_on_purpose(&seen.broadcast) => Some(now),
                    true => seen.ended_at,
                    false => None,
                };
                Seen {
                    rev,
                    broadcast,
                    recording: set.recording.unwrap_or_else(|| seen.recording.clone()),
                    ended_at,
                }
            }
            (Message::Alive { rev }, Some(seen)) if rev == seen.rev => return Next::Nothing,
            (Message::Change { .. } | Message::Alive { .. }, _) => return Next::AskState,
            (Message::Other, _) => return Next::Nothing,
        };
        self.seen = Some(seen);
        Next::Changed
    }

    /// The state for the rest of restreamer; not connected before the first
    /// whole state.
    pub fn obs_state(&self) -> ObsState {
        let Some(seen) = &self.seen else {
            return ObsState::of(BroadcastApp::Streamer);
        };
        let b = &seen.broadcast;
        ObsState {
            connected: true,
            streaming: b.on && b.state == "live",
            recording: seen.recording.state == "writing",
            output_state: Some(b.state.clone()),
            stopped_deliberately: ended_on_purpose(b),
            stopped_at: seen.ended_at,
            wanted: Some(b.on),
            ..ObsState::of(BroadcastApp::Streamer)
        }
    }
}

/// An outage is `on` with another state than `live`, so it is no end.
fn ended_on_purpose(b: &Broadcast) -> bool {
    !b.on && b.by.is_some()
}

/// When a broadcast that had ended before we looked was ended on purpose: as
/// long ago as the clock says. `None` when streamer does not say when.
fn ended_at_by_clock(b: &Broadcast, now: Instant, wall_ms: u64) -> Option<Instant> {
    let since_ms = b.since_ms.filter(|_| ended_on_purpose(b))?;
    now.checked_sub(Duration::from_millis(wall_ms.saturating_sub(since_ms)))
}

#[cfg(test)]
#[path = "streamer_state_tests.rs"]
mod tests;
