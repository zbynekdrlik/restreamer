//! The application that sends the program, OBS or streamer, behind one door
//! (#488). Which one it is says `broadcast.app` in the config of the house.

use std::sync::Arc;

use axum::http::{HeaderMap, StatusCode};
use rs_core::broadcast::BroadcastApp;
use rs_core::config::Config;
use rs_core::models::WsEvent;
use rs_core::rig::RigState;
use tokio::sync::{RwLock, broadcast, watch};

use crate::obs::{ObsClient, ObsState};
use crate::streamer::{NotDone, StreamerClient};

/// The header with the name of the caller, as in streamer's own API.
pub const CLIENT_HEADER: &str = "x-client";
/// restreamer's page: what a person pressed on it. streamer's settings list
/// this name among the people.
const PAGE: &str = "restreamer-page";
/// Every other caller is a tool, above all our CI. streamer lets a tool begin
/// and end a broadcast only with TEST on the air.
const TOOL: &str = "restreamer-ci";

/// The name under which a request goes on to streamer. Only the page's own
/// name makes a person of it.
pub fn caller(headers: &HeaderMap) -> &'static str {
    match headers.get(CLIENT_HEADER) {
        Some(name) if name == PAGE => PAGE,
        _ => TOOL,
    }
}

/// The client that runs, if any; a change of the config puts in another one.
pub type SharedClient = Arc<RwLock<Option<Arc<BroadcastClient>>>>;

pub enum BroadcastClient {
    Obs(ObsClient),
    Streamer(StreamerClient),
    /// Only holds a state: tests of code that reads it (#408).
    #[cfg(test)]
    Fixed(ObsState),
}

impl BroadcastClient {
    /// The client that `config` asks for: none when that is OBS and its
    /// connection is switched off.
    pub fn spawn(
        config: &Config,
        ws_tx: broadcast::Sender<WsEvent>,
        rig: watch::Receiver<RigState>,
    ) -> Option<Self> {
        match config.broadcast.app {
            BroadcastApp::Obs if !config.obs.enabled => None,
            BroadcastApp::Obs => Some(Self::Obs(ObsClient::spawn(config.obs.clone(), ws_tx, rig))),
            BroadcastApp::Streamer => Some(Self::Streamer(StreamerClient::spawn(
                &config.broadcast.streamer_url,
                ws_tx,
                rig,
            ))),
        }
    }

    pub async fn get_status(&self) -> ObsState {
        match self {
            Self::Obs(client) => client.get_status().await,
            Self::Streamer(client) => client.get_status().await,
            #[cfg(test)]
            Self::Fixed(state) => state.clone(),
        }
    }

    /// Begin or end the broadcast in the name of `by`. OBS knows no names.
    /// The error is the answer for the caller.
    pub async fn broadcast(&self, on: bool, by: &str) -> Result<(), (StatusCode, String)> {
        match self {
            Self::Obs(client) => if on {
                client.start_stream().await
            } else {
                client.stop_stream().await
            }
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e)),
            Self::Streamer(client) => client
                .broadcast(on, by)
                .await
                .map_err(|why| answer(&why, by)),
            #[cfg(test)]
            Self::Fixed(_) => Ok(()),
        }
    }
}

/// What the page shows, in Slovak, and the HTTP status for a script.
fn answer(why: &NotDone, by: &str) -> (StatusCode, String) {
    match why {
        NotDone::SwitchedOff => (
            StatusCode::CONFLICT,
            "Restreamer je práve vypnutý, preto streameru nič neposiela.".to_string(),
        ),
        NotDone::NoAnswer(_) => (
            StatusCode::BAD_GATEWAY,
            "Streamer neodpovedá. Skús to o chvíľu znova.".to_string(),
        ),
        NotDone::Refused {
            status,
            code,
            message,
        } => {
            let text = match code.as_str() {
                "people_only" => format!(
                    "Streamer to dovolí len ľuďom a meno „{by}“ medzi nimi nemá. \
                     Vysielanie ovládaj priamo v streameri."
                ),
                "in_service" => "Streamer to teraz nedovolí, lebo beží prenos.".to_string(),
                "unavailable" => {
                    "Streamer sa práve spúšťa znova. Skús to o chvíľu znova.".to_string()
                }
                "not_supported" => "Tento streamer vysielať nevie.".to_string(),
                "" => format!("Streamer to odmietol (HTTP {status})."),
                _ => format!("Streamer to odmietol: {message} ({code})."),
            };
            (
                StatusCode::from_u16(*status).unwrap_or(StatusCode::BAD_GATEWAY),
                text,
            )
        }
    }
}

#[cfg(test)]
#[path = "broadcast_app_tests.rs"]
mod tests;
