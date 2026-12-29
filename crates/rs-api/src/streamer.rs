//! The connection to streamer (#488), our own application in place of the
//! stream's OBS (`zbynekdrlik/streamer`, API v1 in its `docs/API.md`).
//!
//! The state comes over its WebSocket. A command goes over HTTP instead, so
//! the button on the page gets streamer's own answer, a refusal included.

use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::{SinkExt, StreamExt};
use rs_core::broadcast::BroadcastApp;
use rs_core::models::WsEvent;
use rs_core::rig::{RigState, switched_off, wait_for_state};
use serde::Deserialize;
use tokio::net::TcpStream;
use tokio::sync::{RwLock, broadcast, watch};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message as Frame;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};
use tracing::{info, warn};

use crate::obs::ObsState;
use crate::streamer_state::{Message, Next, View};

/// The name of the connection that only listens.
const LISTENER: &str = "restreamer";
/// streamer says something every second. After so long without a word the
/// connection is dead; the same for a connect and a command without answer.
const SILENCE: Duration = Duration::from_secs(3);
/// Between two attempts. streamer is on the same computer, so there is
/// nothing to be gentle with.
const RETRY: Duration = Duration::from_secs(1);

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Why a command was not done.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NotDone {
    /// The rig switch is off (#463): nothing is sent to the rig.
    SwitchedOff,
    NoAnswer(String),
    /// streamer's own refusal: the HTTP status, the code and its text.
    Refused {
        status: u16,
        code: String,
        message: String,
    },
}

pub struct StreamerClient {
    state: Arc<RwLock<ObsState>>,
    /// `http://<host>:<port>`, without a slash at the end.
    base: String,
    http: reqwest::Client,
    rig: watch::Receiver<RigState>,
    listener: tokio::task::JoinHandle<()>,
}

impl Drop for StreamerClient {
    fn drop(&mut self) {
        self.listener.abort();
    }
}

impl StreamerClient {
    /// Listen to the streamer at `url` in the background. While `rig` reads
    /// off (#463) there is no connection to it.
    pub fn spawn(
        url: &str,
        ws_tx: broadcast::Sender<WsEvent>,
        rig: watch::Receiver<RigState>,
    ) -> Self {
        let base = url.trim_end_matches('/').to_string();
        let state = Arc::new(RwLock::new(ObsState::of(BroadcastApp::Streamer)));
        let listener = tokio::spawn(keep_listening(
            base.clone(),
            Arc::clone(&state),
            ws_tx,
            rig.clone(),
        ));
        Self {
            state,
            base,
            http: reqwest::Client::new(),
            rig,
            listener,
        }
    }

    pub async fn get_status(&self) -> ObsState {
        self.state.read().await.clone()
    }

    /// Begin or end the broadcast in the name of `by`, which decides what
    /// streamer lets it do ("PRO is for people").
    pub async fn broadcast(&self, on: bool, by: &str) -> Result<(), NotDone> {
        if *self.rig.borrow() == RigState::Off {
            warn!("streamer: broadcast on={on} by {by} not sent, the service is switched off");
            return Err(NotDone::SwitchedOff);
        }
        let done = self.ask(on, by).await;
        match &done {
            Ok(()) => info!("streamer: broadcast on={on} by {by}"),
            Err(why) => warn!("streamer: broadcast on={on} by {by} not done: {why:?}"),
        }
        done
    }

    async fn ask(&self, on: bool, by: &str) -> Result<(), NotDone> {
        let no_answer = |e: reqwest::Error| NotDone::NoAnswer(e.without_url().to_string());
        let answer = self
            .http
            .post(format!("{}/api/v1/broadcast", self.base))
            .header("x-client", by)
            .json(&serde_json::json!({ "on": on }))
            .timeout(SILENCE)
            .send()
            .await
            .map_err(no_answer)?;
        let status = answer.status();
        if status.is_success() {
            return Ok(());
        }
        let body = answer.bytes().await.map_err(no_answer)?;
        let refusal: Refusal = serde_json::from_slice(&body).unwrap_or_default();
        Err(NotDone::Refused {
            status: status.as_u16(),
            code: refusal.error.code,
            message: refusal.error.message,
        })
    }
}

/// `{"ok": false, "error": {"code": ..., "message": ...}}`
#[derive(Debug, Default, Deserialize)]
struct Refusal {
    error: Error,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct Error {
    code: String,
    message: String,
}

async fn keep_listening(
    base: String,
    state: Arc<RwLock<ObsState>>,
    ws_tx: broadcast::Sender<WsEvent>,
    mut rig: watch::Receiver<RigState>,
) {
    let url = format!("{}/api/v1/ws", base.replacen("http", "ws", 1));
    let mut said = String::new();
    loop {
        if *rig.borrow() == RigState::Off {
            info!("streamer: service switched off, not connecting until it is on");
            if !wait_for_state(&mut rig, RigState::On).await {
                return;
            }
        }
        let mut off = rig.clone();
        let why = tokio::select! {
            why = listen(&url, &state, &ws_tx) => why,
            () = switched_off(&mut off) => "the service was switched off".to_string(),
        };
        let was_connected = {
            let mut s = state.write().await;
            let was_connected = s.connected;
            if was_connected {
                s.mark_disconnected();
                let _ = ws_tx.send(s.to_ws_event());
            }
            was_connected
        };
        if is_news(&mut said, why, was_connected) {
            warn!("streamer: not connected to {url}: {said}");
        }
        tokio::time::sleep(RETRY).await;
    }
}

/// Whether the log is to say `why` there is no connection: once, not at
/// every attempt.
fn is_news(said: &mut String, why: String, was_connected: bool) -> bool {
    let is_news = was_connected || *said != why;
    *said = why;
    is_news
}

/// One connection from its beginning to its end. Returns why it ended.
async fn listen(url: &str, state: &RwLock<ObsState>, ws_tx: &broadcast::Sender<WsEvent>) -> String {
    let mut socket = match timeout(SILENCE, connect_async(url)).await {
        Ok(Ok((socket, _))) => socket,
        Ok(Err(e)) => return e.to_string(),
        Err(_) => return "no answer".to_string(),
    };
    let hello = serde_json::json!({ "type": "hello", "client": LISTENER });
    if let Err(why) = say(&mut socket, &hello).await {
        return why;
    }
    let mut view = View::default();
    loop {
        let text = match timeout(SILENCE, socket.next()).await {
            Ok(Some(Ok(Frame::Text(text)))) => text,
            // Pings are answered by the library.
            Ok(Some(Ok(_))) => continue,
            Ok(Some(Err(e))) => return e.to_string(),
            Ok(None) => return "streamer closed the connection".to_string(),
            Err(_) => return "streamer is silent".to_string(),
        };
        let message: Message = match serde_json::from_str(&text) {
            Ok(message) => message,
            Err(e) => return format!("a message cannot be read: {e}"),
        };
        match view.take(message, Instant::now(), wall_ms()) {
            Next::Nothing => {}
            Next::AskState => {
                let ask = serde_json::json!({ "type": "state" });
                if let Err(why) = say(&mut socket, &ask).await {
                    return why;
                }
            }
            Next::Changed => show(view.obs_state(), state, ws_tx).await,
        }
    }
}

async fn say(socket: &mut Socket, message: &serde_json::Value) -> Result<(), String> {
    let frame = Frame::Text(message.to_string().into());
    match timeout(SILENCE, socket.send(frame)).await {
        Ok(sent) => sent.map_err(|e| e.to_string()),
        Err(_) => Err("streamer does not read".to_string()),
    }
}

/// Hand `new` to the rest of restreamer, if it says anything new.
async fn show(new: ObsState, state: &RwLock<ObsState>, ws_tx: &broadcast::Sender<WsEvent>) {
    let mut s = state.write().await;
    if *s == new {
        return;
    }
    if let Some(line) = line(&s, &new) {
        info!("{line}");
    }
    let _ = ws_tx.send(new.to_ws_event());
    *s = new;
}

/// What the log says about the step from `old` to `new`, if it is about the
/// broadcast.
fn line(old: &ObsState, new: &ObsState) -> Option<String> {
    let is = |s: &ObsState| {
        format!(
            "streamer: connected={} broadcast wanted={:?} state={:?} deliberate stop={}",
            s.connected, s.wanted, s.output_state, s.stopped_deliberately
        )
    };
    let line = is(new);
    (line != is(old)).then_some(line)
}

fn wall_ms() -> u64 {
    chrono::Utc::now()
        .timestamp_millis()
        .try_into()
        .unwrap_or_default()
}

#[cfg(test)]
#[path = "streamer_tests.rs"]
mod tests;
