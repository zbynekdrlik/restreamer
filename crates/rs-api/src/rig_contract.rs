//! dcontroller's rig-service contract, version 2 (#463,
//! `zbynekdrlik/dcontroller` `docs/rig-service-contract.md`):
//!
//! - `GET /api/status`: `{app, version, run_id, health, problems, contract: 2,
//!   machine?, state, switchable: true}`. `health`/`problems` are judged from
//!   the signals `/api/v1/status` already carries (no new probes).
//! - `PUT /api/state {"state": "on"|"off"}`: 202 + the status read back after
//!   the change; 400 `{"error"}` when refused; 409 while another change runs.
//!
//! The switch itself is `rs_core::rig::RigSwitch`; what off means is
//! documented there. Both routes sit behind the access gate like every other
//! route, and on top of it are LAN-only: a tunneled request is refused (403
//! `lan_only`) even with a valid Cloudflare Access assertion. dcontroller
//! sits on the rig LAN.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use axum::Json;
use axum::extract::{ConnectInfo, Request, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};

use rs_core::broadcast::BroadcastApp;
use rs_core::db::rig_state;
use rs_core::models::{ServiceStatus, StreamingEvent};
use rs_core::rig::{OffRefused, RigMachine, RigState};

use crate::state::AppState;

/// The contract version this service speaks.
pub const CONTRACT_VERSION: u32 = 2;
/// `app` in the status.
pub const APP: &str = "restreamer";
/// How long `PUT /api/state` waits for the ingest to apply a change before
/// it reads the status back anyway. Binding or closing the listener takes
/// milliseconds; this only bounds a wedged ingest loop.
const APPLY_WAIT: Duration = Duration::from_secs(5);
/// A `{"state": "..."}` body is a few bytes.
const MAX_BODY: usize = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Health {
    Ok,
    Warn,
    Bad,
}

/// The contract status (§1-§3).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ContractStatus {
    pub app: &'static str,
    pub version: &'static str,
    pub run_id: String,
    pub health: Health,
    pub problems: Vec<String>,
    pub contract: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub machine: Option<RigMachine>,
    pub state: RigState,
    pub switchable: bool,
    /// Service field: whether the RTMP ingest listener is open, as the
    /// ingest loop last reported it (absent when no ingest runs).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ingest_listening: Option<bool>,
    /// Service field (#473): a real event (not `E2E-`) receives or delivers.
    pub event_live: bool,
    /// Service fields (#473): the outputs of the stream's OBS, or of
    /// streamer (#488), as restreamer last read them (absent without a
    /// connection).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub obs_streaming: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub obs_recording: Option<bool>,
}

/// What restreamer knows about the application that sends the program: the
/// stream's OBS (#473) or streamer (#488).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ObsFacts {
    pub app: BroadcastApp,
    pub connected: bool,
    pub streaming: bool,
    pub recording: bool,
    pub stopped_deliberately: bool,
}

impl ObsFacts {
    /// The application in a problem's text.
    fn name(&self) -> &'static str {
        match self.app {
            BroadcastApp::Obs => "stream OBS",
            BroadcastApp::Streamer => "streamer",
        }
    }
}

/// The event whose program must be on air: receiving or delivering, and
/// not a CI test event (`E2E-`, which never records).
pub fn live_event(event: Option<&StreamingEvent>) -> Option<&StreamingEvent> {
    event.filter(|e| {
        (e.receiving_activated || e.delivering_activated)
            && !rs_core::notify::is_e2e_event_name(&e.name)
    })
}

/// #473 (dcontroller#294): during an event the stream PC must be streaming
/// AND recording. streamer records by a rule of its own, not from the
/// beginning of a broadcast to its end, and says itself when it cannot
/// (#488). Each miss is a `bad` problem naming the event; outside an
/// event nothing is judged. `obs` is `None` when restreamer has no OBS
/// client.
pub fn judge_event(event: Option<&StreamingEvent>, obs: Option<&ObsFacts>) -> Vec<String> {
    let Some(event) = live_event(event) else {
        return vec![];
    };
    let name = &event.name;
    let Some(obs) = obs else {
        return vec![format!(
            "event \"{name}\": restreamer has no OBS connection configured, so it cannot check streaming and recording"
        )];
    };
    let app = obs.name();
    if !obs.connected {
        return vec![format!("event \"{name}\": {app} does not answer")];
    }
    let mut problems = Vec::new();
    if !obs.streaming {
        let why = if obs.stopped_deliberately {
            " (stopped on purpose)"
        } else {
            ""
        };
        problems.push(format!("event \"{name}\": {app} is not streaming{why}"));
    }
    if !obs.recording && obs.app == BroadcastApp::Obs {
        problems.push(format!("event \"{name}\": {app} is not recording"));
    }
    problems
}

/// How long the received byte count may stand still. A chunk is written
/// every 2 s, so this is ten missed ones.
const STANDSTILL: Duration = Duration::from_secs(20);

/// Whether the program of the live event still arrives (#473): OBS can say
/// it streams while nothing comes out of it. Compares the event's received
/// bytes between two status reads, so it needs no poller of its own.
#[derive(Debug, Default)]
pub struct ArrivalWatch {
    /// The event, its byte count, and when that count was first seen.
    seen: Option<(i64, i64, Instant)>,
}

impl ArrivalWatch {
    /// The problem to report, if the count stood still for [`STANDSTILL`].
    pub fn judge(
        &mut self,
        event: Option<&StreamingEvent>,
        obs: Option<&ObsFacts>,
        now: Instant,
    ) -> Option<String> {
        let sending = obs.filter(|o| o.connected && o.streaming);
        let event = live_event(event).filter(|e| e.receiving_activated);
        let (Some(event), Some(obs)) = (event, sending) else {
            self.seen = None;
            return None;
        };
        let since = match self.seen {
            Some((id, bytes, at)) if (id, bytes) == (event.id, event.received_bytes) => at,
            _ => {
                self.seen = Some((event.id, event.received_bytes, now));
                now
            }
        };
        let still = now.duration_since(since);
        (still >= STANDSTILL).then(|| {
            format!(
                "event \"{}\": {} says it streams, but nothing has arrived for {} s",
                event.name,
                obs.name(),
                still.as_secs()
            )
        })
    }
}

/// Judge health from what `/api/v1/status` already reports, one plain line
/// per problem. `extra` are problems found outside it (the machine file).
pub fn judge(status: &ServiceStatus, extra: &[String]) -> (Health, Vec<String>) {
    let mut found: Vec<(Health, String)> = Vec::new();
    if let Some(err) = status.inpoint.details["rtmp_bind_error"].as_str() {
        found.push((Health::Bad, format!("RTMP ingest cannot listen: {err}")));
    }
    match status.disk_pressure.as_str() {
        "critical" => found.push((Health::Bad, "chunk disk is critically full".into())),
        "warn" => found.push((Health::Warn, "chunk disk is filling up".into())),
        _ => {}
    }
    match status.endpoint.state.as_str() {
        "attention" => found.push((Health::Bad, "a delivery endpoint needs attention".into())),
        "recovering" => found.push((Health::Warn, "a delivery endpoint is recovering".into())),
        "degraded" => found.push((Health::Warn, "not every delivery endpoint is live".into())),
        _ => {}
    }
    if status.vps_orphan_count > 0 {
        found.push((
            Health::Warn,
            format!(
                "{} orphaned delivery VPS still billing",
                status.vps_orphan_count
            ),
        ));
    }
    if let Some(problem) = status.tls.as_ref().and_then(|t| t.problem.as_deref()) {
        found.push((Health::Warn, format!("HTTPS: {problem}")));
    }
    for p in extra {
        found.push((Health::Warn, p.clone()));
    }
    let health = found.iter().map(|(h, _)| *h).max().unwrap_or(Health::Ok);
    (health, found.into_iter().map(|(_, p)| p).collect())
}

/// Build the contract status now.
pub(crate) async fn contract_status(state: &AppState) -> Result<ContractStatus, StatusCode> {
    let status = crate::handlers::service_status(state).await?;
    let configured = state
        .config_live
        .read()
        .map(|c| c.rig.machine.clone())
        .unwrap_or_else(|p| p.into_inner().rig.machine.clone());
    let file = state.machine_file.clone();
    // A file read: off the async workers.
    let resolved = tokio::task::spawn_blocking(move || {
        rs_core::rig::resolve_machine(&file, configured.as_ref())
    })
    .await
    .map_err(|e| {
        tracing::error!("rig contract: machine resolution task failed: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    if let Some(p) = &resolved.problem {
        tracing::warn!("rig contract: {p}; using the configured machine");
    }
    let extra: Vec<String> = resolved.problem.into_iter().collect();
    let (mut health, mut problems) = judge(&status, &extra);
    // #473: the stream PC's own job during an event.
    let obs = match state.broadcast_client.read().await.as_ref() {
        Some(client) => {
            let s = client.get_status().await;
            Some(ObsFacts {
                app: s.app,
                connected: s.connected,
                streaming: s.streaming,
                recording: s.recording,
                stopped_deliberately: s.stopped_deliberately,
            })
        }
        None => None,
    };
    let mut event_problems = judge_event(status.streaming_event.as_ref(), obs.as_ref());
    event_problems.extend(
        state
            .arrival
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .judge(
                status.streaming_event.as_ref(),
                obs.as_ref(),
                Instant::now(),
            ),
    );
    if !event_problems.is_empty() {
        health = Health::Bad;
        problems.extend(event_problems);
    }
    let event_live = live_event(status.streaming_event.as_ref()).is_some();
    Ok(ContractStatus {
        app: APP,
        version: env!("CARGO_PKG_VERSION"),
        run_id: state.run_id.clone(),
        health,
        problems,
        contract: CONTRACT_VERSION,
        machine: resolved.machine,
        state: state.rig.state(),
        switchable: true,
        ingest_listening: state.rig.ingest_listening(),
        event_live,
        obs_streaming: obs.filter(|o| o.connected).map(|o| o.streaming),
        obs_recording: obs.filter(|o| o.connected).map(|o| o.recording),
    })
}

/// `GET /api/status`.
pub async fn get_status(State(state): State<AppState>, req: Request) -> Response {
    let caller = Caller::of(&req);
    if !caller.lan {
        return lan_only(&caller);
    }
    match contract_status(&state).await {
        Ok(s) => Json(s).into_response(),
        Err(code) => error(code, "status unavailable"),
    }
}

#[derive(Debug, Deserialize)]
struct StateRequest {
    state: String,
}

/// Who asked (contract §5): the peer address and the `User-Agent`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Caller {
    remote_addr: String,
    user_agent: String,
    /// The access gate's origin class is `Local` (the box or the LAN, never
    /// through the tunnel).
    lan: bool,
}

impl Caller {
    fn of(req: &Request) -> Self {
        let peer = req
            .extensions()
            .get::<ConnectInfo<SocketAddr>>()
            .map(|ci| ci.0);
        Self {
            remote_addr: peer.map_or_else(|| "unknown".to_string(), |p| p.to_string()),
            lan: crate::access::classify(peer.as_ref(), req.headers())
                == crate::access::Origin::Local,
            user_agent: req
                .headers()
                .get(header::USER_AGENT)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("-")
                .to_string(),
        }
    }
}

/// The refusal of a request from outside the LAN.
fn lan_only(caller: &Caller) -> Response {
    tracing::warn!(
        "rig contract: refused a request from outside the LAN ({}, {})",
        caller.remote_addr,
        caller.user_agent
    );
    error(StatusCode::FORBIDDEN, "lan_only")
}

fn error(code: StatusCode, msg: impl Into<String>) -> Response {
    (code, Json(serde_json::json!({ "error": msg.into() }))).into_response()
}

/// The words the body may carry.
fn parse_state(body: &[u8]) -> Result<RigState, String> {
    let req: StateRequest = serde_json::from_slice(body)
        .map_err(|e| format!("body must be {{\"state\": \"on\"|\"off\"}}: {e}"))?;
    RigState::parse(&req.state)
        .ok_or_else(|| format!("state must be \"on\" or \"off\", got {:?}", req.state))
}

/// `PUT /api/state`.
pub async fn put_state(State(state): State<AppState>, req: Request) -> Response {
    let caller = Caller::of(&req);
    if !caller.lan {
        return lan_only(&caller);
    }
    let body = match axum::body::to_bytes(req.into_body(), MAX_BODY).await {
        Ok(b) => b,
        Err(e) => return error(StatusCode::BAD_REQUEST, format!("body unreadable: {e}")),
    };
    let want = match parse_state(&body) {
        Ok(s) => s,
        Err(msg) => {
            tracing::warn!(
                "rig state: refused a malformed request from {} ({}): {msg}",
                caller.remote_addr,
                caller.user_agent
            );
            return error(StatusCode::BAD_REQUEST, msg);
        }
    };
    let Some(change) = state.rig.try_begin_change() else {
        tracing::warn!(
            "rig state: {} from {} ({}) refused: another change is running",
            want.as_str(),
            caller.remote_addr,
            caller.user_agent
        );
        return error(StatusCode::CONFLICT, "another state change is running");
    };
    // The change runs in its own task, which holds the change slot: a client
    // that drops the request cannot cancel it between the DB write and the
    // publish (the next boot would come up in the other state), and no second
    // change can start while it still runs.
    let task = tokio::spawn(apply(state.clone(), caller, want, change));
    match task.await {
        Ok(Ok(())) => {}
        Ok(Err((code, why))) => return error(code, why),
        Err(e) => {
            tracing::error!("rig state: the change task failed: {e}");
            return error(StatusCode::INTERNAL_SERVER_ERROR, "the state change failed");
        }
    }
    match contract_status(&state).await {
        Ok(s) => (StatusCode::ACCEPTED, Json(s)).into_response(),
        Err(code) => error(code, "status read-back failed"),
    }
}

/// Apply `want`, log and audit it when it changed something, then wait for
/// the ingest to follow. `_change` is the change slot, held to the end.
async fn apply(
    state: AppState,
    caller: Caller,
    want: RigState,
    _change: tokio::sync::OwnedMutexGuard<()>,
) -> Result<(), Refusal> {
    let before = match want {
        RigState::Off => switch_off(&state, &caller).await?,
        RigState::On => switch_on(&state).await?,
    };
    if before == want {
        tracing::info!(
            "rig state: already {} (request from {} ({}))",
            want.as_str(),
            caller.remote_addr,
            caller.user_agent
        );
    } else {
        record_change(&state, &caller, before, want);
    }
    let listening = want == RigState::On;
    let followed = state.rig.wait_ingest(listening, APPLY_WAIT).await;
    if let Some(w) = not_followed(followed, listening) {
        tracing::warn!("{w}");
    }
    Ok(())
}

/// The warning for an ingest that did not report the listener `listening`
/// within [`APPLY_WAIT`]; `None` when it did (`followed`).
fn not_followed(followed: bool, listening: bool) -> Option<String> {
    if followed {
        return None;
    }
    let what = if listening { "open" } else { "closed" };
    Some(format!(
        "rig state: the ingest did not report the listener {what} within {APPLY_WAIT:?}"
    ))
}

/// A refused change: the status and the `error` text the client gets.
type Refusal = (StatusCode, String);

/// Persist then publish an off, unless a live event or a running delivery
/// start would be cut. Returns the state before.
async fn switch_off(state: &AppState, caller: &Caller) -> Result<RigState, Refusal> {
    let refuse = |why: String| {
        tracing::warn!(
            "rig state: off from {} ({}) refused: {why}",
            caller.remote_addr,
            caller.user_agent
        );
        (StatusCode::BAD_REQUEST, why)
    };
    let pending = match state.rig.begin_off() {
        Ok(p) => p,
        Err(OffRefused::DeliveryStarting) => {
            return Err(refuse(
                "a delivery is starting; switching off now would cut it".into(),
            ));
        }
    };
    match rig_state::live_event(&state.pool).await {
        Ok(None) => {}
        Ok(Some(ev)) => {
            let what = match (ev.receiving, ev.delivering) {
                (_, true) => "delivering",
                _ => "receiving",
            };
            return Err(refuse(format!(
                "event \"{}\" is {what}; stop it first, switching off would cut a live stream",
                ev.name
            )));
        }
        Err(e) => {
            tracing::error!("rig state: live-event check failed: {e}");
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                "the live-event check failed".into(),
            ));
        }
    }
    if let Err(e) = rig_state::set_rig_state(&state.pool, RigState::Off).await {
        tracing::error!("rig state: storing off failed: {e}");
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            "storing the state failed".into(),
        ));
    }
    Ok(pending.commit())
}

/// Persist then publish an on. Returns the state before.
async fn switch_on(state: &AppState) -> Result<RigState, Refusal> {
    if let Err(e) = rig_state::set_rig_state(&state.pool, RigState::On).await {
        tracing::error!("rig state: storing on failed: {e}");
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            "storing the state failed".into(),
        ));
    }
    Ok(state.rig.switch_on())
}

/// Contract §5: the log line and the audit row of an applied change.
fn record_change(state: &AppState, caller: &Caller, before: RigState, after: RigState) {
    tracing::info!(
        "rig state: {} -> {} by {} ({})",
        before.as_str(),
        after.as_str(),
        caller.remote_addr,
        caller.user_agent
    );
    rs_core::audit::record(
        &state.audit_tx,
        rs_core::audit::AuditRow {
            severity: rs_core::audit::Severity::Info,
            source: rs_core::audit::Source::Operator,
            event_id: None,
            instance_id: None,
            endpoint: None,
            action: rs_core::audit::Action::RigStateChanged,
            detail: serde_json::json!({
                "before": before.as_str(),
                "after": after.as_str(),
                "remote_addr": caller.remote_addr,
                "user_agent": caller.user_agent,
            }),
            ts_override: None,
        },
    );
}

#[cfg(test)]
#[path = "rig_contract_tests.rs"]
mod tests;
