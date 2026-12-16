//! Rig-service contract v2 (#463, dcontroller's `docs/rig-service-contract.md`
//! §2 and §3): the machine this service runs on, and its own on/off.
//!
//! # On/off
//!
//! [`RigSwitch`] is the one source of truth for the state, one per process
//! (it lives in the API's `AppState`). Off means: the RTMP ingest listener is
//! closed, no delivery VPS starts, no event is activated, and the background
//! pollers that talk to the network or to OBS stay idle. The API and the
//! dashboard stay up. The orphan-VPS reaper keeps running: it is Hetzner cost
//! safety, not rig traffic, and a teardown that failed before the off must
//! still be reaped.
//!
//! - The ingest loop (rs-runtime) and the pollers follow the state through a
//!   `tokio::sync::watch` ([`RigSwitch::subscribe`]).
//! - A delivery start or an event activation holds a [`StartGuard`] for its
//!   whole run ([`RigSwitch::begin_delivery_start`], refused while off), and
//!   switching off is refused while one is held. Switching off is two-phase
//!   ([`RigSwitch::begin_off`] then [`OffPending::commit`]): the pending off
//!   already refuses new starts but is not published yet, so the caller can
//!   check that no event is live and drop it (nothing changed, the ingest
//!   never saw an off) when one is. Both run under one mutex, so a start that
//!   already passed its check can never land after the switch went off.
//! - One change at a time: [`RigSwitch::try_begin_change`] is the contract's
//!   409 ("nothing queues").
//! - The ingest loop reports whether its listener is open
//!   ([`RigSwitch::report_ingest_listening`]), so the API can wait until a
//!   change is applied before it reads the status back.
//!
//! The state survives a restart: the API persists it (`db::rig_state`) and
//! the runtime loads it before it builds the switch, so nothing that follows
//! the switch (the OBS client, the ingest) ever acts on a stale on.
//!
//! # The machine
//!
//! [`resolve_machine`]: `/etc/mediabox/machine.json` (written by mediabox on
//! the boxes it sets up) wins, then the config's `rig.machine`, else none.
//! The name is never derived from the hostname (contract §2).

use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::watch;

/// The machine identity file mediabox writes (camera-box#1602).
pub const MACHINE_FILE: &str = "/etc/mediabox/machine.json";

/// The service's function state (contract §3). Not its process state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RigState {
    On,
    Off,
}

impl RigState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::On => "on",
            Self::Off => "off",
        }
    }

    /// `"on"` / `"off"`, exactly. Anything else is `None`.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "on" => Some(Self::On),
            "off" => Some(Self::Off),
            _ => None,
        }
    }
}

/// The machine a service runs on (contract §2): its rig name and every IPv4
/// address it has on the rig's networks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RigMachine {
    pub name: String,
    #[serde(default)]
    pub addresses: Vec<String>,
}

/// `config.rig`: where the machine comes from on a box mediabox did not set
/// up. No credential in here (a name and addresses).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RigConfig {
    #[serde(default)]
    pub machine: Option<RigMachine>,
}

/// `machine.json` as mediabox writes it: `{name, venue, addresses}`. Only
/// `name` and `addresses` are part of the contract's `machine`.
#[derive(Debug, Deserialize)]
struct MachineFile {
    name: String,
    #[serde(default)]
    addresses: Vec<String>,
}

/// Where the machine came from, and a problem to report when the file was
/// there but could not be used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedMachine {
    pub machine: Option<RigMachine>,
    /// `Some` when the identity file exists but is unreadable or invalid;
    /// the status reports it as a `warn` problem.
    pub problem: Option<String>,
}

/// The machine, in the contract's source order: the identity file at
/// `file`, then `configured`, else none. A file that exists but cannot be
/// used falls back to the config and is reported as a problem.
pub fn resolve_machine(file: &Path, configured: Option<&RigMachine>) -> ResolvedMachine {
    let fallback = |problem: Option<String>| ResolvedMachine {
        machine: configured.cloned(),
        problem,
    };
    let raw = match std::fs::read(file) {
        Ok(raw) => raw,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return fallback(None),
        Err(e) => {
            return fallback(Some(format!("{} unreadable: {e}", file.display())));
        }
    };
    match serde_json::from_slice::<MachineFile>(&raw) {
        Ok(m) if !m.name.trim().is_empty() => ResolvedMachine {
            machine: Some(RigMachine {
                name: m.name,
                addresses: m.addresses,
            }),
            problem: None,
        },
        Ok(_) => fallback(Some(format!("{} has an empty name", file.display()))),
        Err(e) => fallback(Some(format!("{} is not valid: {e}", file.display()))),
    }
}

/// Why switching off was refused by the switch itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OffRefused {
    /// A delivery start is running; switching off now would strand it.
    DeliveryStarting,
}

/// Why a delivery start was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServiceOff;

impl std::fmt::Display for ServiceOff {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the service is switched off (PUT /api/state on)")
    }
}

impl std::error::Error for ServiceOff {}

#[derive(Debug)]
struct Inner {
    state: RigState,
    starts_in_flight: u32,
    /// An off is being checked ([`OffPending`]): starts are refused.
    off_pending: bool,
}

/// The on/off switch. See the module docs.
#[derive(Debug)]
pub struct RigSwitch {
    inner: Mutex<Inner>,
    state_tx: watch::Sender<RigState>,
    /// `None` until an ingest loop reports; then whether its listener is open.
    listening_tx: watch::Sender<Option<bool>>,
    change: Arc<tokio::sync::Mutex<()>>,
}

impl RigSwitch {
    pub fn new(state: RigState) -> Self {
        Self {
            inner: Mutex::new(Inner {
                state,
                starts_in_flight: 0,
                off_pending: false,
            }),
            state_tx: watch::Sender::new(state),
            listening_tx: watch::Sender::new(None),
            change: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn state(&self) -> RigState {
        self.lock().state
    }

    pub fn is_on(&self) -> bool {
        self.state() == RigState::On
    }

    /// Follow the state (the ingest loop, the pollers).
    pub fn subscribe(&self) -> watch::Receiver<RigState> {
        self.state_tx.subscribe()
    }

    /// Start switching off, unless a delivery start is running. Until the
    /// returned [`OffPending`] is committed nothing is published; new
    /// delivery starts are refused meanwhile. Dropping it uncommitted
    /// abandons the off.
    pub fn begin_off(&self) -> Result<OffPending<'_>, OffRefused> {
        let mut inner = self.lock();
        if inner.starts_in_flight > 0 {
            return Err(OffRefused::DeliveryStarting);
        }
        inner.off_pending = true;
        Ok(OffPending {
            switch: self,
            done: false,
        })
    }

    /// Switch on. Returns the state before.
    pub fn switch_on(&self) -> RigState {
        let mut inner = self.lock();
        let before = inner.state;
        inner.state = RigState::On;
        self.state_tx.send_replace(RigState::On);
        before
    }

    /// A delivery start: refused while off; the guard keeps the switch from
    /// going off until it drops.
    pub fn begin_delivery_start(self: &Arc<Self>) -> Result<StartGuard, ServiceOff> {
        let mut inner = self.lock();
        if inner.state == RigState::Off || inner.off_pending {
            return Err(ServiceOff);
        }
        inner.starts_in_flight += 1;
        Ok(StartGuard {
            switch: Arc::clone(self),
        })
    }

    /// The one change in progress; `None` while another runs (409).
    pub fn try_begin_change(&self) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        Arc::clone(&self.change).try_lock_owned().ok()
    }

    /// The ingest loop's report: its RTMP listener is open (`true`) or
    /// closed (`false`).
    pub fn report_ingest_listening(&self, listening: bool) {
        self.listening_tx.send_replace(Some(listening));
    }

    /// The ingest listener as last reported; `None` when no ingest loop runs
    /// in this process (API tests).
    pub fn ingest_listening(&self) -> Option<bool> {
        *self.listening_tx.borrow()
    }

    /// Wait until the ingest reports `listening`, at most `limit`. True when
    /// it did, or when no ingest loop runs in this process.
    pub async fn wait_ingest(&self, listening: bool, limit: Duration) -> bool {
        let mut rx = self.listening_tx.subscribe();
        let reached =
            tokio::time::timeout(limit, rx.wait_for(|v| v.is_none() || *v == Some(listening)))
                .await;
        matches!(reached, Ok(Ok(_)))
    }

    #[cfg(test)]
    fn starts_in_flight(&self) -> u32 {
        self.lock().starts_in_flight
    }
}

/// An off being checked (see [`RigSwitch::begin_off`]).
#[derive(Debug)]
pub struct OffPending<'a> {
    switch: &'a RigSwitch,
    done: bool,
}

impl OffPending<'_> {
    /// Switch off and publish it. Returns the state before.
    pub fn commit(mut self) -> RigState {
        self.done = true;
        let mut inner = self.switch.lock();
        let before = inner.state;
        inner.state = RigState::Off;
        inner.off_pending = false;
        self.switch.state_tx.send_replace(RigState::Off);
        before
    }
}

impl Drop for OffPending<'_> {
    fn drop(&mut self) {
        if !self.done {
            self.switch.lock().off_pending = false;
        }
    }
}

/// Held by a running delivery start (see [`RigSwitch::begin_delivery_start`]).
#[derive(Debug)]
pub struct StartGuard {
    switch: Arc<RigSwitch>,
}

impl Drop for StartGuard {
    fn drop(&mut self) {
        let mut inner = self.switch.lock();
        inner.starts_in_flight = inner.starts_in_flight.saturating_sub(1);
    }
}

/// Wait until `rx` reads `want`. False when the switch is gone.
pub async fn wait_for_state(rx: &mut watch::Receiver<RigState>, want: RigState) -> bool {
    rx.wait_for(|s| *s == want).await.is_ok()
}

/// Resolves when `rx` reads off; never when the switch is gone (a gone
/// switch never switched anything off). For a `select!` branch next to the
/// work that off must stop.
pub async fn switched_off(rx: &mut watch::Receiver<RigState>) {
    if !wait_for_state(rx, RigState::Off).await {
        std::future::pending::<()>().await;
    }
}

#[cfg(test)]
#[path = "rig_tests.rs"]
mod tests;
