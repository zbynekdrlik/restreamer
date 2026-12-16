//! The OBS client's side of the rig on/off switch (#463): while off, the
//! client holds no obs-websocket connection (contract §3: nothing sent to the
//! rig). Kept out of `obs.rs`, which is near the 1000-line cap.

use rs_core::rig::RigState;
use tokio::sync::{mpsc, watch};
use tracing::warn;

use crate::obs::ObsCommand;

/// Wait until the switch reads on. A command that arrives meanwhile is
/// dropped (and logged): OBS is not ours to drive while off. False when the
/// client was dropped (its command channel closed) or the switch is gone.
pub(crate) async fn wait_until_on(
    rig: &mut watch::Receiver<RigState>,
    cmd_rx: &mut mpsc::Receiver<ObsCommand>,
) -> bool {
    loop {
        tokio::select! {
            on = rs_core::rig::wait_for_state(rig, RigState::On) => return on,
            cmd = cmd_rx.recv() => match cmd {
                None => return false,
                Some(cmd) => warn!("OBS command {cmd:?} ignored: the service is switched off"),
            },
        }
    }
}

#[cfg(test)]
#[path = "obs_rig_gate_tests.rs"]
mod tests;
