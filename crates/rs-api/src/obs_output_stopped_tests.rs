//! #446: `ObsState::stream_output_stopped`, the OBS fact the upgrade
//! adoption of the source-end watch waits for.

use super::*;

fn init_status(active: Option<bool>, reconnecting: Option<bool>) -> serde_json::Value {
    let mut data = serde_json::json!({});
    if let Some(a) = active {
        data["outputActive"] = a.into();
    }
    if let Some(r) = reconnecting {
        data["outputReconnecting"] = r.into();
    }
    serde_json::json!({
        "op": 7,
        "d": { "requestId": "init-stream-status", "responseData": data }
    })
}

async fn after_connect(msg: serde_json::Value) -> ObsState {
    let state = Arc::new(RwLock::new(ObsState {
        connected: true,
        ..Default::default()
    }));
    let (ws_tx, _) = broadcast::channel(16);
    handle_obs_message(&msg, &state, &ws_tx).await;
    state.read().await.clone()
}

/// Connect-time status never counts (#446 review): OBS that gave up
/// reconnecting before the restart reports "not active, not reconnecting"
/// exactly like a deliberate stop, so it cannot tell an outage apart. No
/// connect-time status is a stopped output.
#[tokio::test]
async fn the_connect_time_status_is_never_a_stopped_output() {
    let stopped = |s: ObsState| s.stream_output_stopped();
    for (active, reconnecting) in [
        (Some(false), Some(false)),
        (Some(true), Some(false)),
        (Some(false), Some(true)),
        (Some(false), None),
        (None, Some(false)),
    ] {
        assert!(!stopped(
            after_connect(init_status(active, reconnecting)).await
        ));
    }
}

/// Only a STOPPED reached through STOPPING (the operator's Stop, #408
/// `stopped_deliberately`) is a stopped output. STOPPED straight from
/// RECONNECTING or STARTED is an outage (reconnects given up, encoder
/// failure) and must never start the auto-stop window.
#[test]
fn only_a_deliberate_stopped_counts() {
    let with = |state: &str, deliberate: bool| ObsState {
        connected: true,
        output_state: Some(state.to_string()),
        stopped_deliberately: deliberate,
        ..Default::default()
    };
    assert!(with(OUTPUT_STOPPED, true).stream_output_stopped());
    assert!(!with(OUTPUT_STOPPED, false).stream_output_stopped());
    assert!(!with("OBS_WEBSOCKET_OUTPUT_RECONNECTING", false).stream_output_stopped());
    assert!(!with("OBS_WEBSOCKET_OUTPUT_STARTING", false).stream_output_stopped());
    assert!(!with(OUTPUT_STARTED, false).stream_output_stopped());
}

/// The real sequence of a given-up reconnect: STARTED -> RECONNECTING ->
/// STOPPED is not a stopped output.
#[test]
fn a_given_up_reconnect_is_not_a_stopped_output() {
    let mut s = ObsState {
        connected: true,
        ..Default::default()
    };
    let now = std::time::Instant::now();
    s.set_output_state(Some(OUTPUT_STARTED), now);
    s.set_output_state(Some("OBS_WEBSOCKET_OUTPUT_RECONNECTING"), now);
    s.set_output_state(Some(OUTPUT_STOPPED), now);
    assert!(!s.stream_output_stopped());
}

/// A disconnected OBS knows nothing, and losing it forgets the idle status.
#[test]
fn a_disconnected_obs_is_never_stopped() {
    let mut s = ObsState {
        connected: true,
        output_state: Some(OUTPUT_STOPPED.to_string()),
        stopped_deliberately: true,
        stream_idle_at_connect: true,
        ..Default::default()
    };
    assert!(s.stream_output_stopped());
    s.mark_disconnected();
    assert!(!s.stream_idle_at_connect);
    s.connected = true;
    assert!(!s.stream_output_stopped());
    let gone = ObsState {
        connected: false,
        output_state: Some(OUTPUT_STOPPED.to_string()),
        ..Default::default()
    };
    assert!(!gone.stream_output_stopped());
}
