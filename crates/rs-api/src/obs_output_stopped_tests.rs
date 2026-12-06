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

/// Connect-time status: only "not active AND not reconnecting" is a stopped
/// output; active, reconnecting or a missing field is not.
#[tokio::test]
async fn the_connect_time_status_is_stopped_only_when_idle_and_not_reconnecting() {
    let stopped = |s: ObsState| s.stream_output_stopped();
    assert!(stopped(
        after_connect(init_status(Some(false), Some(false))).await
    ));
    assert!(!stopped(
        after_connect(init_status(Some(true), Some(false))).await
    ));
    assert!(!stopped(
        after_connect(init_status(Some(false), Some(true))).await
    ));
    assert!(!stopped(
        after_connect(init_status(Some(false), None)).await
    ));
    assert!(!stopped(
        after_connect(init_status(None, Some(false))).await
    ));
}

/// A state event wins over the connect-time status: STOPPED is stopped,
/// anything else (reconnecting, starting, started) is not.
#[test]
fn the_last_output_state_decides() {
    let with = |state: &str, idle: bool| ObsState {
        connected: true,
        output_state: Some(state.to_string()),
        stream_idle_at_connect: idle,
        ..Default::default()
    };
    assert!(with(OUTPUT_STOPPED, false).stream_output_stopped());
    assert!(!with("OBS_WEBSOCKET_OUTPUT_RECONNECTING", true).stream_output_stopped());
    assert!(!with("OBS_WEBSOCKET_OUTPUT_STARTING", true).stream_output_stopped());
    assert!(!with(OUTPUT_STARTED, true).stream_output_stopped());
}

/// A disconnected OBS knows nothing, and losing it forgets the idle status.
#[test]
fn a_disconnected_obs_is_never_stopped() {
    let mut s = ObsState {
        connected: true,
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
