//! The inpoint supervision loop (#106, #368), and its side of the rig
//! on/off switch (#463). Moved out of `orchestrator.rs` (1000-line cap).

use std::sync::Arc;

use tokio::sync::{broadcast, mpsc, watch};
use tracing::{info, warn};

use rs_core::rig::RigState;
use rs_inpoint::rtmp_server::RtmpServer;

use crate::inpoint_service::InpointParams;

/// Run the RTMP inpoint server with restart support.
///
/// Each iteration first PROBES the RTMP port (#106): if it cannot bind, the
/// failure is recorded on `inpoint_state` (red dashboard banner + `/status`),
/// broadcast, audited once, and retried on a 2s→30s bind backoff — the app
/// keeps serving and the banner auto-clears when the port frees. Once bindable,
/// it runs xiu and auto-restarts on crash with exponential backoff (2s, 4s, 8s,
/// 16s, max 30s). Crash counter resets when a publisher connects. Gives up after
/// 10 consecutive crashes without any successful connection.
///
/// #463: while the rig switch reads off, nothing is bound (a stale bind error
/// is cleared: no listener is wanted). Switching off stops a running server;
/// switching on binds again. The listener's state is reported to the switch.
///
/// The loop itself runs on the caller's runtime; the RTMP server it
/// supervises (xiu sessions, hub, receiver, chunker) runs on `server_runtime`
/// (#368).
pub(crate) async fn run_inpoint_loop(p: InpointParams, server_runtime: tokio::runtime::Handle) {
    let InpointParams {
        bind,
        port,
        flv_chunk_sink,
        inpoint_state,
        ws_tx,
        mut restart_rx,
        mut shutdown_rx,
        rig,
    } = p;
    let mut rig_rx = rig.subscribe();
    let mut consecutive_crashes: u32 = 0;
    let mut last_connected = false;
    let mut bind_backoff_secs = crate::rtmp_bind::INITIAL_BIND_BACKOFF_SECS;
    const MAX_CONSECUTIVE_CRASHES: u32 = 10;

    loop {
        if *rig_rx.borrow() == RigState::Off {
            inpoint_state.clear_bind_error();
            rig.report_ingest_listening(false);
            info!("Inpoint: service switched off, the RTMP ingest is not listening");
            if !wait_until_on(&mut rig_rx, &mut restart_rx, &mut shutdown_rx).await {
                break;
            }
            info!("Inpoint: service switched on, binding the RTMP ingest");
            bind_backoff_secs = crate::rtmp_bind::INITIAL_BIND_BACKOFF_SECS;
            // Straight on to the bind (no re-check): an off that lands
            // meanwhile is the running server's `switched_off` branch.
        }
        // #106: probe the RTMP port BEFORE starting xiu. A bind conflict used
        // to be swallowed into a clean stop, leaving the dashboard blind. Now
        // the failure is recorded on `inpoint_state` (surfaced on `/status` +
        // a red banner) and broadcast, and we retry on a capped backoff instead
        // of giving up — the API + dashboard keep serving, and the banner
        // auto-clears the moment the port frees. The probe binds a socket and,
        // on failure, may spawn blocking diagnostics child processes
        // (netstat/tasklist/ss), so it runs on the blocking pool to avoid
        // stalling an async worker.
        let bindable = {
            let probe_bind = bind.clone();
            let probe_state = inpoint_state.clone();
            let probe_ws = ws_tx.clone();
            tokio::task::spawn_blocking(move || {
                crate::rtmp_bind::probe_and_record_bind(&probe_bind, port, &probe_state, &probe_ws)
            })
            .await
            .unwrap_or(false)
        };
        if !bindable {
            rig.report_ingest_listening(false);
            let backoff = bind_backoff_secs.min(crate::rtmp_bind::MAX_BIND_BACKOFF_SECS);
            warn!(
                port,
                backoff_secs = backoff,
                "RTMP port unavailable, retrying bind in {backoff}s"
            );
            let mut off_rx = rig_rx.clone();
            let (bind_wait, was_restart) = tokio::select! {
                _ = tokio::time::sleep(std::time::Duration::from_secs(backoff)) => (true, false),
                _ = shutdown_rx.recv() => {
                    info!("Inpoint shutting down while waiting for RTMP port");
                    (false, false)
                }
                msg = restart_rx.recv() => (msg.is_some(), msg.is_some()),
                // #463: an off ends the wait (the top of the loop parks).
                () = rs_core::rig::switched_off(&mut off_rx) => (true, false),
            };
            if !bind_wait {
                break;
            }
            bind_backoff_secs = crate::rtmp_bind::next_bind_backoff(bind_backoff_secs, was_restart);
            continue;
        }
        // Port is free — reset the bind backoff for the next conflict.
        bind_backoff_secs = crate::rtmp_bind::INITIAL_BIND_BACKOFF_SECS;

        let server = RtmpServer::new(&bind, port);
        let rtmp_shutdown = server.shutdown_handle();
        let flv_sink = Arc::clone(&flv_chunk_sink);
        let state = inpoint_state.clone();
        let mut handle = server_runtime.spawn(async move { server.run(flv_sink, state).await });

        info!("Inpoint RTMP server started on {bind}:{port}");
        rig.report_ingest_listening(true);

        let mut heartbeat = tokio::time::interval(std::time::Duration::from_secs(60));
        heartbeat.tick().await; // consume the immediate first tick
        let mut off_rx = rig_rx.clone();

        let restart = loop {
            tokio::select! {
                result = &mut handle => {
                    match result {
                        Ok(Ok(())) => {
                            info!("RTMP server stopped cleanly");
                            break false; // Clean stop, don't restart
                        }
                        Ok(Err(e)) => {
                            tracing::error!("RTMP server error: {e}");
                            consecutive_crashes += 1;
                        }
                        Err(e) => {
                            tracing::error!("RTMP task panicked: {e}");
                            consecutive_crashes += 1;
                        }
                    }
                    if consecutive_crashes >= MAX_CONSECUTIVE_CRASHES {
                        tracing::error!(
                            crashes = consecutive_crashes,
                            "RTMP server exceeded max consecutive crashes, giving up"
                        );
                        break false;
                    }
                    // The server is gone: say so before the backoff, so a
                    // switch-off waiting on the report is not held by it.
                    rig.report_ingest_listening(false);
                    let backoff = (1u64 << consecutive_crashes.min(4)).min(30);
                    tracing::warn!(
                        crashes = consecutive_crashes,
                        backoff_secs = backoff,
                        "RTMP server crashed, auto-restarting in {backoff}s"
                    );
                    tokio::time::sleep(std::time::Duration::from_secs(backoff)).await;
                    break true; // Restart
                }
                msg = restart_rx.recv() => {
                    if msg.is_some() {
                        info!("Inpoint restart requested");
                        let _ = rtmp_shutdown.send(());
                        let _ = handle.await;
                        break true;
                    } else {
                        break false; // channel closed
                    }
                }
                _ = shutdown_rx.recv() => {
                    info!("Inpoint shutting down");
                    let _ = rtmp_shutdown.send(());
                    let _ = handle.await;
                    break false;
                }
                // #463: off closes the listener; the top of the loop parks.
                () = rs_core::rig::switched_off(&mut off_rx) => {
                    info!("Inpoint: service switched off, stopping the RTMP server");
                    let _ = rtmp_shutdown.send(());
                    let _ = handle.await;
                    break true;
                }
                _ = heartbeat.tick() => {
                    let connected = inpoint_state.is_connected();
                    if connected && !last_connected {
                        consecutive_crashes = 0;
                        info!("RTMP publisher connected, crash counter reset");
                    }
                    last_connected = connected;
                    info!(
                        rtmp_connected = connected,
                        "Inpoint heartbeat: RTMP server alive"
                    );
                }
            }
        };
        rig.report_ingest_listening(false);

        flv_chunk_sink.flush().await;

        if !restart {
            break;
        }

        info!("Restarting inpoint RTMP server...");
    }
}

/// Park while off: wait until the switch reads on. A restart request while
/// off is ignored (nothing runs to restart). False on shutdown, a closed
/// restart channel, or a gone switch.
async fn wait_until_on(
    rig_rx: &mut watch::Receiver<RigState>,
    restart_rx: &mut mpsc::Receiver<()>,
    shutdown_rx: &mut broadcast::Receiver<()>,
) -> bool {
    loop {
        tokio::select! {
            on = rs_core::rig::wait_for_state(rig_rx, RigState::On) => return on,
            _ = shutdown_rx.recv() => {
                info!("Inpoint shutting down while switched off");
                return false;
            }
            msg = restart_rx.recv() => {
                if msg.is_none() {
                    return false;
                }
                info!("Inpoint restart requested while switched off: nothing to restart");
            }
        }
    }
}

/// The switch a caller that never switches gets: always on.
#[cfg(test)]
pub(crate) fn always_on() -> Arc<rs_core::rig::RigSwitch> {
    Arc::new(rs_core::rig::RigSwitch::new(RigState::On))
}

#[cfg(test)]
#[path = "inpoint_loop_tests.rs"]
mod tests;
