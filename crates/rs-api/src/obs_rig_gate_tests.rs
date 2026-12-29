use std::time::Duration;

use super::*;

const BOUND: Duration = Duration::from_secs(5);

#[tokio::test]
async fn waits_for_on_and_drops_commands_meanwhile() {
    let (tx, mut rig) = watch::channel(RigState::Off);
    let (cmd_tx, mut cmd_rx) = mpsc::channel(4);
    cmd_tx.send(ObsCommand::StartStream).await.unwrap();
    let waiter = tokio::spawn(async move {
        let on = wait_until_on(&mut rig, &mut cmd_rx).await;
        (on, cmd_rx.try_recv().is_err())
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiter.is_finished(), "must keep waiting while off");
    tx.send_replace(RigState::On);
    let (on, drained) = tokio::time::timeout(BOUND, waiter).await.unwrap().unwrap();
    assert!(on);
    assert!(drained, "the command sent while off was consumed, not kept");
}

#[tokio::test]
async fn a_dropped_client_ends_the_wait() {
    let (_tx, mut rig) = watch::channel(RigState::Off);
    let (cmd_tx, mut cmd_rx) = mpsc::channel::<ObsCommand>(1);
    drop(cmd_tx);
    let on = tokio::time::timeout(BOUND, wait_until_on(&mut rig, &mut cmd_rx))
        .await
        .unwrap();
    assert!(!on);
}

#[tokio::test]
async fn already_on_returns_at_once() {
    let (_tx, mut rig) = watch::channel(RigState::On);
    let (_cmd_tx, mut cmd_rx) = mpsc::channel::<ObsCommand>(1);
    assert!(
        tokio::time::timeout(BOUND, wait_until_on(&mut rig, &mut cmd_rx))
            .await
            .unwrap()
    );
}

/// #463 end to end on the real client: stored off, it never dials OBS; on
/// dials; off drops the connection it holds (here a handshake that never
/// completes, so only the off can end it).
#[tokio::test]
async fn the_client_dials_only_while_on_and_hangs_up_on_off() {
    use tokio::io::AsyncReadExt;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (rig_tx, rig) = watch::channel(RigState::Off);
    let (ws_tx, _) = tokio::sync::broadcast::channel(16);
    let config = rs_core::config::ObsConfig {
        enabled: true,
        ws_url: format!("ws://127.0.0.1:{port}"),
        ws_password: String::new(),
    };
    let _client = crate::obs::ObsClient::spawn(config, ws_tx, rig);

    assert!(
        tokio::time::timeout(Duration::from_millis(300), listener.accept())
            .await
            .is_err(),
        "no dial while off"
    );
    rig_tx.send_replace(RigState::On);
    let (mut sock, _) = tokio::time::timeout(BOUND, listener.accept())
        .await
        .expect("on dials OBS")
        .unwrap();
    rig_tx.send_replace(RigState::Off);
    let mut buf = [0u8; 4096];
    let closed = tokio::time::timeout(BOUND, async {
        loop {
            match sock.read(&mut buf).await {
                Ok(0) | Err(_) => return,
                Ok(_) => {} // the HTTP upgrade request
            }
        }
    })
    .await;
    assert!(closed.is_ok(), "off hangs up the connection");
    assert!(
        tokio::time::timeout(Duration::from_millis(300), listener.accept())
            .await
            .is_err(),
        "no redial while off"
    );
}

/// A change of the settings drops the client. It must end also while OBS is
/// away, or it goes on telling every open page its own old state (#488).
#[tokio::test]
async fn a_dropped_client_ends_also_while_obs_is_away() {
    let nobody = {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        l.local_addr().unwrap()
    };
    let (_rig_tx, rig) = watch::channel(RigState::On);
    let (ws_tx, mut events) = tokio::sync::broadcast::channel(16);
    let config = rs_core::config::ObsConfig {
        enabled: true,
        ws_url: format!("ws://{nobody}"),
        ws_password: String::new(),
    };
    let client = crate::obs::ObsClient::spawn(config, ws_tx, rig);
    let first = tokio::time::timeout(BOUND, events.recv()).await.unwrap();
    assert!(first.is_ok(), "it says that OBS is away");
    drop(client);
    // The channel closes when the last one that can say something is gone.
    let gone = async { while events.recv().await.is_ok() {} };
    assert!(
        tokio::time::timeout(BOUND, gone).await.is_ok(),
        "the client still runs"
    );
}
