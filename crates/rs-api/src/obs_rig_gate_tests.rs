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
