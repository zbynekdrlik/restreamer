use std::time::Duration;

use rs_core::models::InpointState;
use rs_core::rig::RigSwitch;
use rs_inpoint::flv_chunker::FlvChunkSink;

use super::*;

async fn eventually(what: &str, mut ok: impl AsyncFnMut() -> bool) {
    for _ in 0..500 {
        if ok().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("timed out after 10 s waiting until {what}");
}

async fn listens(port: u16) -> bool {
    tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .is_ok()
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// A loop on `port` with a null chunker, the given switch, and the senders
/// that drive it (keep the restart sender alive: the loop ends when that
/// channel closes).
struct Loop {
    task: tokio::task::JoinHandle<()>,
    inpoint_state: InpointState,
    restart_tx: mpsc::Sender<()>,
    shutdown_tx: broadcast::Sender<()>,
}

fn start(port: u16, rig: Arc<RigSwitch>) -> Loop {
    let inpoint_state = InpointState::new();
    let (ws_tx, _ws_rx) = broadcast::channel(16);
    let (restart_tx, restart_rx) = mpsc::channel(4);
    let (shutdown_tx, shutdown_rx) = broadcast::channel(1);
    let task = tokio::spawn(run_inpoint_loop(
        InpointParams {
            bind: "127.0.0.1".into(),
            port,
            flv_chunk_sink: Arc::new(FlvChunkSink::new_null()),
            inpoint_state: inpoint_state.clone(),
            ws_tx,
            restart_rx,
            shutdown_rx,
            rig,
        },
        tokio::runtime::Handle::current(),
    ));
    Loop {
        task,
        inpoint_state,
        restart_tx,
        shutdown_tx,
    }
}

impl Loop {
    async fn shut_down(self) {
        self.shutdown_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), self.task)
            .await
            .expect("shutdown ends the inpoint loop")
            .expect("the inpoint loop must not panic");
    }
}

/// #106 end to end. While another socket holds the RTMP port, the inpoint
/// loop records the bind error and keeps waiting: a conflict never ends it.
/// A restart request re-probes at once, and once the port is free the RTMP
/// server really listens on it. Shutdown then ends the loop.
#[tokio::test]
async fn inpoint_loop_waits_out_a_port_conflict_then_serves_rtmp() {
    let hog = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = hog.local_addr().unwrap().port();
    let rig = always_on();
    let l = start(port, Arc::clone(&rig));

    eventually("the bind conflict is recorded", async || {
        l.inpoint_state.bind_error().is_some()
    })
    .await;
    assert!(!l.task.is_finished(), "a port conflict never ends the loop");
    // The bind error is recorded inside the probe, before the loop reports
    // the listener down: wait for the report, never read it right away.
    // (`wait_ingest` would return at once on the unreported `None`.)
    eventually("the loop reports the listener closed", async || {
        rig.ingest_listening() == Some(false)
    })
    .await;

    drop(hog);
    l.restart_tx.send(()).await.unwrap();
    eventually("the RTMP server listens on the freed port", async || {
        listens(port).await
    })
    .await;
    assert_eq!(l.inpoint_state.bind_error(), None, "the recovery clears it");
    // The server can accept before the loop reports it: wait for the report.
    eventually("the loop reports the listener open", async || {
        rig.ingest_listening() == Some(true)
    })
    .await;

    l.shut_down().await;
}

/// #463: off closes the real RTMP listener, a restart request while off
/// binds nothing, and on binds it again.
#[tokio::test]
async fn off_closes_the_ingest_listener_and_on_binds_it_again() {
    let port = free_port();
    let rig = always_on();
    let l = start(port, Arc::clone(&rig));
    eventually("the ingest listens", async || listens(port).await).await;
    assert!(rig.wait_ingest(true, Duration::from_secs(5)).await);

    rig.begin_off().unwrap().commit();
    assert!(
        rig.wait_ingest(false, Duration::from_secs(10)).await,
        "the loop reports the listener closed"
    );
    eventually("the port is closed", async || !listens(port).await).await;

    l.restart_tx.send(()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!listens(port).await, "a restart while off binds nothing");
    assert!(!l.task.is_finished(), "off parks the loop, never ends it");
    assert_eq!(rig.ingest_listening(), Some(false));

    rig.switch_on();
    eventually("the ingest listens again", async || listens(port).await).await;
    // The server can accept before the loop reports it: wait for the report.
    eventually("the loop reports the listener open", async || {
        rig.ingest_listening() == Some(true)
    })
    .await;

    l.shut_down().await;
}

/// #463: a start in `off` (the state stored before a restart) never binds.
/// Shutdown while parked ends the loop.
#[tokio::test]
async fn starting_off_binds_nothing() {
    let port = free_port();
    let rig = Arc::new(RigSwitch::new(RigState::Off));
    let l = start(port, Arc::clone(&rig));
    eventually("the loop reports closed", async || {
        rig.ingest_listening() == Some(false)
    })
    .await;
    assert!(
        !rig.wait_ingest(true, Duration::from_millis(500)).await,
        "off at start never opens the listener"
    );
    assert!(!listens(port).await, "off at start binds nothing");
    assert!(!l.task.is_finished());
    l.shut_down().await;
}

/// #463: an off while the port is held ends the bind wait at once and
/// parks, instead of re-probing on the backoff.
#[tokio::test]
async fn off_during_a_bind_conflict_parks_the_loop() {
    let hog = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = hog.local_addr().unwrap().port();
    let rig = always_on();
    let l = start(port, Arc::clone(&rig));
    eventually("the bind conflict is recorded", async || {
        l.inpoint_state.bind_error().is_some()
    })
    .await;
    rig.begin_off().unwrap().commit();
    eventually(
        "off clears the conflict it no longer cares about",
        async || l.inpoint_state.bind_error().is_none(),
    )
    .await;
    drop(hog);
    rig.switch_on();
    eventually("on binds the freed port", async || listens(port).await).await;
    l.shut_down().await;
}

#[tokio::test]
async fn wait_until_on_ignores_restarts_and_ends_on_shutdown() {
    let (tx, mut rig_rx) = watch::channel(RigState::Off);
    let (restart_tx, mut restart_rx) = mpsc::channel(4);
    let (shutdown_tx, mut shutdown_rx) = broadcast::channel(1);
    restart_tx.send(()).await.unwrap();
    let w = tokio::spawn(async move {
        let on = wait_until_on(&mut rig_rx, &mut restart_rx, &mut shutdown_rx).await;
        (on, rig_rx, restart_rx, shutdown_rx)
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !w.is_finished(),
        "a restart while off does not end the wait"
    );
    tx.send_replace(RigState::On);
    let (on, mut rig_rx, mut restart_rx, mut shutdown_rx) =
        tokio::time::timeout(Duration::from_secs(5), w)
            .await
            .unwrap()
            .unwrap();
    assert!(on);

    tx.send_replace(RigState::Off);
    shutdown_tx.send(()).unwrap();
    assert!(!wait_until_on(&mut rig_rx, &mut restart_rx, &mut shutdown_rx).await);

    drop(restart_tx);
    let (_shutdown_tx2, mut shutdown_rx2) = broadcast::channel::<()>(1);
    assert!(
        !wait_until_on(&mut rig_rx, &mut restart_rx, &mut shutdown_rx2).await,
        "a closed restart channel ends the wait"
    );
}
