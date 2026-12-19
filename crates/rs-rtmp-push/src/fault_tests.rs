//! #469: the fault hook on real loopback TCP sockets.

use super::*;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// A connected loopback pair: (client, accepted server side).
async fn pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local addr");
    let client = TcpStream::connect(addr).await.expect("connect");
    let (server, _) = listener.accept().await.expect("accept");
    (client, server)
}

/// The peer reads EOF within a bounded time: the session socket is shut down.
async fn assert_eof(server: &mut TcpStream) {
    let mut buf = [0u8; 16];
    let n = tokio::time::timeout(Duration::from_secs(5), server.read(&mut buf))
        .await
        .expect("the peer saw neither data nor EOF within 5 s")
        .expect("read");
    assert_eq!(n, 0, "the peer must read EOF after a sever");
}

#[tokio::test]
async fn a_sever_shuts_the_registered_session_down_in_both_directions() {
    let hook = FaultHook::new();
    let (mut client, mut server) = pair().await;
    let _reg = hook.register(&client).expect("register");
    assert!(hook.is_armed());

    hook.sever().expect("sever");

    assert_eof(&mut server).await;
    let err = client
        .write_all(&[0u8; 64])
        .await
        .expect_err("the session's next write must fail like a dead network");
    assert!(
        matches!(
            err.kind(),
            std::io::ErrorKind::BrokenPipe
                | std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::NotConnected
        ),
        "{err:?}"
    );
    let mut buf = [0u8; 4];
    assert_eq!(
        client.read(&mut buf).await.expect("read after sever"),
        0,
        "the read side is shut down too, so the read loop sees EOF"
    );
}

#[tokio::test]
async fn a_sever_disarms_the_hook_and_closes_its_dup() {
    let hook = FaultHook::new();
    let (client, _server) = pair().await;
    let _reg = hook.register(&client).expect("register");

    hook.sever().expect("sever");

    assert!(!hook.is_armed(), "the dup is gone with the sever");
    assert!(
        matches!(hook.sever(), Err(SeverError::NoSession)),
        "a second sever has nothing to hit"
    );
}

#[tokio::test]
async fn an_unarmed_hook_severs_nothing() {
    let hook = FaultHook::new();
    assert!(!hook.is_armed());
    assert!(matches!(hook.sever(), Err(SeverError::NoSession)));
}

#[tokio::test]
async fn dropping_the_registration_disarms_the_hook_and_keeps_no_socket_open() {
    let hook = FaultHook::new();
    let (client, mut server) = pair().await;
    let reg = hook.register(&client).expect("register");

    drop(reg);
    assert!(!hook.is_armed(), "a closed session leaves nothing to sever");
    drop(client);

    // The dup was the only other handle: with the session gone the socket is
    // closed, so the peer reads EOF.
    assert_eof(&mut server).await;
}

#[tokio::test]
async fn a_stale_registration_never_disarms_a_newer_session() {
    let hook = FaultHook::new();
    let (old_client, _old_server) = pair().await;
    let (new_client, mut new_server) = pair().await;
    let old = hook
        .register(&old_client)
        .expect("register the old session");
    let _new = hook
        .register(&new_client)
        .expect("register the new session");

    drop(old);

    assert!(
        hook.is_armed(),
        "the old session's drop must leave the newer one armed"
    );
    hook.sever().expect("sever");
    assert_eof(&mut new_server).await;
}

#[tokio::test]
async fn a_registration_ids_never_repeat() {
    let hook = FaultHook::new();
    let (a, _sa) = pair().await;
    let (b, _sb) = pair().await;
    let first = hook.register(&a).expect("first");
    let second = hook.register(&b).expect("second");
    assert_ne!(first.id, second.id);
    assert_eq!(second.id, first.id + 1);
}

#[test]
fn clones_share_one_hook() {
    let hook = FaultHook::new();
    let clone = hook.clone();
    assert!(hook.same_hook(&clone));
    assert!(!hook.same_hook(&FaultHook::new()));
}

#[tokio::test]
async fn a_stall_without_a_live_session_is_refused_and_holds_nothing() {
    let hook = FaultHook::new();
    assert!(matches!(
        hook.stall(Duration::from_secs(5)),
        Err(SeverError::NoSession)
    ));
    assert_eq!(hook.stall_deadline(), None);
}

#[tokio::test(start_paused = true)]
async fn a_stall_holds_until_its_end_and_then_clears_itself() {
    let hook = FaultHook::new();
    let (client, _server) = pair().await;
    let _reg = hook.register(&client).expect("register");
    let t0 = tokio::time::Instant::now();

    hook.stall(Duration::from_millis(1_500)).expect("stall");

    assert_eq!(
        hook.stall_deadline(),
        Some(t0 + Duration::from_millis(1_500))
    );
    tokio::time::advance(Duration::from_millis(1_499)).await;
    assert_eq!(
        hook.stall_deadline(),
        Some(t0 + Duration::from_millis(1_500)),
        "the stall still runs 1 ms before its end"
    );
    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(hook.stall_deadline(), None, "an ended stall holds nothing");
    assert!(
        hook.lock().stall_until.is_none(),
        "an ended stall is cleared, not only skipped"
    );
}

#[tokio::test]
async fn a_stall_cuts_nothing() {
    let hook = FaultHook::new();
    let (mut client, mut server) = pair().await;
    let _reg = hook.register(&client).expect("register");

    hook.stall(Duration::from_millis(50)).expect("stall");

    assert!(hook.is_armed(), "a stall keeps the session registered");
    client.write_all(b"still-up").await.expect("write");
    let mut buf = [0u8; 8];
    tokio::time::timeout(Duration::from_secs(5), server.read_exact(&mut buf))
        .await
        .expect("the peer gets the bytes")
        .expect("read");
    assert_eq!(&buf, b"still-up");
}
