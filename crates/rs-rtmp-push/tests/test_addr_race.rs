//! #474: a test server binds its own address some time after the test picked
//! it, and the reconnect tests bind the same address again. Nothing else may
//! take it meanwhile: not a parallel test, not an outgoing connection.

mod common;
use common::*;

#[tokio::test]
async fn nobody_binding_loopback_can_take_a_picked_address() {
    let addr = free_addr().await;
    // The thief: any other test's `127.0.0.1:0`, landing on the same port.
    let _thief = tokio::net::TcpListener::bind(("127.0.0.1", addr.port())).await;
    tokio::net::TcpListener::bind(addr)
        .await
        .expect("the picked address stays free for its server");
}

#[tokio::test]
async fn every_picked_address_is_its_own_host() {
    let (a, b) = (free_addr().await, free_addr().await);
    assert!(a.ip().is_loopback() && b.ip().is_loopback());
    assert_ne!(a.ip(), b.ip());
}
