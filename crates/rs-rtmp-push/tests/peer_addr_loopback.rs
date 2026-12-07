//! #449: `RtmpPusher` reports the ingest address (IP:port) each session
//! dialled, so a push death row can tell a YouTube ingest-server event (one
//! ingest IP) from a route problem (several channels, several ingest IPs,
//! dying together).

mod common;
use common::*;

use rs_rtmp_push::{PusherConfig, RtmpPusher};
use std::net::SocketAddr;
use std::time::Duration;

/// `rtmp://127.0.0.1:<port>/live/test` -> `127.0.0.1:<port>`.
fn server_addr(url: &str) -> SocketAddr {
    url.trim_start_matches("rtmp://")
        .split('/')
        .next()
        .expect("host:port")
        .parse()
        .expect("socket addr")
}

#[tokio::test]
async fn a_session_reports_the_server_address_it_connected_to() {
    let (url, _server) = spawn_xiu_server().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let want = server_addr(&url);
    let mut pusher = RtmpPusher::new(url, PusherConfig::default());
    assert_eq!(pusher.peer_addr(), None, "nothing dialled yet");
    assert_eq!(pusher.take_connected_peer(), None);

    pusher.push_flv_bytes(&[]).await.expect("handshake failed");
    assert_eq!(pusher.peer_addr(), Some(want));
    assert_eq!(
        pusher.take_connected_peer(),
        Some(want),
        "a new session is reported once"
    );
    assert_eq!(pusher.take_connected_peer(), None, "only once");

    // A death row is written after close(): the address must survive it.
    pusher.close().await;
    assert_eq!(
        pusher.peer_addr(),
        Some(want),
        "kept after the session died"
    );
}

#[tokio::test]
async fn a_failed_connect_still_names_the_address_it_dialled() {
    // A port nobody listens on: the TCP connect is refused.
    let dead = {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        l.local_addr().unwrap()
    };
    let mut pusher = RtmpPusher::new(format!("rtmp://{dead}/live/test"), PusherConfig::default());
    let err = pusher.push_flv_bytes(&[]).await;
    assert!(err.is_err(), "a refused connect must fail");
    assert_eq!(pusher.peer_addr(), Some(dead), "the dialled address");
    assert_eq!(
        pusher.take_connected_peer(),
        None,
        "no session connected, so no connect line"
    );
}
