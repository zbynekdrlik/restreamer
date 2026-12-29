//! #489: `Session` used the way another application uses it (streamer): from
//! outside of the crate, one tag at a time with the caller's own times.

mod common;
use common::control_server::run_control_server;
use common::*;

#[path = "common/av_flv.rs"]
mod av_flv;
use av_flv::*;

use rs_rtmp_push::{DrainOutcome, PushError, PusherConfig, RtmpPusher, Session, SessionOptions};
use std::time::{Duration, Instant};

fn within_one_computer() -> SessionOptions {
    SessionOptions {
        tcp_timeout: Duration::from_secs(1),
        negotiate_timeout: Duration::from_secs(3),
        announce_metadata: false,
    }
}

#[test]
fn the_defaults_are_what_youtube_and_facebook_get() {
    assert_eq!(
        SessionOptions::default(),
        SessionOptions {
            tcp_timeout: Duration::from_secs(30),
            negotiate_timeout: Duration::from_secs(30),
            announce_metadata: true,
        }
    );
}

#[tokio::test]
async fn tags_arrive_with_the_times_the_caller_gave_them() {
    let (url, recorded, _server, sub_ready) = spawn_recording_xiu_server().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut session = Session::connect(&url, &within_one_computer())
        .await
        .expect("connect");
    tokio::time::timeout(Duration::from_secs(5), sub_ready)
        .await
        .expect("subscriber did not signal within 5s")
        .expect("sub_ready channel dropped");

    // Times that begin at 0 and jump: nothing is held back or mapped anew.
    for (ts, keyframe) in [(0, true), (33, false), (5_000, true)] {
        session
            .send_video_tag(ts, &body(FLV_VIDEO, keyframe, 1, ts))
            .await
            .expect("video");
        session
            .send_audio_tag(ts + 7, &body(FLV_AUDIO, false, 1, ts + 7))
            .await
            .expect("audio");
    }
    let report = session.finish(Duration::from_secs(5)).await;
    assert!(report.unpublished, "{report:?}");
    #[cfg(target_os = "linux")]
    assert_eq!(report.outcome, DrainOutcome::Drained, "{report:?}");
    #[cfg(not(target_os = "linux"))]
    assert_eq!(report.outcome, DrainOutcome::Unmeasured, "{report:?}");

    tokio::time::sleep(Duration::from_millis(300)).await;
    let rec = recorded.lock().await;
    assert_eq!(wire_track(&rec, FLV_VIDEO), [0, 33, 5_000]);
    assert_eq!(wire_track(&rec, FLV_AUDIO), [7, 40, 5_007]);
}

/// The control server pings after the client's first data message, so its ping
/// tells whether one arrived: `connect` alone sends ours only when asked to.
#[tokio::test]
async fn our_metadata_goes_out_only_when_the_caller_wants_it() {
    for announce_metadata in [true, false] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("rtmp://{}/live/test", listener.local_addr().unwrap());
        let (pong_tx, mut pong_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(run_control_server(listener, 777, 1, pong_tx));
        let options = SessionOptions {
            announce_metadata,
            ..within_one_computer()
        };
        let mut session = Session::connect(&url, &options).await.expect("connect");

        let seen = tokio::time::timeout(Duration::from_secs(1), &mut pong_rx).await;
        assert_eq!(
            seen.is_ok(),
            announce_metadata,
            "announce_metadata={announce_metadata}"
        );
        if !announce_metadata {
            // The caller's own one is the first the server sees.
            session
                .send_data_tag(0, b"\x02\x00\x0aonMetaData\x05")
                .await
                .unwrap();
            let ts = tokio::time::timeout(Duration::from_secs(3), pong_rx)
                .await
                .expect("the server saw the caller's metadata")
                .unwrap();
            assert_eq!(ts, 777);
        }
        session.close().await;
        server.abort();
    }
}

/// A server that takes the TCP connection and stays silent.
async fn silent_server() -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            held.push(stream);
        }
    });
    (addr, task)
}

#[tokio::test]
async fn a_silent_server_is_given_up_in_the_time_the_caller_gave() {
    let (addr, server) = silent_server().await;
    let options = SessionOptions {
        negotiate_timeout: Duration::from_millis(400),
        ..within_one_computer()
    };
    // rtmps: the TLS handshake is a part of the greeting.
    for scheme in ["rtmp", "rtmps"] {
        let started = Instant::now();
        let url = format!("{scheme}://{addr}/live/test");
        let result =
            tokio::time::timeout(Duration::from_secs(10), Session::connect(&url, &options))
                .await
                .unwrap_or_else(|_| panic!("{scheme}: connect did not give up"));
        let waited = started.elapsed();
        assert!(
            matches!(result, Err(PushError::Timeout)),
            "{scheme}: {:?}",
            result.err()
        );
        assert!(waited >= Duration::from_millis(400), "{scheme}: {waited:?}");
    }
    server.abort();
}

/// The pusher's own limit reaches the TCP connection.
#[tokio::test]
async fn the_pusher_gives_up_the_tcp_connection_in_its_own_time() {
    // A server whose queue is full: the kernel does not answer the next one.
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let listener = socket.listen(1).unwrap();
    let addr = listener.local_addr().unwrap();
    let mut queue = Vec::new();
    while let Ok(waiting) = tokio::time::timeout(
        Duration::from_millis(300),
        tokio::net::TcpStream::connect(addr),
    )
    .await
    {
        queue.push(waiting.unwrap());
        assert!(queue.len() < 100, "the queue does not get full");
    }

    let config = PusherConfig { timeout_ms: 300 };
    let mut pusher = RtmpPusher::new(format!("rtmp://{addr}/live/test"), config);
    let result = tokio::time::timeout(Duration::from_secs(5), pusher.push_flv_bytes(&[]))
        .await
        .expect("given up in its own time");
    assert!(matches!(result, Err(PushError::Timeout)), "{result:?}");
}
