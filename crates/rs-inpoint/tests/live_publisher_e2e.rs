//! #489: what an application that publishes with `rs_rtmp_push::Session`
//! (streamer) may do with our intake: come back after an outage under the
//! same name, with times that begin at 0 again. #491: and what it sees when
//! our server itself stops and starts again.
#![allow(
    clippy::disallowed_methods,
    reason = "test code: #[tokio::test] expands to Runtime::block_on, and the tests read chunk files back synchronously; never on the ingest runtime (#368 clippy.toml)"
)]

use std::sync::Arc;
use std::time::Duration;

use rs_inpoint::flv_chunker::{ChunkInfo, FlvChunkSink};
use rs_inpoint::rtmp_server::RtmpServer;
use rs_rtmp_push::{Session, SessionOptions};

const AUDIO: u8 = 8;
const VIDEO: u8 = 9;

/// Real sequence headers (H.264 and AAC, from ffmpeg). The server reads the
/// first one and closes the connection when it cannot.
const VIDEO_HEADER: [u8; 49] = [
    0x17, 0x00, 0x00, 0x00, 0x00, 0x01, 0xf4, 0x00, 0x0d, 0xff, 0xe1, 0x00, 0x18, 0x67, 0xf4, 0x00,
    0x0d, 0x91, 0x96, 0x81, 0x41, 0xfb, 0x01, 0x10, 0x00, 0x00, 0x03, 0x00, 0x10, 0x00, 0x00, 0x03,
    0x03, 0xc8, 0xf1, 0x42, 0xaa, 0x01, 0x00, 0x05, 0x68, 0xce, 0x0f, 0x19, 0x20, 0xff, 0xf8, 0xf8,
    0x00,
];
const AUDIO_HEADER: [u8; 7] = [0xaf, 0x00, 0x12, 0x08, 0x56, 0xe5, 0x00];

struct Intake {
    port: u16,
    chunks: tokio::sync::broadcast::Receiver<ChunkInfo>,
    sound: tokio::sync::mpsc::Receiver<rs_core::ingest_sound::SoundTag>,
    state: rs_core::models::InpointState,
    stop: tokio::sync::broadcast::Sender<()>,
    task: tokio::task::JoinHandle<Result<(), rs_inpoint::InpointError>>,
    _dir: tempfile::TempDir,
}

/// Our real intake. A chunk ends only with its connection here (the time of
/// a chunk is far longer than the test).
async fn intake() -> Intake {
    intake_on(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap()).await
}

async fn intake_on(listener: tokio::net::TcpListener) -> Intake {
    let dir = tempfile::tempdir().unwrap();
    let sink = Arc::new(FlvChunkSink::new(
        dir.path().to_path_buf(),
        Duration::from_secs(600),
    ));
    let chunks = sink.subscribe();
    let port = listener.local_addr().unwrap().port();
    let server = RtmpServer::new("127.0.0.1", port);
    let stop = server.shutdown_handle();
    let state = rs_core::models::InpointState::new();
    let sound = state.sound().listen().unwrap();
    let served = state.clone();
    let task = tokio::spawn(async move { server.run_on_listener(listener, sink, served).await });
    Intake {
        port,
        chunks,
        sound,
        state,
        stop,
        task,
        _dir: dir,
    }
}

impl Intake {
    async fn connect(&self) -> Session {
        let options = SessionOptions {
            tcp_timeout: Duration::from_secs(1),
            negotiate_timeout: Duration::from_secs(3),
            announce_metadata: false,
        };
        let url = format!("rtmp://127.0.0.1:{}/live/house", self.port);
        Session::connect(&url, &options)
            .await
            .expect("the greeting goes through")
    }

    /// Wait until the intake has worked through the next `count` sounds of
    /// `connection`, and so through the pictures before them. What is still
    /// on its way through the hub (xiu) when a connection ends is lost.
    async fn has_read(&mut self, connection: u8, count: usize) {
        for n in 0..count {
            loop {
                let tag = tokio::time::timeout(Duration::from_secs(10), self.sound.recv())
                    .await
                    .unwrap_or_else(|_| panic!("connection {connection}: only {n} sounds came"))
                    .expect("sound channel");
                if tag.data[1] != 0 && tag.data.last() == Some(&connection) {
                    break;
                }
            }
        }
    }

    async fn stop(&mut self) {
        self.stop.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), &mut self.task)
            .await
            .expect("the server stops")
            .unwrap()
            .unwrap();
    }

    async fn next_chunk(&mut self, what: &str) -> Vec<(u8, u32, u8)> {
        let chunk = tokio::time::timeout(Duration::from_secs(10), self.chunks.recv())
            .await
            .unwrap_or_else(|_| panic!("{what}: no chunk within 10 s"))
            .expect("chunk channel");
        media_tags(&std::fs::read(&chunk.path).unwrap())
    }
}

/// `(type, time, connection)` of the pictures and sound of a chunk, without
/// the sequence headers.
fn media_tags(flv: &[u8]) -> Vec<(u8, u32, u8)> {
    let mut tags = Vec::new();
    let mut at = 13; // header and the first PreviousTagSize
    while at + 11 <= flv.len() {
        let h = &flv[at..at + 11];
        let size = u32::from_be_bytes([0, h[1], h[2], h[3]]) as usize;
        let ts = u32::from_be_bytes([h[7], h[4], h[5], h[6]]);
        let body = &flv[at + 11..at + 11 + size];
        if (h[0] == AUDIO || h[0] == VIDEO) && body[1] != 0 {
            tags.push((h[0], ts, *body.last().unwrap()));
        }
        at += 11 + size + 4;
    }
    tags
}

/// Send the two sequence headers, and tell whether the server lets `session`
/// publish. It says `Publish.Start` before it looks whether the name is
/// taken, and only then closes the connection: a `connect` that succeeded
/// proves nothing yet.
async fn is_let_in(session: &mut Session) -> bool {
    if session.send_video_tag(0, &VIDEO_HEADER).await.is_err() {
        return false;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    session.send_audio_tag(0, &AUDIO_HEADER).await.is_ok()
}

/// Wait until the server has closed `session`. The 10 s only catch a hang:
/// a loaded machine may take longer than [`is_let_in`] waits.
async fn wait_until_refused(session: &mut Session) {
    let refused = async { while is_let_in(session).await {} };
    tokio::time::timeout(Duration::from_secs(10), refused)
        .await
        .expect("two publishers, one name");
}

/// Pictures every 40 ms (number `first` is a key picture) and sound every
/// 20 ms, 10 ms behind the picture. The last byte of every body names the
/// connection.
async fn send_pictures(session: &mut Session, connection: u8, first: u32, count: u32) {
    for n in first..first + count {
        let frame = if n == first { 0x17 } else { 0x27 };
        session
            .send_video_tag(n * 40, &[frame, 1, 0, 0, 0, connection])
            .await
            .unwrap();
        for a in [n * 40 + 10, n * 40 + 30] {
            session
                .send_audio_tag(a, &[0xAF, 1, connection])
                .await
                .unwrap();
        }
    }
}

/// 25 pictures from 0 with their sound, all of `connection`.
fn assert_one_connection(tags: &[(u8, u32, u8)], connection: u8) {
    assert!(tags.iter().all(|t| t.2 == connection), "{tags:?}");
    let track = |kind| -> Vec<u32> { tags.iter().filter(|t| t.0 == kind).map(|t| t.1).collect() };
    let pictures: Vec<u32> = (0..25).map(|n| n * 40).collect();
    let sound: Vec<u32> = (0..50).map(|n| n * 20 + 10).collect();
    assert_eq!(track(VIDEO), pictures, "connection {connection}");
    assert_eq!(track(AUDIO), sound, "connection {connection}");
}

#[tokio::test]
async fn a_publisher_back_after_an_outage_begins_at_zero_again() {
    let mut intake = intake().await;

    let mut first = intake.connect().await;
    assert!(is_let_in(&mut first).await, "a free name");
    send_pictures(&mut first, 1, 0, 15).await;

    // While the server still has the first connection, the name is taken: the
    // second one dies after its greeting, and the first one is left alone.
    let mut early = intake.connect().await;
    wait_until_refused(&mut early).await;
    drop(early);
    send_pictures(&mut first, 1, 15, 10).await;
    intake.has_read(1, 50).await;

    // The outage: the connection is gone without a goodbye. Its chunk says
    // that the server has seen the end of it. The next one is let in at the
    // first try, or a moment later.
    drop(first);
    assert_one_connection(&intake.next_chunk("first connection").await, 1);
    let mut tries = 0;
    let mut second = loop {
        let mut session = intake.connect().await;
        if is_let_in(&mut session).await {
            break session;
        }
        tries += 1;
        assert!(tries < 5, "the name did not get free");
    };
    eprintln!("let in after {tries} refusals");
    send_pictures(&mut second, 2, 0, 25).await;
    intake.has_read(2, 50).await;
    second.finish(Duration::from_secs(5)).await;
    assert_one_connection(&intake.next_chunk("second connection").await, 2);
    intake.stop().await;
}

/// #491: the sessions of a stopped server lived on. The publisher sent into
/// nothing without an error, so it never came to the server that started
/// after it, and the dashboard went on showing the input as connected.
#[tokio::test]
async fn a_publisher_sees_the_server_stop_and_reaches_the_next_one() {
    let mut old = intake().await;
    let mut first = old.connect().await;
    assert!(is_let_in(&mut first).await, "a free name");
    send_pictures(&mut first, 1, 0, 25).await;
    old.has_read(1, 50).await;
    assert!(old.state.is_connected());

    old.stop().await;
    assert!(!old.state.is_connected(), "no server, no publisher");
    assert_one_connection(&old.next_chunk("the stopped server").await, 1);
    // What the publisher sends now must fail, or it never comes back. The
    // 10 s only catch a hang.
    let closed = async {
        while first.send_audio_tag(1000, &[0xAF, 1, 1]).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), closed)
        .await
        .expect("the stopped server closes its connections");

    let mut new = intake_on(bind_again(old.port).await).await;
    let mut second = new.connect().await;
    assert!(is_let_in(&mut second).await, "a new server, a free name");
    send_pictures(&mut second, 2, 0, 25).await;
    new.has_read(2, 50).await;
    second.finish(Duration::from_secs(5)).await;
    assert_one_connection(&new.next_chunk("the next server").await, 2);
    new.stop().await;
}

/// The port of a server that has just stopped. Its last connections may hold
/// it for a moment.
async fn bind_again(port: u16) -> tokio::net::TcpListener {
    let bound = async {
        loop {
            if let Ok(listener) = tokio::net::TcpListener::bind(("127.0.0.1", port)).await {
                return listener;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), bound)
        .await
        .expect("the port gets free")
}
