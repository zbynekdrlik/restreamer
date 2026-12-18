//! #469: the fault hook severs a REAL push session mid-chunk, like the
//! network did on 17.12.2026 (#467: YT-BB-RTMP's primary died 1.4 s into a
//! chunk with `Broken pipe`).
//!
//! The in-flight push must fail with the error class of that death
//! (`RemoteClosed`, a chunk that may be lost), the next push must reconnect
//! and re-arm the hook, and a twin pusher (`keep_mapping_on_reconnect`) must
//! put the chunk after the injected death at exactly the wire timestamps of a
//! twin that never broke. That last property is what the CI E2E gate checks
//! on YouTube's primary and backup ingest.
//!
//! Runs against the real xiu server, which records the wire timestamps.

mod common;
use common::*;

#[path = "common/av_flv.rs"]
mod av_flv;
use av_flv::*;

use rs_rtmp_push::{FaultHook, PushError, PusherConfig, RtmpPusher, WireSpan, may_lose_chunk};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;

/// Content ts in ms of the scenario's chunks (one chunker session).
const A: (u32, u32) = (0, 480);
/// A long chunk, so the sever lands well inside it (~2.5 s at real time).
const B: (u32, u32) = (500, 2_980);
const C: (u32, u32) = (3_000, 3_480);
const SESSION: u8 = 0x69;
/// Tags of chunk B the server must have recorded before the sever.
const B_TAGS_BEFORE_SEVER: usize = 20;

fn chunk((from, to): (u32, u32)) -> Vec<u8> {
    av_chunk(from, from, to, SESSION)
}

fn tags_of(c: (u32, u32)) -> usize {
    av_tags(c.0, c.0, c.1, SESSION).len()
}

fn twin_config() -> PusherConfig {
    PusherConfig {
        keep_mapping_on_reconnect: true,
        ..PusherConfig::default()
    }
}

async fn free_addr() -> std::net::SocketAddr {
    let probe = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind probe listener");
    probe.local_addr().expect("probe local_addr")
}

async fn handshake(pusher: &mut RtmpPusher, sub_ready: tokio::sync::oneshot::Receiver<()>) {
    pusher.push_flv_bytes(&[]).await.expect("handshake failed");
    tokio::time::timeout(Duration::from_secs(5), sub_ready)
        .await
        .expect("subscriber did not signal within 5s")
        .expect("sub_ready channel dropped");
}

/// Wait (bounded) until the recording server holds `n` tags.
async fn wait_recorded(recorded: &Mutex<Vec<RecordedTag>>, n: usize) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while recorded.lock().await.len() < n {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the server did not record {n} tags within 10 s"));
}

/// The twin that never broke: A, B and C on one session; C's span.
async fn unbroken_c() -> WireSpan {
    let (url, recorded, _server, sub_ready) = spawn_recording_xiu_server().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut pusher = RtmpPusher::new(url, twin_config());
    handshake(&mut pusher, sub_ready).await;
    for (c, what) in [(A, "twin: A"), (B, "twin: B"), (C, "twin: C")] {
        push_within(&mut pusher, &chunk(c), what).await;
    }
    wait_recorded(&recorded, tags_of(A) + tags_of(B) + tags_of(C)).await;
    pusher.last_wire_span().expect("twin: chunk C span")
}

struct Severed {
    err: PushError,
    recorded_before_reconnect: usize,
    armed_after_sever: bool,
    armed_after_reconnect: bool,
    c: WireSpan,
    c_key_on_wire: u32,
    reconnects: u32,
    av_violations: u32,
}

/// A, then B severed by the hook mid-chunk, then C after the reconnect.
async fn severed() -> Severed {
    let addr = free_addr().await;
    let url = format!("rtmp://{addr}/live/severed");
    let (rec_a, server_a, sub_ready_a) = spawn_recording_xiu_server_at(addr).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let hook = FaultHook::new();
    let mut pusher = RtmpPusher::new(url, twin_config());
    pusher.set_fault_hook(hook.clone());
    handshake(&mut pusher, sub_ready_a).await;
    assert!(
        hook.is_armed(),
        "the connected session registers on the hook"
    );
    push_within(&mut pusher, &chunk(A), "severed: A").await;

    let severing = {
        let (hook, rec_a) = (hook.clone(), Arc::clone(&rec_a));
        async move {
            wait_recorded(&rec_a, tags_of(A) + B_TAGS_BEFORE_SEVER).await;
            hook.sever().expect("sever the live session");
        }
    };
    let b = chunk(B);
    let (pushed, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(pusher.push_flv_bytes(&b), severing)
    })
    .await
    .expect("the severed push neither failed nor finished within 10 s");
    let err = pushed.expect_err("the push of B must fail when its session is severed");
    let armed_after_sever = hook.is_armed();
    // Give the server a moment to record anything still in flight.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let recorded_before_reconnect = rec_a.lock().await.len();

    // The consumer closes the dead session; the next chunk reconnects (a new
    // server on the same port takes the publish).
    pusher.close().await;
    server_a.abort();
    tokio::time::sleep(Duration::from_millis(400)).await;
    let (rec_b, _server_b, sub_ready_b) = spawn_recording_xiu_server_at(addr).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    handshake(&mut pusher, sub_ready_b).await;
    let armed_after_reconnect = hook.is_armed();
    push_within(&mut pusher, &chunk(C), "severed: C after the reconnect").await;
    let c = pusher.last_wire_span().expect("severed: chunk C span");
    wait_recorded(&rec_b, tags_of(C)).await;
    let c_key_on_wire = wire_ts(&rec_b.lock().await, FLV_VIDEO, SESSION, C.0);
    Severed {
        err,
        recorded_before_reconnect,
        armed_after_sever,
        armed_after_reconnect,
        c,
        c_key_on_wire,
        reconnects: pusher.reconnect_count(),
        av_violations: pusher.av_invariant_violation_count(),
    }
}

#[tokio::test]
async fn a_severed_session_dies_mid_chunk_like_the_network_and_the_twin_stays_aligned() {
    let twin_c = unbroken_c().await;
    let got = severed().await;

    assert!(
        matches!(got.err, PushError::RemoteClosed(_)),
        "the injected death must be the class of the 17.12. Broken pipe, got {:?}",
        got.err
    );
    assert!(
        may_lose_chunk(&got.err),
        "so the consumer runs its re-send / backup-carries decision"
    );
    let after_a = tags_of(A);
    assert!(
        got.recorded_before_reconnect >= after_a + B_TAGS_BEFORE_SEVER
            && got.recorded_before_reconnect < after_a + tags_of(B),
        "the session must die MID-chunk: {} tags recorded, chunk B spans {}..{}",
        got.recorded_before_reconnect,
        after_a,
        after_a + tags_of(B)
    );
    assert!(
        !got.armed_after_sever,
        "a severed session is not severable again"
    );
    assert!(
        got.armed_after_reconnect,
        "the reconnected session registers on the same hook"
    );
    assert_eq!(got.reconnects, 1, "exactly one reconnect expected");
    assert_eq!(
        got.c, twin_c,
        "after the injected death the twin must put the next chunk at the unbroken twin's wire ts"
    );
    assert_eq!(u64::from(got.c_key_on_wire), got.c.first_ts_ms);
    assert_eq!(got.av_violations, 0, "the A/V invariant guard stays silent");
}

/// A TCP relay between the pusher and the server at `upstream`: answers the
/// relay's address and a receiver that fires when the pusher's side of the
/// connection reaches EOF (its socket was closed, not just its fd).
async fn eof_watching_relay(
    upstream: std::net::SocketAddr,
) -> (std::net::SocketAddr, tokio::sync::oneshot::Receiver<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind relay");
    let addr = listener.local_addr().expect("relay addr");
    let (eof_tx, eof_rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let (client, _) = listener.accept().await.expect("relay accept");
        let server = TcpStream::connect(upstream).await.expect("relay connect");
        let (mut client_rd, mut client_wr) = client.into_split();
        let (mut server_rd, mut server_wr) = server.into_split();
        tokio::spawn(async move {
            let _ = tokio::io::copy(&mut server_rd, &mut client_wr).await;
        });
        // Returns on the pusher's EOF (or an error once its socket is gone).
        let _ = tokio::io::copy(&mut client_rd, &mut server_wr).await;
        let _ = eof_tx.send(());
    });
    (addr, eof_rx)
}

/// #469 review: a pusher closed WITHOUT a sever leaves nothing registered,
/// and the hook's dup does not keep the session's socket open (the session
/// is dropped, not shut down, so only a released dup lets the peer see EOF).
#[tokio::test]
async fn a_closed_session_unregisters_and_its_socket_really_closes() {
    let server_addr = free_addr().await;
    let (_rec, _server, sub_ready) = spawn_recording_xiu_server_at(server_addr).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let (relay, eof) = eof_watching_relay(server_addr).await;
    let hook = FaultHook::new();
    let mut pusher = RtmpPusher::new(format!("rtmp://{relay}/live/closed"), twin_config());
    pusher.set_fault_hook(hook.clone());
    handshake(&mut pusher, sub_ready).await;
    push_within(&mut pusher, &chunk(A), "closed: A").await;
    assert!(hook.is_armed(), "the live session is registered");

    pusher.close().await;
    assert!(
        !hook.is_armed(),
        "a closed pusher leaves nothing registered"
    );
    assert!(
        matches!(hook.sever(), Err(rs_rtmp_push::SeverError::NoSession)),
        "nothing is left to sever"
    );
    tokio::time::timeout(Duration::from_secs(5), eof)
        .await
        .expect("the closed session's socket stayed open for 5 s (a kept dup?)")
        .expect("the relay task died");
}

/// The chunk right after A, on the same chunker session.
const A_NEXT: (u32, u32) = (500, 980);
const STALL: Duration = Duration::from_millis(1_500);

/// #469: a stall holds the live session's next send until it ends, cuts
/// nothing (no error, no reconnect, every tag arrives) and leaves the session
/// severable. That is what makes the YouTube backup fall past its queue bound
/// in the CI gate while it stays up.
#[tokio::test]
async fn a_stalled_session_holds_its_sends_until_the_stall_ends_and_cuts_nothing() {
    let (url, recorded, _server, sub_ready) = spawn_recording_xiu_server().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let hook = FaultHook::new();
    let mut pusher = RtmpPusher::new(url, twin_config());
    pusher.set_fault_hook(hook.clone());
    handshake(&mut pusher, sub_ready).await;
    push_within(&mut pusher, &chunk(A), "stalled: A").await;

    hook.stall(STALL).expect("stall the live session");
    let held_from = std::time::Instant::now();
    push_within(&mut pusher, &chunk(A_NEXT), "stalled: the chunk after A").await;
    let held = held_from.elapsed();

    assert!(
        held >= STALL - Duration::from_millis(50),
        "the push must wait out the stall, it took {held:?}"
    );
    wait_recorded(&recorded, tags_of(A) + tags_of(A_NEXT)).await;
    assert_eq!(pusher.reconnect_count(), 0, "a stall kills nothing");
    assert!(hook.is_armed(), "the stalled session stays severable");
    assert_eq!(hook.stall_deadline(), None, "the ended stall is gone");
}
