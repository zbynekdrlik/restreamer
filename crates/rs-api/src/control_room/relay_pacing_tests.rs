//! #465: the pictures of a room over the real relay: a screencast, or
//! screenshots while nobody touches the room.

use std::time::Duration;

use super::*;

/// A fake page that plays a video, with Chrome's screencast rules: a frame
/// (ending in 9) every 40 ms, at most 3 not acked, and a start of a running
/// screencast is refused. A screenshot ends in 5 and a counter; with
/// `hold_second` the second one waits until the viewport changes.
async fn playing_page(seen: mpsc::UnboundedSender<Value>, hold_second: bool) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        let b64 = |b: &[u8]| base64::engine::general_purpose::STANDARD.encode(b);
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        let (mut session, mut casting, mut in_flight) = (0, false, 0);
        let (mut shots, mut held) = (0u8, None);
        let mut video = tokio::time::interval(Duration::from_millis(40));
        loop {
            let mut out = Vec::new();
            tokio::select! {
                _ = video.tick(), if casting && in_flight < 3 => {
                    in_flight += 1;
                    out.push(frame_msg(&b64(&[0xFF, 0xD8, 9]), 1600.0, 900.0, session));
                }
                m = ws.next() => {
                    let Some(Ok(TgMessage::Text(text))) = m else { break };
                    let req: Value = serde_json::from_str(&text).unwrap();
                    let _ = seen.send(req.clone());
                    let answer = |id: &Value, result: Value| json!({"id": id, "result": result});
                    let id = &req["id"];
                    match req["method"].as_str().unwrap_or_default() {
                        "Page.startScreencast" if casting => {
                            let e = json!({"code": -32000, "message": "Screencast is already active"});
                            out.push(json!({"id": id, "error": e}));
                        }
                        "Page.startScreencast" => {
                            (session, casting, in_flight) = (session + 1, true, 0);
                            out.push(answer(id, json!({})));
                        }
                        "Page.stopScreencast" => {
                            casting = false;
                            out.push(answer(id, json!({})));
                        }
                        "Page.screencastFrameAck" => {
                            if req["params"]["sessionId"] == session {
                                in_flight -= 1;
                            }
                            out.push(answer(id, json!({})));
                        }
                        "Page.captureScreenshot" => {
                            shots = shots.wrapping_add(1);
                            let a = answer(id, json!({"data": b64(&[0xFF, 0xD8, 5, shots])}));
                            if hold_second && shots == 2 {
                                held = Some(a);
                            } else {
                                out.push(a);
                            }
                        }
                        method => {
                            out.push(answer(id, json!({})));
                            if method == SET_VIEWPORT {
                                out.extend(held.take());
                            }
                        }
                    }
                }
            }
            for m in out {
                if ws
                    .send(TgMessage::Text(m.to_string().into()))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        }
    });
    addr
}

type Client =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn room(hold_second: bool) -> (Client, mpsc::UnboundedReceiver<Value>) {
    let (seen_tx, seen) = mpsc::unbounded_channel();
    let page_addr = playing_page(seen_tx, hold_second).await;
    let addr = serve_relay(Cdp::new(page_addr), "T1").await;
    let (client, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws"))
        .await
        .unwrap();
    (client, seen)
}

async fn say(client: &mut Client, m: Value) {
    client
        .send(TgMessage::Text(m.to_string().into()))
        .await
        .unwrap();
}

/// The next picture the dashboard gets.
async fn picture(client: &mut Client) -> Vec<u8> {
    loop {
        if let TgMessage::Binary(b) = client.next().await.unwrap().unwrap() {
            return b.to_vec();
        }
    }
}

/// Takes the pictures like the dashboard (each is drawn at once) until this
/// one comes.
async fn draw_until(client: &mut Client, last: &[u8]) {
    loop {
        let b = picture(client).await;
        say(client, json!({"t": "drawn"})).await;
        if b == last {
            return;
        }
    }
}

const FRAME: [u8; 3] = [0xFF, 0xD8, 9];

/// On stream-pp one shown room cost ~1.6 cores during a live service, beside
/// the program's OBS (16.12.2026).
#[tokio::test]
async fn a_watched_room_goes_to_screenshots_and_back_on_the_first_input() {
    let (mut client, mut seen) = room(false).await;
    let run = async {
        let opened = std::time::Instant::now();
        draw_until(&mut client, &[0xFF, 0xD8, 5, 3]).await;
        assert!(
            opened.elapsed() >= Duration::from_secs(10),
            "the screencast runs while the viewer may still be working"
        );
        let click = json!({"t": "m", "type": "mousePressed", "x": 5, "y": 6, "button": "left", "clickCount": 1});
        say(&mut client, click).await;
        draw_until(&mut client, &FRAME).await;
    };
    tokio::time::timeout(Duration::from_secs(40), run)
        .await
        .expect("no screenshots, or no screencast after the click");

    let mut story = Vec::new();
    while let Ok(r) = seen.try_recv() {
        let m = r["method"].as_str().unwrap_or_default().to_string();
        let told = [
            "Page.startScreencast",
            "Page.stopScreencast",
            "Page.captureScreenshot",
            "Input.dispatchMouseEvent",
        ];
        if told.contains(&m.as_str()) && story.last() != Some(&m) {
            story.push(m);
        }
    }
    assert_eq!(
        story,
        [
            "Page.startScreencast",
            "Page.stopScreencast",
            "Page.captureScreenshot",
            "Page.startScreencast",
            "Input.dispatchMouseEvent",
        ]
    );
}

/// The operator resizes the dashboard while a video plays: every resize can
/// come before the dashboard drew the last frame. Chrome must not be left
/// waiting for an ack nobody sends.
#[tokio::test]
async fn resizing_a_playing_room_never_freezes_it() {
    let (mut client, _seen) = room(false).await;
    let run = async {
        for w in 0..5 {
            assert_eq!(picture(&mut client).await, FRAME);
            say(&mut client, json!({"t": "size", "w": 1000 + w, "h": 700})).await;
            say(&mut client, json!({"t": "drawn"})).await;
        }
        for _ in 0..10 {
            draw_until(&mut client, &FRAME).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .expect("the room froze");
}

/// When Chrome has a screenshot it puts the viewport of the moment it was
/// asked back: a resize meanwhile must be sent again.
#[tokio::test]
async fn a_resize_during_a_screenshot_is_sent_again() {
    let (mut client, mut seen) = room(true).await;
    let run = async {
        draw_until(&mut client, &[0xFF, 0xD8, 5, 1]).await;
        let mut shots = 0;
        while shots < 2 {
            let r = seen.recv().await.unwrap();
            shots += usize::from(r["method"] == "Page.captureScreenshot");
        }
        say(&mut client, json!({"t": "size", "w": 1234, "h": 700})).await;
        let mut sizes = 0;
        while sizes < 2 {
            let r = seen.recv().await.unwrap();
            if r["method"] == SET_VIEWPORT {
                assert_eq!(r["params"]["width"], 1234);
                sizes += 1;
            }
        }
        draw_until(&mut client, &FRAME).await;
    };
    tokio::time::timeout(Duration::from_secs(40), run)
        .await
        .expect("the size was not sent again, or the room froze");
}
