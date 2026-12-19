//! #465: a room nobody touches stops its screencast, over the real relay.

use std::time::Duration;

use super::*;

/// A fake page that plays a video: while its screencast runs it sends a
/// frame (ending in 9) every 40 ms; a screenshot (ending in 5 and a counter)
/// answers `Page.captureScreenshot`.
async fn playing_page(seen: mpsc::UnboundedSender<Value>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        let b64 = |b: &[u8]| base64::engine::general_purpose::STANDARD.encode(b);
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        let (mut casting, mut shots) = (false, 0u8);
        let mut video = tokio::time::interval(Duration::from_millis(40));
        loop {
            let out = tokio::select! {
                _ = video.tick(), if casting => frame_msg(&b64(&[0xFF, 0xD8, 9]), 1600.0, 900.0, 42),
                m = ws.next() => {
                    let Some(Ok(TgMessage::Text(text))) = m else { break };
                    let req: Value = serde_json::from_str(&text).unwrap();
                    let _ = seen.send(req.clone());
                    let result = match req["method"].as_str() {
                        Some("Page.startScreencast") => { casting = true; json!({}) }
                        Some("Page.stopScreencast") => { casting = false; json!({}) }
                        Some("Page.captureScreenshot") => {
                            shots = shots.wrapping_add(1);
                            json!({"data": b64(&[0xFF, 0xD8, 5, shots])})
                        }
                        _ => json!({}),
                    };
                    json!({"id": req["id"], "result": result})
                }
            };
            if ws
                .send(TgMessage::Text(out.to_string().into()))
                .await
                .is_err()
            {
                break;
            }
        }
    });
    addr
}

/// Takes the pictures like the dashboard (each is drawn at once) until one
/// ends the way `is_last` wants.
async fn draw_until<S>(client: &mut S, is_last: impl Fn(&[u8]) -> bool)
where
    S: futures::Stream<Item = Result<TgMessage, tokio_tungstenite::tungstenite::Error>>
        + futures::Sink<TgMessage, Error = tokio_tungstenite::tungstenite::Error>
        + Unpin,
{
    let drawn = json!({"t": "drawn"}).to_string();
    loop {
        if let TgMessage::Binary(b) = client.next().await.unwrap().unwrap() {
            client
                .send(TgMessage::Text(drawn.clone().into()))
                .await
                .unwrap();
            if is_last(&b) {
                return;
            }
        }
    }
}

/// On stream-pp one shown room cost ~1.6 cores during a live service, beside
/// the program's OBS (16.12.2026).
#[tokio::test]
async fn a_watched_room_goes_to_screenshots_and_back_on_the_first_input() {
    let (seen_tx, mut seen) = mpsc::unbounded_channel();
    let page_addr = playing_page(seen_tx).await;
    let addr = serve_relay(Cdp::new(page_addr), "T1").await;
    let (mut client, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws"))
        .await
        .unwrap();
    let run = async {
        let opened = std::time::Instant::now();
        draw_until(&mut client, |b| b == [0xFF, 0xD8, 5, 3]).await;
        assert!(
            opened.elapsed() >= Duration::from_secs(10),
            "the screencast runs while the viewer may still be working"
        );
        let click = json!({"t": "m", "type": "mousePressed", "x": 5, "y": 6, "button": "left", "clickCount": 1});
        client
            .send(TgMessage::Text(click.to_string().into()))
            .await
            .unwrap();
        draw_until(&mut client, |b| b == [0xFF, 0xD8, 9]).await;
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
