use super::*;
use crate::streamer_test_server::{BOUND, Connection, MockStreamer, live, whole};
use axum::http::StatusCode;
use serde_json::json;

struct Rig {
    mock: MockStreamer,
    client: StreamerClient,
    events: broadcast::Receiver<WsEvent>,
    switch: watch::Sender<RigState>,
}

async fn rig(state: RigState) -> Rig {
    let mock = MockStreamer::start().await;
    let (ws_tx, events) = broadcast::channel(64);
    let (switch, rig) = watch::channel(state);
    let client = StreamerClient::spawn(&format!("{}/", mock.url), ws_tx, rig);
    Rig {
        mock,
        client,
        events,
        switch,
    }
}

impl Rig {
    /// The next event for the page: connected, streaming, wanted.
    async fn event(&mut self) -> (bool, bool, Option<bool>) {
        match tokio::time::timeout(BOUND, self.events.recv())
            .await
            .expect("an event for the page")
            .unwrap()
        {
            WsEvent::ObsStatus {
                connected,
                streaming,
                app,
                wanted,
                ..
            } => {
                assert_eq!(app, BroadcastApp::Streamer);
                (connected, streaming, wanted)
            }
            other => panic!("{other:?}"),
        }
    }

    /// Connected, with a broadcast that is live.
    async fn live(&mut self) -> Connection {
        let c = self.mock.accept().await;
        c.say.send(whole(7, live())).unwrap();
        assert_eq!(self.event().await, (true, true, Some(true)));
        c
    }
}

const NOT_CONNECTED: (bool, bool, Option<bool>) = (false, false, None);

#[test]
fn the_log_says_what_is_new_and_nothing_twice() {
    let mut said = String::new();
    let mut news = |why: &str, was_connected| is_news(&mut said, why.into(), was_connected);
    assert!(news("refused", false));
    assert!(!news("refused", false), "every second the same");
    assert!(news("silent", true));
    assert!(news("silent", true), "it was connected in between");
    assert!(!news("silent", false));
    assert!(news("refused", false));

    let nothing = ObsState::of(BroadcastApp::Streamer);
    let live = ObsState {
        connected: true,
        wanted: Some(true),
        output_state: Some("live".into()),
        ..nothing.clone()
    };
    let recording = ObsState {
        recording: true,
        ..live.clone()
    };
    let said = line(&nothing, &live).unwrap();
    assert!(
        said.contains("wanted=Some(true) state=Some(\"live\")"),
        "{said}"
    );
    assert_eq!(line(&live, &recording), None, "not about the broadcast");
}

#[tokio::test]
async fn the_state_of_streamer_is_followed() {
    let mut r = rig(RigState::On).await;
    assert!(!r.client.get_status().await.connected);

    let mut c = r.live().await;
    assert!(r.client.get_status().await.streaming);

    let outage = json!({ "broadcast": { "on": true, "by": "companion", "state": "retrying" } });
    c.say
        .send(json!({ "type": "change", "rev": 8, "atMs": 0, "set": outage }))
        .unwrap();
    assert_eq!(r.event().await, (true, false, Some(true)));

    // Nothing that concerns restreamer: no event for the page.
    c.say
        .send(json!({ "type": "change", "rev": 9, "atMs": 0, "set": { "program": "post" } }))
        .unwrap();
    // Something was missed: the client asks, and takes the answer.
    c.say.send(json!({ "type": "alive", "rev": 12 })).unwrap();
    assert_eq!(c.hear().await, Some(json!({ "type": "state" })));
    let end = json!({ "on": false, "by": "page", "sinceMs": 1, "state": "off" });
    c.say.send(whole(12, end)).unwrap();
    assert_eq!(r.event().await, (true, false, Some(false)));
    assert!(r.client.get_status().await.stopped_deliberately);
}

/// An end from before the connection is as old as the computer's clock says.
#[tokio::test]
async fn an_old_end_keeps_its_age() {
    let mut r = rig(RigState::On).await;
    let c = r.mock.accept().await;
    let a_moment_ago = u64::try_from(chrono::Utc::now().timestamp_millis()).unwrap() - 5_000;
    let end = json!({ "on": false, "by": "page", "sinceMs": a_moment_ago, "state": "off" });
    c.say.send(whole(3, end)).unwrap();
    assert_eq!(r.event().await, (true, false, Some(false)));
    let ended = r.client.get_status().await.stopped_at.expect("an end");
    let age = ended.elapsed();
    let around = Duration::from_secs(5)..Duration::from_secs(5) + BOUND;
    assert!(around.contains(&age), "{age:?}");
}

#[tokio::test]
async fn a_lost_connection_says_nothing_about_the_broadcast_and_comes_back() {
    let mut r = rig(RigState::On).await;
    let c = r.live().await;
    drop(c);
    assert_eq!(r.event().await, NOT_CONNECTED);
    let status = r.client.get_status().await;
    assert_eq!(status, ObsState::of(BroadcastApp::Streamer));
    r.live().await;
}

#[tokio::test]
async fn a_silent_streamer_is_connected_anew() {
    let mut r = rig(RigState::On).await;
    let mut silent = r.live().await;
    let longer_than_silence = Duration::from_secs(4);
    let quiet = tokio::time::timeout(longer_than_silence, r.events.recv()).await;
    assert!(quiet.is_err(), "a word every second is enough: {quiet:?}");
    // Held open, but it says nothing any more.
    silent.fall_silent();
    let since = Instant::now();
    assert_eq!(r.event().await, NOT_CONNECTED);
    let silence = since.elapsed();
    assert!(silence >= Duration::from_millis(1_900), "{silence:?}");
    assert_eq!(silent.hear().await, None, "the old connection is closed");
    r.live().await;
}

#[tokio::test]
async fn a_message_that_cannot_be_read_ends_the_connection() {
    let mut r = rig(RigState::On).await;
    let mut c = r.live().await;
    c.say.send(json!({ "type": "state", "state": 7 })).unwrap();
    assert!(c.is_hung_up().await);
    assert_eq!(r.event().await, NOT_CONNECTED);
}

#[tokio::test]
async fn a_service_that_is_switched_off_leaves_streamer_alone() {
    let mut r = rig(RigState::Off).await;
    assert!(r.mock.is_left_alone().await, "no connection while off");
    let refused = r.client.broadcast(true, "restreamer-page").await;
    assert_eq!(refused, Err(NotDone::SwitchedOff));
    assert!(r.mock.commands().is_empty());

    r.switch.send_replace(RigState::On);
    let mut c = r.live().await;
    r.switch.send_replace(RigState::Off);
    assert!(c.is_hung_up().await);
    assert_eq!(r.event().await, NOT_CONNECTED);
    assert!(r.mock.is_left_alone().await);
}

#[tokio::test]
async fn a_dropped_client_hangs_up() {
    let mut r = rig(RigState::On).await;
    let mut c = r.live().await;
    drop(r.client);
    assert!(c.is_hung_up().await);
    assert!(r.mock.is_left_alone().await);
}

#[tokio::test]
async fn a_command_goes_in_the_name_of_who_asked() {
    let r = rig(RigState::On).await;
    assert_eq!(r.client.broadcast(true, "restreamer-page").await, Ok(()));
    assert_eq!(r.client.broadcast(false, "restreamer-ci").await, Ok(()));
    assert_eq!(
        r.mock.commands(),
        [
            ("restreamer-page".to_string(), json!({ "on": true })),
            ("restreamer-ci".to_string(), json!({ "on": false })),
        ]
    );
}

#[tokio::test]
async fn a_refusal_comes_back_as_streamer_said_it() {
    let r = rig(RigState::On).await;
    r.mock.refuse(
        StatusCode::FORBIDDEN,
        "people_only",
        "this client is a tool",
    );
    assert_eq!(
        r.client.broadcast(true, "restreamer-ci").await,
        Err(NotDone::Refused {
            status: 403,
            code: "people_only".into(),
            message: "this client is a tool".into(),
        })
    );
}

#[tokio::test]
async fn no_streamer_is_no_answer() {
    let nobody = {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        format!("http://{}", l.local_addr().unwrap())
    };
    let (ws_tx, _events) = broadcast::channel(4);
    let (_switch, rig) = watch::channel(RigState::On);
    let client = StreamerClient::spawn(&nobody, ws_tx, rig);
    let done = client.broadcast(true, "restreamer-page").await;
    assert!(matches!(done, Err(NotDone::NoAnswer(_))), "{done:?}");
    assert!(!client.get_status().await.connected);
}
