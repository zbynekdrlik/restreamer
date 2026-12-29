//! #408: a deliberate OBS stop is announced to the VPS as the end of the
//! source, once every chunk is on S3; nothing else ever is.

use super::*;
use crate::broadcast_app::BroadcastClient;
use crate::obs::ObsState;
use std::sync::Arc;
use tokio::sync::RwLock;
use wiremock::matchers::{body_json, header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// The ingest is gone, OBS is connected and stopped on purpose at `at`,
/// every chunk of event 7 is on S3 up to chunk 41.
fn stopped_at(at: Instant) -> Inputs {
    Inputs {
        event_id: 7,
        obs_connected: true,
        obs_stopped_at: Some(at),
        wanted: None,
        delivered_since: None,
        pending_uploads: 0,
        last_sent_chunk: Some(41),
    }
}

/// OBS stopped at the epoch of these tests.
fn stopped() -> Inputs {
    stopped_at(epoch())
}

fn epoch() -> Instant {
    static EPOCH: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    *EPOCH.get_or_init(Instant::now)
}

/// A tracker that has seen the ingest gone since `t0`.
fn settled(t0: Instant) -> Tracker {
    let mut t = Tracker::default();
    assert_eq!(t.due(t0, &stopped()), None, "never before SETTLE");
    t
}

#[test]
fn the_end_is_due_once_the_ingest_has_been_gone_for_the_settle_time() {
    let t0 = epoch();
    let mut t = settled(t0);
    assert_eq!(
        t.due(t0 + SETTLE - Duration::from_millis(1), &stopped()),
        None
    );
    assert_eq!(t.due(t0 + SETTLE, &stopped()), Some(41));
}

#[test]
fn nothing_is_due_unless_obs_is_connected_and_stopped_on_purpose() {
    let t0 = epoch();
    let later = t0 + SETTLE * 2;
    for inputs in [
        Inputs {
            obs_connected: false,
            ..stopped()
        },
        Inputs {
            obs_stopped_at: None,
            ..stopped()
        },
        Inputs {
            pending_uploads: 1,
            ..stopped()
        },
        Inputs {
            last_sent_chunk: None,
            ..stopped()
        },
    ] {
        let mut t = Tracker::default();
        assert_eq!(t.due(t0, &inputs), None);
        assert_eq!(t.due(later, &inputs), None, "{inputs:?}");
    }
}

/// The operator stops the stream and quits OBS within seconds: the
/// websocket is gone by the announcing tick, but the stop was seen.
#[test]
fn obs_quitting_right_after_a_deliberate_stop_still_ends_the_source() {
    let t0 = epoch();
    let mut t = settled(t0);
    let obs_gone = Inputs {
        obs_connected: false,
        obs_stopped_at: None,
        ..stopped()
    };
    assert_eq!(t.due(t0 + SETTLE, &obs_gone), Some(41));
}

/// An OBS stop is the cause only of a disconnect at about the same time:
/// one long before (CI's ffmpeg publisher dropping hours after OBS was
/// stopped) or long after is an outage.
#[test]
fn the_obs_stop_must_match_the_disconnect() {
    let t0 = epoch() + Duration::from_secs(3600);
    for (obs_stop, due) in [
        (t0 - MATCH_WINDOW, true),
        (t0 + MATCH_WINDOW, true),
        (t0 - MATCH_WINDOW - Duration::from_millis(1), false),
        (t0 + MATCH_WINDOW + Duration::from_millis(1), false),
    ] {
        let mut t = Tracker::default();
        let inputs = stopped_at(obs_stop);
        assert_eq!(t.due(t0, &inputs), None);
        assert_eq!(
            t.due(t0 + SETTLE, &inputs).is_some(),
            due,
            "OBS stop {:?} from the disconnect",
            obs_stop.duration_since(t0).max(t0.duration_since(obs_stop))
        );
    }
}

/// streamer says itself that the broadcast was ended (#488): also minutes
/// into an outage. Only an end from before says nothing about the publisher
/// that dropped now.
#[test]
fn an_end_of_streamer_counts_also_long_after_the_disconnect() {
    let t0 = epoch() + Duration::from_secs(3600);
    for (end, due) in [
        (t0 - MATCH_WINDOW - Duration::from_millis(1), false),
        (t0 - MATCH_WINDOW, true),
        (t0 + Duration::from_secs(600), true),
    ] {
        let mut t = Tracker::default();
        t.publisher_connected();
        let outage = Inputs {
            obs_stopped_at: None,
            wanted: Some(true),
            ..stopped()
        };
        assert_eq!(t.due(t0, &outage), None);
        assert_eq!(t.due(t0 + SETTLE, &outage), None, "an outage is no end");
        let ended = Inputs {
            wanted: Some(false),
            ..stopped_at(end)
        };
        let now = t0 + Duration::from_secs(601);
        assert_eq!(t.due(now, &ended).is_some(), due, "{:?}", end.max(t0) - t0);
    }
}

/// restreamer was away when streamer's broadcast ended: the end counts when
/// it belongs to this delivery, not to one before it.
#[test]
fn an_end_of_streamer_from_before_the_watch_counts_for_its_own_delivery() {
    let t0 = epoch() + Duration::from_secs(3600);
    let end = t0 - Duration::from_secs(300);
    let moment = Duration::from_millis(1);
    for (delivered_since, due) in [
        (None, false),
        (Some(end + moment), false),
        (Some(end), true),
        (Some(end - moment), true),
    ] {
        let mut t = Tracker::default();
        let inputs = Inputs {
            wanted: Some(false),
            delivered_since,
            ..stopped_at(end)
        };
        assert_eq!(t.due(t0, &inputs), None);
        let said = t.due(t0 + SETTLE, &inputs);
        assert_eq!(said.is_some(), due, "{delivered_since:?}");
    }
}

/// The operator ends it and begins again before the publisher is back.
#[test]
fn a_broadcast_that_is_asked_for_again_has_no_end() {
    let t0 = epoch();
    let ended = Inputs {
        wanted: Some(false),
        ..stopped()
    };
    let again = Inputs {
        obs_stopped_at: None,
        wanted: Some(true),
        ..stopped()
    };
    let mut t = Tracker::default();
    t.publisher_connected();
    assert_eq!(t.due(t0, &ended), None);
    assert_eq!(t.due(t0 + SETTLE, &ended), Some(41));
    assert!(t.accepted(41));
    assert_eq!(t.due(t0 + SETTLE * 2, &again), None);
    assert_eq!(t.due(t0 + SETTLE * 3, &again), None);
    let ended_again = Inputs {
        wanted: Some(false),
        ..stopped_at(t0 + SETTLE * 4)
    };
    assert_eq!(t.due(t0 + SETTLE * 4, &ended_again), Some(41));
    assert!(t.accepted(41), "another end, with a row of its own");
}

#[test]
fn a_connected_ingest_is_never_an_end_and_starts_over() {
    let t0 = epoch();
    let mut t = settled(t0);
    t.publisher_connected();
    // The gone-since clock restarted at the next disconnect, and what OBS
    // reported at the old one no longer counts.
    let t1 = t0 + SETTLE * 3;
    let obs_gone = Inputs {
        obs_connected: false,
        obs_stopped_at: None,
        ..stopped()
    };
    assert_eq!(t.due(t1, &obs_gone), None);
    assert_eq!(t.due(t1 + SETTLE, &obs_gone), None);
    let mut t = settled(t0);
    t.publisher_connected();
    assert_eq!(t.due(t1, &stopped()), None);
    assert_eq!(t.due(t1 + SETTLE, &stopped()), Some(41));
}

#[test]
fn an_accepted_end_is_announced_again_only_when_a_late_chunk_raised_it() {
    let t0 = epoch();
    let mut t = settled(t0);
    let later = t0 + SETTLE;
    assert_eq!(t.due(later, &stopped()), Some(41));
    assert!(t.accepted(41), "the first announcement of this stop");
    assert_eq!(t.due(later, &stopped()), None);
    let raised = Inputs {
        last_sent_chunk: Some(42),
        ..stopped()
    };
    assert_eq!(t.due(later, &raised), Some(42));
    assert!(!t.accepted(42), "a re-announcement of the same stop");
    assert_eq!(t.due(later, &raised), None);
}

#[test]
fn a_restart_after_an_announced_stop_announces_the_next_stop_again() {
    let t0 = epoch();
    let mut t = settled(t0);
    assert_eq!(t.due(t0 + SETTLE, &stopped()), Some(41));
    assert!(t.accepted(41));
    t.publisher_connected();
    let t1 = t0 + SETTLE * 4;
    assert_eq!(t.due(t1, &stopped()), None);
    assert_eq!(t.due(t1 + SETTLE, &stopped()), Some(41));
    assert!(t.accepted(41), "a new stop records its own row");
}

#[test]
fn another_event_starts_over() {
    let t0 = epoch();
    let mut t = settled(t0);
    assert_eq!(t.due(t0 + SETTLE, &stopped()), Some(41));
    assert!(t.accepted(41));
    let other = Inputs {
        event_id: 8,
        ..stopped()
    };
    assert_eq!(t.due(t0 + SETTLE, &other), None, "a new event settles anew");
    assert_eq!(t.due(t0 + SETTLE * 2, &other), Some(41));
}

#[tokio::test]
async fn announce_posts_the_end_with_the_vps_token() {
    let vps = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/source"))
        .and(header("authorization", "Bearer vps-token"))
        .and(body_json(serde_json::json!({ "ended_at_chunk_id": 41 })))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&vps)
        .await;
    announce(&vps.uri(), "vps-token", Some(41)).await.unwrap();
}

#[tokio::test]
async fn an_old_vps_without_the_route_is_an_error() {
    let vps = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&vps)
        .await;
    let err = announce(&vps.uri(), "vps-token", Some(41))
        .await
        .unwrap_err();
    assert!(err.contains("404"), "{err}");
}

struct Rig {
    watch: SourceEndWatch,
    audit_rx: tokio::sync::mpsc::Receiver<AuditRow>,
    vps: MockServer,
    event_id: i64,
}

/// A delivering event with chunks 1..=3 on S3, its VPS on a mock server,
/// the ingest gone, and OBS in `obs`.
async fn rig(obs: Option<ObsState>) -> Rig {
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    let event_id = db::upsert_streaming_event(&pool, "PP-live").await.unwrap();
    db::set_delivering_activated(&pool, event_id, true)
        .await
        .unwrap();
    for n in 0..3 {
        let id = db::insert_chunk(&pool, event_id, &format!("/tmp/{n}.bin"), 10, "m", 2000)
            .await
            .unwrap();
        db::set_chunk_sent(&pool, id).await.unwrap();
    }
    let vps = MockServer::start().await;
    db::create_delivery_instance(
        &pool,
        1,
        "rs-delivery-evt1",
        "127.0.0.1",
        "cpx32",
        Some(event_id),
        "vps-token",
    )
    .await
    .unwrap();
    let (audit_tx, audit_rx) = tokio::sync::mpsc::channel(16);
    let watch = SourceEndWatch {
        pool,
        inpoint: InpointState::new(),
        app: Arc::new(RwLock::new(
            obs.map(|s| Arc::new(BroadcastClient::Fixed(s))),
        )),
        audit_tx,
        vps_port: vps.address().port(),
        auto_stop: None,
    };
    Rig {
        watch,
        audit_rx,
        vps,
        event_id,
    }
}

/// OBS stopped on purpose just now (the rig's ingest is already gone).
fn deliberately_stopped() -> ObsState {
    ObsState {
        connected: true,
        stopped_deliberately: true,
        stopped_at: Some(Instant::now()),
        ..ObsState::default()
    }
}

#[tokio::test]
async fn a_deliberate_stop_is_announced_once_and_recorded_once() {
    let mut r = rig(Some(deliberately_stopped())).await;
    Mock::given(method("POST"))
        .and(path("/api/source"))
        .and(header("authorization", "Bearer vps-token"))
        .and(body_json(serde_json::json!({ "ended_at_chunk_id": 3 })))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&r.vps)
        .await;
    let mut tracker = Tracker::default();
    let t0 = epoch();
    assert_eq!(r.watch.tick(&mut tracker, t0).await, None, "settling");
    assert_eq!(r.watch.tick(&mut tracker, t0 + SETTLE).await, Some(3));
    assert_eq!(r.watch.tick(&mut tracker, t0 + SETTLE * 2).await, None);

    let row = r.audit_rx.try_recv().expect("one audit row");
    assert_eq!(row.action, Action::SourceStoppedDeliberately);
    assert_eq!(row.event_id, Some(r.event_id));
    // #446 rework: a trail row only (the window lives on the instance row).
    assert_eq!(row.detail, serde_json::json!({ "ended_at_chunk_id": 3 }));
    assert!(r.audit_rx.try_recv().is_err(), "recorded once");
}

#[tokio::test]
async fn no_announcement_without_a_deliberate_stop_or_a_delivering_event() {
    for obs in [
        None,
        Some(ObsState {
            connected: true,
            ..ObsState::default()
        }),
    ] {
        let mut r = rig(obs).await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&r.vps)
            .await;
        let mut tracker = Tracker::default();
        let t0 = epoch();
        r.watch.tick(&mut tracker, t0).await;
        assert_eq!(r.watch.tick(&mut tracker, t0 + SETTLE).await, None);
        assert!(r.audit_rx.try_recv().is_err());
    }

    let mut r = rig(Some(deliberately_stopped())).await;
    db::set_delivering_activated(&r.watch.pool, r.event_id, false)
        .await
        .unwrap();
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&r.vps)
        .await;
    let mut tracker = Tracker::default();
    let t0 = epoch();
    r.watch.tick(&mut tracker, t0).await;
    assert_eq!(r.watch.tick(&mut tracker, t0 + SETTLE).await, None);
    assert!(r.audit_rx.try_recv().is_err());
}

#[tokio::test]
async fn a_refused_announcement_is_retried_and_not_recorded() {
    let mut r = rig(Some(deliberately_stopped())).await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(503))
        .up_to_n_times(1)
        .mount(&r.vps)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&r.vps)
        .await;
    let mut tracker = Tracker::default();
    let t0 = epoch();
    r.watch.tick(&mut tracker, t0).await;
    assert_eq!(r.watch.tick(&mut tracker, t0 + SETTLE).await, None, "503");
    assert!(
        r.audit_rx.try_recv().is_err(),
        "nothing recorded on a refusal"
    );
    assert_eq!(r.watch.tick(&mut tracker, t0 + SETTLE * 2).await, Some(3));
    assert_eq!(
        r.audit_rx.try_recv().unwrap().action,
        Action::SourceStoppedDeliberately
    );
}

/// While a publisher is connected nothing is announced (and the DB is not
/// read); a stop after it settles anew.
#[tokio::test]
async fn a_live_publisher_is_never_an_end() {
    let mut r = rig(Some(deliberately_stopped())).await;
    Mock::given(method("POST"))
        .and(path("/api/source"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&r.vps)
        .await;
    let mut tracker = Tracker::default();
    let t0 = Instant::now();
    r.watch.inpoint.set_connected(true);
    assert_eq!(r.watch.tick(&mut tracker, t0).await, None);
    assert_eq!(r.watch.tick(&mut tracker, t0 + SETTLE * 2).await, None);
    assert!(r.audit_rx.try_recv().is_err());

    r.watch.inpoint.set_connected(false);
    let t1 = Instant::now();
    assert_eq!(r.watch.tick(&mut tracker, t1).await, None, "settling");
    assert_eq!(r.watch.tick(&mut tracker, t1 + SETTLE).await, Some(3));
}

/// One resume per connect: nothing is owed before a publisher connects, the
/// first tick of a connect owes one, taking it clears it, and a failed read
/// re-queues it.
#[test]
fn a_resume_is_owed_once_per_connect_and_requeued_on_a_failed_read() {
    let mut tracker = Tracker::default();
    assert!(!tracker.take_resume(), "a resume owed with no connect");

    tracker.publisher_connected();
    tracker.publisher_connected();
    assert!(tracker.take_resume());
    assert!(!tracker.take_resume(), "taken twice for one connect");

    tracker.requeue_resume();
    assert!(tracker.take_resume(), "a re-queued resume was lost");
    assert!(!tracker.take_resume());
}

/// #488: with streamer the end comes from the state itself. An outage of its
/// connection to us is no end; only what a person asked for is one.
#[tokio::test]
async fn a_wanted_end_in_streamer_is_announced_and_its_outage_is_not() {
    use crate::streamer_test_server::{BOUND, MockStreamer, live, whole};
    let mut streamer = MockStreamer::start().await;
    let r = rig(None).await;
    let mut config = rs_core::config::Config::for_testing();
    config.broadcast.app = rs_core::broadcast::BroadcastApp::Streamer;
    config.broadcast.streamer_url = streamer.url.clone();
    let (ws_tx, mut events) = tokio::sync::broadcast::channel(16);
    let (_switch, on) = tokio::sync::watch::channel(rs_core::rig::RigState::On);
    let client = BroadcastClient::spawn(&config, ws_tx, on).unwrap();
    *r.watch.app.write().await = Some(Arc::new(client));
    let mut seen = async |wanted: bool, streaming: bool| {
        let is_it = |e| matches!(e, rs_core::models::WsEvent::ObsStatus { wanted: Some(w), streaming: s, .. } if (w, s) == (wanted, streaming));
        tokio::time::timeout(BOUND, async {
            while !is_it(events.recv().await.unwrap()) {}
        })
        .await
        .expect("streamer's state arrives");
    };
    Mock::given(method("POST"))
        .and(path("/api/source"))
        .and(body_json(serde_json::json!({ "ended_at_chunk_id": 3 })))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&r.vps)
        .await;

    let c = streamer.accept().await;
    c.say.send(whole(1, live())).unwrap();
    seen(true, true).await;
    // It was live ten minutes ago: the end comes long after the outage began.
    let mut tracker = Tracker::default();
    let t0 = Instant::now() - Duration::from_secs(600);
    r.watch.inpoint.set_connected(true);
    r.watch.tick(&mut tracker, t0).await;
    let broadcast = |rev: u64, broadcast: serde_json::Value| {
        let set = serde_json::json!({ "broadcast": broadcast });
        let change = serde_json::json!({ "type": "change", "rev": rev, "atMs": 0, "set": set });
        c.say.send(change).unwrap();
    };

    // The connection to us is lost: chunks run out on the server, which
    // shows the clip. Nothing is announced.
    let retrying = serde_json::json!({ "on": true, "by": "companion", "state": "retrying" });
    broadcast(2, retrying);
    seen(true, false).await;
    r.watch.inpoint.set_connected(false);
    let gone = t0 + Duration::from_secs(60);
    r.watch.tick(&mut tracker, gone).await;
    assert_eq!(r.watch.tick(&mut tracker, gone + SETTLE).await, None);

    // Minutes later it is still away, and a person ends it.
    let end = serde_json::json!({ "on": false, "by": "page", "sinceMs": 1, "state": "off" });
    broadcast(3, end);
    seen(false, false).await;
    assert_eq!(r.watch.tick(&mut tracker, Instant::now()).await, Some(3));
}
