use super::*;

/// The computer's clock in these tests, and the message of a service that
/// began 10 minutes before it.
const WALL: u64 = 1_797_932_512_033;

fn message(json: serde_json::Value) -> Message {
    serde_json::from_value(json).unwrap()
}

fn state(rev: u64, broadcast: serde_json::Value) -> Message {
    message(serde_json::json!({ "type": "state", "state": {
        "api": 1, "version": "0.3.0", "box": "stream-snv", "rev": rev, "atMs": WALL,
        "program": "pro", "preview": "post", "sources": [], "alerts": [],
        "broadcast": broadcast,
        "recording": { "on": true, "state": "writing", "file": "a.mkv" },
    } }))
}

fn change(rev: u64, set: serde_json::Value) -> Message {
    message(serde_json::json!({ "type": "change", "rev": rev, "atMs": WALL, "set": set }))
}

fn live() -> serde_json::Value {
    serde_json::json!({ "on": true, "by": "companion", "sinceMs": WALL - 600_000, "state": "live" })
}

fn ended(since_ms: u64) -> serde_json::Value {
    serde_json::json!({ "on": false, "by": "page", "sinceMs": since_ms, "state": "off" })
}

/// A view that has read the whole state `broadcast` at `now`.
fn seen(broadcast: serde_json::Value, now: Instant) -> View {
    let mut view = View::default();
    assert_eq!(view.take(state(7, broadcast), now, WALL), Next::Changed);
    view
}

/// An instant that has room before it.
fn later() -> Instant {
    Instant::now() + Duration::from_secs(100_000)
}

#[test]
fn before_the_first_state_streamer_is_not_connected() {
    let mut view = View::default();
    assert_eq!(view.obs_state(), ObsState::of(BroadcastApp::Streamer));
    let now = Instant::now();
    for early in [
        change(1, serde_json::json!({ "broadcast": live() })),
        message(serde_json::json!({ "type": "alive", "rev": 0 })),
    ] {
        assert_eq!(view.take(early, now, WALL), Next::AskState);
        assert!(!view.obs_state().connected);
    }
}

#[test]
fn a_broadcast_that_runs() {
    let view = seen(live(), Instant::now());
    assert_eq!(
        view.obs_state(),
        ObsState {
            connected: true,
            streaming: true,
            recording: true,
            stream_timecode: None,
            output_state: Some("live".into()),
            stopped_deliberately: false,
            stopped_at: None,
            app: BroadcastApp::Streamer,
            wanted: Some(true),
        }
    );
}

/// The point of #488: an outage and a wanted end are told apart by what was
/// asked for, not guessed from the connection.
#[test]
fn an_outage_is_no_end() {
    for word in ["connecting", "retrying", "a word of a newer streamer"] {
        let broadcast = serde_json::json!({ "on": true, "by": "companion", "state": word });
        let s = seen(broadcast, Instant::now()).obs_state();
        assert!(s.connected && !s.streaming, "{word}");
        assert_eq!(s.wanted, Some(true), "{word}");
        assert!(!s.stopped_deliberately, "{word}");
        assert_eq!(s.stopped_at, None, "{word}");
    }
}

#[test]
fn an_end_that_nobody_asked_for_is_no_wanted_end() {
    // The first start, or a streamer that has forgotten what was on.
    let nobody = serde_json::json!({ "on": false, "sinceMs": WALL, "state": "off" });
    let s = seen(nobody, Instant::now()).obs_state();
    assert_eq!(s.wanted, Some(false));
    assert!(!s.stopped_deliberately);
    assert_eq!(s.stopped_at, None);
}

#[test]
fn an_end_counts_from_the_moment_it_was_seen() {
    let now = later();
    let mut view = seen(live(), now);
    // The clock was set back meanwhile: it does not matter.
    let at = now + Duration::from_secs(5);
    let end = change(
        8,
        serde_json::json!({ "broadcast": ended(WALL + 3_600_000) }),
    );
    assert_eq!(view.take(end, at, WALL), Next::Changed);
    let s = view.obs_state();
    assert!(s.connected && !s.streaming);
    assert!(s.stopped_deliberately);
    assert_eq!((s.wanted, s.stopped_at), (Some(false), Some(at)));

    // Another change, and somebody who ends it once more: the same end.
    let soon = at + Duration::from_secs(30);
    view.take(
        change(9, serde_json::json!({ "program": "post" })),
        soon,
        WALL,
    );
    let again = serde_json::json!({ "broadcast": ended(WALL + 30_000) });
    assert_eq!(view.take(change(10, again), soon, WALL), Next::Changed);
    assert_eq!(view.obs_state().stopped_at, Some(at));

    // Begun again: no end any more.
    view.take(
        change(11, serde_json::json!({ "broadcast": live() })),
        soon,
        WALL,
    );
    let s = view.obs_state();
    assert!(s.streaming && !s.stopped_deliberately);
    assert_eq!(s.stopped_at, None);
}

#[test]
fn an_end_from_before_the_connection_is_as_old_as_the_clock_says() {
    let now = later();
    let stopped_at = |b| seen(b, now).obs_state().stopped_at;
    assert_eq!(
        stopped_at(ended(WALL - 60_000)),
        Some(now - Duration::from_secs(60))
    );
    // streamer's clock is ahead of ours.
    assert_eq!(stopped_at(ended(WALL + 60_000)), Some(now));
    // It does not say when: an end nevertheless, only without an age.
    let unknown = serde_json::json!({ "on": false, "by": "page", "state": "off" });
    let s = seen(unknown, now).obs_state();
    assert!(s.stopped_deliberately);
    assert_eq!(s.stopped_at, None);
}

#[test]
fn a_whole_state_again_keeps_the_age_of_the_same_end() {
    let now = later();
    let mut view = seen(live(), now);
    let at = now + Duration::from_secs(5);
    view.take(
        change(8, serde_json::json!({ "broadcast": ended(WALL) })),
        at,
        WALL,
    );

    let soon = at + Duration::from_secs(20);
    assert_eq!(view.take(state(12, ended(WALL)), soon, WALL), Next::Changed);
    assert_eq!(view.obs_state().stopped_at, Some(at), "the same end");

    // Begun and ended again while we missed it: another end.
    view.take(state(20, ended(WALL + 15_000)), soon, WALL + 20_000);
    assert_eq!(
        view.obs_state().stopped_at,
        Some(soon - Duration::from_secs(5))
    );
}

#[test]
fn a_change_has_only_what_is_different() {
    let now = Instant::now();
    let mut view = seen(live(), now);
    let failed = serde_json::json!({ "recording": { "on": true, "state": "failed" } });
    assert_eq!(view.take(change(8, failed), now, WALL), Next::Changed);
    let s = view.obs_state();
    assert!(s.streaming, "the broadcast stays");
    assert!(!s.recording);

    let outage = serde_json::json!({ "broadcast": { "on": true, "state": "retrying" } });
    assert_eq!(view.take(change(9, outage), now, WALL), Next::Changed);
    let writes = serde_json::json!({ "recording": { "on": true, "state": "writing" } });
    assert_eq!(view.take(change(10, writes), now, WALL), Next::Changed);
    let s = view.obs_state();
    assert!(!s.streaming && s.recording);
}

#[test]
fn what_was_missed_is_asked_for() {
    let now = Instant::now();
    let mut view = seen(live(), now);
    let alive = |rev: u64| message(serde_json::json!({ "type": "alive", "rev": rev }));
    assert_eq!(view.take(alive(7), now, WALL), Next::Nothing);
    assert_eq!(view.take(alive(8), now, WALL), Next::AskState);
    for rev in [7, 9] {
        let end = change(rev, serde_json::json!({ "broadcast": ended(WALL) }));
        assert_eq!(view.take(end, now, WALL), Next::AskState);
        assert!(view.obs_state().streaming, "not taken from rev {rev}");
    }
    // The answer has whatever number it has, also a smaller one: streamer
    // began anew.
    assert_eq!(view.take(state(0, live()), now, WALL), Next::Changed);
    assert_eq!(view.take(alive(0), now, WALL), Next::Nothing);
}

#[test]
fn what_is_not_known_is_passed_over() {
    let now = Instant::now();
    let mut view = seen(live(), now);
    for unknown in [
        serde_json::json!({ "type": "result", "id": "7", "ok": true, "rev": 1843 }),
        serde_json::json!({ "type": "error", "error": { "code": "bad_request" } }),
        serde_json::json!({ "type": "something of a newer streamer", "x": 1 }),
    ] {
        let msg = message(unknown);
        assert_eq!(msg, Message::Other);
        assert_eq!(view.take(msg, now, WALL), Next::Nothing);
    }
    assert!(view.obs_state().streaming);
}
