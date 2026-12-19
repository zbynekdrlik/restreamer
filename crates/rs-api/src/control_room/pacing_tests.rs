//! #465: a watched room costs ~1.6 cores while its screencast runs.

use super::*;
use tokio::sync::mpsc;

const MS: Duration = Duration::from_millis(1);
const WATCHES: &str = "the viewer only watches: screenshots instead of the screencast";

fn timing() -> Timing {
    Timing {
        watch_after: 1000 * MS,
        moving: (4, 200 * MS),
        shot_every: 100 * MS,
        still: (2, 300 * MS),
        shot_lost: 500 * MS,
    }
}

/// A pacer with a clock of its own, in ms since it started.
struct Run {
    p: Pacer,
    t0: Instant,
}

impl Run {
    fn new() -> Self {
        let t0 = Instant::now();
        let mut p = Pacer::new(timing(), t0);
        assert_eq!(p.restart(), Step::StartScreencast);
        Self { p, t0 }
    }
    fn at(&self, ms: u32) -> Instant {
        self.t0 + ms * MS
    }
    /// `n` frames, 25 ms apart, the last one at `end`, each drawn at once.
    fn frames(&mut self, n: u32, end: u32) {
        for i in (0..n).rev() {
            assert!(self.p.frame(1, self.at(end - i * 25)));
            assert_eq!(self.p.drawn(), Some(Step::Ack(1)));
        }
    }
    fn tick(&mut self, ms: u32) -> Option<Step> {
        self.p.tick(self.at(ms), true)
    }
    fn shot(&mut self, data: &str, ms: u32) -> (bool, Option<Step>) {
        self.p.shot(data, self.at(ms))
    }
    /// A room whose viewer only watches since 1000 ms.
    fn watching() -> Self {
        let mut r = Self::new();
        r.frames(4, 1000);
        assert_eq!(r.tick(1000), Some(Step::StopScreencast));
        assert_eq!(r.p.note.take(), Some(WATCHES));
        r
    }
}

#[test]
fn the_defaults_match_the_measurement_on_stream_pp() {
    let t = Timing::default();
    assert_eq!(t.watch_after, Duration::from_secs(10));
    assert_eq!(t.moving, (8, Duration::from_secs(2)));
    assert_eq!(t.shot_every, Duration::from_millis(200));
    assert_eq!(t.still, (4, Duration::from_secs(2)));
    assert_eq!(t.shot_lost, Duration::from_secs(3));
}

#[test]
fn a_moving_page_nobody_touches_goes_to_screenshots() {
    let mut r = Run::new();
    r.frames(4, 999);
    assert_eq!(r.tick(999), None, "not yet without input for long enough");
    assert_eq!(r.tick(1000), Some(Step::StopScreencast));
    assert_eq!(r.tick(1000), Some(Step::Screenshot));
    assert_eq!(r.tick(1050), None, "one screenshot at a time");
}

#[test]
fn input_keeps_the_screencast() {
    let mut r = Run::new();
    assert_eq!(r.p.input(r.at(500)), None, "it runs already");
    assert_eq!(r.p.note, None);
    r.frames(4, 1400);
    assert_eq!(r.tick(1499), None);
    assert_eq!(r.tick(1500), Some(Step::StopScreencast));
}

#[test]
fn a_still_page_keeps_the_screencast() {
    let mut r = Run::new();
    r.frames(3, 1000);
    assert_eq!(r.tick(1000), None, "3 frames in 200 ms are too few");
    // Enough frames, but not in the last 200 ms.
    let mut r = Run::new();
    r.frames(4, 1000);
    assert_eq!(r.tick(1126), None, "the first of them is 201 ms old");
    let mut r = Run::new();
    r.frames(4, 1000);
    assert_eq!(r.tick(1125), Some(Step::StopScreencast), "200 ms old");
}

#[test]
fn the_next_screenshot_waits_for_the_interval_and_for_the_drawing() {
    let mut r = Run::watching();
    assert_eq!(r.tick(1000), Some(Step::Screenshot));
    assert_eq!(r.shot("a", 1020), (true, None));
    assert_eq!(r.tick(1100), None, "the dashboard has not drawn it yet");
    assert_eq!(r.p.drawn(), None, "a screenshot has no ack");
    assert_eq!(r.tick(1100), Some(Step::Screenshot));
    assert_eq!(r.shot("b", 1110), (true, None));
    assert_eq!(r.p.drawn(), None);
    assert_eq!(r.tick(1199), None, "99 ms after the last one");
    assert_eq!(r.tick(1200), Some(Step::Screenshot));
}

#[test]
fn a_frame_still_being_drawn_holds_the_first_screenshot_back() {
    let mut r = Run::new();
    r.frames(4, 1000);
    assert!(r.p.frame(1, r.at(1000)));
    assert_eq!(r.tick(1000), Some(Step::StopScreencast));
    assert_eq!(r.tick(1000), None);
    assert_eq!(r.p.drawn(), None, "its screencast is over: nothing to ack");
    assert_eq!(r.tick(1000), Some(Step::Screenshot));
}

#[test]
fn a_late_frame_of_the_stopped_screencast_is_dropped() {
    let mut r = Run::watching();
    assert!(!r.p.frame(1, r.at(1010)));
    assert_eq!(r.tick(1010), Some(Step::Screenshot), "and not waited for");
}

#[test]
fn the_first_input_brings_the_screencast_back() {
    let mut r = Run::watching();
    assert_eq!(r.tick(1000), Some(Step::Screenshot));
    assert_eq!(r.p.input(r.at(1010)), Some(Step::StartScreencast));
    assert_eq!(
        r.p.note.take(),
        Some("the viewer is back: screencast again")
    );
    assert_eq!(
        r.shot("late", 1020),
        (false, None),
        "the screenshot asked for before is too late"
    );
    r.frames(4, 2009);
    assert_eq!(r.tick(2009), None);
    assert_eq!(r.tick(2010), Some(Step::StopScreencast), "and so on");
    assert_eq!(r.shot("late", 2010), (true, None));
}

#[test]
fn a_page_that_stands_still_gets_its_screencast_back() {
    let mut r = Run::watching();
    assert_eq!(r.shot("a", 1050), (true, None));
    assert_eq!(r.p.drawn(), None);
    assert_eq!(r.shot("a", 1150), (false, None), "shown already");
    assert_eq!(r.tick(1150), Some(Step::Screenshot), "nothing to draw");
    assert_eq!(r.shot("a", 1299), (false, None), "watching for 299 ms");
    assert_eq!(r.shot("a", 1300), (false, Some(Step::StartScreencast)));
    assert_eq!(
        r.p.note.take(),
        Some("the page stands still: screencast again")
    );
    // It moves again: not back to screenshots before another second.
    r.frames(4, 2299);
    assert_eq!(r.tick(2299), None);
    assert_eq!(r.tick(2300), Some(Step::StopScreencast));
}

/// A clock on the page changes the picture once a second: the screencast
/// costs less than five screenshots a second for it.
#[test]
fn a_page_that_hardly_changes_counts_as_still() {
    let mut r = Run::watching();
    assert_eq!(r.shot("a", 1050), (true, None));
    assert_eq!(r.shot("b", 1300), (true, None), "2 new ones in 300 ms");
    assert_eq!(r.shot("b", 1350), (false, None), "the first is 300 ms old");
    assert_eq!(r.shot("c", 1599), (true, None));
    assert_eq!(r.shot("c", 1601), (false, Some(Step::StartScreencast)));
    let mut r = Run::watching();
    assert_eq!(
        r.shot("a", 1400),
        (true, Some(Step::StartScreencast)),
        "the dashboard still gets the last picture"
    );
}

#[test]
fn a_lost_screenshot_brings_the_screencast_back_for_a_while() {
    let mut r = Run::watching();
    assert_eq!(r.tick(1000), Some(Step::Screenshot));
    assert_eq!(r.tick(1499), None);
    assert_eq!(r.tick(1500), Some(Step::StartScreencast));
    assert_eq!(
        r.p.note.take(),
        Some("no screenshot came: screencast again")
    );
    r.frames(4, 2499);
    assert_eq!(r.tick(2499), None, "not before another second");
    assert_eq!(r.tick(2500), Some(Step::StopScreencast));
}

#[test]
fn a_late_refusal_changes_nothing_once_the_screencast_is_back() {
    let mut r = Run::watching();
    assert_eq!(r.tick(1000), Some(Step::Screenshot));
    assert_eq!(r.p.input(r.at(1010)), Some(Step::StartScreencast));
    r.p.note = None;
    assert_eq!(r.p.shot_failed(r.at(1020)), None);
    assert_eq!(r.p.note, None);
}

/// A `drawn` that never comes must not stop the pictures for good.
#[test]
fn a_picture_never_drawn_brings_the_screencast_back() {
    let mut r = Run::watching();
    assert_eq!(r.tick(1100), Some(Step::Screenshot));
    assert_eq!(r.shot("a", 1110), (true, None));
    assert_eq!(r.tick(1599), None);
    assert_eq!(r.tick(1600), Some(Step::StartScreencast));
    r.frames(4, 2600);
    assert_eq!(r.tick(2600), Some(Step::StopScreencast));
    assert_eq!(r.tick(2600), Some(Step::Screenshot), "no longer waited for");
    // The same for a frame of the screencast, before any screenshot.
    let mut r = Run::new();
    r.frames(4, 1000);
    assert!(r.p.frame(1, r.at(1000)));
    assert_eq!(r.tick(1000), Some(Step::StopScreencast));
    assert_eq!(r.tick(1499), None);
    assert_eq!(r.tick(1500), Some(Step::StartScreencast));
}

/// A screenshot puts its own viewport on the page for a moment: never under
/// the hands of a second viewer.
#[test]
fn a_tab_with_a_second_viewer_keeps_its_screencast() {
    let mut r = Run::new();
    r.frames(4, 1000);
    assert_eq!(r.p.tick(r.at(1000), false), None);
    assert_eq!(r.p.note, None);
    let mut r = Run::watching();
    assert_eq!(r.p.tick(r.at(1000), false), Some(Step::StartScreencast));
    assert_eq!(
        r.p.note.take(),
        Some("another viewer came: screencast again")
    );
}

/// Chrome answers a start of a running screencast with "Screencast is already
/// active" and goes on waiting for the acks of its old frames: the room froze.
#[test]
fn a_restart_stops_the_running_screencast_first() {
    let mut r = Run::new();
    r.frames(4, 1000);
    assert!(r.p.frame(1, r.at(1000)));
    assert_eq!(r.p.restart(), Step::RestartScreencast);
    assert_eq!(r.p.note, None, "no change worth a line");
    assert_eq!(r.p.drawn(), None, "the new one never waits for this frame");
    assert_eq!(r.tick(1000), None, "its frames do not count");
    let mut r = Run::watching();
    assert_eq!(r.p.restart(), Step::StartScreencast, "stopped already");
    assert_eq!(r.p.restart(), Step::RestartScreencast);
}

#[test]
fn the_requests_chrome_gets() {
    let cast = json!({"format": "jpeg", "quality": 75, "maxWidth": 2560, "maxHeight": 1600});
    let start = ("Page.startScreencast", cast);
    let stop = ("Page.stopScreencast", json!({}));
    assert_eq!(Step::RestartScreencast.requests(), vec![stop, start]);
    assert_eq!(
        Step::StartScreencast.requests(),
        Step::RestartScreencast.requests()[1..]
    );
    assert_eq!(
        Step::StopScreencast.requests(),
        Step::RestartScreencast.requests()[..1]
    );
    assert_eq!(
        Step::Ack(7).requests(),
        [("Page.screencastFrameAck", json!({"sessionId": 7}))]
    );
    let shot = Step::Screenshot.requests();
    assert_eq!(shot.len(), 1);
    assert_eq!(shot[0].0, "Page.captureScreenshot");
    assert_eq!(
        (&shot[0].1["format"], &shot[0].1["quality"]),
        (&json!("jpeg"), &json!(75))
    );
}

/// A [`Frames`] whose viewer already watches, and the requests it sends.
fn watching_frames(shown: ShownTabs) -> (Frames, mpsc::UnboundedReceiver<String>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let t = Timing {
        watch_after: Duration::ZERO,
        moving: (1, Duration::from_secs(60)),
        shot_every: 10 * MS,
        // Not within a test: only what it does brings the screencast back.
        shot_lost: Duration::from_secs(60),
        ..timing()
    };
    let f = Frames::new(t, tx, Arc::default(), "T1", shown);
    f.restart();
    assert!(f.frame(1));
    f.drawn();
    (f, rx)
}

async fn next(rx: &mut mpsc::UnboundedReceiver<String>) -> Value {
    let m = tokio::time::timeout(Duration::from_secs(10), rx.recv())
        .await
        .expect("no request")
        .unwrap();
    serde_json::from_str(&m).unwrap()
}

/// Runs the pace until a request of this method comes; returns it.
async fn pace_until(f: &Frames, rx: &mut mpsc::UnboundedReceiver<String>, method: &str) -> Value {
    let mut pace = Box::pin(f.pace());
    loop {
        tokio::select! {
            _ = &mut pace => unreachable!(),
            m = next(rx) => if m["method"] == method { return m },
        }
    }
}

#[tokio::test]
async fn frames_match_the_answer_of_their_own_screenshot() {
    let (f, mut rx) = watching_frames(ShownTabs::default());
    assert_eq!(next(&mut rx).await["method"], "Page.startScreencast");
    assert_eq!(next(&mut rx).await["method"], "Page.screencastFrameAck");
    let ask = pace_until(&f, &mut rx, "Page.captureScreenshot").await;

    let id = ask["id"].as_u64().unwrap();
    assert_eq!(f.shot(&json!({"method": "Page.loadEventFired"})), None);
    assert_eq!(f.shot(&json!({"id": id + 1, "result": {}})), None);
    let data = base64::engine::general_purpose::STANDARD.encode([0xFF, 0xD8, 5]);
    let reply = json!({"id": id, "result": {"data": data}});
    let picture = Some(vec![0xFF, 0xD8, 5]);
    let resized = false;
    assert_eq!(f.shot(&reply), Some(Shot { picture, resized }));
    assert_eq!(f.shot(&reply), None, "answered once");
    assert_eq!(f.shot(&json!({"result": {}})), None, "nothing is awaited");
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn a_refused_screenshot_brings_the_screencast_back() {
    for reply in [
        json!({"error": {"code": -32000, "message": "Unable to capture screenshot"}}),
        json!({"result": {"data": ""}}),
        json!({"result": {"data": "%%%"}}),
    ] {
        let (f, mut rx) = watching_frames(ShownTabs::default());
        let ask = pace_until(&f, &mut rx, "Page.captureScreenshot").await;
        let mut reply = reply.clone();
        reply["id"] = ask["id"].clone();
        let (picture, resized) = (None, false);
        assert_eq!(f.shot(&reply), Some(Shot { picture, resized }), "{reply}");
        assert_eq!(next(&mut rx).await["method"], "Page.startScreencast");
    }
}

#[tokio::test]
async fn input_and_restart_start_the_screencast() {
    let (f, mut rx) = watching_frames(ShownTabs::default());
    f.input();
    assert_eq!(next(&mut rx).await["method"], "Page.startScreencast");
    assert_eq!(next(&mut rx).await["method"], "Page.screencastFrameAck");
    assert!(rx.try_recv().is_err(), "live already");
    f.restart();
    assert_eq!(next(&mut rx).await["method"], "Page.stopScreencast");
    assert_eq!(next(&mut rx).await["method"], "Page.startScreencast");
    assert!(f.frame(2));
    pace_until(&f, &mut rx, "Page.stopScreencast").await;
    assert!(!f.frame(2), "a late frame");
    f.input();
    assert_eq!(next(&mut rx).await["method"], "Page.startScreencast");
}

/// Chrome puts the viewport of the moment it was asked back when it has the
/// screenshot: a resize meanwhile would be undone.
#[tokio::test]
async fn a_resize_during_a_screenshot_is_told_with_its_answer() {
    let (f, mut rx) = watching_frames(ShownTabs::default());
    f.resized();
    assert!(f.frame(2));
    f.drawn();
    let ask = pace_until(&f, &mut rx, "Page.captureScreenshot").await;
    let reply = json!({"id": ask["id"], "result": {"data": "/9gF"}});
    assert!(
        !f.shot(&reply).unwrap().resized,
        "it was before the request"
    );
    let ask = {
        f.drawn();
        pace_until(&f, &mut rx, "Page.captureScreenshot").await
    };
    f.resized();
    assert_eq!(next(&mut rx).await["method"], "Page.startScreencast");
    let reply = json!({"id": ask["id"], "result": {"data": "/9gG"}});
    let (picture, resized) = (None, true);
    assert_eq!(f.shot(&reply), Some(Shot { picture, resized }));
}

#[tokio::test]
async fn a_second_viewer_of_the_tab_ends_the_screenshots() {
    let shown = ShownTabs::default();
    let _me = shown.show("T1");
    let _other_room = shown.show("T2");
    let (f, mut rx) = watching_frames(shown.clone());
    pace_until(&f, &mut rx, "Page.captureScreenshot").await;
    let _second = shown.show("T1");
    pace_until(&f, &mut rx, "Page.startScreencast").await;
}
