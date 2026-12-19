//! #465: a watched room costs ~1.6 cores while its screencast runs.

use super::*;
use tokio::sync::mpsc;

const MS: Duration = Duration::from_millis(1);

fn timing() -> Timing {
    Timing {
        watch_after: 1000 * MS,
        moving: (4, 200 * MS),
        shot_every: 100 * MS,
        still_after: 300 * MS,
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
        Self {
            p: Pacer::new(timing(), t0),
            t0,
        }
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
        self.p.tick(self.at(ms))
    }
    /// A room whose viewer only watches since 1000 ms.
    fn watching() -> Self {
        let mut r = Self::new();
        r.frames(4, 1000);
        assert_eq!(r.tick(1000), Some(Step::StopScreencast));
        r
    }
}

#[test]
fn the_defaults_match_the_measurement_on_stream_pp() {
    let t = Timing::default();
    assert_eq!(t.watch_after, Duration::from_secs(10));
    assert_eq!(t.moving, (8, Duration::from_secs(2)));
    assert_eq!(t.shot_every, Duration::from_millis(200));
    assert_eq!(t.still_after, Duration::from_secs(2));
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
    assert_eq!(r.p.shot("a", r.at(1020)), (true, None));
    assert_eq!(r.tick(1100), None, "the dashboard has not drawn it yet");
    assert_eq!(r.p.drawn(), None, "a screenshot has no ack");
    assert_eq!(r.tick(1100), Some(Step::Screenshot));
    assert_eq!(r.p.shot("b", r.at(1110)), (true, None));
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
        r.p.shot("late", r.at(1020)),
        (false, None),
        "the screenshot asked for before is too late"
    );
    r.frames(4, 2009);
    assert_eq!(r.tick(2009), None);
    assert_eq!(r.tick(2010), Some(Step::StopScreencast), "and so on");
    assert_eq!(r.p.shot("late", r.at(2010)), (true, None));
}

#[test]
fn a_page_that_stands_still_gets_its_screencast_back() {
    let mut r = Run::watching();
    assert_eq!(r.p.shot("a", r.at(1050)), (true, None));
    assert_eq!(r.p.drawn(), None);
    assert_eq!(r.p.shot("a", r.at(1150)), (false, None), "shown already");
    assert_eq!(r.tick(1150), Some(Step::Screenshot), "nothing to draw");
    assert_eq!(r.p.shot("a", r.at(1349)), (false, None), "299 ms");
    assert_eq!(
        r.p.shot("a", r.at(1350)),
        (false, Some(Step::StartScreencast))
    );
    // It needs new frames to go to screenshots again.
    assert_eq!(r.tick(1350), None);
    assert!(r.p.frame(2, r.at(1360)));
}

#[test]
fn a_changed_picture_starts_the_stillness_anew() {
    let mut r = Run::watching();
    assert_eq!(r.p.shot("a", r.at(1050)), (true, None));
    assert_eq!(r.p.shot("b", r.at(1300)), (true, None));
    assert_eq!(r.p.shot("b", r.at(1400)), (false, None));
}

#[test]
fn a_lost_screenshot_brings_the_screencast_back_for_a_while() {
    let mut r = Run::watching();
    assert_eq!(r.tick(1000), Some(Step::Screenshot));
    assert_eq!(r.tick(1499), None);
    assert_eq!(r.tick(1500), Some(Step::StartScreencast));
    r.frames(4, 2499);
    assert_eq!(r.tick(2499), None, "not before another second");
    assert_eq!(r.tick(2500), Some(Step::StopScreencast));
}

#[test]
fn a_restart_forgets_the_old_screencast() {
    let mut r = Run::new();
    r.frames(4, 1000);
    assert!(r.p.frame(1, r.at(1000)));
    assert_eq!(r.p.restart(), Step::StartScreencast);
    assert_eq!(r.p.drawn(), None, "the old session needs no ack");
    assert_eq!(r.tick(1000), None, "its frames do not count");
}

#[test]
fn the_requests_chrome_gets() {
    let (m, p) = Step::StartScreencast.request();
    assert_eq!(m, "Page.startScreencast");
    assert_eq!(
        p,
        json!({"format": "jpeg", "quality": 75, "maxWidth": 2560, "maxHeight": 1600})
    );
    assert_eq!(Step::StopScreencast.request().0, "Page.stopScreencast");
    let (m, p) = Step::Ack(7).request();
    assert_eq!((m, p), ("Page.screencastFrameAck", json!({"sessionId": 7})));
    let (m, p) = Step::Screenshot.request();
    assert_eq!(m, "Page.captureScreenshot");
    assert_eq!((&p["format"], &p["quality"]), (&json!("jpeg"), &json!(75)));
}

/// A [`Frames`] whose viewer already watches, and the requests it sends.
async fn watching_frames() -> (Arc<Frames>, mpsc::UnboundedReceiver<String>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let t = Timing {
        watch_after: Duration::ZERO,
        moving: (1, Duration::from_secs(60)),
        shot_every: 10 * MS,
        ..timing()
    };
    let f = Arc::new(Frames::new(t, tx, Arc::default(), "T1"));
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

#[tokio::test]
async fn frames_match_the_answer_of_their_own_screenshot() {
    let (f, mut rx) = watching_frames().await;
    let pace = {
        let f = Arc::clone(&f);
        tokio::spawn(async move { f.pace().await })
    };
    assert_eq!(next(&mut rx).await["method"], "Page.screencastFrameAck");
    assert_eq!(next(&mut rx).await["method"], "Page.stopScreencast");
    let ask = next(&mut rx).await;
    assert_eq!(ask["method"], "Page.captureScreenshot");
    pace.abort();

    let id = ask["id"].as_u64().unwrap();
    assert_eq!(f.shot(&json!({"method": "Page.loadEventFired"})), None);
    assert_eq!(f.shot(&json!({"id": id + 1, "result": {}})), None);
    let data = base64::engine::general_purpose::STANDARD.encode([0xFF, 0xD8, 5]);
    let reply = json!({"id": id, "result": {"data": data}});
    assert_eq!(f.shot(&reply), Some(Some(vec![0xFF, 0xD8, 5])));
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
        let (f, mut rx) = watching_frames().await;
        let mut pace = Box::pin(f.pace());
        let ask = loop {
            tokio::select! {
                _ = &mut pace => unreachable!(),
                m = next(&mut rx) => if m["method"] == "Page.captureScreenshot" { break m },
            }
        };
        let mut reply = reply.clone();
        reply["id"] = ask["id"].clone();
        assert_eq!(f.shot(&reply), Some(None), "{reply}");
        assert_eq!(next(&mut rx).await["method"], "Page.startScreencast");
    }
}

#[tokio::test]
async fn input_and_restart_start_the_screencast() {
    let (f, mut rx) = watching_frames().await;
    f.input();
    assert_eq!(next(&mut rx).await["method"], "Page.screencastFrameAck");
    assert!(rx.try_recv().is_err(), "live already");
    f.restart();
    assert_eq!(next(&mut rx).await["method"], "Page.startScreencast");
    assert!(f.frame(2));
    let mut pace = Box::pin(f.pace());
    while {
        let m = tokio::select! {
            _ = &mut pace => unreachable!(),
            m = next(&mut rx) => m,
        };
        m["method"] != "Page.stopScreencast"
    } {}
    assert!(!f.frame(2), "a late frame");
    f.input();
    assert_eq!(next(&mut rx).await["method"], "Page.startScreencast");
}
