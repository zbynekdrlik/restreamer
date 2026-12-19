//! How a room's pictures are taken from Chrome (#465).
//!
//! **Live** is the screencast: Chrome sends a frame for every change of the
//! page, the next one only after the dashboard drew the last. It costs about
//! 1.6 CPU cores as long as a live preview plays in the room, because Chrome
//! captures every frame of the whole page, however few of them are used
//! (a lower rate, a smaller JPEG or a late ack do not change that).
//!
//! **Watching**: when the viewer touched nothing for a while and the page
//! keeps moving, the screencast stops and the relay asks for single
//! screenshots instead, a few per second and full size: about 0.6 core. The
//! viewer's first mouse or key event brings the screencast back. So does a
//! page that (almost) stands still: there the screencast costs nothing. And a
//! second viewer of the tab: a screenshot forces its own viewport on the page
//! for a moment, under the hands of the other viewer.

use std::collections::VecDeque;
use std::collections::hash_map::DefaultHasher;
use std::convert::Infallible;
use std::hash::{Hash, Hasher};
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use base64::Engine;
use serde_json::{Value, json};
use tokio::sync::mpsc::UnboundedSender;

use super::cdp;
use super::relay::{MAX_VIEW_H, MAX_VIEW_W};
use super::visibility::ShownTabs;

/// When a room changes between live and watching.
#[derive(Debug, Clone, Copy)]
pub struct Timing {
    /// No input from the viewer for this long: they only watch.
    pub watch_after: Duration,
    /// The page moves: at least this many frames in this time. Fewer (a
    /// blinking cursor, a clock) cost less than the screenshots would.
    pub moving: (usize, Duration),
    /// Watching: the time between two screenshots.
    pub shot_every: Duration,
    /// Watching: fewer new pictures than this in this time is a still page.
    pub still: (usize, Duration),
    /// Watching: a screenshot not answered, or not drawn, for this long is lost.
    pub shot_lost: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            watch_after: Duration::from_secs(10),
            moving: (8, Duration::from_secs(2)),
            shot_every: Duration::from_millis(200),
            still: (4, Duration::from_secs(2)),
            shot_lost: Duration::from_secs(3),
        }
    }
}

/// How often [`Frames::pace`] looks at the clock.
const TICK: Duration = Duration::from_millis(50);

/// What to tell Chrome next.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Step {
    StartScreencast,
    /// Stop, then start: Chrome refuses to start a running screencast, and
    /// only a new one forgets the frames it still waits to see acked.
    RestartScreencast,
    StopScreencast,
    /// The screencast frame of this session was drawn.
    Ack(i64),
    Screenshot,
}

impl Step {
    /// The CDP requests of this step, in order.
    pub fn requests(self) -> Vec<(&'static str, Value)> {
        let start = || {
            (
                "Page.startScreencast",
                json!({ "format": "jpeg", "quality": 75, "maxWidth": MAX_VIEW_W, "maxHeight": MAX_VIEW_H }),
            )
        };
        let stop = || ("Page.stopScreencast", json!({}));
        match self {
            Step::StartScreencast => vec![start()],
            Step::RestartScreencast => vec![stop(), start()],
            Step::StopScreencast => vec![stop()],
            Step::Ack(session) => {
                vec![("Page.screencastFrameAck", json!({ "sessionId": session }))]
            }
            Step::Screenshot => vec![(
                "Page.captureScreenshot",
                json!({ "format": "jpeg", "quality": 75, "optimizeForSpeed": true }),
            )],
        }
    }
}

/// The decisions, without the sockets.
#[derive(Debug)]
pub struct Pacer {
    timing: Timing,
    live: bool,
    /// A screencast was started and not stopped.
    casting: bool,
    last_input: Instant,
    /// Live: the session of the frame the dashboard has not drawn yet.
    unacked: Option<i64>,
    /// When the latest new pictures came: frames while live, screenshots
    /// that differ from the one before while watching.
    news: VecDeque<Instant>,
    /// Pictures sent to the dashboard and not drawn yet.
    undrawn: usize,
    /// Watching: since when, and the hash of the last picture.
    watching: Instant,
    picture: Option<u64>,
    /// Watching: the screenshot asked for and not answered yet.
    asked: Option<Instant>,
    last_shot: Option<Instant>,
    /// Why the last change between live and watching came, for the log.
    pub note: Option<&'static str>,
}

impl Pacer {
    pub fn new(timing: Timing, now: Instant) -> Self {
        Self {
            timing,
            live: true,
            casting: false,
            last_input: now,
            unacked: None,
            news: VecDeque::new(),
            undrawn: 0,
            watching: now,
            picture: None,
            asked: None,
            last_shot: None,
            note: None,
        }
    }

    /// (Re)start the screencast: a new document, or a new viewport.
    pub fn restart(&mut self) -> Step {
        self.live = true;
        self.unacked = None;
        self.news.clear();
        self.asked = None;
        if std::mem::replace(&mut self.casting, true) {
            Step::RestartScreencast
        } else {
            Step::StartScreencast
        }
    }

    /// Watching is over: the screencast again.
    fn go_live(&mut self, why: &'static str) -> Step {
        self.note = Some(why);
        self.restart()
    }

    /// The viewer moved the mouse, pressed a key, pasted, ...
    pub fn input(&mut self, now: Instant) -> Option<Step> {
        self.last_input = now;
        (!self.live).then(|| self.go_live("the viewer is back: screencast again"))
    }

    /// A screencast frame came. `false`: a late one of a stopped screencast,
    /// not for the dashboard.
    pub fn frame(&mut self, session: i64, now: Instant) -> bool {
        if !self.live {
            return false;
        }
        self.unacked = Some(session);
        self.undrawn += 1;
        self.news.push_back(now);
        true
    }

    /// The dashboard drew a picture. Chrome sends the next frame only after
    /// an ack, so acking here paces the frames to the viewer.
    pub fn drawn(&mut self) -> Option<Step> {
        self.undrawn = self.undrawn.saturating_sub(1);
        self.unacked.take().map(Step::Ack)
    }

    /// The screenshot asked for came. The first value says whether the
    /// dashboard gets it: a picture it already shows is not sent again.
    pub fn shot(&mut self, data: &str, now: Instant) -> (bool, Option<Step>) {
        self.asked = None;
        if self.live {
            return (false, None);
        }
        let mut h = DefaultHasher::new();
        data.hash(&mut h);
        let picture = Some(h.finish());
        let new = picture != self.picture;
        if new {
            self.picture = picture;
            self.undrawn += 1;
            self.news.push_back(now);
        }
        let (least, within) = self.timing.still;
        if now.duration_since(self.watching) < within || self.news_within(within, now) >= least {
            return (new, None);
        }
        // Not back to screenshots before another `watch_after`.
        self.last_input = now;
        let step = self.go_live("the page stands still: screencast again");
        (new, Some(step))
    }

    /// No picture came for the screenshot asked for: the screencast again,
    /// and watching not before another [`Timing::watch_after`].
    pub fn shot_failed(&mut self, now: Instant) -> Option<Step> {
        self.asked = None;
        self.last_input = now;
        (!self.live).then(|| self.go_live("no screenshot came: screencast again"))
    }

    /// Time passed. `alone`: no other viewer shows this tab.
    pub fn tick(&mut self, now: Instant, alone: bool) -> Option<Step> {
        if self.live {
            let (least, within) = self.timing.moving;
            let watches = now.duration_since(self.last_input) >= self.timing.watch_after;
            if self.news_within(within, now) < least || !watches || !alone {
                return None;
            }
            self.note = Some("the viewer only watches: screenshots instead of the screencast");
            self.live = false;
            self.casting = false;
            self.unacked = None;
            self.news.clear();
            self.picture = None;
            self.watching = now;
            return Some(Step::StopScreencast);
        }
        if !alone {
            return Some(self.go_live("another viewer came: screencast again"));
        }
        if self.asked.is_some() || self.undrawn > 0 {
            let since = self
                .last_shot
                .map_or(self.watching, |t| t.max(self.watching));
            if now.duration_since(since) < self.timing.shot_lost {
                return None;
            }
            self.undrawn = 0;
            return self.shot_failed(now);
        }
        let due = self
            .last_shot
            .is_none_or(|t| now.duration_since(t) >= self.timing.shot_every);
        due.then(|| {
            self.asked = Some(now);
            self.last_shot = Some(now);
            Step::Screenshot
        })
    }

    /// How many new pictures came within `time`; forgets the older ones.
    fn news_within(&mut self, time: Duration, now: Instant) -> usize {
        self.news.retain(|t| now.duration_since(*t) <= time);
        self.news.len()
    }
}

/// The answer to a screenshot.
#[derive(Debug, PartialEq)]
pub struct Shot {
    /// The picture, when the dashboard does not show it yet.
    pub picture: Option<Vec<u8>>,
    /// The viewport was changed while Chrome took it: Chrome then puts the
    /// old one back, so it must be set again.
    pub resized: bool,
}

struct State {
    pacer: Pacer,
    /// The request id of the latest screenshot.
    shot_id: Option<u64>,
    /// The viewport was changed since that request.
    resized: bool,
}

/// The pictures of one shown tab: a [`Pacer`] and the page it steers.
pub struct Frames {
    state: Mutex<State>,
    page: UnboundedSender<String>,
    seq: Arc<AtomicU64>,
    tab: String,
    shown: ShownTabs,
}

impl Frames {
    pub fn new(
        timing: Timing,
        page: UnboundedSender<String>,
        seq: Arc<AtomicU64>,
        tab: &str,
        shown: ShownTabs,
    ) -> Self {
        Self {
            state: Mutex::new(State {
                pacer: Pacer::new(timing, Instant::now()),
                shot_id: None,
                resized: false,
            }),
            page,
            seq,
            tab: tab.into(),
            shown,
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn send(&self, state: &mut State, step: Option<Step>) {
        if let Some(why) = state.pacer.note.take() {
            tracing::info!("control rooms: tab {}: {why} (#465)", self.tab);
        }
        for (method, params) in step.into_iter().flat_map(Step::requests) {
            let id = cdp::next_id(&self.seq);
            if step == Some(Step::Screenshot) {
                state.shot_id = Some(id);
                state.resized = false;
            }
            let _ = self.page.send(cdp::request(id, method, params));
        }
    }

    /// (Re)start the screencast.
    pub fn restart(&self) {
        let mut s = self.lock();
        let step = s.pacer.restart();
        self.send(&mut s, Some(step));
    }

    /// The viewport was set: the frames follow it from the next start on.
    pub fn resized(&self) {
        self.lock().resized = true;
        self.restart();
    }

    /// The viewer did something in the room.
    pub fn input(&self) {
        let mut s = self.lock();
        let step = s.pacer.input(Instant::now());
        self.send(&mut s, step);
    }

    /// A screencast frame came; whether the dashboard gets it.
    pub fn frame(&self, session: i64) -> bool {
        self.lock().pacer.frame(session, Instant::now())
    }

    /// The dashboard drew a picture.
    pub fn drawn(&self) {
        let mut s = self.lock();
        let step = s.pacer.drawn();
        self.send(&mut s, step);
    }

    /// `None`: `reply` is not the answer to the last screenshot.
    pub fn shot(&self, reply: &Value) -> Option<Shot> {
        let mut s = self.lock();
        let id = s.shot_id?;
        if reply["id"].as_u64() != Some(id) {
            return None;
        }
        s.shot_id = None;
        let now = Instant::now();
        let data = reply["result"]["data"].as_str().unwrap_or_default();
        let jpeg = base64::engine::general_purpose::STANDARD
            .decode(data)
            .ok()
            .filter(|j| !j.is_empty());
        let (new, step) = match jpeg {
            Some(_) => s.pacer.shot(data, now),
            None => (false, s.pacer.shot_failed(now)),
        };
        self.send(&mut s, step);
        Some(Shot {
            picture: jpeg.filter(|_| new),
            resized: s.resized,
        })
    }

    /// Keeps the pace; never ends.
    pub async fn pace(&self) -> Infallible {
        loop {
            tokio::time::sleep(TICK).await;
            let alone = self.shown.viewers(&self.tab) < 2;
            let mut s = self.lock();
            let step = s.pacer.tick(Instant::now(), alone);
            self.send(&mut s, step);
        }
    }
}

#[cfg(test)]
#[path = "pacing_tests.rs"]
mod tests;
