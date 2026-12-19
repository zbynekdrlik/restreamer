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
//! page that stands still: there the screencast costs nothing.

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
    /// Watching: no change in the pictures for this long means a still page.
    pub still_after: Duration,
    /// Watching: a screenshot not answered for this long is lost.
    pub shot_lost: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            watch_after: Duration::from_secs(10),
            moving: (8, Duration::from_secs(2)),
            shot_every: Duration::from_millis(200),
            still_after: Duration::from_secs(2),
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
    StopScreencast,
    /// The screencast frame of this session was drawn.
    Ack(i64),
    Screenshot,
}

impl Step {
    /// The CDP request of this step.
    pub fn request(self) -> (&'static str, Value) {
        match self {
            Step::StartScreencast => (
                "Page.startScreencast",
                json!({ "format": "jpeg", "quality": 75, "maxWidth": MAX_VIEW_W, "maxHeight": MAX_VIEW_H }),
            ),
            Step::StopScreencast => ("Page.stopScreencast", json!({})),
            Step::Ack(session) => ("Page.screencastFrameAck", json!({ "sessionId": session })),
            Step::Screenshot => (
                "Page.captureScreenshot",
                json!({ "format": "jpeg", "quality": 75, "optimizeForSpeed": true }),
            ),
        }
    }
}

/// The decisions, without the sockets.
#[derive(Debug)]
pub struct Pacer {
    timing: Timing,
    live: bool,
    last_input: Instant,
    /// Live: the session of the frame the dashboard has not drawn yet.
    unacked: Option<i64>,
    /// Live: when the latest frames came.
    frames: VecDeque<Instant>,
    /// Pictures sent to the dashboard and not drawn yet.
    undrawn: usize,
    /// Watching: the screenshot asked for and not answered yet.
    asked: Option<Instant>,
    last_shot: Option<Instant>,
    /// Watching: the hash of the last picture, and when it last changed.
    picture: Option<u64>,
    changed: Instant,
}

impl Pacer {
    pub fn new(timing: Timing, now: Instant) -> Self {
        Self {
            timing,
            live: true,
            last_input: now,
            unacked: None,
            frames: VecDeque::new(),
            undrawn: 0,
            asked: None,
            last_shot: None,
            picture: None,
            changed: now,
        }
    }

    /// (Re)start the screencast: a new document, or a new viewport.
    pub fn restart(&mut self) -> Step {
        self.live = true;
        self.unacked = None;
        self.frames.clear();
        self.asked = None;
        Step::StartScreencast
    }

    /// The viewer moved the mouse, pressed a key, pasted, ...
    pub fn input(&mut self, now: Instant) -> Option<Step> {
        self.last_input = now;
        (!self.live).then(|| self.restart())
    }

    /// A screencast frame came. `false`: a late one of a stopped screencast,
    /// not for the dashboard.
    pub fn frame(&mut self, session: i64, now: Instant) -> bool {
        if !self.live {
            return false;
        }
        self.unacked = Some(session);
        self.undrawn += 1;
        self.frames.push_back(now);
        self.forget_old_frames(now);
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
        if picture != self.picture {
            self.picture = picture;
            self.changed = now;
            self.undrawn += 1;
            return (true, None);
        }
        let still = now.duration_since(self.changed) >= self.timing.still_after;
        (false, still.then(|| self.restart()))
    }

    /// No picture came for the screenshot asked for: the screencast again,
    /// and watching not before another [`Timing::watch_after`].
    pub fn shot_failed(&mut self, now: Instant) -> Step {
        self.last_input = now;
        self.restart()
    }

    /// Time passed.
    pub fn tick(&mut self, now: Instant) -> Option<Step> {
        if self.live {
            self.forget_old_frames(now);
            let watches = now.duration_since(self.last_input) >= self.timing.watch_after;
            if !watches || self.frames.len() < self.timing.moving.0 {
                return None;
            }
            self.live = false;
            self.unacked = None;
            self.picture = None;
            self.changed = now;
            return Some(Step::StopScreencast);
        }
        if let Some(asked) = self.asked {
            let lost = now.duration_since(asked) >= self.timing.shot_lost;
            return lost.then(|| self.shot_failed(now));
        }
        let due = self
            .last_shot
            .is_none_or(|t| now.duration_since(t) >= self.timing.shot_every);
        if self.undrawn > 0 || !due {
            return None;
        }
        self.asked = Some(now);
        self.last_shot = Some(now);
        Some(Step::Screenshot)
    }

    fn forget_old_frames(&mut self, now: Instant) {
        let window = self.timing.moving.1;
        while let Some(t) = self.frames.front()
            && now.duration_since(*t) > window
        {
            self.frames.pop_front();
        }
    }
}

struct State {
    pacer: Pacer,
    /// The request id of the latest screenshot.
    shot_id: Option<u64>,
}

/// The pictures of one shown tab: a [`Pacer`] and the page it steers.
pub struct Frames {
    state: Mutex<State>,
    page: UnboundedSender<String>,
    seq: Arc<AtomicU64>,
    tab: String,
}

impl Frames {
    pub fn new(
        timing: Timing,
        page: UnboundedSender<String>,
        seq: Arc<AtomicU64>,
        tab: &str,
    ) -> Self {
        Self {
            state: Mutex::new(State {
                pacer: Pacer::new(timing, Instant::now()),
                shot_id: None,
            }),
            page,
            seq,
            tab: tab.into(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn send(&self, state: &mut State, step: Option<Step>) {
        let Some(step) = step else { return };
        let (method, params) = step.request();
        let id = cdp::next_id(&self.seq);
        if step == Step::Screenshot {
            state.shot_id = Some(id);
        }
        let _ = self.page.send(cdp::request(id, method, params));
    }

    /// (Re)start the screencast.
    pub fn restart(&self) {
        let mut s = self.lock();
        let step = s.pacer.restart();
        self.send(&mut s, Some(step));
    }

    /// The viewer did something in the room.
    pub fn input(&self) {
        let mut s = self.lock();
        let step = s.pacer.input(Instant::now());
        if step.is_some() {
            self.log("the viewer is back: screencast again");
        }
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

    /// `None`: `reply` is not the answer to the last screenshot. Otherwise
    /// the picture for the dashboard, if it is a new one.
    pub fn shot(&self, reply: &Value) -> Option<Option<Vec<u8>>> {
        let mut s = self.lock();
        if s.shot_id.is_none() || reply["id"].as_u64() != s.shot_id {
            return None;
        }
        s.shot_id = None;
        let now = Instant::now();
        let data = reply["result"]["data"].as_str().unwrap_or_default();
        let jpeg = base64::engine::general_purpose::STANDARD
            .decode(data)
            .ok()
            .filter(|j| !j.is_empty());
        let Some(jpeg) = jpeg else {
            tracing::warn!(
                "control rooms: tab {}: no screenshot ({}); screencast again (#465)",
                self.tab,
                reply["error"]
            );
            let step = s.pacer.shot_failed(now);
            self.send(&mut s, Some(step));
            return Some(None);
        };
        let (new, step) = s.pacer.shot(data, now);
        if step.is_some() {
            self.log("the page stands still: screencast again");
        }
        self.send(&mut s, step);
        Some(new.then_some(jpeg))
    }

    /// Keeps the pace; never ends.
    pub async fn pace(&self) -> Infallible {
        loop {
            tokio::time::sleep(TICK).await;
            let mut s = self.lock();
            let step = s.pacer.tick(Instant::now());
            match step {
                Some(Step::StopScreencast) => {
                    self.log("the viewer only watches: screenshots instead of the screencast");
                }
                Some(Step::StartScreencast) => {
                    tracing::warn!(
                        "control rooms: tab {}: a screenshot was never answered; screencast again (#465)",
                        self.tab
                    );
                }
                _ => {}
            }
            self.send(&mut s, step);
        }
    }

    fn log(&self, what: &str) {
        tracing::info!("control rooms: tab {}: {what} (#465)", self.tab);
    }
}

#[cfg(test)]
#[path = "pacing_tests.rs"]
mod tests;
