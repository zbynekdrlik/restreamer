//! Follows the sound of one live broadcast until it is dropped.

use std::convert::Infallible;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use reqwest::{Client, Url};
use serde::Serialize;

use crate::aac::adts_frames;
use crate::finder::YtDlp;
use crate::hls;
use crate::print::RATE;
use crate::program::Program;
use crate::sound::Ear;
use crate::tracker::{Jump, Kind, Tracker};

#[derive(Debug, Clone, Copy)]
pub struct Timing {
    /// Between two looks at the playlist (it keeps an hour of sound).
    pub poll: Duration,
    /// Before the address is asked for again.
    pub retry: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            poll: Duration::from_secs(10),
            retry: Duration::from_secs(60),
        }
    }
}

/// A place in the output that is not our program played on.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Report {
    /// When YouTube gave it out, in Unix-epoch ms (within about 20 s).
    pub at_ms: i64,
    pub kind: Kind,
    /// Seconds that are missing (at least), play again, or of the pause.
    pub secs: f32,
    /// Seconds of something else in between.
    pub between_secs: f32,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Status {
    /// The YouTube video id.
    pub video: String,
    /// Why there is no verdict now; `None`: our program plays on.
    pub unknown: Option<String>,
    /// How long ago the ingest got what YouTube gives out now.
    pub behind_secs: Option<f32>,
    /// The latest ones, oldest first.
    pub jumps: Vec<Report>,
}

/// Jumps kept in [`Status`].
const KEPT_JUMPS: usize = 100;

/// The output matched nothing for this long: no verdict.
const LOST_SECS: f32 = 30.0;

/// A new watch begins with the last segments (5 s each).
const FIRST: usize = 3;

/// Rounds that may fail in a row before the address is asked for again.
const FAILS: u32 = 3;

#[derive(Default)]
struct Output {
    ear: Ear,
    tracker: Tracker,
}

impl Output {
    fn hear(&mut self, segment: &[u8], program: &Program) -> Vec<Jump> {
        let mut prints = Vec::new();
        for (format, frame) in adts_frames(segment) {
            self.ear.set_format(format);
            self.ear.hear(frame, &mut prints);
        }
        self.tracker.push(&prints, &program.read())
    }
}

pub struct Watch {
    timing: Timing,
    finder: YtDlp,
    http: Client,
    program: Program,
    status: Arc<Mutex<Status>>,
    output: Output,
    /// The segment to hear next.
    next: Option<u64>,
}

impl Watch {
    pub fn new(timing: Timing, finder: YtDlp, program: Program, video: &str) -> Self {
        let status = Status {
            video: video.into(),
            unknown: Some("looking for the broadcast".into()),
            ..Status::default()
        };
        Self {
            timing,
            finder,
            http: Client::new(),
            program,
            status: Arc::new(Mutex::new(status)),
            output: Output::default(),
            next: None,
        }
    }

    pub fn status(&self) -> Arc<Mutex<Status>> {
        Arc::clone(&self.status)
    }

    /// Watches until it is dropped; tells every jump to `on_jump`.
    pub async fn run(mut self, on_jump: impl Fn(&Report) + Send) -> Infallible {
        let video = lock(&self.status).video.clone();
        loop {
            let before = self.next;
            let why = match self.finder.find(&video).await {
                Ok(playlist) => self.follow(&playlist, &on_jump).await,
                Err(why) => why,
            };
            if self.next == before {
                // Not one segment since the last address: what comes next may
                // be anywhere, so its place is looked for again.
                self.output = Output::default();
                self.next = None;
            }
            self.no_verdict(why);
            tokio::time::sleep(self.timing.retry).await;
        }
    }

    fn no_verdict(&self, why: String) {
        let mut s = lock(&self.status);
        if s.unknown.as_ref() != Some(&why) {
            tracing::info!("output watch: {}: no verdict: {why} (#467)", s.video);
        }
        s.unknown = Some(why);
        s.behind_secs = None;
    }

    /// Hears the segments of `playlist`; returns why that ended.
    async fn follow(&mut self, playlist: &Url, on_jump: &impl Fn(&Report)) -> String {
        let mut fails = 0;
        loop {
            match self.round(playlist, on_jump).await {
                Ok(true) => return "the broadcast is over".into(),
                Ok(false) => fails = 0,
                Err(why) => {
                    fails += 1;
                    if fails == FAILS {
                        return why;
                    }
                }
            }
            tokio::time::sleep(self.timing.poll).await;
        }
    }

    /// Hears the new segments; whether the broadcast is over.
    async fn round(&mut self, at: &Url, on_jump: &impl Fn(&Report)) -> Result<bool, String> {
        let text = self.get(at).await?;
        let playlist =
            hls::parse(&String::from_utf8_lossy(&text), at).ok_or("YouTube gave no playlist")?;
        let all = &playlist.segments;
        let edge = all[all.len().saturating_sub(FIRST)..]
            .first()
            .map(|s| s.seq);
        if self.next.is_none() || all.first().is_some_and(|s| Some(s.seq) > self.next) {
            self.output = Output::default();
            self.next = edge;
        }
        let from = self.next;
        for s in all.iter().filter(|s| Some(s.seq) >= from) {
            let segment = self.get(&s.url).await?;
            let (mut output, program) = (std::mem::take(&mut self.output), self.program.clone());
            let heard = tokio::task::spawn_blocking(move || {
                let jumps = output.hear(&segment, &program);
                (output, jumps)
            });
            let (output, jumps) = heard.await.map_err(|e| format!("internal error ({e})"))?;
            self.output = output;
            self.next = Some(s.seq + 1);
            self.tell(&jumps, on_jump);
        }
        Ok(playlist.ended)
    }

    fn tell(&self, jumps: &[Jump], on_jump: &impl Fn(&Report)) {
        let t = &self.output.tracker;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as i64);
        let reports: Vec<Report> = jumps
            .iter()
            .map(|j| Report {
                at_ms: now - ((t.end() - j.output) * 1000 / RATE as u64) as i64,
                kind: j.kind,
                secs: j.secs,
                between_secs: j.between,
            })
            .collect();
        let lost = t.unmatched_secs();
        let place = t.place().filter(|_| lost < LOST_SECS);
        let heard = self.program.read().end() as i64;
        let mut s = lock(&self.status);
        s.unknown = place
            .is_none()
            .then(|| format!("the sound is not our program for {lost:.0} s"));
        s.behind_secs = place.map(|p| (heard - p - t.end() as i64) as f32 / RATE as f32);
        s.jumps.extend(reports.iter().cloned());
        let old = s.jumps.len().saturating_sub(KEPT_JUMPS);
        s.jumps.drain(..old);
        drop(s);
        reports.iter().for_each(on_jump);
    }

    async fn get(&self, url: &Url) -> Result<Bytes, String> {
        let get = self.http.get(url.clone()).timeout(Duration::from_secs(20));
        // `without_url`: the address carries the box's IP and a signature.
        let err = |e: reqwest::Error| format!("YouTube: {}", e.without_url());
        let reply = get.send().await.and_then(|r| r.error_for_status());
        reply.map_err(err)?.bytes().await.map_err(err)
    }
}

fn lock(s: &Mutex<Status>) -> std::sync::MutexGuard<'_, Status> {
    s.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
#[cfg(unix)]
#[path = "watch_tests.rs"]
mod tests;
