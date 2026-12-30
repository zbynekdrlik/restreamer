//! Follows the sound of one live broadcast until it is dropped.

use std::convert::Infallible;
use std::io::Read;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use flate2::read::GzDecoder;
use reqwest::header::{ACCEPT_ENCODING, CONTENT_ENCODING};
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
    /// Without a new segment: no verdict.
    pub still: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            poll: Duration::from_secs(10),
            retry: Duration::from_secs(60),
            still: Duration::from_secs(30),
        }
    }
}

/// A place in the output that is not our program played on.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Report {
    /// When YouTube got this place of the broadcast, in Unix-epoch ms.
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

impl Status {
    /// No verdict now; whether `why` is another reason than before.
    fn set_unknown(&mut self, why: String) -> bool {
        self.behind_secs = None;
        self.unknown.replace(why.clone()) != Some(why)
    }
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
    /// The jumps in `segment`, and how far the program is now.
    fn hear(&mut self, segment: &[u8], program: &Program) -> (Vec<Jump>, u64) {
        let mut prints = Vec::new();
        for (format, frame) in adts_frames(segment) {
            self.ear.set_format(format);
            self.ear.hear(frame, &mut prints);
        }
        let program = program.read();
        (self.tracker.push(&prints, &program), program.end())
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
    /// When the segment before that one ended, by YouTube's clock.
    heard_ms: Option<i64>,
    /// YouTube answered the last request for a segment with an error.
    refused: bool,
    heard_at: Instant,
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
            heard_ms: None,
            refused: false,
            heard_at: Instant::now(),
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
            self.refused = false;
            let why = match self.finder.find(&video).await {
                Ok(playlist) => self.follow(&playlist, &on_jump).await,
                Err(why) => why,
            };
            if self.refused && self.next == before {
                // A new address does not give this segment either. Behind the
                // hole the place has to be looked for again. (Any other
                // failure: the playlist still has what was missed.)
                self.start_at(None);
            }
            self.no_verdict(why);
            tokio::time::sleep(self.timing.retry).await;
        }
    }

    /// Looks for the place in the program again, from segment `next` on.
    fn start_at(&mut self, next: Option<u64>) {
        self.output = Output::default();
        self.next = next;
        self.heard_ms = None;
    }

    fn no_verdict(&self, why: String) {
        let mut s = lock(&self.status);
        if s.set_unknown(why.clone()) {
            tracing::info!("output watch: {}: no verdict: {why} (#467)", s.video);
        }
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
        let text = self.get(at).await.map_err(said)?;
        let playlist =
            hls::parse(&String::from_utf8_lossy(&text), at).ok_or("YouTube gave no playlist")?;
        let all = &playlist.segments;
        let edge = all[all.len().saturating_sub(FIRST)..]
            .first()
            .map(|s| s.seq);
        let heard = self.next.zip(self.heard_ms);
        if heard.is_some_and(|(next, ms)| !playlist.goes_on(next, ms)) {
            let video = lock(&self.status).video.clone();
            tracing::info!("output watch: {video}: YouTube counts its segments anew (#467)");
            self.start_at(edge);
        }
        // At the start, or when the playlist no longer has the next one.
        if all.first().is_some_and(|s| Some(s.seq) > self.next) {
            self.start_at(edge);
        }
        let from = self.next;
        for s in all.iter().filter(|s| Some(s.seq) >= from) {
            let reply = self.get(&s.url).await;
            self.refused = reply.as_ref().is_err_and(reqwest::Error::is_status);
            let segment = reply.map_err(said)?;
            let (mut output, program) = (std::mem::take(&mut self.output), self.program.clone());
            let heard = tokio::task::spawn_blocking(move || {
                let (jumps, heard) = output.hear(&segment, &program);
                (output, jumps, heard)
            });
            let heard = heard.await.map_err(|e| format!("internal error ({e})"));
            let (output, jumps, program_end) = heard?;
            self.output = output;
            self.next = Some(s.seq + 1);
            self.heard_ms = s.end_ms;
            self.heard_at = Instant::now();
            self.tell(&jumps, s.end_ms, program_end, on_jump);
        }
        if self.heard_at.elapsed() >= self.timing.still {
            self.no_verdict("YouTube gives out no new sound".into());
        }
        Ok(playlist.ended)
    }

    /// Publishes what a segment said; `end_ms` is when YouTube got its end.
    fn tell(
        &self,
        jumps: &[Jump],
        end_ms: Option<i64>,
        program_end: u64,
        on_jump: &impl Fn(&Report),
    ) {
        let t = &self.output.tracker;
        let now = || {
            let now = SystemTime::now().duration_since(UNIX_EPOCH);
            now.map_or(0, |d| d.as_millis() as i64)
        };
        let end_ms = end_ms.unwrap_or_else(now);
        let reports: Vec<Report> = jumps
            .iter()
            .map(|j| Report {
                at_ms: end_ms - ((t.end() - j.output) * 1000 / RATE as u64) as i64,
                kind: j.kind,
                secs: j.secs,
                between_secs: j.between,
            })
            .collect();
        let lost = t.unmatched_secs();
        let place = t.place().filter(|_| lost <= LOST_SECS);
        let mut s = lock(&self.status);
        s.unknown = place
            .is_none()
            .then(|| format!("the sound is not our program for {lost:.0} s"));
        s.behind_secs =
            place.map(|p| (program_end as i64 - p - t.end() as i64) as f32 / RATE as f32);
        s.jumps.extend(reports.iter().cloned());
        let old = s.jumps.len().saturating_sub(KEPT_JUMPS);
        s.jumps.drain(..old);
        drop(s);
        reports.iter().for_each(on_jump);
    }

    async fn get(&self, url: &Url) -> reqwest::Result<Bytes> {
        // A playlist has 900 KB, 10 KB zipped. reqwest's own `gzip` feature
        // would switch it on for every client of the process.
        let get = self.http.get(url.clone()).header(ACCEPT_ENCODING, "gzip");
        let reply = get.timeout(Duration::from_secs(20)).send().await?;
        let reply = reply.error_for_status()?;
        let zipped = reply.headers().get(CONTENT_ENCODING);
        let zipped = zipped.is_some_and(|e| e == "gzip");
        let body = reply.bytes().await?;
        Ok(if zipped { unzip(&body) } else { body })
    }
}

/// The content of a gzip body, as far as it can be read.
fn unzip(body: &[u8]) -> Bytes {
    let mut out = Vec::new();
    let mut zip = GzDecoder::new(body).take(32 << 20);
    if let Err(e) = zip.read_to_end(&mut out) {
        tracing::debug!("output watch: a broken gzip reply: {e} (#467)");
    }
    out.into()
}

/// Without the address: it carries the box's IP and a signature.
fn said(e: reqwest::Error) -> String {
    format!("YouTube: {}", e.without_url())
}

fn lock(s: &Mutex<Status>) -> std::sync::MutexGuard<'_, Status> {
    s.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
#[cfg(unix)]
#[path = "watch_tests.rs"]
mod tests;
