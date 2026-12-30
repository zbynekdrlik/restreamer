//! The whole watch against a small HTTP server, with real AAC.

use super::*;
use crate::aac::Format;
use flate2::{Compression, write::GzEncoder};
use std::io::Write;
use std::sync::atomic::{AtomicU32, Ordering};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

/// 30 s of made-up notes: no second sounds like another.
const NOTES: &[u8] = include_bytes!("../tests/fixtures/notes-30s-44100-mono.aac");
const FRAMES_PER_SEC: f32 = 44_100.0 / 1024.0;

/// When YouTube got the output's first sound, in Unix-epoch seconds.
const CLOCK: i64 = 1_797_000_000;

const TIMING: Timing = Timing {
    poll: Duration::from_millis(10),
    retry: Duration::from_millis(10),
    still: Duration::from_secs(3600),
};

/// The AAC frames of the notes, each with its ADTS header.
fn frames() -> Vec<&'static [u8]> {
    let raw: Vec<&[u8]> = adts_frames(NOTES).map(|(_, f)| f).collect();
    let mut at = 0;
    raw.iter()
        .map(|f| {
            let from = at;
            at += f.len() + 7;
            &NOTES[from..at]
        })
        .collect()
}

fn secs(from: f32, to: f32) -> std::ops::Range<usize> {
    (from * FRAMES_PER_SEC) as usize..(to * FRAMES_PER_SEC) as usize
}

/// The program is all of the notes.
fn program() -> Program {
    let p = Program::default();
    let mut ear = p.ear();
    ear.hear(0, &[0xAE, 0, 0x12, 0x08]);
    for (_, f) in adts_frames(NOTES) {
        ear.hear(0, &[&[0xAE, 1], f].concat());
    }
    p
}

/// Serves the playlist: one more segment at every look, from `first` on.
struct Live {
    /// When YouTube got the first segment, in Unix-epoch seconds.
    clock: Option<i64>,
    first: u64,
    looks: AtomicU32,
    count: u32,
    ends: bool,
}

impl Respond for Live {
    fn respond(&self, asked: &Request) -> ResponseTemplate {
        let n = (3 + self.looks.fetch_add(1, Ordering::Relaxed)).min(self.count);
        let first = self.first;
        let mut t = format!("#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:{first}\n");
        if let Some(c) = self
            .clock
            .and_then(|c| chrono::DateTime::from_timestamp(c, 0))
        {
            t += &format!("#EXT-X-PROGRAM-DATE-TIME:{}\n", c.to_rfc3339());
        }
        for i in 0..u64::from(n) {
            t += &format!("#EXTINF:2.0,\n/seg/{}\n", first + i);
        }
        if self.ends && n == self.count {
            t += "#EXT-X-ENDLIST\n";
        }
        // As YouTube does when it is asked to.
        assert_eq!(asked.headers["accept-encoding"], "gzip");
        let mut zip = GzEncoder::new(Vec::new(), Compression::fast());
        zip.write_all(t.as_bytes()).unwrap();
        ResponseTemplate::new(200)
            .insert_header("content-encoding", "gzip")
            .set_body_bytes(zip.finish().unwrap())
    }
}

/// `segments` of the output under the numbers from `first` on.
async fn youtube(first: u64, segments: &[Vec<u8>], ends: bool) -> MockServer {
    let server = MockServer::start().await;
    let live = Live {
        clock: Some(CLOCK),
        first,
        looks: AtomicU32::new(0),
        count: segments.len() as u32,
        ends,
    };
    Mock::given(method("GET"))
        .and(path("/live.m3u8"))
        .respond_with(live)
        .mount(&server)
        .await;
    for (i, s) in segments.iter().enumerate() {
        Mock::given(path(format!("/seg/{}", first + i as u64)))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(s.clone()))
            .mount(&server)
            .await;
    }
    server
}

/// An output of these parts of the program, in segments of about 2 s.
fn output(parts: &[std::ops::Range<usize>]) -> Vec<Vec<u8>> {
    let f = frames();
    let all: Vec<&[u8]> = parts.iter().flat_map(|p| f[p.clone()].to_vec()).collect();
    all.chunks(86).map(|c| c.concat()).collect()
}

struct Run {
    status: Arc<Mutex<Status>>,
    reports: Arc<Mutex<Vec<Report>>>,
    _dir: tempfile::TempDir,
    _server: MockServer,
    task: tokio::task::JoinHandle<Infallible>,
}

impl Drop for Run {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn watch(server: MockServer, program: Program) -> Run {
    watch_with(TIMING, "", server, program)
}

/// `before` is Python that yt-dlp runs first; `runs` is how often it ran.
fn watch_with(timing: Timing, before: &str, server: MockServer, program: Program) -> Run {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("yt-dlp");
    let url = format!("{}/live.m3u8", server.uri());
    let script = format!(
        "log = open(__file__ + '.runs', 'a+')\nlog.write('x')\nlog.seek(0)\n\
         runs = len(log.read())\n{before}\nprint('is_live\\n{url}')"
    );
    std::fs::write(&file, script).unwrap();
    let w = Watch::new(timing, YtDlp { file }, program, "DXfirv_vT-E");
    let (status, reports) = (w.status(), Arc::<Mutex<Vec<Report>>>::default());
    let heard = Arc::clone(&reports);
    let task = tokio::spawn(w.run(move |r| heard.lock().unwrap().push(r.clone())));
    Run {
        status,
        reports,
        _dir: dir,
        _server: server,
        task,
    }
}

impl Run {
    async fn until(&self, what: &str, f: impl Fn(&Status) -> bool) -> Status {
        for _ in 0..2000 {
            let s = lock(&self.status).clone();
            if f(&s) {
                return s;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("never {what}: {:?}", lock(&self.status));
    }
}

#[tokio::test]
async fn a_passage_youtube_left_out_is_reported() {
    let out = output(&[secs(2.0, 13.0), secs(17.0, 29.0)]);
    let run = watch(youtube(700, &out, false).await, program());
    let s = run.until("a jump", |s| !s.jumps.is_empty()).await;
    assert_eq!(s.video, "DXfirv_vT-E");
    assert_eq!(s.unknown, None);
    let j = s.jumps[0].clone();
    assert_eq!(j.kind, Kind::Skip);
    assert!((j.secs - 4.0).abs() < 0.1, "{j:?}");
    assert!(j.between_secs < 0.2, "{j:?}");
    // 11 s after the output began, by YouTube's clock.
    let at = j.at_ms - CLOCK * 1000;
    assert!((10_800..11_200).contains(&at), "{at}");
    // At the end of the output: the program is 1 s further.
    let s = run
        .until("at the end", |s| s.behind_secs.is_some_and(|b| b < 2.0))
        .await;
    assert!(s.behind_secs.unwrap() > 0.5, "{s:?}");
    assert_eq!(*run.reports.lock().unwrap(), s.jumps);
    assert_eq!(s.jumps.len(), 1);
}

#[tokio::test]
async fn an_output_that_plays_on_has_no_report_and_ends_as_unknown() {
    let out = output(&[secs(1.0, 25.0)]);
    let run = watch(youtube(0, &out, true).await, program());
    let s = run
        .until("at the end", |s| s.behind_secs.is_some_and(|b| b < 8.0))
        .await;
    assert_eq!(s.unknown, None);
    let over = Some("the broadcast is over".to_string());
    let s = run.until("over", |s| s.unknown == over).await;
    assert_eq!((s.behind_secs, s.jumps.len()), (None, 0));
}

#[tokio::test]
async fn a_foreign_sound_is_no_verdict() {
    let out = output(&[secs(1.0, 12.0)]);
    let run = watch(youtube(0, &out, false).await, Program::default());
    let s = run
        .until("heard", |s| {
            s.unknown.as_ref().is_some_and(|u| u.contains("for 10 s"))
        })
        .await;
    assert_eq!((s.behind_secs, s.jumps.len()), (None, 0));
}

/// One segment is refused for good: the watch goes on behind it and makes no
/// jump of the hole.
#[tokio::test]
async fn a_segment_that_never_comes_is_no_jump() {
    let out = output(&[secs(0.0, 29.0)]);
    let server = MockServer::start().await;
    Mock::given(path("/seg/5"))
        .respond_with(ResponseTemplate::new(404))
        .with_priority(1)
        .mount(&server)
        .await;
    for (i, s) in out.iter().enumerate() {
        Mock::given(path(format!("/seg/{i}")))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(s.clone()))
            .mount(&server)
            .await;
    }
    let live = Live {
        clock: None,
        first: 0,
        looks: AtomicU32::new(0),
        count: out.len() as u32,
        ends: false,
    };
    Mock::given(path("/live.m3u8"))
        .respond_with(live)
        .mount(&server)
        .await;
    let run = watch(server, program());
    let refused = |s: &Status| s.unknown.as_ref().is_some_and(|u| u.contains("404"));
    let s = run.until("refused", refused).await;
    let why = s.unknown.unwrap();
    assert!(!why.contains("/seg/"), "no address in the status: {why}");
    run.until("heard again", |s| s.unknown.is_none()).await;
    run.until("at the end", |s| s.behind_secs.is_some_and(|b| b < 3.0))
        .await;
    assert_eq!(*run.reports.lock().unwrap(), []);
}

/// The address expires after some hours, and an outage makes the next yt-dlp
/// fail too. The segments keep their numbers, so a jump over that time is
/// still seen.
#[tokio::test]
async fn a_new_address_goes_on_where_the_old_one_ended() {
    let out = output(&[secs(2.0, 14.0), secs(18.0, 29.0)]);
    let server = youtube(0, &out, false).await;
    // The last segment before the jump.
    Mock::given(path("/seg/5"))
        .respond_with(ResponseTemplate::new(403))
        .with_priority(1)
        .up_to_n_times(3)
        .mount(&server)
        .await;
    let outage = "if runs == 2: raise SystemExit('ERROR: no network')";
    let run = watch_with(TIMING, outage, server, program());
    let s = run.until("a jump", |s| !s.jumps.is_empty()).await;
    assert!((s.jumps[0].secs - 4.0).abs() < 0.1, "{s:?}");
}

/// The ingest of YouTube got nothing more: the playlist is there and does not
/// grow.
#[tokio::test]
async fn an_output_that_stands_still_is_no_verdict() {
    let out = output(&[secs(1.0, 12.0)]);
    let timing = Timing {
        still: Duration::from_millis(50),
        ..TIMING
    };
    let run = watch_with(timing, "", youtube(0, &out, false).await, program());
    run.until("heard", |s| s.unknown.is_none()).await;
    let still = Some("YouTube gives out no new sound".to_string());
    let s = run.until("still", |s| s.unknown == still).await;
    assert_eq!((s.behind_secs, s.jumps.len()), (None, 0));
}

/// `lists` one after the other, each a first number and how many segments; the
/// last one stays.
async fn youtube_of(out: &[Vec<u8>], lists: Vec<(usize, usize)>) -> MockServer {
    let texts = lists.into_iter().map(|(first, n)| {
        let segments = (first..first + n).map(|i| format!("/seg/{i}\n"));
        let text = format!("#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:{first}\n");
        text + &segments.collect::<String>()
    });
    youtube_says(out, texts.collect()).await
}

/// These playlists one after the other; the last one stays.
async fn youtube_says(out: &[Vec<u8>], playlists: Vec<String>) -> MockServer {
    let server = MockServer::start().await;
    for (i, s) in out.iter().enumerate() {
        Mock::given(path(format!("/seg/{i}")))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(s.clone()))
            .mount(&server)
            .await;
    }
    let looks = AtomicU32::new(0);
    Mock::given(path("/live.m3u8"))
        .respond_with(move |_: &Request| {
            let look = looks.fetch_add(1, Ordering::Relaxed) as usize;
            let text = &playlists[look.min(playlists.len() - 1)];
            ResponseTemplate::new(200).set_body_string(text.as_str())
        })
        .mount(&server)
        .await;
    server
}

/// The playlist holds just the segment to hear next.
#[tokio::test]
async fn a_playlist_that_begins_with_the_next_segment_has_no_hole() {
    let out = output(&[secs(0.0, 12.0), secs(16.0, 29.0)]);
    let lists = (0..out.len()).map(|i| (i, 1)).collect();
    let run = watch(youtube_of(&out, lists).await, program());
    let s = run.until("a jump", |s| !s.jumps.is_empty()).await;
    assert!((s.jumps[0].secs - 4.0).abs() < 0.1, "{s:?}");
}

/// After an hour without YouTube the playlist has moved on.
#[tokio::test]
async fn a_hole_in_the_playlist_is_no_jump() {
    let out = output(&[secs(0.0, 29.0)]);
    let lists = [(0, 5)]
        .into_iter()
        .chain((3..=8).map(|n| (out.len() - 8, n)));
    let run = watch(youtube_of(&out, lists.collect()).await, program());
    run.until("at the end", |s| s.behind_secs.is_some_and(|b| b < 3.0))
        .await;
    assert_eq!(*run.reports.lock().unwrap(), []);
}

/// Some minutes after "Go live" YouTube closes the playlist and begins a new one
/// that counts from 0 again, at a later segment (service of 30.12.2026: a
/// "skip" of 155 s that nobody missed). A real jump behind that is still seen.
#[tokio::test]
async fn a_new_playlist_that_counts_from_0_again_is_no_jump() {
    let out = output(&[secs(0.0, 18.0), secs(20.0, 30.0)]);
    // The playlist of the segments `from..to`, numbered from 0.
    let list = |from: usize, to: usize| {
        let began = chrono::DateTime::from_timestamp(CLOCK + 2 * from as i64, 0).unwrap();
        let began = began.to_rfc3339();
        let segments = (from..to).map(|i| format!("#EXTINF:2.0,\n/seg/{i}\n"));
        let head = "#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:0\n#EXT-X-PROGRAM-DATE-TIME:";
        format!("{head}{began}\n{}", segments.collect::<String>())
    };
    let first = [list(0, 3), list(0, 4), list(0, 5) + "#EXT-X-ENDLIST\n"];
    let second = (5..=out.len()).map(|to| list(2, to));
    let lists = first.into_iter().chain(second).collect();
    let run = watch(youtube_says(&out, lists).await, program());
    run.until("at the end", |s| s.behind_secs.is_some_and(|b| b < 2.0))
        .await;
    let told = run.reports.lock().unwrap().clone();
    let told: Vec<_> = told.iter().map(|j| (j.kind, j.secs.round())).collect();
    assert_eq!(told, [(Kind::Skip, 2.0)]);
}

#[test]
fn a_reason_is_news_once() {
    let mut s = Status {
        behind_secs: Some(1.0),
        ..Status::default()
    };
    assert!(s.set_unknown("a".into()));
    assert_eq!((s.unknown.as_deref(), s.behind_secs), (Some("a"), None));
    assert!(!s.set_unknown("a".into()));
    assert!(s.set_unknown("b".into()));
}

#[tokio::test]
async fn no_address_is_told_and_asked_for_again() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("yt-dlp");
    std::fs::write(&file, "raise SystemExit('ERROR: Private video')").unwrap();
    let finder = YtDlp { file: file.clone() };
    let w = Watch::new(TIMING, finder, program(), "DXfirv_vT-E");
    let status = w.status();
    assert_eq!(
        lock(&status).unknown.as_deref(),
        Some("looking for the broadcast")
    );
    let server = youtube(0, &output(&[secs(0.0, 20.0)]), false).await;
    let task = tokio::spawn(w.run(|_| {}));
    let wait = async |f: &dyn Fn(&Status) -> bool| {
        for _ in 0..3000 {
            if f(&lock(&status)) {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        false
    };
    let private = Some("yt-dlp: Private video".to_string());
    assert!(wait(&|s| s.unknown == private).await);
    let url = format!("{}/live.m3u8", server.uri());
    std::fs::write(&file, format!("print('is_live\\n{url}')")).unwrap();
    assert!(wait(&|s| s.unknown.is_none()).await, "{status:?}");
    task.abort();
}

#[test]
fn the_defaults_fit_youtubes_playlist() {
    let t = Timing::default();
    assert_eq!((t.poll.as_secs(), t.retry.as_secs()), (10, 60));
    assert_eq!(t.still.as_secs(), 30);
    assert_eq!(Format::from_asc(&[0x12, 0x08]).unwrap().channels, 1);
}
