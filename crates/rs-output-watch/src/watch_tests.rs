//! The whole watch against a small HTTP server, with real AAC.

use super::*;
use crate::aac::Format;
use std::sync::atomic::{AtomicU32, Ordering};
use wiremock::matchers::{method, path, path_regex};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

/// 30 s of made-up notes: no second sounds like another.
const NOTES: &[u8] = include_bytes!("../tests/fixtures/notes-30s-44100-mono.aac");
const FRAMES_PER_SEC: f32 = 44_100.0 / 1024.0;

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
    first: u64,
    looks: AtomicU32,
    count: u32,
    ends: bool,
}

impl Respond for Live {
    fn respond(&self, _: &Request) -> ResponseTemplate {
        let n = (3 + self.looks.fetch_add(1, Ordering::Relaxed)).min(self.count);
        let first = self.first;
        let mut t = format!("#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:{first}\n");
        for i in 0..u64::from(n) {
            t += &format!("#EXTINF:2.0,\n/seg/{}\n", first + i);
        }
        if self.ends && n == self.count {
            t += "#EXT-X-ENDLIST\n";
        }
        ResponseTemplate::new(200).set_body_string(t)
    }
}

/// `segments` of the output under the numbers from `first` on.
async fn youtube(first: u64, segments: &[Vec<u8>], ends: bool) -> MockServer {
    let server = MockServer::start().await;
    let live = Live {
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
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("yt-dlp");
    let url = format!("{}/live.m3u8", server.uri());
    std::fs::write(&file, format!("print('is_live\\n{url}')")).unwrap();
    let timing = Timing {
        poll: Duration::from_millis(10),
        retry: Duration::from_millis(10),
    };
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
        for _ in 0..3000 {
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
    let before = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let run = watch(youtube(700, &out, false).await, program());
    let s = run.until("a jump", |s| !s.jumps.is_empty()).await;
    assert_eq!(s.video, "DXfirv_vT-E");
    assert_eq!(s.unknown, None);
    let j = s.jumps[0].clone();
    assert_eq!(j.kind, Kind::Skip);
    assert!((j.secs - 4.0).abs() < 0.1, "{j:?}");
    assert!(j.between_secs < 0.2, "{j:?}");
    // Found a few seconds of sound after it happened.
    let late = before.as_millis() as i64 - j.at_ms;
    assert!((-25_000..15_000).contains(&late), "{late}");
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

/// The address expires after some hours. The segments keep their numbers, so
/// a jump over that moment is still seen.
#[tokio::test]
async fn a_new_address_goes_on_where_the_old_one_ended() {
    let out = output(&[secs(2.0, 14.0), secs(18.0, 29.0)]);
    let server = youtube(0, &out, false).await;
    Mock::given(path_regex("/live.m3u8"))
        .respond_with(ResponseTemplate::new(403))
        .with_priority(1)
        .up_to_n_times(3)
        .mount(&server)
        .await;
    // The first address dies at once; later ones every few looks.
    let run = watch(server, program());
    let s = run.until("a jump", |s| !s.jumps.is_empty()).await;
    assert!((s.jumps[0].secs - 4.0).abs() < 0.1, "{s:?}");
}

#[tokio::test]
async fn no_address_is_told_and_asked_for_again() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("yt-dlp");
    std::fs::write(&file, "raise SystemExit('ERROR: Private video')").unwrap();
    let timing = Timing {
        poll: Duration::from_millis(10),
        retry: Duration::from_millis(10),
    };
    let finder = YtDlp { file: file.clone() };
    let w = Watch::new(timing, finder, program(), "DXfirv_vT-E");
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
    assert_eq!(Format::from_asc(&[0x12, 0x08]).unwrap().channels, 1);
}
