//! Where YouTube serves the sound of a broadcast: asked from `yt-dlp`, which
//! follows YouTube's changes. It ships in our package at a fixed version.

use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use reqwest::Url;
use tokio::process::Command;

/// The sound-only HLS renditions: 128 kbit/s AAC-LC, or 48 kbit/s HE-AAC. Any
/// other one only so that yt-dlp still says the status: a broadcast that has
/// just ended has no HLS.
const FORMATS: &str = "234/233/b*[protocol!*=m3u8]";

const TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Debug, Clone)]
pub struct YtDlp {
    /// The `yt-dlp` zipapp, run with the box's `python3`.
    pub file: PathBuf,
}

impl YtDlp {
    /// The audio playlist of `video`, or why there is none now.
    pub async fn find(&self, video: &str) -> Result<Url, String> {
        // `nice`: it needs about 1 s of CPU, beside OBS.
        let run = Command::new("nice")
            .args(["-n", "10", "python3"])
            .arg(&self.file)
            .args(["--ignore-config", "--no-cache-dir", "--no-warnings"])
            .args(["-f", FORMATS, "--print", "live_status", "--print", "url"])
            .arg(format!("https://www.youtube.com/watch?v={video}"))
            .stdin(Stdio::null())
            .kill_on_drop(true)
            .output();
        let out = match tokio::time::timeout(TIMEOUT, run).await {
            Ok(Ok(out)) => out,
            Ok(Err(e)) => return Err(format!("yt-dlp does not run: {e}")),
            Err(_) => return Err(format!("yt-dlp took over {} s", TIMEOUT.as_secs())),
        };
        if !out.status.success() {
            let text = String::from_utf8_lossy(&out.stderr);
            let line = text.lines().rfind(|l| !l.trim().is_empty());
            let line = line.unwrap_or("it said nothing").trim();
            return Err(format!("yt-dlp: {}", line.trim_start_matches("ERROR: ")));
        }
        answer(&String::from_utf8_lossy(&out.stdout))
    }
}

/// Reads the two printed lines: the live status and the address.
fn answer(out: &str) -> Result<Url, String> {
    let mut lines = out.lines().map(str::trim);
    match lines.next() {
        Some("is_live") => {}
        Some(other) => return Err(format!("the broadcast is not live ({other})")),
        None => return Err("yt-dlp: no answer".into()),
    }
    lines
        .next()
        .and_then(|u| Url::parse(u).ok())
        .filter(|u| u.path().ends_with(".m3u8"))
        .ok_or_else(|| "yt-dlp: no sound playlist".into())
}

/// The broadcast a Studio control room page shows; `None` on every other page
/// of Studio (an old video is opened at `/edit`).
pub fn video_of_room(url: &str) -> Option<&str> {
    let rest = url.strip_prefix("https://studio.youtube.com/video/")?;
    let (id, page) = rest.split_once('/')?;
    (is_video_id(id) && page.starts_with("livestreaming")).then_some(id)
}

pub fn is_video_id(id: &str) -> bool {
    let valid = |c: char| c.is_ascii_alphanumeric() || c == '-' || c == '_';
    id.len() == 11 && id.chars().all(valid)
}

#[cfg(test)]
#[path = "finder_tests.rs"]
mod tests;
