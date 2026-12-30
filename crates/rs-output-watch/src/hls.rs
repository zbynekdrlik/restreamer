//! The media playlist of a live stream: which pieces of sound exist now.

use reqwest::Url;

#[derive(Debug, Clone, PartialEq)]
pub struct Segment {
    /// Counts up by one, also over a new playlist URL. YouTube can begin anew
    /// within a broadcast: see [`Playlist::goes_on`].
    pub seq: u64,
    pub url: Url,
    /// When YouTube had got its last sound, in Unix-epoch ms.
    pub end_ms: Option<i64>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Playlist {
    pub segments: Vec<Segment>,
    /// The broadcast is over: no segment will follow.
    pub ended: bool,
}

/// How far the time of one segment may be off. YouTube gives the same time at
/// every look (measured on 30.12.2026), and its shortest segments have 1 s.
const SAME_MS: i64 = 500;

impl Playlist {
    /// Whether the numbers still count the same segments: those below `next`,
    /// and no others, had ended at `heard_ms`, when the last one that was heard
    /// did. Some minutes after "Go live" YouTube closes the playlist and the
    /// new one counts from 0 again, from a later segment on.
    pub fn goes_on(&self, next: u64, heard_ms: i64) -> bool {
        self.segments.iter().all(|s| {
            let ended = s.end_ms.map(|end| end <= heard_ms + SAME_MS);
            ended.is_none_or(|ended| ended == (s.seq < next))
        })
    }
}

/// `None` when `text` is no media playlist. `base` is where it came from.
pub fn parse(text: &str, base: &Url) -> Option<Playlist> {
    let mut lines = text.lines().map(str::trim);
    if lines.next()? != "#EXTM3U" {
        return None;
    }
    let (mut seq, mut p) = (None, Playlist::default());
    let (mut clock, mut ms) = (None, 0.0);
    for line in lines {
        if let Some(n) = line.strip_prefix("#EXT-X-MEDIA-SEQUENCE:") {
            seq = Some(n.parse().ok()?);
        } else if let Some(time) = line.strip_prefix("#EXT-X-PROGRAM-DATE-TIME:") {
            let time = chrono::DateTime::parse_from_rfc3339(time).ok();
            clock = time.map(|t| t.timestamp_millis());
        } else if let Some(secs) = line.strip_prefix("#EXTINF:") {
            let secs = secs.split(',').next()?;
            ms = secs.parse::<f64>().ok()? * 1000.0;
        } else if line == "#EXT-X-ENDLIST" {
            p.ended = true;
        } else if !line.is_empty() && !line.starts_with('#') {
            let n: u64 = seq?;
            clock = clock.map(|c| c + ms as i64);
            p.segments.push(Segment {
                seq: n,
                url: base.join(line).ok()?,
                end_ms: clock,
            });
            seq = Some(n + 1);
        }
    }
    // A live playlist always numbers its segments.
    seq.map(|_| p)
}

#[cfg(test)]
#[path = "hls_tests.rs"]
mod tests;
