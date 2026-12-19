//! The media playlist of a live stream: which pieces of sound exist now.

use reqwest::Url;

#[derive(Debug, Clone, PartialEq)]
pub struct Segment {
    /// Counts up by one for the whole broadcast, also over a new playlist URL.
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
