//! The media playlist of a live stream: which pieces of sound exist now.

use reqwest::Url;

#[derive(Debug, Clone, PartialEq)]
pub struct Segment {
    /// Counts up by one for the whole broadcast, also over a new playlist URL.
    pub seq: u64,
    pub url: Url,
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
    for line in lines {
        if let Some(n) = line.strip_prefix("#EXT-X-MEDIA-SEQUENCE:") {
            seq = Some(n.parse().ok()?);
        } else if line == "#EXT-X-ENDLIST" {
            p.ended = true;
        } else if !line.is_empty() && !line.starts_with('#') {
            let n: u64 = seq?;
            p.segments.push(Segment {
                seq: n,
                url: base.join(line).ok()?,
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
