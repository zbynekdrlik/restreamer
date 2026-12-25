//! #476: is the resolution of an endpoint's YouTube key variable or fixed?
//! Skeleton.

use rs_youtube::streams::LiveStream;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeySetting {
    Variable,
    Fixed(String),
    Unknown,
}

pub fn key_setting(_key: &str, _streams: &[LiveStream]) -> KeySetting {
    KeySetting::Unknown
}

/// Whether the backup ingest may run on a key with this setting.
pub fn backup_allowed(_setting: &KeySetting) -> bool {
    true
}

#[cfg(test)]
#[path = "youtube_key_setting_tests.rs"]
mod tests;
