//! #83: what a channel says about its broadcasts: the titles and
//! descriptions of the announced ones and of those live now. Reading only.

use chrono::{DateTime, Utc};
use serde::Deserialize;

use crate::Result;
use crate::streams::{access_token_for_label, paginate};

/// API units of one [`broadcast_texts`]: one list per status.
pub const TEXTS_UNITS: u32 = 2;
/// API units of one [`channel_title`].
pub const TITLE_UNITS: u32 = 1;

/// One broadcast, as a viewer reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BroadcastText {
    pub id: String,
    pub title: String,
    pub description: String,
    /// `None` for one started without an announcement.
    pub starts_at: Option<DateTime<Utc>>,
    pub live: bool,
}

#[derive(Deserialize)]
struct Item {
    id: String,
    snippet: Snippet,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Snippet {
    title: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    scheduled_start_time: Option<DateTime<Utc>>,
}

#[derive(Deserialize)]
struct Channel {
    snippet: ChannelSnippet,
}

#[derive(Deserialize)]
struct ChannelSnippet {
    title: String,
}

/// The broadcasts of the sign-in `label` that are announced or live now.
pub async fn broadcast_texts(pool: &sqlx::SqlitePool, label: &str) -> Result<Vec<BroadcastText>> {
    let token = access_token_for_label(pool, label).await?;
    let mut texts = Vec::new();
    for (status, live) in [("active", true), ("upcoming", false)] {
        let filter = &[("broadcastStatus", status), ("broadcastType", "all")];
        let items: Vec<Item> = paginate(&token, "liveBroadcasts", "id,snippet", filter).await?;
        texts.extend(items.into_iter().map(|item| BroadcastText {
            id: item.id,
            title: item.snippet.title,
            description: item.snippet.description,
            starts_at: item.snippet.scheduled_start_time,
            live,
        }));
    }
    Ok(texts)
}

/// The name of the channel of the sign-in `label`.
pub async fn channel_title(pool: &sqlx::SqlitePool, label: &str) -> Result<Option<String>> {
    let token = access_token_for_label(pool, label).await?;
    let mine: Vec<Channel> = paginate(&token, "channels", "snippet", &[("mine", "true")]).await?;
    Ok(mine.into_iter().next().map(|c| c.snippet.title))
}

#[cfg(test)]
#[path = "texts_tests.rs"]
mod tests;
