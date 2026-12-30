//! #83: grammar mistakes in the texts of our broadcasts (`/text-check`).

use serde::Deserialize;

use super::http_get;

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
pub struct TextCheck {
    /// Only the box with the key checks.
    pub enabled: bool,
    pub checked_at: Option<String>,
    /// Why the check does not work: `key`, `credit` or `service`.
    pub problem: Option<String>,
    /// The channels YouTube did not let us read.
    pub unread: Vec<String>,
    /// How many texts were checked.
    pub checked: usize,
    pub broadcasts: Vec<WrongText>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct WrongText {
    pub id: String,
    pub channel: String,
    pub title: String,
    pub live: bool,
    pub mistakes: Vec<Mistake>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Mistake {
    pub field: String,
    pub wrong: String,
    pub right: String,
}

pub async fn get_text_check() -> Result<TextCheck, String> {
    http_get("/text-check").await
}

/// These words are no mistake, in any text.
pub async fn ignore_mistake(wrong: &str) -> Result<(), String> {
    let url = format!("{}/text-check/ignored", super::api_base());
    let answer = gloo_net::http::Request::post(&url)
        .json(&serde_json::json!({ "wrong": wrong }))
        .map_err(|e| format!("Request error: {e}"))?
        .send()
        .await
        .map_err(|e| format!("HTTP error: {e}"))?;
    if answer.ok() {
        Ok(())
    } else {
        Err(format!("HTTP {}", answer.status()))
    }
}
