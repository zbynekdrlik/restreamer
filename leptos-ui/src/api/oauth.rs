//! YouTube OAuth-grant endpoint helpers, split out of `api/mod.rs` to keep it
//! under the 1000-line cap (#199).

use super::{OAuthGrant, OauthSuggest, api_base, http_get};
use serde::{Deserialize, Serialize};

/// List authorized YouTube OAuth grants (for the edit-endpoint OAuth dropdown).
pub async fn list_oauth_grants() -> Result<Vec<OAuthGrant>, String> {
    http_get("/youtube/oauths").await
}

/// #476: the resolution setting of one YouTube endpoint's key.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct YoutubeKeySetting {
    pub endpoint_id: i64,
    pub alias: String,
    /// `variable`, `fixed` or `unknown`.
    pub verdict: String,
    #[serde(default)]
    pub setting: Option<String>,
}

impl YoutubeKeySetting {
    /// The note next to the endpoint's name.
    pub fn label(&self) -> String {
        match (self.verdict.as_str(), self.setting.as_deref()) {
            ("variable", _) => "kľúč v poriadku".into(),
            ("fixed", s) => format!("kľúč s pevným rozlíšením {}", s.unwrap_or("?")),
            _ => "kľúč sa nedá overiť: kanál nie je pripojený alebo YouTube neodpovedal".into(),
        }
    }
}

/// The key setting of every enabled YouTube endpoint.
pub async fn youtube_key_settings() -> Result<Vec<YoutubeKeySetting>, String> {
    http_get("/youtube/key-settings").await
}

/// Server-side auto-suggest verdict for one endpoint's stream key.
pub async fn oauth_suggest(id: i64) -> Result<OauthSuggest, String> {
    http_get(&format!("/endpoints/{id}/oauth-suggest")).await
}

/// Link (or, with `None`, unlink) an OAuth grant to an endpoint.
/// `POST /endpoints/{id}/link-oauth` returns 204 No Content, so this does
/// not parse a response body — any 2xx is success.
pub async fn link_endpoint_oauth(id: i64, oauth_id: Option<i64>) -> Result<(), String> {
    #[derive(Serialize)]
    struct Body {
        oauth_id: Option<i64>,
    }
    let url = format!("{}/endpoints/{id}/link-oauth", api_base());
    let resp = gloo_net::http::Request::post(&url)
        .header("Content-Type", "application/json")
        .body(serde_json::to_string(&Body { oauth_id }).map_err(|e| e.to_string())?)
        .map_err(|e| format!("Request error: {e}"))?
        .send()
        .await
        .map_err(|e| format!("HTTP error: {e}"))?;
    if !resp.ok() {
        return Err(format!("HTTP {}", resp.status()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_verdict_has_its_own_note() {
        let label = |verdict: &str, setting: Option<&str>| {
            YoutubeKeySetting {
                endpoint_id: 1,
                alias: "a".into(),
                verdict: verdict.into(),
                setting: setting.map(str::to_string),
            }
            .label()
        };
        assert_eq!(label("variable", None), "kľúč v poriadku");
        assert_eq!(
            label("fixed", Some("2160p 30fps")),
            "kľúč s pevným rozlíšením 2160p 30fps"
        );
        assert_eq!(
            label("unknown", None),
            "kľúč sa nedá overiť: kanál nie je pripojený alebo YouTube neodpovedal"
        );
    }
}
