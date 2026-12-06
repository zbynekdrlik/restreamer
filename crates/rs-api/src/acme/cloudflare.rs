//! The Cloudflare DNS API calls of the ACME DNS-01 challenge (#448, ported
//! from fohmixer `cloudflare.rs`, #17, onto reqwest): find the zone of the
//! name, list, add and delete the TXT records at `_acme-challenge.<name>`.
//! The token needs Zone > DNS > Edit (and Zone Read) on that zone only.

use std::path::Path;

use reqwest::Method;
use serde_json::{Value, json};

/// The Cloudflare API.
pub const API: &str = "https://api.cloudflare.com/client/v4";
/// The TTL of a challenge record (seconds; Cloudflare's minimum).
pub const TXT_TTL: u32 = 60;
/// The comment Cloudflare shows on a challenge record; only records with it
/// are ever deleted.
pub const TXT_COMMENT: &str = "restreamer ACME DNS-01 (removed after the check)";
/// The bound of one API call.
pub const TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// The Cloudflare API token. Its `Debug` never shows the value.
pub struct CfToken(String);

impl std::fmt::Debug for CfToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CfToken(***)")
    }
}

impl CfToken {
    /// The token in `path` (surrounding whitespace dropped). The error names
    /// the path and the problem, never the content.
    pub fn load(path: &Path) -> Result<Self, String> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| format!("reading the Cloudflare token file {}: {e}", path.display()))?;
        let token = text.trim();
        if token.is_empty() || token.chars().any(char::is_whitespace) {
            return Err(format!(
                "the Cloudflare token file {} does not hold one token",
                path.display()
            ));
        }
        Ok(Self(token.to_string()))
    }

    #[cfg(test)]
    pub fn new(token: &str) -> Self {
        Self(token.to_string())
    }
}

/// The zones a name may belong to, longest first, down to two labels.
pub fn zone_candidates(name: &str) -> Vec<String> {
    let labels: Vec<&str> = name.split('.').collect();
    (0..labels.len().saturating_sub(1))
        .map(|skip| labels[skip..].join("."))
        .collect()
}

/// One API client for one token.
pub struct Dns<'a> {
    http: &'a reqwest::Client,
    base: &'a str,
    token: &'a CfToken,
}

impl<'a> Dns<'a> {
    /// The API at `base` (normally [`API`]) with `token`.
    pub fn new(http: &'a reqwest::Client, base: &'a str, token: &'a CfToken) -> Self {
        Self { http, base, token }
    }

    /// One call: its `result`, or an error with the HTTP status and
    /// Cloudflare's first error message (never the token).
    async fn call(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Value, String> {
        let what = format!("Cloudflare {method} {path}");
        let mut request = self
            .http
            .request(method, format!("{}{path}", self.base))
            .bearer_auth(&self.token.0)
            .timeout(TIMEOUT);
        if let Some(body) = body {
            request = request.json(body);
        }
        let reply = request
            .send()
            .await
            .map_err(|e| format!("{what}: {}", e.without_url()))?;
        let status = reply.status().as_u16();
        let text = reply
            .text()
            .await
            .map_err(|e| format!("{what}: {}", e.without_url()))?;
        let answer: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        if (200..300).contains(&status) && answer["success"] == json!(true) {
            return Ok(answer["result"].clone());
        }
        let message = answer["errors"][0]["message"]
            .as_str()
            .map_or_else(|| snippet(&text), str::to_string);
        Err(format!("{what}: HTTP {status}: {message}"))
    }

    /// The id of the zone `name` belongs to (the longest zone this token sees).
    pub async fn zone_id(&self, name: &str) -> Result<String, String> {
        for candidate in zone_candidates(name) {
            let zones = self
                .call(Method::GET, &format!("/zones?name={candidate}"), None)
                .await?;
            if let Some(id) = zones[0]["id"].as_str() {
                return Ok(id.to_string());
            }
        }
        Err(format!(
            "no Cloudflare zone for {name}: the token must see its zone (Zone Read, DNS Edit)"
        ))
    }

    /// The ids of our TXT records at `fqdn` (their comment is
    /// [`TXT_COMMENT`]; a record another client made is never touched).
    pub async fn txt_records(&self, zone: &str, fqdn: &str) -> Result<Vec<String>, String> {
        let records = self
            .call(
                Method::GET,
                &format!("/zones/{zone}/dns_records?type=TXT&name={fqdn}"),
                None,
            )
            .await?;
        Ok(records
            .as_array()
            .map(|all| {
                all.iter()
                    .filter(|r| r["comment"] == TXT_COMMENT)
                    .filter_map(|r| r["id"].as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default())
    }

    /// Adds the TXT record `fqdn` = `content`: its id.
    pub async fn add_txt(&self, zone: &str, fqdn: &str, content: &str) -> Result<String, String> {
        let body = json!({
            "type": "TXT",
            "name": fqdn,
            "content": content,
            "ttl": TXT_TTL,
            "comment": TXT_COMMENT,
        });
        let record = self
            .call(
                Method::POST,
                &format!("/zones/{zone}/dns_records"),
                Some(&body),
            )
            .await?;
        record["id"]
            .as_str()
            .map(str::to_string)
            .ok_or_else(|| format!("Cloudflare created a TXT record without an id: {record}"))
    }

    /// Deletes the record `id`.
    pub async fn delete(&self, zone: &str, id: &str) -> Result<(), String> {
        self.call(
            Method::DELETE,
            &format!("/zones/{zone}/dns_records/{id}"),
            None,
        )
        .await
        .map(|_| ())
    }
}

/// The start of a non-JSON answer, for the error.
fn snippet(text: &str) -> String {
    text.chars().take(200).collect()
}

#[cfg(test)]
#[path = "cloudflare_double.rs"]
pub(crate) mod double;

#[cfg(test)]
#[path = "cloudflare_tests.rs"]
mod tests;
