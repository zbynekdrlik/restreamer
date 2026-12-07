//! Endpoint configuration API (`/endpoints`). Split out of `api/mod.rs`
//! (file-size cap) when #444 added the custom RTMP server URL.

use serde::Serialize;

use super::{EndpointConfig, http_delete, http_get, http_post_json, http_put_json};

/// The `service_type` of a custom RTMP endpoint (#444).
pub const CUSTOM_RTMP: &str = "CUSTOM_RTMP";

pub async fn list_endpoints() -> Result<Vec<EndpointConfig>, String> {
    http_get("/endpoints").await
}

/// Body of `POST /endpoints`. `rtmp_url` is sent only for a CUSTOM_RTMP
/// endpoint (#444); the server requires it there and ignores it elsewhere.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct CreateEndpointBody {
    pub alias: String,
    pub service_type: String,
    pub stream_key: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rtmp_url: Option<String>,
}

impl CreateEndpointBody {
    pub fn new(alias: &str, service_type: &str, stream_key: &str, rtmp_url: &str) -> Self {
        Self {
            alias: alias.to_string(),
            service_type: service_type.to_string(),
            stream_key: stream_key.to_string(),
            rtmp_url: (service_type == CUSTOM_RTMP).then(|| rtmp_url.trim().to_string()),
        }
    }
}

pub async fn create_endpoint(body: &CreateEndpointBody) -> Result<serde_json::Value, String> {
    http_post_json("/endpoints", body).await
}

pub async fn delete_endpoint(id: i64) -> Result<(), String> {
    http_delete(&format!("/endpoints/{id}")).await
}

/// Request body for updating an endpoint (all fields optional).
#[derive(Debug, Clone, Serialize, Default)]
pub struct UpdateEndpointRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub alias: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_fast: Option<bool>,
    /// #444: the CUSTOM_RTMP server URL; absent keeps the stored one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rtmp_url: Option<String>,
}

pub async fn update_endpoint(id: i64, req: &UpdateEndpointRequest) -> Result<(), String> {
    http_put_json(&format!("/endpoints/{id}"), req).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_custom_endpoint_body_carries_the_trimmed_url() {
        let b = CreateEndpointBody::new("Castr", CUSTOM_RTMP, "k", " rtmp://fr.castr.io/static ");
        assert_eq!(b.rtmp_url.as_deref(), Some("rtmp://fr.castr.io/static"));
        let json = serde_json::to_value(&b).unwrap();
        assert_eq!(json["rtmp_url"], "rtmp://fr.castr.io/static");
        assert_eq!(json["service_type"], "CUSTOM_RTMP");
    }

    #[test]
    fn a_fixed_service_body_sends_no_url() {
        let b = CreateEndpointBody::new("yt", "YT_RTMP", "k", "rtmp://typed.before/switch");
        let json = serde_json::to_value(&b).unwrap();
        assert!(json.get("rtmp_url").is_none(), "{json}");
    }
}
