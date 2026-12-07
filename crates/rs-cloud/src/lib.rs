/// Hetzner Cloud API client for managing delivery VPS instances.
///
/// Handles full lifecycle: create from image/snapshot, health monitoring,
/// binary version checks, snapshot management, and teardown.
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub mod hetzner;

#[derive(Debug, Error)]
pub enum CloudError {
    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("API error: {status} - {message}")]
    Api { status: u16, message: String },
    #[error("server not found: {0}")]
    ServerNotFound(String),
    #[error("snapshot not found: {0}")]
    SnapshotNotFound(String),
    #[error("timeout waiting for server: {0}")]
    Timeout(String),
    #[error("{0}")]
    Other(String),
}

pub type Result<T> = std::result::Result<T, CloudError>;

/// Configuration for Hetzner Cloud operations.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HetznerConfig {
    pub api_token: String,
    pub location: String,
    pub default_server_type: String,
    pub snapshot_label: String,
    pub ssh_key_name: String,
}

impl Default for HetznerConfig {
    fn default() -> Self {
        Self {
            api_token: String::new(),
            location: "fsn1".to_string(),
            default_server_type: "cpx22".to_string(),
            snapshot_label: "rs-delivery".to_string(),
            ssh_key_name: "restreamer".to_string(),
        }
    }
}

/// Server status in our tracking database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ServerStatus {
    Creating,
    Running,
    Stopping,
    Deleted,
    Failed,
}

impl std::fmt::Display for ServerStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Creating => write!(f, "creating"),
            Self::Running => write!(f, "running"),
            Self::Stopping => write!(f, "stopping"),
            Self::Deleted => write!(f, "deleted"),
            Self::Failed => write!(f, "failed"),
        }
    }
}

impl std::str::FromStr for ServerStatus {
    type Err = String;
    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "creating" => Ok(Self::Creating),
            "running" => Ok(Self::Running),
            "stopping" => Ok(Self::Stopping),
            "deleted" => Ok(Self::Deleted),
            "failed" => Ok(Self::Failed),
            other => Err(format!("unknown server status: {other}")),
        }
    }
}

/// Represents a tracked delivery instance.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeliveryInstance {
    pub id: i64,
    pub hetzner_id: i64,
    pub name: String,
    pub ipv4: String,
    pub status: ServerStatus,
    pub server_type: String,
    pub event_id: Option<i64>,
    pub created_at: String,
    pub last_health_at: Option<String>,
}

/// Select server type based on endpoint count.
pub fn select_server_type(endpoint_count: usize) -> &'static str {
    match endpoint_count {
        0..=2 => "cpx22",
        3..=7 => "cpx32",
        _ => "cpx42",
    }
}

/// Resolve the Hetzner server type for a delivery VPS (#353).
///
/// An explicit `config_override` (`hetzner.server_type_override`) WINS over the
/// endpoint-count tiering; an empty/whitespace override means "auto" and falls
/// back to [`select_server_type`]. A known-deprecated `cx23/cx33/cx43` override
/// is normalized to its `cpx22/cpx32/cpx42` successor (the `de4df3e9` rename)
/// so an old `config.json` cannot push a type the Hetzner API rejects.
pub fn resolve_server_type(config_override: &str, endpoint_count: usize) -> String {
    let trimmed = config_override.trim();
    if trimmed.is_empty() {
        // "auto" — size by endpoint count.
        return select_server_type(endpoint_count).to_string();
    }
    // Explicit override. Normalize the three known-deprecated cx* strings to
    // their cpx* successors (the de4df3e9 rename) so a stale config.json can't
    // push a retired type the Hetzner API rejects.
    match trimmed.to_ascii_lowercase().as_str() {
        "cx23" => {
            tracing::warn!("hetzner.server_type_override 'cx23' is deprecated; using 'cpx22'");
            "cpx22".to_string()
        }
        "cx33" => {
            tracing::warn!("hetzner.server_type_override 'cx33' is deprecated; using 'cpx32'");
            "cpx32".to_string()
        }
        "cx43" => {
            tracing::warn!("hetzner.server_type_override 'cx43' is deprecated; using 'cpx42'");
            "cpx42".to_string()
        }
        // Hetzner server types are all lowercase, so normalize case here too —
        // a "CPX32" typo would otherwise 400 at event start.
        other => other.to_string(),
    }
}

/// The Hetzner locations a delivery VPS create tries, in order (#441): the
/// configured `primary` first, then each fallback once. Blank entries are
/// dropped; names are trimmed and lowercased (Hetzner location names are).
pub fn location_order(primary: &str, fallbacks: &[String]) -> Vec<String> {
    let mut order: Vec<String> = Vec::new();
    for loc in std::iter::once(primary).chain(fallbacks.iter().map(String::as_str)) {
        let loc = loc.trim().to_ascii_lowercase();
        if !loc.is_empty() && !order.contains(&loc) {
            order.push(loc);
        }
    }
    order
}

/// True when a `create_server` error means "this location has no capacity
/// for the server type" (#441): Hetzner's `412 - error during placement`,
/// or a `resource_unavailable` / placement message, or the server type not
/// offered there (`422`, code `unsupported_location_for_server_type`, message
/// "unsupported location for server type"). The message carries Hetzner's
/// error code as a `[code]` suffix (`HetznerClient::check_error`). Only such
/// an error moves the create to the next location; anything else (a bad
/// token, a malformed request) would fail the same way everywhere.
pub fn is_location_unavailable(err: &CloudError) -> bool {
    match err {
        CloudError::Api { status, message } => {
            let lower = message.to_ascii_lowercase();
            *status == 412
                || lower.contains("placement")
                || lower.contains("resource_unavailable")
                || lower.contains("resource unavailable")
                || names_an_unsupported_location(&lower)
        }
        _ => false,
    }
}

/// A lower-case error text that says the location does not offer the server
/// type ("unsupported location", "not supported in location fsn1", "not
/// available in location hel1"). A location named in any other error (e.g.
/// "invalid location 'xyz1'") does not count.
fn names_an_unsupported_location(lower: &str) -> bool {
    lower.contains("unsupported_location")
        || (lower.contains("location")
            && (lower.contains("unsupported")
                || lower.contains("not supported")
                || lower.contains("not available")))
}

/// S3 credentials passed to delivery VPS via cloud-init environment file.
pub struct DeliveryS3Credentials {
    pub bucket: String,
    pub region: String,
    pub endpoint: String,
    pub access_key_id: String,
    pub secret_access_key: String,
}

/// Per-instance tag of the S3 delivery-log key (#449): the first 16 hex chars
/// of SHA-256 over the instance's auth token. Two instances of one event share
/// the Hetzner name (and so the guest hostname) `rs-delivery-evt{id}`, but each
/// start draws a fresh auth token, so the tag tells them apart. Hashed because
/// the S3 key is listable by anyone with the bucket credentials and the token
/// guards the VPS API.
pub fn delivery_log_tag(auth_token: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(format!("rs-delivery-log:{auth_token}").as_bytes());
    digest.iter().take(8).map(|b| format!("{b:02x}")).collect()
}

/// S3 key of one instance's `rs-delivery.log` copy (#307, #449):
/// `delivery-logs/{server_name}-{tag}.log`. The guest log-uploader writes
/// `delivery-logs/$(hostname)-{tag}.log`; the hostname is the server name.
pub fn delivery_log_s3_key(server_name: &str, auth_token: &str) -> String {
    format!(
        "delivery-logs/{server_name}-{}.log",
        delivery_log_tag(auth_token)
    )
}

/// Generate the environment file content for rs-delivery.
fn delivery_env_file(s3: &DeliveryS3Credentials, auth_token: &str) -> String {
    format!(
        "DELIVERY_S3_BUCKET={}\nDELIVERY_S3_REGION={}\nDELIVERY_S3_ENDPOINT={}\nDELIVERY_S3_ACCESS_KEY_ID={}\nDELIVERY_S3_SECRET_ACCESS_KEY={}\nDELIVERY_AUTH_TOKEN={}\n",
        s3.bucket, s3.region, s3.endpoint, s3.access_key_id, s3.secret_access_key, auth_token,
    )
}

/// Cloud-init script for bootstrapping a delivery VPS from scratch.
/// S3 credentials are written to an environment file on disk (mode 0600)
/// so they never travel over plaintext HTTP.
pub fn bootstrap_cloud_init(
    delivery_binary_url: &str,
    s3: &DeliveryS3Credentials,
    auth_token: &str,
) -> String {
    let env_content = delivery_env_file(s3, auth_token);
    format!(
        r#"#cloud-config
packages:
  - ffmpeg
  - curl
  - unzip

write_files:
  - path: /opt/restreamer/rs-delivery.env
    permissions: '0600'
    content: |
{env_lines}
  - path: /opt/restreamer/log-uploader.sh
    permissions: '0755'
    content: |
      #!/bin/bash
      # Background watchdog: uploads rs-delivery.log to S3 every 15s so we
      # can post-mortem VPS startup crashes (rs-delivery binary dying before
      # its HTTP endpoint is reachable). Runs for the lifetime of the VPS.
      # Nice-to-have: do nothing if aws CLI isn't installed yet.
      set +e
      set -a; source /opt/restreamer/rs-delivery.env; set +a
      export AWS_ACCESS_KEY_ID="$DELIVERY_S3_ACCESS_KEY_ID"
      export AWS_SECRET_ACCESS_KEY="$DELIVERY_S3_SECRET_ACCESS_KEY"
      export AWS_DEFAULT_REGION="$DELIVERY_S3_REGION"
      HN=$(hostname)
      S3_LOG="s3://$DELIVERY_S3_BUCKET/delivery-logs/$HN-{log_tag}.log"
      while true; do
        if command -v aws >/dev/null 2>&1 && [ -s /opt/restreamer/rs-delivery.log ]; then
          aws s3 cp /opt/restreamer/rs-delivery.log "$S3_LOG" \
            --endpoint-url "$DELIVERY_S3_ENDPOINT" --quiet 2>&1 | head -5
        fi
        sleep 15
      done
  - path: /opt/restreamer/install-awscli.sh
    permissions: '0755'
    content: |
      #!/bin/bash
      # Install AWS CLI v2 from the official bundled installer (Ubuntu 24.04
      # has no awscli apt package and pip install is blocked by PEP 668).
      # This is a NICE-TO-HAVE for log capture; failures here must NOT block
      # rs-delivery from starting.
      set +e
      curl -fsSL "https://awscli.amazonaws.com/awscli-exe-linux-x86_64.zip" -o /tmp/awscliv2.zip
      unzip -qo /tmp/awscliv2.zip -d /tmp/
      /tmp/aws/install --update --bin-dir /usr/local/bin --install-dir /usr/local/aws-cli
      rm -rf /tmp/awscliv2.zip /tmp/aws
  - path: /opt/restreamer/setup.sh
    permissions: '0755'
    content: |
      #!/bin/bash
      # CRITICAL path: download rs-delivery and start it. Nothing here may
      # fail silently. Log capture (awscli install) runs separately in the
      # background and its failure does not block rs-delivery startup.
      set -ex
      mkdir -p /opt/restreamer
      echo "[setup] Downloading binary..."
      curl -fsSL -o /opt/restreamer/rs-delivery "{delivery_binary_url}"
      chmod +x /opt/restreamer/rs-delivery
      echo "[setup] Binary size: $(stat -c%s /opt/restreamer/rs-delivery) bytes"
      set -a; source /opt/restreamer/rs-delivery.env; set +a
      echo "[setup] Starting rs-delivery..."
      /opt/restreamer/rs-delivery > /opt/restreamer/rs-delivery.log 2>&1 &
      RS_PID=$!
      echo "[setup] Starting log uploader watchdog (waits for awscli)..."
      nohup /opt/restreamer/log-uploader.sh > /var/log/log-uploader.log 2>&1 &
      echo "[setup] Installing awscli in background..."
      nohup /opt/restreamer/install-awscli.sh > /var/log/install-awscli.log 2>&1 &
      sleep 3
      if ! kill -0 $RS_PID 2>/dev/null; then
        echo "[setup] ERROR: rs-delivery crashed! Log:" >&2
        cat /opt/restreamer/rs-delivery.log >&2
        exit 1
      fi
      echo "[setup] rs-delivery running as PID $RS_PID"

runcmd:
  - /opt/restreamer/setup.sh
"#,
        log_tag = delivery_log_tag(auth_token),
        env_lines = env_content
            .lines()
            .map(|l| format!("      {l}"))
            .collect::<Vec<_>>()
            .join("\n"),
    )
}

/// Cloud-init script for starting delivery from an existing snapshot.
/// Downloads the latest binary from S3 to ensure the newest version runs,
/// while the snapshot provides ffmpeg and other dependencies pre-installed.
/// S3 credentials are written to an environment file on disk (mode 0600).
pub fn snapshot_cloud_init(
    delivery_binary_url: &str,
    s3: &DeliveryS3Credentials,
    auth_token: &str,
) -> String {
    let env_content = delivery_env_file(s3, auth_token);
    format!(
        r#"#cloud-config
write_files:
  - path: /opt/restreamer/rs-delivery.env
    permissions: '0600'
    content: |
{env_lines}
  - path: /opt/restreamer/log-uploader.sh
    permissions: '0755'
    content: |
      #!/bin/bash
      # Background watchdog uploads rs-delivery.log to S3 every 15s so we
      # can post-mortem a crash of the rs-delivery binary before its HTTP
      # endpoint is reachable. Snapshots have awscli pre-installed.
      set +e
      set -a; source /opt/restreamer/rs-delivery.env; set +a
      export AWS_ACCESS_KEY_ID="$DELIVERY_S3_ACCESS_KEY_ID"
      export AWS_SECRET_ACCESS_KEY="$DELIVERY_S3_SECRET_ACCESS_KEY"
      export AWS_DEFAULT_REGION="$DELIVERY_S3_REGION"
      HN=$(hostname)
      S3_LOG="s3://$DELIVERY_S3_BUCKET/delivery-logs/$HN-{log_tag}.log"
      while true; do
        if [ -s /opt/restreamer/rs-delivery.log ]; then
          aws s3 cp /opt/restreamer/rs-delivery.log "$S3_LOG" \
            --endpoint-url "$DELIVERY_S3_ENDPOINT" --quiet 2>&1 | head -5
        fi
        sleep 15
      done

runcmd:
  # Anchor the rs-delivery pattern to the binary path so we do not kill
  # the log-uploader.sh script (whose argv references rs-delivery.log).
  - pkill -f '^/opt/restreamer/rs-delivery$' || true
  - pkill -f log-uploader || true
  - curl -fsSL -o /opt/restreamer/rs-delivery "{delivery_binary_url}"
  - chmod +x /opt/restreamer/rs-delivery
  - bash -c 'set -a; source /opt/restreamer/rs-delivery.env; set +a; nohup /opt/restreamer/rs-delivery > /opt/restreamer/rs-delivery.log 2>&1 &'
  - bash -c 'nohup /opt/restreamer/log-uploader.sh > /var/log/log-uploader.log 2>&1 &'
"#,
        log_tag = delivery_log_tag(auth_token),
        env_lines = env_content
            .lines()
            .map(|l| format!("      {l}"))
            .collect::<Vec<_>>()
            .join("\n"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn api(status: u16, message: &str) -> CloudError {
        CloudError::Api {
            status,
            message: message.to_string(),
        }
    }

    #[test]
    fn location_order_puts_the_configured_location_first_without_duplicates() {
        let fallbacks: Vec<String> = ["nbg1", "FSN1", " hel1 ", ""]
            .iter()
            .map(|s| s.to_string())
            .collect();
        assert_eq!(location_order("fsn1", &fallbacks), ["fsn1", "nbg1", "hel1"]);
        assert_eq!(location_order("hel1", &[]), ["hel1"]);
        assert_eq!(location_order(" ", &fallbacks), ["nbg1", "fsn1", "hel1"]);
    }

    #[test]
    fn only_a_capacity_error_is_location_unavailable() {
        assert!(is_location_unavailable(&api(412, "error during placement")));
        assert!(is_location_unavailable(&api(412, "precondition failed")));
        assert!(is_location_unavailable(&api(422, "resource_unavailable")));
        assert!(is_location_unavailable(&api(409, "Resource Unavailable")));
        assert!(is_location_unavailable(&api(503, "error during placement")));
        assert!(!is_location_unavailable(&api(
            401,
            "unable to authenticate"
        )));
        assert!(!is_location_unavailable(&api(422, "invalid input")));
        // The server type is not offered in this location (Hetzner 422).
        assert!(is_location_unavailable(&api(
            422,
            "unsupported location for server type"
        )));
        assert!(is_location_unavailable(&api(
            422,
            "server type cpx22 is not supported in location fsn1"
        )));
        assert!(is_location_unavailable(&api(
            422,
            "invalid input [unsupported_location_for_server_type]"
        )));
        assert!(is_location_unavailable(&api(
            412,
            "server type is not available in location hel1"
        )));
        // A location named in an unrelated input error is not a capacity
        // signal.
        assert!(!is_location_unavailable(&api(
            422,
            "invalid location 'xyz1'"
        )));
        assert!(!is_location_unavailable(&api(413, "too large")));
        assert!(!is_location_unavailable(&CloudError::Other(
            "error during placement".to_string()
        )));
    }

    fn test_creds() -> DeliveryS3Credentials {
        DeliveryS3Credentials {
            bucket: "test-bucket".to_string(),
            region: "eu-central".to_string(),
            endpoint: "https://s3.example.com".to_string(),
            access_key_id: "AKIAEXAMPLE".to_string(),
            secret_access_key: "s3cr3t".to_string(),
        }
    }

    // ----- resolve_server_type (#353) -----

    #[test]
    fn resolve_empty_override_falls_back_to_endpoint_tiering() {
        // "unset" (empty / whitespace) => the endpoint-count tiering still applies.
        for (raw, count, want) in [
            ("", 0usize, "cpx22"),
            ("   ", 2, "cpx22"),
            ("", 3, "cpx32"),
            ("\t", 7, "cpx32"),
            ("", 8, "cpx42"),
        ] {
            assert_eq!(
                resolve_server_type(raw, count),
                want,
                "empty override {raw:?} with {count} endpoints must use tiering"
            );
        }
    }

    #[test]
    fn resolve_explicit_override_wins_over_tiering() {
        // The operator's explicit choice beats the endpoint count — a 5-endpoint
        // event (tiering would pick cpx32) is forced onto the cheaper cpx11.
        assert_eq!(resolve_server_type("cpx11", 5), "cpx11");
        assert_eq!(resolve_server_type("cpx22", 8), "cpx22");
        // Surrounding whitespace is trimmed; the value is lowercased (Hetzner
        // types are lowercase, so a "CPX32" typo must not reach the API as-is).
        assert_eq!(resolve_server_type("  cpx31  ", 1), "cpx31");
        assert_eq!(resolve_server_type("CPX32", 1), "cpx32");
    }

    #[test]
    fn resolve_normalizes_deprecated_cx_override() {
        // A stale config.json carrying a deprecated cx* string (old install.ps1
        // default was cx23) must map to its cpx* successor, not be forced verbatim
        // onto the Hetzner API (which rejects the retired cx line).
        assert_eq!(resolve_server_type("cx23", 5), "cpx22");
        assert_eq!(resolve_server_type("cx33", 0), "cpx32");
        assert_eq!(resolve_server_type("cx43", 1), "cpx42");
        assert_eq!(resolve_server_type("  CX23  ", 5), "cpx22");
    }

    // ----- delivery_env_file (#116) -----

    #[test]
    fn delivery_env_file_contains_all_fields_in_order() {
        let out = delivery_env_file(&test_creds(), "auth-tok-123");
        assert_eq!(
            out,
            "DELIVERY_S3_BUCKET=test-bucket\n\
             DELIVERY_S3_REGION=eu-central\n\
             DELIVERY_S3_ENDPOINT=https://s3.example.com\n\
             DELIVERY_S3_ACCESS_KEY_ID=AKIAEXAMPLE\n\
             DELIVERY_S3_SECRET_ACCESS_KEY=s3cr3t\n\
             DELIVERY_AUTH_TOKEN=auth-tok-123\n"
        );
    }

    // ----- bootstrap_cloud_init (#116) -----

    #[test]
    fn bootstrap_cloud_init_writes_env_file_with_0600_permissions() {
        // The env file carries S3 secrets in plaintext -- a mutation that
        // swapped '0600' for '0700' (world-readable-ish) would be a real
        // security regression. Pin the exact permission line.
        let out = bootstrap_cloud_init("https://cdn.example.com/rs-delivery", &test_creds(), "tok");
        assert!(
            out.contains("path: /opt/restreamer/rs-delivery.env\n    permissions: '0600'"),
            "env file must be mode 0600 (contains S3 secrets):\n{out}"
        );
    }

    #[test]
    fn bootstrap_cloud_init_embeds_binary_url_and_indented_env_content() {
        let creds = test_creds();
        let out = bootstrap_cloud_init("https://cdn.example.com/rs-delivery-v9", &creds, "tok-xyz");
        assert!(out.contains(
            r#"curl -fsSL -o /opt/restreamer/rs-delivery "https://cdn.example.com/rs-delivery-v9""#
        ));
        // env_lines must be indented 6 spaces under the YAML `content: |` block.
        assert!(out.contains("      DELIVERY_S3_BUCKET=test-bucket"));
        assert!(out.contains("      DELIVERY_S3_REGION=eu-central"));
        assert!(out.contains("      DELIVERY_AUTH_TOKEN=tok-xyz"));
        assert!(out.contains("packages:\n  - ffmpeg"));
        assert!(out.contains("runcmd:\n  - /opt/restreamer/setup.sh"));
    }

    #[test]
    fn bootstrap_cloud_init_starts_log_uploader_and_awscli_install() {
        let out = bootstrap_cloud_init("https://cdn.example.com/bin", &test_creds(), "tok");
        assert!(out.contains("nohup /opt/restreamer/log-uploader.sh"));
        assert!(out.contains("nohup /opt/restreamer/install-awscli.sh"));
        assert!(out.contains("path: /opt/restreamer/log-uploader.sh\n    permissions: '0755'"));
    }

    // ----- snapshot_cloud_init (#116) -----

    #[test]
    fn snapshot_cloud_init_writes_env_file_with_0600_permissions() {
        let out = snapshot_cloud_init("https://cdn.example.com/rs-delivery", &test_creds(), "tok");
        assert!(
            out.contains("path: /opt/restreamer/rs-delivery.env\n    permissions: '0600'"),
            "env file must be mode 0600 (contains S3 secrets):\n{out}"
        );
    }

    #[test]
    fn snapshot_cloud_init_kills_old_binary_before_restart() {
        let out = snapshot_cloud_init(
            "https://cdn.example.com/rs-delivery-v9",
            &test_creds(),
            "tok-xyz",
        );
        assert!(out.contains(r"pkill -f '^/opt/restreamer/rs-delivery$' || true"));
        assert!(out.contains(r"pkill -f log-uploader || true"));
        assert!(out.contains(
            r#"curl -fsSL -o /opt/restreamer/rs-delivery "https://cdn.example.com/rs-delivery-v9""#
        ));
        assert!(
            !out.contains("packages:"),
            "snapshot path must not reinstall packages (already in the snapshot)"
        );
    }

    #[test]
    fn snapshot_cloud_init_embeds_indented_env_content() {
        let creds = test_creds();
        let out = snapshot_cloud_init("https://cdn.example.com/bin", &creds, "tok-xyz");
        assert!(out.contains("      DELIVERY_S3_BUCKET=test-bucket"));
        assert!(out.contains("      DELIVERY_AUTH_TOKEN=tok-xyz"));
    }

    /// The `S3_LOG=` line of a cloud-init script.
    fn s3_log_line(cloud_init: &str) -> String {
        cloud_init
            .lines()
            .find(|l| l.trim_start().starts_with("S3_LOG="))
            .expect("log-uploader S3_LOG line")
            .trim()
            .to_string()
    }

    #[test]
    fn delivery_log_key_is_name_plus_16_hex_tag() {
        let key = delivery_log_s3_key("rs-delivery-evt42", "tok");
        let tag = delivery_log_tag("tok");
        assert_eq!(key, format!("delivery-logs/rs-delivery-evt42-{tag}.log"));
        assert_eq!(tag.len(), 16);
        assert!(tag.chars().all(|c| c.is_ascii_hexdigit()));
        assert_ne!(tag, delivery_log_tag("tok2"));
        // Pinned: a host upgrade must keep reading the key an already-running
        // guest writes.
        assert_eq!(tag, "e5a1e4cb41786fa1");
        let line = s3_log_line(&snapshot_cloud_init("https://b", &test_creds(), "tok"));
        assert_eq!(
            line,
            format!("S3_LOG=\"s3://$DELIVERY_S3_BUCKET/delivery-logs/$HN-{tag}.log\"")
        );
    }

    #[test]
    fn log_uploader_key_is_unique_per_instance_of_one_event() {
        // #449: two instances of one event share the hostname
        // rs-delivery-evt{id}. A hostname-only key let the reap of the old
        // instance delete the new VPS's log. The key must differ per instance
        // (per auth token) on both cloud-init paths, and never carry the token.
        let creds = test_creds();
        for render in [snapshot_cloud_init, bootstrap_cloud_init] {
            let a = s3_log_line(&render("https://b", &creds, "token-old-instance"));
            let b = s3_log_line(&render("https://b", &creds, "token-new-instance"));
            assert_ne!(a, b, "two instances upload to the same S3 log key");
            assert!(a.contains("delivery-logs/$HN-"), "{a}");
            assert!(
                !a.contains("token-old-instance"),
                "auth token leaked into the key: {a}"
            );
        }
    }

    #[test]
    fn bootstrap_and_snapshot_produce_different_scripts() {
        let creds = test_creds();
        let a = bootstrap_cloud_init("https://cdn.example.com/bin", &creds, "tok");
        let b = snapshot_cloud_init("https://cdn.example.com/bin", &creds, "tok");
        assert_ne!(a, b);
    }
}
