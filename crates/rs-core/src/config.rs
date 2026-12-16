use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

use crate::error::Result;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub client_uuid: String,
    pub s3: S3Config,
    #[serde(default)]
    pub hetzner: HetznerConfig,
    #[serde(default)]
    pub youtube: YouTubeOAuthConfig,
    #[serde(default)]
    pub facebook: FacebookConfig,
    #[serde(default)]
    pub inpoint: InpointConfig,
    #[serde(default)]
    pub api: ApiConfig,
    #[serde(default)]
    pub delivery: DeliveryConfig,
    #[serde(default)]
    pub obs: ObsConfig,
    #[serde(default)]
    pub notifications: NotificationsConfig,
    #[serde(default)]
    pub stall_detector: StallDetectorSettings,
    #[serde(default)]
    pub av_gate: AvGateConfig,
    /// Rig-service contract v2 (#463): the machine, when mediabox wrote no
    /// `/etc/mediabox/machine.json`.
    #[serde(default)]
    pub rig: crate::rig::RigConfig,
}

/// YouTube A/V-gate session API (#357, `/api/v1/av-gate/session`).
///
/// No value here is a credential. The two secrets the API needs live in FILES
/// beside each other in the `av-gate` directory (ACL SYSTEM + Administrators
/// on stream.lan), never in `config.json`:
/// - `oauth_file`: JSON `{refresh_token, scope, ...}`, the manage-scope
///   (`youtube`) grant for the CI channel, refreshed with
///   `youtube.device_flow`'s client credentials;
/// - `api_token_file`: the bearer token every av-gate request must carry.
///
/// Both are PATHS, classified `readable` in CONFIG_INVENTORY. The whole subtree
/// is immutable through `PATCH /api/v1/config` (`config_redact::IMMUTABLE_PATHS`)
/// so a request through the API cannot repoint the token file at a file the
/// caller wrote. Read once at startup (restart to apply).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AvGateConfig {
    #[serde(default = "default_av_gate_oauth_file")]
    pub oauth_file: String,
    #[serde(default = "default_av_gate_api_token_file")]
    pub api_token_file: String,
    /// The Restreamer event the session activates (CI's own test event).
    #[serde(default = "default_av_gate_event_name")]
    pub event_name: String,
    /// Title of the reusable YouTube stream every session binds to.
    #[serde(default = "default_av_gate_stream_title")]
    pub stream_title: String,
    /// A session with no `stop` this long after it was created is reaped:
    /// broadcast completed, delivery torn down.
    #[serde(default = "default_av_gate_idle_timeout_secs")]
    pub idle_timeout_secs: u64,
    /// How long `processing` may wait for YouTube to finish the VOD.
    #[serde(default = "default_av_gate_processing_timeout_secs")]
    pub processing_timeout_secs: u64,
    /// YouTube Data API units the av-gate sessions may spend per rolling
    /// 24 h. A new session is refused when the spend plus one session's
    /// estimate would exceed it (the project budget is 10,000/day, shared with
    /// the health polling).
    #[serde(default = "default_av_gate_daily_quota_budget")]
    pub daily_quota_budget: u32,
}

/// `<config dir>\av-gate`, i.e. `C:\ProgramData\Restreamer\av-gate` on Windows.
fn av_gate_dir() -> PathBuf {
    Config::default_path()
        .parent()
        .map(|p| p.join("av-gate"))
        .unwrap_or_else(|| PathBuf::from("av-gate"))
}

fn default_av_gate_oauth_file() -> String {
    av_gate_dir()
        .join("oauth.json")
        .to_string_lossy()
        .into_owned()
}
fn default_av_gate_api_token_file() -> String {
    av_gate_dir()
        .join("api-token")
        .to_string_lossy()
        .into_owned()
}
fn default_av_gate_event_name() -> String {
    "E2E-Test".to_string()
}
fn default_av_gate_stream_title() -> String {
    "e2e rtmp".to_string()
}
fn default_av_gate_idle_timeout_secs() -> u64 {
    45 * 60
}
fn default_av_gate_processing_timeout_secs() -> u64 {
    2 * 60 * 60
}
fn default_av_gate_daily_quota_budget() -> u32 {
    4_000
}

impl Default for AvGateConfig {
    fn default() -> Self {
        Self {
            oauth_file: default_av_gate_oauth_file(),
            api_token_file: default_av_gate_api_token_file(),
            event_name: default_av_gate_event_name(),
            stream_title: default_av_gate_stream_title(),
            idle_timeout_secs: default_av_gate_idle_timeout_secs(),
            processing_timeout_secs: default_av_gate_processing_timeout_secs(),
            daily_quota_budget: default_av_gate_daily_quota_budget(),
        }
    }
}

/// Process-stall detector tiers (#368). Both runtimes (main and ingest) are
/// probed every `probe_interval_ms`. A probe unanswered for
/// `record_threshold_ms` opens a stall: `stall_start`/`stall_end` lines in
/// `logs/stall*.log`. A stall of `audit_threshold_ms` or more (OBS starts
/// dropping frames above ~700 ms of send queue) also writes a `ProcessStall`
/// audit row, at most one per `audit_min_interval_ms` with the rest counted
/// into an aggregate. `severe_threshold_ms` labels a record `tier: "severe"`.
/// A detector wake-up `tick_late_threshold_ms` late during a stall makes it
/// `whole_process` (the OS did not run us) instead of `runtime_starved`.
/// None of these is a credential: all `readable` in CONFIG_INVENTORY.
/// Read once at startup (restart to apply).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StallDetectorSettings {
    #[serde(default = "default_stall_probe_interval_ms")]
    pub probe_interval_ms: u64,
    #[serde(default = "default_stall_record_threshold_ms")]
    pub record_threshold_ms: u64,
    #[serde(default = "default_stall_audit_threshold_ms")]
    pub audit_threshold_ms: u64,
    #[serde(default = "default_stall_severe_threshold_ms")]
    pub severe_threshold_ms: u64,
    #[serde(default = "default_stall_tick_late_threshold_ms")]
    pub tick_late_threshold_ms: u64,
    #[serde(default = "default_stall_audit_min_interval_ms")]
    pub audit_min_interval_ms: u64,
}

fn default_stall_probe_interval_ms() -> u64 {
    100
}
fn default_stall_record_threshold_ms() -> u64 {
    500
}
fn default_stall_audit_threshold_ms() -> u64 {
    700
}
fn default_stall_severe_threshold_ms() -> u64 {
    5_000
}
fn default_stall_tick_late_threshold_ms() -> u64 {
    250
}
fn default_stall_audit_min_interval_ms() -> u64 {
    10_000
}

impl Default for StallDetectorSettings {
    fn default() -> Self {
        Self {
            probe_interval_ms: default_stall_probe_interval_ms(),
            record_threshold_ms: default_stall_record_threshold_ms(),
            audit_threshold_ms: default_stall_audit_threshold_ms(),
            severe_threshold_ms: default_stall_severe_threshold_ms(),
            tick_late_threshold_ms: default_stall_tick_late_threshold_ms(),
            audit_min_interval_ms: default_stall_audit_min_interval_ms(),
        }
    }
}

/// Operator-facing outage notifications (#261, #306). All fields are runtime
/// secrets set by the operator in `config.json` — they MUST NOT be committed
/// anywhere in the repo.
///
/// Two delivery mechanisms are supported; the notifier picks one at build time
/// (`OutageNotifier::from_config`):
/// - **Bot token (#306, preferred)** — when both `discord_bot_token` and
///   `discord_channel_id` are set, alerts POST to the Discord REST API
///   (`channels/{id}/messages`) with an `Authorization: Bot <token>` header.
///   A thread IS a channel, so this targets the operator's existing alerts-snv
///   thread. This is the pattern camera-box already uses. Bot mode WINS when
///   both bot and webhook fields are set.
/// - **Webhook (#261, alternative)** — when only `discord_webhook_url` is set,
///   alerts POST the same `{"content": ...}` body to the webhook URL.
///
/// All fields empty (the default) disables notifications entirely, so the
/// feature ships dark until the operator fills one mechanism in.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NotificationsConfig {
    /// Discord webhook URL for immediate outage alerts (#261, alternative to
    /// bot mode). Empty (the default) means "no webhook".
    #[serde(default)]
    pub discord_webhook_url: String,
    /// Discord bot token for posting to a channel/thread via the REST API
    /// (#306). Set together with `discord_channel_id` to enable bot mode.
    #[serde(default)]
    pub discord_bot_token: String,
    /// Discord channel/thread id to post alerts into (#306). A thread is a
    /// channel in the Discord API. Set together with `discord_bot_token`.
    #[serde(default)]
    pub discord_channel_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HetznerConfig {
    #[serde(default)]
    pub api_token: String,
    #[serde(default = "default_hetzner_location")]
    pub location: String,
    /// Operator override for the delivery VPS server type (#353). Empty (the
    /// default) = "auto": size by endpoint count (`rs_cloud::resolve_server_type`
    /// → `select_server_type`). A non-empty value forces that type.
    ///
    /// RENAMED from `default_server_type` in #353: that field was DEAD config
    /// (never read) that shipped with a persisted `cpx22`/`cx23` value on every
    /// existing box. Reading the OLD field would have turned that never-chosen
    /// value into an always-on override and silently downgraded 3+-endpoint
    /// events. The new name means the stale `default_server_type` key is ignored
    /// on load (serde drops unknown fields) → existing boxes get auto tiering,
    /// and `save()` drops the dead key on the next write.
    #[serde(default = "default_hetzner_server_type_override")]
    pub server_type_override: String,
    #[serde(default = "default_hetzner_snapshot_label")]
    pub snapshot_label: String,
    #[serde(default = "default_hetzner_ssh_key_name")]
    pub ssh_key_name: String,
    /// Additional SSH key names (registered in Hetzner Cloud) to install on
    /// every new delivery VPS, alongside `ssh_key_name`. Useful for ad-hoc
    /// debugging access without rotating the primary CI key.
    #[serde(default)]
    pub extra_ssh_key_names: Vec<String>,
    /// #441: Hetzner locations tried, in order, after `location` when it has
    /// no capacity (`412` placement / `resource_unavailable`). Duplicates of
    /// `location` are skipped. Empty = no fallback. The S3 region is not
    /// affected (the VPS only reads S3 over the network).
    #[serde(default = "default_hetzner_fallback_locations")]
    pub fallback_locations: Vec<String>,
}

fn default_hetzner_location() -> String {
    "fsn1".to_string()
}
fn default_hetzner_fallback_locations() -> Vec<String> {
    vec!["nbg1".to_string(), "fsn1".to_string(), "hel1".to_string()]
}
/// Empty = "auto": size the delivery VPS by endpoint count
/// (`rs_cloud::select_server_type`). A non-empty value is an explicit operator
/// override honoured by `rs_cloud::resolve_server_type` (#353). Defaulting to a
/// real type here would make the override always-on and defeat the tiering.
fn default_hetzner_server_type_override() -> String {
    String::new()
}
fn default_hetzner_snapshot_label() -> String {
    "rs-delivery".to_string()
}
fn default_hetzner_ssh_key_name() -> String {
    "restreamer".to_string()
}

impl Default for HetznerConfig {
    fn default() -> Self {
        Self {
            api_token: String::new(),
            location: default_hetzner_location(),
            server_type_override: default_hetzner_server_type_override(),
            snapshot_label: default_hetzner_snapshot_label(),
            ssh_key_name: default_hetzner_ssh_key_name(),
            extra_ssh_key_names: Vec::new(),
            fallback_locations: default_hetzner_fallback_locations(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct YouTubeOAuthConfig {
    #[serde(default)]
    pub client_id: String,
    #[serde(default)]
    pub client_secret: String,
    #[serde(default)]
    pub device_flow: DeviceFlowConfig,
}

/// Facebook Live ingestion-monitoring config (#166). Ships DARK — disabled and
/// empty by default; the FB Graph health probe runs only once the operator sets
/// `enabled` and a never-expiring Page Access Token, mirroring how
/// `NotificationsConfig` ships dark. `page_access_token` is masked by the
/// deny-by-default config redactor (`token` marker). Also settable via
/// `RESTREAMER_FB_ENABLED` / `RESTREAMER_FB_PAGE_ID` /
/// `RESTREAMER_FB_PAGE_ACCESS_TOKEN`.
///
/// NOTE: `DeliveryOrchestrator` clones `Config` at construction, so toggling
/// these via `PATCH /api/v1/config` takes effect only after a process restart
/// (same as every other orchestrator-read config field).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FacebookConfig {
    /// Master switch. When false (default) no FB Graph probe runs.
    #[serde(default)]
    pub enabled: bool,
    /// FB Page numeric id whose currently-receiving `live_video` is polled.
    #[serde(default)]
    pub page_id: String,
    /// Never-expiring Page Access Token. Empty disables the probe.
    #[serde(default)]
    pub page_access_token: String,
    /// Graph API version, e.g. `v21.0` (matches the CI FB gate).
    #[serde(default = "default_fb_api_version")]
    pub api_version: String,
}

impl Default for FacebookConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            page_id: String::new(),
            page_access_token: String::new(),
            api_version: default_fb_api_version(),
        }
    }
}

fn default_fb_api_version() -> String {
    "v21.0".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DeviceFlowConfig {
    #[serde(default)]
    pub client_id: String,
    #[serde(default)]
    pub client_secret: String,
    /// Daily quota units allowed against `liveStreams.list` (default 10000 per
    /// Google's published per-project budget). Read by the quota tracker.
    #[serde(default = "default_daily_quota")]
    pub daily_quota: u32,
}

impl Default for DeviceFlowConfig {
    fn default() -> Self {
        Self {
            client_id: String::new(),
            client_secret: String::new(),
            daily_quota: default_daily_quota(),
        }
    }
}

fn default_daily_quota() -> u32 {
    10_000
}

/// The project's standard S3 (Hetzner Object Storage) region. Follows the
/// same precedent as `HetznerConfig::location`'s default ("fsn1") -- fsn1 is
/// healthy; nbg1 is a known-degraded region (Hetzner status, open since
/// 2026-06-08) that caused a live production failure on 2026-06-24 when a
/// stale per-install `config.json` silently carried `s3.region=nbg1` across
/// an upgrade (#278). Not enforced/auto-overridden (an install's region is
/// still whatever `config.json` says) -- `Config::s3_region_is_standard`
/// below is the LOUD guard that flags drift instead.
pub const STANDARD_S3_REGION: &str = "fsn1";

#[derive(Clone, Serialize, Deserialize)]
pub struct S3Config {
    pub bucket: String,
    pub region: String,
    pub endpoint: String,
    pub access_key_id: String,
    pub secret_access_key: String,
}

impl std::fmt::Debug for S3Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Config")
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("endpoint", &self.endpoint)
            .field("access_key_id", &"***")
            .field("secret_access_key", &"***")
            .finish()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InpointConfig {
    #[serde(default = "default_rtmp_port")]
    pub rtmp_port: u16,
    #[serde(default = "default_rtmp_bind")]
    pub rtmp_bind: String,
    #[serde(default = "default_chunk_duration_ms")]
    pub chunk_duration_ms: u64,
    #[serde(default = "default_read_buffer_bytes")]
    pub read_buffer_bytes: usize,
    /// Chunk storage format: "flv" (direct FLV, zero overhead) or "ts" (MPEG-TS legacy).
    #[serde(default = "default_chunk_format")]
    pub chunk_format: String,
    /// Ingest A/V-skew operator-alert threshold (ms). When the source (OBS)
    /// feeds video/audio desynced past this for the debounce window, the
    /// dashboard raises a red "restart OBS" banner and `Start Delivering` is
    /// gated (#354). Deliberately BELOW the pusher's 4000 ms recovery kill so
    /// the operator is warned BEFORE endpoints start skew-killing.
    #[serde(default = "default_skew_threshold_ms")]
    pub skew_threshold_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiConfig {
    #[serde(default = "default_api_port")]
    pub port: u16,
    #[serde(default = "default_api_bind")]
    pub bind: String,
    #[serde(default)]
    pub tls: bool,
    #[serde(default = "default_https_port")]
    pub https_port: u16,
    #[serde(default = "default_tls_cert")]
    pub tls_cert: String,
    #[serde(default = "default_tls_key")]
    pub tls_key: String,
    #[serde(default)]
    pub https_domain: Option<String>,
    /// Origin-aware access control (#70 / #273 / #337 / #339).
    #[serde(default)]
    pub access: AccessConfig,
    /// The dashboard's own HTTPS on `https_port` with a Let's Encrypt
    /// certificate by DNS-01 (#448). Off by default.
    #[serde(default)]
    pub acme: AcmeConfig,
}

/// The ACME (Let's Encrypt, DNS-01 via Cloudflare) certificate of the
/// dashboard's public name (#448, ported from fohmixer#17).
///
/// The Cloudflare API token is NEVER in the config: `token_file` is the PATH of
/// the file holding it (mode 600). Relative paths resolve against the config
/// directory (`~/.config/restreamer` on Linux).
///
/// Linux-only for now: `key.pem` and `acme_account.json` are written
/// owner-only (0600) only on Unix, so on Windows `enabled` is refused with a
/// `tls.problem` in `/api/v1/status` and nothing is bound.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AcmeConfig {
    /// Serve HTTPS on `api.https_port` with an ACME certificate. When the
    /// token file is missing the feature stays off (one warning).
    #[serde(default)]
    pub enabled: bool,
    /// The name the certificate is for (e.g. `streamsnv.newlevel.media`).
    #[serde(default)]
    pub hostname: Option<String>,
    /// Where `cert.pem`, `key.pem` and the ACME account are stored.
    #[serde(default = "default_acme_cert_dir")]
    pub cert_dir: String,
    /// The file holding the Cloudflare API token (Zone > DNS > Edit).
    #[serde(default = "default_acme_token_file")]
    pub token_file: String,
    /// The ACME directory URL (Let's Encrypt production by default).
    #[serde(default = "default_acme_directory")]
    pub directory: String,
    /// The ACME account's contact e-mail (optional).
    #[serde(default)]
    pub email: Option<String>,
    /// Seconds between writing the TXT record and answering the challenge.
    #[serde(default = "default_acme_propagation_s")]
    pub propagation_s: u64,
}

fn default_acme_cert_dir() -> String {
    "acme".to_string()
}
fn default_acme_token_file() -> String {
    "acme-cloudflare-token".to_string()
}
/// Let's Encrypt production.
pub const LETS_ENCRYPT_DIRECTORY: &str = "https://acme-v02.api.letsencrypt.org/directory";
fn default_acme_directory() -> String {
    LETS_ENCRYPT_DIRECTORY.to_string()
}
fn default_acme_propagation_s() -> u64 {
    20
}

impl Default for AcmeConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            hostname: None,
            cert_dir: default_acme_cert_dir(),
            token_file: default_acme_token_file(),
            directory: default_acme_directory(),
            email: None,
            propagation_s: default_acme_propagation_s(),
        }
    }
}

/// Cloudflare Access (Zero Trust) verification settings.
///
/// **Every value here is a PUBLIC identifier, not a credential** — which is the
/// whole point of the design chosen in #273: the box stores no shared secret at
/// all, so nothing on it can be stolen, leaked through `GET /api/v1/config`, or
/// rewritten through `PATCH /api/v1/config` to unlock the door.
///
/// Layer 1 is the Cloudflare Access application in front of the tunnel; this is
/// layer 2, which re-verifies the signed assertion inside the app so that a
/// second ingress rule, a port-forward, a second `cloudflared`, or a revived
/// tunnel on another box cannot bypass the edge.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccessConfig {
    /// `enforce` (default) — internet-sourced requests need a valid Access JWT.
    /// `log_only` — classify and log, allow everything (the zero-rebuild
    /// rollback: behaviour identical to before #273).
    /// `lan_only` — reject every internet-sourced request outright, valid JWT
    /// or not (the opposite emergency lever, for a stolen phone session).
    #[serde(default = "default_access_mode")]
    pub mode: String,
    /// Zero Trust team domain; JWKS is fetched from
    /// `https://<team_domain>/cdn-cgi/access/certs` and the expected issuer is
    /// `https://<team_domain>`.
    #[serde(default = "default_access_team_domain")]
    pub team_domain: String,
    /// Accepted `aud` values — the Access application IDs. Both boxes list both
    /// AUDs so `streamsnv` and `streampp` can ship a byte-identical config.
    #[serde(default = "default_access_aud")]
    pub aud: Vec<String>,
}

fn default_access_mode() -> String {
    "enforce".to_string()
}

fn default_access_team_domain() -> String {
    "newlevelchurch.cloudflareaccess.com".to_string()
}

fn default_access_aud() -> Vec<String> {
    vec![
        // restreamer-snv -> streamsnv.newlevel.media
        "3d69cb15e165fef384d065feebe37f94918e2f4730756bc6c0ba0c054ff42d26".to_string(),
        // restreamer-pp  -> streampp.newlevel.media
        "238d9efbb4659d984e6b454d6ccf39156aa67007db1f2c7f709e153ce788dca0".to_string(),
    ]
}

impl Default for AccessConfig {
    fn default() -> Self {
        Self {
            mode: default_access_mode(),
            team_domain: default_access_team_domain(),
            aud: default_access_aud(),
        }
    }
}

fn default_rtmp_port() -> u16 {
    1234
}
fn default_rtmp_bind() -> String {
    "127.0.0.1".to_string()
}
fn default_chunk_duration_ms() -> u64 {
    1000
}
fn default_read_buffer_bytes() -> usize {
    102_400
}
fn default_chunk_format() -> String {
    "flv".to_string()
}
fn default_skew_threshold_ms() -> i64 {
    2_000
}
fn default_api_port() -> u16 {
    8910
}
fn default_api_bind() -> String {
    "127.0.0.1".to_string()
}
fn default_https_port() -> u16 {
    443
}
fn default_tls_cert() -> String {
    "cert.pem".to_string()
}
fn default_tls_key() -> String {
    "key.pem".to_string()
}

impl Default for InpointConfig {
    fn default() -> Self {
        Self {
            rtmp_port: default_rtmp_port(),
            rtmp_bind: default_rtmp_bind(),
            chunk_duration_ms: default_chunk_duration_ms(),
            read_buffer_bytes: default_read_buffer_bytes(),
            chunk_format: default_chunk_format(),
            skew_threshold_ms: default_skew_threshold_ms(),
        }
    }
}

impl Default for ApiConfig {
    fn default() -> Self {
        Self {
            port: default_api_port(),
            bind: default_api_bind(),
            tls: false,
            https_port: default_https_port(),
            tls_cert: default_tls_cert(),
            tls_key: default_tls_key(),
            https_domain: None,
            access: AccessConfig::default(),
            acme: AcmeConfig::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeliveryConfig {
    #[serde(default = "default_delivery_delay_secs")]
    pub delivery_delay_secs: u64,
    /// #352 orphan reaper: how often the runtime re-lists Hetzner and reconciles
    /// against the DB (seconds). Default 30 min. The runtime clamps this to a
    /// floor of 60s so a mis-set tiny value cannot hammer the Hetzner API.
    #[serde(default = "default_orphan_sweep_interval_secs")]
    pub orphan_sweep_interval_secs: u64,
    /// #352 orphan reaper: a rowless labelled server younger than this (seconds)
    /// is treated as an in-flight create and left alone, so the create-window
    /// reverse gap never nukes a VPS mid-create. Default 30 min.
    #[serde(default = "default_orphan_detect_grace_secs")]
    pub orphan_detect_grace_secs: u64,
    /// #352 orphan reaper: a detected orphan older than this (seconds) is
    /// auto-deleted. `0` disables auto-delete (detect + surface only). Default
    /// 3 h — safe because a genuinely-delivering VPS always has a live DB row and
    /// is therefore never classified as an orphan regardless of age.
    #[serde(default = "default_orphan_delete_grace_secs")]
    pub orphan_delete_grace_secs: u64,
    /// #84: warn the operator when a single delivery has been running longer
    /// than this many seconds — a heads-up that a stream may have been left on
    /// after the event finished ("potentially not finished stream"). Default
    /// 9000 s (2.5 h). `0` disables the warning entirely. Not a credential
    /// (a plain duration), so it is classified `readable` in CONFIG_INVENTORY.
    #[serde(default = "default_long_stream_warn_secs")]
    pub long_stream_warn_secs: u64,
    /// #368: also stream every YouTube (YT_RTMP) endpoint to YouTube's BACKUP
    /// ingest (`b.rtmp.youtube.com/live2?backup=1`, same key), which YouTube
    /// rolls viewers over to when the primary ingest session drops. On by
    /// default; `false` is the kill switch (primary only). Carried to the VPS
    /// per endpoint. Not a credential (a flag): `readable` in
    /// CONFIG_INVENTORY.
    #[serde(default = "default_youtube_backup_ingest")]
    pub youtube_backup_ingest: bool,
    /// #446 (owner decision 6.12.2026): after a deliberate OBS stop (#408,
    /// `source_stopped_deliberately`), when no publisher comes back within
    /// this many seconds, restreamer stops the delivery itself (normal stop
    /// path: log capture, VPS delete, `delivering_activated` cleared). Default
    /// 1800 s (30 min). `0` disables it. Not a credential (a duration):
    /// `readable` in CONFIG_INVENTORY.
    #[serde(default = "default_source_end_auto_stop_secs")]
    pub source_end_auto_stop_secs: u64,
}

fn default_delivery_delay_secs() -> u64 {
    120
}

fn default_orphan_sweep_interval_secs() -> u64 {
    1800
}

fn default_orphan_detect_grace_secs() -> u64 {
    1800
}

fn default_orphan_delete_grace_secs() -> u64 {
    10800
}

fn default_long_stream_warn_secs() -> u64 {
    9000
}

fn default_youtube_backup_ingest() -> bool {
    true
}

fn default_source_end_auto_stop_secs() -> u64 {
    1800
}

impl Default for DeliveryConfig {
    fn default() -> Self {
        Self {
            delivery_delay_secs: default_delivery_delay_secs(),
            orphan_sweep_interval_secs: default_orphan_sweep_interval_secs(),
            orphan_detect_grace_secs: default_orphan_detect_grace_secs(),
            orphan_delete_grace_secs: default_orphan_delete_grace_secs(),
            long_stream_warn_secs: default_long_stream_warn_secs(),
            youtube_backup_ingest: default_youtube_backup_ingest(),
            source_end_auto_stop_secs: default_source_end_auto_stop_secs(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObsConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_obs_ws_url")]
    pub ws_url: String,
    #[serde(default)]
    pub ws_password: String,
}

fn default_obs_ws_url() -> String {
    "ws://127.0.0.1:4455".to_string()
}

impl Default for ObsConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            ws_url: default_obs_ws_url(),
            ws_password: String::new(),
        }
    }
}

impl Config {
    /// Load config from file, with env var overrides.
    pub fn load(path: &Path) -> Result<Self> {
        let content = std::fs::read_to_string(path)?;
        // Strip UTF-8 BOM if present (PowerShell writes BOM with -Encoding UTF8)
        let content = content.strip_prefix('\u{FEFF}').unwrap_or(&content);
        let mut config: Config = serde_json::from_str(content)?;
        config.apply_env_overrides();
        Ok(config)
    }

    /// Save config to file atomically (write to temp + rename).
    pub fn save(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let content = serde_json::to_string_pretty(self)?;
        let tmp_path = path.with_extension("json.tmp");
        std::fs::write(&tmp_path, &content)?;
        std::fs::rename(&tmp_path, path)?;
        Ok(())
    }

    /// Default config file path.
    pub fn default_path() -> PathBuf {
        crate::paths::config_dir().join("config.json")
    }

    /// Directory where delivery VPS logs are persisted to disk as a backup
    /// to the `delivery_logs` DB table. Survives DB truncation and can be
    /// inspected with a plain text editor (no sqlite tooling needed).
    pub fn delivery_log_dir() -> PathBuf {
        let base = Self::default_path()
            .parent()
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("."));
        base.join("delivery-logs")
    }

    fn apply_env_overrides(&mut self) {
        if let Ok(v) = std::env::var("RESTREAMER_CLIENT_UUID") {
            self.client_uuid = v;
        }
        if let Ok(v) = std::env::var("RESTREAMER_S3_BUCKET") {
            self.s3.bucket = v;
        }
        if let Ok(v) = std::env::var("RESTREAMER_S3_REGION") {
            self.s3.region = v;
        }
        if let Ok(v) = std::env::var("RESTREAMER_S3_ENDPOINT") {
            self.s3.endpoint = v;
        }
        if let Ok(v) = std::env::var("RESTREAMER_S3_ACCESS_KEY_ID") {
            self.s3.access_key_id = v;
        }
        if let Ok(v) = std::env::var("RESTREAMER_S3_SECRET_ACCESS_KEY") {
            self.s3.secret_access_key = v;
        }
        if let Ok(v) = std::env::var("RESTREAMER_HETZNER_API_TOKEN") {
            self.hetzner.api_token = v;
        }
        if let Ok(v) = std::env::var("RESTREAMER_RTMP_PORT") {
            match v.parse() {
                Ok(port) => self.inpoint.rtmp_port = port,
                Err(e) => tracing::warn!("Invalid RESTREAMER_RTMP_PORT '{v}': {e}"),
            }
        }
        if let Ok(v) = std::env::var("RESTREAMER_RTMP_BIND") {
            self.inpoint.rtmp_bind = v;
        }
        if let Ok(v) = std::env::var("RESTREAMER_API_PORT") {
            match v.parse() {
                Ok(port) => self.api.port = port,
                Err(e) => tracing::warn!("Invalid RESTREAMER_API_PORT '{v}': {e}"),
            }
        }
        if let Ok(v) = std::env::var("RESTREAMER_API_BIND") {
            self.api.bind = v;
        }
        if let Ok(v) = std::env::var("RESTREAMER_DELIVERY_DELAY_SECS") {
            match v.parse() {
                Ok(secs) => self.delivery.delivery_delay_secs = secs,
                Err(e) => tracing::warn!("Invalid RESTREAMER_DELIVERY_DELAY_SECS '{v}': {e}"),
            }
        }
        if let Ok(v) = std::env::var("RESTREAMER_OBS_ENABLED") {
            self.obs.enabled = v == "1" || v.eq_ignore_ascii_case("true");
        }
        if let Ok(v) = std::env::var("RESTREAMER_OBS_WS_URL") {
            self.obs.ws_url = v;
        }
        if let Ok(v) = std::env::var("RESTREAMER_OBS_WS_PASSWORD") {
            self.obs.ws_password = v;
        }
        // FB ingest monitoring (#166) — lets CI / prod drive it via env/secrets
        // (parity with RESTREAMER_HETZNER_API_TOKEN) without editing config.json.
        if let Ok(v) = std::env::var("RESTREAMER_FB_ENABLED") {
            self.facebook.enabled = v == "1" || v.eq_ignore_ascii_case("true");
        }
        if let Ok(v) = std::env::var("RESTREAMER_FB_PAGE_ID") {
            self.facebook.page_id = v;
        }
        if let Ok(v) = std::env::var("RESTREAMER_FB_PAGE_ACCESS_TOKEN") {
            self.facebook.page_access_token = v;
        }
    }

    /// Build the S3 prefix for an event's chunks: `{client_uuid}/{event_name}`.
    /// All chunk keys nest under this prefix so two Restreamer installations
    /// sharing one S3 bucket can't collide on identically-named events (#114).
    pub fn event_s3_prefix(&self, event_name: &str) -> String {
        format!("{}/{}", self.client_uuid, event_name)
    }

    /// Top-level S3 prefix for all of this installation's chunks: `{client_uuid}/`.
    /// Used by dashboard listings to enumerate this installation's events (#114).
    pub fn client_s3_base(&self) -> String {
        format!("{}/", self.client_uuid)
    }

    /// Validate that required configuration fields are present.
    pub fn validate(&self) -> std::result::Result<(), String> {
        if self.client_uuid.is_empty() {
            return Err("client_uuid is required".to_string());
        }
        if self.s3.bucket.is_empty() {
            return Err("s3.bucket is required".to_string());
        }
        if self.s3.access_key_id.is_empty() {
            return Err("s3.access_key_id is required".to_string());
        }
        if self.s3.secret_access_key.is_empty() {
            return Err("s3.secret_access_key is required".to_string());
        }
        if self.inpoint.chunk_format == "ts" {
            return Err("chunk_format \"ts\" is no longer supported, use \"flv\"".to_string());
        }
        // #354: a non-positive threshold would latch the ingest-skew banner
        // (and block Start Delivering) on the very first debounce window of
        // ANY stream, including a perfectly healthy one -- reject it here
        // the same way other required-positive knobs are guarded, instead of
        // silently shipping a mis-set operator config.
        if self.inpoint.skew_threshold_ms <= 0 {
            return Err("inpoint.skew_threshold_ms must be positive".to_string());
        }
        Ok(())
    }

    /// True when `s3.region` matches [`STANDARD_S3_REGION`]. A non-standard
    /// region is NOT a validation error -- an operator's box keeps running
    /// on whatever region its config carries (#278 explicitly rescoped away
    /// from silent auto-override). Callers use this as a LOUD signal: emit
    /// an `audit::Severity::Critical` row and surface the dashboard banner
    /// so a stale/degraded region can never again go unnoticed across an
    /// install or upgrade.
    pub fn s3_region_is_standard(&self) -> bool {
        self.s3.region == STANDARD_S3_REGION
    }

    /// Create a minimal config for testing.
    pub fn for_testing() -> Self {
        Self {
            client_uuid: "test-uuid-00000000".to_string(),
            s3: S3Config {
                bucket: "test-bucket".to_string(),
                region: "us-east-1".to_string(),
                endpoint: "http://localhost:9000".to_string(),
                access_key_id: "test-key".to_string(),
                secret_access_key: "test-secret".to_string(),
            },
            hetzner: HetznerConfig::default(),
            youtube: YouTubeOAuthConfig::default(),
            facebook: FacebookConfig::default(),
            inpoint: InpointConfig::default(),
            api: ApiConfig {
                port: 0, // random port for tests
                bind: "127.0.0.1".to_string(),
                ..ApiConfig::default()
            },
            delivery: DeliveryConfig::default(),
            obs: ObsConfig {
                enabled: false, // Disable in tests to avoid background connection attempts
                ..ObsConfig::default()
            },
            notifications: NotificationsConfig::default(),
            stall_detector: StallDetectorSettings::default(),
            av_gate: AvGateConfig::default(),
            rig: crate::rig::RigConfig::default(),
        }
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            client_uuid: String::new(),
            s3: S3Config {
                bucket: "restreamer-chunks-fsn1".to_string(),
                region: "fsn1".to_string(),
                endpoint: "https://fsn1.your-objectstorage.com".to_string(),
                access_key_id: String::new(),
                secret_access_key: String::new(),
            },
            hetzner: HetznerConfig::default(),
            youtube: YouTubeOAuthConfig::default(),
            facebook: FacebookConfig::default(),
            inpoint: InpointConfig::default(),
            api: ApiConfig::default(),
            delivery: DeliveryConfig::default(),
            obs: ObsConfig::default(),
            notifications: NotificationsConfig::default(),
            stall_detector: StallDetectorSettings::default(),
            av_gate: AvGateConfig::default(),
            rig: crate::rig::RigConfig::default(),
        }
    }
}

#[cfg(test)]
#[path = "config_tests.rs"]
mod tests;
