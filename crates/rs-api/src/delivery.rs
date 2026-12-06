use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use sqlx::SqlitePool;
use tokio::sync::{Mutex, MutexGuard, mpsc};
use tokio::task::JoinHandle;
use tracing::{error, info, warn};

use rs_cloud::hetzner::HetznerClient;
use rs_core::audit::{Action, AuditRow, RateLimiter, Severity, Source};
use rs_core::config::Config;
use rs_core::db;

pub(crate) use crate::delivery_helpers::{
    build_vps_endpoint_entry, is_delivery_active, is_delivery_or_spawning,
    is_permanent_hetzner_error,
};

// Re-exports so existing call sites (`crate::delivery::Foo`, test modules,
// external uses of `rs_api::delivery::Foo`) keep working after the split.
pub use crate::delivery_audit_mirror::mirror_vps_audit;
pub use crate::delivery_status::{
    DeliveryStatus, EndpointDeliveryStatus, EndpointRestartRecord, YouTubeStatus,
};
#[cfg(test)]
pub(crate) use crate::delivery_status::{
    load_restart_history_from_db, pick_last_error_line_inline,
};

/// Orchestrates Hetzner VPS delivery instances and YouTube status checks.
///
/// Created only when Hetzner API token is configured. Manages the full lifecycle
/// of delivery VPS instances: create, health-poll, init endpoints, stop, delete.
pub struct DeliveryOrchestrator {
    pool: SqlitePool,
    config: Config,
    hetzner: HetznerClient,
    /// Tracks poll_and_init background tasks by instance ID for cancellation on stop.
    poll_handles: Arc<Mutex<HashMap<i64, JoinHandle<()>>>>,
    /// Cached endpoint configs per event_id, populated at init time.
    /// Key: event_id, Value: HashMap<alias, is_fast>
    endpoint_fast_cache: Arc<Mutex<HashMap<i64, HashMap<String, bool>>>>,
    /// Resume positions for auto-restart after VPS crash.
    /// Key: event_id, Value: HashMap<alias, last_known_chunk_id>
    resume_positions: Arc<Mutex<HashMap<i64, HashMap<String, i64>>>>,
    /// Audit channel. `None` in tests; emit sites are guarded by `if let Some`.
    audit_tx: Option<mpsc::Sender<AuditRow>>,
    /// Shared local-disk-critical flag, written by the disk-pressure monitor
    /// and read in `poll_delivery_metrics` so endpoints go RED Attention when
    /// the chunk-store volume is critically full. Defaults to a private
    /// always-false flag; the runtime replaces it with the SAME Arc the
    /// monitor writes to via `with_disk_critical`.
    disk_critical: Arc<std::sync::atomic::AtomicBool>,
    /// #449: where the at-delete log capture reads and writes (tests only
    /// override it, see `with_log_capture_env`).
    log_capture_env: crate::delivery_log_capture::LogCaptureEnv,
}

/// Rate limiter for noisy delivery audit rows (VpsUnreachable). Emits at
/// most 1 row per minute per (action, key) pair — see `RateLimiter`.
pub(crate) static DELIVERY_RL: std::sync::LazyLock<RateLimiter> =
    std::sync::LazyLock::new(RateLimiter::new);

/// Result of starting a delivery instance.
#[derive(Debug, Clone, serde::Serialize)]
pub struct StartDeliveryResult {
    pub instance_id: i64,
    pub hetzner_id: i64,
    pub name: String,
    pub server_type: String,
    pub status: String,
    /// Auth token generated for this delivery instance (used for API auth).
    #[serde(skip)]
    pub auth_token: String,
    /// True when this start found a live or spawning instance and handed it
    /// back. The caller must then NOT init it again (#370).
    #[serde(skip)]
    pub reused: bool,
}

// `EventChunkWiper`, `wipe_event_s3_chunks`, and `wipe_event_s3_chunks_with`
// were extracted into `delivery_s3_wipe.rs` to keep this file under the
// 1000-line CI cap (#252). Re-exported here so existing call sites
// (`crate::delivery::wipe_event_s3_chunks`, the trait, the test seam) and the
// internal `start_delivery` caller below keep resolving unchanged.
pub use crate::delivery_s3_wipe::{
    EventChunkWiper, wipe_event_s3_chunks, wipe_event_s3_chunks_with,
};

/// Reset `streaming_events.received_bytes` to 0 for a specific event.
///
/// Called from `DeliveryOrchestrator::start_delivery` so the dashboard
/// byte counter reflects only the current Start Delivering cycle, not
/// cumulative bytes since event creation (which reached 57GB on a
/// 3-minute test stream during 2026-05-10 operator soak).
///
/// UPDATE with 0 matched rows is treated as success — a concurrent
/// stop+delete might have removed the row before this runs, and we
/// don't want to abort Start Delivering for that. Real errors (SQL
/// connectivity, schema mismatch) return Err.
pub async fn reset_event_received_bytes(
    pool: &sqlx::SqlitePool,
    event_id: i64,
) -> anyhow::Result<()> {
    sqlx::query("UPDATE streaming_events SET received_bytes = 0 WHERE id = ?1")
        .bind(event_id)
        .execute(pool)
        .await?;
    Ok(())
}

impl DeliveryOrchestrator {
    /// Access the database pool (e.g. for background error handling).
    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    /// Access the Hetzner client (for sibling-module impl blocks, e.g.
    /// `delivery_orphan.rs` — struct fields are private to this module).
    pub(crate) fn hetzner(&self) -> &HetznerClient {
        &self.hetzner
    }

    /// Read the live local-disk-critical flag (written by the disk-pressure
    /// monitor). True when the chunk-store volume is critically full. Used by
    /// `poll_delivery_metrics` to drive endpoints RED Attention.
    pub(crate) fn disk_critical(&self) -> bool {
        self.disk_critical
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn new(pool: SqlitePool, config: Config) -> Option<Self> {
        let token = &config.hetzner.api_token;
        if token.is_empty() {
            return None;
        }
        Some(Self {
            pool,
            hetzner: HetznerClient::new(token),
            config,
            poll_handles: Arc::new(Mutex::new(HashMap::new())),
            endpoint_fast_cache: Arc::new(Mutex::new(HashMap::new())),
            resume_positions: Arc::new(Mutex::new(HashMap::new())),
            audit_tx: None,
            disk_critical: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            log_capture_env: Default::default(),
        })
    }

    /// Create with a custom Hetzner base URL (for testing).
    pub fn with_base_url(pool: SqlitePool, config: Config, base_url: &str) -> Self {
        Self {
            pool,
            hetzner: HetznerClient::with_base_url(&config.hetzner.api_token, base_url),
            config,
            poll_handles: Arc::new(Mutex::new(HashMap::new())),
            endpoint_fast_cache: Arc::new(Mutex::new(HashMap::new())),
            resume_positions: Arc::new(Mutex::new(HashMap::new())),
            audit_tx: None,
            disk_critical: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            log_capture_env: Default::default(),
        }
    }

    /// Attach an audit channel. Every lifecycle event (VpsCreating, VpsReady,
    /// VpsDeleted, VpsUnreachable, DeliveryInitSent, DeliveryInitResponse)
    /// emits through this channel. Call once at construction.
    pub fn with_audit_tx(mut self, tx: mpsc::Sender<AuditRow>) -> Self {
        self.audit_tx = Some(tx);
        self
    }

    /// Share the local-disk-critical flag with the disk-pressure monitor.
    /// MUST be the SAME Arc the monitor writes to, so `poll_delivery_metrics`
    /// reads the live state. Call once at construction.
    pub fn with_disk_critical(mut self, flag: Arc<std::sync::atomic::AtomicBool>) -> Self {
        self.disk_critical = flag;
        self
    }

    /// Access the audit sender for internal emit helpers.
    #[allow(dead_code)]
    pub(crate) fn audit_tx(&self) -> Option<&mpsc::Sender<AuditRow>> {
        self.audit_tx.as_ref()
    }

    /// Point the log capture at a mock VPS port and a temp log dir (tests).
    #[cfg(test)]
    pub(crate) fn with_log_capture_env(
        mut self,
        env: crate::delivery_log_capture::LogCaptureEnv,
    ) -> Self {
        self.log_capture_env = env;
        self
    }

    pub(crate) fn log_capture_env(&self) -> &crate::delivery_log_capture::LogCaptureEnv {
        &self.log_capture_env
    }

    /// Returns the poll_handles map for tracking background tasks.
    pub fn poll_handles(&self) -> Arc<Mutex<HashMap<i64, JoinHandle<()>>>> {
        Arc::clone(&self.poll_handles)
    }

    /// Lock and return the endpoint fast cache. Used by `delivery_status.rs`
    /// (sibling module) because that file lives outside `delivery.rs` and
    /// can't access the private field directly.
    pub(crate) async fn endpoint_fast_cache_lock(
        &self,
    ) -> MutexGuard<'_, HashMap<i64, HashMap<String, bool>>> {
        self.endpoint_fast_cache.lock().await
    }

    /// Read-only clone of the resume positions for an event. Used by the
    /// boot-recovery module (`delivery_recovery.rs`) — which lives outside
    /// `delivery.rs` and can't touch the private `resume_positions` field — to
    /// assert in tests that boot recovery resumes at the live edge (no backlog
    /// replay), i.e. that it does NOT seed this map. Returns `None` when no
    /// positions are seeded for the event.
    pub(crate) async fn resume_positions_for_event(
        &self,
        event_id: i64,
    ) -> Option<HashMap<String, i64>> {
        self.resume_positions.lock().await.get(&event_id).cloned()
    }

    /// Update fast cache for a single endpoint (used by mid-stream add).
    pub async fn update_endpoint_fast_cache(&self, event_id: i64, alias: &str, is_fast: bool) {
        let mut cache = self.endpoint_fast_cache.lock().await;
        cache
            .entry(event_id)
            .or_default()
            .insert(alias.to_string(), is_fast);
    }

    /// Remove an endpoint from the fast cache (used by mid-stream remove).
    pub async fn remove_endpoint_from_fast_cache(&self, event_id: i64, alias: &str) {
        let mut cache = self.endpoint_fast_cache.lock().await;
        if let Some(map) = cache.get_mut(&event_id) {
            map.remove(alias);
        }
    }

    /// Returns a reference to the config.
    pub fn config(&self) -> &Config {
        &self.config
    }

    /// Start a delivery instance for the given event.
    ///
    /// Creates a Hetzner VPS, records it in the DB, polls until running,
    /// then POSTs /api/init to the rs-delivery binary on the VPS.
    pub async fn start_delivery(&self, event_id: i64) -> anyhow::Result<StartDeliveryResult> {
        // Reuse existing instance only when it's serving traffic or mid-spawn
        // (`is_delivery_or_spawning`). Stale rows (`failed` / `stopped` /
        // `stopping` / unknown) are cleaned up below — see #165.
        if let Some(existing) = db::get_delivery_instance_by_event(&self.pool, event_id).await? {
            if is_delivery_or_spawning(&existing.status) {
                return Ok(StartDeliveryResult {
                    instance_id: existing.id,
                    hetzner_id: existing.hetzner_id,
                    name: existing.name,
                    server_type: existing.server_type,
                    status: existing.status,
                    auth_token: existing.auth_token,
                    reused: true,
                });
            }
            // Stale row: the old VPS may still be running and billing. #244:
            // this path previously only relabelled the row "deleted" WITHOUT
            // calling delete_server, so the orphaned VPS vanished from the
            // dashboard (deleted rows are filtered) while still billing. Delete
            // the VPS, mark the row deleted, and audit before spawning fresh.
            // The cleanup captures the old VPS log first (#449), so this start
            // can wait up to ~10 s on the HTTP fetch of an unreachable failed
            // instance plus up to 15 s per S3 GET; S3 is the real source here.
            tracing::warn!(
                event_id,
                instance_id = existing.id,
                status = %existing.status,
                "Cleaning up stale delivery_instance row (deleting orphaned VPS) before spawning new VPS"
            );
            self.cleanup_orphan_delivery_vps(existing.id, event_id, "stale_row")
                .await;
        }

        // Wipe S3 chunks for this event before spawning VPS (#174 operator
        // policy 2026-05-07), then REFUSE to start on an unclean prefix (#285).
        // A dirty prefix (fossils from a prior cycle after a timed-out/partial
        // wipe) would let the delivery VPS lag-probe jump onto stale objects and
        // broadcast last-session video to the live endpoints. Fail loudly here
        // instead of the old warn-and-proceed, which silently consumed fossils.
        wipe_event_s3_chunks(&self.pool, &self.config, event_id)
            .await
            .map_err(|e| {
                anyhow::anyhow!(
                    "refusing to start delivery for event {event_id}: S3 prefix not clean ({e})"
                )
            })?;

        // Reset cumulative byte counter so dashboard shows current-cycle bytes
        // only, not cross-session totals (operator confusion: 57GB displayed for
        // a 3-minute test stream). Best-effort: warn-log on failure, do not abort.
        // See spec docs/superpowers/specs/2026-05-11-cache-metric-and-start-reset-design.md.
        if let Err(e) = reset_event_received_bytes(&self.pool, event_id).await {
            warn!(event_id, "received_bytes reset failed: {e}");
        }

        // Get event endpoints to determine server size. An explicit
        // `hetzner.server_type_override` wins over the endpoint-count tiering;
        // empty = "auto" falls back to it (#353).
        let endpoints = db::get_event_endpoints(&self.pool, event_id).await?;
        let server_type_override = self.config.hetzner.server_type_override.trim();
        let server_type_source = if server_type_override.is_empty() {
            "auto"
        } else {
            "override"
        };
        let server_type = rs_cloud::resolve_server_type(server_type_override, endpoints.len());
        info!(
            event_id,
            endpoint_count = endpoints.len(),
            %server_type,
            server_type_source,
            "resolved delivery VPS server type"
        );

        let name = format!("rs-delivery-evt{event_id}");
        // Versioned immutable key — the VPS downloads EXACTLY this build's
        // object so concurrent CI runs never race (2026-06-11 incident).
        let client_version = env!("CARGO_PKG_VERSION");
        let binary_url = crate::delivery_binary::binary_url(&self.config, client_version);

        // Binary lockstep (2026-06-10 incident): never create a VPS that would
        // download a stale rs-delivery. FAILS LOUDLY on unfixable drift.
        crate::delivery_binary::ensure_bucket_binary_or_abort(
            &self.config,
            self.audit_tx.as_ref(),
            event_id,
            &binary_url,
        )
        .await?;

        let mut labels = HashMap::new();
        labels.insert("app".to_string(), "restreamer".to_string());
        labels.insert("event_id".to_string(), event_id.to_string());
        labels.insert("client_uuid".to_string(), self.config.client_uuid.clone());

        // S3 credentials are passed via cloud-init (written to env file on disk)
        // so they never travel over plaintext HTTP to the delivery VPS.
        let s3_creds = rs_cloud::DeliveryS3Credentials {
            bucket: self.config.s3.bucket.clone(),
            region: self.config.s3.region.clone(),
            endpoint: self.config.s3.endpoint.clone(),
            access_key_id: self.config.s3.access_key_id.clone(),
            secret_access_key: self.config.s3.secret_access_key.clone(),
        };

        // Generate a random auth token for this delivery instance (cross-platform)
        let auth_token = uuid::Uuid::new_v4().to_string().replace('-', "");

        // Find the snapshot or fall back to bootstrap cloud-init
        // Both paths download the latest binary from S3 to ensure newest version runs
        let (image, user_data) = match self.find_delivery_image().await {
            Ok(snapshot_id) => (
                snapshot_id,
                rs_cloud::snapshot_cloud_init(&binary_url, &s3_creds, &auth_token),
            ),
            Err(_) => {
                info!(
                    "No delivery snapshot found, bootstrapping from {}",
                    binary_url
                );
                (
                    "ubuntu-24.04".to_string(),
                    rs_cloud::bootstrap_cloud_init(&binary_url, &s3_creds, &auth_token),
                )
            }
        };

        // Combine primary SSH key with any extra debug/operator keys so a
        // single VPS can be accessed by CI (primary) AND humans (extras)
        // without key rotation or rebuild. Order matters only for cloud-init
        // display; Hetzner installs all listed keys into /root/.ssh/authorized_keys.
        let mut ssh_key_names: Vec<String> = vec![self.config.hetzner.ssh_key_name.clone()];
        ssh_key_names.extend(self.config.hetzner.extra_ssh_key_names.iter().cloned());

        // #441: first location with capacity; audits VpsLocationUnavailable /
        // VpsCreating (location used) / VpsCreateFailed. The instance row has
        // no location column; the location lives in the log line below and
        // in the vps_creating audit row (`datacenter`).
        let (server, location) = crate::delivery_vps_create::create_delivery_server(
            &self.hetzner,
            &self.config.hetzner,
            self.audit_tx.as_ref(),
            event_id,
            crate::delivery_vps_create::VpsCreateRequest {
                name: &name,
                server_type: &server_type,
                server_type_source,
                image: &image,
                ssh_keys: &ssh_key_names,
                user_data: &user_data,
                labels,
            },
        )
        .await?;

        let ipv4 = server.public_net.ipv4.ip.clone();
        let instance_id = db::create_delivery_instance(
            &self.pool,
            server.id,
            &name,
            &ipv4,
            &server_type,
            Some(event_id),
            &auth_token,
        )
        .await?;

        info!(
            hetzner_id = server.id,
            instance_id,
            ipv4 = %ipv4,
            location = %location,
            "Created delivery instance"
        );

        Ok(StartDeliveryResult {
            instance_id,
            hetzner_id: server.id,
            name,
            server_type,
            status: "creating".to_string(),
            auth_token,
            reused: false,
        })
    }

    /// Poll the delivery server for readiness and init endpoints once ready.
    pub async fn poll_and_init(
        &self,
        instance_id: i64,
        event_id: i64,
        event_name: &str,
        auth_token: &str,
    ) -> anyhow::Result<()> {
        let boot_start = std::time::Instant::now();
        let instance = db::get_delivery_instance(&self.pool, instance_id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("delivery instance {instance_id} not found"))?;

        // Poll Hetzner until server is running. Poll every 1s (not 5s)
        // so we detect "running" as soon as possible — avoids wasting
        // up to 5s of user-visible warmup time.
        let hetzner_id = instance.hetzner_id;
        for attempt in 0..300 {
            // 401/403/404 = permanent: fail fast (#174 review finding 4).
            let server = match self.hetzner.get_server(hetzner_id).await {
                Ok(s) => s,
                Err(e) if is_permanent_hetzner_error(&e.to_string()) => {
                    return Err(anyhow::anyhow!("get_server permanent error: {e}"));
                }
                Err(e) if attempt < 299 => {
                    if attempt % 30 == 0 {
                        warn!(attempt, error = %e, "get_server transient, retrying");
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
                Err(e) => return Err(anyhow::anyhow!("get_server failed after 300 attempts: {e}")),
            };

            if server.status == "running" {
                let ipv4 = server.public_net.ipv4.ip.clone();
                // Hetzner says VM is running, but rs-delivery service is not
                // yet ready (cloud-init still downloading the binary and
                // starting the service). Use "booting" so the dashboard
                // shows the correct phase to the operator — they were
                // confused that "creating" jumped to "running" instantly
                // but actual readiness took 60+ more seconds.
                db::update_delivery_instance_status(&self.pool, instance_id, "booting").await?;
                info!(hetzner_id, ipv4 = %ipv4, "VPS booted, waiting for rs-delivery");
                break;
            }

            if attempt == 299 {
                return Err(anyhow::anyhow!(
                    "Timeout waiting for server {hetzner_id} to start"
                ));
            }

            tokio::time::sleep(Duration::from_secs(1)).await;
        }

        // Wait for rs-delivery HTTP to be ready
        let instance = db::get_delivery_instance(&self.pool, instance_id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("instance disappeared"))?;

        let delivery_url = format!("http://{}:8000", instance.ipv4);
        let client = reqwest::Client::new();

        // Wait for rs-delivery to become ready. Poll every 1s so the
        // moment cloud-init finishes we detect it — cuts up to 5s off
        // user-visible warmup time.
        for attempt in 0..300 {
            match client
                .get(format!("{delivery_url}/api/health"))
                .timeout(Duration::from_secs(3))
                .send()
                .await
            {
                Ok(resp) if resp.status().is_success() => {
                    info!(
                        attempt,
                        "rs-delivery health check passed on {}", instance.ipv4
                    );

                    // Post-boot version gate (2026-06-10 incident): parse the
                    // health body BEFORE auditing VpsReady. `resp.json()` /
                    // `resp.text()` consumes resp, so this must run in-arm.
                    let body = resp.text().await.unwrap_or_default();
                    let vps_version = crate::delivery_binary::parse_health_version(&body);
                    let client_version = env!("CARGO_PKG_VERSION");
                    if !crate::delivery_binary::versions_match(
                        vps_version.as_deref(),
                        client_version,
                    ) {
                        return Err(crate::delivery_binary::abort_on_version_mismatch(
                            &self.hetzner,
                            &self.pool,
                            self.audit_tx.as_ref(),
                            event_id,
                            instance_id,
                            hetzner_id,
                            vps_version.as_deref(),
                            client_version,
                        )
                        .await);
                    }

                    // rs-delivery is healthy AND version-matched. Move to
                    // "initializing" phase while we wait for buffer-fill and
                    // call /api/init — operator can see this is normal startup,
                    // not a hang.
                    db::update_delivery_instance_status(&self.pool, instance_id, "initializing")
                        .await?;
                    // Audit: VPS booted + rs-delivery answered health check.
                    if let Some(tx) = &self.audit_tx {
                        rs_core::audit::record(
                            tx,
                            AuditRow {
                                severity: Severity::Info,
                                source: Source::Delivery,
                                event_id: Some(event_id),
                                instance_id: Some(instance_id),
                                endpoint: None,
                                action: Action::VpsReady,
                                detail: serde_json::json!({
                                    "hetzner_id": hetzner_id,
                                    "ipv4": instance.ipv4,
                                    "boot_secs": boot_start.elapsed().as_secs(),
                                    "delivery_version": vps_version,
                                }),
                                ts_override: None,
                            },
                        );
                    }
                    break;
                }
                Ok(resp) => {
                    if attempt % 30 == 0 {
                        info!(attempt, status = %resp.status(), "Health check returned non-OK");
                    }
                    if attempt == 299 {
                        return Err(anyhow::anyhow!(
                            "rs-delivery returned {} after {} attempts",
                            resp.status(),
                            attempt + 1
                        ));
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                Err(e) => {
                    if attempt % 30 == 0 {
                        info!(attempt, error = %e, "Health check connection failed");
                    }
                    if attempt == 299 {
                        return Err(anyhow::anyhow!(
                            "Timeout waiting for rs-delivery on {}: {}",
                            instance.ipv4,
                            e
                        ));
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }

        // POST /api/init to configure endpoints.
        // S3 credentials are already on the VPS via cloud-init env file.

        let endpoints = db::get_event_endpoints(&self.pool, event_id).await?;

        // Cache is_fast per alias for this event
        // (avoids re-querying in get_delivery_status)
        let fast_map: HashMap<String, bool> = endpoints
            .iter()
            .map(|ep| (ep.alias.clone(), ep.is_fast))
            .collect();
        self.endpoint_fast_cache
            .lock()
            .await
            .insert(event_id, fast_map);

        // Resolve effective cache delay
        let event = db::get_streaming_event_by_id(&self.pool, event_id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("Event {event_id} not found"))?;
        let delay_secs = event
            .cache_delay_secs
            .map(|s| s as u64)
            .unwrap_or(self.config.delivery.delivery_delay_secs);
        let target_delay_ms = (delay_secs * 1000) as i64;

        // Check if we have resume positions from a crash recovery
        let resume_pos = self.resume_positions.lock().await.remove(&event_id);
        let is_resume = resume_pos.is_some();

        let mut start_chunk_id;
        if is_resume {
            // For resume: skip chunk-wait phase, chunks already exist from prior session
            let first_seq = db::get_first_sequence_number_for_event(&self.pool, event_id)
                .await?
                .unwrap_or(1);
            start_chunk_id = first_seq;
            info!(
                event_id,
                start_chunk_id, "Resuming delivery after crash recovery"
            );
        } else {
            // Strict live-edge (#174): start at latest_sent+1. The producer
            // simply waits for the next chunk OBS will upload — no need to
            // pre-block the orchestrator on duration accumulation. Removing
            // the previous 0-900s wait loop snaps "Start Delivering" from
            // multi-second to instant. The warmup loop on the VPS still
            // accumulates target_delay_ms of NEW chunks before push begins.
            start_chunk_id = db::compute_target_start_chunk(&self.pool, event_id).await?;
            // Orphan DB rows from prior s3_cleared can point at chunks
            // that no longer exist on S3; advance to the first chunk_id
            // that actually exists or the producer hangs (#174).
            if let Ok(s3) = rs_endpoint::s3::S3Client::new(&self.config.s3) {
                let p = self.config.event_s3_prefix(event_name);
                match s3.find_first_chunk_id_at_or_after(&p, start_chunk_id).await {
                    Ok(Some(actual)) if actual != start_chunk_id => {
                        info!(
                            event_id,
                            was = start_chunk_id,
                            actual,
                            "advanced to first S3 chunk"
                        );
                        start_chunk_id = actual;
                    }
                    Ok(_) => {}
                    Err(e) => warn!(event_id, "S3 LIST validation failed: {e}"),
                }
            }
            info!(
                event_id,
                start_chunk_id, "Starting delivery (live-edge computed)"
            );
        }

        let chunk_format = &self.config.inpoint.chunk_format;
        let init_body = serde_json::json!({
            "endpoints": endpoints.iter().map(|ep| {
                // Use per-endpoint resume position if available
                let ep_start = resume_pos.as_ref()
                    .and_then(|rp| rp.get(&ep.alias).copied())
                    .unwrap_or(start_chunk_id);
                build_vps_endpoint_entry(
                    ep,
                    chunk_format,
                    ep_start,
                    self.config.delivery.youtube_backup_ingest,
                )
            }).collect::<Vec<_>>(),
            "s3_config": {
                "bucket": self.config.s3.bucket,
                "region": self.config.s3.region,
                "endpoint": self.config.s3.endpoint,
                "access_key_id": "from-env",
                "secret_access_key": "from-env",
            },
            "event_identifier": self.config.event_s3_prefix(event_name),
            "start_chunk_id": start_chunk_id,
            "delivery_delay_ms": target_delay_ms,
            "rescue_video_url": event.rescue_video_url,
        });

        // Audit: init payload dispatched to rs-delivery.
        if let Some(tx) = &self.audit_tx {
            rs_core::audit::record(
                tx,
                AuditRow {
                    severity: Severity::Info,
                    source: Source::Delivery,
                    event_id: Some(event_id),
                    instance_id: Some(instance_id),
                    endpoint: None,
                    action: Action::DeliveryInitSent,
                    detail: serde_json::json!({
                        "event_id": event_id,
                        "endpoints_count": endpoints.len(),
                        "start_chunk_id": start_chunk_id,
                        "pushers": endpoints.iter()
                            .map(|ep| serde_json::json!({
                                "alias": ep.alias,
                                "pusher": ep.pusher,
                            }))
                            .collect::<Vec<_>>(),
                    }),
                    ts_override: None,
                },
            );
        }

        let resp = client
            .post(format!("{delivery_url}/api/init"))
            .bearer_auth(auth_token)
            .json(&init_body)
            .timeout(Duration::from_secs(30))
            .send()
            .await?;

        let init_status = resp.status();
        if !init_status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            // Audit: init failed. Severity Error so it survives back-pressure.
            if let Some(tx) = &self.audit_tx {
                rs_core::audit::record(
                    tx,
                    AuditRow {
                        severity: Severity::Error,
                        source: Source::Delivery,
                        event_id: Some(event_id),
                        instance_id: Some(instance_id),
                        endpoint: None,
                        action: Action::DeliveryInitResponse,
                        detail: serde_json::json!({
                            "event_id": event_id,
                            "status": format!("{init_status}"),
                            "body": body,
                        }),
                        ts_override: None,
                    },
                );
            }
            return Err(anyhow::anyhow!(
                "rs-delivery /api/init failed: {init_status} - {body}"
            ));
        }

        let init_resp = resp.text().await.unwrap_or_default();
        info!(event_id, init_resp = %init_resp, "Init response received");

        // Audit: init succeeded.
        if let Some(tx) = &self.audit_tx {
            rs_core::audit::record(
                tx,
                AuditRow {
                    severity: Severity::Info,
                    source: Source::Delivery,
                    event_id: Some(event_id),
                    instance_id: Some(instance_id),
                    endpoint: None,
                    action: Action::DeliveryInitResponse,
                    detail: serde_json::json!({
                        "event_id": event_id,
                        "endpoints_started": endpoints.len(),
                        "status": "ok",
                    }),
                    ts_override: None,
                },
            );
        }

        db::update_delivery_instance_health(&self.pool, instance_id).await?;
        // Init succeeded — endpoints are now warming up / delivering.
        // The dashboard reads this status to show "Delivering" instead
        // of "Initializing".
        db::update_delivery_instance_status(&self.pool, instance_id, "delivering").await?;
        info!(event_id, "Delivery endpoints initialized successfully");

        // Push fresh live-edge start_chunk_id to is_fast endpoints now that the
        // VPS is delivering. Without this, fast endpoints would stream from a
        // chunk_id computed 30-50s ago (before VPS creation finished), staying
        // behind live edge indefinitely. See spec
        // docs/superpowers/specs/2026-05-11-cache-metric-and-start-reset-design.md.
        let on_ready_client = reqwest::Client::new();
        if let Err(e) = crate::delivery_live_edge::on_vps_ready(
            &self.pool,
            self.audit_tx.as_ref(),
            event_id,
            &instance,
            start_chunk_id,
            &on_ready_client,
        )
        .await
        {
            warn!(event_id, "on_vps_ready failed: {e}");
        }

        // Spawn the per-delivery clock-skew probe now that the VPS is confirmed
        // healthy and delivering. Single spawn point — do NOT spawn this probe
        // from delivery_handlers.rs or stream_handlers.rs.
        let vps_base_url = format!("http://{}:8000", instance.ipv4);
        crate::clock_skew_probe::spawn_skew_probe(self.pool.clone(), event_id, vps_base_url);
        info!(event_id, "Clock-skew probe started");

        Ok(())
    }

    /// Stop delivery for an event: POST /api/stop, then delete Hetzner server.
    ///
    /// Race note: between the `"stopping"` status write below and the
    /// final `"deleted"` status write at the end of this function, a
    /// concurrent `start_delivery` may run. That call sees status =
    /// `"stopping"` (not in `is_delivery_or_spawning`), classifies the
    /// row as stale, and rewrites it to `"deleted"`. Harmless: this
    /// function captures `instance.hetzner_id` BEFORE either write, so
    /// the OLD VPS still gets deleted on Hetzner regardless of how many
    /// times the row is rewritten. No orphan VPS billing leak. Symmetric
    /// to the comment in `start_delivery`.
    pub async fn stop_delivery(
        &self,
        event_id: i64,
    ) -> anyhow::Result<crate::delivery_stop::StopOutcome> {
        self.stop_delivery_with_reason(event_id, "operator_stop")
            .await
    }

    /// [`Self::stop_delivery`] whose `vps_deleted` row carries `reason`
    /// (#446: `source_end_auto_stop`). The row is claimed `-> stopping` first
    /// (compare-and-set): of two concurrent stops only one captures the log
    /// and deletes the VPS; the other, or one that finds a stop in flight,
    /// returns `Ok` without touching it.
    pub async fn stop_delivery_with_reason(
        &self,
        event_id: i64,
        reason: &str,
    ) -> anyhow::Result<crate::delivery_stop::StopOutcome> {
        let instance = db::get_delivery_instance_by_event(&self.pool, event_id).await?;
        let instance = match instance {
            Some(i) => i,
            None => return Ok(crate::delivery_stop::StopOutcome::Stopped),
        };
        if instance.status == "stopping"
            || !db::claim_delivery_instance_status(
                &self.pool,
                instance.id,
                &instance.status,
                "stopping",
            )
            .await?
        {
            info!(
                event_id,
                instance_id = instance.id,
                reason,
                "stop_delivery: another stop owns this instance, leaving it alone"
            );
            return Ok(crate::delivery_stop::StopOutcome::Stopped);
        }

        // Abort any running poll_and_init background task for this instance
        if let Some(handle) = self.poll_handles.lock().await.remove(&instance.id) {
            handle.abort();
            info!(
                instance_id = instance.id,
                "Aborted poll_and_init background task"
            );
        }

        // Clear cached endpoint configs for this event
        self.endpoint_fast_cache.lock().await.remove(&event_id);

        // Best-effort: tell rs-delivery to stop endpoints
        if is_delivery_active(&instance.status) {
            let client = reqwest::Client::new();
            let delivery_url = format!("http://{}:8000", instance.ipv4);
            let _ = client
                .post(format!("{delivery_url}/api/stop"))
                .json(&serde_json::json!({"alias": null}))
                .timeout(Duration::from_secs(10))
                .send()
                .await;
        }

        // Capture VPS logs before deletion for post-mortem analysis (#307).
        // Tries the live VPS HTTP endpoint first, then falls back to the S3 copy
        // the VPS uploads every 15s (which survives an unreachable/dead VPS —
        // the exact 2026-07-22 gap), and emits a loud `delivery_log_lost` audit
        // row only when BOTH sources fail. Best-effort: deletion proceeds either
        // way. Runs for EVERY status (#449): a `failed` instance is exactly the
        // one whose S3 copy is the last evidence, and the reap below needs the
        // token this returns. Cost: for an unreachable VPS the capture adds up
        // to ~10 s (HTTP timeout) + 15 s (S3 GET timeout) before the Hetzner
        // delete below. Accepted: the evidence is worth ~25 s of VPS billing.
        let captured = crate::delivery_log_capture::capture_delivery_log_before_delete(
            &self.config,
            self.audit_tx.as_ref(),
            &self.pool,
            &instance,
            &self.log_capture_env,
        )
        .await;

        // Delete Hetzner server
        let mut delete_reason = reason;
        if let Err(e) = self.hetzner.delete_server(instance.hetzner_id).await {
            error!(
                hetzner_id = instance.hetzner_id,
                "Failed to delete Hetzner server: {e}"
            );
            delete_reason = "delete_error";
        }

        db::update_delivery_instance_status(&self.pool, instance.id, "deleted").await?;
        info!(
            hetzner_id = instance.hetzner_id,
            event_id, "Delivery instance stopped and deleted"
        );

        // #307: reap the per-VPS S3 log object now that the instance is gone so
        // the delivery-logs/ prefix (outside the event prefixes the chunk-wipe
        // targets) does not accumulate. Runs after capture above, so the disk
        // post-mortem copy already exists.
        crate::delivery_log_capture::cleanup_delivery_log_s3(&self.config, captured).await;

        // Audit: VPS destroyed.
        if let Some(tx) = &self.audit_tx {
            rs_core::audit::record(
                tx,
                AuditRow {
                    severity: Severity::Info,
                    source: Source::Delivery,
                    event_id: Some(event_id),
                    instance_id: Some(instance.id),
                    endpoint: None,
                    action: Action::VpsDeleted,
                    detail: serde_json::json!({
                        "hetzner_id": instance.hetzner_id,
                        "ipv4": instance.ipv4,
                        "reason": delete_reason,
                    }),
                    ts_override: None,
                },
            );
        }

        Ok(crate::delivery_stop::StopOutcome::Stopped)
    }

    async fn find_delivery_image(&self) -> anyhow::Result<String> {
        let label = &self.config.hetzner.snapshot_label;
        let snapshots = self
            .hetzner
            .list_snapshots(Some(&format!("app={label}")))
            .await
            .map_err(|e| anyhow::anyhow!("Failed to list snapshots: {e}"))?;

        if snapshots.is_empty() {
            return Err(anyhow::anyhow!("No snapshot with label app={label} found"));
        }

        let latest = snapshots.last().unwrap();
        Ok(latest.id.to_string())
    }
}
