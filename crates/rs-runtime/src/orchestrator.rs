use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use sqlx::SqlitePool;
use tokio::sync::{broadcast, mpsc};
use tracing::{info, warn};

use rs_api::state::AppState;
use rs_core::audit::{Action, AuditRow, Severity, Source};
use rs_core::config::Config;
use rs_core::db;
use rs_core::log_buffer::LogBuffer;
use rs_core::models::{InpointState, WsEvent};
use rs_core::stable_since::StableSince;
use rs_endpoint::metrics::UploadMetrics;
use rs_endpoint::s3::S3Client;
use rs_endpoint::uploader::ChunkUploader;
use rs_inpoint::flv_chunker::FlvChunkSink;
use rs_inpoint::rtmp_server::RtmpServer;

use crate::inpoint_service::{InpointParams, InpointService};
use crate::shutdown::ShutdownCoordinator;

/// Main service orchestrator that starts all components.
///
/// This is the core runtime that can be embedded in both:
/// - The standalone `restreamer-service` binary (Windows Service / console mode)
/// - The unified Tauri application with embedded service
pub struct ServiceCore {
    config: Config,
    config_path: PathBuf,
    log_buffer: LogBuffer,
    db_path: PathBuf,
    chunk_dir: PathBuf,
    inpoint_state: InpointState,
    /// Externally provided database pool (used in GUI mode to avoid duplicate pools)
    provided_pool: Option<SqlitePool>,
    /// Externally provided disk-pressure level atomic. When set, the Tauri
    /// GUI shares this Arc so its IPC `get_status` reads the same value as
    /// the HTTP `/api/v1/status` path (#234).
    provided_disk_pressure_level: Option<Arc<std::sync::atomic::AtomicU8>>,
    /// Externally provided rtmp-stable-since cell. Same rationale as
    /// `provided_disk_pressure_level` — shared with Tauri AppState so the
    /// IPC `get_status` exposes the same `rtmp_stable_secs` (#234).
    provided_rtmp_stable_since: Option<StableSince>,
    /// Externally provided orphan-VPS-count atomic. When set, the Tauri GUI
    /// shares this Arc so its IPC `get_status` reads the SAME count the runtime
    /// orphan reaper writes — the tray tray-app is the production deployment, so
    /// without this the orphan banner would never appear on stream.lan (#352,
    /// mirror of `provided_disk_pressure_level`).
    provided_vps_orphan_count: Option<Arc<std::sync::atomic::AtomicU8>>,
}

impl ServiceCore {
    /// Create a new ServiceCore with the given configuration.
    pub fn new(config: Config, config_path: PathBuf, log_buffer: LogBuffer) -> Self {
        Self::with_inpoint_state(config, config_path, log_buffer, InpointState::new())
    }

    pub fn with_inpoint_state(
        config: Config,
        config_path: PathBuf,
        log_buffer: LogBuffer,
        inpoint_state: InpointState,
    ) -> Self {
        let data_dir = rs_core::paths::data_dir();

        Self {
            db_path: data_dir.join("restreamer.db"),
            chunk_dir: data_dir.join("chunks"),
            config,
            config_path,
            log_buffer,
            inpoint_state,
            provided_pool: None,
            provided_disk_pressure_level: None,
            provided_rtmp_stable_since: None,
            provided_vps_orphan_count: None,
        }
    }

    /// Provide an externally created database pool.
    ///
    /// When set, `run_with_signal()` will use this pool instead of creating a new one.
    /// This is essential for GUI mode where the Tauri app already created a pool for AppState.
    ///
    /// # Precondition
    ///
    /// The caller **must** run `db::run_migrations(&pool)` before passing the pool,
    /// because `run_with_signal()` skips migrations for externally provided pools.
    pub fn with_pool(mut self, pool: SqlitePool) -> Self {
        self.provided_pool = Some(pool);
        self
    }

    /// Share an externally created `disk_pressure_level` atomic with the
    /// embedded `AppState`. Used by the Tauri GUI so the tray IPC
    /// `get_status` reads the same value the HTTP `/api/v1/status` path
    /// reads (#234).
    pub fn with_disk_pressure_level(mut self, arc: Arc<std::sync::atomic::AtomicU8>) -> Self {
        self.provided_disk_pressure_level = Some(arc);
        self
    }

    /// Share an externally created `rtmp_stable_since` cell with the
    /// embedded `AppState` (#234, mirror of `with_disk_pressure_level`).
    pub fn with_rtmp_stable_since(mut self, cell: StableSince) -> Self {
        self.provided_rtmp_stable_since = Some(cell);
        self
    }

    /// Share an externally created `vps_orphan_count` atomic with the embedded
    /// `AppState` so the Tauri tray IPC `get_status` surfaces the orphan banner,
    /// same as the HTTP path (#352, mirror of `with_disk_pressure_level`).
    pub fn with_vps_orphan_count(mut self, arc: Arc<std::sync::atomic::AtomicU8>) -> Self {
        self.provided_vps_orphan_count = Some(arc);
        self
    }

    /// Start all service components and wait for shutdown via Ctrl+C.
    pub async fn run(self) -> anyhow::Result<()> {
        self.run_with_signal(async {
            info!("Press Ctrl+C to stop.");
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
    }

    /// Start all service components and wait for the given shutdown signal.
    pub async fn run_with_signal(
        mut self,
        shutdown_signal: impl Future<Output = ()>,
    ) -> anyhow::Result<()> {
        let shutdown = ShutdownCoordinator::new();

        // #368: Normal process priority (never above) and EcoQoS off. The
        // task registration sets -Priority 4; this covers a box whose task
        // was registered before that (it would start BelowNormal).
        let priority = crate::ingest_priority::apply_process_priority(
            &crate::ingest_priority::SystemPriorityOs,
        );
        log::log!(priority.level(), "{}", priority.summary());

        // Database: use provided pool or create a new one. For audit
        // purposes we capture the schema version before and after
        // running migrations so a `MigrationsApplied` row (emitted below,
        // once the audit channel exists) records the actual delta.
        let (pool, migration_from, migration_to) = match self.provided_pool.take() {
            Some(pool) => {
                info!("Using externally provided database pool");
                let v = db::current_schema_version(&pool).await.unwrap_or(0);
                (pool, v, v)
            }
            None => {
                let pool = db::create_pool(&self.db_path)
                    .await
                    .context("failed to create database pool")?;
                let from_v = db::current_schema_version(&pool).await.unwrap_or(0);
                db::run_migrations(&pool)
                    .await
                    .context("failed to run database migrations")?;
                let to_v = db::current_schema_version(&pool).await.unwrap_or(from_v);
                db::seed_templates_from_events(&pool)
                    .await
                    .context("failed to seed templates from events")?;
                info!("Database initialized at {}", self.db_path.display());
                (pool, from_v, to_v)
            }
        };

        // Set up client profile
        if let Err(e) = db::upsert_client_profile(&pool, &self.config.client_uuid).await {
            tracing::error!("Failed to set client profile: {e:?}");
            tracing::error!("client_uuid was: {:?}", self.config.client_uuid);
            return Err(e).context("failed to set client profile");
        }

        // WebSocket broadcast channel
        let (ws_tx, _) = broadcast::channel::<WsEvent>(256);

        // Restart channels for inpoint and endpoint
        let (inpoint_restart_tx, inpoint_restart_rx) = mpsc::channel::<()>(1);
        let (endpoint_restart_tx, endpoint_restart_rx) = mpsc::channel::<()>(1);

        // Shared RTMP connection state
        let inpoint_state = self.inpoint_state.clone();

        // Shared S3 upload blocked flag (test hook for simulating outages)
        let s3_upload_blocked = Arc::new(std::sync::atomic::AtomicBool::new(false));

        // Shared upload metrics (exposed via /api/v1/uploads/stats)
        let upload_metrics = Arc::new(UploadMetrics::default());

        // API server
        let api_addr: SocketAddr =
            format!("{}:{}", self.config.api.bind, self.config.api.port).parse()?;

        // Create the audit channel BEFORE `AppState::new` so the real
        // sender is wired into the `DeliveryOrchestrator` at construction
        // (it was previously a throwaway sender and all VPS-lifecycle
        // audit rows were silently dropped — see the 2026-04-19 post-mortem).
        let (audit_tx, audit_rx) = mpsc::channel::<AuditRow>(1024);

        // #367: OS-thread process-stall detector on THIS runtime (Tauri's in GUI
        // mode). Records the cause of the next freeze in `logs/stall.log` and a
        // ProcessStall audit row. Stops when this guard drops at shutdown.
        let _stall_detector = crate::stall_detector::start_for_service(
            self.db_path.parent().unwrap_or(std::path::Path::new(".")),
            &self.config.stall_detector,
            audit_tx.clone(),
        );

        // #278: a stale per-install config.json can silently carry a
        // degraded/wrong S3 region across an upgrade (the 2026-06-24
        // incident: streampp ran a live event on nbg1, a known-degraded
        // region, because its config was never migrated to the fsn1
        // standard). Guard-only, never auto-overridden -- emit ONE loud
        // Critical audit row at startup so it can never again go unnoticed.
        // The dashboard S3-region banner (leptos-ui) reads the live config
        // on every /api/v1/status poll, so it stays correct independent of
        // this one-shot startup emission.
        if !self.config.s3_region_is_standard() {
            warn!(
                "S3 region '{}' does not match the project standard '{}' (#278)",
                self.config.s3.region,
                rs_core::config::STANDARD_S3_REGION
            );
            rs_core::audit::record(
                &audit_tx,
                AuditRow {
                    severity: Severity::Critical,
                    source: Source::System,
                    event_id: None,
                    instance_id: None,
                    endpoint: None,
                    action: Action::S3RegionNonStandard,
                    detail: serde_json::json!({
                        "configured_region": self.config.s3.region,
                        "standard_region": rs_core::config::STANDARD_S3_REGION,
                    }),
                    ts_override: None,
                },
            );
        }

        let mut api_state = AppState::new(
            pool.clone(),
            self.config.clone(),
            ws_tx.clone(),
            audit_tx.clone(),
        )
        .with_config_path(self.config_path)
        .with_log_buffer(self.log_buffer)
        .with_inpoint_state(inpoint_state.clone())
        .with_restart_channels(inpoint_restart_tx, endpoint_restart_tx)
        .with_s3_upload_blocked(Arc::clone(&s3_upload_blocked))
        .with_upload_metrics(Arc::clone(&upload_metrics));

        // #234: when Tauri provided shared `disk_pressure_level` /
        // `rtmp_stable_since` Arcs, replace the auto-created ones BEFORE
        // anything else clones them. This guarantees the tray IPC and the
        // HTTP path read/write the same atomics.
        if let Some(arc) = self.provided_disk_pressure_level.take() {
            api_state = api_state.with_disk_pressure_level(arc);
        }
        if let Some(cell) = self.provided_rtmp_stable_since.take() {
            api_state = api_state.with_rtmp_stable_since(cell);
        }
        // #352: same for the orphan-VPS count, so the reaper writes and the tray
        // IPC reads the SAME atomic (the boot_orphan_count clone below is taken
        // AFTER this, so it too shares the Tauri-provided Arc).
        if let Some(arc) = self.provided_vps_orphan_count.take() {
            api_state = api_state.with_vps_orphan_count(arc);
        }

        // Capture the disk-critical Arc before `api_state` is moved into
        // `rs_api::serve` below. The disk-pressure monitor (spawned later)
        // writes to this SAME Arc that the delivery poller reads, so a
        // critically-full chunk disk drives endpoints RED Attention.
        let disk_critical_flag = Arc::clone(&api_state.disk_critical);
        // Same Arc get_status reads to expose the ok/warn/critical level on
        // /api/v1/status for the dashboard disk-pressure banner (#231). Cloned
        // here (with disk_critical_flag) because api_state is moved later.
        let disk_level_flag = Arc::clone(&api_state.disk_pressure_level);

        // Spawn the audit writer that drains the receiver and batches
        // INSERTs + WS broadcasts, and schedule nightly rotation of the
        // audit_log and metrics tables.
        {
            let pool = pool.clone();
            let ws_tx = ws_tx.clone();
            // #261: build the Discord outage notifier from config. Returns None
            // (disabled) when the operator has not set a webhook URL, so the
            // writer runs unchanged until notifications are configured.
            let notifier = rs_core::notify::OutageNotifier::from_config(&self.config.notifications);
            tokio::spawn(async move {
                rs_core::audit::audit_writer_task(pool, ws_tx, audit_rx, notifier).await;
            });
        }
        {
            let pool = pool.clone();
            tokio::spawn(async move {
                loop {
                    let now = chrono::Utc::now();
                    // Next 02:00 UTC.
                    let mut next = now.date_naive().and_hms_opt(2, 0, 0).unwrap().and_utc();
                    if next <= now {
                        next += chrono::Duration::hours(24);
                    }
                    let sleep_secs = (next - now).num_seconds().max(60) as u64;
                    tokio::time::sleep(std::time::Duration::from_secs(sleep_secs)).await;
                    let _ = rs_core::db::audit::rotate(&pool, 90).await;
                    let _ = rs_core::db::metrics::rotate(&pool, 7).await;
                }
            });
        }

        // Spawn host internet-reachability probe. Runs independently of delivery;
        // emits HostInternetUnreachable / HostInternetRecovered audit rows so
        // operators can distinguish a host-ISP flake from a VPS code regression
        // when both s3_upload_failed and vps_unreachable fire simultaneously.
        // Issue #176.
        rs_api::internet_probe::spawn_internet_probe(audit_tx.clone());

        // Share the AppState's audit_tx with downstream components so they
        // feed into the same audit pipeline. The sender now flows to the
        // real writer task spawned above.
        let uploader_audit_tx = api_state.audit_tx.clone();

        // Re-wire the inpoint_state so the MediaReceiver can write the
        // shared `rtmp_stable_since` cell read by `POST /delivery/start`,
        // and emit RtmpConnected/Disconnected audit rows.
        // #354: the ingest-skew cells live ON `InpointState` and are shared by
        // Arc across every clone, so the chunker's writes are already visible
        // through `api_state.inpoint_state` (and the Tauri tray's clone) — no
        // separate wiring needed, unlike `rtmp_stable_since`.
        let wired_inpoint = api_state
            .inpoint_state
            .clone()
            .with_audit_tx(api_state.audit_tx.clone())
            .with_stable_since(api_state.rtmp_stable_since.clone());
        api_state = api_state.with_inpoint_state(wired_inpoint.clone());
        let inpoint_state = wired_inpoint;

        // Serve the WASM frontend so LAN browsers can open the dashboard at
        // http://<host>:8910/. Windows: `www` next to the exe. Linux .deb: the
        // exe is /usr/bin/Restreamer and the bundled www is a Tauri resource
        // under /usr/lib/Restreamer/.
        if let Ok(exe) = std::env::current_exe() {
            if let Some(exe_dir) = exe.parent() {
                let candidates = crate::www_dir::www_candidates(exe_dir);
                match candidates.iter().find(|p| p.is_dir()) {
                    Some(www) => {
                        info!("Serving frontend from {}", www.display());
                        api_state = api_state.with_www_dir(www.clone());
                    }
                    None => warn!(
                        "No frontend www dir found (looked in {:?}); the dashboard will not load",
                        candidates
                    ),
                }
            }
        }
        // Capture the delivery orchestrator + ws sender BEFORE `api_state` is
        // moved into `serve`, so boot reconciliation (below) can re-establish
        // delivery management after a crash. `serve` consumes `api_state`.
        let boot_delivery_orch = api_state.delivery_orchestrator.clone();
        // #352: the SAME orphan-count Arc the `get_status` handler reads, cloned
        // before `api_state` is moved into `serve`, so the runtime orphan reaper
        // (below) publishes into the exact atomic the dashboard banner polls.
        let boot_orphan_count = std::sync::Arc::clone(&api_state.vps_orphan_count);
        let boot_av_gate_state = api_state.clone();
        let (actual_addr, api_handle) = rs_api::serve(api_state, api_addr).await?;
        info!("API server running on {actual_addr}");

        // Resume any pending OAuth Device Flow grants left over from a previous run.
        if !self.config.youtube.device_flow.client_id.is_empty() {
            if let Err(e) = rs_api::oauth_device::resume_pending_grants(
                &pool,
                &audit_tx,
                "https://oauth2.googleapis.com",
                &self.config.youtube.device_flow.client_id,
                &self.config.youtube.device_flow.client_secret,
            )
            .await
            {
                tracing::warn!("resume_pending_grants failed: {e}");
            }
        }

        // #252: Resume an actively-delivering event after a stream.lan host/app
        // crash. Without this, restarting Restreamer.exe re-spawns RTMP ingest +
        // S3 upload but never reconciles "an event was delivering" against the
        // persisted VPS/endpoint state — no delivery re-init, no health-monitor
        // re-arm, empty endpoint_fast_cache (so is_fast resolves false), and the
        // resume positions are lost. This runs the same poll_and_init ->
        // monitor_delivery_health path the operator Start Delivering handler
        // runs, but driven entirely from durable DB state with no operator POST.
        if let Some(orch) = &boot_delivery_orch {
            if let Err(e) = orch.reconcile_delivery_on_boot(ws_tx.clone()).await {
                tracing::warn!("reconcile_delivery_on_boot failed: {e}");
            }

            // #352: money-leak reconciliation. Every OTHER teardown path is keyed
            // on a delivery_instances DB row; when that row is lost (DB
            // reset/reinstall, a crash in the create window, a forced kill
            // mid-stop) the Hetzner VPS bills forever, invisible to the app. Run
            // one sweep now (catch an orphan left by the previous run
            // immediately) and then on a periodic timer, treating Hetzner as the
            // source of truth for what is billing. Only servers carrying THIS
            // install's client_uuid are ever touched (#137).
            let orphan_orch = std::sync::Arc::clone(orch);
            let orphan_count = std::sync::Arc::clone(&boot_orphan_count);
            let orphan_interval_secs = self.config.delivery.orphan_sweep_interval_secs.max(60);
            let (mut orphan_shutdown_rx, orphan_ws) = (shutdown.subscribe(), ws_tx.clone());
            tokio::spawn(async move {
                // Boot sweep (+ #446: failed instances with no health).
                orphan_orch.reconcile_orphan_vps(&orphan_count).await;
                orphan_orch
                    .reap_failed_delivery_instances(Some(&orphan_ws))
                    .await;
                let mut tick =
                    tokio::time::interval(std::time::Duration::from_secs(orphan_interval_secs));
                // A slow sweep (many deletes / Hetzner latency) must NOT be chased
                // by a back-to-back catch-up tick — space the NEXT one a full
                // interval AFTER this one finishes.
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                tick.tick().await; // consume the immediate first tick
                loop {
                    tokio::select! {
                        _ = tick.tick() => {
                            orphan_orch.reconcile_orphan_vps(&orphan_count).await;
                            orphan_orch.reap_failed_delivery_instances(Some(&orphan_ws)).await;
                        }
                        _ = orphan_shutdown_rx.recv() => {
                            tracing::info!("orphan reaper: shutting down");
                            break;
                        }
                    }
                }
            });
        }

        // #357: A/V-gate boot reconcile + failed-teardown retries. After the
        // delivery reconcile above, so the delivery it re-attached is stopped.
        tokio::spawn(rs_api::av_gate_rig::run_av_gate_maintenance(
            boot_av_gate_state,
        ));

        // Chunk directory
        tokio::fs::create_dir_all(&self.chunk_dir).await?;

        // RTMP Inpoint server (FLV-only)
        let flv_chunk_sink = Arc::new(
            FlvChunkSink::new(
                self.chunk_dir.clone(),
                Duration::from_millis(self.config.inpoint.chunk_duration_ms),
            )
            // #354: give the chunker the shared ingest state + operator skew
            // threshold so it publishes the live ingest A/V skew, latches the
            // banner, and emits the skew audit row.
            .with_ingest_state(inpoint_state.clone(), self.config.inpoint.skew_threshold_ms),
        );

        // Forward chunk events to the database.
        let mut chunk_rx = flv_chunk_sink.subscribe();
        let chunk_pool = pool.clone();
        let chunk_ws_tx = ws_tx.clone();
        let chunk_task = tokio::spawn(async move {
            loop {
                match chunk_rx.recv().await {
                    Ok(chunk_info) => {
                        // Get current streaming event for the chunk
                        match db::get_streaming_event(&chunk_pool).await {
                            Ok(Some(event)) => {
                                let path_str = chunk_info.path.to_string_lossy().to_string();
                                match db::drift::insert_chunk_with_walltime(
                                    &chunk_pool,
                                    event.id,
                                    &path_str,
                                    chunk_info.size as i64,
                                    &chunk_info.md5,
                                    chunk_info.duration_ms as i64,
                                    chunk_info.wall_clock_written_at_ms,
                                )
                                .await
                                {
                                    Ok(id) => {
                                        if let Err(e) = db::update_received_bytes(
                                            &chunk_pool,
                                            event.id,
                                            chunk_info.size as i64,
                                        )
                                        .await
                                        {
                                            tracing::error!("Failed to update received bytes: {e}");
                                        }
                                        if let Err(e) = chunk_ws_tx.send(WsEvent::ChunkReceived {
                                            id,
                                            data_size: chunk_info.size as i64,
                                            md5: chunk_info.md5,
                                        }) {
                                            tracing::debug!(
                                                "No WS subscribers for ChunkReceived: {e}"
                                            );
                                        }
                                    }
                                    Err(e) => {
                                        tracing::error!("Failed to insert chunk record: {e}");
                                    }
                                }
                            }
                            Ok(None) => {
                                warn!("Chunk received but no active streaming event");
                            }
                            Err(e) => {
                                tracing::error!("Failed to query streaming event: {e}");
                            }
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                        tracing::error!("Chunk broadcast lagged, LOST {n} chunks from DB tracking");
                        continue;
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                        info!("Chunk event channel closed");
                        break;
                    }
                }
            }
        });

        // Inpoint: the restart/supervision loop and the RTMP server it runs.
        let mut inpoint = InpointService::start(InpointParams {
            bind: self.config.inpoint.rtmp_bind.clone(),
            port: self.config.inpoint.rtmp_port,
            flv_chunk_sink: Arc::clone(&flv_chunk_sink),
            inpoint_state: inpoint_state.clone(),
            ws_tx: ws_tx.clone(),
            restart_rx: inpoint_restart_rx,
            shutdown_rx: shutdown.subscribe(),
        });
        // #368: a second stall detector probes the ingest runtime
        // (`logs/stall-ingest.log`, rows labelled runtime=ingest).
        let ingest_stall_detector = inpoint.ingest_handle().and_then(|ingest| {
            crate::stall_detector::start_for_runtime(
                crate::stall_detector::INGEST_RUNTIME,
                ingest.clone(),
                self.db_path.parent().unwrap_or(std::path::Path::new(".")),
                &self.config.stall_detector,
                audit_tx.clone(),
            )
        });

        // Endpoint restart loop (S3 upload only — no manager notification)
        let endpoint_shutdown_rx = shutdown.subscribe();
        let s3_config = self.config.s3.clone();
        let endpoint_pool = pool.clone();
        let endpoint_ws_tx = ws_tx.clone();
        let endpoint_client_uuid = self.config.client_uuid.clone();
        let endpoint_audit_tx = uploader_audit_tx.clone();
        let endpoint_task = tokio::spawn(async move {
            run_endpoint_loop(
                endpoint_pool,
                s3_config,
                endpoint_ws_tx,
                endpoint_restart_rx,
                endpoint_shutdown_rx,
                s3_upload_blocked,
                upload_metrics,
                endpoint_client_uuid,
                endpoint_audit_tx,
            )
            .await;
        });

        // Local disk-pressure monitor (Task 4). With never-drop uploads, a
        // long outage buffers chunks until the chunk-store volume fills. We
        // never silently drop (continuity guarantee) — instead this samples
        // the volume holding `chunk_dir` every 10s and emits a rate-limited
        // LocalDiskPressure audit row at Warn (>=80% used) / Critical
        // (>=90%) so the operator can act before a true disk-full.
        let disk_monitor_chunk_dir = self.chunk_dir.clone();
        let disk_monitor_audit_tx = uploader_audit_tx.clone();
        // Same Arc the delivery poller reads in `poll_delivery_metrics`, so a
        // critically-full chunk disk paints endpoints RED Attention.
        let disk_monitor_critical = Arc::clone(&disk_critical_flag);
        let disk_monitor_level = Arc::clone(&disk_level_flag);
        let disk_monitor_shutdown_rx = shutdown.subscribe();
        tokio::spawn(async move {
            rs_endpoint::disk_pressure::run_disk_monitor(
                disk_monitor_chunk_dir,
                Some(disk_monitor_audit_tx),
                Some(disk_monitor_critical),
                Some(disk_monitor_level),
                disk_monitor_shutdown_rx,
            )
            .await;
        });

        // Periodic status broadcast for live dashboard updates
        let status_pool = pool.clone();
        let status_ws_tx = ws_tx.clone();
        let status_inpoint = inpoint_state.clone();
        let status_chunk_ms = self.config.inpoint.chunk_duration_ms;
        let status_shutdown_rx = shutdown.subscribe();
        let status_task = tokio::spawn(async move {
            run_status_broadcast(
                status_pool,
                status_ws_tx,
                status_inpoint,
                status_chunk_ms,
                status_shutdown_rx,
            )
            .await;
        });

        // Audit: system-source startup rows. Emitted once all components
        // have spawned so MigrationsApplied / RestreamerStarted land AFTER
        // any error-during-migration would have bailed out of this fn.
        if migration_to > migration_from {
            rs_core::audit::record(
                &uploader_audit_tx,
                rs_core::audit::AuditRow {
                    severity: rs_core::audit::Severity::Info,
                    source: rs_core::audit::Source::System,
                    event_id: None,
                    instance_id: None,
                    endpoint: None,
                    action: rs_core::audit::Action::MigrationsApplied,
                    detail: serde_json::json!({
                        "from_version": migration_from,
                        "to_version": migration_to,
                    }),
                    ts_override: None,
                },
            );
        }
        rs_core::audit::record(
            &uploader_audit_tx,
            rs_core::audit::AuditRow {
                severity: rs_core::audit::Severity::Info,
                source: rs_core::audit::Source::System,
                event_id: None,
                instance_id: None,
                endpoint: None,
                action: rs_core::audit::Action::RestreamerStarted,
                detail: serde_json::json!({
                    "version": env!("CARGO_PKG_VERSION"),
                    "db_path": self.db_path.display().to_string(),
                }),
                ts_override: None,
            },
        );

        // Wait for shutdown signal
        info!("All services started.");
        shutdown_signal.await;
        info!("Shutdown signal received");

        // Trigger shutdown
        shutdown.trigger();

        // Flush remaining chunks before uploader stops
        flv_chunk_sink.flush().await;

        // Wait for all tasks. The ingest detector stops before its runtime.
        drop(ingest_stall_detector);
        match inpoint.stop().await {
            Ok(()) => info!("Inpoint stopped cleanly"),
            Err(e) => tracing::error!("Inpoint task panicked: {e}"),
        }
        match endpoint_task.await {
            Ok(()) => info!("Endpoint stopped cleanly"),
            Err(e) => tracing::error!("Endpoint task panicked: {e}"),
        }
        // Drop the chunk channel so the chunk task can exit
        drop(flv_chunk_sink);
        match chunk_task.await {
            Ok(()) => info!("Chunk forwarder stopped cleanly"),
            Err(e) => tracing::error!("Chunk forwarder panicked: {e}"),
        }
        // Stop periodic status broadcast
        status_task.abort();
        info!("Status broadcast stopped");

        // Abort the API server (it has no shutdown signal)
        api_handle.abort();
        info!("API server stopped");

        info!("Service stopped");
        Ok(())
    }
}

/// Run the RTMP inpoint server with restart support.
///
/// Each iteration first PROBES the RTMP port (#106): if it cannot bind, the
/// failure is recorded on `inpoint_state` (red dashboard banner + `/status`),
/// broadcast, audited once, and retried on a 2s→30s bind backoff — the app
/// keeps serving and the banner auto-clears when the port frees. Once bindable,
/// it runs xiu and auto-restarts on crash with exponential backoff (2s, 4s, 8s,
/// 16s, max 30s). Crash counter resets when a publisher connects. Gives up after
/// 10 consecutive crashes without any successful connection.
///
/// The loop itself runs on the caller's runtime; the RTMP server it
/// supervises (xiu sessions, hub, receiver, chunker) runs on `server_runtime`
/// (#368).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_inpoint_loop(
    bind: String,
    port: u16,
    flv_chunk_sink: Arc<FlvChunkSink>,
    inpoint_state: InpointState,
    ws_tx: broadcast::Sender<WsEvent>,
    mut restart_rx: mpsc::Receiver<()>,
    mut shutdown_rx: broadcast::Receiver<()>,
    server_runtime: tokio::runtime::Handle,
) {
    let mut consecutive_crashes: u32 = 0;
    let mut last_connected = false;
    let mut bind_backoff_secs = crate::rtmp_bind::INITIAL_BIND_BACKOFF_SECS;
    const MAX_CONSECUTIVE_CRASHES: u32 = 10;

    loop {
        // #106: probe the RTMP port BEFORE starting xiu. A bind conflict used
        // to be swallowed into a clean stop, leaving the dashboard blind. Now
        // the failure is recorded on `inpoint_state` (surfaced on `/status` +
        // a red banner) and broadcast, and we retry on a capped backoff instead
        // of giving up — the API + dashboard keep serving, and the banner
        // auto-clears the moment the port frees. The probe binds a socket and,
        // on failure, may spawn blocking diagnostics child processes
        // (netstat/tasklist/ss), so it runs on the blocking pool to avoid
        // stalling an async worker.
        let bindable = {
            let probe_bind = bind.clone();
            let probe_state = inpoint_state.clone();
            let probe_ws = ws_tx.clone();
            tokio::task::spawn_blocking(move || {
                crate::rtmp_bind::probe_and_record_bind(&probe_bind, port, &probe_state, &probe_ws)
            })
            .await
            .unwrap_or(false)
        };
        if !bindable {
            let backoff = bind_backoff_secs.min(crate::rtmp_bind::MAX_BIND_BACKOFF_SECS);
            warn!(
                port,
                backoff_secs = backoff,
                "RTMP port unavailable, retrying bind in {backoff}s"
            );
            let (bind_wait, was_restart) = tokio::select! {
                _ = tokio::time::sleep(std::time::Duration::from_secs(backoff)) => (true, false),
                _ = shutdown_rx.recv() => {
                    info!("Inpoint shutting down while waiting for RTMP port");
                    (false, false)
                }
                msg = restart_rx.recv() => (msg.is_some(), msg.is_some()),
            };
            if !bind_wait {
                break;
            }
            bind_backoff_secs = crate::rtmp_bind::next_bind_backoff(bind_backoff_secs, was_restart);
            continue;
        }
        // Port is free — reset the bind backoff for the next conflict.
        bind_backoff_secs = crate::rtmp_bind::INITIAL_BIND_BACKOFF_SECS;

        let server = RtmpServer::new(&bind, port);
        let rtmp_shutdown = server.shutdown_handle();
        let flv_sink = Arc::clone(&flv_chunk_sink);
        let state = inpoint_state.clone();
        let mut handle = server_runtime.spawn(async move { server.run(flv_sink, state).await });

        info!("Inpoint RTMP server started on {bind}:{port}");

        let mut heartbeat = tokio::time::interval(std::time::Duration::from_secs(60));
        heartbeat.tick().await; // consume the immediate first tick

        let restart = loop {
            tokio::select! {
                result = &mut handle => {
                    match result {
                        Ok(Ok(())) => {
                            info!("RTMP server stopped cleanly");
                            break false; // Clean stop, don't restart
                        }
                        Ok(Err(e)) => {
                            tracing::error!("RTMP server error: {e}");
                            consecutive_crashes += 1;
                        }
                        Err(e) => {
                            tracing::error!("RTMP task panicked: {e}");
                            consecutive_crashes += 1;
                        }
                    }
                    if consecutive_crashes >= MAX_CONSECUTIVE_CRASHES {
                        tracing::error!(
                            crashes = consecutive_crashes,
                            "RTMP server exceeded max consecutive crashes, giving up"
                        );
                        break false;
                    }
                    let backoff = (1u64 << consecutive_crashes.min(4)).min(30);
                    tracing::warn!(
                        crashes = consecutive_crashes,
                        backoff_secs = backoff,
                        "RTMP server crashed, auto-restarting in {backoff}s"
                    );
                    tokio::time::sleep(std::time::Duration::from_secs(backoff)).await;
                    break true; // Restart
                }
                msg = restart_rx.recv() => {
                    if msg.is_some() {
                        info!("Inpoint restart requested");
                        let _ = rtmp_shutdown.send(());
                        let _ = handle.await;
                        break true;
                    } else {
                        break false; // channel closed
                    }
                }
                _ = shutdown_rx.recv() => {
                    info!("Inpoint shutting down");
                    let _ = rtmp_shutdown.send(());
                    let _ = handle.await;
                    break false;
                }
                _ = heartbeat.tick() => {
                    let connected = inpoint_state.is_connected();
                    if connected && !last_connected {
                        consecutive_crashes = 0;
                        info!("RTMP publisher connected, crash counter reset");
                    }
                    last_connected = connected;
                    info!(
                        rtmp_connected = connected,
                        "Inpoint heartbeat: RTMP server alive"
                    );
                }
            }
        };

        flv_chunk_sink.flush().await;

        if !restart {
            break;
        }

        info!("Restarting inpoint RTMP server...");
    }
}

/// Run the endpoint uploader with restart support.
#[allow(clippy::too_many_arguments)]
async fn run_endpoint_loop(
    pool: SqlitePool,
    s3_config: rs_core::config::S3Config,
    ws_tx: broadcast::Sender<WsEvent>,
    mut restart_rx: mpsc::Receiver<()>,
    mut shutdown_rx: broadcast::Receiver<()>,
    s3_upload_blocked: Arc<std::sync::atomic::AtomicBool>,
    upload_metrics: Arc<UploadMetrics>,
    client_uuid: String,
    audit_tx: mpsc::Sender<AuditRow>,
) {
    loop {
        let s3 = match S3Client::new(&s3_config) {
            Ok(s3) => s3,
            Err(e) => {
                tracing::error!("Failed to create S3 client: {e}");
                break;
            }
        };

        let (component_shutdown_tx, _) = broadcast::channel::<()>(1);
        let component_rx = component_shutdown_tx.subscribe();

        let uploader = ChunkUploader::new(pool.clone(), s3, ws_tx.clone(), client_uuid.clone())
            .with_upload_blocked(Arc::clone(&s3_upload_blocked))
            .with_metrics(Arc::clone(&upload_metrics))
            .with_audit_tx(audit_tx.clone());
        let mut handle = tokio::spawn(async move { uploader.run(component_rx).await });

        info!("Endpoint uploader started");

        let restart = tokio::select! {
            _ = &mut handle => {
                info!("Uploader stopped");
                false
            }
            msg = restart_rx.recv() => {
                if msg.is_some() {
                    info!("Endpoint restart requested");
                    let _ = component_shutdown_tx.send(());
                    let _ = handle.await;
                    true
                } else {
                    false // channel closed
                }
            }
            _ = shutdown_rx.recv() => {
                info!("Endpoint shutting down");
                let _ = component_shutdown_tx.send(());
                let _ = handle.await;
                false
            }
        };

        if !restart {
            break;
        }

        info!("Restarting endpoint uploader...");
    }
}

/// Broadcast InpointStatus and EndpointStatus every 2 seconds so the
/// WebSocket-driven dashboard has live-updating numbers without HTTP polling.
async fn run_status_broadcast(
    pool: SqlitePool,
    ws_tx: broadcast::Sender<WsEvent>,
    inpoint_state: InpointState,
    chunk_duration_ms: u64,
    mut shutdown_rx: broadcast::Receiver<()>,
) {
    let mut interval = tokio::time::interval(Duration::from_secs(2));
    loop {
        tokio::select! {
            _ = interval.tick() => {}
            _ = shutdown_rx.recv() => {
                info!("Status broadcast shutting down");
                break;
            }
        }

        let rtmp_connected = inpoint_state.is_connected();

        // Get current streaming event for received_bytes
        let (received_bytes, receiving) = match db::get_streaming_event(&pool).await {
            Ok(Some(evt)) => (evt.received_bytes as u64, evt.receiving_activated),
            _ => (0, false),
        };

        // Get chunk stats
        let stats = db::get_chunk_stats(&pool, chunk_duration_ms)
            .await
            .unwrap_or_default();

        let inpoint_state_str = if rtmp_connected {
            "receiving"
        } else if receiving {
            "waiting"
        } else {
            "idle"
        };

        let _ = ws_tx.send(WsEvent::InpointStatus {
            state: inpoint_state_str.to_string(),
            rtmp_connected,
            received_bytes,
            chunk_count: stats.total_chunks as u64,
        });

        let ep_state = if stats.pending_chunks > 0 {
            "uploading"
        } else if stats.total_chunks > 0 {
            "idle"
        } else {
            "waiting"
        };

        let buffer_duration = {
            let total = stats.buffer_duration_secs as u64;
            let h = total / 3600;
            let m = (total % 3600) / 60;
            let s = total % 60;
            format!("{h:02}:{m:02}:{s:02}")
        };

        let _ = ws_tx.send(WsEvent::EndpointStatus {
            state: ep_state.to_string(),
            pending_chunks: stats.pending_chunks as u64,
            active_uploads: stats.in_process_chunks as u32,
            buffer_duration,
        });
    }
}

#[cfg(test)]
#[path = "orchestrator_tests.rs"]
mod tests;
