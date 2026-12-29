use std::path::PathBuf;
use std::sync::Arc;

use sqlx::SqlitePool;
use tokio::sync::{broadcast, mpsc};

use rs_core::audit::AuditRow;
use rs_core::broadcast::BroadcastApp;
use rs_core::config::{Config, LiveConfig};
use rs_core::log_buffer::LogBuffer;
use rs_core::models::{InpointState, WsEvent};
use rs_core::stable_since::StableSince;
use rs_endpoint::metrics::UploadMetrics;

use crate::broadcast_app::{BroadcastClient, SharedClient};
use crate::delivery::DeliveryOrchestrator;
use crate::obs::ObsState;

/// Cached delivery metrics from the last broadcast loop poll.
/// Updated every 2 seconds by the delivery broadcast loop.
#[derive(Clone, Default, serde::Serialize)]
pub struct CachedDeliveryStatus {
    pub instance_name: String,
    pub status: String,
    pub server_ip: Option<String>,
    pub endpoint_count: u32,
    pub endpoints: Vec<rs_core::models::DeliveryEndpointMetrics>,
}

/// Shared application state for all Axum handlers.
#[derive(Clone)]
pub struct AppState {
    pub pool: SqlitePool,
    pub config: Arc<Config>,
    /// Mutable config reference that can be swapped by patch_config.
    /// Handlers that need the latest config after a patch should read from this.
    pub config_live: LiveConfig,
    pub ws_tx: broadcast::Sender<WsEvent>,
    pub config_path: Option<PathBuf>,
    pub log_buffer: LogBuffer,
    pub inpoint_restart_tx: Option<mpsc::Sender<()>>,
    pub endpoint_restart_tx: Option<mpsc::Sender<()>>,
    /// Directory containing the WASM frontend (index.html + assets).
    /// When set, Axum serves these files so LAN browsers can access the dashboard.
    pub www_dir: Option<PathBuf>,
    /// Shared RTMP connection state, set by MediaReceiver, read by API handlers.
    pub inpoint_state: InpointState,
    /// Delivery orchestrator for Hetzner VPS management.
    /// Only present when Hetzner API token is configured.
    pub delivery_orchestrator: Option<Arc<DeliveryOrchestrator>>,
    /// Cached delivery status from the last broadcast loop poll.
    /// Allows instant initial load without hitting the VPS.
    pub cached_delivery: Arc<std::sync::RwLock<CachedDeliveryStatus>>,
    /// The client of the application that sends the program, OBS or streamer.
    /// Wrapped in RwLock to allow dynamic restart on config change.
    pub broadcast_client: SharedClient,
    /// Test hook: when true, S3 uploads are paused (simulates network outage).
    pub s3_upload_blocked: Arc<std::sync::atomic::AtomicBool>,
    /// Serializes S3 mutation operations (delete-event and clear-s3) so
    /// two concurrent deletes cannot overlap their S3 LIST+DELETE scans
    /// and double the load on the S3 endpoint. Also provides a stable
    /// happens-before boundary between concurrent delete requests.
    pub s3_mutation_lock: Arc<tokio::sync::Mutex<()>>,
    /// Upload metrics shared with ChunkUploader for /uploads/stats API.
    pub upload_metrics: Arc<UploadMetrics>,
    /// When the RTMP publisher last became "connected". Used by the
    /// `POST /delivery/start` handler to gate creation of a VPS until the
    /// ingest has been stable for `RTMP_STABLE_REQUIRED_SECS` seconds.
    /// `None` means no publisher is currently connected. The inpoint's
    /// MediaReceiver writes it through the `InpointState` the runtime wires
    /// with this same cell. Lock-free (#368): the ingest thread never waits
    /// for a handler.
    pub rtmp_stable_since: StableSince,
    /// Fire-and-forget sender for audit rows. Handlers push `AuditRow` via
    /// `rs_core::audit::record(&state.audit_tx, row)` and the audit writer
    /// task batches INSERTs + broadcasts `WsEvent::AuditAppended`.
    /// Constructed by the runtime together with the writer task; tests use
    /// [`AppState::new_for_tests`] which wires a dummy channel.
    pub audit_tx: mpsc::Sender<AuditRow>,
    /// Override for the Google OAuth2 API base URL used by the Device Code Flow.
    /// Set to a wiremock URI in tests; `None` means use the real Google endpoint.
    pub device_flow_api_base: Option<String>,
    /// Shared local-disk-critical flag. Written by the disk-pressure monitor
    /// (spawned by the runtime) and read by the delivery poller so endpoints
    /// go RED Attention when the chunk-store volume is critically full. The
    /// runtime passes this SAME Arc to `run_disk_monitor` so monitor and
    /// reader share one source of truth.
    pub disk_critical: Arc<std::sync::atomic::AtomicBool>,
    /// Shared local-disk-pressure LEVEL (0=ok, 1=warn, 2=critical), encoded via
    /// [`rs_endpoint::disk_pressure::DiskPressure`]. Written by the disk monitor
    /// (the runtime hands it the SAME Arc) and read by `get_status` to expose
    /// the disk-pressure state on `/api/v1/status` for the dashboard banner
    /// (#231). Unlike `disk_critical` (a bool), this carries the early Warn
    /// (80%) state so the banner shows before the red wall.
    pub disk_pressure_level: Arc<std::sync::atomic::AtomicU8>,
    /// Number of orphaned delivery VPS still billing (#352). Written by the
    /// runtime orphan reaper (`reconcile_orphan_vps`) on every sweep and read by
    /// `get_status` to drive the dashboard orphan banner. The runtime hands the
    /// reaper the SAME Arc via a clone taken before `api_state` is moved, so the
    /// sweep and the status handler share one source of truth.
    pub vps_orphan_count: Arc<std::sync::atomic::AtomicU8>,
    /// YouTube A/V-gate sessions (#357): the one-session-at-a-time registry.
    /// Shared by every clone, so every handler sees the same holder.
    pub av_gate: Arc<crate::av_gate::AvGateHub>,
    /// Control rooms (#388): the box-hosted Chrome and the account mapping.
    /// Chrome starts only when a room is first opened.
    pub control_rooms: Arc<crate::control_room::ControlRooms>,
    /// The watch of what YouTube gives to a viewer (#467).
    pub output_watch: Arc<crate::output_watch::OutputWatch>,
    /// The grammar check of the texts on YouTube (#83).
    pub text_check: Arc<crate::text_check::TextCheck>,
    /// The dashboard's own HTTPS certificate state (#448): written by the
    /// ACME renewal task, read by `get_status`.
    pub tls: Arc<crate::https::HttpsState>,
    /// Rig-service contract v2 (#463): this service's on/off. One per
    /// process; the runtime loads the stored state into it before the ingest
    /// starts, and hands it to the ingest loop and the pollers.
    pub rig: Arc<rs_core::rig::RigSwitch>,
    /// Whether the live event's program still arrives (#473).
    pub arrival: Arc<std::sync::Mutex<crate::rig_contract::ArrivalWatch>>,
    /// Changes on every start of the process (contract `run_id`).
    pub run_id: String,
    /// The machine identity file mediabox writes (contract §2). Tests point
    /// it at a temp file.
    pub machine_file: PathBuf,
}

impl AppState {
    /// Construct `AppState` with the real audit channel. The caller is
    /// responsible for also spawning `audit_writer_task` against the
    /// matching receiver. The audit sender is threaded into the
    /// `DeliveryOrchestrator` so all its lifecycle emissions land in the
    /// `audit_log` table — no throwaway sender, no post-construction wiring.
    pub fn new(
        pool: SqlitePool,
        config: Config,
        ws_tx: broadcast::Sender<WsEvent>,
        audit_tx: mpsc::Sender<AuditRow>,
    ) -> Self {
        Self::new_with_rig_state(pool, config, ws_tx, audit_tx, rs_core::rig::RigState::On)
    }

    /// [`AppState::new`] with the rig switch (#463) built in `rig_state`, the
    /// state stored before a restart. The OBS client spawned here follows the
    /// switch from its first poll, so a box stored off never dials OBS.
    pub fn new_with_rig_state(
        pool: SqlitePool,
        config: Config,
        ws_tx: broadcast::Sender<WsEvent>,
        audit_tx: mpsc::Sender<AuditRow>,
        rig_state: rs_core::rig::RigState,
    ) -> Self {
        // Shared local-disk-critical flag. Forward the SAME Arc to the
        // delivery orchestrator (the reader in `poll_delivery_metrics`) and
        // store it in the field so the runtime can hand it to the
        // disk-pressure monitor (the writer).
        let disk_critical = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let disk_pressure_level = Arc::new(std::sync::atomic::AtomicU8::new(0));
        let delivery = DeliveryOrchestrator::new(pool.clone(), config.clone()).map(|o| {
            o.with_audit_tx(audit_tx.clone())
                .with_disk_critical(Arc::clone(&disk_critical))
        });
        let rig = Arc::new(rs_core::rig::RigSwitch::new(rig_state));
        let client = BroadcastClient::spawn(&config, ws_tx.clone(), rig.subscribe());
        let config = Arc::new(config);
        let inpoint_state = InpointState::new();
        if let Some(orch) = &delivery {
            orch.set_inpoint(inpoint_state.clone());
            orch.set_rig(Arc::clone(&rig));
        }
        Self {
            pool,
            config_live: Arc::new(std::sync::RwLock::new(config.clone())),
            config,
            ws_tx,
            config_path: None,
            log_buffer: LogBuffer::new(100),
            inpoint_restart_tx: None,
            endpoint_restart_tx: None,
            www_dir: None,
            inpoint_state,
            delivery_orchestrator: delivery.map(Arc::new),
            cached_delivery: Arc::new(std::sync::RwLock::new(CachedDeliveryStatus::default())),
            broadcast_client: Arc::new(tokio::sync::RwLock::new(client.map(Arc::new))),
            s3_upload_blocked: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            s3_mutation_lock: Arc::new(tokio::sync::Mutex::new(())),
            upload_metrics: Arc::new(UploadMetrics::default()),
            rtmp_stable_since: StableSince::new(),
            audit_tx,
            device_flow_api_base: None,
            disk_critical,
            disk_pressure_level,
            vps_orphan_count: Arc::new(std::sync::atomic::AtomicU8::new(0)),
            av_gate: Arc::new(crate::av_gate::AvGateHub::default()),
            control_rooms: Arc::new(crate::control_room::ControlRooms::new(
                &rs_core::paths::data_dir(),
            )),
            output_watch: Arc::default(),
            text_check: Arc::default(),
            tls: Arc::new(crate::https::HttpsState::default()),
            rig,
            arrival: Arc::default(),
            run_id: uuid::Uuid::new_v4().to_string(),
            machine_file: PathBuf::from(rs_core::rig::MACHINE_FILE),
        }
    }

    /// Use these control rooms (tests point them at a temp dir).
    pub fn with_control_rooms(mut self, rooms: Arc<crate::control_room::ControlRooms>) -> Self {
        self.control_rooms = rooms;
        self
    }

    /// Test helper: construct `AppState` with a dummy audit channel whose
    /// receiver is dropped immediately. Safe because `audit::record` is
    /// fire-and-forget (`try_send` on a closed channel just drops the row).
    /// Production code MUST use [`AppState::new`] with a live writer task
    /// so audit rows actually reach the database and WebSocket broadcast.
    pub fn new_for_tests(
        pool: SqlitePool,
        config: Config,
        ws_tx: broadcast::Sender<WsEvent>,
    ) -> Self {
        let (audit_tx, _audit_rx) = mpsc::channel::<AuditRow>(1024);
        Self::new(pool, config, ws_tx, audit_tx)
    }

    /// Replace the upload metrics with a shared instance (set before ChunkUploader is spawned).
    pub fn with_upload_metrics(mut self, m: Arc<UploadMetrics>) -> Self {
        self.upload_metrics = m;
        self
    }

    /// Set the S3 upload blocked flag (shared with ChunkUploader).
    pub fn with_s3_upload_blocked(mut self, flag: Arc<std::sync::atomic::AtomicBool>) -> Self {
        self.s3_upload_blocked = flag;
        self
    }

    pub fn with_config_path(mut self, path: PathBuf) -> Self {
        self.config_path = Some(path);
        self
    }

    pub fn with_log_buffer(mut self, buffer: LogBuffer) -> Self {
        self.log_buffer = buffer;
        self
    }

    pub fn with_www_dir(mut self, dir: PathBuf) -> Self {
        self.www_dir = Some(dir);
        self
    }

    pub fn with_inpoint_state(mut self, state: InpointState) -> Self {
        // #446 review: the orchestrator reads the same ingest state.
        if let Some(orch) = &self.delivery_orchestrator {
            orch.set_inpoint(state.clone());
        }
        self.inpoint_state = state;
        self
    }

    /// The application that sends the program in this house (#488).
    pub fn broadcast_app(&self) -> BroadcastApp {
        let config = self.config_live.read().unwrap_or_else(|p| p.into_inner());
        config.broadcast.app
    }

    /// Put in the client that `config` asks for. Dropping the old one ends
    /// its connection.
    pub async fn restart_broadcast_client(&self, config: &Config) {
        let mut guard = self.broadcast_client.write().await;
        *guard = None;
        // An open page learns at once whose state it shows from now on, also
        // when there is no client that would say it.
        let nothing = ObsState::of(config.broadcast.app);
        let _ = self.ws_tx.send(nothing.to_ws_event());
        *guard =
            BroadcastClient::spawn(config, self.ws_tx.clone(), self.rig.subscribe()).map(Arc::new);
    }

    pub fn with_restart_channels(
        mut self,
        inpoint_tx: mpsc::Sender<()>,
        endpoint_tx: mpsc::Sender<()>,
    ) -> Self {
        self.inpoint_restart_tx = Some(inpoint_tx);
        self.endpoint_restart_tx = Some(endpoint_tx);
        self
    }

    pub fn with_device_flow_api_base(mut self, base: String) -> Self {
        self.device_flow_api_base = Some(base);
        self
    }

    /// Replace the `disk_pressure_level` atomic with one provided externally.
    /// Tauri uses this to share the same Arc with its tray-side AppState so
    /// the IPC `get_status` command can surface the disk-pressure banner
    /// (#234, parity with the HTTP `/api/v1/status` path).
    pub fn with_disk_pressure_level(mut self, arc: Arc<std::sync::atomic::AtomicU8>) -> Self {
        self.disk_pressure_level = arc;
        self
    }

    /// Replace the `vps_orphan_count` atomic with one provided externally.
    /// Tauri uses this to share the SAME Arc the runtime orphan reaper writes,
    /// so the tray-side IPC `get_status` surfaces the orphan banner exactly as
    /// the HTTP `/api/v1/status` path does (#352, mirror of
    /// `with_disk_pressure_level`).
    pub fn with_vps_orphan_count(mut self, arc: Arc<std::sync::atomic::AtomicU8>) -> Self {
        self.vps_orphan_count = arc;
        self
    }

    /// Replace the `rtmp_stable_since` cell with one provided externally.
    /// Used by the Tauri GUI to surface `rtmp_stable_secs` in the tray
    /// `get_status` IPC alongside the HTTP path (#234).
    pub fn with_rtmp_stable_since(mut self, cell: StableSince) -> Self {
        self.rtmp_stable_since = cell;
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rs_core::db;

    #[tokio::test]
    async fn new_defaults() {
        let pool = db::create_memory_pool().await.unwrap();
        let (ws_tx, _) = broadcast::channel::<WsEvent>(16);
        let state = AppState::new_for_tests(pool, Config::for_testing(), ws_tx);

        assert!(state.config_path.is_none());
        assert!(state.inpoint_restart_tx.is_none());
        assert!(state.endpoint_restart_tx.is_none());
        // No Hetzner token in test config, so delivery is None
        assert!(state.delivery_orchestrator.is_none());
    }

    #[tokio::test]
    async fn with_config_path_sets_path() {
        let pool = db::create_memory_pool().await.unwrap();
        let (ws_tx, _) = broadcast::channel::<WsEvent>(16);
        let state = AppState::new_for_tests(pool, Config::for_testing(), ws_tx)
            .with_config_path(PathBuf::from("/tmp/test.json"));

        assert_eq!(state.config_path, Some(PathBuf::from("/tmp/test.json")));
    }

    #[tokio::test]
    async fn with_log_buffer_replaces_default() {
        let pool = db::create_memory_pool().await.unwrap();
        let (ws_tx, _) = broadcast::channel::<WsEvent>(16);
        let buffer = LogBuffer::new(500);
        buffer.push(rs_core::log_buffer::LogEntry {
            level: "INFO".into(),
            target: "test".into(),
            message: "hello".into(),
        });

        let state =
            AppState::new_for_tests(pool, Config::for_testing(), ws_tx).with_log_buffer(buffer);

        let entries = state.log_buffer.recent("test", 10);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].message, "hello");
    }

    #[tokio::test]
    async fn with_restart_channels_sets_both() {
        let pool = db::create_memory_pool().await.unwrap();
        let (ws_tx, _) = broadcast::channel::<WsEvent>(16);
        let (inpoint_tx, _) = mpsc::channel(1);
        let (endpoint_tx, _) = mpsc::channel(1);

        let state = AppState::new_for_tests(pool, Config::for_testing(), ws_tx)
            .with_restart_channels(inpoint_tx, endpoint_tx);

        assert!(state.inpoint_restart_tx.is_some());
        assert!(state.endpoint_restart_tx.is_some());
    }

    /// #234: an externally provided `disk_pressure_level` Arc replaces the
    /// auto-created one, AND remains pointer-shared so the embedded
    /// AppState and the GUI side see the same atomic.
    #[tokio::test]
    async fn with_disk_pressure_level_replaces_shared_arc() {
        let pool = db::create_memory_pool().await.unwrap();
        let (ws_tx, _) = broadcast::channel::<WsEvent>(16);
        let shared = Arc::new(std::sync::atomic::AtomicU8::new(0));
        let state = AppState::new_for_tests(pool, Config::for_testing(), ws_tx)
            .with_disk_pressure_level(Arc::clone(&shared));

        // Write through the GUI-side handle...
        shared.store(2, std::sync::atomic::Ordering::Relaxed);

        // ...and the embedded AppState observes the same value (would
        // fail if the with_ method just stored a fresh Arc).
        assert_eq!(
            state
                .disk_pressure_level
                .load(std::sync::atomic::Ordering::Relaxed),
            2,
            "external Arc must back the embedded field, not be cloned away"
        );
        assert!(
            Arc::ptr_eq(&state.disk_pressure_level, &shared),
            "Arc identity must be preserved (no Arc::new replacement)"
        );
    }

    /// #234: same contract for `rtmp_stable_since` — the external cell
    /// must back the embedded field by pointer identity.
    #[tokio::test]
    async fn with_rtmp_stable_since_replaces_shared_arc() {
        use std::time::Instant;
        let pool = db::create_memory_pool().await.unwrap();
        let (ws_tx, _) = broadcast::channel::<WsEvent>(16);
        let shared = StableSince::new();
        let state = AppState::new_for_tests(pool, Config::for_testing(), ws_tx)
            .with_rtmp_stable_since(shared.clone());

        let now = Instant::now();
        shared.set(Some(now));

        assert_eq!(
            state.rtmp_stable_since.get(),
            Some(now),
            "the external cell must back the embedded field"
        );
        assert!(
            state.rtmp_stable_since.ptr_eq(&shared),
            "cell identity must be preserved"
        );
    }
}
