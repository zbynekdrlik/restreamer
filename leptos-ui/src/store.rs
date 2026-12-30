//! Global reactive store for the dashboard.
//!
//! Provides fine-grained signals so that each WebSocket event type
//! only re-renders the DOM nodes that depend on it.

use leptos::prelude::*;

use crate::api::{
    ChunkStats, EndpointConfig, EventTemplate, LogEntry, StreamingEvent, YouTubeStatusResponse,
};
use crate::broadcast_app::BroadcastApp;

/// A timestamped error for the error list.
#[derive(Debug, Clone)]
pub struct ErrorEntry {
    pub service: String,
    pub message: String,
}

/// Pipeline state from WebSocket.
#[derive(Debug, Clone, Default)]
pub struct PipelineState {
    pub state: String,
    pub event_id: Option<i64>,
    pub event_name: Option<String>,
    pub target_delay_secs: u64,
    pub session_start: Option<String>,
    pub local_buffer_chunks: i64,
    pub s3_queue_chunks: i64,
    pub cache_duration_secs: f64,
}

/// Activity feed entry from WebSocket.
#[derive(Debug, Clone, PartialEq)]
pub struct ActivityEntry {
    pub timestamp: String,
    pub severity: String,
    pub message: String,
    pub source: String,
}

/// Audit log entry from WebSocket (`WsEvent::AuditAppended`).
#[derive(Debug, Clone, PartialEq)]
pub struct AuditEntry {
    pub id: i64,
    pub ts: String,
    pub severity: String,
    pub source: String,
    pub event_id: Option<i64>,
    pub instance_id: Option<i64>,
    pub endpoint: Option<String>,
    pub action: String,
    pub detail: serde_json::Value,
}

/// Per-endpoint live metrics sample (`WsEvent::MetricsSample`).
#[derive(Debug, Clone, PartialEq)]
pub struct MetricsSample {
    pub ts_ms: i64,
    pub event_id: i64,
    pub instance_id: i64,
    pub alias: String,
    pub chunk_delay_secs: f64,
    pub current_chunk_id: i64,
    pub chunks_processed: i64,
    pub alive: bool,
}

/// Delivery VPS state tracked via WebSocket updates.
#[derive(Debug, Clone, Default)]
pub struct DeliveryState {
    pub status: String,
    pub instance_name: String,
    pub server_ip: Option<String>,
    pub endpoint_count: u32,
    pub endpoints: Vec<DeliveryEndpointState>,
}

/// Per-endpoint YT health snapshot (mirrors rs-core::models::YoutubeHealth).
#[derive(Debug, Clone, Default, PartialEq, serde::Deserialize)]
pub struct YoutubeHealth {
    pub stream_status: String,
    pub health_status: String,
    #[serde(default)]
    pub top_issue: Option<String>,
    #[serde(default)]
    pub resolution: Option<String>,
    #[serde(default)]
    pub frame_rate: Option<String>,
    #[serde(default)]
    pub age_secs: i64,
    #[serde(default)]
    pub error: Option<String>,
}

/// Per-endpoint FB ingest health snapshot (mirrors `rs-core::models::FacebookHealth`, #166).
#[derive(Debug, Clone, Default, PartialEq, serde::Deserialize)]
pub struct FacebookHealth {
    pub status: String,
    pub health: String,
    #[serde(default)]
    pub video_bitrate_kbps: Option<i64>,
    #[serde(default)]
    pub resolution: Option<String>,
    #[serde(default)]
    pub frame_rate: Option<String>,
    #[serde(default)]
    pub age_secs: i64,
    #[serde(default)]
    pub error: Option<String>,
}

/// Endpoint lifecycle (frontend mirror of `rs-core::models::EndpointLifecycle`).
///
/// Drives the dashboard semaphore: survivable auto-recovery states
/// (`Buffering`/`Rescue`/`Recovering`) render calm/blue, only `Attention`
/// renders red. snake_case on the wire matches the backend serialization.
#[derive(Debug, Clone, Copy, PartialEq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EndpointLifecycle {
    Pending,
    Live,
    Buffering,
    Rescue,
    Recovering,
    Attention,
    /// #408: OBS stopped on purpose; the endpoint played its buffer out and
    /// stopped sending. Calm and grey: not an outage.
    Ended,
}

impl Default for EndpointLifecycle {
    fn default() -> Self {
        EndpointLifecycle::Live
    }
}

/// serde `default` helper for `WsDeliveryEndpoint::lifecycle`.
pub fn default_lifecycle() -> EndpointLifecycle {
    EndpointLifecycle::Live
}

/// Per-endpoint delivery metrics.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct DeliveryEndpointState {
    pub alias: String,
    pub alive: bool,
    pub current_chunk_id: i64,
    pub bytes_processed_total: i64,
    pub chunks_processed: i64,
    pub chunk_delay_secs: f64,
    pub bandwidth_bytes_sec: f64,
    pub prev_bytes_total: i64,
    pub prev_chunk_id: i64,
    pub stall_count: u32,
    pub stall_reason: Option<String>,
    pub ffmpeg_restart_count: u32,
    /// Rust-pusher reconnect counter (issue #172). Mirrors
    /// `ffmpeg_restart_count` for endpoints on the rust pusher path so
    /// the dashboard can show "reconn xN" badges on YT/FB upstream
    /// rotation events.
    pub reconnect_count: u32,
    /// Content-PTS A/V skew in ms (positive = audio behind video) for
    /// rust-pusher endpoints. The dashboard alarms on a sustained non-zero
    /// value (issue #257).
    pub av_skew_ms: i64,
    /// #295: the fast endpoint's ratcheted read-delay target (seconds) from
    /// the #294 adaptive controller. The fast buffer bar is coloured RELATIVE
    /// to this, so a correctly HELD ratcheted buffer reads healthy instead of
    /// tripping a stale absolute 8s ceiling. `None` for non-fast endpoints or
    /// a VPS binary predating the field.
    pub fast_delay_target_secs: Option<u64>,
    /// #437: how often the VPS producer skipped content ahead to the live
    /// edge (0 in a clean steady state).
    pub skips_ahead: u64,
    pub last_error: Option<String>,
    pub is_fast: bool,
    pub delivery_mode: Option<String>,
    pub rescue_eta_secs: Option<u64>,
    pub youtube_health: Option<YoutubeHealth>,
    pub facebook_health: Option<FacebookHealth>,
    pub lifecycle: EndpointLifecycle,
}

/// The state of the application that sends the program, OBS or streamer.
#[derive(Debug, Clone, Default)]
pub struct ObsStatus {
    pub connected: bool,
    pub streaming: bool,
    pub recording: bool,
    pub stream_timecode: Option<String>,
    pub summary: String,
    pub app: BroadcastApp,
    /// Whether the broadcast is asked for, where the application says it
    /// (streamer, #488).
    pub wanted: Option<bool>,
}

impl ObsStatus {
    /// Whether the button ends the broadcast. In an outage it does: streamer
    /// is asked to broadcast and only does not get through.
    pub fn is_asked_for(&self) -> bool {
        self.wanted.unwrap_or(self.streaming)
    }

    /// The state in one word; `rtmp` says whether a program arrives.
    pub fn metric(&self, rtmp: bool) -> &'static str {
        match self {
            s if s.streaming => "Streaming",
            s if s.connected && s.is_asked_for() => "Connecting \u{2026}",
            s if s.connected => "Connected",
            _ if rtmp => "RTMP Only",
            _ => "Disconnected",
        }
    }
}

/// Central reactive state shared via Leptos context.
#[derive(Debug, Clone, Copy)]
pub struct DashboardStore {
    // Fine-grained status signals
    pub inpoint_connected: RwSignal<bool>,
    pub chunk_stats: RwSignal<ChunkStats>,
    pub streaming_event: RwSignal<Option<StreamingEvent>>,

    // WebSocket-specific live data
    pub ws_connected: RwSignal<bool>,
    pub errors: RwSignal<Vec<ErrorEntry>>,
    /// Why the last button the operator pressed did nothing; the dashboard
    /// shows it until it is dismissed or a button is pressed again.
    pub action_error: RwSignal<Option<String>>,

    // Lists (fetched via HTTP, refreshed on WS events)
    pub events_list: RwSignal<Vec<StreamingEvent>>,
    pub endpoints_list: RwSignal<Vec<EndpointConfig>>,
    pub templates_list: RwSignal<Vec<EventTemplate>>,
    pub logs: RwSignal<Vec<LogEntry>>,
    pub log_component: RwSignal<String>,

    // Delivery monitoring
    pub delivery: RwSignal<DeliveryState>,

    // Pipeline state
    pub pipeline_state: RwSignal<PipelineState>,
    /// When the delivery server's status last arrived (`Date.now()`), and for
    /// how many seconds it has been missing (#263, `outage::server_silent_secs`).
    pub server_answered_ms: RwSignal<f64>,
    pub server_silent_secs: RwSignal<u64>,
    pub selected_event_id: RwSignal<Option<i64>>,

    // YouTube health (polled every 30s)
    pub youtube_health: RwSignal<Option<YouTubeStatusResponse>>,

    // OBS status (from WebSocket)
    pub obs_status: RwSignal<ObsStatus>,

    // Activity / audit feeds and per-endpoint metrics history.
    // Fed by WebSocket events ActivityFeed, AuditAppended and MetricsSample.
    pub activity_feed: RwSignal<Vec<ActivityEntry>>,
    pub audit_feed: RwSignal<Vec<AuditEntry>>,
    pub endpoint_metrics_history: RwSignal<std::collections::HashMap<String, Vec<MetricsSample>>>,

    // RTMP stable-since (seconds the publisher has been connected, monotonic).
    // Populated by polling `/status`; used to gate the Start-Delivery button.
    pub rtmp_stable_secs: RwSignal<u64>,

    // Local chunk-store disk-pressure level: "ok" | "warn" | "critical".
    // Polled from `/status`; drives the DiskPressureBanner (#231).
    pub disk_pressure: RwSignal<String>,

    // Whether the configured S3 region matches the project standard
    // (fsn1). Polled from `/status`; drives the S3RegionBanner (#278).
    // Defaults true (assume standard) until the first poll lands.
    pub s3_region_standard: RwSignal<bool>,

    // Live ingest A/V skew (ms) + latched-over-threshold flag. Polled from
    // `/status`; drive the IngestSkewBanner and the Start-Delivering client
    // gate (#354).
    pub ingest_skew_ms: RwSignal<i64>,
    pub ingest_skew_active: RwSignal<bool>,
    // Number of orphaned delivery VPS still billing (#352). Polled from
    // `/status`; drives the VpsOrphanBanner. Defaults 0 (assume none).
    pub vps_orphan_count: RwSignal<u8>,

    // #84: whether the current delivery has been running longer than the
    // operator threshold (default 2.5 h). Polled from `/status`; drives the
    // LongStreamBanner. Defaults false until the first poll lands.
    pub long_stream_warning: RwSignal<bool>,

    // RTMP listener bind error (#106). `Some(msg)` while the RTMP port is held
    // by another process; drives the RtmpBindErrorBanner. Set from the 2s
    // `/status` poll and (instantly) from the `RtmpBindFailed` WS event.
    pub rtmp_bind_error: RwSignal<Option<String>>,
}

impl DashboardStore {
    pub fn new() -> Self {
        Self {
            inpoint_connected: RwSignal::new(false),
            chunk_stats: RwSignal::new(ChunkStats::default()),
            streaming_event: RwSignal::new(None),
            ws_connected: RwSignal::new(false),
            errors: RwSignal::new(Vec::new()),
            action_error: RwSignal::new(None),
            events_list: RwSignal::new(Vec::new()),
            endpoints_list: RwSignal::new(Vec::new()),
            templates_list: RwSignal::new(Vec::new()),
            logs: RwSignal::new(Vec::new()),
            log_component: RwSignal::new("rs_inpoint".to_string()),
            delivery: RwSignal::new(DeliveryState::default()),
            pipeline_state: RwSignal::new(PipelineState::default()),
            server_answered_ms: RwSignal::new(0.0),
            server_silent_secs: RwSignal::new(0),
            selected_event_id: RwSignal::new(None),
            youtube_health: RwSignal::new(None),
            obs_status: RwSignal::new(ObsStatus::default()),
            activity_feed: RwSignal::new(Vec::new()),
            audit_feed: RwSignal::new(Vec::new()),
            endpoint_metrics_history: RwSignal::new(std::collections::HashMap::new()),
            rtmp_stable_secs: RwSignal::new(0),
            disk_pressure: RwSignal::new("ok".to_string()),
            s3_region_standard: RwSignal::new(true),
            ingest_skew_ms: RwSignal::new(0),
            ingest_skew_active: RwSignal::new(false),
            vps_orphan_count: RwSignal::new(0),
            long_stream_warning: RwSignal::new(false),
            rtmp_bind_error: RwSignal::new(None),
        }
    }

    /// Append an error entry, keeping at most 50 errors.
    pub fn push_error(&self, service: String, message: String) {
        self.errors.update(|errors| {
            errors.push(ErrorEntry { service, message });
            if errors.len() > 50 {
                errors.remove(0);
            }
        });
    }
}

// --- Shared "attention"/"red" predicates ---------------------------------
//
// A single source of truth for the two red-alarm conditions the dashboard
// derives in more than one place, so the per-component signals and the
// app-level `AlertGlow` (#73) can never drift apart. Pure functions on plain
// state, so they are unit-testable without a browser.

/// True when any delivery endpoint needs the operator (renders a red node).
///
/// Survivable auto-recovery states (`Buffering`/`Rescue`/`Recovering`) are
/// deliberately NOT attention — they are the calm/blue semaphore.
pub fn any_attention(d: &DeliveryState) -> bool {
    d.endpoints
        .iter()
        .any(|e| e.lifecycle == EndpointLifecycle::Attention)
}

/// True when delivery is ACTIVE (a KNOWN, non-idle/stopping pipeline state)
/// but zero endpoints are running — the audience sees nothing.
///
/// An UNKNOWN (empty) pipeline state is treated as NOT active: a fresh
/// dashboard load carries `PipelineState::default()` (`state == ""`) with an
/// empty delivery until the first WebSocket tick lands (~2 s later), and
/// without the empty-state guard that window would false-alarm on every load
/// (#73 review 🔴 — this also fixes the same latent blink in the
/// `ZeroEndpointBanner`).
pub fn zero_endpoint_alarm(ps: &PipelineState, d: &DeliveryState) -> bool {
    !ps.state.is_empty()
        && ps.state != "idle"
        && ps.state != "stopping"
        && d.endpoints.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_button_ends_what_was_asked_for() {
        let status = |streaming, wanted| ObsStatus {
            connected: true,
            streaming,
            wanted,
            ..Default::default()
        };
        // OBS says only whether it streams.
        assert!(status(true, None).is_asked_for());
        assert!(!status(false, None).is_asked_for());
        // streamer in an outage: asked for, and nothing gets through.
        let outage = status(false, Some(true));
        assert!(outage.is_asked_for());
        assert_eq!(outage.metric(true), "Connecting \u{2026}");
        let ended = status(false, Some(false));
        assert!(!ended.is_asked_for());
        assert_eq!(ended.metric(false), "Connected");
        assert_eq!(status(true, Some(true)).metric(true), "Streaming");
        let gone = ObsStatus::default();
        assert_eq!(gone.metric(true), "RTMP Only");
        assert_eq!(gone.metric(false), "Disconnected");
    }

    fn ep(lifecycle: EndpointLifecycle) -> DeliveryEndpointState {
        DeliveryEndpointState {
            lifecycle,
            ..Default::default()
        }
    }

    #[test]
    fn fresh_load_default_state_is_not_a_zero_endpoint_alarm() {
        // Regression (#73 review 🔴): PipelineState::default().state == "" plus
        // an empty delivery (the state on first paint, before the first WS
        // tick) must NOT fire the alarm — otherwise the glow cries wolf on
        // every dashboard load/reload.
        assert!(!zero_endpoint_alarm(
            &PipelineState::default(),
            &DeliveryState::default()
        ));
    }

    #[test]
    fn active_pipeline_with_no_endpoints_is_a_zero_endpoint_alarm() {
        let ps = PipelineState {
            state: "streaming".to_string(),
            ..Default::default()
        };
        assert!(zero_endpoint_alarm(&ps, &DeliveryState::default()));
    }

    #[test]
    fn idle_or_stopping_is_never_a_zero_endpoint_alarm() {
        for s in ["idle", "stopping"] {
            let ps = PipelineState {
                state: s.to_string(),
                ..Default::default()
            };
            assert!(!zero_endpoint_alarm(&ps, &DeliveryState::default()));
        }
    }

    #[test]
    fn active_pipeline_with_endpoints_is_not_a_zero_endpoint_alarm() {
        let ps = PipelineState {
            state: "streaming".to_string(),
            ..Default::default()
        };
        let d = DeliveryState {
            endpoints: vec![ep(EndpointLifecycle::Live)],
            ..Default::default()
        };
        assert!(!zero_endpoint_alarm(&ps, &d));
    }

    #[test]
    fn any_attention_fires_only_on_attention() {
        let calm = DeliveryState {
            endpoints: vec![ep(EndpointLifecycle::Live), ep(EndpointLifecycle::Rescue)],
            ..Default::default()
        };
        assert!(!any_attention(&calm));

        let red = DeliveryState {
            endpoints: vec![ep(EndpointLifecycle::Live), ep(EndpointLifecycle::Attention)],
            ..Default::default()
        };
        assert!(any_attention(&red));
    }
}
