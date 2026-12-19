//! Typed audit log with fire-and-forget write API.
//!
//! Callers invoke `record()` which pushes into a bounded `mpsc` channel.
//! A dedicated `audit_writer_task` drains the channel, batches INSERTs
//! into `audit_log`, and broadcasts `WsEvent::AuditAppended` to clients.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::SqlitePool;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc};

use crate::models::WsEvent;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Severity {
    Info,
    Warn,
    Error,
    Critical,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    Operator,
    Inpoint,
    Uploader,
    Delivery,
    Vps,
    Ffmpeg,
    S3,
    System,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    EventStarted,
    EventStopped,
    DeliveryStarted,
    DeliveryStopped,
    EndpointAdded,
    EndpointRemoved,
    S3Cleared,
    ConfigChanged,
    RtmpConnected,
    RtmpDisconnected,
    RtmpHandshakeFailed,
    /// The RTMP listener could not BIND its port (e.g. another process holds
    /// 1234). Warn severity, `Source::Inpoint`. Detail carries
    /// `{port, holder, error}`. Durable post-mortem for a silent-ingest window;
    /// pairs with `RtmpBindRecovered`. Surfaced on the dashboard via a red
    /// banner + `WsEvent::RtmpBindFailed` (#106). Edge-triggered (first failure
    /// of a streak only), so it never floods the audit log on the retry loop.
    RtmpBindFailed,
    /// The RTMP listener port became bindable again after an `RtmpBindFailed`
    /// — the conflicting process released the port. Info severity,
    /// `Source::Inpoint`. Detail carries `{port}`. Pairs with `RtmpBindFailed`
    /// (#106).
    RtmpBindRecovered,
    /// Ingest A/V skew crossed the operator threshold — the SOURCE (OBS) is
    /// desynced. Warn severity, `Source::Inpoint` (or `Source::Operator` for
    /// the `Start Delivering` `force:true` override, which re-fires this same
    /// onset action so the operator's deliberate bypass is itself audited).
    /// Detail carries `{skew_ms, threshold_ms, state}`. Outage-alert onset —
    /// see `notify::classify` (#354).
    IngestSkewDetected,
    /// Ingest A/V skew fell back under the operator threshold after having
    /// been `IngestSkewDetected` — the source (OBS) realigned. Info severity,
    /// `Source::Inpoint`. Detail carries `{skew_ms, threshold_ms, state}`.
    /// Outage-alert recovery, pairs with `IngestSkewDetected` — see
    /// `notify::classify` (#354).
    IngestSkewRecovered,
    /// #367: a pipeline stage broke the ABSOLUTE A/V invariant. The stage's
    /// output A/V relation differs from its input relation by more than
    /// `tolerance_ms` (every stage must apply ONE common transform to both
    /// tracks). Unlike the baseline-relative skew guards (#257/#354/#359)
    /// there is no baseline, so an offset present from the first chunk is
    /// caught. Warn severity. `detail.stage` is `"ingest"` (the chunker,
    /// `Source::Inpoint`) or `"push"` (a VPS pusher, `Source::Vps` + the
    /// endpoint alias). Detail carries `{stage, a_rel_ms, v_rel_ms, delta_ms,
    /// tolerance_ms}`. Outage-alert onset — see `notify::classify`.
    AvInvariantViolated,
    /// #367: a latched `AvInvariantViolated` cleared: the relation is back
    /// within tolerance, or a session re-anchor started a new transform.
    /// Info severity. Detail carries `{stage, delta_ms}`. Outage-alert
    /// recovery, pairs with `AvInvariantViolated`.
    AvInvariantRestored,
    VpsCreating,
    VpsReady,
    VpsDeleted,
    VpsUnreachable,
    /// Host-side (#367 review): the delivery health monitor reached the VPS
    /// again after `VpsUnreachable` failures. Info severity. Detail carries
    /// `{recovered_after_failures}`. Outage-alert recovery, pairs with
    /// `VpsUnreachable` (before it the VPS-reachability episode only ended on
    /// a host internet recovery or a delivery boundary).
    VpsReachable,
    /// Host-side (#352): the runtime orphan reaper found a Hetzner VPS labelled
    /// for THIS install (`app=restreamer,client_uuid=<this>`) with no live
    /// `delivery_instances` row — a server that is billing but invisible to the
    /// app (DB row lost to a reset/reinstall, a crash in the create window, or a
    /// forced kill mid-stop). Severity::Warn. Detail JSON:
    /// `{hetzner_id, name, ipv4, age_secs, auto_deleted}`.
    VpsOrphanDetected,
    /// Host-side (#441): Hetzner had no capacity for the delivery VPS in one
    /// location (`412` placement / `resource_unavailable`); the create moves
    /// on to the next configured location. Severity::Warn. Detail JSON:
    /// `{location, error, server_type}`.
    VpsLocationUnavailable,
    /// Host-side (#441): the delivery VPS create failed for good (every
    /// location without capacity, or a permanent Hetzner error). The event
    /// has no VPS. Severity::Error. Detail JSON: `{error, tried, server_type}`.
    VpsCreateFailed,
    /// Host-side (#446): the failed-instance reaper tore down a delivery VPS
    /// whose instance was `failed` with no successful health for the grace
    /// period (the 2.12.2026 event 9396 VPS billed ~3 days this way).
    /// Severity::Warn. Detail: `{hetzner_id, last_health_at, secs_without_health,
    /// delivering_cleared}`. A standalone Discord heads-up, not an outage episode.
    FailedDeliveryTornDown,
    /// Host-side (#446): the failed-instance reaper found the VPS of a
    /// `failed` instance answering its health while the event still
    /// delivers, and re-armed it (status back to `delivering`, health
    /// monitor restarted), so normal monitoring resumes. Severity::Warn.
    /// Detail: `{hetzner_id, last_health_at, secs_without_health}`.
    FailedDeliveryRearmed,
    /// Host-side (#446, owner decision 6.12.2026): the operator stopped the
    /// program in OBS (#408 deliberate stop) and no publisher came back within
    /// `delivery.source_end_auto_stop_secs` (default 30 min), so restreamer
    /// stopped the delivery itself (normal stop path). Severity::Warn.
    /// Detail: `{after_secs, ended_for_secs}`. A standalone Discord heads-up.
    DeliveryAutoStoppedAfterSourceEnd,
    DeliveryInitSent,
    DeliveryInitResponse,
    EndpointStarted,
    EndpointAliveTransition,
    EndpointFfmpegDied,
    EndpointFfmpegRestartFailed,
    /// Rust RTMP pusher (`PusherKind::Rust`) lost its session and is
    /// reconnecting. Distinct from `EndpointFfmpegDied` so the dashboard
    /// can render the correct icon/label for the rust path — operators
    /// looking at the activity feed should immediately see "rust pusher
    /// reconnected" rather than the misleading "ffmpeg died" (#103).
    EndpointRtmpPushDied,
    /// #368: the YouTube BACKUP ingest mirror of an endpoint lost its session
    /// and is reconnecting on its own; the primary push is unaffected.
    /// Deliberately NOT `EndpointRtmpPushDied`: the outage notifier and the CI
    /// push-death gates count only the primary. Severity::Warn. Detail JSON:
    /// {ingest: "youtube_backup", error, backoff_ms, reconnect_count}.
    EndpointBackupPushDied,
    /// VPS-side (#469): the CI fault hook severed one ingest's live push
    /// session (`POST /api/fault/sever_ingest`, the CI event only). The death
    /// that follows is injected: the CI death gate excuses one
    /// `endpoint_rtmp_push_died` row per primary sever. Severity::Warn. Detail
    /// JSON: {alias, ingest, last_pushed_chunk_id, unix_ms}.
    FaultInjected,
    /// VPS-side (#469): the CI fault hook stalled one ingest's live push
    /// session for `stall_ms` (`POST /api/fault/stall_ingest`, the CI event
    /// only): its sends wait, nothing is cut, so no death follows. The gate
    /// uses it to put the YouTube backup past its queue bound (the #467
    /// backup-only gap). Severity::Warn. Detail JSON: {alias, ingest,
    /// stall_ms, last_pushed_chunk_id, unix_ms}.
    FaultStalled,
    /// Host-side (#469): a fault-injection request was relayed to the event's
    /// VPS (`/api/v1/delivery/fault/sever-ingest`, `.../stall-ingest` or the
    /// av-gate session's `/fault`). Detail JSON: {event_id, alias, ingest,
    /// requester, status, fault ("sever" | "stall"), stall_ms}.
    FaultInjectionRequested,
    /// A mutating request arrived from the internet and was allowed because it
    /// carried a valid Cloudflare Access assertion. Detail JSON:
    /// {identity, method, path} — `identity` is the Access `email` claim, so
    /// remote control is attributed to a person for free (#273).
    RemoteControlAction,
    /// Rig-service contract v2 (#463): the service was switched on or off
    /// through `PUT /api/state`. Severity::Info. Detail JSON: {before, after,
    /// remote_addr, user_agent}.
    RigStateChanged,
    S3UploadFailed,
    S3FetchFailed,
    /// Delivery VPS switched an endpoint to the rescue video because the
    /// chunk supply ran dry (upstream outage). Severity::Warn. Detail JSON:
    /// {stalled_at_chunk_id}. Pairs with RescueRecovered.
    RescueActivated,
    /// Delivery VPS exited rescue and resumed live delivery after the chunk
    /// supply recovered. Severity::Info. Detail JSON: {gap_secs} -- how long
    /// the rescue video covered the outage.
    RescueRecovered,
    /// Delivery VPS respawned an endpoint's producer task after it exited
    /// (panic / transient consumer-gone) while the consumer was still alive
    /// and no stop was signalled. The endpoint stays alive (rescue covers the
    /// gap, the new producer resumes from `resume_from_chunk_id`) instead of
    /// tearing down. Severity::Warn. Detail JSON: {resume_from_chunk_id,
    /// respawn}. C3 / #237.
    ProducerRespawned,
    /// Delivery VPS detected an operator-configured rescue URL that is not
    /// a `.flv` (legacy MP4 / MOV / etc). VPS rejected the URL and fell
    /// back to the embedded default rescue blob. Operator must re-upload
    /// via the dashboard to restore the custom rescue.
    /// Severity::Warn. Detail JSON: {"url"}.
    RescueLegacyFormatRejected,
    /// Delivery VPS failed to fetch the operator-configured rescue FLV
    /// from S3 (network error / missing object / 403). VPS fell back to
    /// the embedded default rescue blob for this endpoint's lifetime.
    /// Severity::Warn. Detail JSON: {"url", "error"}.
    RescueCustomFetchFailed,
    /// Disk cache started pre-filling for an event. Emitted on
    /// `DiskCacheFetcher` construction (one per endpoint). Issue #174.
    DiskCachePrefillStarted,
    /// Disk cache window is fully populated for at least one endpoint;
    /// the first push is imminent.
    DiskCachePrefillReady,
    /// Rate-limited summary (1/min): number of chunks evicted by
    /// EvictionTask. Useful for spotting churn.
    DiskCacheChunkEvicted,
    /// DownloadService bandwidth cap reached; sustained S3 latency
    /// expected. Operator may want to investigate Hetzner status.
    DiskCacheDownloadThrottled,
    /// The disk-cache fetcher failed to land a chunk within its stall budget.
    /// The `detail.shape` field (#332) discriminates the two outage classes:
    /// `"bounded_attempts"` -- the bounded S3-retry cap (~3s) was exhausted (a
    /// persistently-erroring S3); `"stall_timeout"` -- the outer stall-timeout
    /// deadline (default 60 s) elapsed, i.e. a wedge >= the cache window.
    /// `detail.timeout_secs` is present ONLY on the `stall_timeout` shape.
    /// Pairs with `DiskCacheReaderRecovered` to bracket the outage window.
    DiskCacheStallTimeout,
    /// Disk write failed (ENOSPC / EIO). Severity::Error.
    DiskCacheWriteFailed,
    /// Reader pushed successfully after a stall; the cache absorbed
    /// the transient. Pair with DiskCacheStallTimeout to bound outage
    /// duration in the audit log.
    DiskCacheReaderRecovered,
    /// Per-endpoint push sample emitted by the consumer_task on chunk push
    /// (`disk_cache_push_sample::emit_push_sample`).
    /// Rate-limited 1/min/endpoint via RateLimiter keyed by
    /// (DiskCachePushSample, endpoint_alias). Carries chunk_supply_lag_ms,
    /// inter_chunk_gap_ms, burst_factor, cumulative_pushed_secs (total media
    /// pushed ≈ stream age, NOT behind-live lag), and delivery_delay_secs
    /// target. Issue #176.
    DiskCachePushSample,
    RestreamerStarted,
    MigrationsApplied,
    /// DB write that drives UI state failed. Emitted when e.g.
    /// `delivering_activated` couldn't be flipped — the backend keeps
    /// running but the dashboard will show stale state until the next
    /// successful poll. Operators watching the audit feed can tell
    /// "dashboard is wrong, backend is right" without paging anyone.
    DbUiFlagStale,
    /// Host (stream.snv) lost internet egress. Emitted by `internet_probe`
    /// when N consecutive HEAD probes to a known stable URL fail.
    /// Operators should distinguish "host LAN/ISP flake" from
    /// "VPS code regression" -- this row is the former. Issue #176.
    HostInternetUnreachable,
    /// Host (stream.snv) recovered internet egress after a previous
    /// `HostInternetUnreachable`. Emitted on first successful probe
    /// after a stretch of failures. Issue #176.
    HostInternetRecovered,
    /// Host-side (#367): the process stopped responding for at least the stall
    /// threshold (5 s) and has now RECOVERED. Emitted by the OS-thread stall
    /// detector (`rs_runtime::stall_detector`) only after the tokio runtime
    /// answers a probe again. `class` tells `runtime_starved` (the runtime
    /// stopped polling while the OS kept running the process) from
    /// `whole_process` (the OS did not run the process at all). Severity::Warn,
    /// Source::System. Detail JSON: {class, trigger, started_at, ended_at,
    /// duration_ms, detector_max_late_ms, detector_total_late_ms,
    /// probe_age_at_detect_ms, baseline {age_ms, resources} (the last healthy,
    /// PRE-stall reading), resources_at_detect (mid-stall for runtime_starved,
    /// right after the freeze for whole_process), resources_at_end, stall_log,
    /// stall_log_error}. The same evidence is in `logs/stall.log`.
    ///
    /// Since #368 the threshold is tiered (`config.stall_detector`): a stall
    /// of 700 ms or more gets this row (`tier: "major"`, or `"severe"` from
    /// 5 s; 500-700 ms stalls stay in stall.log only). Detail adds `runtime`,
    /// `tier` and `held_back_before` (the stalls the rate limit held back
    /// since the previous row: {count, max, total, unit, span_ms}, or null).
    /// At most one row per `audit_min_interval_ms` (10 s); a held-back
    /// aggregate with no later stall to carry it is flushed as its own row
    /// `{aggregate: true, runtime, held_back, stall_log}`.
    ProcessStall,
    /// Inpoint-side (#368): a gap in the frames reaching the ingest. Emitted
    /// by the `MediaReceiver` on the ingest runtime. Severity::Warn,
    /// Source::Inpoint. `kind` is `arrival_gap` (no media frame arrived for
    /// 300 ms or more: {gap_ms, resumed_at_ms, stream_identifier}) or
    /// `source_ts_jump` (the publisher's video timestamps jumped by more than
    /// 1.5 frame intervals, i.e. OBS dropped frames before sending:
    /// {from_ts, to_ts, delta_ms, frame_interval_ms, dropped_frames, at_ms,
    /// stream_identifier}). `*_at_ms` are Unix-epoch ms. Rate-limited per
    /// kind to one row per 10 s; `held_back_before` carries what was held
    /// back since the previous row, and an aggregate the stream did not
    /// carry is flushed as `{kind, aggregate: true, held_back}`.
    IngestFrameGap,
    /// #467: what YouTube gives to a viewer left out, repeated or interrupted
    /// our program, found by its sound (`rs-output-watch`). Severity::Warn,
    /// Source::Delivery, `endpoint` = alias. Detail JSON: {video, at_ms,
    /// kind (`skip`/`repeat`/`pause`), secs, between_secs}.
    OutputJump,
    /// Local chunk-store volume crossed a disk-pressure threshold on the
    /// host (stream.lan). Warn at 80% used, Critical at 90%. Alert-only --
    /// chunks are never dropped (continuity guarantee). Detail JSON:
    /// {used_fraction, used_bytes, total_bytes}.
    LocalDiskPressure,
    /// Per-chunk lifecycle steady-state sample emitted every Nth chunk
    /// per endpoint (default N=30). Carries the 5 inter-stage gaps
    /// (A->B through E->F) + worst-stage label. Severity::Info.
    /// Counter-based sampling owned by LifecycleSampler — NOT routed
    /// through the shared RateLimiter.
    DiskCacheLifecycleSample,
    /// Single chunk where any one stage gap exceeded the breach threshold
    /// (default 4_000ms = 2x chunk_duration). Severity::Warn; per-endpoint
    /// 5s window owned by LifecycleSampler (a separate Instant per
    /// endpoint — NOT the shared 60s RateLimiter).
    DiskCacheLifecycleBreach,
    /// On endpoint death, dump the last 5 chunks' full lifecycle timings
    /// in one row so the operator can pinpoint which stage stalled.
    /// Severity::Warn; never rate-limited.
    EndpointLifecyclePredeath,

    /// Host-side: at VPS "delivering" transition, recomputed fresh live-edge
    /// chunk_id for an is_fast=true endpoint and POSTed it to the VPS.
    /// Detail JSON: {from_chunk_id, to_chunk_id, gap_chunks, alias, instance_id}.
    FastEndpointJumpedToLiveEdge,

    /// VPS-side: replaced an endpoint's start_chunk_id at host request
    /// (handler: POST /api/endpoints/update_start). Detail JSON:
    /// {alias, old_start_chunk_id, new_start_chunk_id}.
    EndpointStartChunkUpdated,

    FastDelayGrown,
    FastDelayShrank,
    /// VPS-side (#437): the operator set a fast endpoint's read-delay target
    /// live (`POST /api/endpoints/fast_delay`). Detail JSON:
    /// `{alias, from_secs, to_secs, requested_secs, by: "operator"}`.
    FastDelaySet,
    FastKeepaliveStarted,
    FastKeepaliveEnded,

    /// VPS-side (#296): a BUFFERED endpoint's delivered cushion fell below its
    /// configured target (after a source gap). Information only since #424:
    /// the push stays at real time, so the cushion does not climb back by
    /// itself. Detail JSON: `{alias, deficit_secs}`. Severity::Warn
    /// (protection is degraded).
    BufferRefillStarted,
    /// VPS-side (#296): the cushion is back at target (or the endpoint
    /// stalled into rescue). Detail JSON: `{alias}`.
    /// Severity::Info.
    BufferRefillEnded,

    /// Host-side (#408): OBS stopped its stream on purpose (obs-websocket
    /// still connected, the output went STOPPING -> STOPPED) and the last
    /// chunk of the source was announced to the VPS. Detail JSON:
    /// `{ended_at_chunk_id}`. Severity::Info. Not an outage.
    SourceStoppedDeliberately,
    /// Host-side (#446): a publisher connected again and the instance row's
    /// deliberate source end (`delivery_instances.source_ended_at`) was
    /// cleared. A trail row only: nothing decides from it. Detail JSON:
    /// `{stopped_at}` (the end it cleared). Severity::Info. No Discord.
    SourceResumed,
    /// VPS-side (#408): the endpoint played the source out to the announced
    /// last chunk, closed its publish, and waits for the source. Detail
    /// JSON: `{ended_at_chunk_id}`. Severity::Info.
    EndpointSourceEnded,
    /// VPS-side (#408): a chunk after the end arrived (OBS published again);
    /// the endpoint opened a fresh publish. Detail JSON: `{chunk_id}`.
    /// Severity::Info.
    EndpointSourceResumed,

    /// Host-side: YT health probe observed `configurationIssues[0].type`
    /// change for an endpoint. Detail JSON:
    /// `{from: Option<String>, to: Option<String>}`. Bounded at most once
    /// per 30 s per endpoint by the surrounding caller.
    YoutubeIssueChanged,
    /// Host-side (#166): FB Graph ingest-health probe observed the mapped
    /// `health` value change for an FB endpoint. Detail JSON:
    /// `{from: Option<String>, to: Option<String>}`. Emitted only on transition
    /// (parity with `YoutubeIssueChanged`), bounded by the surrounding TTL cache.
    FacebookStatusChanged,
    /// Operator successfully completed an OAuth 2.0 Device Code Flow grant
    /// for a YouTube channel. Detail JSON: `{label, channel_id, scopes}`.
    OAuthGranted,

    /// Host-side: the client's S3 bucket rs-delivery binary did not match the
    /// client version; the matching GitHub release asset was downloaded,
    /// sha256-verified and uploaded (public-read) before VPS creation.
    /// Detail JSON: {version, sha256}.
    DeliveryBinaryEnsured,
    /// Host-side CRITICAL: the booted VPS reported a different rs-delivery
    /// version than the client (or none). Delivery start is aborted and the
    /// VPS deleted. Detail JSON: {vps_version, client_version, binary_url}.
    DeliveryBinaryVersionMismatch,
    /// Host-side ERROR (#307): at delivery stop, NEITHER the live VPS HTTP log
    /// fetch NOR the S3 fallback copy (cloud-init uploads rs-delivery.log to
    /// `delivery-logs/<hostname>-<tag>.log` every 15s) yielded a post-mortem log, so
    /// there is no evidence to root-cause why the VPS died. Loud on purpose —
    /// the previous behavior failed silently. Detail JSON:
    /// {instance_name, s3_key, reason}.
    DeliveryLogLost,
    /// Host-side CRITICAL (#278): the configured `s3.region` differs from
    /// the project standard (`fsn1`) -- e.g. a stale per-install
    /// `config.json` carrying a degraded region (nbg1) across an upgrade,
    /// the 2026-06-24 incident. Emitted once at startup, never auto-fixed.
    /// Detail JSON: {"configured_region", "standard_region"}.
    S3RegionNonStandard,
    /// VPS-side (#236): a Rust-pusher endpoint crossed
    /// `DEAD_TARGET_ZERO_BYTE_THRESHOLD` consecutive zero-byte-since-connect
    /// deaths -- the remote session/broadcast is bound-but-dead (e.g. an
    /// expired FB persistent-key `live_video`), not a transient outage.
    /// Emitted once at the threshold transition, never per-retry.
    /// Severity::Error. Detail JSON: {backend, message,
    /// consecutive_zero_byte_deaths, backoff_ms}.
    EndpointDeadTarget,
    /// VPS-side (#353): periodic resource sample (system CPU %, load average,
    /// memory used/total, rs-delivery process RSS, and best-effort disk
    /// used/total) emitted ~1/min by the delivery VPS. Mirrored into the host
    /// `audit_log` so the numbers survive VPS deletion and can back a
    /// data-driven server-type (tier) choice for the next event. Severity::Info.
    /// Detail JSON is `resource_sample::ResourceSample`.
    VpsResourceSample,
    /// #84: a single delivery has been running longer than
    /// `delivery.long_stream_warn_secs` (default 2.5 h) — a heads-up that the
    /// stream may have been left on after the event finished. Emitted ONCE per
    /// delivery by the delivery health monitor (`LongStreamWarner` re-arms when
    /// a new delivery starts). Severity::Warn, Source::Delivery. Detail JSON:
    /// {elapsed_secs, threshold_secs}. Routed to the operator's Discord as a
    /// standalone heads-up (NOT an outage episode) — see `notify::classify`.
    LongStreamWarning,
    /// Host-side (#260): delivery was started for an event whose
    /// `rescue_video_url` is NULL/empty, so a delivery outage would fall back
    /// to the embedded generic default rescue clip
    /// (`resolve_rescue_source` → `Countdown`) instead of a branded Slovak
    /// clip. Warn severity, `Source::Operator`, emitted once at go-live so a
    /// post-mortem shows the event went live on the generic default (the
    /// silent 2026-06-19 event 9316 case). Detail JSON: {event_id, event_name}.
    /// Pairs with the dashboard `NoRescueVideoBanner`.
    NoRescueVideoConfigured,
    /// #357: a YouTube A/V-gate session was created: broadcast inserted and
    /// bound, test event activated, delivery started. Info, `Source::System`.
    /// Written by the session driver once the event start returned (#439:
    /// after the POST's 201). Detail: {session_id, requester, broadcast_id,
    /// stream_id, event_id, event_start_ms}.
    /// Every `AvGateSession*` row carries `session_id`.
    AvGateSessionStarted,
    /// #357: delivery is delivering, the YouTube stream is active and the
    /// broadcast was transitioned to `live`. Info. Detail: {session_id,
    /// broadcast_id}.
    AvGateSessionReady,
    /// #357: the caller asked the session to stop; the cache drain begins.
    /// Info. Detail: {session_id, drain_secs}.
    AvGateSessionStopRequested,
    /// #357: broadcast completed, delivery stopped, event deactivated, zero
    /// Hetzner servers left; waiting for YouTube to process the VOD. Info.
    /// Detail: {session_id, broadcast_id}.
    AvGateSessionProcessing,
    /// #357: YouTube finished processing the VOD. Info. Detail: {session_id,
    /// vod_id}.
    AvGateSessionDone,
    /// #357: the session ended without a VOD. Warn. Detail: {session_id,
    /// reason}. The teardown already ran (or its own failures are in
    /// `reason`).
    AvGateSessionFailed,
    /// #357: the reaper tore a session down on its own: no stop within the
    /// idle timeout (`cause: "idle_timeout"`), a session found unfinished at
    /// boot (`"boot_reconcile"`), or a driver task that died
    /// (`"driver_died"`). Warn. Detail: {session_id, cause}.
    AvGateSessionReaped,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditRow {
    pub severity: Severity,
    pub source: Source,
    pub event_id: Option<i64>,
    pub instance_id: Option<i64>,
    pub endpoint: Option<String>,
    pub action: Action,
    pub detail: Value,
    /// Optional pre-set timestamp (used when mirroring VPS rows to preserve their ts).
    /// `None` means "use current wall clock at INSERT".
    pub ts_override: Option<String>,
}

/// Rate limiter for noisy audit categories. Keyed by (Action, class-string).
/// Emits at most 1 row per minute per key.
pub struct RateLimiter {
    last: dashmap::DashMap<(Action, String), Instant>,
}

impl RateLimiter {
    pub fn new() -> Self {
        Self {
            last: dashmap::DashMap::new(),
        }
    }

    pub fn allow(&self, action: Action, class: &str) -> bool {
        let key = (action, class.to_string());
        let now = Instant::now();
        let mut allow = true;
        self.last
            .entry(key)
            .and_modify(|t| {
                if now.duration_since(*t) < Duration::from_secs(60) {
                    allow = false;
                } else {
                    *t = now;
                }
            })
            .or_insert(now);
        allow
    }
}

impl Default for RateLimiter {
    fn default() -> Self {
        Self::new()
    }
}

/// Push an audit row into the writer channel. Non-blocking.
/// On channel-full: Info rows are dropped; Warn/Error/Critical rows are
/// preserved via an async retry on a spawned task so operator-actionable
/// evidence is never lost under load (the 2026-04-19 post-mortem required
/// `Warn` rows — e.g. `EndpointFfmpegDied` — to be present after the fact).
pub fn record(tx: &mpsc::Sender<AuditRow>, row: AuditRow) {
    match tx.try_send(row.clone()) {
        Ok(()) => {}
        Err(mpsc::error::TrySendError::Full(r))
            if matches!(
                r.severity,
                Severity::Warn | Severity::Error | Severity::Critical
            ) =>
        {
            let tx2 = tx.clone();
            tokio::spawn(async move {
                let _ = tx2.send(r).await;
            });
        }
        Err(_) => { /* drop Info under pressure */ }
    }
}

/// #367: `detail.stage` of an A/V invariant row written by the ingest chunker.
pub const AV_STAGE_INGEST: &str = "ingest";
/// #367: `detail.stage` of an A/V invariant row written by a VPS pusher. The
/// outage notifier scopes push-stage episodes to the live pusher, the
/// endpoint and the delivery (`notify::Scope`), so both sides must use this.
pub const AV_STAGE_PUSH: &str = "push";

/// #367: the ONE audit-row shape of an absolute A/V invariant VIOLATION
/// edge, shared by the ingest chunker (`stage: "ingest"`) and every VPS
/// pusher (`stage: "push"`). Primitives only, so rs-core needs no
/// rs-rtmp-push dependency.
pub fn av_invariant_violated_row(
    stage: &str,
    a_rel_ms: i64,
    v_rel_ms: i64,
    delta_ms: i64,
    tolerance_ms: i64,
) -> (Severity, Action, Value) {
    (
        Severity::Warn,
        Action::AvInvariantViolated,
        serde_json::json!({
            "stage": stage,
            "a_rel_ms": a_rel_ms,
            "v_rel_ms": v_rel_ms,
            "delta_ms": delta_ms,
            "tolerance_ms": tolerance_ms,
        }),
    )
}

/// #367: the audit-row shape of an A/V invariant RESTORED edge (see
/// [`av_invariant_violated_row`]).
pub fn av_invariant_restored_row(stage: &str, delta_ms: i64) -> (Severity, Action, Value) {
    (
        Severity::Info,
        Action::AvInvariantRestored,
        serde_json::json!({ "stage": stage, "delta_ms": delta_ms }),
    )
}

/// Drains the audit channel, INSERTs rows (batched), broadcasts WS events, and
/// — when a Discord outage notifier is configured (#261) — fires an
/// edge-triggered alert on each outage state transition observed in the drained
/// rows. The notifier sees BOTH host-side signals and VPS-side signals mirrored
/// into this same channel, so one dispatcher covers the whole outage.
pub async fn audit_writer_task(
    pool: SqlitePool,
    ws_tx: broadcast::Sender<WsEvent>,
    mut rx: mpsc::Receiver<AuditRow>,
    mut notifier: Option<crate::notify::OutageNotifier>,
) {
    const BATCH_MAX: usize = 32;
    const FLUSH_AFTER: Duration = Duration::from_millis(100);

    let mut buf: Vec<AuditRow> = Vec::with_capacity(BATCH_MAX);
    loop {
        let Some(first) = rx.recv().await else {
            return;
        };
        buf.push(first);

        let deadline = Instant::now() + FLUSH_AFTER;
        while buf.len() < BATCH_MAX {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            match tokio::time::timeout(remaining, rx.recv()).await {
                Ok(Some(r)) => buf.push(r),
                _ => break,
            }
        }

        if let Err(e) = crate::db::audit::insert_batch(&pool, &buf, &ws_tx).await {
            tracing::error!("audit batch insert failed: {e}");
        }
        // Fire outage alerts AFTER the rows are persisted, so a delivered alert
        // always corresponds to an audit row an operator can go back and read.
        if let Some(n) = notifier.as_mut() {
            for row in &buf {
                // #311: only outage-relevant rows need the event-name lookup
                // used to suppress CI E2E-* test events, so the high-volume
                // non-outage rows never touch the DB.
                if !n.is_outage_relevant(row) {
                    continue;
                }
                let event_name = match row.event_id {
                    Some(id) => crate::db::get_streaming_event_by_id(&pool, id)
                        .await
                        .ok()
                        .flatten()
                        .map(|e| e.name),
                    None => None,
                };
                if let Some(alert) = n.observe(row, event_name.as_deref()) {
                    n.spawn_dispatch(alert);
                }
            }
        }
        buf.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn severity_serde_snake_case() {
        assert_eq!(serde_json::to_string(&Severity::Info).unwrap(), r#""info""#);
        assert_eq!(
            serde_json::to_string(&Severity::Critical).unwrap(),
            r#""critical""#
        );
        let back: Severity = serde_json::from_str(r#""warn""#).unwrap();
        assert_eq!(back, Severity::Warn);
    }

    #[test]
    fn source_serde_snake_case() {
        assert_eq!(serde_json::to_string(&Source::Vps).unwrap(), r#""vps""#);
        assert_eq!(
            serde_json::to_string(&Source::Operator).unwrap(),
            r#""operator""#
        );
    }

    #[test]
    fn action_serde_snake_case() {
        assert_eq!(
            serde_json::to_string(&Action::EndpointFfmpegDied).unwrap(),
            r#""endpoint_ffmpeg_died""#
        );
        assert_eq!(
            serde_json::to_string(&Action::RtmpConnected).unwrap(),
            r#""rtmp_connected""#
        );
        // Contract lock for the FB/YT soak gate in ci.yml. The gate queries
        // /api/v1/audit?action=<string> and classifies delivery stalls by these
        // exact action strings: `endpoint_rtmp_push_died` (upstream rotation vs
        // local pusher fault, cf087d59) and `rescue_activated` (source-supply
        // stall the pusher covered with the rescue clip, #282). If a rename
        // changed either serialization, the gate would silently mis-classify and
        // re-introduce the #227 soak fragility -- keep these in sync with ci.yml.
        assert_eq!(
            serde_json::to_string(&Action::EndpointRtmpPushDied).unwrap(),
            r#""endpoint_rtmp_push_died""#
        );
        assert_eq!(
            serde_json::to_string(&Action::RescueActivated).unwrap(),
            r#""rescue_activated""#
        );
        // #368: the backup-ingest death has its OWN string, so the gates that
        // query `endpoint_rtmp_push_died` never count it.
        assert_eq!(
            serde_json::to_string(&Action::EndpointBackupPushDied).unwrap(),
            r#""endpoint_backup_push_died""#
        );
        // #260: the audit panel renders the raw action string (audit_panel.rs),
        // so lock the serialization for the no-rescue-video warning too.
        assert_eq!(
            serde_json::to_string(&Action::NoRescueVideoConfigured).unwrap(),
            r#""no_rescue_video_configured""#
        );
        // #357: the A/V-gate callers (both CI gates) read these from
        // /api/v1/audit?action=…, so their strings are a contract.
        for (action, wire) in [
            (Action::AvGateSessionStarted, "av_gate_session_started"),
            (Action::AvGateSessionReady, "av_gate_session_ready"),
            (
                Action::AvGateSessionStopRequested,
                "av_gate_session_stop_requested",
            ),
            (
                Action::AvGateSessionProcessing,
                "av_gate_session_processing",
            ),
            (Action::AvGateSessionDone, "av_gate_session_done"),
            (Action::AvGateSessionFailed, "av_gate_session_failed"),
            (Action::AvGateSessionReaped, "av_gate_session_reaped"),
            // #469: the CI death gate reads `fault_injected` rows.
            (Action::FaultInjected, "fault_injected"),
            (Action::FaultStalled, "fault_stalled"),
            (Action::FaultInjectionRequested, "fault_injection_requested"),
        ] {
            assert_eq!(
                serde_json::to_string(&action).unwrap(),
                format!("\"{wire}\"")
            );
        }
    }

    #[test]
    fn rate_limiter_allows_first_and_blocks_within_minute() {
        let rl = RateLimiter::new();
        assert!(rl.allow(Action::S3UploadFailed, "timeout"));
        assert!(!rl.allow(Action::S3UploadFailed, "timeout"));
        assert!(rl.allow(Action::S3UploadFailed, "404"));
    }

    #[tokio::test]
    async fn record_try_send_drops_info_on_full_channel() {
        let (tx, mut rx) = mpsc::channel::<AuditRow>(1);
        let row = AuditRow {
            severity: Severity::Info,
            source: Source::System,
            event_id: None,
            instance_id: None,
            endpoint: None,
            action: Action::RestreamerStarted,
            detail: serde_json::json!({}),
            ts_override: None,
        };
        record(&tx, row.clone());
        record(&tx, row.clone());
        drop(tx);
        let mut count = 0;
        while rx.recv().await.is_some() {
            count += 1;
        }
        assert_eq!(count, 1, "second Info row should have been dropped");
    }

    #[test]
    fn rate_limiter_keys_disk_cache_push_sample_per_endpoint() {
        let rl = RateLimiter::new();
        assert!(rl.allow(Action::DiskCachePushSample, "FB-NewLevel"));
        assert!(!rl.allow(Action::DiskCachePushSample, "FB-NewLevel"));
        // Different endpoint key -> separate slot, must allow.
        assert!(rl.allow(Action::DiskCachePushSample, "YT NLCH 4K"));
        assert!(!rl.allow(Action::DiskCachePushSample, "YT NLCH 4K"));
    }

    #[test]
    fn action_disk_cache_lifecycle_sample_serdes() {
        assert_eq!(
            serde_json::to_string(&Action::DiskCacheLifecycleSample).unwrap(),
            r#""disk_cache_lifecycle_sample""#
        );
        let back: Action = serde_json::from_str(r#""disk_cache_lifecycle_sample""#).unwrap();
        assert_eq!(back, Action::DiskCacheLifecycleSample);
    }

    #[test]
    fn action_disk_cache_lifecycle_breach_serdes() {
        assert_eq!(
            serde_json::to_string(&Action::DiskCacheLifecycleBreach).unwrap(),
            r#""disk_cache_lifecycle_breach""#
        );
        let back: Action = serde_json::from_str(r#""disk_cache_lifecycle_breach""#).unwrap();
        assert_eq!(back, Action::DiskCacheLifecycleBreach);
    }

    #[test]
    fn action_endpoint_lifecycle_predeath_serdes() {
        assert_eq!(
            serde_json::to_string(&Action::EndpointLifecyclePredeath).unwrap(),
            r#""endpoint_lifecycle_predeath""#
        );
        let back: Action = serde_json::from_str(r#""endpoint_lifecycle_predeath""#).unwrap();
        assert_eq!(back, Action::EndpointLifecyclePredeath);
    }

    #[test]
    fn action_fast_delay_grown_serdes() {
        let a = Action::FastDelayGrown;
        let s = serde_json::to_string(&a).unwrap();
        assert_eq!(s, "\"fast_delay_grown\"");
        assert_eq!(serde_json::from_str::<Action>(&s).unwrap(), a);
    }

    #[test]
    fn action_fast_delay_set_serdes() {
        let a = Action::FastDelaySet;
        let s = serde_json::to_string(&a).unwrap();
        assert_eq!(s, "\"fast_delay_set\"");
        assert_eq!(serde_json::from_str::<Action>(&s).unwrap(), a);
    }

    #[test]
    fn action_fast_delay_shrank_serdes() {
        let a = Action::FastDelayShrank;
        let s = serde_json::to_string(&a).unwrap();
        assert_eq!(s, "\"fast_delay_shrank\"");
        assert_eq!(serde_json::from_str::<Action>(&s).unwrap(), a);
    }

    #[test]
    fn action_buffer_refill_started_serdes() {
        let a = Action::BufferRefillStarted;
        let s = serde_json::to_string(&a).unwrap();
        assert_eq!(s, "\"buffer_refill_started\"");
        assert_eq!(serde_json::from_str::<Action>(&s).unwrap(), a);
    }

    #[test]
    fn action_buffer_refill_ended_serdes() {
        let a = Action::BufferRefillEnded;
        let s = serde_json::to_string(&a).unwrap();
        assert_eq!(s, "\"buffer_refill_ended\"");
        assert_eq!(serde_json::from_str::<Action>(&s).unwrap(), a);
    }

    #[test]
    fn action_vps_resource_sample_serdes() {
        // #353: the host mirror (`mirror_vps_audit`) STRICT-parses the action
        // string, so the VPS-emitted `vps_resource_sample` row must round-trip
        // to this exact variant or the sample never lands in `audit_log`.
        let a = Action::VpsResourceSample;
        let s = serde_json::to_string(&a).unwrap();
        assert_eq!(s, "\"vps_resource_sample\"");
        assert_eq!(serde_json::from_str::<Action>(&s).unwrap(), a);
    }

    #[test]
    fn action_fast_keepalive_started_serdes() {
        let a = Action::FastKeepaliveStarted;
        let s = serde_json::to_string(&a).unwrap();
        assert_eq!(s, "\"fast_keepalive_started\"");
        assert_eq!(serde_json::from_str::<Action>(&s).unwrap(), a);
    }

    #[test]
    fn action_fast_keepalive_ended_serdes() {
        let a = Action::FastKeepaliveEnded;
        let s = serde_json::to_string(&a).unwrap();
        assert_eq!(s, "\"fast_keepalive_ended\"");
        assert_eq!(serde_json::from_str::<Action>(&s).unwrap(), a);
    }

    #[test]
    fn action_delivery_binary_ensured_serdes() {
        let a = Action::DeliveryBinaryEnsured;
        let s = serde_json::to_string(&a).unwrap();
        assert_eq!(s, "\"delivery_binary_ensured\"");
        assert_eq!(serde_json::from_str::<Action>(&s).unwrap(), a);
    }

    #[test]
    fn action_delivery_binary_version_mismatch_serdes() {
        let a = Action::DeliveryBinaryVersionMismatch;
        let s = serde_json::to_string(&a).unwrap();
        assert_eq!(s, "\"delivery_binary_version_mismatch\"");
        assert_eq!(serde_json::from_str::<Action>(&s).unwrap(), a);
    }

    #[test]
    fn action_delivery_log_lost_serdes() {
        let a = Action::DeliveryLogLost;
        let s = serde_json::to_string(&a).unwrap();
        assert_eq!(s, "\"delivery_log_lost\"");
        assert_eq!(serde_json::from_str::<Action>(&s).unwrap(), a);
    }

    #[test]
    fn action_vps_reachable_serdes() {
        let a = Action::VpsReachable;
        let s = serde_json::to_string(&a).unwrap();
        assert_eq!(s, "\"vps_reachable\"");
        assert_eq!(serde_json::from_str::<Action>(&s).unwrap(), a);
    }

    #[test]
    fn action_process_stall_serdes() {
        let a = Action::ProcessStall;
        let s = serde_json::to_string(&a).unwrap();
        assert_eq!(s, "\"process_stall\"");
        assert_eq!(serde_json::from_str::<Action>(&s).unwrap(), a);
    }

    #[test]
    fn action_ingest_frame_gap_serdes() {
        let a = Action::IngestFrameGap;
        let s = serde_json::to_string(&a).unwrap();
        assert_eq!(s, "\"ingest_frame_gap\"");
        assert_eq!(serde_json::from_str::<Action>(&s).unwrap(), a);
    }

    #[test]
    fn action_output_jump_serdes() {
        let a = Action::OutputJump;
        let s = serde_json::to_string(&a).unwrap();
        assert_eq!(s, "\"output_jump\"");
        assert_eq!(serde_json::from_str::<Action>(&s).unwrap(), a);
    }

    #[test]
    fn action_av_invariant_serdes() {
        // #367: the VPS emits these into its audit ring and the host mirror
        // (`delivery_audit_mirror`) STRICT-parses the action string, so both
        // must round-trip exactly or a push-side violation never lands in
        // `audit_log` (and never reaches Discord).
        for (a, s) in [
            (Action::AvInvariantViolated, "\"av_invariant_violated\""),
            (Action::AvInvariantRestored, "\"av_invariant_restored\""),
        ] {
            assert_eq!(serde_json::to_string(&a).unwrap(), s);
            assert_eq!(serde_json::from_str::<Action>(s).unwrap(), a);
        }
    }

    #[test]
    fn source_end_actions_serdes() {
        for (a, s) in [
            (
                Action::SourceStoppedDeliberately,
                "\"source_stopped_deliberately\"",
            ),
            (Action::SourceResumed, "\"source_resumed\""),
            (Action::EndpointSourceEnded, "\"endpoint_source_ended\""),
            (Action::EndpointSourceResumed, "\"endpoint_source_resumed\""),
        ] {
            assert_eq!(serde_json::to_string(&a).unwrap(), s);
            assert_eq!(serde_json::from_str::<Action>(s).unwrap(), a);
        }
    }

    #[test]
    fn av_invariant_rows_have_one_shape_for_both_stages() {
        let (severity, action, detail) = av_invariant_violated_row("push", 3_300, 4_000, -700, 50);
        assert_eq!(severity, Severity::Warn);
        assert_eq!(action, Action::AvInvariantViolated);
        assert_eq!(
            detail,
            serde_json::json!({
                "stage": "push",
                "a_rel_ms": 3_300,
                "v_rel_ms": 4_000,
                "delta_ms": -700,
                "tolerance_ms": 50,
            })
        );
        let (severity, action, detail) = av_invariant_restored_row("ingest", 3);
        assert_eq!(severity, Severity::Info);
        assert_eq!(action, Action::AvInvariantRestored);
        assert_eq!(
            detail,
            serde_json::json!({ "stage": "ingest", "delta_ms": 3 })
        );
    }
}
