//! YouTube backup ingest mirror (#368).
//!
//! YouTube documents a BACKUP ingest per stream (`backupIngestionAddress`,
//! the same key) that is fed IN PARALLEL with the primary. When the primary
//! session drops, YouTube rolls viewers over to the backup instead of
//! showing a gap. Owner decision 2026-10-16 (#368): an occasional ~3 s gap
//! when one YouTube ingest session drops is not an acceptable baseline, so
//! every YouTube endpoint streams to its backup too.
//!
//! - [`TeePusher`] is the `Pushable` every rust-push path uses. It forwards to
//!   the primary `RtmpPusher` and, for a YouTube endpoint, offers each FLV
//!   payload to a [`BackupMirror`] without ever waiting for it.
//! - [`BackupMirror`] owns its OWN pusher to the backup URL, its own backoff
//!   and reconnect, in its own task, fed through a bounded queue of
//!   [`BACKUP_QUEUE_CHUNKS`] whole chunks. A full queue drops its STALE
//!   chunks and queues the new one (#437: the backup catches up instead of
//!   staying full; chunks start on keyframes, so it skips whole chunks, never
//!   a partial one) and counts them. A slow, hung or dead backup can therefore
//!   never delay or fail the primary.
//! - #467: the backup keeps the primary's wire mapping through all of that.
//!   A dropped chunk keeps its place in the queue as its timeline skeleton,
//!   and the mirror maps it without sending it (`skip_flv_bytes`); a failed
//!   backup push maps the rest of its chunk (`skip_unsent`). So the backup
//!   maps every offered chunk in order, like the primary, and puts each chunk
//!   it sends at the primary's wire ts. Only a SHARED gap (the consumer
//!   skipped ids) starts a new mapping, on both pushers at the same chunk
//!   and from the same base.
//! - A backup death writes its own `EndpointBackupPushDied` audit row, never
//!   `EndpointRtmpPushDied`: the outage notifier and the CI death gates count
//!   only the primary.
//! - [`build_endpoint_pusher`] is the ONE place a live or rescue pusher is
//!   built, so the live chunks, the keepalive freeze and the rescue clip all
//!   reach the backup as well.
//!
//! - The live consumer keeps the backup ONE chunk ahead of the primary
//!   ([`feed_backup_ahead`]): while the primary reconnects and re-sends a
//!   failed chunk, the backup already holds the next one.
//!
//! Limit: one VPS feeds both ingests, so this covers a YouTube-side session
//! close, not a VPS loss. The backup is still fed at the primary's cadence
//! plus one chunk: a primary stuck in a long write timeout starves the backup
//! after that chunk.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

use rs_ffmpeg::ServiceType;
use rs_rtmp_push::{PushError, PusherConfig, RtmpPusher, SharedPacingClock};
use tokio::sync::{Notify, mpsc};
use tokio::time::Instant;

use crate::audit_ring::{AuditRing, RingRowParts};
use crate::chunk_push_log::{Ingest, chunk_push_line};
use crate::endpoint_rtmp_url::{build_backup_rtmp_url, build_rtmp_url};
use crate::endpoint_stats::Stats;
use crate::endpoint_task::PrefetchedChunk;
use crate::ingest_rest::IngestRest;
use crate::pushable::{ChunkContinuity, Pushable};

/// Whole chunks (~2 s each) the backup may lag behind before the tee drops
/// new ones: ~8 s, enough to ride out the backup's own fast reconnect.
pub const BACKUP_QUEUE_CHUNKS: usize = 4;

/// One backup chunk push may take at most this long (the primary's
/// `WRITE_TIMEOUT_SECS`); a hung backup session is then reconnected.
pub(crate) const BACKUP_WRITE_TIMEOUT: Duration =
    Duration::from_secs(crate::endpoint_task::WRITE_TIMEOUT_SECS);

/// The pusher every rust-push path uses: the primary plus, for YouTube, the
/// backup mirror.
pub(crate) type EndpointPusher = TeePusher<RtmpPusher>;

/// Everything needed to build one endpoint's pusher.
#[derive(Clone)]
pub struct PushTarget {
    pub alias: String,
    pub service_type: ServiceType,
    pub stream_key: String,
    /// Mirror to the service's backup ingest when it has one (YouTube).
    pub backup_ingest: bool,
    pub audit_ring: Option<Arc<AuditRing>>,
}

impl PushTarget {
    /// The target of endpoint `ep_cfg` (whose service type the caller parsed
    /// once); its `youtube_backup_ingest` switch decides the backup.
    pub fn for_endpoint(
        ep_cfg: &crate::api::EndpointConfig,
        service_type: ServiceType,
        audit_ring: Option<Arc<AuditRing>>,
    ) -> Self {
        Self {
            alias: ep_cfg.alias.clone(),
            service_type,
            stream_key: ep_cfg.stream_key.clone(),
            backup_ingest: ep_cfg.youtube_backup_ingest,
            audit_ring,
        }
    }
}

/// The backup URL this target streams to, if any: only with
/// `backup_ingest` and only for a service that has a backup ingest.
pub fn backup_url_for(target: &PushTarget) -> Option<String> {
    if !target.backup_ingest {
        return None;
    }
    build_backup_rtmp_url(target.service_type, &target.stream_key)
}

/// #467: the backup carries chunk `chunk_id` for the primary that just
/// failed on it: it is connected (its last push succeeded) and in step,
/// i.e. it already pushed the chunk before (it is on `chunk_id` now or done
/// with it). A backup further behind, or down, does not: the primary then
/// re-sends the chunk itself (#368).
pub(crate) fn backup_carries(connected: bool, last_pushed: Option<i64>, chunk_id: i64) -> bool {
    connected && last_pushed.is_some_and(|id| id >= chunk_id.saturating_sub(1))
}

/// #467: the pusher configuration of an endpoint's pusher; `mirrored` = it
/// has a twin on the other YouTube ingest (the primary of a mirrored
/// endpoint, or its backup).
pub(crate) fn pusher_config(mirrored: bool) -> PusherConfig {
    PusherConfig {
        keep_mapping_on_reconnect: mirrored,
        ..PusherConfig::default()
    }
}

/// The primary and (for a YouTube target) backup `RtmpPusher` of `target`,
/// with the endpoint's #469 fault hooks installed when it has them.
fn endpoint_pushers(
    target: &PushTarget,
    faults: Option<&crate::ingest_fault::IngestFaults>,
) -> (RtmpPusher, Option<RtmpPusher>) {
    let backup_url = backup_url_for(target);
    // #467: the two pushers of a mirrored endpoint keep their wire mapping
    // across a reconnect, so they stay in step with each other.
    let mut primary = RtmpPusher::new(
        build_rtmp_url(target.service_type, &target.stream_key),
        pusher_config(backup_url.is_some()),
    );
    let mut backup = backup_url.map(|url| RtmpPusher::new(url, pusher_config(true)));
    // #467: and they pace those wire ts on ONE clock. Each anchored after
    // its own connect, so a backup that connected later had every chunk due
    // later by that much, and idled it out after each queue drop.
    if let Some(backup) = backup.as_mut() {
        let clock = SharedPacingClock::default();
        primary.share_pacing_clock(clock.clone());
        backup.share_pacing_clock(clock);
    }
    if let Some(faults) = faults {
        primary.set_fault_hook(faults.hook(Ingest::Primary).clone());
        if let Some(backup) = backup.as_mut() {
            backup.set_fault_hook(faults.hook(Ingest::Backup).clone());
        }
    }
    (primary, backup)
}

/// THE one place a live or rescue pusher is built (#368): the primary to the
/// endpoint URL, plus the backup mirror for a YouTube target. The mirror's
/// state is published in the endpoint stats (`/api/status` `backup_ingest`).
/// Nothing connects here: both pushers dial on their first chunk. An
/// endpoint of the host's CI event gets its fault hooks (#469).
pub(crate) async fn build_endpoint_pusher(target: &PushTarget, stats: &Stats) -> EndpointPusher {
    let faults = stats.lock().await.ingest_faults.clone();
    let (primary, backup) = endpoint_pushers(target, faults.as_deref());
    let backup = backup.map(|pusher| {
        tracing::info!(alias = %target.alias, "YouTube backup ingest mirror configured (#368)");
        BackupMirror::spawn(pusher, target.alias.clone(), target.audit_ring.clone())
    });
    stats.lock().await.backup_ingest = backup.as_ref().map(BackupMirror::state);
    TeePusher::new(primary, backup)
}

/// What `/api/status` shows about an endpoint's backup ingest.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct BackupIngestStatus {
    /// The last backup push succeeded (false before the first one and after
    /// a backup death).
    pub connected: bool,
    pub reconnect_count: u32,
    pub chunks_pushed: u64,
    /// Whole chunks the tee dropped because the backup queue was full.
    pub dropped_chunks: u64,
    pub last_error: Option<String>,
    /// #424: the S3 chunk id of the backup's last successful push (`None`
    /// before one, or when it pushed only clip segments).
    pub last_chunk_id: Option<i64>,
}

/// Live state of one backup mirror, shared by the tee (drops), the mirror
/// task (pushes, deaths) and the endpoint stats.
#[derive(Debug)]
pub struct BackupMirrorState {
    connected: AtomicBool,
    reconnect_count: AtomicU32,
    chunks_pushed: AtomicU64,
    dropped_chunks: AtomicU64,
    last_error: std::sync::Mutex<Option<String>>,
    /// `NO_CHUNK_ID` until a labelled chunk was pushed.
    last_chunk_id: AtomicI64,
    /// #476: the primary delivered its last chunk itself (it is not down,
    /// not resting), so a dead backup may rest.
    primary_carries: AtomicBool,
}

/// `BackupMirrorState::last_chunk_id` before any labelled chunk.
const NO_CHUNK_ID: i64 = i64::MIN;

impl Default for BackupMirrorState {
    fn default() -> Self {
        Self {
            connected: AtomicBool::new(false),
            reconnect_count: AtomicU32::new(0),
            chunks_pushed: AtomicU64::new(0),
            dropped_chunks: AtomicU64::new(0),
            last_error: std::sync::Mutex::new(None),
            last_chunk_id: AtomicI64::new(NO_CHUNK_ID),
            primary_carries: AtomicBool::new(false),
        }
    }
}

impl BackupMirrorState {
    pub(crate) fn note_pushed(&self, reconnect_count: u32, chunk_id: Option<i64>) {
        if let Some(id) = chunk_id {
            self.last_chunk_id.store(id, Ordering::Relaxed);
        }
        self.connected.store(true, Ordering::Relaxed);
        self.reconnect_count
            .store(reconnect_count, Ordering::Relaxed);
        self.chunks_pushed.fetch_add(1, Ordering::Relaxed);
    }

    fn note_died(&self, error: &str, reconnect_count: u32) {
        self.connected.store(false, Ordering::Relaxed);
        self.reconnect_count
            .store(reconnect_count, Ordering::Relaxed);
        *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = Some(error.to_string());
    }

    fn note_dropped(&self, chunks: usize) {
        self.dropped_chunks
            .fetch_add(chunks as u64, Ordering::Relaxed);
    }

    /// #476: whether the primary delivers.
    fn set_primary_carries(&self, carries: bool) {
        self.primary_carries.store(carries, Ordering::Relaxed);
    }

    fn primary_carries(&self) -> bool {
        self.primary_carries.load(Ordering::Relaxed)
    }

    fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Relaxed)
    }

    fn note_stopped(&self) {
        self.connected.store(false, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> BackupIngestStatus {
        BackupIngestStatus {
            connected: self.connected.load(Ordering::Relaxed),
            reconnect_count: self.reconnect_count.load(Ordering::Relaxed),
            chunks_pushed: self.chunks_pushed.load(Ordering::Relaxed),
            dropped_chunks: self.dropped_chunks.load(Ordering::Relaxed),
            last_error: self
                .last_error
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
            last_chunk_id: Some(self.last_chunk_id.load(Ordering::Relaxed))
                .filter(|id| *id != NO_CHUNK_ID),
        }
    }
}

/// The backup's reconnect policy: the primary's own `reconnect_delay_ms`
/// (fast first reconnect after a healthy minute, short retry after it),
/// over the backup's own error streak and session health.
#[derive(Debug, Default)]
struct MirrorBackoff {
    consecutive_errors: u32,
    healthy_since: Option<Instant>,
    follows_fast_retry: bool,
}

impl MirrorBackoff {
    fn on_ok(&mut self, now: Instant) {
        self.consecutive_errors = 0;
        self.follows_fast_retry = false;
        self.healthy_since.get_or_insert(now);
    }

    /// The delay before the backup reconnects, `None` = stop (LocalCancel).
    fn on_error(&mut self, err: &PushError, now: Instant) -> Option<u64> {
        self.consecutive_errors = self.consecutive_errors.saturating_add(1);
        let healthy_ms = self.healthy_since.take().map_or(0, |since| {
            now.saturating_duration_since(since).as_millis() as u64
        });
        let delay = rs_rtmp_push::reconnect_delay_ms(
            err,
            self.consecutive_errors,
            healthy_ms,
            self.follows_fast_retry,
        )?;
        self.follows_fast_retry = delay == 0;
        Some(delay)
    }
}

/// The audit row of a backup push death. Its own action, so neither the
/// outage notifier nor the CI death gates count it as an endpoint death.
/// #449: `chunk` names the chunk the backup was pushing and its wire span,
/// like the primary's `endpoint_rtmp_push_died`.
fn backup_died_row(
    alias: &str,
    error: &str,
    backoff_ms: u64,
    reconnect_count: u32,
    chunk: crate::endpoint_audit::DeathChunk,
) -> RingRowParts {
    let mut detail = serde_json::json!({
        "ingest": "youtube_backup",
        "error": error,
        "backoff_ms": backoff_ms,
        "reconnect_count": reconnect_count,
    });
    chunk.insert_into(&mut detail);
    RingRowParts {
        severity: rs_core::audit::Severity::Warn,
        source: rs_core::audit::Source::Vps,
        endpoint: Some(alias.to_string()),
        action: rs_core::audit::Action::EndpointBackupPushDied,
        detail,
    }
}

/// The backup task: pushes every queued chunk to the backup ingest, with its
/// own reconnect and backoff. Runs until the queue closes or it is aborted.
async fn run_mirror<P: Pushable>(
    mut pusher: P,
    queue: Arc<MirrorQueue>,
    state: Arc<BackupMirrorState>,
    alias: String,
    audit_ring: Option<Arc<AuditRing>>,
) {
    let mut backoff = MirrorBackoff::default();
    // #437: a chunk-id gap is a new mapping, never a pause. #467: the queue
    // hands over every offered chunk (a dropped one as its skeleton), so the
    // only gaps left here are the consumer's own, the ones where the tee
    // starts a new primary mapping too.
    let mut continuity = ChunkContinuity::default();
    let mut rest = IngestRest::default();
    while let Some(Queued {
        chunk_id,
        data,
        skipped,
    }) = queue.recv().await
    {
        if continuity.is_gap(chunk_id) {
            pusher.begin_new_mapping();
        }
        if skipped {
            // #467: the backup fell too far behind to send this chunk; its
            // timeline still moves the mapping, as the primary's push did.
            pusher.skip_flv_bytes(&data);
            continue;
        }
        if rest.holds(Instant::now(), state.primary_carries()) {
            // #476: the primary carries this chunk; it moves the mapping.
            pusher.skip_flv_bytes(&data);
            continue;
        }
        let start_unix_ms = crate::endpoint_stats::unix_ms_now();
        let result = tokio::time::timeout(BACKUP_WRITE_TIMEOUT, pusher.push_flv_bytes(&data)).await;
        // Drain the backup pusher's A/V invariant edges (it queues them until
        // taken). They are not audited: the endpoint's push-stage invariant
        // episode belongs to the primary (outage-notifier keying).
        let _ = pusher.take_av_invariant_events();
        // #449: one line per new backup session, with its ingest address.
        if let Some(line) = crate::chunk_push_log::session_connected_line(
            &alias,
            Ingest::Backup,
            pusher.take_connected_peer(),
        ) {
            tracing::info!(target: "chunk_push", "{line}");
        }
        let err = match result {
            Ok(Ok(())) => {
                backoff.on_ok(Instant::now());
                state.note_pushed(pusher.reconnect_count(), chunk_id);
                // #424: which chunk the backup pushed when, at which wire ts.
                if let Some(line) = chunk_push_line(
                    &alias,
                    Ingest::Backup,
                    chunk_id,
                    pusher.last_wire_span(),
                    start_unix_ms,
                    crate::endpoint_stats::unix_ms_now(),
                ) {
                    tracing::info!(target: "chunk_push", "{line}");
                }
                continue;
            }
            Ok(Err(e)) => e,
            Err(_elapsed) => PushError::Timeout,
        };
        // #449: read the span the dead push sent BEFORE close().
        let chunk = crate::endpoint_audit::DeathChunk {
            chunk_id,
            wire_span: pusher.attempt_wire_span(),
            peer_addr: pusher.peer_addr(),
        };
        // #467: the primary sent the whole chunk; the backup's mapping takes
        // the part this push did not get out, so a later new mapping starts
        // from the same base on both ingests.
        pusher.skip_unsent(&data);
        pusher.close().await;
        let Some(delay_ms) = backoff.on_error(&err, Instant::now()) else {
            break;
        };
        let error = err.to_string();
        let reconnect_count = pusher.reconnect_count();
        // #476: only a session that was on air leaves YouTube a hole, and
        // only a primary that delivers right now gives time to rest.
        if state.is_connected() && state.primary_carries() {
            rest.begin(Instant::now());
        }
        state.note_died(&error, reconnect_count);
        tracing::warn!(
            alias = %alias,
            error = %error,
            backoff_ms = delay_ms,
            "backup ingest push died; the primary is unaffected (#368)"
        );
        if let Some(ring) = &audit_ring {
            ring.push_parts(backup_died_row(
                &alias,
                &error,
                delay_ms,
                reconnect_count,
                chunk,
            ));
        }
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
    }
    queue.close();
    pusher.close().await;
    state.note_stopped();
}

/// One offered backup payload: the bytes plus, for a live chunk, its S3 id
/// (`None` for a rescue / warmup clip segment).
struct MirrorChunk {
    chunk_id: Option<i64>,
    data: Arc<[u8]>,
}

/// One entry of the backup queue: a chunk to push, or (#467, `skipped`) the
/// timeline skeleton of a stale chunk the full queue dropped, which the
/// mirror maps without sending.
struct Queued {
    chunk_id: Option<i64>,
    data: Arc<[u8]>,
    skipped: bool,
}

/// #467: when [`BACKUP_QUEUE_CHUNKS`] full chunks wait, the backup is that far
/// behind: replace each of them, in place, by its timeline skeleton (a few
/// KB instead of MB) and return how many. Their order stays, so the mirror
/// still maps their timeline. Skeletons never count against the bound; they
/// only pile up while the mirror is blocked (a write timeout, its backoff).
fn skip_stale_when_full(entries: &mut VecDeque<Queued>) -> usize {
    let full = entries.iter().filter(|e| !e.skipped).count();
    if full < BACKUP_QUEUE_CHUNKS {
        return 0;
    }
    for entry in entries.iter_mut().filter(|e| !e.skipped) {
        entry.data = Arc::from(rs_rtmp_push::timeline_skeleton(&entry.data));
        entry.skipped = true;
    }
    full
}

/// What `MirrorQueue::offer` did with a chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Offered {
    Queued,
    /// The queue was full: its `n` stale chunks were dropped (#467: only
    /// their timeline skeletons stay), the new one is queued (the backup is
    /// behind and catches up).
    DroppedStale(usize),
    /// The mirror task ended (the backup gave up): the chunk is dropped.
    Closed,
}

/// #437: the bounded queue of whole chunks between the tee and the mirror
/// task. Full means the backup is `BACKUP_QUEUE_CHUNKS` chunks behind: the
/// queued chunks are STALE, so they are dropped and the new one is queued.
/// The backup then jumps to the current chunk once and follows again. Before
/// #437 a full queue dropped the NEW chunk and kept the stale ones, so a
/// backup that fell behind stayed full and skipped a chunk every few chunks
/// for good (PP live 25.11.2026). #467: a dropped chunk keeps its place as
/// its timeline skeleton, so the jump goes forward on the backup's UNCHANGED
/// mapping, to the primary's wire ts. Before #467 the jump was a new mapping
/// of the backup's own, which put it apart from the primary for good.
struct MirrorQueue {
    chunks: std::sync::Mutex<VecDeque<Queued>>,
    ready: Notify,
    /// The mirror task ended: every later offer is dropped.
    closed: AtomicBool,
}

impl MirrorQueue {
    fn new() -> Self {
        Self {
            chunks: std::sync::Mutex::new(VecDeque::with_capacity(BACKUP_QUEUE_CHUNKS)),
            ready: Notify::new(),
            closed: AtomicBool::new(false),
        }
    }

    /// Queue `chunk`, never waiting.
    fn offer(&self, chunk: MirrorChunk) -> Offered {
        if self.closed.load(Ordering::Acquire) {
            return Offered::Closed;
        }
        let stale = {
            let mut chunks = self.chunks.lock().unwrap_or_else(|e| e.into_inner());
            let stale = skip_stale_when_full(&mut chunks);
            chunks.push_back(Queued {
                chunk_id: chunk.chunk_id,
                data: chunk.data,
                skipped: false,
            });
            stale
        };
        self.ready.notify_one();
        match stale {
            0 => Offered::Queued,
            n => Offered::DroppedStale(n),
        }
    }

    /// The next queued entry, waiting for one; `None` once closed.
    async fn recv(&self) -> Option<Queued> {
        loop {
            if self.closed.load(Ordering::Acquire) {
                return None;
            }
            let next = self
                .chunks
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .pop_front();
            if let Some(chunk) = next {
                return Some(chunk);
            }
            // `notify_one` stores a permit when nobody waits yet, so an
            // offer between the check above and this await is not lost.
            self.ready.notified().await;
        }
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.ready.notify_one();
    }
}

/// One endpoint's backup ingest: a task with its own pusher, fed through a
/// bounded queue the tee never waits on.
pub(crate) struct BackupMirror {
    queue: Arc<MirrorQueue>,
    state: Arc<BackupMirrorState>,
    task: Option<tokio::task::JoinHandle<()>>,
    /// The endpoint, for the queue-drop line the CI stall check reads (#469).
    alias: String,
}

impl BackupMirror {
    pub(crate) fn spawn<P: Pushable + Send + 'static>(
        pusher: P,
        alias: String,
        audit_ring: Option<Arc<AuditRing>>,
    ) -> Self {
        let queue = Arc::new(MirrorQueue::new());
        let state = Arc::new(BackupMirrorState::default());
        let task = tokio::spawn(run_mirror(
            pusher,
            Arc::clone(&queue),
            Arc::clone(&state),
            alias.clone(),
            audit_ring,
        ));
        Self {
            queue,
            state,
            task: Some(task),
            alias,
        }
    }

    /// Queue one chunk for the backup; never waits. A full queue drops its
    /// stale chunks (#437), a stopped mirror the new one; both are counted.
    pub fn offer(&self, chunk_id: Option<i64>, data: &[u8]) {
        let chunk = MirrorChunk {
            chunk_id,
            data: Arc::from(data),
        };
        match self.queue.offer(chunk) {
            Offered::Queued => {}
            Offered::DroppedStale(dropped) => {
                self.state.note_dropped(dropped);
                tracing::warn!(
                    "{}",
                    crate::chunk_push_log::backup_dropped_line(&self.alias, dropped, chunk_id)
                );
            }
            // The backup stopped for good (its death is already audited):
            // count every chunk it misses, but never log one per chunk.
            Offered::Closed => self.state.note_dropped(1),
        }
    }

    pub fn state(&self) -> Arc<BackupMirrorState> {
        Arc::clone(&self.state)
    }

    /// Stop the mirror and wait until its session is gone, so a pusher
    /// built right after (rescue, recovery) never overlaps it on the same
    /// key.
    pub async fn shutdown(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
        self.state.note_stopped();
    }
}

impl Drop for BackupMirror {
    fn drop(&mut self) {
        self.queue.close();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

/// The primary pusher plus an optional backup mirror.
///
/// - `push_flv_bytes` offers the chunk to the backup (never waiting), then
///   pushes the primary.
/// - `repush_flv_bytes` (the consumer's one re-send after a failure) goes to
///   the primary only: the backup already has that chunk. It starts a new
///   primary mapping first (#467: the reconnect no longer does).
/// - `mirror_carries` (#467): the backup is connected and in step, so the
///   consumer skips the re-send and the primary stays on the backup's wire
///   timestamps; `skip_unsent` then maps the rest of the failed chunk on the
///   primary, as the backup sent it.
/// - `close` is the primary's reconnect hook after a push error: it closes
///   ONLY the primary. The backup must stay up exactly while the primary
///   reconnects; that is what it is for.
/// - `shutdown` (endpoint end, rescue switch) closes both.
/// - `offer_ahead` hands a chunk to the backup before its turn on the
///   primary; its `push_flv_bytes` then does not offer it again.
pub(crate) struct TeePusher<P> {
    primary: P,
    backup: Option<BackupMirror>,
    /// Chunks `offer_ahead` gave the backup that the primary has not pushed
    /// yet. Each `push_flv_bytes` consumes one instead of offering.
    pre_offered: u32,
    /// #424: the chunk id of the next `push_flv_bytes` payload
    /// (`Pushable::label_chunk`), taken by that push.
    next_chunk_id: Option<i64>,
    /// #437: the primary's live chunk continuity: a chunk-id gap starts a new
    /// wire mapping on the primary before that chunk.
    continuity: ChunkContinuity,
    /// #476: the primary's rest after it died with the backup up.
    rest: IngestRest,
    /// #476: the primary's last push succeeded, so its session is on air.
    primary_on_air: bool,
}

impl<P> TeePusher<P> {
    pub fn new(primary: P, backup: Option<BackupMirror>) -> Self {
        Self {
            primary,
            backup,
            pre_offered: 0,
            next_chunk_id: None,
            continuity: ChunkContinuity::default(),
            rest: IngestRest::default(),
            primary_on_air: false,
        }
    }

    /// This pusher mirrors to a backup ingest.
    pub fn mirrors(&self) -> bool {
        self.backup.is_some()
    }

    /// Offer `data` to the backup now, ahead of its primary push. A no-op
    /// without a backup.
    pub fn offer_ahead(&mut self, chunk_id: i64, data: &[u8]) {
        if let Some(backup) = &self.backup {
            backup.offer(Some(chunk_id), data);
            self.pre_offered += 1;
        }
    }
}

/// #368 review: keep the backup ONE chunk ahead of the primary.
///
/// The tee offers a chunk to the backup when the primary starts it. When the
/// primary failed mid-chunk, `push_chunk` reconnects and re-sends that chunk
/// before the consumer takes the next one, so the backup had nothing queued:
/// it went quiet for the reconnect plus the part already sent (up to ~2 s),
/// exactly while YouTube rolls viewers over to it.
///
/// So the consumer offers the current chunk (unless it already did, as the
/// previous look-ahead) and the NEXT chunk when the producer already has it,
/// and keeps that next chunk in `lookahead` for its own next turn. Without a
/// backup this touches nothing: other endpoints keep their exact receive
/// order.
pub(crate) fn feed_backup_ahead<P>(
    tee: &mut TeePusher<P>,
    current: &PrefetchedChunk,
    current_offered: bool,
    rx: &mut mpsc::Receiver<PrefetchedChunk>,
    lookahead: &mut Option<PrefetchedChunk>,
) {
    if !tee.mirrors() {
        return;
    }
    if !current_offered {
        tee.offer_ahead(current.chunk_id, &current.data);
    }
    if lookahead.is_none()
        && let Ok(next) = rx.try_recv()
    {
        tee.offer_ahead(next.chunk_id, &next.data);
        *lookahead = Some(next);
    }
}

impl<P: Pushable> TeePusher<P> {
    /// #476: whether the primary's session is on air, told to the backup.
    fn set_primary_on_air(&mut self, on_air: bool) {
        self.primary_on_air = on_air;
        if let Some(backup) = &self.backup {
            backup.state.set_primary_carries(on_air);
        }
    }

    /// #476: the backup delivers the program while the primary rests: it is
    /// up and at most one chunk behind the one before `chunk_id` (both run on
    /// one clock, so it may still be ending that one). A hung backup falls
    /// behind within two chunks. A payload without an id has only "up".
    fn backup_delivers(&self, chunk_id: Option<i64>) -> bool {
        let Some(backup) = &self.backup else {
            return false;
        };
        let s = backup.state().snapshot();
        match chunk_id {
            Some(id) => backup_carries(s.connected, s.last_chunk_id, id.saturating_sub(1)),
            None => s.connected,
        }
    }

    /// Close the primary and stop the backup (endpoint end, or before a
    /// rescue pusher takes over the same key).
    pub async fn shutdown(&mut self) {
        self.primary.close().await;
        if let Some(backup) = self.backup.as_mut() {
            backup.shutdown().await;
        }
    }

    /// #424: the endpoint's end: finish the primary (unpublish, wait for its
    /// queued bytes) and stop the backup. A rescue switch uses `shutdown`
    /// instead: it must not wait on a link that may be dead.
    pub async fn finish(&mut self) {
        self.primary.finish().await;
        if let Some(backup) = self.backup.as_mut() {
            backup.shutdown().await;
        }
    }
}

impl<P: Pushable + Send> Pushable for TeePusher<P> {
    async fn push_flv_bytes(&mut self, data: &[u8]) -> Result<(), PushError> {
        let chunk_id = self.next_chunk_id.take();
        if let Some(backup) = &self.backup {
            if self.pre_offered > 0 {
                self.pre_offered -= 1;
            } else {
                backup.offer(chunk_id, data);
            }
        }
        if self.continuity.is_gap(chunk_id) {
            self.primary.begin_new_mapping();
        }
        let backup_delivers = self.backup_delivers(chunk_id);
        if self.rest.holds(Instant::now(), backup_delivers) {
            // #476: the backup carries this chunk. The consumer runs at the
            // pace of these pushes, so the chunk still takes its time.
            self.primary.skip_flv_bytes(data);
            if let Some(end) = self.primary.timeline_end_at() {
                tokio::time::sleep_until(end).await;
            }
            return Ok(());
        }
        let result = self.primary.push_flv_bytes(data).await;
        if result.is_ok() {
            self.set_primary_on_air(true);
        }
        result
    }

    async fn repush_flv_bytes(&mut self, data: &[u8]) -> Result<(), PushError> {
        if self.backup.is_some() {
            // #467: the mirrored primary keeps its mapping across the
            // reconnect, and this re-send (the backup could not carry the
            // chunk) repeats tags the dead session already put on the wire:
            // it starts a new mapping past them first. The primary then runs
            // apart from the backup; only this double fault does that.
            self.primary.begin_new_mapping();
        }
        // The backup did not carry this chunk, so the primary is back now.
        self.rest = IngestRest::default();
        let result = self.primary.push_flv_bytes(data).await;
        if result.is_ok() {
            self.set_primary_on_air(true);
        }
        result
    }

    fn mirror_carries(&self, chunk_id: i64) -> bool {
        self.backup.as_ref().is_some_and(|backup| {
            let s = backup.state().snapshot();
            backup_carries(s.connected, s.last_chunk_id, chunk_id)
        })
    }

    fn skip_unsent(&mut self, data: &[u8]) {
        // Without a twin there is no timeline to keep in step: mapping the
        // unsent rest would only move the primary's wire ahead.
        if TeePusher::mirrors(self) {
            self.primary.skip_unsent(data);
        }
    }

    fn mirrors(&self) -> bool {
        TeePusher::mirrors(self)
    }

    fn timeline_end_at(&self) -> Option<tokio::time::Instant> {
        self.primary.timeline_end_at()
    }

    /// The reconnect hook: the consumer closes after every failed push, also
    /// one it cut off at its write timeout. #476: a session that was on air
    /// starts the primary's rest here.
    async fn close(&mut self) {
        if self.primary_on_air {
            self.rest.begin(Instant::now());
        }
        self.set_primary_on_air(false);
        self.primary.close().await;
    }

    async fn finish(&mut self) {
        TeePusher::finish(self).await
    }

    fn reconnect_count(&self) -> u32 {
        self.primary.reconnect_count()
    }

    fn av_skew_ms(&self) -> i64 {
        self.primary.av_skew_ms()
    }

    fn take_av_invariant_events(&mut self) -> Vec<rs_rtmp_push::AvInvariantEvent> {
        self.primary.take_av_invariant_events()
    }

    fn last_upstream_ack_at(&self) -> Option<std::time::Instant> {
        self.primary.last_upstream_ack_at()
    }

    fn last_wire_span(&self) -> Option<rs_rtmp_push::WireSpan> {
        self.primary.last_wire_span()
    }

    fn attempt_wire_span(&self) -> Option<rs_rtmp_push::WireSpan> {
        self.primary.attempt_wire_span()
    }

    fn peer_addr(&self) -> Option<std::net::SocketAddr> {
        self.primary.peer_addr()
    }

    fn take_connected_peer(&mut self) -> Option<std::net::SocketAddr> {
        self.primary.take_connected_peer()
    }

    fn label_chunk(&mut self, chunk_id: i64) {
        self.next_chunk_id = Some(chunk_id);
    }
}

#[cfg(test)]
#[path = "backup_mirror_tests.rs"]
mod tests;
