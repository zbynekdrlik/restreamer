//! Keepalive bridge + outage escalation (ALL rust-pusher endpoints since
//! #124 — fast AND non-fast; the `fast_` name is historical), extracted from
//! `endpoint_task.rs` to keep that file under the 1000-line file-size gate
//! (CI `file-size` job). Included via `#[path]` as `mod
//! fast_keepalive_escalation` inside `endpoint_task.rs`, and its two public
//! items (`KeepaliveOutcome`, `keepalive_until_chunk`) are re-exported at the
//! `endpoint_task` level so the existing call site in `consumer_task` AND the
//! tests (`fast_self_healing_tests`, which reach them via
//! `super::super::super::{KeepaliveOutcome, keepalive_until_chunk}`) keep
//! compiling unchanged. This is a pure move — no behaviour change.

use std::sync::atomic::Ordering as AtomicOrdering;

use super::consumer_helpers;
use super::{PrefetchedChunk, Stats};

/// Outcome of a fast-endpoint keepalive window (`keepalive_until_chunk`).
///
/// Before #251 the keepalive only distinguished "a chunk arrived" (`Some`)
/// from "stop / channel closed" (`None`). On a SUSTAINED outage (producer
/// stalled, `producer_active==false`) the freeze-only keepalive would push a
/// frozen frame forever — or push NOTHING (dark) when no chunk had been
/// delivered yet. C1 (#251) adds escalation: once the gap exceeds
/// `RESCUE_STALL_THRESHOLD_SECS` AND the producer has signalled stalled, the
/// keepalive returns `EscalateToRescue` so the fast consumer enters the SAME
/// `run_outage_rescue` (fresh RTMP session + rescue clip) the non-fast path
/// uses. Short gaps and trickle jitter (`producer_active==true`) NEVER
/// escalate — they stay freeze-only, preserving the #249 codec-homogeneity
/// guarantee (rescue clip on a live session = green video).
pub(crate) enum KeepaliveOutcome {
    /// A real chunk arrived — resume normal/fast delivery with it.
    Chunk(PrefetchedChunk),
    /// Stop signal fired (or the channel closed) — consumer should break.
    Stop,
    /// Sustained outage detected (gap >= threshold AND producer stalled) —
    /// consumer should escalate to `run_outage_rescue` on a fresh session.
    EscalateToRescue,
    /// #408: the source stopped on purpose and this endpoint delivered its
    /// last chunk (the value): stop sending, never rescue.
    SourceEnded(i64),
}

/// When the keepalive loop next re-checks the escalation gate: AT the
/// deadline while it is still ahead (escalation lands exactly on it, never up
/// to one `poll` late, #124), then every `poll`. At the deadline itself the
/// next check is a full `poll` later, never a zero-length wait that would
/// spin the loop.
pub(crate) fn next_escalation_tick(
    now: tokio::time::Instant,
    deadline: tokio::time::Instant,
    poll: std::time::Duration,
) -> tokio::time::Instant {
    if now < deadline { deadline } else { now + poll }
}

/// The pause before a failed freeze push is retried.
const FREEZE_RETRY_BACKOFF: std::time::Duration = std::time::Duration::from_millis(500);

/// #467: a freeze push that makes no progress this long failed, as a live
/// push does in the consumer (a session that died without a reset blocks
/// its write until the kernel gives up, ~15 min).
const FREEZE_PUSH_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(crate::endpoint_task::WRITE_TIMEOUT_SECS);

/// Keep the existing rust session alive during a fast-endpoint producer gap.
/// Returns `KeepaliveOutcome::Chunk` when a real chunk arrives,
/// `KeepaliveOutcome::Stop` on stop/closed channel, or
/// `KeepaliveOutcome::EscalateToRescue` when the gap becomes a SUSTAINED
/// outage (gap >= `RESCUE_STALL_THRESHOLD_SECS` AND `producer_active==false`)
/// — see C1 (#251). NEVER closes the connection on starvation — a push error
/// just backs off briefly and the pusher lazy-reconnects on the next push.
///
/// FREEZE-ONLY: a keepalive tick may push ONLY the last delivered chunk
/// (same codec as the live stream). It must NEVER push the rescue clip —
/// the RTMP pusher de-duplicates AVC sequence headers per session, so a
/// codec-foreign rescue blob on a LIVE session makes YouTube decode the
/// real stream with the wrong SPS/PPS (solid green video, 2026-06-11
/// streampp KS-PP-TEST). If no chunk has been delivered yet there is
/// nothing codec-safe to push: this function just WAITS for the first
/// chunk (no pushes), identical to the pre-keepalive behaviour at session
/// start. On a sustained outage the keepalive does NOT splice rescue into
/// the live session — it returns `EscalateToRescue` so the caller drops the
/// session and reconnects FRESH for the rescue clip (the #249-safe path).
///
/// Escalation is gated on `producer_active==false`: short gaps and trickle
/// jitter (chunks arriving late but the producer still alive) keep
/// `producer_active==true` and stay freeze-only forever, no matter how long.
/// Only a genuine producer stall (the producer signalled `false` after >=3
/// 404s or >=3 fetch errors) escalates.
///
/// Sets `stats.delivery_mode = "waiting"` on entry (not "rescue": no clip runs
/// yet, #263) and resets it to `"normal"` on the chunk/stop exit paths so the
/// dashboard correctly reflects the keepalive gap instead of showing stale
/// `"normal"` state. On `EscalateToRescue` it leaves the mode, because
/// `run_outage_rescue` sets its own from there.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn keepalive_until_chunk<P: consumer_helpers::Pushable>(
    pusher: &mut P,
    rx: &mut tokio::sync::mpsc::Receiver<PrefetchedChunk>,
    last_chunk_bytes: &Option<std::sync::Arc<Vec<u8>>>,
    alias: &str,
    audit_ring: &Option<std::sync::Arc<crate::audit_ring::AuditRing>>,
    stop_rx: &mut tokio::sync::watch::Receiver<bool>,
    stats: &Stats,
    buffer_state: &std::sync::Arc<crate::buffer_state::BufferState>,
    // #408: the last chunk this endpoint delivered, against the source's end.
    last_delivered: i64,
    // #124: elapsed-since-keepalive-ENTRY at which a stalled producer escalates
    // to the fresh-reconnect rescue clip. Anchored by the caller to the last
    // real chunk (`keepalive_escalate_after`) so escalation never fires later
    // than RESCUE_STALL_THRESHOLD_SECS after the last real chunk.
    escalate_after: std::time::Duration,
) -> KeepaliveOutcome {
    // ONLY codec-homogeneous bytes (the last real chunk). `None` => no chunk
    // delivered yet => pure-wait, never push. Borrows `last_chunk_bytes` (an
    // immutable `&` param) for the whole fn; nothing mutates it here.
    // #408: the gap is the end of the source, not an outage: no freeze, no
    // keepalive rows, no rescue.
    let ended = || crate::source_end::reached(buffer_state.source_end.ended_at(), last_delivered);
    if let Some(end) = ended() {
        return KeepaliveOutcome::SourceEnded(end);
    }
    let freeze: Option<&[u8]> = crate::fast_keepalive::keepalive_bytes(last_chunk_bytes);
    // `tokio::time::Instant` (not `std::time::Instant`) so the gap clock shares
    // the loop's `tokio::time::sleep` time source: identical to the real clock
    // in prod, but advances under `start_paused` so the gap is deterministically
    // testable without wall-clock waits.
    let started = tokio::time::Instant::now();
    crate::fast_delay_audit::emit_keepalive_started(
        audit_ring,
        alias,
        if freeze.is_some() { "freeze" } else { "wait" },
    );
    // Surface keepalive gap on the dashboard, so the UI doesn't falsely show
    // "normal" during the starvation window.
    // Lock is released immediately (not held across any .await).
    {
        let mut s = stats.lock().await;
        s.delivery_mode = rs_core::endpoint_lifecycle::WAITING_DELIVERY_MODE.to_string();
    }
    // C1 (#251): is this gap now a SUSTAINED outage that must escalate to a
    // fresh-session rescue? Gated on `producer_active==false` so trickle
    // jitter (producer alive) stays freeze-only forever (#249 protection).
    let should_escalate = |bs: &std::sync::Arc<crate::buffer_state::BufferState>| -> bool {
        started.elapsed() >= escalate_after && !bs.producer_active.load(AtomicOrdering::Relaxed)
    };
    // Periodic re-check tick for the escalation gate. Far below the 8s
    // threshold so escalation fires within ~1s of the threshold being
    // crossed, and short enough that the `wait`-mode (no freeze) branch
    // still observes the outage promptly. Uses `tokio::time::sleep` so it
    // advances under `start_paused`.
    const ESCALATION_POLL: std::time::Duration = std::time::Duration::from_secs(1);
    // #124: the EXACT escalation deadline (keepalive entry + the caller's
    // last-real-chunk-anchored `escalate_after`). The select arms below wait
    // until this instant (never the coarse 1s poll before it), so escalation
    // to the fresh-reconnect rescue lands at the deadline — NOT up to
    // ESCALATION_POLL late, which would make non-fast rescue slower than
    // before #124. After the deadline (producer still active) the 1s poll
    // resumes so a later stall is still observed promptly.
    let escalation_deadline = started + escalate_after;
    let next_tick = || {
        next_escalation_tick(
            tokio::time::Instant::now(),
            escalation_deadline,
            ESCALATION_POLL,
        )
    };
    // Shared exit bookkeeping. `resume` => record the TRUE gap for the
    // producer's adaptive controller and return the chunk; otherwise (stop) =>
    // return Stop. Both emit keepalive-ended and reset delivery_mode.
    // `escalate` => leave delivery_mode (run_outage_rescue sets its own).
    macro_rules! finish {
        (resume $maybe:expr) => {{
            match $maybe {
                Some(c) => {
                    consumer_helpers::record_starvation_gap(buffer_state, started);
                    finish!(@end_normal);
                    return KeepaliveOutcome::Chunk(c);
                }
                // Channel closed with no chunk: treat as stop (caller breaks).
                None => { finish!(@end_normal); return KeepaliveOutcome::Stop; }
            }
        }};
        (stop) => {{
            finish!(@end_normal);
            return KeepaliveOutcome::Stop;
        }};
        (source_end $end:expr) => {{
            crate::fast_delay_audit::emit_keepalive_ended(audit_ring, alias, started.elapsed().as_secs());
            tracing::info!(alias = %alias, "keepalive: the source ended on purpose; stop sending");
            return KeepaliveOutcome::SourceEnded($end);
        }};
        (escalate) => {{
            crate::fast_delay_audit::emit_keepalive_ended(audit_ring, alias, started.elapsed().as_secs());
            tracing::warn!(alias = %alias, "keepalive: sustained outage (producer stalled past threshold); escalating to fresh-session rescue");
            return KeepaliveOutcome::EscalateToRescue;
        }};
        (@end_normal) => {{
            crate::fast_delay_audit::emit_keepalive_ended(audit_ring, alias, started.elapsed().as_secs());
            let mut s = stats.lock().await;
            s.delivery_mode = "normal".to_string();
        }};
    }
    match freeze {
        // #467: a freeze push runs to its end; only a real chunk, a stop, the
        // source end or an escalation cuts it. The escalation tick re-checks
        // its gates WITHOUT restarting the push. A failed push is retried
        // after FREEZE_RETRY_BACKOFF; one that hangs fails at
        // FREEZE_PUSH_TIMEOUT and its session is closed.
        Some(bytes) => {
            let mut retry_at: Option<tokio::time::Instant> = None;
            loop {
                if let Some(end) = ended() {
                    finish!(source_end end);
                }
                if should_escalate(buffer_state) {
                    finish!(escalate);
                }
                if let Some(at) = retry_at.take() {
                    // Wait out the backoff; a real chunk, a stop, the source
                    // end or an escalation still ends it.
                    loop {
                        tokio::select! {
                            maybe = rx.recv() => finish!(resume maybe),
                            _ = tokio::time::sleep_until(at.min(next_tick())) => {
                                if tokio::time::Instant::now() >= at {
                                    break;
                                }
                                if let Some(end) = ended() {
                                    finish!(source_end end);
                                }
                                if should_escalate(buffer_state) {
                                    finish!(escalate);
                                }
                            }
                            _ = stop_rx.changed() => { if *stop_rx.borrow() { finish!(stop); } }
                        }
                    }
                    continue;
                }
                let mut push = Box::pin(tokio::time::timeout(
                    FREEZE_PUSH_TIMEOUT,
                    pusher.push_flv_bytes(bytes),
                ));
                let res = loop {
                    tokio::select! {
                        maybe = rx.recv() => finish!(resume maybe),
                        res = &mut push => break res,
                        _ = tokio::time::sleep_until(next_tick()) => {
                            // Fires AT the deadline (precise), then every
                            // ESCALATION_POLL; the push goes on.
                            if let Some(end) = ended() {
                                finish!(source_end end);
                            }
                            if should_escalate(buffer_state) {
                                finish!(escalate);
                            }
                        }
                        _ = stop_rx.changed() => { if *stop_rx.borrow() { finish!(stop); } }
                    }
                };
                drop(push);
                let hung = res.is_err();
                let res = res.unwrap_or(Err(rs_rtmp_push::PushError::Timeout));
                if let Err(e) = res {
                    if hung {
                        // A dead session that never errors: drop it, the
                        // next push reconnects.
                        pusher.close().await;
                    }
                    retry_at = Some(tokio::time::Instant::now() + FREEZE_RETRY_BACKOFF);
                    tracing::warn!(
                        alias = %alias,
                        hung,
                        "keepalive push error: {e}; will reconnect on next push"
                    );
                }
                // push_flv_bytes self-paces ~1x; loop to push the next freeze.
            }
        }
        // No chunk delivered yet: nothing codec-safe to push. Pure wait for the
        // first real chunk (or stop), with the same outage-escalation gate so a
        // session that starves BEFORE its first chunk still reaches rescue
        // instead of going dark forever — no push arm, so no codec-foreign bytes.
        None => loop {
            if let Some(end) = ended() {
                finish!(source_end end);
            }
            if should_escalate(buffer_state) {
                finish!(escalate);
            }
            tokio::select! {
                maybe = rx.recv() => finish!(resume maybe),
                _ = tokio::time::sleep_until(next_tick()) => {
                    // Re-evaluate the escalation gate at the top of the loop —
                    // fires AT the deadline (precise), then every ESCALATION_POLL.
                }
                _ = stop_rx.changed() => { if *stop_rx.borrow() { finish!(stop); } }
            }
        },
    }
}
