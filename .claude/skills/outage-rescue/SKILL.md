---
name: outage-rescue
description: >
  Outage survival design, rescue mechanism behavior, and operator decisions
  for the rescue/notification UX cluster. Load when working on outage handling,
  rescue clip activation, keepalive logic, RTMP push behavior during outages,
  or the notification/overlay features (#259-#263, #73).
triggers:
  - outage
  - rescue
  - keepalive
  - stream behind
  - continuity
  - replay
  - EndpointLifecycle
  - outage notification
  - rescue overlay
---

# Outage Survival and Rescue Design

## Locked Design Decisions (DO NOT RE-ASK)

### Recovery = Replay Everything / Continuity

Network-class upload errors (timeout/5xx/conn/other) retry **FOREVER** at capped 30s backoff — never abandoned. Only structural rejects (400/403/404) abandon after a 5-attempt budget (`should_abandon_upload`).

On restore, the VPS replays the backlog in sequence order. **By design the stream stays ~outage_duration behind real-time after a long outage** (strict 1x, no catch-up burst). This is intentional: continuity over latency. Full recording preserved locally for VOD.

**RTMP push to YT/FB MUST ALWAYS be strictly 1x — never speed up or burst to catch up.** Speeding up corrupts quality and YT/FB kills the stream. Recovery is never via speed-up.

### Topology = OBS Local on stream.lan

During an outage, OBS keeps feeding; only the S3 uplink dies. A local backlog always exists.

### Lifecycle Semaphore (EndpointLifecycle)

Defined in `crates/rs-core/src/endpoint_lifecycle.rs`, computed host-side in `delivery_status.rs`:

- **Live** = GREEN
- **Buffering/Rescue/Recovering** = BLUE ("protected, recovering, no action needed")
- **Attention** = RED ONLY for auth/key-reject, disk-critical, or poison chunk

A survivable outage shows BLUE, never RED. Calm `OutageBanner` replaces the red wall and says per output what viewers get (`leptos-ui/src/outage.rs`, #263). No answer from the server is seen only as a missing `DeliveryStatus` while `PipelineState` keeps coming; ~40 s of that is normal (#288), so the page speaks from 60 s on. Actionable `last_error` only reds when `!alive` (stale-error guard).

### disk_critical Safety Valve

`disk_pressure.rs` monitor (warn 80%/critical 90%, alert-only, NEVER drops) sets an `AtomicBool` shared via `AppState` → `DeliveryOrchestrator.disk_critical()` → lifecycle goes Attention (red) on disk-full.

## YouTube gets NOTHING during an outage, not the clip (#455, owner 2026-12-08)

The recording of a service must not have the outage graphic in the middle. So when a
YouTube endpoint runs out of chunks:
1. its live publish gets 12 s of frozen picture and silence (`outage_silence::OUTAGE_TAIL`;
   YouTube plays the last sent seconds only with media after them, #424);
2. the publish ends, and nothing is sent: `delivery_mode` = `silent`;
3. recovery is the rescue's own: 120 s of an active producer, then the backlog at 1x.
   A fast output waits 10 s instead (`rescue::refill_secs`, #467): it has no buffer to refill.

- Facebook, custom RTMP and the rest keep the clip: Facebook ends a live video whose
  signal stops.
- **A YouTube broadcast with auto-stop on gets the clip**: YouTube would end it for
  good. `rs-api/src/outage_clip.rs` reads `enableAutoStop` of the live broadcasts every
  120 s with every grant of the box and tells the VPS
  (`POST /api/endpoints/outage_clip`). It has to be told BEFORE the outage: the box may
  have no internet in it. A broadcast no grant sees gets nothing.
- The default is per service type in `delivery_helpers.rs` (`outage_clip` in the VPS
  entry). A VPS binary that gets no field keeps the clip.
- The warmup clip at the start of a delivery is unchanged.

## Fast Endpoints and Rescue (Operator Decision 2026-06-14)

**Fast (is_fast) endpoints MUST escalate to the rescue clip on a fresh RTMP session during sustained outage.** This reverses the old "fast unprotected" tradeoff (root cause of #251 all-dark crash test).

**LIVE RTMP session = codec-homogeneous bytes ONLY.** A rescue clip pushed on a live session with different codec settings (wrong SPS/PPS) locks the decoder → solid GREEN video with all health metrics showing good — silent visual corruption. Keepalive is freeze-only. Codec-foreign content requires a session drop + reconnect.

**Rescue activation requires**: push rescue clip on a **fresh** RTMP session (not the existing live session).

## E2E Test Requirements

CI proof for outage survival:
- `e2e-obs-youtube` "Long outage" step blocks S3 for 5 min
- Assert: zero abandoned chunks + rescue activated + calm blue banner (Playwright) + backlog drains in order + rescue recovered
- `RescueRecovered` event fires ~120s after chunks resume (`RESCUE_REFILL_TARGET_SECS`), for a fast output
  after ~10 s: a test that means the outputs with a buffer must look at their own rows
- CI assertions must **POLL** for RescueRecovered, not check once

## Rescue UX Cluster — Operator Decisions (2026-06-22)

Design decisions for tickets #259-#263 and #73:

| Ticket | Feature | Decision |
|---|---|---|
| #259 | Rescue overlay language | Slovak text + live countdown timer |
| #260 | No-rescue-url warning | Show warning if no rescue_video_url configured |
| #261 | Discord alert | Implement now (top priority) |
| #263 | Dashboard banner | Implement |
| #73 | Desktop screen-edge glow overlay | RESCOPED: Tauri transparent always-on-top overlay (like iemmixer), desktop screen-edge glow |
| #262, #139 | Phone notifications | DEFERRED — needs-creds (Twilio/VAPID) |

## Viewer-Facing Recovery Countdown — Segment Swapping (#259, v0.29.9)

The rescue overlay is Slovak and the recovery countdown is genuinely
viewer-visible on the pure-Rust path. **There is NO runtime text renderer on
the VPS** (no ffmpeg), so the countdown is NOT drawn live — it is a set of
**pre-rendered FLV segments** the pusher SWAPS between as the ETA counts down.

- **`rescue_segments.rs`** owns it: six embedded segments (`SEG_WARMUP`,
  `SEG_OUTAGE` = `default_rescue.flv`, and `Recover2Min/1Min/30s/Soon`),
  `select_segment(mode, refilling, eta_secs) -> RescueSegment`, and
  `RescueClipSource { Fixed(custom operator clip) | Countdown }`.
- `rust_rescue_push_with_pusher` computes `refilling`/`eta` each iteration
  (the #289 discriminator) and calls `source.pick(mode, refilling, eta)` at
  the loop TOP, so the NEXT push is the matching bucket. `resolve_rescue_source`
  (rescue.rs) returns `Countdown` for the default/no-URL/fetch-fail paths,
  `Fixed` only for a successfully-fetched custom `.flv`.
- **Why swapping mid-session is SAFE (the codec landmine):** every segment is
  generated by `gen_rescue_flv` with byte-identical libx264/aac flags (only the
  drawtext text differs) → byte-identical SPS/PPS (verify:
  `ffmpeg -i seg.flv -map 0:v -c copy -f h264 x.h264` then hash the bytes
  before the first `00000165` IDR-slice start code — all segments must match).
  Each segment starts with an IDR keyframe and the pusher swaps only at
  whole-segment boundaries; `rs_rtmp_push` forwards ONE seq header per session,
  so later segments decode against segment #1's identical SPS/PPS. A swap is
  mechanically identical to the existing loop that re-pushes ONE blob.
- **Custom operator rescue video keeps single-blob behavior** (`Fixed`) — cannot
  composite a countdown onto an arbitrary clip without a runtime renderer.
- **Asset generation:** `cargo run --bin gen_rescue_flv` regenerates the whole
  segment SET; it uses `fontfile=DejaVuSans` so Slovak diacritics render (a
  fontconfig default can lack Latin Extended-A → tofu). **CI does NOT run
  `gen_rescue_flv --check`** (ffmpeg isn't bit-reproducible across builds); the
  committed blobs are validated structurally by `rescue_default` /
  `rescue_segments` unit tests (`>20KB`, FLV magic). So regenerate on any dev
  box and commit — no CI/prod ffmpeg-version match needed.
- The dead temp-file countdown plumbing (`write_countdown_file` etc.) was
  REMOVED — nothing on the Rust path ever read it. `format_countdown_text` is
  now the Slovak dashboard/log STATUS string (exact seconds), separate from the
  coarser bucketed viewer segments.

## Known Architecture Gaps (from #251 root cause analysis)

Five failure layers discovered in 2026-06-14 crash test (event 9312 — all 7 endpoints went dark):

1. **Fast endpoints architecturally excluded from rescue** (primary — `endpoint_task.rs:430` fast branch has only `rx.recv` + 2s freeze-only keepalive, no `run_outage_rescue` arm) → #251
2. **No host crash-recovery resume** (poll_handles/endpoint_fast_cache/resume_positions in-memory, reset to empty on crash) → #252
3. **Non-fast rescue gate stuck shut on error-shaped drain** (`run_outage_rescue` gated on `!producer_active`, cleared only on Ok(None)/404 path) → #253
4. **No producer respawn** (spec Component #4a never implemented; endpoint tears down permanently on producer finish/panic) → #237
5. **Test gap = meta-cause**: rescue tests are source-grep only (`rescue_tests.rs:550-829`), never exercise the trigger; fast tests assert rescue NEVER pushed; specced e2e crash job never built (#238); cargo-mutants excludes rescue::/consumer_task/producer_task/endpoint_loop

**Fix constraint**: Crash verification needs forced kill on stream.lan (destructive → requires operator to not be in a live event).

## S3 fetch MUST be bounded — `set_request_timeout` is a NO-OP on our backend (#252/#276, v0.29.12)

The recovery-to-live gap (#252 gap #2 above, exposed by the crash-exhaustion gate: a non-fast RTMP endpoint never returned to `normal` within 420s after restart) was root-caused to an **unbounded S3 chunk GET** starving recovery fetches: a wedged/blackhole GET hung on the reqwest client until the OS TCP timeout (minutes), holding a `max_concurrent=8` fetch permit so recovery fetches couldn't run.

**rust-s3 0.37 gotcha (cost real investigation — don't re-derive):** on the `tokio-rustls-tls` backend the reqwest client is built ONCE at `Bucket::new` from `ClientOptions::default()` (no timeout) and every request uses that cached `http_client()`. So:
- `Bucket::new(..).with_path_style()` has **no effective per-GET timeout** (the `request_timeout: Some(60s)` struct field is dead — only the *blocking* backend reads it).
- `bucket.set_request_timeout(Some(d))` — **NO-OP for the effective timeout**: it sets the dead field, never rebuilds the cached client. (This was the ticket plan's named fix; it does nothing.)
- `Bucket::new(..)?.with_request_timeout(d)?.with_path_style()` — **the working fix**: `with_request_timeout` rebuilds the client with reqwest `.timeout(d)` (bounds connect + body); `with_path_style` then clones that timeout-bearing client. Order matters.

Bound = **20s** (`S3_GET_REQUEST_TIMEOUT_SECS` in `rs-delivery/src/s3_fetch.rs`) — clears the measured legit-GET p99 (8.2–16.4s, #275/#276) with margin while failing a true wedge fast into the existing retry-with-backoff.

**Deterministic test pattern** (`s3_fetch.rs::wedged_s3_get_is_bounded_by_request_timeout`, runs in the **bin** target — `cargo test --bin rs-delivery`): a local `TcpListener` that ACCEPTS then never responds (hold the sockets in a Vec, else the closed conn returns fast and isn't a real blackhole) + an injected short timeout + an outer `tokio::time::timeout` ceiling. It asserts EFFECTIVE behavior, so it also fails a naive `set_request_timeout` "fix".

## Outage Audit Events

Wired in PR #232 (v0.20.0) — these events must fire for correct forensic reconstruction:
- 7 previously-dead `DiskCache*` events
- `RescueActivated` (with gap_secs)
- `RescueRecovered` (fires ~120s after chunks resume)
- `RtmpHandshakeFailed`

"Working" = cache ~120s GREEN + 0 deaths + 0 crashes + 0 errors over full soak — NOT just "chunks advancing".

## Outage Notifications — Discord alert wiring (#261, v0.29.8)

Proactive outage alerts are hooked at the **audit writer**, not per-subsystem —
`rs-core/src/notify.rs::OutageNotifier` is passed into
`audit::audit_writer_task` and observes every drained `AuditRow`. Because
`delivery_audit_mirror` funnels VPS-side rows into the SAME host audit channel,
ONE dispatcher there covers BOTH host signals (`VpsUnreachable`,
`S3UploadFailed`, `HostInternetUnreachable`) and VPS signals
(`RescueActivated`, `RescueRecovered`) — no per-source duplication. This is the
landing point for any future notification channel (#262 phone escalation, #263
dashboard banner keys off the same audit rows).

- **Edge-triggered / deduped:** `observe()` is a pure, HTTP-free state machine —
  one alert per distinct transition per outage episode (NOT per retry; the audit
  `RateLimiter` already throttles the storm actions to 1/min). Since #367 an
  episode is keyed by (family, stage, endpoint): a recovery ends only its own
  family's episode, and a lifecycle row (delivery / endpoint / rescue entry /
  event) silently closes the episodes of the subject it ended. The model and
  its invariant live in `.claude/rules/outage-notifier.md`. Unit-test the
  logic directly; no live webhook needed.
- **Config:** `notifications.discord_webhook_url` (empty = disabled → feature
  ships dark). The webhook URL is a RUNTIME secret the operator sets in
  `config.json` — NEVER commit a real webhook URL anywhere (placeholder only).
- **reqwest in rs-core:** it is a workspace dep — add `reqwest.workspace = true`
  to a crate's Cargo.toml to POST from there (rs-core did NOT have it before
  #261). Mock the external webhook in tests with a one-shot `tokio::net::
  TcpListener` that reads the request + returns `204` — no mock-server dep.
- **Two delivery mechanisms (#306, v0.29.10):** `OutageNotifier` holds an
  internal `AlertSink` (`Bot | Webhook`). `from_config` picks **bot mode** when
  BOTH `notifications.discord_bot_token` + `discord_channel_id` are set (bot WINS
  over a webhook when both configured), else webhook, else disabled. `post_alert_bot`
  POSTs `{"content": ...}` with an `Authorization: Bot <token>` header to
  `https://discord.com/api/v10/channels/{id}/messages` — **a thread IS a channel**,
  so `channel_id` can be a thread id (the operator's alerts-snv thread
  `1373592666733940816`, the camera-box pattern). Bot token is preferred because
  the bot has SEND_MESSAGES on the thread but NOT Manage Webhooks on the parent.
  The REST base is a `const DISCORD_API_BASE`; `post_alert_bot` takes it as a
  param so the `TcpListener` mock points at a local base and asserts the request
  line + `Authorization` header. Token + channel id are RUNTIME secrets in
  `config.json` — never committed.
- **Secret-staging hook gotcha:** unit-test fixtures like
  `discord_bot_token: "tok-123"` trip `block-sensitive-staging.sh` (`token`/`secret`
  assigned a quoted literal). For fake fixture values, commit with
  `# airuleset:secret-ok <reason>` as a shell comment OUTSIDE any quoted string on
  the `git commit` line — do NOT reshape the test just to dodge the scanner.

## Rescue EXIT Criterion — `producer_active` Alone Is Not Enough (#289, v0.29.1)

`producer_active` is a **transient per-tick flag** — it flaps `true` on respawn churn / stale-tail re-fetch even when NO new chunks are actually flowing. Gating rescue-exit on `producer_active` alone (as `rust_rescue_push_with_pusher` originally did) lets rescue exit onto a stuttering/trickle uplink, snapping the viewer back to a sekajúci stream before real recovery.

**Fix (final form, v0.29.2):** rescue exits only when `producer_active` is continuously true for `RESCUE_REFILL_TARGET_SECS` **AND** `fresh_chunks >= RESCUE_EXIT_MIN_FRESH_CHUNKS` (= `PREFETCH_BUFFER_SIZE/2` = 5) have been queued since rescue BEGAN, counted as chunks sent into the prefetch channel (`BufferState::chunks_sent_total`), not as sent-ID distance (a skip-ahead queues one chunk across several IDs). Counting from rescue start, not from the last active window, is load-bearing: nothing drains the channel during rescue, so re-basing on a producer gap deadlocked recovery after a backlog burst + gap (crash-exhaustion gate, main run 38825629603, fixed in 0.29.46). The discriminator is a COUNT, deliberately NOT recency: during genuine recovery the producer fills the prefetch channel while the consumer is still pushing the rescue clip, so `highest_sent_chunk_id` PLATEAUS at channel capacity (10) — a recency gate ("advanced within last 15s") deadlocks recovery (RescueRecovered never fires; caught by E2E 2026-07-15 overnight). A stray tail re-fetch lands 1-2 chunks (< threshold, stays latched); genuine recovery fills to 10 (> threshold, exits at the 120s target). `delivery_mode` reports `"recovering"` only while genuinely refilling, else `"rescue"`.

Rescue **ENTRY** (chunk-exhaustion driven, #280/#284) is untouched — do not confuse entry and exit criteria; they use different discriminators for a reason (entry only needs to detect starvation, exit must prove genuine recovery).

## Crash-Recovery Resume — Missing Local Cache File MUST Be a Cache Miss, Not a Disk Error (#252, v0.29.12)

After a host restart the crash-exhaustion recovery resume position can land on
a chunk whose LOCAL disk-cache file (`/var/cache/rs-delivery/<uuid>/<evt>/N.bin`)
was already EVICTED while its `ChunkRegistry` slot still reads `Available` — a
re-download → eviction-sweep race (`disk_cache_chunk_evicted` rows run all day).
The chunk still lives on S3.

**The trap:** `DownloadService::request_chunk` DEDUP-SKIPS when
`registry.exists()` is true (`exists()` == "slot is `Available`"). So on a stale
`Available` slot whose file is gone, a bare re-request issues **NO S3 GET** and
the re-read hits the same missing file. Pre-fix `DiskCacheFetcher::fetch_chunk_with_meta`
surfaced that ENOENT as a retryable `disk read … (retry): No such file or
directory` Err on the SAME disk source, and the producer looped forever on
`Producer: S3 fetch error, retrying in 60s` (`mode=rescue`, `prod_active=false`
for the whole 420 s recovery window — run 29969272303, the crash-exhaustion gate
FAILED here even after the s3_fetch request-timeout fix e14f2882).

**The fix (the CLASS):** a registry-`Available` chunk whose local file is
missing is a CACHE MISS, not a disk error. On ENOENT, call
`registry.mark_in_flight(chunk_id)` FIRST (the #184 reset pattern) — that
invalidates the stale slot so `request_chunk` issues a genuine S3 GET — then
route the refetch's terminal state: `Available` → re-read (residual ENOENT →
`Ok(None)`); `NotFound`/`Evicted` → `Ok(None)` so the producer's skip-ahead
probe advances; `Failed` → `Err` (ONLY a genuine S3 failure keeps the
retry/backoff). `EvictionTask::run_once` does `mark_evicted` after delete, but
a re-download can re-mark `Available` and get swept again before the read — so
never trust `Available` to mean the file is on disk.

**RED-test recipe (deterministic, no live infra):** real `DiskCache` +
`DiskCacheFetcher` over a mock `S3Backend` that has the chunk; prime the stale
state by `download_service.request_chunk(id)` then `remove_file(id.bin)` WITHOUT
`mark_evicted` (leaves stale `Available`); assert `fetch_chunk_with_meta(id)`
returns `Ok(Some(bytes))` not `Err`. Lives in the BIN target
(`disk_cache_stall_tests.rs`, `cargo test --bin rs-delivery`).

## Outage Alerts Must Classify on the ROW DETAIL, Not Just the Action (#315, v0.29.14)

The #261/#306 Discord outage-alert channel (`crates/rs-core/src/notify.rs`)
fired its FIRST live alerts during the 2026-07-23 event and MOST were FALSE,
because `notify::classify` keyed only on the `Action` enum and never inspected
`row.detail`. The lesson: **one audit Action can mean "stream is down" OR
"harmless telemetry/transient blip" depending on its `detail` payload — the
alert gate MUST read the detail.**

The three false-alert sources, and their discriminators:

| Action | Emitter / detail | Rule |
|---|---|---|
| `VpsUnreachable` | `delivery_audit_mirror.rs` → `detail.phase=="mirror"` (host failed to PULL the VPS audit log; delivery UNAFFECTED) | SUPPRESS |
| `VpsUnreachable` | `delivery_monitor.rs` → `detail.consecutive_failures` (real health poll; monitor itself treats `>=3` as the real problem, `delivery_monitor.rs:156`) | alert only at `>= 3` |
| `S3UploadFailed` | `uploader.rs` → `detail.permanent:bool` (a `permanent:false` retry, e.g. a 408 timeout, is transient) | alert only when `permanent==true` |

`RescueActivated` / `RescueRecovered` / `HostInternet*` carry no detail
discriminator and were genuinely real on 2026-07-23 — left untouched.

**Implementation pattern (surgical, no signature churn):** keep `classify(action)`
as-is; add `onset_suppressed_by_detail(action, &row.detail) -> bool` and consult
it in `observe()`'s `Signal::Onset` arm BEFORE mutating episode state (mirrors
the #311 E2E-event gate that returns early). A suppressed row must NOT flip
`in_outage` or touch the dedup set, else it disturbs a real outage's episode
tracking. Suppression is SYMMETRIC: fire UNLESS the detail POSITIVELY signals
noise (`phase=="mirror"`, `consecutive_failures<3`, `permanent==false`) — an
unknown/absent discriminator keeps the safety net and alerts, so a genuine
outage from a future emitter is never silently dropped. In production every
emitter always sets its discriminator, so "suppress on positive noise" is
behaviorally identical to permanent/threshold-only there.

**RED-test recipe:** the notify test module builds `AuditRow`s; add a
`row_detail(action, serde_json::json!({...}))` helper and assert `observe()`
returns `None` for the noise rows (mirror phase, `consecutive_failures=1/2`,
`permanent:false`) and `Some` for the real ones (`consecutive_failures=3`,
`permanent:true`, `RescueActivated`). RED fails on the action-only classifier.
`cargo test -p rs-core --lib notify`.
