---
paths:
  - "crates/rs-delivery/src/backup_mirror.rs"
  - "crates/rs-delivery/src/backup_mirror_tests.rs"
  - "crates/rs-delivery/src/ingest_rest.rs"
  - "crates/rs-delivery/src/backup_mirror_aligned_tests.rs"
  - "crates/rs-delivery/src/endpoint_task_resend_tests.rs"
  - "crates/rs-rtmp-push/tests/aligned_reconnect_loopback.rs"
  - "crates/rs-delivery/src/pushable.rs"
  - "crates/rs-delivery/src/endpoint_consumer_helpers.rs"
  - "crates/rs-delivery/src/endpoint_task.rs"
  - "crates/rs-delivery/src/endpoint_rtmp_url.rs"
  - "crates/rs-delivery/src/rust_rescue_push.rs"
  - "crates/rs-delivery/src/rescue.rs"
  - "crates/rs-rtmp-push/src/error.rs"
  - "crates/rs-rtmp-push/src/session_read_loop.rs"
  - "crates/rs-rtmp-push/src/fault.rs"
  - "crates/rs-delivery/src/ingest_fault.rs"
  - "crates/rs-delivery/src/api_fault.rs"
  - "crates/rs-delivery/src/chunk_push_log.rs"
  - "crates/rs-api/src/delivery_fault.rs"
  - "crates/rs-api/src/youtube_key_setting.rs"
  - "scripts/ci/ingest_fault_gate.py"
  - "tests/ci/test_ingest_fault_gate.py"
  - "scripts/ci/ingest-fault.ps1"
  - "tests/ci/test_ingest_fault_ps.py"
  - "tests/ci/fixtures/vps_log_lines.json"
---

# YouTube push-death survival: backup ingest, re-send, fast reconnect (#368)

Owner decision 2026-10-16: an occasional ~3 s viewer-visible gap when one
YouTube ingest session drops is NOT an acceptable baseline. Before #368 a
push death (`Broken pipe` after 44 min, 2026-10-15) closed the session, slept
the 3 s `RemoteClosed` floor and moved on to the NEXT chunk: ~3.2 s gap plus
a ~2 s content hole. Three layers fix it; keep all three.

## 1. Backup ingest mirror (`backup_mirror.rs`)

- Every YT_RTMP endpoint also streams to `rtmp://b.rtmp.youtube.com/live2?backup=1/<key>`
  (`build_backup_rtmp_url`, same key). YouTube rolls viewers over to the
  backup when the primary session stops.
- **`build_endpoint_pusher` is the ONE place a live or rescue pusher is built**
  (consumer, outage/defensive rescue reconnect, every rescue/warmup clip
  push). A new pusher site that calls `RtmpPusher::new` directly streams
  without the backup: `every_rust_pusher_is_built_by_the_one_factory` scans
  the production sources and fails.
- `TeePusher` offers each payload to the mirror without waiting
  (`MirrorQueue`, bounded at `BACKUP_QUEUE_CHUNKS` whole chunks). **Full =
  drop the STALE queued chunks, queue the new one, count the drops** (#437).
  Dropping the NEW chunk kept a backup that fell behind full for good: it
  skipped one chunk every ~6 (PP 25.11.2026). **#467: a dropped chunk keeps
  its place in the queue as its `rs_rtmp_push::timeline_skeleton`** (same
  tags, bodies cut to 2 bytes: type, ts and the codec-header flag are all
  the mapping reads; a 4K chunk is a few KB), and the mirror maps it with
  `skip_flv_bytes` without sending it. Only full chunks count against the
  bound. A failed backup push maps the rest of its chunk (`skip_unsent`)
  before the close. So the backup maps every offered chunk in order, like
  the primary, and its catch-up goes forward on its UNCHANGED mapping, to
  the primary's wire ts. Before #467 the mirror took its own drop for a
  chunk-id gap and started a mapping of its own (base = its own last
  output + 1): from then on the two ingests carried every chunk at
  different wire ts. Its chunk-id continuity now only sees the consumer's
  shared gaps. A hung, slow or dead backup can never delay or fail the
  primary. The backup has its own pusher, 30 s write timeout and the
  primary's `reconnect_delay_ms` policy over its own streak.
- **The twins pace on ONE clock** (`SharedPacingClock`, third review of
  #467). `endpoint_pushers` gives both pushers of a mirrored endpoint the
  same clock; the first to anchor its pacing fixes it (after its connect,
  or at the start of a refused first attempt) and the other adopts it
  (`anchor_pacing`). Each pusher used to anchor after its own connect, so
  a backup that connected D later had every wire ts it shares with the
  primary due D later: after each queue drop it idled D, and past ~6 s its
  4-chunk queue overflowed for good (2 s sent in every 10). A twin that
  anchors late is now behind the clock: it catches up at the chunk-end cap
  (<= 1.2x, #171) or drops its stale chunks. A rescue or warmup pusher
  built by the factory gets a fresh clock per build.
- **Mapping without sending runs at real time only if the OFFERS do.**
  Mapped but unsent content moves the wire ts ahead of what this pusher
  sent, and its next push waits that out in pacing: at real time, on the
  twins' timeline and clock. So (`pusher_skip.rs`):
  - `skip_flv_bytes` maps EVERY dropped chunk (no timeline yet, never
    connected: nothing). Never refuse one that maps ahead of the pacing
    clock: the consumer offers the backup each chunk up to a chunk before
    the primary starts it (`feed_backup_ahead`), so the skeleton of the
    chunk in flight maps ahead legitimately. A guard that refused it
    (second review round of #467) put the backup a chunk off the primary
    for the rest of the event.
  - `skip_unsent` after a push whose FIRST connect was refused opens the
    timeline with a first session's base (1), on the twins' clock (that
    attempt's start when it anchors first), so the primary stays on the
    timeline of the backup that carried the chunk (exact when it is the
    twin's first chunk too). The tee forwards `skip_unsent` only when it
    has a backup.
  - A loop that re-pushes after a failed push (keepalive freeze, rescue
    clip) retries no earlier than `pushable::retry_not_before`: the error
    backoff and, on a mirrored endpoint, the end of the primary's MAPPED
    timeline (`timeline_end_at`), never the payload's raw ts span (the
    mapping clamps or re-anchors a glitched ts). A retry every 500 ms under
    refused connects offered the backup a 2 s payload per 0.5 s and ran
    both mappings ahead of real time (review of #467). The cost: under
    refused connects a rescue or warmup segment (~5.06 s assets) is retried
    every ~5 s, not 0.5 s. While the backup is up, viewers keep it. When
    BOTH ingests refuse (go-live, a VPS network blip), nothing is on air
    either way (the backup's own retry is the 30 s reject floor), and the
    first frames after the refusal lifts come up to ~4.5 s later.
  - **Never restart a push the backup was already offered** (the keepalive
    bridge did, once a second, see below).
  - The unsent cursor is `usize::MAX` outside a push: a push future dropped
    before its first poll maps nothing (the tee did not offer it either).
- **`close()` closes ONLY the primary**: it is the primary's reconnect hook
  after a push error, and the backup must stay up exactly then.
  `shutdown()` closes both and awaits the backup task; the rescue paths use
  it before building the next pusher on the same key (no overlap). Dropping
  the tee aborts the backup task.
- **An ingest that died stays away for a minute while its twin carries**
  (`ingest_rest.rs`, #476). YouTube joins a session that is back within
  seconds to the dead one, with the hole of the unsent chunk rest: a jump
  forward in the finished video and a jump back when it later changes over to
  the twin (54 and 11 pictures, 23.12.2026). Re-sending the chunk repeats
  pictures instead. Measure such a change on a finished YouTube video with
  numbered pictures; VPS logs and stream health were green throughout. While
  it rests, chunks only move its mapping, and the primary's calls still take
  their real time, because the consumer runs at their pace. The rest ends at
  once when the twin stops delivering.
- **No way of sending tried so far makes a change-over between the ingests
  loss-free on YouTube** (#476, 25.12.2026, variable keys). Cut 12 to 14 minutes
  into the broadcast, 5 of 6 videos lost 16 to 124 pictures at one of the two
  cuts, up to a key frame of the other ingest; cut in the first minutes, 0 of
  6. The same happens with a bare pusher and stored chunks, so it is not
  rs-delivery. An ingest that RETURNS can also repeat pictures: two broadcasts
  got the same bytes and timestamps, one video had 420 repeated, the other
  none.
  - So a test of ingest deaths needs a broadcast that has run for 12+ minutes
    and several broadcasts per variant. The tests behind the 60 s rest cut
    young broadcasts only.
  - A key fixed to 2160p is worse still: a returning session broke the video in
    5 of 5 young broadcasts, on variable keys in 0 of 9 (24.12.2026). A key's
    resolution cannot be changed, only a new key made.
  - About 30 new broadcasts a day exhaust the channel's limit
    (`userRequestsExceedRateLimit`) and block camera-box's test and ours.
  - The app judges the keys itself (`rs-api/src/youtube_key_setting.rs`,
    `GET /youtube/key-settings`): a banner names every fixed key, the endpoint
    list shows each key's verdict, and the backup does not start for a fixed
    one, the CI event included. `unknown` (channel not connected, or YouTube
    did not answer) does not stop the backup, so go-live never depends on
    YouTube's API. The verdicts come from a 10 minute cache.
- **`finish()` is the endpoint's END** (#424): the source end (#408) and the
  consumer's stop. The primary sends FCUnpublish + deleteStream and waits up to
  `FINISH_MAX_WAIT` (15 s) until the socket's unacknowledged bytes
  (`TIOCOUTQ`) are 0; then the backup is stopped. A plain close used to drop
  the 8 MB send queue: a close with unread acks is a reset, and the VOD lost
  its last ~8 s. The log line `rtmp_push: publish finished (#424)` carries
  `queued_at_start` / `waited_ms` / the outcome. The rescue switch keeps
  `shutdown()`, because it must not wait on a dead link.
- **The warmup clip ends with `finish()` too** (#424 go-live repeat,
  `warmup_push::WarmupPush`). It runs on its OWN stop channel; at buffer-ready
  `run_warmup_loop` signals it and awaits the task, which finishes the tee
  (primary unpublish + drain, backup shut down and awaited) BEFORE the
  consumer builds the content pusher on the same keys. Never go back to
  `handle.abort()`: the dropped `BackupMirror` only aborts its task without
  waiting, so the content backup publish could overlap the warmup one. Only an
  end hung past `WARMUP_STOP_MAX_WAIT` (20 s) is aborted (warn log).
  `Session::close` awaits its aborted read loop (it holds an io clone), so a
  socket is closed when close/finish return.
- **Per-chunk push log (#424):** target `chunk_push`, one line per successful
  push and ingest: `chunk_push alias=.. ingest=primary|backup chunk_id=<id|->
  first_ts=.. last_ts=.. start_unix_ms=.. end_unix_ms=..` (wire ts from
  `RtmpPusher::last_wire_span`; `-` = clip segment). The tee learns the id via
  `Pushable::label_chunk` (consumed by the next push) and `offer_ahead(id, ..)`.
  The VPS log keeps its first 10000 entries plus the newest 9999 and a gap
  line (`LogBuffer::with_head`); the host capture asks `/api/logs?limit=20000`.
  To read a go-live: grep the captured delivery log for `chunk_push` around
  `warmup publish ended cleanly`.
- **There is no pacing slowdown, ever** (owner 2026-10-26). #424 briefly added
  `slow_pacing` for the #296 refill, and YouTube flagged every refill window as
  `videoIngestionStarved` (health bad). The pusher sends at real time only.
- `repush_flv_bytes` (the re-send below) goes to the primary only: the backup
  already has that chunk.
- **The live consumer keeps the backup ONE chunk ahead** (`feed_backup_ahead`,
  review finding on #368). The tee alone offered a chunk only when the primary
  started it, so while the primary reconnected and re-sent chunk N the backup
  had nothing queued: up to ~2 s of silence on the backup, exactly while
  YouTube rolls viewers over to it. The consumer now offers N (unless it was
  the previous look-ahead) and N+1 (when the producer already queued it), and
  takes the held N+1 BEFORE the channel on its next turn (same buffer
  bookkeeping). `TeePusher::offer_ahead` counts pre-offered chunks, so
  `push_flv_bytes` skips their offer: each chunk reaches the backup once, in
  order. A non-mirroring endpoint is never touched (`mirrors()` false).
- A backup death writes `EndpointBackupPushDied` (`detail.ingest =
  "youtube_backup"`), never `EndpointRtmpPushDied`: the outage notifier
  ignores it and the CI death gates query `endpoint_rtmp_push_died` only.
  The backup's own A/V invariant edges are drained, not audited (the
  push-stage invariant episode is keyed per endpoint and belongs to the
  primary).
- State on VPS `/api/status` as `endpoints[].backup_ingest {connected,
  reconnect_count, chunks_pushed, dropped_chunks, last_error}` (omitted
  without a backup). Since #437 the host maps it
  (`delivery_status::parse_stream_health`) into `DeliveryEndpointMetrics.
  backup_ingest`, and the endpoint node shows `záloha: OK / zaostáva`
  (`leptos-ui` `store::BackupIngest::is_behind`, the ONE place the rule lives:
  disconnected, nothing pushed, or > 2 chunks behind the primary). The node also shows `preskočené: N` (VPS `skips_ahead`, the
  producer's live-edge skips) and, on a fast endpoint, the read-delay target
  control (`POST /api/v1/delivery/endpoints/fast-delay`, audited on the VPS as
  `fast_delay_set`). Playwright: `e2e/fast-endpoint-state.spec.ts`.
- Kill switch: host `delivery.youtube_backup_ingest` (default true) is sent
  per endpoint as `youtube_backup_ingest` (`build_vps_endpoint_entry`, init
  AND add); a VPS payload without it keeps the backup ON. OFF on both boxes
  by the owner's order (#470); the CI event always runs with it.
- Limit: one VPS feeds both ingests (no protection against a VPS loss), and
  the backup is fed at the primary's cadence plus one chunk, so a primary
  stuck in a 30 s write timeout starves the backup after that chunk.
- CI: the sustained YT gate asserts `e2e rtmp` backup connected, >= 80 % of
  the primary's chunks pushed in the window, and no `*Mismatch`
  configuration issue (pinned by a test-integrity step). Since #469 it also
  kills each ingest once (section 4).

## 2. Re-send the failed chunk once (`endpoint_consumer_helpers::push_chunk`)

A push that failed in a way that may have lost its chunk (`may_lose_chunk`:
transport + connect failures, and the write-timeout arm) is pushed AGAIN on
the fresh session: once, or twice when the first re-send ran on a 0 ms
reconnect (`resend_budget`: YouTube may still hold the old session and
reject it; the second try follows the 3 s short retry). Never after `AvSkewExceeded` (raised after
the whole chunk went out), `MalformedInput` or a stop. The flag rides the
telemetry of the next connect (`RtmpPushTelemetry::after_failure`). The
pusher's new mapping (base = last output + 1) keeps the wire monotonic.

**#467: a mirrored endpoint skips the re-send while its backup is in step.**
The two pushers of a YouTube endpoint must put every chunk id at the SAME wire
ts (compare `first_ts` of both `chunk_push` lines). On 17.12.2026 the primary
died 1.4 s into chunk 2834, the reconnect started a new mapping and the
re-send went out 1.4 s later than the backup's copy. YouTube then lost 65 s of
that channel's archive in ~11 s cuts. So:
- `pusher_config(mirrored)` sets `keep_mapping_on_reconnect` on BOTH pushers of
  a mirrored endpoint: a reconnect keeps base + origin (`on_fresh_session`,
  `keeps_mapping`), and the first connect still opens at wire ts 1.
- `push_chunk` asks `Pushable::mirror_carries(chunk_id)`. The tee answers
  `backup_carries`: connected and last pushed id >= chunk - 1. Then there is
  no re-send, and the primary resumes with the next chunk on its unchanged
  mapping (forward on the wire, opens on a keyframe).
- Otherwise the re-send stays (#368 no-hole). `TeePusher::repush_flv_bytes`
  starts a new primary mapping first. That double fault still shifts the
  primary against the backup.
- **The codec headers of a fresh session ride at the chunk's first media wire
  ts** (`map_media_tag`). The chunker writes them at FLV ts 0, and on a kept
  mapping ts 0 maps to the base (1): the first #469 CI run caught the primary's
  chunk 282 opening at first_ts=1 while the backup had it at 516001, the media
  itself already aligned (both ended at 517990). Loopback:
  `the_sequence_headers_after_a_reconnect_ride_at_the_twins_chunk_start`
  (AAC header only: xiu parses synthetic NALUs after an AVC config and drops
  the session).
- A gap (#437) still rebases both pushers alike, from the same base: both
  see the same ids and map the same chunks (the backup's drops as
  skeletons). `push_chunk` calls `skip_unsent` on the primary when the
  backup carries the failed chunk, so a gap right after it starts from the
  base the backup has (the primary pauses for the unsent rest the backup
  sent, as on the kept mapping without a gap).
- **The keepalive freeze push runs to its end** (`keepalive_until_chunk`):
  the escalation tick re-checks its gates without dropping the push. Before,
  past the escalation deadline (a trickling producer) the tick restarted the
  freeze every second, and the backup was offered a whole freeze per second
  while the primary sent one second of each. On a mirrored endpoint a real
  chunk waits for the freeze to run out as well: the backup sends all of
  it, and a cut would make the primary sleep the mapped rest out (up to
  ~2 s with no data, the 25.11 pause). Without a backup the chunk cuts the
  freeze at once. The producer's gap (`starvation_gap_ms`, read by the fast
  read-delay controller) ends when the chunk ARRIVES, held or not. A push
  error maps the unsent rest (`skip_unsent`) and waits `retry_not_before`,
  as does a failed rescue segment; a real chunk, a stop, the source end or
  an escalation ends that wait (without a backup too: it used to be a blind
  500 ms sleep). A freeze push with no progress for `FREEZE_PUSH_TIMEOUT`
  (the consumer's `WRITE_TIMEOUT_SECS`, 30 s) fails the same way and its
  session is closed: a session that died without a reset blocks its write
  until the kernel gives up (~15 min), and a held chunk waited that long
  (third review of #467).
- Tests: `rs-rtmp-push/tests/aligned_reconnect_loopback.rs` (twin vs broken
  pusher on real xiu), `rs-rtmp-push/tests/skip_mapping_loopback.rs` (a
  pusher that skipped chunks, or was cut mid-chunk, against a twin that
  sent everything; the skipped chunks map ahead of the skipper's clock, as
  a look-ahead backup's do, and its idle wait stays < 2 s, or xiu drops
  the publisher; a twin that connects later has the chunk due when the
  first one has it),
  `pusher_skip_tests.rs` (shared clock, glitched freeze),
  `backup_mirror_aligned_tests.rs` (the factory shares the clock),
  `backup_mirror_skip_tests.rs`, `keepalive_twin_tests.rs` (mirrored
  bridge and rescue clip under refused connects, freeze run-out, a hung
  freeze push).
- Residual edges (accepted): a double fault (no backup in step, so the
  re-send) still starts a new primary mapping. The twin that anchors later
  sends behind the shared clock until it caught up (<= 1.2x). A held
  keepalive chunk reaches the backup only after the freeze push ends (the
  push holds the pusher), so a hung primary freeze starves the backup up
  to `FREEZE_PUSH_TIMEOUT` (30 s), like the limit below.

## 3. Fast first reconnect (`rs_rtmp_push::reconnect_delay_ms`)

0 ms for the FIRST `RemoteClosed` (`consecutive_errors == 1`) after >= 60 s of
healthy push (time since the connect's first pushed chunk); a publish/connect
rejection right after such a fast retry gets one 3 s retry, not the 30 s
floor. Everything else keeps the old ladder; the #236 dead-target 30 s
override still applies.

The health clock lives in the consumer's `RtmpPushTelemetry`. An outage
rescue rebuilds the pusher, so its `Recovered` arm calls
`reset_after_rescue`, which replaces the telemetry too. Without that, the
old session's hour of health made a quick close of the NEW session a 0 ms
reconnect, past the one-minute anti-hammer rule.

## RTMP ping + ack (`session_read_loop.rs`)

xiu 0.6.5 `parse_event` knows UserControl events 0/3/4 only, so the read loop
reads a PingRequest (event 6) from the raw chunk first and answers with a
PingResponse carrying the same timestamp. Incoming Acknowledgements land in
`UpstreamSignals`; `handle_rust_push` copies the last one into the telemetry,
so the death row's `time_since_last_upstream_ack_ms` is measured. The read
loop inherits the negotiation's unpacketizer (server chunk size).
Wire test: `tests/upstream_control_loopback.rs` with the hand-rolled
`common/control_server.rs`.

## 4. CI kills an ingest on purpose (#469)

On 17.12.2026 every CI gate passed on the build whose primary reconnect broke
the twin mapping: no gate ever killed an ingest. Now the sustained YT gate
does, and a #467-class regression turns it red.

- **The hook (`rs-rtmp-push/src/fault.rs`).** `Session::connect` registers a
  `dup` of its TCP socket in the pusher's `FaultHook` (`try_clone_to_owned`,
  no `unsafe`). `sever()` takes the dup and calls `shutdown(Both)`: the
  in-flight write fails like the real death (`RemoteClosed`, `may_lose_chunk`),
  or the read loop sees EOF and poisons the session, so the next tag fails the
  same way. The registration is cleared by id when the session closes or
  drops; a stale one never disarms a newer session, and no socket stays open
  after the session. Loopback proof: `tests/fault_sever_loopback.rs` (the
  severed pusher dies mid-chunk, reconnects once, and puts the next chunk at
  the unbroken twin's wire ts).
- **Armed only for the CI event.** `EndpointConfig.fault_injection` (serde
  default false) is sent per endpoint next to `youtube_backup_ingest`
  (`VpsEndpointSwitches::for_event`, init AND add): true only when the
  event's name is `av_gate.event_name` (E2E-Test, immutable through
  PATCH /config). The VPS then keeps `IngestFaults` (one hook per ingest) in
  the endpoint stats, and `build_endpoint_pusher` installs them
  (`endpoint_pushers`): the primary pusher on the primary hook, the backup
  mirror's pusher on the backup hook. No other pusher site exists, so the
  one-factory test still covers it.
- **VPS route** `POST /api/fault/sever_ingest {alias, ingest: primary|backup}`
  behind the bearer gate: 404 unknown alias, 409 `fault_injection_disabled`,
  409 `no_live_session`, 500 `sever_failed`, 200
  `{alias, ingest, last_pushed_chunk_id, unix_ms}`. A sever writes the audit
  row `fault_injected` (detail `alias, ingest, last_pushed_chunk_id, unix_ms`)
  and the log line `fault_injected alias=.. ingest=.. last_pushed_chunk_id=..
  unix_ms=.. (#469)`.
- **Host relays.** `POST /api/v1/delivery/fault/sever-ingest {event_id, alias,
  ingest}`: LAN-only (403 `lan_only`, even with an Access JWT), 400 bad ingest,
  404 no event, 409 for any event but the CI one, all before any VPS call;
  then `forward_to_event_vps` (shared with the #437 fast-delay relay) passes
  the VPS answer through. `POST /api/v1/av-gate/session/{id}/fault {alias,
  ingest}` does the same for a `ready` av-gate session (av-gate auth, 409
  `not_ready`). Every relayed request writes the host row
  `fault_injection_requested` (detail `status`, `requester`).
- **Nothing pages.** `fault_injected` / `fault_injection_requested` are
  unclassified in the outage notifier, and a CI `E2E-*` event never pages
  anyway (`an_injected_ingest_death_never_pages`).
- **The gate (ci.yml "GATE: Sustained YT health ...").** It dot-sources
  `scripts/ci/ingest-fault.ps1` (three functions; every judgement is in the
  Python script, the pwsh moves HTTP answers into files, checks exit codes and
  makes one decision, the `no_live_session` retry; tested in real pwsh against
  a mock host + VPS by `tests/ci/test_ingest_fault_ps.py`). Every throw starts
  `FAILED: (#469)`: the step's catch blocks rethrow only `^FAILED:` and turn
  anything else into a warning, so the severs and the log check also sit
  outside any `try` (the guard pins both), and `$faultLogSample` must lie
  inside the `$samples` window (a runtime throw).
- **Assert a pwsh error by a SHORT prefix in the harness tests.** pwsh 7 wraps
  the exception display at the terminal width (`ingest-fault.ps1:97 ... faul …`
  on the next line), so a long expected message never matches the captured
  output; match `FAILED: (#469) the injected deaths do not match`, not the
  whole sentence. Sample 3 severs the primary of
  `e2e rtmp`, sample 7 (2 min later, after the primary's rest) its backup, both first in the sample so a
  tolerated YT blip's `continue` never skips them. A 409 `no_live_session`
  (the ingest is between two sessions) gets ONE retry 5 s later; any other
  refusal fails at once. Sample 11 fetches the VPS `/api/logs?limit=20000` and
  runs `ingest_fault_gate.py log`: both `fault_injected` lines (primary
  first), every chunk id pushed on both ingests at the SAME `first_ts` (the
  whole log, not only the fault window), >= 5 ids on both ingests after each
  sever, a "the backup ingest carries the failed chunk" line and no
  "re-sending the failed chunk" line for the endpoint, and each severed ingest
  away for 55-70 s with its twin pushing every chunk of that time (#476). An eviction gap after a
  sever fails the check (the window is incomplete). After the loop,
  `ingest_fault_gate.py align` re-checks the alignment over the log of the
  whole window (no fault lines needed).
- **"After the sever" is keyed on chunk ids, not line order.** The push task
  logs its carries / re-send decision and the sever handler logs
  `fault_injected`, two tasks: the decision can land a moment BEFORE the
  fault line. So the carries line must name a chunk id greater than the
  fault line's `last_pushed_chunk_id`, at most `SEVERED_SPAN` (2) past it (a
  push can complete between the handler's snapshot and the sever; a carries
  line for a later chunk belongs to a later, real death), and a re-send of any
  later id fails wherever it sits. Only a fault line without an id (`-`)
  falls back to the line order. A `fault_injected` row without an endpoint
  fails the deaths check.
- **The death gate stays strict.** `ingest_fault_gate.py deaths` pairs each
  primary `fault_injected` row with ONE `endpoint_rtmp_push_died` row of its
  endpoint within [-5 s, +30 s] and prints the excused AND the net death
  count per endpoint; the step gates on the net counts (`Get-NetPushDeaths`),
  with no arithmetic of its own. A sever with no death row, or a backup sever
  with no `endpoint_backup_push_died` row, fails: it proves the injection
  happened. Every other death still counts against the 50 / 15 min limit.
- **The third fault: a backup STALL past its queue bound (#469 line 3).**
  `FaultHook::stall(d)` sets a deadline; the pusher's per-tag loop waits
  until it (`stall_deadline`, cleared once passed), so the session stays up
  and nothing is cut. VPS `POST /api/fault/stall_ingest {alias, ingest,
  stall_ms}` (the sever's refusals, plus 400 `bad_stall_ms` outside
  1000..=25000 ms: a stall must stay under the 30 s backup write timeout, or
  it kills the session), audit row `fault_stalled` (never `fault_injected`:
  the death gate pairs those with deaths), log line `fault_stalled alias=..
  ingest=.. stall_ms=.. last_pushed_chunk_id=.. unix_ms=.. (#469)`. Host
  relay `POST /api/v1/delivery/fault/stall-ingest {event_id, alias, ingest,
  stall_ms}` (same checks as the sever relay; the requested row carries
  `fault: "stall"`). The mirror's queue-drop line names the endpoint in the
  message: `... (#437, #467): dropped=<n> alias=<a> chunk_id=<jumped-to id>`.
  The gate stalls the backup of `e2e rtmp` for 14 s at sample 12 (4 queued
  chunks of ~2 s fill in <= 10 s) and runs `ingest_fault_gate.py stall` at
  sample 25: one stall line, of the backup; a drop line after it; no eviction
  gap after it; the backup pushed the chunk it jumped to and >= 5 ids from
  there on both ingests; the whole log aligned; the PRIMARY kept real time
  from the stall on (push start minus `first_ts` spreads <= 500 ms; 24 ms in
  practice). Both in-loop calls open the sample like the severs (the guard
  pins the order `sever log stall stall-check try`).
- **The backup's 14 s hole is starvation for YouTube.** It reports
  `videoIngestionStarved` (health bad) on the stream ~90 s after the stall,
  for ~2 min: dev run 50273021417 failed exactly so, with the primary
  pushing in real time throughout. A real backup network stall reads the
  same, and viewers stay on the primary. So from the stall sample to the
  stall-check sample, `Get-StallExcusedStreams` (`ingest_fault_gate.py
  starved`) excuses that one issue on the stalled endpoint's stream, also when
  YouTube adds `bitrateLow` / `audioBitrateLow` to it (run 51196643366, at an
  unchanged 19.25 Mbps); those two alone are not excused. A bare
  bad/noData health with no issue is NOT excused (YouTube lists the issue
  first: in run 50273021417 the issue came 98 s after the stall, the bad
  health ~50 s later). The caller drops excused streams by TITLE (the status
  API has no stream id), so when any other active stream of that title
  carries anything else, nothing is excused. Any other issue or stream, and
  an inactive stream, is judged as usual. The stall check at the window's
  last sample covers the primary over the whole excused span. At least 4
  samples must follow it (runtime throw), and among them at most ONE bad
  sample (`Get-PostStallBlips`; the general one-blip tolerance alone let
  bad/good/bad pass forever). Review of 31ebc614..b8e0ab3f, fixed in the
  next RED/GREEN pair.
- **YouTube grades the stream `ok` for a while around a planned death** (run
  50401764232, and a test broadcast ~95 s after the backup's death, #476).
  From the first sever to the stall check that grade is excused on the
  severed stream, alone or with `typeUnspecified` / `audioBitrateLow` only.
- **The parsed lines have ONE golden copy:**
  `tests/ci/fixtures/vps_log_lines.json` (a `chunk_push`, a
  `fault_injected`, a carries, a re-send, a `fault_stalled` and a
  backup-drop line). rs-delivery's tests
  (`the_ci_gate_golden_lines_are_what_the_vps_writes`,
  `the_ci_gate_golden_fault_line_is_what_the_vps_writes`) assert the builders
  produce exactly those strings, and `test_ingest_fault_gate.py` asserts its
  fixture builders and the gate's regexes agree with them. Change a format in
  Rust, the golden file and the gate together. The decision lines end with
  `alias=<a> chunk_id=<id>`, because the VPS log capture keeps the message
  only.
- The VPS `/api/logs` answers NEWEST first; the script reverses it.
