---
paths:
  - "crates/rs-delivery/src/backup_mirror.rs"
  - "crates/rs-delivery/src/backup_mirror_tests.rs"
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
  skipped one chunk every ~6 (PP 25.11.2026). The mirror task tracks its own
  chunk-id continuity and starts a new pusher mapping at a gap, so a catch-up
  is a clean cut, never a 2 s pacing pause. A hung, slow or dead backup can
  never delay or fail the primary. The backup has its own pusher, 30 s write timeout and the
  primary's `reconnect_delay_ms` policy over its own streak.
- **`close()` closes ONLY the primary**: it is the primary's reconnect hook
  after a push error, and the backup must stay up exactly then.
  `shutdown()` closes both and awaits the backup task; the rescue paths use
  it before building the next pusher on the same key (no overlap). Dropping
  the tee aborts the backup task.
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
  AND add); a VPS payload without it keeps the backup ON.
- Limit: one VPS feeds both ingests (no protection against a VPS loss), and
  the backup is fed at the primary's cadence plus one chunk, so a primary
  stuck in a 30 s write timeout starves the backup after that chunk.
- CI: the sustained YT gate asserts `e2e rtmp` backup connected, >= 80 % of
  the primary's chunks pushed in the window, and no `*Mismatch`
  configuration issue (pinned by a test-integrity step).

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
- A gap (#437) still rebases both pushers alike, because both see the same ids.
- Tests: `rs-rtmp-push/tests/aligned_reconnect_loopback.rs` (twin vs broken
  pusher on real xiu) and `backup_mirror_aligned_tests.rs`.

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
