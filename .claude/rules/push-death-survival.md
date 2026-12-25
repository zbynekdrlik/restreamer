---
paths:
  - "crates/rs-delivery/src/pushable.rs"
  - "crates/rs-delivery/src/endpoint_consumer_helpers.rs"
  - "crates/rs-delivery/src/endpoint_task.rs"
  - "crates/rs-delivery/src/endpoint_task_resend_tests.rs"
  - "crates/rs-delivery/src/endpoint_rtmp_url.rs"
  - "crates/rs-delivery/src/fast_keepalive_escalation.rs"
  - "crates/rs-delivery/src/rtmp_push_telemetry.rs"
  - "crates/rs-delivery/src/rust_rescue_push.rs"
  - "crates/rs-delivery/src/rescue.rs"
  - "crates/rs-delivery/src/warmup_push.rs"
  - "crates/rs-delivery/src/chunk_push_log.rs"
  - "crates/rs-delivery/src/ingest_fault.rs"
  - "crates/rs-delivery/src/api_fault.rs"
  - "crates/rs-rtmp-push/src/error.rs"
  - "crates/rs-rtmp-push/src/session_read_loop.rs"
  - "crates/rs-rtmp-push/src/session_finish.rs"
  - "crates/rs-rtmp-push/src/fault.rs"
  - "crates/rs-rtmp-push/tests/reconnect_mapping_loopback.rs"
  - "crates/rs-rtmp-push/tests/fault_sever_loopback.rs"
  - "crates/rs-api/src/delivery_fault.rs"
  - "scripts/ci/ingest_fault_gate.py"
  - "scripts/ci/ingest-fault.ps1"
  - "tests/ci/test_ingest_fault_gate.py"
  - "tests/ci/test_ingest_fault_ps.py"
  - "tests/ci/fixtures/vps_log_lines.json"
---

# Push-death survival: re-send, fast reconnect, one connection (#368, #470)

A platform ends an RTMP session now and then (`Broken pipe` after 44 min,
2026-10-15). Before #368 that cost ~3.2 s of gap plus a ~2 s hole in the content.

## One connection per output, no backup ingest (owner, 25.12.2026, #470)

Do not bring a second (backup) ingest back. It was built and reworked twice
(#368, #467, #476), and no way of sending made a change-over between the two
loss-free: 5 of 6 broadcasts lost 16 to 124 pictures when an ingest was cut 12
to 14 minutes in, 0 of 6 in the first minutes, also with a bare pusher and
stored chunks. Both ingests came from one server, so it never covered the loss
of that server. A test of ingest deaths needs broadcasts older than 12 minutes,
several per variant; about 30 new ones a day exhaust the channel's limit
(`userRequestsExceedRateLimit`) and block camera-box's test and ours.

On a key fixed to 2160p a session that came back broke the video in 5 of 5
broadcasts, on variable keys in 0 of 9 (24.12.2026, #476). That was measured with
two ingests; a single connection that returns on a fixed key was not measured. A
key's resolution cannot be changed, only a new key made.

## Rules of the push path

- **`build_endpoint_pusher` (`pushable.rs`) is the ONE place a live, rescue or
  warmup pusher is built.** `every_rust_pusher_is_built_by_the_one_factory`
  scans the sources. A site of its own would miss the CI fault hook.
- **Re-send (`push_chunk`).** A push that may have lost its chunk
  (`may_lose_chunk`, and the write timeout) is pushed AGAIN on the fresh
  session: once, or twice when the first re-send ran on a 0 ms reconnect
  (`resend_budget`: YouTube may still hold the old session and reject it). Never
  after `AvSkewExceeded` (the whole chunk went out), `MalformedInput` or a stop.
- **New mapping.** A reconnect and a chunk-id gap (`ChunkContinuity`, #437) each
  start one at the last output + 1, so the wire never goes back or pauses. A
  re-send, a clip segment and a freeze are no live chunks and never a gap.
- **Fast first reconnect (`reconnect_delay_ms`).** 0 ms for the FIRST
  `RemoteClosed` after >= 60 s of healthy push; a rejection right after it gets
  one 3 s retry, not the 30 s floor. A rescue rebuilds the pusher, so
  `reset_after_rescue` replaces the telemetry too; the old session's healthy
  hour would otherwise allow a 0 ms reconnect of the new one.
- **`close()` is the reconnect hook, `finish()` the END** (#424: source end,
  stop, end of the warmup clip): unpublish, then wait up to `FINISH_MAX_WAIT`
  until the kernel has sent everything. A plain close resets the socket and the
  VOD lost its last ~8 s. The warmup clip ends BEFORE the consumer builds the
  content pusher on the same key; never abort its task.
- **There is no pacing slowdown, ever** (owner 2026-10-26): YouTube flagged every
  slowed window as `videoIngestionStarved`.
- **Keepalive freeze.** The escalation tick re-checks its gates without
  restarting the running freeze push; a real chunk cuts it at once. A freeze
  with no progress for `FREEZE_PUSH_TIMEOUT` fails and its session is closed: a
  session that died without a reset blocks its write for ~15 min.
- **Ping and ack (`session_read_loop.rs`).** xiu 0.6.5 parses UserControl events
  0/3/4 only, so the read loop reads a PingRequest from the raw chunk and answers
  it itself. The last Acknowledgement goes into the death row.
- **Push log (#424).** Target `chunk_push`, one line per successful push
  (`chunk_id=-` = a clip segment; a freeze is not logged). The VPS log keeps its
  first 10000 and newest 9999 entries and a gap line; ask
  `/api/logs?limit=20000`, newest first.

## CI kills the ingest on purpose (#469)

The sustained YT gate severs `e2e rtmp` once, because on 17.12.2026 a build with
a broken reconnect passed every gate.

- **Hook (`rs-rtmp-push/src/fault.rs`).** The session registers a `dup` of its
  socket; `sever()` shuts it down, so the in-flight write fails like the real
  death. Armed only for the event named `av_gate.event_name`
  (`fault_injection_enabled`, init AND add).
- **Routes.** VPS `POST /api/fault/sever_ingest {alias}`; host
  `POST /api/v1/delivery/fault/sever-ingest {event_id, alias, ingest}` (LAN only)
  and `POST /api/v1/av-gate/session/{id}/fault {alias, ingest}`. `ingest` accepts
  `primary`; `backup` gets a 400 with the reason, because camera-box's script
  still offers it. Nothing pages (`an_injected_ingest_death_never_pages`).
- **Gate.** Sample 3 severs, sample 11 judges the VPS log
  (`ingest_fault_gate.py log`: one fault line, the failed chunk re-sent, no chunk
  id missing in the whole log, the wire going on where it was cut, back within
  10 s and in real time at the end).
  `deaths` excuses exactly the one planned death; every other one counts.
  Between the two samples YouTube's grade `ok` of that stream is excused
  (`severed`), never a real issue.
- **Ids, not line order.** The push task logs its re-send and the handler its
  fault line, two tasks: match on the chunk id after `last_pushed_chunk_id`.
- **In `ingest-fault.ps1` every throw starts `FAILED: (#469)`** and the calls sit
  outside any `try`: the step's catch blocks rethrow only `^FAILED:`. In the
  tests match a SHORT prefix, because pwsh 7 wraps the message at the terminal
  width.
- **The parsed log lines have ONE golden copy,**
  `tests/ci/fixtures/vps_log_lines.json`, asserted by the rs-delivery tests and
  the Python tests. Change Rust, the file and the gate together.
