---
paths:
  - "crates/rs-api/src/source_end*.rs"
  - "crates/rs-api/src/obs.rs"
  - "crates/rs-delivery/src/source_end*.rs"
  - "crates/rs-delivery/src/api_source*.rs"
  - "crates/rs-delivery/src/fast_keepalive_escalation.rs"
  - "crates/rs-delivery/src/endpoint_producer.rs"
---

# A deliberate OBS stop ends the destinations, not rescue (#408)

Owner decision 2026-10-18: when the operator stops the stream in OBS (OBS stays
connected), restreamer plays the buffer out and then simply stops sending. No
outage clip and no outage alert. A crash, a lost obs-websocket or an OBS
reconnect keeps the outage path (keepalive, rescue, alerts).

## What "deliberate" is

- **The RTMP end reason cannot tell.** The ingest logs `publisher_closed` for a
  clean stop and for a drop or xiu's 2 s read timeout. xiu's `session.run()`
  even returned `Err` for a real deliberate stop (stream-pp, 2026-10-18).
- **The signal is obs-websocket `outputState`.**
  - `outputActive` alone is false for STOPPED and for RECONNECTING alike: only
    STARTED/RESUMED/RECONNECTED are active (obs-websocket
    `GetOutputStateActive`).
  - `obs::stopped_deliberately_after` sets the verdict only on STOPPED right
    after STOPPING. libobs signals "stopping" only for a user/API stop
    (`obs_output_stop`, `obs_output_force_stop`).
  - STOPPED straight from STARTED, RECONNECTED or RECONNECTING is
    `obs_output_signal_stop` with an error: an encoder failure, a link OBS will
    not reconnect, or reconnects given up. That is an outage (review of #408).
  - `ObsState::mark_disconnected` (websocket lost, `ExitStarted`) clears it.
- **The OBS stop must coincide with the ingest disconnect** (`MATCH_WINDOW`,
  10 s; `ObsState::stopped_at`). The verdict alone would stay true for hours
  after an operator stop, and the next publisher that drops (CI's ffmpeg in
  the E2E Streaming job, with OBS idle) would then be taken for a deliberate
  stop instead of an outage.

## The flow

1. **Host** (`rs-api/src/source_end.rs`, `SourceEndWatch`, 2 s tick, spawned by
   `serve`). `Tracker::due` announces when all of these hold: the event is
   delivering; the ingest has been gone for `SETTLE` (2 s); OBS is connected and
   stopped on purpose within `MATCH_WINDOW` of that disconnect; and the event has
   no pending upload.
   - The deliberate stop is LATCHED at the first tick of the disconnect: an
     operator who stops the stream and quits OBS within seconds still gets an end.
   - While a publisher is connected, the tick reads no DB at all; it only calls
     `Tracker::publisher_connected`.
   - The end is `get_last_sent_sequence_for_event`, the last chunk on S3.
   - A late chunk re-announces it. A reconnecting publisher resets the tracker.
   - A refused POST is retried next tick and writes no audit row.
   - One `source_stopped_deliberately` row is written per stop.
2. **VPS** `POST /api/source {ended_at_chunk_id}` (`api_source.rs`, behind the
   bearer gate) sets the event's `SourceEnd`. It lives on the `DiskCache`, so
   every endpoint shares it through `BufferState::with_source_end`.
   - It returns 409 `stale` when a producer already fetched a later chunk,
     because the source is live again.
   - It returns 409 `no_event` before `/api/init`.
3. **Consumer.** `keepalive_until_chunk` returns `SourceEnded` before any freeze
   or rescue once the endpoint delivered the end. It checks at entry and at the
   top of each loop, before the escalation gate.
   `source_end::idle_until_resume` then:
   - sets `delivery_mode = "ended"` and writes `endpoint_source_ended`;
   - holds the **freeze tail** (#424, `source_end_tail.rs`): 20 s of the last
     keyframe repeated (at most the live bitrate) plus AAC-LC silence, pushed in
     ~1 s segments on the live publish. YouTube drops the last ~9-14 s before an
     unpublish (also OBS-direct: camera-box A/B, VOD `wISCgipxLoo`, 14.3 s), so
     the loss falls on the padding. A chunk mid-tail cuts it and resumes. No
     tail (logged warn) without a keyframe chunk, after a codec change, or for
     audio other than AAC-LC mono/stereo;
   - `finish()`es the pusher (primary + YouTube backup);
   - waits on `rx`.
   - `endpoint_task` keeps `last_keyframe_chunk` next to `last_chunk_bytes`.

   The next chunk rebuilds the pusher (`build_endpoint_pusher`), writes
   `endpoint_source_resumed`, and runs `reset_after_rescue` (a new session).
4. **Producer.** A miss past the end sets no `chunk_gap` stall and no fast
   read-delay growth.
   - The skip-ahead probe still runs. If the end's next chunk was abandoned
     (`upload_failed_permanently`), the probe finds the chunks after it.
     Without the probe, every endpoint would wait forever (review of #408).
   - `note_fetched` on every sent chunk clears the end when a chunk past it
     arrives.
   - A buffered endpoint resumes at the live edge with no cushion. Nothing
     rebuilds it within the event: the push never runs slower than real time
     (#424). Rescue used to hold it about 120 s first.

## Auto-stop after the end (#446, owner decision 6.12.2026)

- A deliberate stop whose end the VPS accepted starts a window
  (`Tracker::accepted_at` -> `ended_for`). When no publisher came back within
  `delivery.source_end_auto_stop_secs` (default 1800 s, `0` disables, config
  snapshot: restart to apply), `SourceEndWatch` stops the delivery itself
  (`DeliveryOrchestrator::stop_after_source_end`):
  `stop_delivery_with_reason(.., "source_end_auto_stop")` (#449 log capture,
  VPS delete, `vps_deleted reason=source_end_auto_stop`),
  `delivering_activated` cleared, `delivering_deactivated` WS event, and a
  `delivery_auto_stopped_after_source_end` row (standalone Discord heads-up,
  `trigger` watch / boot / failed_reaper).
- **The window belongs to ONE delivery instance** (`Tracker::ended_instance`).
  A re-Start is a new instance and never inherits it, so an operator who
  starts again after the auto-stop or after a manual Stop is not stopped by
  the old window; only a NEW deliberate stop starts a new one. The auto-stop
  that fired drops the window (`Tracker::end_window`).
- **The window survives a host restart.** Its fact is the instance's
  `source_stopped_deliberately` audit row (`ts`, `ended_at_chunk_id`;
  `db::audit::last_deliberate_source_end`). A chunk of the event past
  `ended_at_chunk_id` means OBS published again: the row no longer counts
  (`persisted_source_end`). The rig is often switched off right after the
  program (2.12., event 9396: stop 19:37 UTC, rig off 19:51, VPS ran ~3 days):
  - boot reconcile and the failed-instance reaper (an answering `failed` row
    of a delivering event) STOP the delivery when that stop is older than the
    window (`source_end_window_over`), instead of re-arming it;
  - a younger one is re-armed, and the watch reads the row back once per
    instance (`Tracker::seed`, `ended_carry`) and keeps counting from the
    persisted time, not from the boot.
- `stop_delivery_with_reason` claims the row `-> stopping` with
  `claim_delivery_instance_status` (CAS from the status it read; a row already
  `stopping` is another stop in flight): of an operator Stop and the auto-stop
  at the same moment, only one captures the log and deletes the VPS.
- A publisher that connects resets the tracker and so cancels it. An outage
  (no deliberate stop) never starts the window.
- CI: the #408 gate's 210 s of dead air is far below the window; nothing in CI
  waits for the auto-stop.
- Tests: `source_end_auto_stop_tests.rs` (window edge, normal stop path and
  its reason, cancel on return, re-Start after auto-stop / manual Stop, two
  concurrent stops), `source_end_boot_tests.rs` (boot: older stop stopped,
  younger resumes the window, newer chunk keeps it), `delivery_failed_reaper_tests.rs`
  (answering failed row with an old deliberate stop is stopped, not re-armed).

## Mapping and alerts

- `delivery_mode "ended"` is `EndpointLifecycle::Ended`. It comes before the
  `stall_reason` check, because a refused push leaves a stale reason.
- No outage banner. The dashboard shows a grey node, the badge
  "UKONČENÉ (OBS zastavené)", and no stall text. `/status` `endpoint.state` is
  `ended` when every endpoint ended.
- `endpoint_source_ended` is an `Endpoint` scope end in `notify.rs`: the live
  publish is over.

## Limits

- The ffmpeg pusher path keeps the old behaviour (#212 removes it).
- An announcement later than the escalation (about 10 s after the last chunk on
  a fast endpoint) is not undone. Normally it lands 2-4 s after the stop.
- Box without the OBS client (`obs.enabled=false`): the outage path, as before.

## Tests

- `rs-api` `source_end_tests.rs`: the Tracker; the watch against a wiremock VPS
  on `vps_port` with `ObsClient::with_state`.
- `obs.rs`: verdict table and event sequences.
- `rs-delivery`:
  - `source_end_tests.rs`;
  - `api_source_tests.rs`;
  - `source_end_loop_tests.rs`: keepalive with a recording pusher, plus the real
    `endpoint_loop` with a growing fetcher; buffered and fast both end and resume
    with 0 `RescueActivated`.
- CI gate "a deliberate OBS stop ends every endpoint without rescue (#408)" (OBS
  job):
  - a checked Republish with 210 s of dead air, which must outlast the deepest
    cache;
  - every endpoint `ended`, then `resumed`;
  - 0 `rescue_activated`.
- Playwright `source-ended.spec.ts` (mock scenario `source-ended`).
