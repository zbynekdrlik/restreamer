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
   - While a publisher is connected, the tick reads no DB, except once per
     connect for the #446 resume record (below); otherwise it only calls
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
  `source_stopped_deliberately` audit row (`ts`;
  `db::audit::last_deliberate_source_end`). The resume is a fact too: the
  first tick of a connect (`Tracker::pending_resume`,
  `SourceEndWatch::note_resumed`) writes a `source_resumed` row for the
  event's current instance when it has a deliberate stop (its in-memory
  window, or a persisted stop with no resume after it). The stop counts only
  while it is the NEWER of the instance's two rows (`persisted_source_end`).
  **Never use the chunk records as the proof:** the boot prunes sent chunks
  older than an hour (`migrations.rs`) and a wipe restarts the sequence at 1,
  so "no chunk after `ended_at_chunk_id`" would stop a delivery whose OBS came
  back (third review). The tracker keeps `seeded_for` across a connect: an
  instance whose publisher was seen is never re-seeded from its old row.
  **Upgrade guard:** a stop row written by code older than the resume record
  has no resume after it even when OBS came back, so only stop rows carrying
  `"resume_tracked": true` (`db::audit::deliberate_stop_detail`) count; an
  older row is ignored, and the first boot after an upgrade (the deploy
  restart) never stops a delivery on it. The rig is often switched off right after the
  program (2.12., event 9396: stop 19:37 UTC, rig off 19:51, VPS ran ~3 days):
  - boot reconcile and the failed-instance reaper (an answering `failed` row
    of a delivering event) STOP the delivery when that stop is older than the
    window (`source_end_window_over`), instead of re-arming it;
  - a younger one is re-armed, and the watch reads the row back once per
    instance (`Tracker::seed`, `ended_carry`) and keeps counting from the
    persisted time, not from the boot.
- **Fifth review (#446):**
  - The stop row and the `source_resumed` row are DECISION rows: written with
    `rs_core::audit::record_awaited` (waits for channel room), never
    `record`, which drops Info rows when the 1024 channel is full. A lost
    resume made a later boot stop a wanted delivery. Both stay on the channel
    (not a direct DB insert) so the resume always lands after the stop it
    closes. A failed resume write is retried next tick.
  - **Upgrade while OBS is already stopped:** the watch's seed of an instance
    (no publisher now, none seen for it) adopts a stop row of the older
    release (`db::audit::last_untracked_deliberate_stop`, still the newest
    stop/resume row): `source_end_auto_stop::adopt_untracked_stop` writes a
    new-shape row now (`adopted_from_ts`) and the window starts NOW, never
    from the old row's time (the deploy restart itself drops the publisher
    for seconds). A publisher seen first (`resume_noted`) never adopts it.
  - The watch ends the window on ANY stop outcome (`Stopped`,
    `AlreadyStopping`: the stop in flight owns the teardown, `NoInstance`);
    only a failed stop is retried (`stop_after_source_end_outcome`).
  - `source_end_window_over` is `None` while the ingest publisher is
    connected (`DeliveryOrchestrator::publisher_connected`, wired by
    `AppState` via `set_inpoint`): boot and the failed reaper re-arm, the
    watch records the resume.
  - Tests: `source_end_review_tests.rs`.
- **Stops are deduplicated in memory, never by a persistent claim**
  (`delivery_stop.rs`, third review). `StopTracker` holds the instances whose
  stop is in flight in this process (an `InFlight` guard leaves the set on
  drop, also on an error or a dropped future). A stop that finds its instance
  in flight returns `StopOutcome::AlreadyStopping`; no instance left is
  `NoInstance`; only `Stopped` did the teardown. The row is still marked
  `stopping`, but only as a recovery fact: a stop that dies after it
  (power-off during the ~25 s capture, a DB error) leaves a `stopping` row
  with no owner. The mark overwrites ANY status but `deleted`
  (`db::mark_delivery_instance_stopping`, after the poll task is aborted):
  `poll_and_init` and the health monitor write the status unconditionally,
  and a CAS from the status the stop had read lost to them, so an operator
  Stop during the spawn deleted nothing and the VPS billed on (fourth
  review). Only a `deleted` row (the failed reaper's claim, Start's stale
  cleanup: both delete the VPS themselves) makes the stop back off.
  `resume_orphaned_stops` finishes it (`vps_deleted reason=orphaned_stop`,
  flag cleared when no newer or live instance) at boot (a tracked background
  task) and at the start of every failed-instance sweep; an operator Stop on
  such a row runs the teardown again. Before, every later Stop returned Ok
  and boot, the failed reaper and the #352 reaper all skipped the row.
- `stop_after_source_end` takes the INSTANCE whose window ran out (watch,
  boot and the failed reaper all name it) and stops only that one, never the
  event's newest row at stop time: an operator Start after the verdict is
  never stopped (fourth review). It writes
  `delivery_auto_stopped_after_source_end` ONLY on `StopOutcome::Stopped`,
  and clears the flag + sends the WS event through
  `clear_delivering_if_no_live_instance` on the event re-read AFTER the
  teardown: a Start during the ~25 s capture made a newer instance, which
  keeps the flag. An auto-stop that meets a stop in flight, or no
  instance, claims nothing.
- Boot reconcile spawns the source-end stop into the same tracked background
  set (`StopTracker::spawn`, result logged): boot never waits for the capture
  and the Hetzner delete before the #352 sweep. Tests wait with
  `join_background_stops`.
- A publisher that connects resets the tracker and so cancels it. An outage
  (no deliberate stop) never starts the window.
- CI: the #408 gate's 210 s of dead air is far below the window; nothing in CI
  waits for the auto-stop.
- Tests: `source_end_auto_stop_tests.rs` (window edge, normal stop path and
  its reason, cancel on return, re-Start after auto-stop / manual Stop, the
  resume record once per connect, a resumed stop never re-read at a later
  outage), `source_end_boot_tests.rs` (boot: older stop stopped whatever the
  chunks say, younger resumes the window, a resume with pruned chunks keeps
  it, a pre-#446 stop row without `resume_tracked` is ignored),
  `delivery_failed_reaper_tests.rs` (answering failed row with an old
  deliberate stop is stopped, not re-armed), `delivery_stop_tests.rs` (two
  concurrent stops with the first held in the capture by a delayed
  `/api/logs`: one delete; orphaned `stopping` row finished by an operator
  Stop, boot and the sweep; a stop in flight left alone; the auto-stop
  claims nothing on `AlreadyStopping` / `NoInstance`; a Stop while a task
  flips the status `booting`/`initializing` still deletes the VPS; the
  auto-stop stops only its own instance and keeps a newer one's flag).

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
