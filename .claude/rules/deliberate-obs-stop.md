---
paths:
  - "crates/rs-api/src/source_end*.rs"
  - "crates/rs-api/src/obs.rs"
  - "crates/rs-delivery/src/source_end*.rs"
  - "crates/rs-delivery/src/api_source*.rs"
  - "crates/rs-delivery/src/rescue.rs"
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
     connect (the #446 clear of the instance row's end, below) and while a write of
     it is still owed; otherwise it only calls `Tracker::publisher_connected`.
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
   - `finish()`es the pusher;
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

5. **An end during an outage** (#488: the internet was away when the operator stopped, so the
   last chunks and the announcement come late). `run_outage_rescue` leaves the clip, or the
   silence, once the end has stood for a minute and the endpoint has fetched everything up to
   it (`source_end::until_it_is_over`): too few chunks may be left to count as a refill, so the
   clip would run until the auto-stop. The minute is for a false start (begun anew, stopped at
   once, begun again): only the clip's own exit brings the full buffer back. It writes
   `endpoint_source_ended` on leaving, not `rescue_recovered`: nothing came back, but the told loss
   of this output must close, or the next one is never told. An ffmpeg endpoint knows no
   end and keeps its clip.

## Auto-stop after the end (#446, owner decision 6.12.2026)

- A deliberate stop whose end the VPS accepted starts a window. When no
  publisher came back within `delivery.source_end_auto_stop_secs` (default
  1800 s, `0` disables, config snapshot: restart to apply), `SourceEndWatch`
  stops the delivery itself (`DeliveryOrchestrator::stop_after_source_end`):
  `stop_instance(.., "source_end_auto_stop")` (#449 log capture, VPS delete,
  `vps_deleted reason=source_end_auto_stop`), `delivering_activated` cleared,
  `delivering_deactivated` WS event, and a
  `delivery_auto_stopped_after_source_end` row (`trigger` watch / boot /
  failed_reaper).
- **The state lives on the instance row, never in the audit log**
  (architecture rework, ROZHODNUTÉ 6.12.; five review rounds kept finding
  lost audit rows: a full channel, a batch dropped on SQLITE_BUSY).
  `delivery_instances.source_ended_at` (RFC 3339 UTC) +
  `source_ended_chunk_id` (migration V32, `rs_core::db::source_end`). The
  window is `now - source_ended_at` of the event's NEWEST instance, so it
  belongs to one instance (a re-Start is a new row with no end) and survives
  a host restart. `source_stopped_deliberately` / `source_resumed` audit rows
  stay as a plain trail (Info, `record`); nothing reads them to decide.
- **One writer, reconciled every tick** (`source_end_mark.rs`). The watch keeps
  a desired value (`Tracker::desired`): the end at the VPS's first acceptance
  (an end already on the row wins, the earlier one), `None` on the first tick
  of a connect. Every tick reads the row and rewrites it while the two differ
  (plain awaited UPDATE). A failed write heals on the next tick and keeps the
  acceptance time. An end older than a publisher this watch saw
  (`Tracker::last_publisher`) is stale and cleared, never counted.
- **Boot reconcile and the failed reaper never stop inline.** When the row's
  end is over the window and no publisher is connected
  (`source_end_window_over`), they HAND the instance to the watch
  (`Handoffs` on the orchestrator, `source_end_handoff.rs`) and do not
  re-arm it (boot's `poll_and_init` re-init would push rescue). The watch,
  per hand-off and tick:
  - a publisher connected: re-arm what was skipped (boot: `rearm_on_boot`;
    failed reaper: `rearm_failed`), drop the hand-off; the resume clears the
    row's end;
  - inside `HANDOFF_GRACE` (60 s after the hand-off): nothing (a deploy
    restart drops the publisher for seconds);
  - the instance gone / `stopping`, or its event no longer delivers: drop;
  - otherwise stop it (trigger `boot` / `failed_reaper`); `AlreadyStopping`
    or a failed stop keeps the hand-off for the next tick.
  The failed sweep skips a handed-off row. The watch's own window stop skips
  handed-off instances and also waits `HANDOFF_GRACE` after the watch
  started, so a restart never stops before a publisher could reconnect.
- **Upgrade adoption.** The release before the rework kept the end only in
  the audit log. An instance is adopted (end = NOW, never an older time)
  when: the event delivers, the newest instance is `delivering` and existed
  when the watch started, no publisher was seen since the watch started, the
  event has a sent chunk, and OBS reports its stream output definitely
  stopped by the operator (`ObsState::stream_output_stopped`: last
  `outputState` STOPPED reached through STOPPING, the #408
  `stopped_deliberately` verdict). STOPPED straight from RECONNECTING or
  STARTED is an outage, and the connect-time `GetStreamStatus` cannot tell
  a given-up reconnect from a stop, so neither adopts.
  OBS disconnected / unknown / starting / reconnecting / outage-stopped:
  not adopted, re-checked next tick. Consequence: a restart while OBS was
  ALREADY stopped by the operator never adopts that instance (only a Stop
  seen by this process does); check the boxes after a deploy for a
  delivering event whose OBS is idle.
- **`AlreadyStopping` keeps the window**: the row's end stays, the next tick
  checks again; it ends only when the instance is `stopping` / deleted or
  the event no longer delivers. Another stop that fails before it marks the
  row (`StopTracker` claim dropped) is therefore followed by the watch's stop.
- **Never use the chunk records as the proof** that the source came back: the
  boot prunes sent chunks older than an hour (`migrations.rs`) and a wipe
  restarts the sequence at 1.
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
  and a CAS from the status the stop had read lost to them (fourth review).
  `resume_orphaned_stops` finishes it (`vps_deleted reason=orphaned_stop`,
  flag cleared when no newer or live instance) at boot (a tracked background
  task) and at the start of every failed-instance sweep; an operator Stop on
  such a row runs the teardown again.
- `stop_after_source_end` takes the INSTANCE whose window ran out and stops
  only that one, never the event's newest row at stop time (fourth review).
  It writes `delivery_auto_stopped_after_source_end` ONLY on
  `StopOutcome::Stopped`, and clears the flag + sends the WS event through
  `clear_delivering_if_no_live_instance` on the event re-read AFTER the
  teardown: a Start during the ~25 s capture made a newer instance, which
  keeps the flag.
- An outage (no deliberate stop, OBS not reporting STOPPED) never starts the
  window. Rescue and the outgoing stream speed are untouched.
- CI: the #408 gate's 210 s of dead air is far below the window; nothing in CI
  waits for the auto-stop.
- Tests: `source_end_column_tests.rs` (row survives a restart and the window
  resumes from it; failed write / clear heal next tick; boot with an old end:
  publisher inside the grace keeps it, none stops after the grace; failed
  reaper hand-off stopped / re-armed; adoption with OBS stopped, not with
  OBS reconnecting / unknown or after a publisher; `AlreadyStopping` keeps
  the window; a stale end older than a seen publisher is cleared),
  `source_end_auto_stop_tests.rs` (window edge, normal stop path and its
  reason, cancel on return, re-Start after auto-stop / manual Stop),
  `source_end_boot_tests.rs` (younger end re-armed and counted from the row,
  audit rows never decide, a connected publisher re-arms),
  `delivery_failed_reaper_tests.rs` (an answering failed row with an old end
  is handed over, not stopped inline), `delivery_stop_tests.rs`,
  `obs_output_stopped_tests.rs`, rs-core `db/source_end_tests.rs`.

## Mapping and alerts

- `delivery_mode "ended"` is `EndpointLifecycle::Ended`. It comes before the
  `stall_reason` check, because a refused push leaves a stale reason.
- No outage banner. The dashboard shows a grey node, the badge
  "UKONČENÉ (OBS zastavené)", and no stall text. `/status` `endpoint.state` is
  `ended` when every endpoint ended.
- `endpoint_source_ended` ends a told loss of that output silently
  (`Edge::OutputOver` in `notify.rs`): the live publish is over.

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
