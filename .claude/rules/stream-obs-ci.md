---
paths:
  - ".github/workflows/*.yml"
  - "scripts/ci/**"
  - "tests/ci/**"
  - "crates/rs-api/src/obs.rs"
---

# CI and stream OBS: Start/Stop streaming + reads only (#374)

Stream OBS on stream.lan is camera-box's development target. Owner directive 2026-08-30: restreamer
may only START and STOP OBS streaming. CI never kills, relaunches, schedules, reconfigures,
"restores" or records OBS. Four CI force-kills on 2026-10-06 lost camera-box's unsaved settings.

## The pieces

- **`scripts/ci/obs-ws.ps1`**: the one obs-websocket client (dot-sourced).
  - `Invoke-ObsRequest "<Type>"` is the only request path. Allowed types: StartStream,
    StopStream, GetStreamStatus, GetRecordStatus, GetVersion, GetCurrentProgramScene,
    GetStreamServiceSettings.
  - `Test-ObsReady` is the readiness logic; `Get-RigLeaseHolder` reads the #349 lease once.
- **`scripts/ci/obs-readiness-check.ps1`**: read-only fail-fast, early in each OBS job, before
  a VPS boots. It fails `stream OBS not ready (<what>) -- camera-box owns it, not touching it`
  unless:
  - exactly one obs64 runs, and the websocket answers;
  - the program scene is `Development` (camera-box issue 1380; `PRO` is never accepted);
  - the service is `rtmp_custom` -> `rtmp://<127.0.0.1|localhost|10.77.9.204|stream.lan>:1234/live`,
    any key (`$script:ObsInpointPattern` in obs-ws.ps1);
  - OBS is neither streaming nor recording.
- **`scripts/ci/obs-stream.ps1 -Action Start|Stop|Republish|AssertNotStreaming`**: the ONLY CI
  start/stop. Workflows call it only in the canonical forms (whole `run:` line, or
  `& powershell ... -Action Republish -GapSeconds N` inside a run).
  - **Start**, in one session: lease free + readiness, then `OBS_STREAMING_STARTED_BY_CI=true` to
    GITHUB_ENV, then StartStream with its response checked. A refused start writes `=false`
    (camera-box got there first: not ours). Then it waits for active and logs the effective kbps.
  - **Stop**: StopStream, then waits until OBS reports idle. It fails loudly if OBS keeps
    streaming.
  - **Republish** (the disconnect and A/V-republish gates): Stop, marker=false, N s of dead air,
    then the full Start. If camera-box took OBS during the gap, the restart is refused and
    the marker stays false. It prints the measured dead air: stop, idle, the gap, the lease read
    and readiness make it ~2-8 s longer than `-GapSeconds`.
    A held lease, a recording, or a scene/service change at the restart now FAILS the gate
    mid-run (new with #374; before, CI restarted blindly).
  - **The rig lease is a hard gate at Start.** `rig-lease-wait.ps1` (#349) still waits up to its
    budget early in the job and then proceeds. Start then FAILS on a lease that is still held
    and not stale, instead of streaming over a live camera-box run. An unreachable lease
    endpoint is still fail-open (warning).
  - **Both lease checks of a job share ONE 60-min budget.** The first records
    `RIG_LEASE_DEADLINE_EPOCH` in GITHUB_ENV; the final re-check waits up to it. Never give
    a step its own `RIG_LEASE_BUDGET_S` (test-integrity fails): a 10-min one gave up while
    camera-box held the rig 30 more minutes (main run 38530980091). Tested by
    `tests/ci/test_rig_lease_wait.py` in obs-scripts-test.
  - **Start itself waits for a hold too, up to that deadline** (`Wait-RigLeaseHolder`). Reading
    the lease free never reserves the rig: camera-box admits its run after 60 s of idle OBS and
    took it 1 s after our final re-check (main run on e3272259). So the Start steps carry
    `timeout-minutes: 63`. Republish never waits; without a recorded deadline Start does not wait.
  - **The job TAKES the lease while it streams** (camera-box contract, #349 comments
    6179376408 + 6179710985; camera-box issue 1432). `rig-lease-hold.ps1 -Action Acquire` runs
    between the final re-check and Start:
    - POST `http://dev1.local:8890/rig-lease/acquire` with `Bearer $RIG_LEASE_TOKEN` (repo secret);
    - a 409 retries inside the job's deadline, then fails naming the holder;
    - a detached `-Action Beat` copy heartbeats every 30 s;
    - `-Action Release` runs in `if: always() && env.RIG_LEASE_HELD == 'true'` after the OBS
      stop, and fails the job if a heartbeat got 404 (lease reclaimed after 180 s without a
      beat).

    - **dcontroller gives out the rig's hours (owner, 30.12.2026, dcontroller issue 445).** It
      grants the bookings; `bookings` in `rig-lease.json` is the plan, each with its start
      (`from`) and parts (`resources`). An acquire past the ceiling, too early or for another
      part gets the 403. The acquire (#458) declares
      `max_hold_s` (the job's `RIG_LEASE_HOLD_S`, 60..4500 = our standing ceiling; longer
      needs a booking), a one-line `reason` (`RIG_LEASE_REASON` + job + run) and
      `resources` [strih-snv, stream-snv]. Both readers ask only about these two
      (`?resources=`, list and address in `rig-lease-scope.ps1`): the overall `held` is any
      project's hold on any machine. The release time is acquire + hold and a heartbeat
      never moves it: the heartbeat asks `/rig-lease/extend` (+1800 s) 300 s before the hold
      ends. A 403 (`booking_required` at acquire, `extend_not_granted`) is final, never
      retried; a refused extend means the server reclaims the lease 180 s after the hold.
      Declared holds are measured (9.12.2026): deploy ~15 s (600), streaming ~14 min (1800),
      YouTube ~55 min (4200), FB (3000). A job that gets slower: raise its hold, within 4500.

    No token or an unreachable server is fail-open; 400/401 fail. `Get-RigLeaseHolder` ignores
    the job's OWN lease (same run_id/run_url and `GITHUB_JOB`), or Start and Republish would wait
    on themselves. test-integrity's rig-lease step checks Acquire < Start, Release > Stop as an
    always() step, and the secret. Tested by `tests/ci/test_rig_lease_hold.py` (14 scenarios).
    The OBS-streaming jobs run on the stream box (`[self-hosted, linux, stream-lan]` since #417), never on
    dev1.
  - **AssertNotStreaming**: read-only. It fails when OBS streams, and only warns when OBS is
    unreachable.
- **Teardown**: `if: always() && env.OBS_STREAMING_STARTED_BY_CI == 'true'`, exactly. Otherwise a
  readiness failure on "already streaming" would be followed by stopping camera-box's stream.
- **Stream identity.** The marker only says "this job started a stream once"; OBS outputs carry
  no session id.
  - Start records when OUR session began in `$RUNNER_TEMP/obs-streaming-started-at`
    (job-scoped, rewritten by every restart).
  - `outputDuration` is frames since the last (re)connect, and OBS zeroes it on EVERY
    automatic reconnect (libobs `obs_output_begin_data_capture`). So any step that kills,
    restarts or suspends Restreamer.exe while we stream must be followed by
    `obs-stream.ps1 -Action Rebaseline` (`if: always() && env.OBS_STREAMING_STARTED_BY_CI ==
    'true'`). That step is read-only. It waits out the reconnect, then re-records the start,
    but only for a session that began within `OBS_REBASELINE_WINDOW_S` (180 s) of the
    Restreamer.exe start time. A later session could be camera-box's, started after OBS
    gave up on ours: it is not adopted (exit 1), and the teardown then refuses it. If the
    output is gone, it writes marker=false. Residual: if ours is still reconnecting after
    90 s, it anchors at now. The guard enforces this after every
    restart chain. The YT job has one, after the crash gates. The crash-exhaustion gate keeps
    Restreamer down for minutes, and OBS backs off between reconnects (each wait 1.5x the
    last), so it writes `OBS_REBASELINE_WINDOW_S` = outage + 180 s to `GITHUB_ENV` (#454,
    0.29.70: a 456 s outage put the reconnect 183 s after the restart). While OBS reconnects, its
    output stays active, so no second session can start meanwhile.
  - Before StopStream, Stop-OurStream refuses an active session whose `outputDuration` is under
    half the time since that record (after the first 60 s).
  - While waiting for idle, it refuses a session whose duration dropped below the
    pre-stop value: camera-box took OBS in the gap.
  - In both cases it writes the marker false and exits 1, never stopping the newer session.
- **No inline websocket client in any workflow.** `ClientWebSocket`, `ws://` and `requestType`
  are allowed only in `scripts/ci/obs-ws.ps1`. The StartStream request is allowed only in
  obs-stream.ps1 `Start-OurStream`, and StopStream only in `Stop-OurStream`.
- **`tests/ci/test_obs_stream.py`** (ci.yml job `obs-scripts-test`, ubuntu-latest = pwsh 7, what
  the stream boxes run since #417, part of the Rust CI Gate) runs every action against a stdlib mock obs-websocket, a mock
  lease, a mock program-audio sampler (#379) and a fake `obs64` process, in 53 scenarios. It asserts:
  - the exit codes and the marker sequence;
  - that only allowlisted requests were sent (the list is read from the guard);
  - that StopStream is sent only by stop/republish;
  - that a stream or recording CI did not start is left as it was.
  The mock also checks the real obs-websocket auth hash, interleaves events, and delays the
  stop. Camera-box taking OBS during a republish gap is a scenario too. Locally: `OBS_TEST_PWSH=<pwsh> python3 tests/ci/test_obs_stream.py`
  (a portable pwsh tarball works; no install needed).
- **`/api/v1/obs/start-stream` is banned in CI.** It is fire-and-forget and skips readiness
  (`obs.rs` never awaits the reply).
- **A job never needs an OBS setting changed.** It runs on camera-box's TEST-mode encoder. If a gate
  truly needs another setting, that is a camera-box ticket, never a CI step.

## The guard (test-integrity "Verify CI never mutates stream OBS (#374)")

- `python3 scripts/ci/verify_no_obs_mutation.py` scans every SELF-HOSTED job in every workflow
  (run/with/env/uses/name, plus the job env) and every file under `scripts/`. A hosted job cannot
  reach OBS, so it is skipped; that is why a test-integrity grep pattern never self-matches.
- `--self-test` applies 91 known-bad mutations to a temp copy, and each must go red for its own
  reason. When you add a guard rule, add its mutation there.
- `requestType` is fail-closed. Only `requestType = "<Literal>"` (or the JSON
  `"requestType":"<Literal>"`) passes, plus `requestType = $requestType` inside
  `Invoke-ObsRequest`. Every call to it must pass an allowed literal.
- The structure of `Start-OurStream` is pinned: lease exit, readiness exit, marker true right
  before StartStream, marker false on a refused start.
- The `switch ($Action)` dispatcher is pinned verbatim (`DISPATCH`), and so is the number of
  `Start-OurStream`/`Stop-OurStream`/`Set-StartedMarker` occurrences: only the Start/Stop/Republish
  arms may call them. Changing the dispatcher means updating `DISPATCH` in the guard, on purpose.
- No other script may name obs-stream.ps1, Start-/Stop-OurStream, the marker or the started-at
  record. scripts/ci bans aliases, Get-Command, Invoke-Expression and `& $var` (so a scripts/ci
  helper cannot call a native tool through a variable; spell the exe out). Workflows may use an obs-stream
  `-Action` word or a computed `-File $x` only in the canonical forms.
- The guard also requires the `obs-scripts-test` job (windows, runs the mock test) and its
  Rust CI Gate wiring.
- Run it with `PYTHONDONTWRITEBYTECODE=1` locally. A stray `scripts/ci/__pycache__` is skipped,
  but do not commit one.

## Gotchas hit while building it

- **An unquoted step name containing ` #` is truncated by YAML** (`- name: Foo (read-only, #374)` parses as
  `Foo (read-only,`). Quote every step name that carries an issue ref.
- **PowerShell `"$var: text"` is a parse error** (scope-qualified variable). Write `"${var}: text"`.
- **A variable named `$...ObsWs` reads like the `obsws` client to the guard**: name the socket
  `$script:ObsSocket`.
- **Execute new OBS script code against the mock, never on the box.** Run
  `tests/ci/test_obs_stream.py` locally with a portable pwsh (dev1/dev2 have none installed),
  and in CI under pwsh 7 on ubuntu-latest. A parse check on the box is optional.
  A worktree lane's hooks refuse a bare `pwsh` command; run it through the Python harness
  (`OBS_TEST_PWSH=~/.local/pwsh74/pwsh python3 tests/ci/...`).

## Program-audio guard (#379): no room/FOH music on YouTube/FB

The program's only audio input is the FOH Dante feed (owner copyright rule). camera-box
classifies it at `http://stream-snv.lan:8891/program-audio.json` (on stream-snv itself since
22.12.2026, camera-box#1637: on the strih the sampler made camera frames late). In camera-box's EVENT mode the sampler is stopped and the endpoint answers
UNKNOWN or refuses: CI fails closed there. restreamer reads ONLY that verdict.

- **`scripts/ci/program-audio-guard.ps1`** (dot-sourced):
  - `Test-ProgramAudio` returns `$null` (OK) only when all of these hold:
    - the verdict is MEASUREMENT or SILENT;
    - `-1 <= age_s <= 10` (a clock-sync step can read slightly negative, as camera-box allows);
    - there was no FOREIGN in the last 30 s (`last_foreign_age_s`, camera-box's latch).

    **Proof of music is checked FIRST.** A FOREIGN verdict counts even when it is stale,
    and the latch beats an UNKNOWN, stale or MEASUREMENT read. That is the order of
    camera-box's reference guard (`scripts/program_audio_guard.py`).
    - Otherwise music could hide behind the one-poll tolerance: two decisions can be
      ~20-25 s apart.
    - Review of e184f6ef: `{UNKNOWN, last_foreign_age_s: 3}` was tolerated.

    Otherwise it returns a reason: FOREIGN, UNKNOWN, stale, unreachable or malformed. It
    fails closed.
  - The camera-box contract since its dev `dfccef2f8`:
    - MEASUREMENT needs a QPSK marker chain of >= 4 over 4 s;
    - the fields `markers_decoded` and `marker_chain` are additive;
    - the first 4 s after a sampler start or an NDI receive gap read UNKNOWN;
    - a MEASUREMENT without `marker_chain` (an old sampler) is UNKNOWN, on camera-box's
      side and on ours.
  - **Tolerance (ROZHODNUTE 2026-10-07).** While streaming:
    - FOREIGN, or any unexpected verdict, stops at once;
    - one UNKNOWN, stale, unreachable or malformed poll is tolerated, and the SECOND in a
      row stops (`Test-ProgramAudioTolerable`). A 4 s NDI gap does not kill a run; a real
      classifier outage stops within ~20 s;
    - 3 or more tolerated polls within any 60 s window (`PROGRAM_AUDIO_FLAP_WINDOW_S`) are
      a breach even when never two in a row (third ROZHODNUTE): a flapping classifier
      fails closed.
  - **Before StartStream it is strict.** Start-OurStream runs `Test-ProgramAudio
    -BeforeStart` right before StartStream, after readiness. That covers Start and every
    Republish.
    - Any non-OK verdict refuses the start.
    - A tolerable verdict is re-read every 2 s for up to 15 s (a startup UNKNOWN).
    - FOREIGN refuses at once, and so do an earlier breach and a dead watchdog in this job.
    - **A FOREIGN refusal at "Start OBS stream" is rig state, not a code defect.** Someone
      played sound into the program mix (main run 38869238704 attempt 1: loud audio at the
      mbc mic, 08:14-08:31Z, not ours). Read `:8891/program-audio.json`. Once it shows
      `MEASUREMENT` for a few polls with no recent FOREIGN, rerun the failed job. Never
      loosen the guard, and never play anything into the mix yourself.
    - **A timeout at "Rig lease: take it before StartStream (#349)" is rig state too.** The
      lease (dev1.local:8890) is held per JOB, not per run, so a foreign holder can take it in the
      gap between two E2E jobs of one run (camera-box `av-soak`, 8 h, run 38984897525). The
      job spends its 3600 s budget and fails before StartStream, with nothing touched. Read
      the holder and its `ttl_s` in the job log; rerun after it ends, or let the next push
      re-prove it. Peers waiting for a restreamer run must watch the GitHub run status, not
      the lease release.
  - `Set-StartedMarker` mirrors the marker into `program-audio-stream-owned`. The watchdog
    stops only OUR stream (#374). Music while the marker is false is logged and is not a
    breach: nothing of ours is live, and the next start re-checks.
  - `Start-ProgramAudioWatchdog` starts the watchdog. `Assert-NoProgramAudioBreach` and
    `Stop-ProgramAudioWatchdog` check and end it. State is kept in `$RUNNER_TEMP`
    (`program-audio-*`).
- **The watchdog is a DETACHED `Start-Process` powershell, not `Start-Job`.** A Start-Job
  dies with its step's process.
  - On Desktop it uses ShellExecute and `-WindowStyle Hidden`, so the child inherits no
    handle; an inherited stdout pipe would hold the step open.
  - On Core it redirects to files.
  - The runner's job-end cleanup reaps it.
  - **A force-cancel skips that cleanup (#349).** `gh api .../force-cancel` kills Runner.Worker
    with no job-end cleanup and no teardown step, and detached helpers live on. Run
    38745691029's lease heartbeat beat on until it was killed by hand. An orphaned watchdog is
    worse: with RUNNER_TEMP cleaned, the owned file is gone, so it reads any stream as ours. In
    EVENT mode the verdict is UNKNOWN, so it would stop the church stream every time it starts.
    So both helpers are bound to their job through `scripts/ci/job-owner.ps1`:
    - the starting step records the job's Runner.Worker (pid + start ticks, a parent-chain walk);
    - the helper reads that record ONCE at its start;
    - when that process is gone, the helper ends. The heartbeat first releases ITS own lease
      (captured at start; it never touches a newer lease id in the file) and writes the lost
      file, so a live job with a false "gone" fails at Release.
    - The watchdog exits WITHOUT any OBS stop (`Invoke-ProgramAudioOrphanExit`). It makes ONE
      attempt to cut the dead job's CI-event delivery, never the retry loop: the runner may
      already be starting the next job. From then on it writes only `program-audio-orphan.log`,
      because a breach line in the next job's RUNNER_TEMP would refuse that job's start. The
      job check runs before the heartbeat write in every loop.
    - The verifier pins all of this: the exit sits right under `if (Test-ProgramAudioJobEnded)`,
      it makes no OBS stop and no retry, the orphan flag is set before the cut, and no
      scripts/ci file except job-owner.ps1 names `CI_JOB_OWNER_PID`.
    - No Runner.Worker found on GitHub prints a `::warning::`.

    `CI_JOB_OWNER_PID` replaces the walk in the mock tests; no workflow may set it (the
    verify_program_audio_guard knob check). Any NEW detached helper must take the same record.
  - On a breach it writes the marker FIRST, then POSTs `/api/v1/obs/stop-stream`. That POST
    only QUEUES a command (`obs.rs`: 200 = queued). So the watchdog re-POSTs until
    `GET /api/v1/obs/status` reports `connected:true, streaming:false` three times in a
    row, then writes `stop CONFIRMED`. One read is not enough: that flag can read false
    while OBS still sends (right after Restreamer's OBS client connects, or while OBS
    reconnects).
  - After the confirmation it KEEPS watching while the stream is ours, and re-stops if OBS
    streams again (a lost StopStream plus an OBS reconnect). It never gives up while the
    stream is ours, because a crash gate may have Restreamer down. It keeps its heartbeat.
    A confirmed `-Action Stop` (owned=false) or the teardown ends it.
  - **A deliberate exception to "a session that is not ours is never stopped" (#374).**
    Between the watchdog's own confirmed stop and the job's OBS Stop step, owned stays
    true. Any `streaming:true` in that window is stopped again. That includes a session
    camera-box starts there, because Restreamer's status cannot tell a reconnect from a new
    session. Copyright wins: the CI event may still be delivering to a platform.
  - **The delivery cut (ROZHODNUTE 2026-10-07).** The 120 s event cache keeps sending
    already-buffered music after the OBS stop. So the breach also runs
    `Invoke-ProgramAudioDeliveryCut`:
    - `POST /api/v1/delivery/stop {event_id}`, then `POST /api/v1/events/{id}/deactivate`;
    - then it waits until `GET /api/v1/delivery/instances` lists no instance of that event.

    It normally runs right after the confirmed OBS stop. It also runs while the stop stays
    unconfirmed, and it retries until done. Every step is a line in the breach marker and a
    bullet in the step summary.
    - **Only a CI-owned E2E event is touched.** That is the job env `EVENT_NAME`, which must
      be in `$script:ProgramAudioCiEvents` (= `E2E-Test`, `E2E-FB-Test`; every name starts
      with `E2E-`). Any other name, or none, is `REFUSED`, so the church event is never cut.
    - Once our stream is over (marker false), an unfinished cut is retried for up to the
      delivery budget (`Invoke-ProgramAudioDeliveryCutUntilDone`).
    - `verify_program_audio_guard.py` pins all of this:
      - each of the two calls appears ONCE, inside that function;
      - only `Invoke-ProgramAudioBreachStop` calls it;
      - the refusal comes before any request;
      - the list equals the streaming jobs' `EVENT_NAME`s;
      - no other `scripts/ci` file uses these calls.
  - The obs-scripts-test job's timeout is 20 min: the guard suite takes ~4 min on pwsh.
  - A dead watchdog fails the assert, and so does a hung one: a heartbeat older than
    3 x poll + 20 s.
- **The stop-stream API carve-out.** The #374 guard allows it ONCE, in
  `Invoke-ProgramAudioStop` only (`CONFINED_API`). start-stream stays banned. A new guard
  script under `scripts/` that names the hunted patterns goes into `GUARD_FILES`; the scan
  otherwise flags its own source.
- **Wiring is pinned by `scripts/ci/verify_program_audio_guard.py`** (test-integrity, with
  `--self-test`). In every job that runs `-Action Start`:
  - the watchdog step comes right after the start, under
    `if: always() && env.OBS_STREAMING_STARTED_BY_CI == 'true'`;
  - a "Program-audio breach check" step follows every long step before the next long step and
    before the OBS stop. A step counts as short only when its timeout is under 10 min,
    whatever its `if:` says. No `timeout-minutes` means it can run to the job limit. When you add such a step
    to a streaming job, add a check after it;
  - an `if: always()` teardown after the OBS stop runs Stop, THEN Assert.

  No workflow may set a `PROGRAM_AUDIO_*` knob; they exist for the mock test only.
- **Gotchas.**
  - `ConvertFrom-Json` unwraps a one-element JSON array into its object. Check that the body
    starts with `{` first.
  - The `StartTime` that `Start-Process -PassThru` reports and the one `Get-Process` reports
    differ slightly. Compare pid identity with a 2 s tolerance on the ticks.
  - `"" -as [int]` is 0 and `"" -as [double]` is 0, not `$null`. A missing pid file then
    reads as pid 0 (the Idle process exists), and a missing heartbeat reads as one from 1970.
    Check for an empty string first.
  - Rewrite the small state files in place (`WriteAllText`), with retries on both the read
    and the write side. A rename-over fails on Windows while a reader holds the file open.
  - GitHub runs `shell: powershell` as `-command ". '<file>'"`, so an `exit 3` reaches the
    runner as exit 1. Tests that mimic a step can assert only zero vs non-zero.
  - A function that returns an EMPTY array returns `$null`. Use `return , @(...)` when
    empty is a real answer: "no instance left" is not "Restreamer did not answer".
  - A function that returns a ONE-element array returns the bare element. A
    `PSCustomObject` has no `.Count` on PS 5.1 (it reads `$null`), so `$rows.Count -lt 1`
    is true for one real row. Wrap the CALL: `$rows = @(Get-AuditRows "x")`. The #408
    gate missed its one `source_stopped_deliberately` row this way (run 39164865884), and
    would have missed a single `rescue_activated` too.
  - `@($null).Count` is 1. Read `$r.rows` and `$r.items` into `@()` only when they are
    non-null.
  - `@(... | ConvertFrom-Json)` can nest a JSON array as ONE element, so `.id` becomes an
    array. Flatten it with `(... | ConvertFrom-Json) | ForEach-Object { $_ }`.
  - **PS 5.1 `Invoke-WebRequest`/`Invoke-RestMethod -TimeoutSec` is not a hard bound.** It
    does not cover the body read: measured on stream.lan, `-TimeoutSec 3` waited 45 s on a
    server that stalled after its headers. One such poll froze the watchdog for 15 min (run
    37567445540, #379). The guard's only HTTP path is `Invoke-ProgramAudioHttp`
    (`HttpClient.Timeout` + `Task.Wait` bound), and the verifier rejects a raw cmdlet. Any
    other loop that must keep beating needs the same pattern.
  - On stream.lan, `dev1` resolves through LLMNR (link-local first, TTL 10 s), about 2 s per
    lookup.
  - The PS 5.1 notes above date from the Windows stream box. Since #417 both stream boxes
    run pwsh 7 on Ubuntu, so the mock tests under dev1's portable pwsh reproduce what CI
    runs; prove a scenario RED there.
  - `tests/ci/test_program_audio_guard.py "<name part>"` runs only the matching scenarios.
    Use it to prove a scenario RED on an older guard.
