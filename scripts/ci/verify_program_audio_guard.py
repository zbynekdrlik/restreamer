#!/usr/bin/env python3
"""#379 guard: every CI StartStream is gated by the program-audio check, and every
job that streams OBS runs the watchdog, its breach checks and its teardown.

Owner copyright rule: no room/FOH music on YouTube/Facebook. The runtime pieces live
in scripts/ci/program-audio-guard.ps1 (tested by tests/ci/test_program_audio_guard.py);
this file pins their WIRING, which no runtime test can see:

  * obs-stream.ps1 dot-sources the guard, and EVERY StartStream request in it is
    immediately preceded by `$why = Test-ProgramAudio -BeforeStart` (which also
    refuses after an earlier breach or a dead watchdog) + an exit on its verdict
    (only the started marker may sit between them). The #374 guard
    (verify_no_obs_mutation.py) already confines StartStream to obs-stream.ps1
    Start-OurStream and bans the start-stream API, so this covers every start site:
    `-Action Start` and every `-Action Republish`;
  * in every workflow job that runs `obs-stream.ps1 -Action Start`:
      - the very next step starts the watchdog, under
        `if: always() && env.OBS_STREAMING_STARTED_BY_CI == 'true'`;
      - every LONG streaming step (timeout-minutes >= 10, or NO timeout-minutes: it
        may run to the job limit) is followed by a breach check before the next
        long step and before the OBS stop. Only a step with a timeout under 10
        minutes is short, whatever its `if:` says;
      - after the OBS stop, an `if: always()` teardown stops the watchdog and then
        asserts no breach;
      - no watchdog / check / teardown step is continue-on-error;
  * no workflow sets a PROGRAM_AUDIO_* knob or CI_JOB_OWNER_PID (they exist for the mock
    tests only; the latter would bind the detached helpers to the wrong process, #349);
  * the obs-scripts-test job runs the guard's mock test.

The checks parse the YAML (job/step structure), so the step that runs this file can
never self-match (#325). `--self-test` applies known-bad edits to a temp copy; each
must go red for its own reason, and the clean copy must pass.
"""

from __future__ import annotations

import argparse
import re
import shutil
import sys
import tempfile
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
from verify_no_obs_mutation import function_spans, norm_if, owner_at, strip_comments  # noqa: E402  (#374 helpers)

WORKFLOWS = Path(".github/workflows")
CI = WORKFLOWS / "ci.yml"
SCRIPTS = Path("scripts")
OBS_STREAM = Path("scripts/ci/obs-stream.ps1")
GUARD = Path("scripts/ci/program-audio-guard.ps1")
MOCK_TEST = "python tests/ci/test_program_audio_guard.py"

PS = "pwsh -NoProfile -File scripts/ci/"
START_RUN = PS + "obs-stream.ps1 -Action Start"
STOP_RUN = PS + "obs-stream.ps1 -Action Stop"
STARTED_IF = "always() && env.OBS_STREAMING_STARTED_BY_CI == 'true'"
DOT_SOURCE = ". scripts/ci/program-audio-guard.ps1"
LONG_MINUTES = 10
GUARD_FUNCS = ["Test-ProgramAudio", "Start-ProgramAudioWatchdog", "Assert-NoProgramAudioBreach",
               "Stop-ProgramAudioWatchdog"]
GATED_START = re.compile(
    r'\$why = Test-ProgramAudio -BeforeStart[ \t]*\n[ \t]*if \(\$why\) \{ [^\n]*\bexit 1 \}[ \t]*\n'
    r'[ \t]*Set-StartedMarker "true"[ \t]*\n[ \t]*\$resp = Invoke-ObsRequest "StartStream"')
START_LITERAL = re.compile(r"""["']StartStream["']""")


def run_lines(step: dict) -> list[str]:
    return [l.strip() for l in strip_comments(str(step.get("run") or "")).splitlines() if l.strip()]


def is_call(step: dict, func: str) -> bool:
    lines = run_lines(step)
    return bool(lines) and lines[0] == DOT_SOURCE and func in lines[1:]


def check_obs_stream(root: Path) -> list[str]:
    path = root / OBS_STREAM
    if not path.is_file():
        return [f"{OBS_STREAM} is missing"]
    code = strip_comments(path.read_text(encoding="utf-8"))
    errs = []
    if not re.search(r'(?m)^\. \(Join-Path \$PSScriptRoot "program-audio-guard\.ps1"\)$', code):
        errs.append(f"{OBS_STREAM}: must dot-source program-audio-guard.ps1 at top level")
    starts = len(START_LITERAL.findall(code))
    gated = len(GATED_START.findall(code))
    if starts == 0:
        errs.append(f"{OBS_STREAM}: no StartStream request found (anchor missing)")
    elif gated != starts:
        errs.append(f"{OBS_STREAM}: {starts - gated} of {starts} StartStream request(s) are not immediately preceded by "
                    "`$why = Test-ProgramAudio` + an exit on its verdict (only the started marker may sit between)")
    return errs


SAMPLER_DEFAULT = "http://stream-snv.lan:8891/program-audio.json"


def check_guard_file(root: Path) -> list[str]:
    path = root / GUARD
    if not path.is_file():
        return [f"{GUARD} is missing"]
    code = strip_comments(path.read_text(encoding="utf-8"))
    errs = [f"{GUARD}: function {f} is missing" for f in GUARD_FUNCS
            if not re.search(rf"(?m)^function {re.escape(f)}\b", code)]
    # Every HTTP call goes through the hard-bounded Invoke-ProgramAudioHttp: PS 5.1's
    # -TimeoutSec does not bound the body read, and a hung watchdog leaves the stream
    # unguarded (run 37567445540).
    for raw in sorted(set(re.findall(r"Invoke-(?:WebRequest|RestMethod)\b", code, re.I))):
        errs.append(f"{GUARD}: {raw} has no hard time bound (PS 5.1 -TimeoutSec skips the body read); "
                    "use Invoke-ProgramAudioHttp")
    # camera-box#1584: strih-snv renumbers (10.77.9.202 -> 10.77.9.22) and the router moves
    # its DNS name with it. A typed-in IP default loses the sampler on the move; the name
    # follows it (Get-ProgramAudioFetchUrl resolves it once and drops the pin when unreachable).
    m = re.search(r"(?ms)^function Get-ProgramAudioUrl\b.*?^\}", code)
    defaults = re.findall(r'return "(http://[^"]+)"', m.group(0)) if m else []
    if defaults != [SAMPLER_DEFAULT]:
        errs.append(f"{GUARD}: Get-ProgramAudioUrl must default to {SAMPLER_DEFAULT} (the router name "
                    f"follows a strih-snv renumbering, camera-box#1584), found {defaults}")
    return errs


def long_step(step: dict) -> bool:
    t = step.get("timeout-minutes")
    bounded_short = isinstance(t, (int, float)) and not isinstance(t, bool) and t < LONG_MINUTES
    # A short `if: always()` cleanup step is not a streaming step; an always() step that
    # can run long is (adding always() must not buy a long step out of its check).
    return not bounded_short


def check_job(job_name: str, job: dict) -> list[str]:
    steps = job.get("steps") or []
    where = f"ci.yml {job_name}"
    starts = [i for i, s in enumerate(steps) if "\n".join(run_lines(s)) == START_RUN]
    if not starts:
        return []
    errs: list[str] = []
    start = starts[0]
    stops = [i for i, s in enumerate(steps) if "\n".join(run_lines(s)) == STOP_RUN]
    stop = stops[-1] if stops else len(steps)
    if not stops:
        errs.append(f"{where}: streams OBS but has no OBS stop step (anchor missing)")
    nxt = steps[start + 1] if start + 1 < len(steps) else {}
    if not is_call(nxt, "Start-ProgramAudioWatchdog"):
        errs.append(f"{where}: the step right after the OBS start must start the program-audio watchdog")
    elif norm_if(nxt.get("if")) != STARTED_IF:
        errs.append(f"{where}: the watchdog start needs exactly `if: {STARTED_IF}` (got `{norm_if(nxt.get('if'))}`)")
    pending: str | None = None
    for i in range(start + 1, stop):
        s = steps[i]
        name = str(s.get("name") or f"step {i}")
        if is_call(s, "Assert-NoProgramAudioBreach"):
            pending = None
            continue
        if long_step(s):
            if pending:
                errs.append(f"{where}: long streaming step `{pending}` has no program-audio breach check before `{name}`")
            pending = name
    if pending:
        errs.append(f"{where}: long streaming step `{pending}` has no program-audio breach check before the OBS stop")
    teardown = [i for i, s in enumerate(steps) if is_call(s, "Stop-ProgramAudioWatchdog")]
    if not teardown:
        errs.append(f"{where}: no teardown step stops the program-audio watchdog")
    for i in teardown:
        s = steps[i]
        lines = run_lines(s)
        if i < stop:
            errs.append(f"{where}: the watchdog teardown must come after the OBS stop step")
        if norm_if(s.get("if")) != "always()":
            errs.append(f"{where}: the watchdog teardown needs exactly `if: always()` (got `{norm_if(s.get('if'))}`)")
        if "Assert-NoProgramAudioBreach" not in lines or \
                lines.index("Assert-NoProgramAudioBreach") < lines.index("Stop-ProgramAudioWatchdog"):
            errs.append(f"{where}: the watchdog teardown must stop the watchdog, THEN assert no breach")
    for i, s in enumerate(steps):
        if any(is_call(s, f) for f in GUARD_FUNCS[1:]) and s.get("continue-on-error"):
            errs.append(f"{where}: program-audio step `{s.get('name')}` may not be continue-on-error")
    return errs


def knob_errors(wf_name: str, wf: dict) -> list[str]:
    errs = []

    def scan(label: str, obj: object) -> None:
        text = yaml.safe_dump(obj) if obj else ""
        if "PROGRAM_AUDIO_" in text:
            errs.append(f"{wf_name} {label}: sets a PROGRAM_AUDIO_* knob (test-only; CI must use the real sampler)")
        if "CI_JOB_OWNER_PID" in text:
            errs.append(f"{wf_name} {label}: sets CI_JOB_OWNER_PID (test-only; a detached helper must end "
                        "with its job's Runner.Worker, #349)")

    scan("(workflow env)", wf.get("env"))
    for jn, job in (wf.get("jobs") or {}).items():
        scan(f"{jn} (job env)", job.get("env"))
        for s in job.get("steps") or []:
            scan(f"{jn} / {s.get('name')}", {"env": s.get("env"), "run": s.get("run"), "with": s.get("with")})
    return errs


def check_workflows(root: Path) -> list[str]:
    errs: list[str] = []
    streaming = 0
    for path in sorted((root / WORKFLOWS).glob("*.y*ml")):
        wf = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        errs += knob_errors(path.name, wf)
        for jn, job in (wf.get("jobs") or {}).items():
            job_errs = check_job(jn, job)
            if any("\n".join(run_lines(s)) == START_RUN for s in job.get("steps") or []):
                streaming += 1
            errs += job_errs
    if streaming == 0:
        errs.append("no workflow job runs obs-stream.ps1 -Action Start (anchor missing)")
    wf = yaml.safe_load((root / CI).read_text(encoding="utf-8")) or {}
    mock = (wf.get("jobs") or {}).get("obs-scripts-test") or {}
    if not any(MOCK_TEST in str(s.get("run") or "") for s in mock.get("steps") or []):
        errs.append(f"ci.yml: obs-scripts-test must run `{MOCK_TEST}`")
    return errs


# ROZHODNUTE 2026-10-07 (#379): a breach also cuts the CI event's delivery. These two
# Restreamer calls are allowed ONCE each, in the guard's Invoke-ProgramAudioDeliveryCut
# only, which only Invoke-ProgramAudioBreachStop may call, and which REFUSES any event
# whose name is not in $script:ProgramAudioCiEvents -- a list that must equal the
# EVENT_NAME of the OBS-streaming jobs exactly. No other scripts/ci file may use them.
BREACH_API = ("/api/v1/delivery/stop", "/deactivate")
CUT_FN = "Invoke-ProgramAudioDeliveryCut"
CUT_CALLER = "Invoke-ProgramAudioBreachStop"
# The bounded retry once our stream is over; itself only called from the breach path.
CUT_RETRY = "Invoke-ProgramAudioDeliveryCutUntilDone"
# #349: the watchdog's exit once its job is gone (a force-cancel). It may make ONE cut
# attempt and must never stop OBS; it is called only right under `if (Test-ProgramAudioJobEnded) {`.
ORPHAN_EXIT = "Invoke-ProgramAudioOrphanExit"
ORPHAN_GUARDED = re.compile(r"if \(Test-ProgramAudioJobEnded\) \{\s*" + re.escape(ORPHAN_EXIT) + r"\b")
OWNER_OVERRIDE = "CI_JOB_OWNER_PID"
OWNER_LIB = "job-owner.ps1"
CI_EVENTS = re.compile(r'(?m)^\$script:ProgramAudioCiEvents = @\((?P<names>[^)\n]*)\)\s*$')
CI_GATE = re.compile(r'if \(\$script:ProgramAudioCiEvents -cnotcontains \$name\) \{[^}]*?return \$true\s*\}', re.S)


def check_breach_api(root: Path, event_names: set[str]) -> list[str]:
    path = root / GUARD
    if not path.is_file():
        return []
    code = strip_comments(path.read_text(encoding="utf-8"))
    spans = function_spans(code)
    errs = []
    for api in BREACH_API:
        hits = [m.start() for m in re.finditer(re.escape(api), code, re.I)]
        if len(hits) != 1 or owner_at(spans, hits[0]) != CUT_FN:
            errs.append(f"{GUARD}: `{api}` must appear exactly ONCE, inside {CUT_FN} "
                        f"(found {len(hits)}x, in {[owner_at(spans, h) for h in hits]})")
    def callers_of(fn: str) -> list[str | None]:
        calls = [m.start() for m in re.finditer(rf"(?<![\w-]){re.escape(fn)}(?![\w-])", code)]
        found = [owner_at(spans, c) for c in calls if not re.match(r"function\s", code[max(0, c - 9):c + 1])]
        return [c for c in found if c != fn]

    for fn, allowed in ((CUT_FN, {CUT_CALLER, CUT_RETRY, ORPHAN_EXIT}), (CUT_RETRY, {CUT_CALLER}),
                        (ORPHAN_EXIT, {CUT_CALLER, "Invoke-ProgramAudioWatchdogLoop"})):
        callers = callers_of(fn)
        if not callers or any(c not in allowed for c in callers):
            errs.append(f"{GUARD}: {fn} may only be called from {sorted(allowed)} (the breach path); "
                        f"callers: {callers}")
    orphan_calls = [c for c in callers_of(ORPHAN_EXIT)]
    if len(orphan_calls) != len(ORPHAN_GUARDED.findall(code)):
        errs.append(f"{GUARD}: every {ORPHAN_EXIT} call must sit right under `if (Test-ProgramAudioJobEnded) {{` "
                    "(the watchdog's exit once its job is gone, #349)")
    orphan = next((code[a:b] for n, a, b in spans if n == ORPHAN_EXIT), "")
    flag, cut = orphan.find("$script:ProgramAudioOrphaned = $true"), orphan.find(CUT_FN)
    if not orphan or "Invoke-ProgramAudioStop" in orphan or CUT_RETRY in orphan or flag < 0 or cut < flag:
        errs.append(f"{GUARD}: {ORPHAN_EXIT} must never stop OBS, makes ONE cut attempt (no retry loop), and sets "
                    "$script:ProgramAudioOrphaned before it (its writes then stay out of the next job's RUNNER_TEMP)")
    body = next((code[a:b] for n, a, b in spans if n == CUT_FN), "")
    gate = CI_GATE.search(body)
    https = [i for i in (body.find("Invoke-RestMethod"), body.find("Invoke-WebRequest"),
                         body.find("Invoke-ProgramAudioHttp")) if i >= 0]
    if not gate or (https and gate.start() > min(https)):
        errs.append(f"{GUARD}: {CUT_FN} must REFUSE a non-CI EVENT_NAME (-cnotcontains ... return $true) "
                    "before any Restreamer call")
    m = CI_EVENTS.search(code)
    listed = set(re.findall(r'"([^"]+)"', m.group("names"))) if m else set()
    if not m:
        errs.append(f"{GUARD}: $script:ProgramAudioCiEvents (the CI-owned E2E events) is missing")
    if any(not n.startswith("E2E-") for n in listed | event_names):
        errs.append(f"{GUARD}: CI-owned event names {sorted(listed | event_names)} (the list + the streaming jobs' "
                    "EVENT_NAME) must all start with `E2E-` (a production event is never cut)")
    if m and listed != event_names:
        errs.append(f"{GUARD}: $script:ProgramAudioCiEvents {sorted(listed)} must equal the OBS-streaming jobs' "
                    f"EVENT_NAME {sorted(event_names)} (only CI-owned events may ever be cut)")
    for f in sorted((root / SCRIPTS / "ci").glob("*.ps1")):
        text = strip_comments(f.read_text(encoding="utf-8", errors="replace"))
        if f.name != OWNER_LIB and OWNER_OVERRIDE in text:
            errs.append(f"scripts/ci/{f.name}: names {OWNER_OVERRIDE} (test-only; a detached helper must end with its "
                        "job's Runner.Worker, #349)")
        if f.name == GUARD.name:
            continue
        for api in BREACH_API:
            if api in text:
                errs.append(f"scripts/ci/{f.name}: `{api}` is allowed only in {GUARD} {CUT_FN}")
    return errs


def streaming_event_names(root: Path) -> tuple[set[str], list[str]]:
    wf = yaml.safe_load((root / CI).read_text(encoding="utf-8")) or {}
    names, errs = set(), []
    for jn, job in (wf.get("jobs") or {}).items():
        if any("\n".join(run_lines(s)) == START_RUN for s in job.get("steps") or []):
            name = (job.get("env") or {}).get("EVENT_NAME")
            if not name:
                errs.append(f"ci.yml {jn}: streams OBS but has no job env EVENT_NAME (the delivery cut needs it)")
            else:
                names.add(str(name))
    return names, errs


def check(root: Path) -> list[str]:
    names, errs = streaming_event_names(root)
    return (check_obs_stream(root) + check_guard_file(root) + check_workflows(root) + errs
            + check_breach_api(root, names))


# ---------------------------------------------------------------- self-test --

YT_SUSTAINED = '      - name: "GATE: Sustained YT health + endpoint chunk_delay (15 min observation)"'
YT_LAST_GATE_END = ('          Write-Host "=== #408 GATE PASSED: deliberate stop -> every endpoint ended, '
                    '0 rescue, every endpoint resumed ==="\n\n')
CHECK_STEP = ('      - name: "Program-audio breach check (#379)"\n        shell: pwsh\n        timeout-minutes: 1\n'
              '        run: |\n          . scripts/ci/program-audio-guard.ps1\n          Assert-NoProgramAudioBreach\n\n')
WD_IF = "      - name: \"Program-audio watchdog: start (#379)\"\n        if: always() && env.OBS_STREAMING_STARTED_BY_CI == 'true'"
TEARDOWN = '      - name: "Program-audio guard: stop the watchdog + final breach check (#379)"\n        if: always()'
GATED = '    $why = Test-ProgramAudio -BeforeStart\n    if ($why) { Write-ProgramAudioError "not starting OBS streaming" $why; exit 1 }\n'

STREAM_MUTATIONS: list[tuple[str, str, str, str]] = [
    ("Start drops the program-audio check", GATED, "", "not immediately preceded"),
    ("Start ignores an earlier breach (no -BeforeStart)", "    $why = Test-ProgramAudio -BeforeStart\n",
     "    $why = Test-ProgramAudio\n", "not immediately preceded"),
    ("Start ignores the verdict", '    if ($why) { Write-ProgramAudioError "not starting OBS streaming" $why; exit 1 }\n',
     "", "not immediately preceded"),
    ("the verdict only warns", "$why; exit 1 }\n    Set-StartedMarker", "$why }\n    Set-StartedMarker", "not immediately preceded"),
    ("the check moves before readiness (not right before StartStream)", GATED, "",
     "not immediately preceded"),
    ("a wait sits between the check and StartStream", '    Set-StartedMarker "true"\n',
     '    Start-Sleep -Seconds 30\n    Set-StartedMarker "true"\n', "not immediately preceded"),
    ("the guard is no longer dot-sourced", '. (Join-Path $PSScriptRoot "program-audio-guard.ps1")\n', "", "must dot-source"),
    ("a second ungated StartStream", "function Stop-OurStream {",
     'function Start-Again {\n  $resp = Invoke-ObsRequest "StartStream"\n}\n\nfunction Stop-OurStream {',
     "1 of 2 StartStream"),
]
CI_MUTATIONS: list[tuple[str, str, str, str]] = [
    ("YT watchdog start only on success", WD_IF, WD_IF.split("\n")[0] + "\n        if: success()", "needs exactly"),
    ("watchdog start continue-on-error", WD_IF, WD_IF + "\n        continue-on-error: true", "continue-on-error"),
    ("a step between the OBS start and the watchdog", "      # #379: the program-audio watchdog, as in the YouTube job",
     "      - name: evil\n        run: echo hi\n\n      # #379: the program-audio watchdog, as in the YouTube job",
     "right after the OBS start"),
    ("the breach check after the sustained YT gate is dropped",
     CHECK_STEP + '      - name: OBS disconnect/reconnect resilience test', '      - name: OBS disconnect/reconnect resilience test',
     "has no program-audio breach check before"),
    ("the breach check after the FB soak is dropped",
     CHECK_STEP + '      - name: "GATE: FB-side', '      - name: "GATE: FB-side', "STRICT: 30-min sustained soak"),
    # #408: the deliberate-stop gate is the YT job's last long step, so its
    # breach check is the last one before the OBS stop.
    ("the last breach check before the YT stop is dropped",
     YT_LAST_GATE_END + CHECK_STEP, YT_LAST_GATE_END,
     "before the OBS stop"),
    ("a new 30-min streaming step without a breach check", YT_SUSTAINED,
     "      - name: evil long soak\n        timeout-minutes: 30\n        run: echo soak\n\n" + YT_SUSTAINED,
     "`evil long soak` has no program-audio breach check"),
    ("a new UNTIMED streaming step without a breach check", YT_SUSTAINED,
     "      - name: evil untimed soak\n        run: echo soak\n\n" + YT_SUSTAINED,
     "`evil untimed soak` has no program-audio breach check"),
    ("an always() cleanup step is not a streaming step", YT_SUSTAINED,
     "      - name: evil cleanup\n        if: always()\n        timeout-minutes: 2\n        run: echo cleanup\n\n"
     + YT_SUSTAINED, None),
    ("always() does not exempt a 30-min step", YT_SUSTAINED,
     "      - name: evil always soak\n        if: always()\n        timeout-minutes: 30\n        run: echo soak\n\n"
     + YT_SUSTAINED, "`evil always soak` has no program-audio breach check"),
    ("YT teardown only on success", TEARDOWN, TEARDOWN.replace("always()", "success()"), "needs exactly `if: always()`"),
    ("YT teardown asserts before stopping", "          Stop-ProgramAudioWatchdog\n          Assert-NoProgramAudioBreach",
     "          Assert-NoProgramAudioBreach\n          Stop-ProgramAudioWatchdog", "THEN assert"),
    ("YT teardown never asserts", "          Stop-ProgramAudioWatchdog\n          Assert-NoProgramAudioBreach",
     "          Stop-ProgramAudioWatchdog", "THEN assert"),
    ("YT teardown never stops the watchdog", "          Stop-ProgramAudioWatchdog\n          Assert-NoProgramAudioBreach",
     "          Assert-NoProgramAudioBreach", "no teardown step stops"),
    ("the watchdog is stopped while OBS still streams", "      - name: Stop OBS stream\n",
     '      - name: early stop\n        if: always()\n        run: |\n          . scripts/ci/program-audio-guard.ps1\n'
     "          Stop-ProgramAudioWatchdog\n          Assert-NoProgramAudioBreach\n\n      - name: Stop OBS stream\n",
     "must come after the OBS stop step"),
    ("a job points the sampler at a fake", "      OBS_WS_PASSWORD: ${{ secrets.OBS_WS_PASSWORD }}\n      # Dedicated event",
     "      OBS_WS_PASSWORD: ${{ secrets.OBS_WS_PASSWORD }}\n      PROGRAM_AUDIO_URL: http://127.0.0.1:1/x\n"
     "      # Dedicated event", "PROGRAM_AUDIO_* knob"),
    ("a run block relaxes the freshness limit", "          Start-ProgramAudioWatchdog",
     "          $env:PROGRAM_AUDIO_MAX_AGE_S = '3600'\n          Start-ProgramAudioWatchdog", "PROGRAM_AUDIO_* knob"),
    ("a job binds the detached helpers to another process", "          Start-ProgramAudioWatchdog",
     "          $env:CI_JOB_OWNER_PID = '4'\n          Start-ProgramAudioWatchdog", "sets CI_JOB_OWNER_PID"),
    ("the FB job's event is renamed (not in the CI list)", '      EVENT_NAME: "E2E-FB-Test"',
     '      EVENT_NAME: "Nedelna bohosluzba"', "must equal the OBS-streaming"),
    ("a streaming job loses its EVENT_NAME", '      EVENT_NAME: "E2E-FB-Test"\n', "",
     "has no job env EVENT_NAME"),
    ("the mock test is not run", "        run: python tests/ci/test_program_audio_guard.py", "        run: echo skipped",
     "must run `python tests/ci/test_program_audio_guard.py`"),
]
GUARD_MUTATIONS: list[tuple[str, str, str, str]] = [
    ("the teardown function is gone", "function Stop-ProgramAudioWatchdog {", "function Stop-Something {",
     "Stop-ProgramAudioWatchdog is missing"),
    ("the delivery stop moves out of the cut function", "function Invoke-ProgramAudioDeliveryCut {",
     'function Stop-AnyDelivery { Invoke-WebRequest -Method POST -Uri "http://127.0.0.1:8910/api/v1/delivery/stop" }\n'
     "function Invoke-ProgramAudioDeliveryCut {", "`/api/v1/delivery/stop` must appear exactly ONCE"),
    ("a second deactivate call", '  Add-ProgramAudioBreachLine "event $name (id $id) deactivated"',
     '  $null = Invoke-WebRequest -Uri "$base/api/v1/events/5/deactivate" -Method POST\n'
     '  Add-ProgramAudioBreachLine "event $name (id $id) deactivated"', "`/deactivate` must appear exactly ONCE"),
    ("the watchdog cuts delivery outside the breach path", '      Write-ProgramAudioLog "ok"',
     '      Write-ProgramAudioLog "ok"\n      $null = Invoke-ProgramAudioDeliveryCut', "may only be called from"),
    ("a request before the non-CI refusal", "  if ($script:ProgramAudioCiEvents -cnotcontains $name) {",
     '  $null = Invoke-WebRequest -Uri "$(Get-ProgramAudioApiBase)/api/v1/status" -UseBasicParsing\n'
     "  if ($script:ProgramAudioCiEvents -cnotcontains $name) {", "must REFUSE a non-CI EVENT_NAME"),
    ("the bounded cut retry runs outside the breach path", '      Write-ProgramAudioLog "ok"',
     '      Write-ProgramAudioLog "ok"\n      Invoke-ProgramAudioDeliveryCutUntilDone',
     "Invoke-ProgramAudioDeliveryCutUntilDone may only be called from"),
    ("a raw Invoke-WebRequest comes back", '    $text = ([string](Invoke-ProgramAudioHttp "GET" (Get-ProgramAudioFetchUrl $url $timeout) $timeout)).Trim()',
     '    $text = ([string](Invoke-WebRequest -Uri $url -UseBasicParsing -TimeoutSec $timeout).Content).Trim()',
     "has no hard time bound"),
    ("the non-CI refusal is gone", "  if ($script:ProgramAudioCiEvents -cnotcontains $name) {", "  if ($false) {",
     "must REFUSE a non-CI EVENT_NAME"),
    ("the orphan exit stops OBS", "  $done = Invoke-ProgramAudioDeliveryCut\n",
     "  $null = Invoke-ProgramAudioStop\n  $done = Invoke-ProgramAudioDeliveryCut\n", "must never stop OBS"),
    ("the orphan exit retries the cut", "  $done = Invoke-ProgramAudioDeliveryCut\n",
     "  Invoke-ProgramAudioDeliveryCutUntilDone\n  $done = $true\n", "may only be called from"),
    ("the orphan flag is set after the cut", "  $script:ProgramAudioOrphaned = $true\n", "",
     "sets $script:ProgramAudioOrphaned before it"),
    ("the watchdog exits as an orphan while its job lives", '      Write-ProgramAudioLog "ok"',
     '      Write-ProgramAudioLog "ok"\n      Invoke-ProgramAudioOrphanExit "x"', "must sit right under"),
    ("the sampler default goes back to a typed-in IP", 'return "http://stream-snv.lan:8891/program-audio.json"',
     'return "http://10.77.9.22:8891/program-audio.json"', "must default to"),
    ("a non-CI event is added to the CI list", '$script:ProgramAudioCiEvents = @("E2E-Test", "E2E-FB-Test")',
     '$script:ProgramAudioCiEvents = @("E2E-Test", "E2E-FB-Test", "Nedelna bohosluzba")', "must equal the OBS-streaming"),
]
EXTRA_SCRIPT = ("scripts/ci/cut-anything.ps1",
                'Invoke-RestMethod -Method POST -Uri "http://127.0.0.1:8910/api/v1/delivery/stop" -Body "{}"\n')


def self_test(root: Path) -> int:
    failures: list[str] = []
    real = {CI: (root / CI).read_text(encoding="utf-8"), OBS_STREAM: (root / OBS_STREAM).read_text(encoding="utf-8"),
            GUARD: (root / GUARD).read_text(encoding="utf-8")}
    count = 0

    def run_case(desc: str, files: dict[Path, str], expect: str | None) -> None:
        nonlocal count
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            shutil.copytree(root / WORKFLOWS, t / WORKFLOWS)
            shutil.copytree(root / SCRIPTS, t / SCRIPTS)
            for rel, content in files.items():
                (t / rel).write_text(content, encoding="utf-8")
            errs = check(t)
        if expect is None:
            if errs:
                failures.append(f"{desc}: expected PASS, got: {errs[:3]}")
            else:
                print(f"  ok   GREEN {desc}")
            return
        count += 1
        hit = [e for e in errs if expect in e]
        if hit:
            print(f"  ok   RED  {desc}: {hit[0][:150]}")
        else:
            failures.append(f"{desc}: expected an error containing {expect!r}, got {errs[:3]}")

    run_case("clean", {}, None)
    moved = real[OBS_STREAM].replace(GATED, "", 1).replace("    $why = Test-ObsReady\n", GATED + "    $why = Test-ObsReady\n", 1)
    for rel, table in ((OBS_STREAM, STREAM_MUTATIONS), (CI, CI_MUTATIONS), (GUARD, GUARD_MUTATIONS)):
        for desc, old, new, expect in table:
            if desc.startswith("the check moves before readiness"):
                text = moved
            elif old not in real[rel]:
                failures.append(f"{desc}: self-test anchor missing: {old[:70]!r}")
                continue
            else:
                text = real[rel].replace(old, new, 1)
            run_case(desc, {rel: text}, expect)
    run_case("a coordinated rename of the FB event + the CI list to a production name",
             {CI: real[CI].replace('      EVENT_NAME: "E2E-FB-Test"', '      EVENT_NAME: "Nedelna bohosluzba"', 1),
              GUARD: real[GUARD].replace('"E2E-FB-Test")', '"Nedelna bohosluzba")', 1)}, "must all start with `E2E-`")
    run_case("another scripts/ci file cuts a delivery", {Path(EXTRA_SCRIPT[0]): EXTRA_SCRIPT[1]},
             "is allowed only in")
    run_case("a script binds the detached helpers to another process",
             {Path("scripts/ci/bind-anything.ps1"): "$env:CI_JOB_OWNER_PID = '4'\n"}, "names CI_JOB_OWNER_PID")
    if failures:
        print("SELF-TEST FAILED:")
        for f in failures:
            print(f"  - {f}")
        return 1
    print(f"self-test OK: all {count} regressed copies are red, the clean copy is green")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--root", default=".", help="repository root (default: .)")
    ap.add_argument("--self-test", action="store_true", help="prove the guard red on regressed copies")
    args = ap.parse_args()
    root = Path(args.root)
    if args.self_test:
        return self_test(root)
    errors = check(root)
    if errors:
        print("ERROR: the program-audio guard (#379, owner copyright rule: no room/FOH music on")
        print("YouTube/Facebook) is not wired into every OBS-streaming job:")
        for e in errors:
            print(f"  - {e}")
        return 1
    print("OK: every StartStream is gated by Test-ProgramAudio; every streaming job runs the watchdog, "
          "its breach checks and its teardown (#379).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
