#!/usr/bin/env python3
"""#357, #486: the release gate on the rig's release test at dcontroller.

restreamer CI measures the pipe. Only the release test of the rig measures what YouTube
actually recorded, so every main run starts it and a red YouTube part blocks the release.
Contract: dcontroller's rig/README.md, "For a release of another project".

Subcommands:
  start          start the test. The only step that needs START_DCONTROLLER_TOKEN, which
                 lives for an hour. Writes `run_id` to $GITHUB_OUTPUT.
  measure        wait for the run --run-id, read its report. Exit 0 only for a measured
                 YouTube pass. Writes `verdict=pass|red|unknown` to $GITHUB_OUTPUT.
  release-check  fail unless this commit passed E2E Gate and the release test.

Everything that is not a proven pass fails: no report, a malformed one, a cancelled run and
a refused start all block. Only the steps `YouTube` and `video` decide: the run's own
colour also covers the cameras and the hall, and their fault must not block a restreamer
release.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path

RIG = "zbynekdrlik/dcontroller"
WORKFLOW = "release-test.yml"
ARTIFACT = "release-test"
REPORT = "report.json"
VENUE = "snv"
# The broadcast that went out, and YouTube's video of it against what was sent.
YOUTUBE_STEPS = ("YouTube", "video")
# How long the test waits for a free rig. The test takes about 50 min on top of it.
WAIT_MIN = 120
# The run ends red for any fault of the rig, so a failure can still carry a YouTube pass.
# Anything else (cancelled, timed_out) means the test did not finish.
MEASURED_CONCLUSIONS = ("success", "failure")
MAX_API_FAILURES = 5
# In a row, while the test runs: about 10 min of a GitHub that does not answer. Given up, the
# test goes on without us, and a rerun starts a second one.
MAX_POLL_FAILURES = 20
RELEASE_CHECKS = ("E2E Gate", "Release test with YouTube")


@dataclass
class Result:
    state: str  # pass | red | unknown
    reasons: list[str] = field(default_factory=list)


def unknown(*reasons: str) -> Result:
    return Result("unknown", list(reasons))


def evaluate(artifact_dir: Path, conclusion: str) -> Result:
    """Judge a downloaded report. Pure: no network."""
    if conclusion not in MEASURED_CONCLUSIONS:
        return unknown(f"the release test ended {conclusion}: nothing was measured")
    try:
        report = json.loads((Path(artifact_dir) / REPORT).read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        return unknown(f"no usable {REPORT}: {e}")
    if not isinstance(report, dict):
        return unknown(f"{REPORT} is not a JSON object")
    for key, want in (("kind", "release"), ("venue", VENUE)):
        if report.get(key) != want:
            return unknown(f"{REPORT} has {key} {report.get(key)!r}, not {want!r}")
    steps = report.get("steps")
    if not isinstance(steps, list) or not all(isinstance(s, dict) for s in steps):
        return unknown(f"{REPORT} has no list of steps")
    red: list[str] = []
    missing: list[str] = []
    for name in YOUTUBE_STEPS:
        found = [s for s in steps if s.get("step") == name]
        faults = [s for s in found if s.get("ok") is not True]
        if not found:
            missing.append(f"step {name!r} is not in the report: not measured")
        for step in faults:
            red += [f"{name}: {line}" for line in lines_of(step)]
    if red:
        return Result("red", red + missing)
    if missing:
        # The test ended before YouTube: its own failed step says why.
        others = [f"{s.get('step')}: {line}" for s in steps if s.get("ok") is not True for line in lines_of(s)]
        return unknown(*missing, *others)
    return Result("pass")


def lines_of(step: dict) -> list[str]:
    lines = step.get("lines")
    said = [str(x) for x in lines] if isinstance(lines, list) else []
    return said or ["failed, no reason given"]


def gh(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(["gh", *args], capture_output=True, text=True, check=False)


def gh_retried(*args: str) -> subprocess.CompletedProcess:
    """For the one-shot reads after a run: a blip must not waste an hour of rig time."""
    for _ in range(MAX_API_FAILURES - 1):
        p = gh(*args)
        if p.returncode == 0:
            return p
        print(f"gh {args[0]} {args[1]} failed, retrying: {p.stderr.strip()[-300:]}")
        time.sleep(float(os.environ.get("GATE_POLL_S", "30")))
    return gh(*args)


def title_for(caller: str) -> str:
    """The run-name of dcontroller's workflow."""
    return f"release test of {VENUE} for {caller}"


def wait_for_run(run_id: int, caller: str, deadline_min: float) -> tuple[str | None, str]:
    """Return (conclusion, ""), or (None, why) when the run could not be followed."""
    deadline = time.monotonic() + deadline_min * 60
    poll = float(os.environ.get("GATE_POLL_S", "30"))
    failures = 0
    last = ""
    while True:
        p = gh("api", f"repos/{RIG}/actions/runs/{run_id}")
        if p.returncode != 0:
            failures += 1
            print(f"GitHub API failed ({failures} in a row): {p.stderr.strip()[-300:]}")
            if failures >= MAX_POLL_FAILURES:
                return None, f"{failures} GitHub API calls in a row failed"
        else:
            failures = 0
            run = json.loads(p.stdout)
            if run["status"] == "completed":
                # Somebody else's test must never answer for this release.
                if run.get("display_title") != title_for(caller):
                    return None, f"run {run_id} is {run.get('display_title')!r}, not one for {caller}"
                return run["conclusion"], ""
            if run["status"] != last:
                last = run["status"]
                print(f"release test {run_id}: {last}")
        if time.monotonic() >= deadline:
            return None, f"release test {run_id} not finished after {deadline_min} min"
        time.sleep(poll)


def write_output(**values: object) -> None:
    path = os.environ.get("GITHUB_OUTPUT")
    if path:
        with open(path, "a", encoding="utf-8") as f:
            f.writelines(f"{k}={v}\n" for k, v in values.items())


def cmd_start(args: argparse.Namespace) -> int:
    """No retry: an answer that got lost may have started a test, and a second one takes the rig again."""
    inputs = {"venue": VENUE, "youtube": "true", "caller": args.caller, "wait_min": str(WAIT_MIN)}
    p = gh(
        "api", f"repos/{RIG}/actions/workflows/{WORKFLOW}/dispatches",
        "-f", "ref=main", "-F", "return_run_details=true",
        *(x for k, v in inputs.items() for x in ("-f", f"inputs[{k}]={v}")),
    )  # fmt: skip
    if p.returncode != 0:
        print(f"::error::the release test was not started: {p.stderr.strip()}")
        return 1
    try:
        run_id = json.loads(p.stdout)["workflow_run_id"]
    except (ValueError, KeyError, TypeError):
        run_id = None
    if type(run_id) is not int:
        print(f"::error::the start of the release test named no run: {p.stdout.strip()[:300]!r}")
        return 1
    write_output(run_id=run_id)
    print(f"started https://github.com/{RIG}/actions/runs/{run_id} for {args.caller}")
    return 0


def cmd_measure(args: argparse.Namespace) -> int:
    url = f"https://github.com/{RIG}/actions/runs/{args.run_id}"
    print(f"following {url}")
    result = measured(args)
    write_output(verdict=result.state)
    if result.state == "pass":
        print(f"what YouTube recorded PASSED: {url}")
        return 0
    for reason in result.reasons:
        print(f"  {reason}")
    print(f"::error::what YouTube recorded: {result.state}, release blocked: {url}")
    return 1


def measured(args: argparse.Namespace) -> Result:
    conclusion, why = wait_for_run(args.run_id, args.caller, args.deadline_min)
    if conclusion is None:
        return unknown(why)
    print(f"release test concluded: {conclusion}")
    p = gh_retried("run", "download", str(args.run_id), "-R", RIG, "-n", ARTIFACT, "-D", args.out)
    if p.returncode != 0:
        return unknown(f"artifact {ARTIFACT} missing: {p.stderr.strip()}")
    return evaluate(Path(args.out), conclusion)


def cmd_release_check(args: argparse.Namespace) -> int:
    failed = False
    for name in RELEASE_CHECKS:
        query = name.replace(" ", "+")
        p = gh(
            "api",
            f"repos/{args.repo}/commits/{args.sha}/check-runs?per_page=100&check_name={query}",
            "--jq", ".check_runs",
        )  # fmt: skip
        if p.returncode != 0:
            print(f"::error::reading check {name} failed: {p.stderr.strip()}")
            failed = True
            continue
        # A rerun still queued has no started_at, and it is the newest attempt.
        runs = sorted(json.loads(p.stdout), key=lambda r: r.get("started_at") or "9")
        latest = runs[-1] if runs else None
        if not latest or latest["status"] != "completed" or latest["conclusion"] != "success":
            state = f"{latest['status']}/{latest['conclusion']}" if latest else "never ran"
            print(f"::error::{name} on {args.sha}: {state}. A release needs it green.")
            failed = True
        else:
            print(f"{name} on {args.sha}: success")
    return 1 if failed else 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("start")
    s.add_argument("--caller", required=True, help="restreamer@<version>")
    s.set_defaults(fn=cmd_start)
    m = sub.add_parser("measure")
    m.add_argument("--caller", required=True)
    m.add_argument("--run-id", type=int, required=True)
    m.add_argument("--out", required=True)
    m.add_argument("--deadline-min", type=float, default=225)
    m.set_defaults(fn=cmd_measure)
    r = sub.add_parser("release-check")
    r.add_argument("--repo", required=True)
    r.add_argument("--sha", required=True)
    r.set_defaults(fn=cmd_release_check)
    args = parser.parse_args()
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main())
