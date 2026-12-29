#!/usr/bin/env python3
"""#357, #486: scripts/ci/release_test_gate.py, the release gate on the rig's release test.

The reports are shaped like the real one of dcontroller's run 52444469893. The GitHub side
runs the real CLI against a fake `gh` on PATH, which answers from a JSON scenario and logs
its argv. Stdlib only, no network. Exit 0 when every case passes.
"""

from __future__ import annotations

import json
import os
import stat
import subprocess
import sys
import tempfile
import textwrap
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "ci" / "release_test_gate.py"

sys.path.insert(0, str(SCRIPT.parent))
sys.dont_write_bytecode = True
import release_test_gate as gate  # noqa: E402

CALLER = "restreamer@1.2.3"
LIVE = {"step": "YouTube", "ok": True, "lines": ["the broadcast was live after 121 s"]}
VIDEO = {"step": "video", "ok": True, "lines": ["window 1: nothing twice or missing"]}
BAD_VIDEO = {"step": "video", "ok": False, "lines": ["window 1: the sound shifted by 40 ms"]}
BAD_PICTURE = {"step": "picture", "ok": False, "lines": ["cam3, window 2: 9 missing (limit 1)"]}


def report(*steps: dict, **over: object) -> dict:
    lease = {"step": "lease", "ok": True, "lines": ["the lease of snv taken"]}
    return {"id": "snv-1", "venue": "snv", "kind": "release", "verdict": "pass", "steps": [lease, *steps], **over}


FAILS: list[str] = []


def check(name: str, cond: bool, detail: object = "") -> None:
    print(f"{'ok  ' if cond else 'FAIL'} {name}{'' if cond else f': {detail}'}")
    if not cond:
        FAILS.append(name)


def art(tmp: Path, name: str, files: dict[str, object]) -> Path:
    d = tmp / name
    d.mkdir()
    for fname, body in files.items():
        (d / fname).write_text(body if isinstance(body, str) else json.dumps(body))
    return d


def evaluate_cases(tmp: Path) -> None:
    good = report(LIVE, VIDEO)
    cases = [
        ("pass", good, "success", "pass", None),
        (
            "a camera fault does not block: red run, YouTube passes",
            report(LIVE, BAD_PICTURE, VIDEO, verdict="fail"),
            "failure",
            "pass",
            None,
        ),
        ("a red video is red and says why", report(LIVE, BAD_VIDEO), "failure", "red", "shifted by 40"),
        ("a green run does not excuse a red video", report(LIVE, BAD_VIDEO), "success", "red", "shifted by 40"),
        (
            "a broadcast that never went live is red",
            report({"step": "YouTube", "ok": False, "lines": ["not live after 420 s"]}),
            "failure",
            "red",
            "not live after 420 s",
        ),
        (
            "one bad step of two with the same name is red",
            report(LIVE, dict(LIVE, ok=False, lines=["OBS connected again"]), VIDEO),
            "failure",
            "red",
            "connected again",
        ),
        ("a test without YouTube measured nothing for us", report(BAD_PICTURE), "success", "unknown", "'YouTube' is not"),
        ("no video step", report(LIVE), "success", "unknown", "'video' is not"),
        ("a test that ended early names its own reason", report(BAD_PICTURE), "failure", "unknown", "9 missing"),
        ("ok as the string true is not a pass", report(LIVE, dict(VIDEO, ok="true")), "success", "red", "nothing twice"),
        ("ok as 1 is not a pass", report(LIVE, dict(VIDEO, ok=1)), "success", "red", "nothing twice"),
        ("a step without ok", report(LIVE, {"step": "video"}), "success", "red", "no reason given"),
        ("lines as a string do not split into characters", report(LIVE, dict(BAD_VIDEO, lines="bad")), "success", "red", "no reason"),
        ("another venue", report(LIVE, VIDEO, venue="pp"), "success", "unknown", "venue 'pp'"),
        ("a rig test is no release test", report(LIVE, VIDEO, kind="test"), "success", "unknown", "kind 'test'"),
        ("no steps", {"venue": "snv", "kind": "release"}, "success", "unknown", "list of steps"),
        ("steps that are no objects", report(LIVE, VIDEO, steps=["YouTube"]), "success", "unknown", "list of steps"),
        ("malformed json", "{not json", "success", "unknown", "report.json"),
        ("json is not an object", [1], "success", "unknown", "object"),
        ("a cancelled run is not measured", good, "cancelled", "unknown", "cancelled"),
        ("a timed out run is not measured", good, "timed_out", "unknown", "timed_out"),
    ]
    for i, (name, body, conclusion, want, needle) in enumerate(cases):
        result = gate.evaluate(art(tmp, f"c{i}", {"report.json": body}), conclusion)
        check(f"evaluate: {name}", result.state == want, result)
        if needle:
            check(f"evaluate: {name} says why", needle in " ".join(result.reasons), result)
    check("evaluate: no artifact dir", gate.evaluate(tmp / "nope", "success").state == "unknown")


FAKE_GH = """\
#!/usr/bin/env python3
import json, os, sys
d = os.environ["FAKE_GH_DIR"]
args = sys.argv[1:]
with open(d + "/argv.log", "a") as f:
    f.write(json.dumps(args) + "\\n")
s = json.load(open(d + "/scenario.json"))
def count(name):
    state = d + "/" + name
    n = int(open(state).read()) if os.path.exists(state) else 0
    open(state, "w").write(str(n + 1))
    return n
if args[:2] == ["run", "download"]:
    if s.get("no_artifact") or count("downloads") < s.get("download_failures", 0):
        sys.stderr.write("no artifact\\n"); sys.exit(1)
    out = args[args.index("-D") + 1]
    os.makedirs(out, exist_ok=True)
    json.dump(s["report"], open(out + "/report.json", "w"))
    sys.exit(0)
if args[0] == "api":
    path = next(a for a in args[1:] if "repos/" in a)
    if "/dispatches" in path:
        print(s.get("start_answer", "")); sys.stderr.write(s.get("start_stderr", "")); sys.exit(s.get("start_exit", 0))
    if "/check-runs" in path:
        print(json.dumps(s["check_runs"][path.split("check_name=")[1]])); sys.exit(0)
    seq = s["run_states"]
    item = seq[min(count("calls"), len(seq) - 1)]
    if item == "api-error":
        sys.stderr.write("HTTP 502\\n"); sys.exit(1)
    print(json.dumps(item)); sys.exit(0)
sys.stderr.write("unexpected gh call\\n"); sys.exit(9)
"""

TITLE = f"release test of snv for {CALLER}"
DONE_OK = {"status": "completed", "conclusion": "success", "display_title": TITLE}
RUNNING = {"status": "in_progress", "conclusion": None, "display_title": TITLE}


def run_cli(tmp: Path, name: str, scenario: dict, *args: str):
    d = tmp / name
    d.mkdir()
    fake = d / "gh"
    fake.write_text(FAKE_GH)
    fake.chmod(fake.stat().st_mode | stat.S_IEXEC)
    (d / "scenario.json").write_text(json.dumps(scenario))
    out = d / "gh_output"
    env = dict(
        os.environ,
        PATH=f"{d}{os.pathsep}{os.environ['PATH']}",
        FAKE_GH_DIR=str(d),
        GITHUB_OUTPUT=str(out),
        GATE_POLL_S="0",
    )
    p = subprocess.run(
        [sys.executable, "-B", str(SCRIPT), *args],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        cwd=d,
    )
    outputs = dict(
        line.split("=", 1) for line in (out.read_text().splitlines() if out.exists() else [])
    )
    log = d / "argv.log"
    argv = [json.loads(x) for x in log.read_text().splitlines()] if log.exists() else []
    return p, outputs, argv


def start_cases(tmp: Path) -> None:
    def start(name: str, **scenario) -> tuple:
        return run_cli(tmp, name, scenario, "start", "--caller", CALLER)

    p, o, argv = start("ok", start_answer='{"workflow_run_id": 77, "html_url": "u"}')
    check("start: exits 0", p.returncode == 0, p.stdout + p.stderr)
    check("start: output run id", o.get("run_id") == "77", o)
    check("start: one call", len(argv) == 1, argv)
    check(
        "start: dcontroller's own workflow",
        "repos/zbynekdrlik/dcontroller/actions/workflows/release-test.yml/dispatches" in argv[0],
        argv,
    )
    for want in (
        "ref=main",
        "return_run_details=true",
        "inputs[venue]=snv",
        "inputs[youtube]=true",
        f"inputs[caller]={CALLER}",
        "inputs[wait_min]=120",
    ):
        check(f"start: carries {want}", want in argv[0], argv[0])
    check("start: the run's details are a boolean", argv[0][argv[0].index("return_run_details=true") - 1] == "-F", argv[0])

    p, o, argv = start("refused", start_exit=1, start_stderr="gh: Bad credentials (HTTP 401)\n")
    check("start: a refused start fails", p.returncode == 1 and "run_id" not in o, (p.returncode, o))
    check("start: a refused start shows gh's error", "401" in p.stdout, p.stdout)
    check("start: a refused start is not repeated", len(argv) == 1, argv)
    for name, answer in (
        ("empty", ""),
        ("no-id", "{}"),
        ("a-list", "[]"),
        ("null", '{"workflow_run_id": null}'),
        ("text", '{"workflow_run_id": "77"}'),
        ("true", '{"workflow_run_id": true}'),
    ):
        p, o, _ = start(f"answer-{name}", start_answer=answer)
        check(f"start: an answer without a run ({name}) fails", p.returncode == 1 and "run_id" not in o, (p.stdout, o))


def measure(tmp: Path, name: str, *, deadline: str = "1", **scenario) -> tuple:
    base = {"run_states": [RUNNING, DONE_OK], "report": report(LIVE, VIDEO), **scenario}
    out = str(tmp / name / "art")
    return run_cli(
        tmp, name, base, "measure", "--caller", CALLER, "--run-id", "77", "--out", out, "--deadline-min", deadline
    )  # fmt: skip


def measure_cases(tmp: Path) -> None:
    p, o, argv = measure(tmp, "green")
    check("measure: a green report exits 0", p.returncode == 0, p.stdout + p.stderr)
    check("measure: output pass", o.get("verdict") == "pass", o)
    check("measure: follows the run it was given", any("actions/runs/77" in a for a in argv[0]), argv)
    download = next(a for a in argv if a[:2] == ["run", "download"])
    for want in ("77", "zbynekdrlik/dcontroller", "release-test"):
        check(f"measure: downloads by {want}", want in download, download)

    p, o, _ = measure(tmp, "red", report=report(LIVE, BAD_VIDEO))
    check("measure: a red video fails", p.returncode == 1 and o.get("verdict") == "red", (p.returncode, o))
    check("measure: prints the reasons", "shifted by 40" in p.stdout, p.stdout)

    p, o, _ = measure(tmp, "camera", run_states=[dict(DONE_OK, conclusion="failure")], report=report(LIVE, BAD_PICTURE, VIDEO))
    check("measure: a red run with a good YouTube part passes", p.returncode == 0 and o.get("verdict") == "pass", p.stdout)

    for name, scenario in (
        ("another caller's run", {"run_states": [dict(DONE_OK, display_title=f"{TITLE}-probe")]}),
        ("a run without a title", {"run_states": [dict(DONE_OK, display_title=None)]}),
        ("a cancelled run", {"run_states": [dict(DONE_OK, conclusion="cancelled")]}),
        ("a missing artifact", {"no_artifact": True}),
        ("a dead API", {"run_states": ["api-error"]}),
        ("the deadline", {"run_states": [RUNNING], "deadline": "0"}),
    ):
        p, o, _ = measure(tmp, name.replace(" ", "-"), **scenario)
        check(f"measure: {name} fails as unknown", p.returncode == 1 and o.get("verdict") == "unknown", (p.stdout, o))

    p, _, _ = measure(tmp, "late-title", run_states=[dict(RUNNING, display_title="release-test"), DONE_OK])
    check("measure: the title counts at the end of the run", p.returncode == 0, p.stdout + p.stderr)
    p, _, _ = measure(tmp, "api-blip", run_states=[*["api-error"] * 19, RUNNING, *["api-error"] * 19, DONE_OK])
    check("measure: ten minutes without GitHub are tolerated", p.returncode == 0, p.stdout + p.stderr)
    p, _, _ = measure(tmp, "download-blip", download_failures=2)
    check("measure: a blip of the download is retried", p.returncode == 0, p.stdout + p.stderr)

    p, o, argv = run_cli(tmp, "no-run", {}, "measure", "--caller", CALLER, "--run-id", "", "--out", "x")
    check("measure: a start that named no run fails before any call", p.returncode != 0 and not argv, (p.returncode, argv))


def release_cases(tmp: Path) -> None:
    ok = [{"status": "completed", "conclusion": "success", "started_at": "2026-10-30T02:00:00Z"}]
    bad = [{"status": "completed", "conclusion": "failure", "started_at": "2026-10-30T03:00:00Z"}]
    args = ("release-check", "--repo", "o/r", "--sha", "abc")
    both = {"E2E+Gate": ok, "Release+test+with+YouTube": ok}

    def rc(name: str, runs: dict) -> int:
        return run_cli(tmp, name, {"check_runs": runs}, *args)[0].returncode

    check("release-check: both green passes", rc("r-ok", both) == 0)
    check(
        "release-check: no measurement fails",
        rc("r-none", dict(both, **{"Release+test+with+YouTube": []})) == 1,
    )
    check("release-check: no e2e gate fails", rc("r-noe2e", dict(both, **{"E2E+Gate": []})) == 1)
    check(
        "release-check: red measurement fails",
        rc("r-red", dict(both, **{"Release+test+with+YouTube": bad})) == 1,
    )
    check(
        "release-check: the latest attempt decides",
        rc("r-later", dict(both, **{"Release+test+with+YouTube": ok + bad})) == 1,
    )
    check(
        "release-check: a later green rerun passes",
        rc(
            "r-rerun",
            dict(
                both,
                **{
                    "Release+test+with+YouTube": [
                        dict(bad[0], started_at="2026-10-30T01:00:00Z"),
                        ok[0],
                    ]
                },
            ),
        )
        == 0,
    )
    running = [{"status": "in_progress", "conclusion": None, "started_at": "2026-10-30T02:00:00Z"}]
    check(
        "release-check: running measurement fails",
        rc("r-run", dict(both, **{"Release+test+with+YouTube": running})) == 1,
    )
    queued = [{"status": "queued", "conclusion": None, "started_at": None}]
    check(
        "release-check: a queued rerun beats an older green",
        rc("r-queued", dict(both, **{"Release+test+with+YouTube": ok + queued})) == 1,
    )


def main() -> int:
    with tempfile.TemporaryDirectory() as t:
        tmp = Path(t)
        for name, fn in (
            ("eval", evaluate_cases),
            ("start", start_cases),
            ("measure", measure_cases),
            ("release", release_cases),
        ):
            sub = tmp / name
            sub.mkdir()
            fn(sub)
    if FAILS:
        print(textwrap.fill(f"{len(FAILS)} failed: {', '.join(FAILS)}"))
        return 1
    print("all release test gate cases passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
