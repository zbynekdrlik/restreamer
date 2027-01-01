#!/usr/bin/env python3
"""#349: run scripts/ci/rig-lease-hold.ps1 against a mock of camera-box's dev1 rig-lease
write API (contract: restreamer #349 comments 6179376408 + 6179710985).

An OBS-streaming job TAKES the shared lease right before it starts OBS streaming, beats
every 30 s while it streams, and releases it in an always() step:

  * acquire 200: the lease id is kept, RIG_LEASE_HELD=true goes to GITHUB_ENV, and a
    detached heartbeat runs until Release;
  * acquire 409: retry until the job's shared deadline, then fail with the holder;
  * #458 (camera-box issue 1580): the acquire declares max_hold_s + reason + resources;
    a 403 (over the ceiling, no booking) is final; near the end of the declared hold the
    heartbeat asks /rig-lease/extend, and a refused extend is not asked again;
  * a heartbeat 404 (the lease was reclaimed) fails the job at Release;
  * no token or an unreachable server: fail-open (warning, lease not taken);
  * a 400/401 is our own bug and fails the job;
  * the job ends without Release (a force-cancel kills Runner.Worker with no cleanup):
    the heartbeat releases ITS lease and exits, and never touches the next job's lease.

`pwsh` on Linux -- what the stream boxes run since 2026-10 (#417); Windows
PowerShell 5.1 (`powershell`) on Windows; or the interpreter named by $OBS_TEST_PWSH.
"""

from __future__ import annotations

import http.server
import json
import re
import os
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "ci" / "rig-lease-hold.ps1"
TOKEN = "test-token-349"
LEASE_ID = "ab" * 16  # 32 hex chars, the shape the server issues
FIELD_RULES = {
    "repo": r"[A-Za-z0-9._-]{1,64}/[A-Za-z0-9._-]{1,100}",
    "run_id": r"[A-Za-z0-9._-]{1,64}",
    "run_url": r"https://[!-~]{1,300}",
    "job": r"[A-Za-z0-9 ._:/()-]{1,100}",
}
CEILING_S = 4500  # restreamer's standing ceiling (camera-box issue 1580)
CAMBOX = {"repo": "camera-box", "run_id": "1", "run_url": "https://github.com/zbynekdrlik/camera-box/actions/runs/1",
          "job": "full-path", "acquired_at": "x", "expected_release_at": "y"}


class MockLeaseApi:
    """The dev1 write routes. `held_for_s`: camera-box holds the rig that long (None:
    forever, 0: free). `lose_after_beats`: the heartbeat answers 404 from that beat on.
    `status`: force every answer to this code (401 etc.)."""

    def __init__(self, held_for_s: float | None = 0, lose_after_beats: int | None = None,
                 status: int | None = None, extend_status: int = 200) -> None:
        self.start = time.monotonic()
        self.requests: list[tuple[str, dict, str]] = []
        self.beats = 0
        api = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802 (http.server API)
                raw = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                body = json.loads(raw or b"{}")
                api.requests.append((self.path, body, self.headers.get("Authorization", "")))
                code, out = api.answer(self.path, body, self.headers.get("Authorization", ""))
                payload = json.dumps(out).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, *args) -> None:
                return

        self.held_for_s, self.lose_after_beats, self.status = held_for_s, lose_after_beats, status
        self.extend_status = extend_status
        self.hold: int | None = None
        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.base = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def answer(self, path: str, body: dict, auth: str) -> tuple[int, dict]:
        if self.status is not None:
            return self.status, {"error": "forced"}
        if auth != f"Bearer {TOKEN}":
            return 401, {"error": "unauthorized"}
        if path == "/rig-lease/acquire":
            # The field rules of camera-box's scripts/rig_lease_write.py (ae584b2d0).
            for name, pattern in FIELD_RULES.items():
                if not isinstance(body.get(name), str) or not re.fullmatch(pattern, body[name], re.ASCII):
                    return 400, {"error": "bad_field", "field": name}
            # camera-box issue 1580: the new shape. A legacy expected_secs is not ours any more.
            if "expected_secs" in body:
                return 400, {"error": "bad_field", "field": "expected_secs"}
            if not isinstance(body.get("max_hold_s"), int) or not 60 <= body["max_hold_s"] <= 14400:
                return 400, {"error": "bad_field", "field": "max_hold_s"}
            if not isinstance(body.get("reason"), str) or not 1 <= len(body["reason"]) <= 200:
                return 400, {"error": "bad_field", "field": "reason"}
            if body.get("resources") != ["strih-snv", "stream-snv"]:
                return 400, {"error": "bad_field", "field": "resources"}
            if body["max_hold_s"] > CEILING_S:
                return 403, {"error": "booking_required", "ceiling_s": CEILING_S}
            held = self.held_for_s is None or time.monotonic() - self.start < self.held_for_s
            if held:
                return 409, {"acquired": False, "holder": CAMBOX, "heartbeat_age_s": 3, "queue_position": 2}
            self.hold = body["max_hold_s"]
            return 200, {"acquired": True, "lease_id": LEASE_ID, "holder": body, "expected_release_at": "Z",
                         "reclaimed": False}
        if path in ("/rig-lease/heartbeat", "/rig-lease/release", "/rig-lease/extend") and (
                not isinstance(body.get("lease_id"), str) or not re.fullmatch(r"[0-9a-f]{32}", body["lease_id"])):
            return 400, {"error": "bad_field", "field": "lease_id"}
        if path == "/rig-lease/heartbeat":
            self.beats += 1
            if self.lose_after_beats is not None and self.beats >= self.lose_after_beats:
                return 404, {"error": "not_holder"}
            return 200, {"ok": True, "expected_release_at": "Z"}
        if path == "/rig-lease/release":
            return 200, {"released": True}
        if path == "/rig-lease/extend":
            if not isinstance(body.get("max_hold_s"), int) or not isinstance(body.get("reason"), str) or \
                    not 1 <= len(body["reason"]) <= 200 or self.hold is None or body["max_hold_s"] <= self.hold:
                return 400, {"error": "bad_field", "field": "max_hold_s"}
            if self.extend_status != 200:
                return self.extend_status, {"error": "extend_not_granted"}
            self.hold = body["max_hold_s"]
            return 200, {"extended": True, "expected_release_at": "Z2"}
        return 404, {"error": "no route"}

    def paths(self) -> list[str]:
        return [p for p, _, _ in self.requests]

    def close(self) -> None:
        self.server.shutdown()


def interpreter() -> list[str]:
    if os.environ.get("OBS_TEST_PWSH"):
        return [os.environ["OBS_TEST_PWSH"]]
    return ["powershell"] if os.name == "nt" else ["pwsh"]


def run(action: str, env: dict, timeout: float = 30) -> subprocess.CompletedProcess:
    """Run one step the way the Actions runner does: its stdout/stderr are pipes, and the
    step ends only when they close. A detached heartbeat that inherited them would keep the
    step open until the job's timeout (PR #400's first obs-scripts-test run hung 20 min on
    exactly that), so a pipe still open after the step exited fails fast here."""
    proc = subprocess.Popen(
        [*interpreter(), "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(SCRIPT), "-Action", action],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    out: list[str] = []
    err: list[str] = []
    readers = [threading.Thread(target=lambda: out.append(proc.stdout.read()), daemon=True),
               threading.Thread(target=lambda: err.append(proc.stderr.read()), daemon=True)]
    for r in readers:
        r.start()
    try:
        code = proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        raise
    for r in readers:
        r.join(5)
    if any(r.is_alive() for r in readers):
        return subprocess.CompletedProcess(proc.args, -99, "", f"-Action {action} exited, but its output pipe "
                                           "is still open: a child process inherited it (the step would hang)")
    return subprocess.CompletedProcess(proc.args, code, "".join(out), "".join(err))


def job_env(tmp: Path, api: MockLeaseApi | None, **extra: str) -> dict:
    env = {k: v for k, v in os.environ.items() if not k.startswith("RIG_LEASE_")}
    (tmp / "github_env").write_text("", encoding="utf-8")
    env.update({
        "RUNNER_TEMP": str(tmp), "GITHUB_ENV": str(tmp / "github_env"),
        "GITHUB_RUN_ID": "4242", "GITHUB_JOB": "e2e-fb-push-stream-lan",
        "RIG_LEASE_HOLD_S": "2700", "RIG_LEASE_REASON": "FB push E2E",
        "GITHUB_SERVER_URL": "https://github.com", "GITHUB_REPOSITORY": "zbynekdrlik/restreamer",
        "RIG_LEASE_API": api.base if api else "http://127.0.0.1:9", "RIG_LEASE_TOKEN": TOKEN,
        "RIG_LEASE_POLL_S": "1", "RIG_LEASE_BEAT_S": "1",
        "RIG_LEASE_DEADLINE_EPOCH": str(int(time.time() + 60)),
    })
    env.update(extra)
    return env


def held_flag(tmp: Path) -> bool:
    return "RIG_LEASE_HELD=true" in (tmp / "github_env").read_text(encoding="utf-8-sig")


@dataclass
class Result:
    problems: list[str] = field(default_factory=list)

    def check(self, ok: bool, what: str, proc: subprocess.CompletedProcess | None = None) -> None:
        if not ok:
            out = (proc.stdout + proc.stderr).strip().replace("\n", "\n    ") if proc else ""
            self.problems.append(what + (f"\n    output:\n    {out}" if out else ""))


def case_free_acquire_beat_release(tmp: Path) -> list[str]:
    r, api = Result(), MockLeaseApi(held_for_s=0)
    try:
        env = job_env(tmp, api)
        p = run("Acquire", env)
        r.check(p.returncode == 0, f"acquire exit {p.returncode}, want 0", p)
        r.check(held_flag(tmp), "RIG_LEASE_HELD=true not written to GITHUB_ENV", p)
        acq = [b for path, b, _ in api.requests if path == "/rig-lease/acquire"]
        r.check(len(acq) == 1, f"{len(acq)} acquire requests, want 1")
        if acq:
            want = {"repo": "zbynekdrlik/restreamer", "run_id": "4242", "job": "e2e-fb-push-stream-lan",
                    "run_url": "https://github.com/zbynekdrlik/restreamer/actions/runs/4242", "max_hold_s": 2700,
                    "reason": "FB push E2E (e2e-fb-push-stream-lan, run 4242)", "resources": ["strih-snv", "stream-snv"]}
            r.check(acq[0] == want, f"acquire body {acq[0]}, want {want}")
        r.check(all(a == f"Bearer {TOKEN}" for _, _, a in api.requests), "a request without the bearer token")
        # The detached heartbeat beats while the job streams (other steps run meanwhile).
        deadline = time.time() + 10
        while api.beats < 2 and time.time() < deadline:
            time.sleep(0.2)
        r.check(api.beats >= 2, f"{api.beats} heartbeats after the acquire, want >= 2")
        beat_body = [b for path, b, _ in api.requests if path == "/rig-lease/heartbeat"]
        r.check(bool(beat_body) and beat_body[0] == {"lease_id": LEASE_ID}, f"heartbeat body {beat_body[:1]}")
        p = run("Release", env)
        r.check(p.returncode == 0, f"release exit {p.returncode}, want 0", p)
        rel = [b for path, b, _ in api.requests if path == "/rig-lease/release"]
        r.check(rel == [{"lease_id": LEASE_ID}], f"release requests {rel}, want one with the acquired lease")
        beats_at_release = api.beats
        time.sleep(2.5)
        r.check(api.beats == beats_at_release, "the heartbeat kept beating after the release")
        p = run("Release", env)
        r.check(p.returncode == 0 and "no lease held" in p.stdout, "a second release is not a no-op", p)
    finally:
        api.close()
    return r.problems


def case_waits_for_camera_box_then_acquires(tmp: Path) -> list[str]:
    r, api = Result(), MockLeaseApi(held_for_s=3)
    try:
        env = job_env(tmp, api)
        t0 = time.time()
        p = run("Acquire", env)
        r.check(p.returncode == 0, f"acquire exit {p.returncode}, want 0", p)
        r.check(time.time() - t0 >= 2, "acquired before camera-box let go")
        r.check("camera-box full-path" in p.stdout, "the wait does not name the holder", p)
        r.check("queue position 2" in p.stdout, "the wait does not show our place in the line", p)
        r.check(held_flag(tmp), "RIG_LEASE_HELD=true not written", p)
        run("Release", env)
    finally:
        api.close()
    return r.problems


def case_budget_spent_fails_with_holder(tmp: Path) -> list[str]:
    r, api = Result(), MockLeaseApi(held_for_s=None)
    try:
        env = job_env(tmp, api, RIG_LEASE_DEADLINE_EPOCH=str(int(time.time() - 30)))
        p = run("Acquire", env)
        r.check(p.returncode == 1, f"exit {p.returncode}, want 1 (the rig stays camera-box's)", p)
        r.check("camera-box full-path" in p.stdout and "budget" in p.stdout, "no holder/budget in the error", p)
        r.check(not held_flag(tmp), "RIG_LEASE_HELD written without a lease", p)
        r.check(api.paths() == ["/rig-lease/acquire"], f"requests {api.paths()}, want one acquire")
    finally:
        api.close()
    return r.problems


def case_no_token_is_fail_open(tmp: Path) -> list[str]:
    r, api = Result(), MockLeaseApi(held_for_s=0)
    try:
        env = job_env(tmp, api, RIG_LEASE_TOKEN="")
        p = run("Acquire", env)
        r.check(p.returncode == 0 and "RIG_LEASE_TOKEN is not set" in p.stdout, "no token is not fail-open", p)
        r.check(api.requests == [], "a request went out without a token")
        r.check(not held_flag(tmp), "RIG_LEASE_HELD written without a lease", p)
    finally:
        api.close()
    return r.problems


def case_unreachable_is_fail_open(tmp: Path) -> list[str]:
    r = Result()
    env = job_env(tmp, None)
    p = run("Acquire", env)
    r.check(p.returncode == 0 and "unreachable" in p.stdout, "an unreachable server is not fail-open", p)
    r.check(not held_flag(tmp), "RIG_LEASE_HELD written without a lease", p)
    return r.problems


def case_unauthorized_fails(tmp: Path) -> list[str]:
    r, api = Result(), MockLeaseApi(held_for_s=0, status=401)
    try:
        p = run("Acquire", job_env(tmp, api))
        r.check(p.returncode == 1 and "401" in p.stdout, "a 401 does not fail the job", p)
    finally:
        api.close()
    return r.problems


def case_lost_lease_fails_at_release(tmp: Path) -> list[str]:
    r, api = Result(), MockLeaseApi(held_for_s=0, lose_after_beats=1)
    try:
        env = job_env(tmp, api)
        p = run("Acquire", env)
        r.check(p.returncode == 0, f"acquire exit {p.returncode}", p)
        deadline = time.time() + 10
        while api.beats < 1 and time.time() < deadline:
            time.sleep(0.2)
        time.sleep(1)
        p = run("Release", env)
        r.check(p.returncode == 1 and "lost" in p.stdout, "a reclaimed lease does not fail the job", p)
    finally:
        api.close()
    return r.problems


def owner_process() -> subprocess.Popen:
    """Stands in for the job's Runner.Worker (CI_JOB_OWNER_PID): killing it is a force-cancel."""
    return subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)"])


def wait_until(pred, seconds: float) -> bool:
    end = time.time() + seconds
    while time.time() < end:
        if pred():
            return True
        time.sleep(0.2)
    return pred()


def case_force_cancel_releases_the_lease(tmp: Path) -> list[str]:
    # #349: a force-cancel kills Runner.Worker without the job-end cleanup and without
    # the Release step. Run 38745691029's heartbeat beat on until it was killed by hand.
    r, api, owner = Result(), MockLeaseApi(held_for_s=0), owner_process()
    try:
        env = job_env(tmp, api, CI_JOB_OWNER_PID=str(owner.pid))
        p = run("Acquire", env)
        r.check(p.returncode == 0, f"acquire exit {p.returncode}, want 0", p)
        r.check(wait_until(lambda: api.beats >= 1, 10), "no heartbeat while the job runs")
        owner.kill()
        owner.wait()
        released = wait_until(lambda: "/rig-lease/release" in api.paths(), 10)
        r.check(released, "the orphaned heartbeat did not release the lease after its job died")
        rel = [b for path, b, _ in api.requests if path == "/rig-lease/release"]
        r.check(rel == [{"lease_id": LEASE_ID}], f"release requests {rel}, want one with the job's lease")
        beats = api.beats
        time.sleep(2.5)
        r.check(api.beats == beats, "the heartbeat kept beating after its job died")
        r.check(not (tmp / "rig-lease-id").exists(), "the lease file is left behind")
        # A live job with a false "gone" must fail loudly at Release, not pass with "no lease held".
        r.check((tmp / "rig-lease-lost").exists(), "the heartbeat's own release left no lost-file for Release")
        log = (tmp / "rig-lease-beat.log").read_text(encoding="utf-8-sig") if (tmp / "rig-lease-beat.log").exists() else ""
        r.check("job ended" in log, f"the heartbeat log does not say why it released: {log!r}")
    finally:
        if owner.poll() is None:
            owner.kill()
        api.close()
    return r.problems


def case_next_jobs_lease_is_left_alone(tmp: Path) -> list[str]:
    # The next job on the runner reuses RUNNER_TEMP and writes ITS lease id there: an
    # orphaned heartbeat must neither beat nor release a lease that is not its own.
    r, api, owner = Result(), MockLeaseApi(held_for_s=0), owner_process()
    other = "cd" * 16
    try:
        env = job_env(tmp, api, CI_JOB_OWNER_PID=str(owner.pid))
        p = run("Acquire", env)
        r.check(p.returncode == 0, f"acquire exit {p.returncode}, want 0", p)
        r.check(wait_until(lambda: api.beats >= 1, 10), "no heartbeat while the job runs")
        (tmp / "rig-lease-id").write_text(other, encoding="ascii")
        time.sleep(3)
        owner.kill()
        owner.wait()
        time.sleep(2.5)
        foreign = [(path, b) for path, b, _ in api.requests if b.get("lease_id") == other]
        r.check(foreign == [], f"the old heartbeat touched the next job's lease: {foreign}")
        r.check((tmp / "rig-lease-id").read_text(encoding="ascii") == other, "the next job's lease file was removed")
    finally:
        if owner.poll() is None:
            owner.kill()
        api.close()
    return r.problems


def case_over_ceiling_is_final(tmp: Path) -> list[str]:
    # camera-box issue 1580: a hold over our ceiling without a booking answers 403. It is
    # final: one request, no retry, the job fails naming the booking.
    r, api = Result(), MockLeaseApi(held_for_s=0)
    try:
        env = job_env(tmp, api, RIG_LEASE_HOLD_S="4500")
        api_ceiling = run("Acquire", env)
        r.check(api_ceiling.returncode == 0, "a hold AT the ceiling is refused", api_ceiling)
        run("Release", env)
        api.requests.clear()
        # The script refuses an over-ceiling hold itself, before any request ...
        p = run("Acquire", job_env(tmp, api, RIG_LEASE_HOLD_S="5400"))
        r.check(p.returncode == 1 and "4500" in p.stdout, f"exit {p.returncode}: a 5400 s hold is not refused", p)
        r.check(api.requests == [], f"requests {api.paths()}: an over-ceiling hold reached the server")
        r.check(not held_flag(tmp), "RIG_LEASE_HELD written without a lease", p)
    finally:
        api.close()
    return r.problems


def case_server_403_is_final(tmp: Path) -> list[str]:
    r, api = Result(), MockLeaseApi(held_for_s=None, status=403)
    try:
        p = run("Acquire", job_env(tmp, api))
        r.check(p.returncode == 1 and "403" in p.stdout and "booking" in p.stdout,
                f"exit {p.returncode}: a 403 does not fail naming the booking", p)
        r.check(api.paths() == ["/rig-lease/acquire"], f"requests {api.paths()}: a 403 was retried")
    finally:
        api.close()
    return r.problems


def case_extends_before_the_hold_runs_out(tmp: Path) -> list[str]:
    # #458: the release no longer slides with the heartbeat. Inside the margin the
    # heartbeat asks for one more step, once, and keeps beating.
    r, api = Result(), MockLeaseApi(held_for_s=0)
    try:
        env = job_env(tmp, api, RIG_LEASE_HOLD_S="60", RIG_LEASE_EXTEND_MARGIN_S="60",
                      RIG_LEASE_EXTEND_STEP_S="1800")
        p = run("Acquire", env)
        r.check(p.returncode == 0, f"acquire exit {p.returncode}", p)
        r.check(wait_until(lambda: api.beats >= 4, 15), f"{api.beats} heartbeats, want >= 4")
        ext = [b for path, b, _ in api.requests if path == "/rig-lease/extend"]
        r.check(len(ext) == 1, f"{len(ext)} extend requests, want exactly 1")
        if ext:
            r.check(ext[0].get("lease_id") == LEASE_ID and ext[0].get("max_hold_s") == 1860,
                    f"extend body {ext[0]}, want our lease and the new total 1860")
            r.check("FB push E2E" in ext[0].get("reason", ""), f"extend reason {ext[0].get('reason')!r}")
        p = run("Release", env)
        r.check(p.returncode == 0, f"release exit {p.returncode}", p)
        r.check("hold extended to 1860s" in p.stdout, "the heartbeat log does not show the extend", p)
    finally:
        api.close()
    return r.problems


def case_refused_extend_is_not_asked_again(tmp: Path) -> list[str]:
    r, api = Result(), MockLeaseApi(held_for_s=0, extend_status=403)
    try:
        env = job_env(tmp, api, RIG_LEASE_HOLD_S="60", RIG_LEASE_EXTEND_MARGIN_S="60")
        p = run("Acquire", env)
        r.check(p.returncode == 0, f"acquire exit {p.returncode}", p)
        r.check(wait_until(lambda: api.beats >= 4, 15), f"{api.beats} heartbeats, want >= 4 (beats go on)")
        ext = [b for path, b, _ in api.requests if path == "/rig-lease/extend"]
        r.check(len(ext) == 1, f"{len(ext)} extend requests after a 403, want 1")
        p = run("Release", env)
        r.check("refused" in p.stdout, "the heartbeat log does not show the refused extend", p)
    finally:
        api.close()
    return r.problems


def case_no_extend_inside_the_hold(tmp: Path) -> list[str]:
    r, api = Result(), MockLeaseApi(held_for_s=0)
    try:
        env = job_env(tmp, api)  # 2700 s hold, 300 s margin
        p = run("Acquire", env)
        r.check(p.returncode == 0, f"acquire exit {p.returncode}", p)
        r.check(wait_until(lambda: api.beats >= 3, 15), f"{api.beats} heartbeats, want >= 3")
        r.check("/rig-lease/extend" not in api.paths(), "an extend was asked far inside the declared hold")
        run("Release", env)
    finally:
        api.close()
    return r.problems


CASES = [
    ("free rig: acquire, heartbeat while streaming, release once", case_free_acquire_beat_release),
    ("camera-box holds the rig: wait inside the budget, then acquire", case_waits_for_camera_box_then_acquires),
    ("camera-box holds the rig past the budget: fail, naming the holder", case_budget_spent_fails_with_holder),
    ("no token: fail-open, no request", case_no_token_is_fail_open),
    ("server unreachable: fail-open", case_unreachable_is_fail_open),
    ("401: our bug, the job fails", case_unauthorized_fails),
    ("heartbeat 404 (lease reclaimed): Release fails the job", case_lost_lease_fails_at_release),
    ("force-cancel (Runner.Worker gone, no Release): the heartbeat releases its lease and exits",
     case_force_cancel_releases_the_lease),
    ("the next job's lease in the same RUNNER_TEMP: the old heartbeat leaves it alone",
     case_next_jobs_lease_is_left_alone),
    ("a hold over our ceiling: refused before any request (a booking is dcontroller's)", case_over_ceiling_is_final),
    ("server 403 booking_required: final, no retry", case_server_403_is_final),
    ("near the end of the declared hold: one extend, beats go on", case_extends_before_the_hold_runs_out),
    ("extend refused (403): not asked again, beats go on", case_refused_extend_is_not_asked_again),
    ("far inside the declared hold: no extend", case_no_extend_inside_the_hold),
]


def main() -> int:
    failed = 0
    for name, case in CASES:
        with tempfile.TemporaryDirectory() as tmp_s:
            try:
                problems = case(Path(tmp_s))
            except subprocess.TimeoutExpired as e:
                problems = [f"timed out after {e.timeout}s"]
            finally:
                # A failed case must not leave its heartbeat running (Release stops it).
                run("Release", job_env(Path(tmp_s), None))
        if problems:
            failed += 1
            print(f"FAIL {name}")
            for p in problems:
                print(f"  - {p}")
        else:
            print(f"ok   {name}")
    print(f"{len(CASES) - failed}/{len(CASES)} scenarios passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
