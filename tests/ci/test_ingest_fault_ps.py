#!/usr/bin/env python3
"""#469: run scripts/ci/ingest-fault.ps1 in real pwsh against a mock host + VPS.

The sustained YT gate dot-sources that file. Each case starts a stdlib HTTP server
playing the host (`POST /api/v1/delivery/fault/sever-ingest` and `.../stall-ingest`,
`GET /api/v1/audit`)
and the VPS (`GET /api/logs`), calls one function, and checks the exit code, what the
function sent, and what it returned. The judging itself is ingest_fault_gate.py
(tested by test_ingest_fault_gate.py), called for real here.

`pwsh` on Linux (what the stream box runs, #417), or the interpreter named by
$OBS_TEST_PWSH. Stdlib only. Exit 0 when every case passes.
"""

from __future__ import annotations

import http.server
import json
import os
import subprocess
import sys
import tempfile
import threading
from pathlib import Path
from urllib.parse import parse_qs, urlparse

ROOT = Path(__file__).resolve().parents[2]
HELPER = ROOT / "scripts" / "ci" / "ingest-fault.ps1"

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.dont_write_bytecode = True
import test_ingest_fault_gate as fx  # noqa: E402  (the log + audit fixtures)

FAILS: list[str] = []
TOKEN = "Bearer test-token-469"


def check(name: str, cond: bool, detail: object = "") -> None:
    print(f"{'ok  ' if cond else 'FAIL'} {name}{'' if cond else f': {detail}'}")
    if not cond:
        FAILS.append(name)


class Mock:
    """Host + VPS in one server. `sever` is a list of (status, body) answers, one
    per sever request; `audit` maps an action to its rows; `log` is the VPS log."""

    def __init__(self, sever=None, audit=None, log=None, stall=None) -> None:
        self.sever_answers = list(sever or [])
        self.stall_answers = list(stall or [])
        self.audit = audit or {}
        self.log = log or {"entries": []}
        self.requests: list[dict] = []
        mock = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def answer(self, status: int, body: object) -> None:
                payload = (body if isinstance(body, str) else json.dumps(body)).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def do_POST(self) -> None:  # noqa: N802 (http.server API)
                n = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(n) or b"null")
                mock.requests.append({"method": "POST", "path": self.path, "body": body,
                                      "type": self.headers.get("Content-Type")})
                answers = {"/api/v1/delivery/fault/sever-ingest": mock.sever_answers,
                           "/api/v1/delivery/fault/stall-ingest": mock.stall_answers}
                queue = answers.get(self.path)
                if not queue:
                    self.answer(404, "no such route")
                    return
                self.answer(*queue.pop(0))

            def do_GET(self) -> None:  # noqa: N802
                url = urlparse(self.path)
                q = {k: v[0] for k, v in parse_qs(url.query).items()}
                mock.requests.append({"method": "GET", "path": url.path, "query": q,
                                      "auth": self.headers.get("Authorization")})
                if url.path == "/api/logs":
                    if self.headers.get("Authorization") != TOKEN:
                        self.answer(401, "unauthorized")
                    else:
                        self.answer(200, mock.log)
                elif url.path == "/api/v1/audit":
                    self.answer(200, {"rows": mock.audit.get(q.get("action"), []), "total": 0})
                else:
                    self.answer(404, "no such route")

            def log_message(self, *args) -> None:
                return

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.base = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self) -> None:
        self.server.shutdown()


def interpreter() -> list[str]:
    return [os.environ.get("OBS_TEST_PWSH") or "pwsh"]


def run_ps(body: str) -> tuple[int, str]:
    script = f"$ErrorActionPreference = 'Stop'\n. '{HELPER}'\n{body}\n"
    p = subprocess.run([*interpreter(), "-NoProfile", "-NonInteractive", "-Command", script],
                       capture_output=True, text=True, timeout=120)
    return p.returncode, p.stdout + p.stderr


def sever_cases() -> None:
    ok = (200, {"alias": fx.ALIAS, "ingest": "primary", "last_pushed_chunk_id": 8, "unix_ms": 5})
    call = (f"Invoke-IngestSever -HostBase '{{base}}' -EventId 9278 -Alias '{fx.ALIAS}' "
            f"-Ingest {{ingest}} -RetryDelaySec 0")

    m = Mock(sever=[ok])
    code, out = run_ps(call.format(base=m.base, ingest="primary"))
    m.close()
    posts = [r for r in m.requests if r["method"] == "POST"]
    check("sever: posts the event, alias and ingest as JSON to the host relay", code == 0
          and len(posts) == 1 and posts[0]["body"] == {"event_id": 9278, "alias": fx.ALIAS,
                                                       "ingest": "primary"}
          and posts[0]["type"] == "application/json"
          and "#469 severed the primary ingest of 'e2e rtmp' (last pushed chunk 8" in out,
          (code, m.requests, out))

    m = Mock(sever=[(409, "VPS 409: {\"error\":\"fault_injection_disabled\"}")])
    code, out = run_ps(call.format(base=m.base, ingest="backup"))
    m.close()
    check("sever: a refusal fails the gate at once, with the relay's reason", code != 0
          and "FAILED: (#469) the backup ingest of 'e2e rtmp' could not be severed" in out
          and "fault_injection_disabled" in out
          and len([r for r in m.requests if r["method"] == "POST"]) == 1, (code, out))

    busy = (409, "VPS 409: {\"error\":\"no_live_session\"}")
    m = Mock(sever=[busy, ok])
    code, out = run_ps(call.format(base=m.base, ingest="primary"))
    m.close()
    check("sever: an ingest between sessions gets ONE retry -> pass", code == 0
          and len([r for r in m.requests if r["method"] == "POST"]) == 2
          and "one retry" in out, (code, out))

    m = Mock(sever=[busy, busy, ok])
    code, out = run_ps(call.format(base=m.base, ingest="primary"))
    m.close()
    check("sever: still between sessions on the retry -> fail, no third try", code != 0
          and "no_live_session" in out
          and len([r for r in m.requests if r["method"] == "POST"]) == 2, (code, out))

    m = Mock(sever=[ok])
    code, out = run_ps(call.format(base=m.base, ingest="both"))
    m.close()
    check("sever: an ingest name outside primary|backup is refused before any request",
          code != 0 and not m.requests and "does not belong to the set" in out, (code, out))


def stall_cases() -> None:
    ok = (200, {"alias": fx.ALIAS, "ingest": "backup", "stall_ms": 14000,
                "last_pushed_chunk_id": 30, "unix_ms": 5})
    call = (f"Invoke-IngestStall -HostBase '{{base}}' -EventId 9278 -Alias '{fx.ALIAS}' "
            f"-StallMs {{ms}} -RetryDelaySec 0")

    m = Mock(stall=[ok])
    code, out = run_ps(call.format(base=m.base, ms=14000))
    m.close()
    posts = [r for r in m.requests if r["method"] == "POST"]
    check("stall: posts the event, alias, backup and length as JSON to the stall relay",
          code == 0 and len(posts) == 1
          and posts[0]["path"] == "/api/v1/delivery/fault/stall-ingest"
          and posts[0]["body"] == {"event_id": 9278, "alias": fx.ALIAS, "ingest": "backup",
                                   "stall_ms": 14000}
          and posts[0]["type"] == "application/json"
          and "#469 stalled the backup ingest of 'e2e rtmp' for 14000 ms (last pushed chunk 30"
          in out, (code, m.requests, out))

    m = Mock(stall=[(400, "VPS 400: {\"error\":\"bad_stall_ms\"}")])
    code, out = run_ps(call.format(base=m.base, ms=999))
    m.close()
    check("stall: a refusal fails the gate at once, with the relay's reason", code != 0
          and "FAILED: (#469) the backup ingest of 'e2e rtmp' could not be stalled" in out
          and "bad_stall_ms" in out
          and len([r for r in m.requests if r["method"] == "POST"]) == 1, (code, out))

    busy = (409, "VPS 409: {\"error\":\"no_live_session\"}")
    m = Mock(stall=[busy, ok])
    code, out = run_ps(call.format(base=m.base, ms=14000))
    m.close()
    check("stall: a backup between sessions gets ONE retry -> pass", code == 0
          and len([r for r in m.requests if r["method"] == "POST"]) == 2
          and "one retry" in out, (code, out))

    m = Mock(stall=[busy, busy, ok])
    code, out = run_ps(call.format(base=m.base, ms=14000))
    m.close()
    check("stall: still between sessions on the retry -> fail, no third try", code != 0
          and "no_live_session" in out
          and len([r for r in m.requests if r["method"] == "POST"]) == 2, (code, out))

    m = Mock(sever=[ok])
    code, out = run_ps(call.format(base=m.base, ms=14000))
    m.close()
    check("stall: never goes to the sever route", code != 0
          and all(r["path"] != "/api/v1/delivery/fault/sever-ingest" for r in m.requests),
          (code, m.requests))


def log_cases(tmp: Path) -> None:
    def call(m: Mock, check_name: str, token: str = TOKEN) -> tuple[int, str]:
        d = tmp / f"log-{check_name}-{len(os.listdir(tmp))}"
        d.mkdir()
        return run_ps(f"Test-IngestFaultLog -VpsBase '{m.base}' "
                      f"-Headers @{{ Authorization = '{token}' }} -Alias '{fx.ALIAS}' "
                      f"-Dir '{d}' -Check {check_name}")

    m = Mock(log=fx.as_api(fx.good_log()))
    code, out = call(m, "log")
    m.close()
    gets = [r for r in m.requests if r["path"] == "/api/logs"]
    check("log: fetches the VPS log with the bearer and passes a good log", code == 0
          and len(gets) == 1 and gets[0]["query"] == {"limit": "20000"}
          and "#469 VPS log check 'log' of 'e2e rtmp': pass" in out, (code, out))

    m = Mock(log=fx.as_api(fx.good_log() + [fx.resend(9)]))
    code, out = call(m, "log")
    m.close()
    check("log: a failing judgement fails the gate with the script's reason", code != 0
          and "FAILED: (#469) the VPS log check 'log'" in out and "re-sent chunk(s) [9]" in out,
          (code, out))

    m = Mock(log=fx.as_api(fx.good_log()))
    code, out = call(m, "log", token="Bearer wrong")
    m.close()
    check("log: a refused VPS log read fails the gate, before any judgement", code != 0
          and "FAILED: (#469) the VPS log could not be read for the 'log' check" in out
          and "401" in out and "the VPS log check" not in out, (code, out))

    drift = fx.both(range(30, 40)) + fx.both(range(40, 45), shift=1400)
    m = Mock(log=fx.as_api(drift))
    code, out = call(m, "align")
    m.close()
    check("align: the end-of-window check fails on a later drift", code != 0
          and "chunk 40:" in out and "FAILED: (#469) the VPS log check 'align'" in out, (code, out))

    m = Mock(log=fx.as_api(fx.both(range(30, 40))))
    code, out = call(m, "align")
    m.close()
    check("align: an aligned log with no fault lines passes", code == 0, (code, out))

    m = Mock(log=fx.as_api(fx.stall_log()))
    code, out = call(m, "stall")
    m.close()
    check("stall: the backup's jump in step passes the stall check", code == 0
          and "#469 VPS log check 'stall' of 'e2e rtmp': pass" in out, (code, out))

    m = Mock(log=fx.as_api([x for x in fx.stall_log() if x != fx.dropped(35)]))
    code, out = call(m, "stall")
    m.close()
    check("stall: no drop after the stall fails the gate with the script's reason", code != 0
          and "FAILED: (#469) the VPS log check 'stall'" in out
          and "never fell past its queue bound" in out, (code, out))


def deaths_cases(tmp: Path) -> None:
    def call(m: Mock) -> tuple[int, str]:
        d = tmp / f"deaths-{len(os.listdir(tmp))}"
        d.mkdir()
        return run_ps(f"$n = Get-NetPushDeaths -HostBase '{m.base}' -EventId 9278 "
                      f"-Since '2026-12-18T01:29:00.000Z' -Dir '{d}'\n"
                      "Write-Output ('NET=' + ($n | ConvertTo-Json -Compress))")

    audit = {
        "fault_injected": [fx.fault_row("primary", 0), fx.fault_row("backup", 60)],
        "endpoint_rtmp_push_died": [fx.pdeath(-200), fx.pdeath(-100), fx.pdeath(1.5),
                                    fx.pdeath(3, "e2e fast")],
        "endpoint_backup_push_died": [fx.bdeath(60.4)],
    }
    m = Mock(audit=audit)
    code, out = call(m)
    m.close()
    net = next((json.loads(line[4:]) for line in out.splitlines() if line.startswith("NET=")), None)
    queries = sorted(r["query"]["action"] for r in m.requests if r["path"] == "/api/v1/audit")
    scoped = all(r["query"].get("event_id") == "9278" and r["query"].get("since") ==
                 "2026-12-18T01:29:00.000Z" for r in m.requests if r["path"] == "/api/v1/audit")
    check("deaths: returns the net death count per endpoint", code == 0
          and net == {fx.ALIAS: 2, "e2e fast": 1}
          and "deaths: e2e rtmp -> 1 injected by the #469 severs, excused" in out, (code, net, out))
    check("deaths: reads the three actions of this event's window", queries ==
          ["endpoint_backup_push_died", "endpoint_rtmp_push_died", "fault_injected"] and scoped,
          m.requests)

    audit["endpoint_rtmp_push_died"] = [fx.pdeath(-200)]
    m = Mock(audit=audit)
    code, out = call(m)
    m.close()
    check("deaths: a sever without its death row fails the gate", code != 0
          and "FAILED: (#469) the injected deaths do not match" in out
          and "wrote no endpoint_rtmp_push_died row" in out, (code, out))


def unreadable_input_case(tmp: Path) -> None:
    d = tmp / "deaths-unreadable"
    d.mkdir()

    m = Mock(audit={"fault_injected": "not-a-list-of-rows"})
    code, out = run_ps(f"$n = Get-NetPushDeaths -HostBase '{m.base}' -EventId 9278 "
                       f"-Since '2026-12-18T01:29:00.000Z' -Dir '{d}'")
    m.close()
    check("deaths: an unreadable audit answer is named as such, not as a mismatch", code != 0
          and "FAILED: (#469) an audit answer was unreadable" in out, (code, out))


def excuse_cases(tmp: Path) -> None:
    """Get-StallExcusedStreams hands the sample's YouTube status to the gate script
    and returns the titles it excused (#469: the stall window's starved stream)."""
    d = tmp / "excuse"
    d.mkdir()

    def call(streams: object, extra: str = "") -> tuple[int, str]:
        doc = json.dumps(streams if isinstance(streams, dict) else {"streams": streams})
        return run_ps(f"$yt = '{doc}' | ConvertFrom-Json\n"
                      f"$t = @(Get-StallExcusedStreams -Status $yt -Alias '{fx.ALIAS}' "
                      f"-Dir '{d}' -Sample 15{extra})\n"
                      "Write-Host \"titles=[$($t -join '|')] count=$($t.Count)\"")

    starved = "videoIngestionStarved"
    code, out = call([fx.yt_stream(fx.ALIAS, "bad", starved), fx.yt_stream("other", "good")])
    check("excuse: the stalled endpoint's starved stream is excused and logged", code == 0
          and "titles=[e2e rtmp] count=1" in out
          and "sample 15: #469 excused: 'e2e rtmp' health=bad issues=videoIngestionStarved" in out,
          (code, out))

    code, out = call([fx.yt_stream(fx.ALIAS, "bad", starved, "bitrateLow", "audioBitrateLow")])
    check("excuse: YouTube's bitrate advice next to the starvation is excused with it", code == 0
          and "titles=[e2e rtmp] count=1" in out
          and "issues=videoIngestionStarved,bitrateLow,audioBitrateLow" in out, (code, out))

    code, out = call([fx.yt_stream(fx.ALIAS, "bad", starved, "videoResolutionMismatch")])
    check("excuse: any other issue -> nothing excused", code == 0
          and "titles=[] count=0" in out and "#469 excused" not in out, (code, out))

    code, out = call([fx.yt_stream(fx.ALIAS, "good")])
    check("excuse: a good stream -> nothing excused", code == 0
          and "titles=[] count=0" in out, (code, out))

    code, out = call([fx.yt_stream(fx.ALIAS, "ok", "typeUnspecified")], " -Window severed")
    check("excuse: grade ok after a sever is excused and logged", code == 0
          and "titles=[e2e rtmp] count=1" in out
          and "#469 excused: 'e2e rtmp' health=ok issues=typeUnspecified (a planned death" in out,
          (code, out))

    code, out = call([fx.yt_stream(fx.ALIAS, "bad", starved)], " -Window severed")
    check("excuse: starvation before the stall -> nothing excused", code == 0
          and "titles=[] count=0" in out, (code, out))

    code, out = call({"items": []})
    check("excuse: an unreadable YouTube status fails the gate", code != 0
          and "FAILED: (#469) the stall excuse could not read" in out, (code, out))


def recovery_cases() -> None:
    """Get-PostStallBlips counts the bad samples after the stall window (#469): one is
    the general YouTube jitter allowance, a second one means YouTube never recovered,
    even with good samples between them."""
    def run(samples: list[tuple[int, str]]) -> tuple[int, str]:
        body = ["$n = 0"]
        for i, blip in samples:
            body.append(f"$n = Get-PostStallBlips -Count $n -Sample {i} "
                        f"-StallCheckSample 25 -Blip '{blip}'")
        body.append('Write-Host "post=$n"')
        return run_ps("\n".join(body))

    code, out = run([(14, "health=e2e rtmp:bad"), (20, "health=e2e rtmp:bad"),
                     (25, "health=e2e rtmp:bad")])
    check("recovery: bad samples inside the window are not counted", code == 0
          and "post=0" in out, (code, out))

    code, out = run([(26, ""), (27, "health=e2e rtmp:bad"), (28, ""), (29, "")])
    check("recovery: one bad sample after the window is tolerated", code == 0
          and "post=1" in out, (code, out))

    code, out = run([(26, "health=e2e rtmp:bad"), (27, ""), (28, "health=e2e rtmp:bad")])
    check("recovery: a second bad sample after the window fails, good ones between or not",
          code != 0 and "FAILED: (#469) YouTube did not recover after the stall" in out
          and "sample 28" in out, (code, out))


def issue_print_cases() -> None:
    """Write-YtSampleIssues prints what YouTube reports for every stream on a sample
    that is not good, before the tolerated blip's `continue` skips the issue check
    (#469: dev run 50401764232 attempt 2 failed on health 'ok' after the severs, and
    the log could not say which issue YouTube saw)."""
    def call(streams: list) -> tuple[int, str]:
        doc = json.dumps({"streams": streams})
        return run_ps(f"$yt = '{doc}' | ConvertFrom-Json\n"
                      "Write-YtSampleIssues -Streams @($yt.streams) -Sample 8")

    ok_stream = fx.yt_stream(fx.ALIAS, "ok")
    ok_stream["configuration_issues"] = [
        {"type": "bitrateHigh", "severity": "warning", "reason": "Check video settings",
         "description": "The current bitrate is higher than recommended."},
        {"type": "audioBitrateLow", "severity": "info", "reason": "Check audio settings"}]
    code, out = call([ok_stream, fx.yt_stream("other", "good", status="inactive")])
    check("issues: every stream with its status, health and each issue is printed", code == 0
          and "sample 8: YouTube 'e2e rtmp' active health=ok issues: bitrateHigh: "
              "Check video settings (warning) - The current bitrate is higher "
              "than recommended.; audioBitrateLow: Check audio settings (info)" in out
          and "sample 8: YouTube 'other' inactive health=good issues: none" in out, (code, out))

    code, out = call([])
    check("issues: no stream at all is said so", code == 0
          and "sample 8: YouTube lists no stream" in out, (code, out))

    bare = fx.yt_stream(fx.ALIAS, "noData")
    del bare["configuration_issues"]
    bare["health_status"] = None
    code, out = call([bare])
    check("issues: a stream without health or issues still prints its line", code == 0
          and "sample 8: YouTube 'e2e rtmp' active health=none issues: none" in out,
          (code, out))


def main() -> int:
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        sever_cases()
        stall_cases()
        log_cases(tmp)
        deaths_cases(tmp)
        unreadable_input_case(tmp)
        excuse_cases(tmp)
        recovery_cases()
        issue_print_cases()
    print(f"\n{len(FAILS)} failed" if FAILS else "\nall ingest-fault.ps1 cases pass")
    return 1 if FAILS else 0


if __name__ == "__main__":
    sys.exit(main())
