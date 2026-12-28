#!/usr/bin/env python3
"""#469: run scripts/ci/ingest-fault.ps1 in real pwsh against a mock host + VPS.

The sustained YT gate dot-sources that file. Each case starts a stdlib HTTP server
playing the host (`POST /api/v1/delivery/fault/sever-ingest`, `GET /api/v1/audit`)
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

    def __init__(self, sever=None, audit=None, log=None) -> None:
        self.sever_answers = list(sever or [])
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
                if self.path != "/api/v1/delivery/fault/sever-ingest" or not mock.sever_answers:
                    self.answer(404, "no such route")
                    return
                self.answer(*mock.sever_answers.pop(0))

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
            "-RetryDelaySec 0")

    m = Mock(sever=[ok])
    code, out = run_ps(call.format(base=m.base))
    m.close()
    posts = [r for r in m.requests if r["method"] == "POST"]
    check("sever: posts the event, alias and ingest as JSON to the host relay", code == 0
          and len(posts) == 1 and posts[0]["body"] == {"event_id": 9278, "alias": fx.ALIAS,
                                                       "ingest": "primary"}
          and posts[0]["type"] == "application/json"
          and "#469 severed the ingest of 'e2e rtmp' (last pushed chunk 8" in out,
          (code, m.requests, out))

    m = Mock(sever=[(409, "VPS 409: {\"error\":\"fault_injection_disabled\"}")])
    code, out = run_ps(call.format(base=m.base))
    m.close()
    check("sever: a refusal fails the gate at once, with the relay's reason", code != 0
          and "FAILED: (#469) the ingest of 'e2e rtmp' could not be severed" in out
          and "fault_injection_disabled" in out
          and len([r for r in m.requests if r["method"] == "POST"]) == 1, (code, out))

    busy = (409, "VPS 409: {\"error\":\"no_live_session\"}")
    m = Mock(sever=[busy, ok])
    code, out = run_ps(call.format(base=m.base))
    m.close()
    check("sever: an ingest between sessions gets ONE retry -> pass", code == 0
          and len([r for r in m.requests if r["method"] == "POST"]) == 2
          and "one retry" in out, (code, out))

    m = Mock(sever=[busy, busy, ok])
    code, out = run_ps(call.format(base=m.base))
    m.close()
    check("sever: still between sessions on the retry -> fail, no third try", code != 0
          and "no_live_session" in out
          and len([r for r in m.requests if r["method"] == "POST"]) == 2, (code, out))


def log_cases(tmp: Path) -> None:
    def call(m: Mock, token: str = TOKEN) -> tuple[int, str]:
        d = tmp / f"log-{len(os.listdir(tmp))}"
        d.mkdir()
        return run_ps(f"Test-IngestFaultLog -VpsBase '{m.base}' "
                      f"-Headers @{{ Authorization = '{token}' }} -Alias '{fx.ALIAS}' "
                      f"-Dir '{d}'")

    m = Mock(log=fx.as_api(fx.good_log()))
    code, out = call(m)
    m.close()
    gets = [r for r in m.requests if r["path"] == "/api/logs"]
    check("log: fetches the VPS log with the bearer and passes a good log", code == 0
          and len(gets) == 1 and gets[0]["query"] == {"limit": "20000"}
          and "#469 VPS log check of 'e2e rtmp': pass" in out, (code, out))

    m = Mock(log=fx.as_api([x for x in fx.good_log() if x != fx.resend(9)]))
    code, out = call(m)
    m.close()
    check("log: a failing judgement fails the gate with the script's reason", code != 0
          and "FAILED: (#469) the VPS log check of" in out
          and "for the chunk the sever killed" in out, (code, out))

    m = Mock(log=fx.as_api(fx.good_log()))
    code, out = call(m, token="Bearer wrong")
    m.close()
    check("log: a refused VPS log read fails the gate, before any judgement", code != 0
          and "FAILED: (#469) the VPS log could not be read" in out
          and "401" in out and "the VPS log check" not in out, (code, out))


def deaths_cases(tmp: Path) -> None:
    def call(m: Mock) -> tuple[int, str]:
        d = tmp / f"deaths-{len(os.listdir(tmp))}"
        d.mkdir()
        return run_ps(f"$n = Get-NetPushDeaths -HostBase '{m.base}' -EventId 9278 "
                      f"-Since '2026-12-18T01:29:00.000Z' -Dir '{d}'\n"
                      "Write-Output ('NET=' + ($n | ConvertTo-Json -Compress))")

    audit = {
        "fault_injected": [fx.fault_row(0)],
        "endpoint_rtmp_push_died": [fx.pdeath(-200), fx.pdeath(-100), fx.pdeath(1.5),
                                    fx.pdeath(3, "e2e fast")],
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
          and "deaths: e2e rtmp -> 1 injected by the #469 sever, excused" in out, (code, net, out))
    check("deaths: reads the two actions of this event's window", queries ==
          ["endpoint_rtmp_push_died", "fault_injected"] and scoped,
          m.requests)

    audit["endpoint_rtmp_push_died"] = [fx.pdeath(-200)]
    m = Mock(audit=audit)
    code, out = call(m)
    m.close()
    check("deaths: a sever without its death row fails the gate", code != 0
          and "FAILED: (#469) the injected death does not match" in out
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
    """Get-SeverExcusedStreams hands the sample's YouTube status to the gate script
    and returns the titles it excused (#476: the grade 'ok' after the planned death)."""
    d = tmp / "excuse"
    d.mkdir()

    def call(streams: object) -> tuple[int, str]:
        doc = json.dumps(streams if isinstance(streams, dict) else {"streams": streams})
        return run_ps(f"$yt = '{doc}' | ConvertFrom-Json\n"
                      f"$t = @(Get-SeverExcusedStreams -Status $yt -Alias '{fx.ALIAS}' "
                      f"-Dir '{d}' -Sample 5)\n"
                      "Write-Host \"titles=[$($t -join '|')] count=$($t.Count)\"")

    code, out = call([fx.yt_stream(fx.ALIAS, "ok", "typeUnspecified"), fx.yt_stream("other", "good")])
    check("excuse: grade ok after the sever is excused and logged", code == 0
          and "titles=[e2e rtmp] count=1" in out
          and "sample 5: #469 excused: 'e2e rtmp' health=ok issues=typeUnspecified (the planned"
          in out, (code, out))

    code, out = call([fx.yt_stream(fx.ALIAS, "bad", "videoIngestionStarved")])
    check("excuse: a real issue -> nothing excused", code == 0
          and "titles=[] count=0" in out and "#469 excused" not in out, (code, out))

    code, out = call([fx.yt_stream(fx.ALIAS, "good")])
    check("excuse: a good stream -> nothing excused", code == 0
          and "titles=[] count=0" in out, (code, out))

    code, out = call({"items": []})
    check("excuse: an unreadable YouTube status fails the gate", code != 0
          and "FAILED: (#469) the grade excuse could not read" in out, (code, out))


def issue_print_cases() -> None:
    """Write-YtSampleIssues prints what YouTube reports for every stream on a sample
    that is not good, before the tolerated blip's `continue` skips the issue check
    (#469: dev run 50401764232 attempt 2 failed on health 'ok' after a planned death, and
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
        log_cases(tmp)
        deaths_cases(tmp)
        unreadable_input_case(tmp)
        excuse_cases(tmp)
        issue_print_cases()
    print(f"\n{len(FAILS)} failed" if FAILS else "\nall ingest-fault.ps1 cases pass")
    return 1 if FAILS else 0


if __name__ == "__main__":
    sys.exit(main())
