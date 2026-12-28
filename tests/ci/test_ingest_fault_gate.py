#!/usr/bin/env python3
"""#469: scripts/ci/ingest_fault_gate.py, the ingest fault gate of the sustained YT gate.

The log fixtures are built from the EXACT line formats rs-delivery writes: the
golden file tests/ci/fixtures/vps_log_lines.json holds one line of each kind, the
rs-delivery tests assert their builders produce it, and `golden_cases` below asserts
these fixture builders and the gate's regexes agree with it. Logs are served newest
first, as the VPS `/api/logs` does. The audit fixtures have the host
`/api/v1/audit` shape. Every case runs the real CLI (exit code + stdout JSON) and
checks the reason it gives. Stdlib only, no network. Exit 0 when every case passes.
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "ci" / "ingest_fault_gate.py"
GOLDEN = ROOT / "tests" / "ci" / "fixtures" / "vps_log_lines.json"

sys.path.insert(0, str(SCRIPT.parent))
sys.dont_write_bytecode = True
import ingest_fault_gate as gate  # noqa: E402

ALIAS = "e2e rtmp"
FAILS: list[str] = []


def check(name: str, cond: bool, detail: object = "") -> None:
    print(f"{'ok  ' if cond else 'FAIL'} {name}{'' if cond else f': {detail}'}")
    if not cond:
        FAILS.append(name)


# --- the rs-delivery line formats ----------------------------------------------

# The wall clock of wire ts 0: a push paced in real time starts at T0 + first_ts.
WALL0 = 1793139459000


def push(cid: int, first_ts: int, alias: str = ALIAS, late_ms: int = 0) -> tuple[str, str]:
    """chunk_push_log.rs `chunk_push_line` (golden: `chunk_push`). The push starts
    in real time, `late_ms` after it (the push behind its clock)."""
    start = WALL0 + first_ts + late_ms
    return ("chunk_push", f"chunk_push alias={alias} ingest=primary chunk_id={cid} "
            f"first_ts={first_ts} last_ts={first_ts + 1980} start_unix_ms={start} "
            f"end_unix_ms={start + 990}")


def fault(last: int, alias: str = ALIAS, unix_ms: int | None = None) -> tuple[str, str]:
    """ingest_fault.rs `fault_injected_line` (golden: `fault_injected`). The sever
    lands SENT_MS into the chunk after the last pushed one."""
    if unix_ms is None:
        unix_ms = WALL0 + ts(last) + 2000 + SENT_MS
    return ("rs_delivery::api_fault", f"fault_injected alias={alias} ingest=primary "
            f"last_pushed_chunk_id={last} unix_ms={unix_ms} (#469)")


def resend(cid: int, alias: str = ALIAS) -> tuple[str, str]:
    """chunk_push_log.rs `resend_line` (golden: `resend`)."""
    return ("rs_delivery::endpoint_consumer_helpers",
            f"rtmp_push: re-sending the failed chunk on the fresh session (#368): "
            f"alias={alias} chunk_id={cid}")


GAP = ("log_buffer::gap", "1234 log entries between the session start and the newest ones were evicted")
# The dead session got this much of chunk 9 out: the re-send's new mapping puts every
# later chunk that much later on the wire.
SENT_MS = 1000


def ts(cid: int) -> int:
    return 1 + cid * 2000


def steady(cids, late: dict[int, int] | None = None) -> list[tuple[str, str]]:
    """Pushes in real time after the re-send, except the ones named in `late`."""
    return [push(c, ts(c) + SENT_MS, late_ms=(late or {}).get(c, 0)) for c in cids]


def good_log(late: dict[int, int] | None = None) -> list[tuple[str, str]]:
    """Chronological: steady 1..8, the sever mid-9, 9 re-sent on the fresh session (its
    line starts at the dead first try, before its new wire ts), steady to 40 with the
    reconnect's delay caught up. An unrelated endpoint dies and re-sends meanwhile."""
    lines = [push(c, ts(c)) for c in range(1, 9)]
    lines += [fault(8), resend(9), push(9, ts(9) + SENT_MS, late_ms=-SENT_MS)]
    lines += [resend(40, alias="e2e fast"), push(40, 999, alias="e2e fast")]
    lines += steady(range(10, 41), late if late is not None else {10: 700, 11: 367, 12: 34})
    return lines


def as_api(lines: list[tuple[str, str]]) -> dict:
    """The VPS /api/logs answer: newest first."""
    return {"entries": [{"level": "INFO", "target": t, "message": m} for t, m in reversed(lines)]}


def run(tmp: Path, *args: str, **docs: object) -> tuple[int, dict | None, str]:
    argv = [sys.executable, str(SCRIPT), *args]
    for name, doc in docs.items():
        path = tmp / f"{name}.json"
        path.write_text(doc if isinstance(doc, str) else json.dumps(doc))
        argv += [f"--{name.replace('_', '-')}", str(path)]
    p = subprocess.run(argv, capture_output=True, text=True, timeout=60)
    try:
        out = json.loads(p.stdout) if p.stdout.strip() else None
    except ValueError:
        out = None
    return p.returncode, out, p.stderr


def run_log(tmp: Path, lines, *extra: str):
    return run(tmp, "log", "--alias", ALIAS, *extra, log=as_api(lines))


def log_cases(tmp: Path) -> None:
    code, out, err = run_log(tmp, good_log())
    check("log: one sever, the chunk re-sent, real time again -> pass", code == 0, (code, err))
    check("log: the summary holds the numbers", out == {
        "alias": ALIAS, "pushed": 40, "missing": 0, "resent": [9], "behind_ms": 700,
        "wire_jump_ms": 0, "settled_late_ms": 0, "spread_ms": 0}, out)

    resend_cases(tmp)
    return_cases(tmp)
    wire_cases(tmp)

    code, _, err = run_log(tmp, [x for x in good_log() if x != fault(8)])
    check("log: no fault line -> fail", code == 1
          and f"0 `fault_injected alias={ALIAS}` lines" in err, (code, err))
    code, _, err = run_log(tmp, good_log() + [fault(40)])
    check("log: a second sever -> fail", code == 1
          and f"2 `fault_injected alias={ALIAS}` lines" in err, (code, err))

    for hole in (5, 25):
        code, out, err = run_log(tmp, [x for x in good_log() if chunk_of(x) != hole])
        check(f"log: chunk {hole} was never pushed -> fail", code == 1
              and f"never pushed, a hole in the video: [{hole}]" in err and out["missing"] == 1,
              (code, out, err))
    code, _, err = run_log(tmp, good_log() + [push(5, ts(5))])
    check("log: a chunk pushed again later is no hole -> pass", code == 0
          and "never pushed" not in err, (code, err))

    lines = good_log()
    j = lines.index(fault(8)) + 1
    code, _, err = run_log(tmp, lines[:j] + [GAP] + lines[j:])
    check("log: an eviction gap after the sever -> fail", code == 1
          and "eviction gap" in err, (code, err))
    code, out, err = run_log(tmp, [push(1, ts(1)), GAP] + good_log()[5:])
    check("log: an eviction gap before the sever -> pass, its chunks are not missing",
          code == 0 and out["missing"] == 0, (code, out, err))

    code, _, err = run_log(tmp, good_log() + [push(90, 77, alias="e2e rtmp 2"),
                                              fault(90, alias="e2e rtmp 2")])
    check("log: another endpoint's lines are not judged here", code == 0, (code, err))
    clips = good_log() + [("chunk_push", f"chunk_push alias={ALIAS} ingest=primary chunk_id=- "
                           "first_ts=5 last_ts=6 start_unix_ms=1 end_unix_ms=2")]
    code, _, err = run_log(tmp, clips)
    check("log: a clip segment (chunk_id=-) is no chunk", code == 0, (code, err))

    code, _, err = run(tmp, "log", "--alias", ALIAS, log="{not json")
    check("log: unreadable log -> exit 2", code == 2 and "unreadable input" in err, (code, err))
    code, _, err = run(tmp, "log", "--alias", ALIAS, log={"rows": []})
    check("log: wrong shape -> exit 2", code == 2, (code, err))


def resend_cases(tmp: Path) -> None:
    """#368: the severed chunk is sent again. Keyed on chunk ids: the push task can log
    its re-send a moment before the handler logs the sever."""
    def with_resend(*cids: int, before: bool = False):
        lines = [x for x in good_log() if x != resend(9)]
        i = lines.index(fault(8)) + (0 if before else 1)
        lines[i:i] = [resend(c) for c in cids]
        return lines

    for name, lines, ok in (
            ("no re-send at all", with_resend(), False),
            ("the re-send logged just BEFORE the fault line (race)", with_resend(9, before=True), True),
            ("the re-send rejected once and tried again", with_resend(9, 9), True),
            ("the chunk after it (a push completed between the snapshot and the sever)",
             with_resend(10), True),
            ("only a LATER real death's chunk", with_resend(14), False),
            ("only the last chunk pushed before the sever", with_resend(8), False),
            ("only an older chunk", with_resend(5), False)):
        code, _, err = run_log(tmp, lines)
        check(f"re-send: {name} -> {'pass' if ok else 'fail'}", code == (0 if ok else 1)
              and ("for the chunk the sever killed" in err) != ok, (code, err))

    code, _, err = run_log(tmp, [x for x in good_log() if chunk_of(x) != 9])
    check("re-send: tried, but the chunk never went out whole -> fail", code == 1
          and "never pushed, a hole in the video: [9]" in err, (code, err))


def return_cases(tmp: Path) -> None:
    """The push after the sever: back within seconds, then in real time again."""
    caught_up = {c: max(0, 4000 - 333 * (c - 10)) for c in range(10, 41)}
    code, out, err = run_log(tmp, good_log(caught_up))
    check("return: rejected once, back after 4 s and caught up -> pass", code == 0
          and out["behind_ms"] == 4000 and out["settled_late_ms"] == 0, (code, out, err))

    code, out, err = run_log(tmp, good_log({10: 10_001}))
    check("return: back after 10.001 s -> fail", code == 1
          and "the push fell 10.0 s behind after the sever" in err, (code, out, err))
    code, _, err = run_log(tmp, good_log({10: 10_000}))
    check("return: back after 10 s -> pass", code == 0, (code, err))

    never = {c: 1500 for c in range(10, 41)}
    code, out, err = run_log(tmp, good_log(never))
    check("return: never caught up -> fail", code == 1
          and "does not keep real time after the sever" in err
          and out["settled_late_ms"] == 1500 and out["spread_ms"] == 0, (code, out, err))
    code, out, err = run_log(tmp, good_log({c: -1500 for c in range(10, 41)}))
    check("return: always 1.5 s ahead of real time -> fail", code == 1
          and "does not keep real time after the sever" in err
          and out["settled_late_ms"] == -1500, (code, out, err))
    code, out, err = run_log(tmp, good_log({c: -200 * (c - 10) for c in range(10, 41)}))
    check("return: too fast at the end -> fail", code == 1
          and "drifted 800 ms" in err, (code, out, err))
    code, out, err = run_log(tmp, good_log({c: 300 * (c % 2) for c in range(10, 41)}))
    check("return: 300 ms of push jitter is real time -> pass", code == 0
          and out["spread_ms"] == 300, (code, out, err))

    # A session whose wire clock starts again at 0 sends as fast as it may, for good.
    reset = good_log()[:11] + [push(c, ts(c - 9), late_ms=18_000) for c in range(10, 41)]
    code, _, err = run_log(tmp, reset)
    check("return: the wire ts start again at 0 -> fail", code == 1
          and "behind after the sever" in err, (code, err))

    short = good_log()[:good_log().index(resend(40, alias="e2e fast"))] + steady(range(10, 14))
    code, _, err = run_log(tmp, short)
    check("return: the log ends 4 chunks after the severed one -> fail", code == 1
          and "only 4 chunk(s) went out after the severed one (need >= 5)" in err, (code, err))
    code, _, err = run_log(tmp, short, "--min-after", "4")
    check("return: --min-after is honoured", code == 0, (code, err))
    code, _, err = run_log(tmp, [GAP] + good_log()[8:])
    check("return: no push before the sever (evicted) -> fail", code == 1
          and "nothing to compare" in err, (code, err))


def wire_cases(tmp: Path) -> None:
    """The wire goes on where the sever cut it. Every push here starts in real time
    against its own wire ts, so the lateness alone shows nothing."""
    def from_9(jump: int) -> list[tuple[str, str]]:
        """The re-sent chunk 9 and all after it, `jump` ms off the cut."""
        lines = good_log()[:10] + [push(9, ts(9) + SENT_MS + jump, late_ms=-SENT_MS - jump)]
        return lines + [push(c, ts(c) + SENT_MS + jump) for c in range(10, 41)]

    for name, jump, reason in (
            ("20 s ahead, the push sleeps it out", 20_000, "the push fell 20.0 s behind"),
            ("back over what the dead session sent", -SENT_MS,
             "the re-sent chunk 9 went 1000 ms back on the wire")):
        code, out, err = run_log(tmp, from_9(jump))
        check(f"wire: the re-send {name} -> fail", code == 1 and reason in err
              and out["wire_jump_ms"] == jump, (code, out, err))
    for jump in (-500, 500):
        code, out, err = run_log(tmp, from_9(jump))
        check(f"wire: the re-send {jump} ms off the cut -> pass", code == 0
              and out["wire_jump_ms"] == jump, (code, out, err))

    def from_20(jump: int) -> list[tuple[str, str]]:
        """The wire jumps between chunk 19 and 20, long after the sever."""
        return [push(c, ts(c) + SENT_MS + jump) if (c := chunk_of(x) or 0) >= 20 else x
                for x in good_log()]

    for jump in (3000, -3000):
        code, _, err = run_log(tmp, from_20(jump))
        check(f"wire: a step of {jump} ms between two later chunks -> fail", code == 1
              and f"{jump + 20} ms before chunk 20" in err, (code, err))
    late_death = from_20(800)
    late_death.insert(late_death.index(push(20, ts(20) + SENT_MS + 800)), resend(20))
    code, _, err = run_log(tmp, late_death)
    check("wire: a later real death re-sends its chunk after the part it sent -> pass",
          code == 0, (code, err))


def chunk_of(line: tuple[str, str]) -> int | None:
    """The chunk id of an `e2e rtmp` chunk_push fixture line, else None."""
    m = gate.CHUNK_PUSH.match(line[1])
    return int(m["id"]) if m and m["alias"] == ALIAS and m["id"] != "-" else None


# --- the YouTube excuse after the sever ----------------------------------------

def yt_stream(title: str, health: str, *types: str, status: str = "active") -> dict:
    """One stream of the host `/api/v1/youtube/status` answer (youtube.rs)."""
    return {"title": title, "stream_status": status, "health_status": health,
            "configuration_issues": [{"type": t, "severity": "error", "reason": t}
                                     for t in types]}


def excused(out: dict | None) -> list[dict] | None:
    return (out or {}).get("excused")


def titles(out: dict | None) -> list[str] | None:
    got = excused(out)
    return None if got is None else [e.get("title") for e in got]


def run_severed(tmp: Path, streams, alias: str = ALIAS):
    doc = streams if isinstance(streams, (dict, str)) else {"streams": streams}
    return run(tmp, "severed", "--alias", alias, youtube=doc)


def severed_cases(tmp: Path) -> None:
    """#476: YouTube grades a stream 'ok' for a while around a planned death."""
    for types in ((), ("typeUnspecified",), ("typeUnspecified", "audioBitrateLow")):
        code, out, err = run_severed(tmp, [yt_stream(ALIAS, "ok", *types)])
        check(f"severed: grade ok with {'+'.join(types) or 'no issue'} -> excused", code == 0
              and titles(out) == [ALIAS] and excused(out)[0].get("health") == "ok"
              and excused(out)[0].get("issues") == list(types), (code, out, err))
    for health, types in (("bad", ()), ("noData", ()), ("bad", ("typeUnspecified",)),
                          ("bad", ("videoIngestionStarved",)), ("ok", ("videoIngestionStarved",)),
                          ("ok", ("bitrateLow",)), ("ok", ("videoResolutionMismatch",)),
                          ("ok", ("typeUnspecified", "videoIngestionFasterThanRealtime"))):
        code, out, err = run_severed(tmp, [yt_stream(ALIAS, health, *types)])
        check(f"severed: {health} with {'+'.join(types) or 'no issue'} -> not excused",
              code == 0 and excused(out) == [], (code, out, err))

    code, out, err = run_severed(tmp, [yt_stream("YT-BB-RTMP", "ok")])
    check("severed: another stream graded ok -> not excused", code == 0
          and excused(out) == [], (code, out, err))
    code, out, err = run_severed(tmp, [yt_stream(ALIAS, "good")])
    check("severed: a good stream without issues needs no excuse", code == 0
          and excused(out) == [], (code, out, err))
    code, out, err = run_severed(tmp, [yt_stream(ALIAS, "ok", status="inactive")])
    check("severed: an inactive stream is not excused (no active stream fails apart)",
          code == 0 and excused(out) == [], (code, out, err))
    code, out, err = run_severed(tmp, [yt_stream(ALIAS, "ok"), yt_stream(ALIAS, "bad", "bitrateLow")])
    check("severed: two active streams share the title and one has a real issue"
          " -> nothing excused (the caller drops by title)", code == 0
          and excused(out) == [], (code, out, err))
    code, out, err = run_severed(tmp, [yt_stream(ALIAS, "ok"), yt_stream(ALIAS, "ok")])
    check("severed: two active streams share the title, both graded ok -> both excused",
          code == 0 and titles(out) == [ALIAS, ALIAS], (code, out, err))
    code, out, err = run_severed(tmp, [{"title": ALIAS, "stream_status": "active",
                                        "health_status": "bad", "configuration_issues": None}])
    check("severed: configuration_issues null reads as none -> bad is not excused", code == 0
          and excused(out) == [], (code, out, err))

    for doc, name in (({"items": []}, "no streams"), ("[]", "not an object"),
                      ({"streams": ["x"]}, "a stream that is no object")):
        code, _, err = run_severed(tmp, doc)
        check(f"severed: {name} -> exit 2", code == 2 and "unreadable input" in err, (code, err))


def golden_cases() -> None:
    g = json.loads(GOLDEN.read_text())
    cp, fi, rs = g["chunk_push"], g["fault_injected"], g["resend"]
    check("golden: the chunk_push fixture is the Rust line",
          push(cp["chunk_id"], cp["first_ts"], cp["alias"])[1] == cp["line"]
          and cp["last_ts"] == cp["first_ts"] + 1980, cp)
    m = gate.CHUNK_PUSH.match(cp["line"])
    check("golden: the gate parses the chunk_push line", m is not None
          and [m[k] for k in ("alias", "id", "first", "last", "start")]
          == [str(cp[k]) for k in ("alias", "chunk_id", "first_ts", "last_ts", "start_unix_ms")],
          cp)
    check("golden: the fault_injected fixture is the Rust line",
          fault(fi["last_pushed_chunk_id"], fi["alias"], fi["unix_ms"])[1] == fi["line"], fi)
    m = gate.FAULT.match(fi["line"])
    check("golden: the gate parses the fault_injected line", m is not None
          and (m["alias"], m["id"], m["ms"])
          == (fi["alias"], str(fi["last_pushed_chunk_id"]), str(fi["unix_ms"])), fi)
    check("golden: the resend fixture is the Rust line",
          resend(rs["chunk_id"], rs["alias"])[1] == rs["line"], rs)
    m = gate.RESEND.match(rs["line"])
    check("golden: the gate parses the resend line", m is not None
          and (m["alias"], m["id"]) == (rs["alias"], str(rs["chunk_id"])), rs)


# --- deaths ---------------------------------------------------------------------

T0 = "2026-12-18T01:30:00.000Z"


def at(seconds: float) -> str:
    base = gate.parse_ts(T0)
    return (base + gate.timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")


def row(action: str, sec: float, endpoint: str = ALIAS) -> dict:
    return {"id": 1, "ts": at(sec), "severity": "warn", "source": "vps", "event_id": 9278,
            "instance_id": None, "endpoint": endpoint, "action": action, "detail": {}}


def fault_row(sec: float, endpoint: str = ALIAS) -> dict:
    return row("fault_injected", sec, endpoint)


def pdeath(sec: float, endpoint: str = ALIAS) -> dict:
    return row("endpoint_rtmp_push_died", sec, endpoint)


def run_deaths(tmp: Path, faults, deaths, *extra: str):
    return run(tmp, "deaths", *extra, faults={"rows": faults}, deaths={"rows": deaths})


def deaths_cases(tmp: Path) -> None:
    faults = [fault_row(0)]
    real = [pdeath(-300), pdeath(-120), pdeath(1.2, "e2e fast")]
    code, out, err = run_deaths(tmp, faults, real + [pdeath(1.5)])
    check("deaths: the sever matched its death -> pass, one excused, net counts", code == 0
          and out == {"excused": {ALIAS: 1}, "net": {ALIAS: 2, "e2e fast": 1}}, (code, out, err))

    code, out, err = run_deaths(tmp, [dict(fault_row(0), endpoint=None)],
                                [dict(pdeath(1.5), endpoint=None)])
    check("deaths: a fault_injected row without an endpoint fails cleanly (no traceback)",
          code == 1 and "name no endpoint" in err and "Traceback" not in err, (code, err))

    code, out, err = run_deaths(tmp, faults, [pdeath(1.5), dict(pdeath(9), endpoint=None)])
    check("deaths: a death row without an endpoint counts as <unknown>", code == 0
          and out["net"] == {ALIAS: 0, "<unknown>": 1}, (code, out, err))

    code, _, err = run_deaths(tmp, faults, real + [pdeath(31)])
    check("deaths: the death outside the 30 s window -> fail", code == 1
          and "wrote no endpoint_rtmp_push_died row within 30 s" in err, (code, err))

    code, out, err = run_deaths(tmp, faults, [pdeath(31)], "--window-s", "40")
    check("deaths: --window-s is honoured", code == 0 and out["excused"] == {ALIAS: 1},
          (code, out, err))

    code, out, err = run_deaths(tmp, faults, [pdeath(-3)])
    check("deaths: a death logged 3 s before the fault row (race) matches", code == 0
          and out["excused"] == {ALIAS: 1}, (code, out, err))

    code, _, err = run_deaths(tmp, faults, [pdeath(-6)])
    check("deaths: a death 6 s before the sever is a real one -> fail", code == 1, (code, err))

    code, _, err = run_deaths(tmp, faults, [pdeath(1, "e2e fast")])
    check("deaths: another endpoint's death never excuses -> fail", code == 1
          and "the sever of 'e2e rtmp'" in err, (code, err))

    code, _, err = run_deaths(tmp, [], [pdeath(1)])
    check("deaths: no fault row -> fail", code == 1
          and "no `fault_injected` audit row" in err, (code, err))

    two = [fault_row(0), fault_row(5)]
    code, out, err = run_deaths(tmp, two, [pdeath(1)])
    check("deaths: one death excuses at most one fault -> fail", code == 1
          and err.count("wrote no endpoint_rtmp_push_died") == 1, (code, err))

    code, out, err = run_deaths(tmp, two, [pdeath(1), pdeath(6)])
    check("deaths: two faults excuse two deaths", code == 0
          and out == {"excused": {ALIAS: 2}, "net": {ALIAS: 0}}, (code, out, err))

    mixed = {"items": [dict(fault_row(0), ts="2026-12-18 01:30:00"),
                       dict(fault_row(60), ts="2026-12-18T01:31:00.123456789+00:00")]}
    code, out, err = run(tmp, "deaths", faults=mixed,
                         deaths={"rows": [dict(pdeath(0), ts="2026-12-18T01:30:01Z"), pdeath(60.5)]})
    check("deaths: `items` shape, naive / 9-digit / no-fraction timestamps", code == 0
          and out["excused"] == {ALIAS: 2}, (code, out, err))

    code, _, err = run_deaths(tmp, faults, [pdeath(1), row("rescue_activated", 2)])
    check("deaths: a row of another action in the answer -> exit 2", code == 2
          and "unreadable input" in err, (code, err))

    code, _, err = run(tmp, "deaths", faults={"rows": faults}, deaths={"rows": [{"ts": "x"}]})
    check("deaths: an unparseable ts -> exit 2", code == 2, (code, err))

    code, _, err = run(tmp, "deaths", faults="[]", deaths={"rows": []})
    check("deaths: wrong shape -> exit 2", code == 2, (code, err))


def main() -> int:
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        golden_cases()
        log_cases(tmp)
        severed_cases(tmp)
        deaths_cases(tmp)
    print(f"\n{len(FAILS)} failed" if FAILS else "\nall ingest fault gate cases pass")
    return 1 if FAILS else 0


if __name__ == "__main__":
    sys.exit(main())
