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


def push(ingest: str, cid: int, first_ts: int, alias: str = ALIAS,
         late_ms: int = 0) -> tuple[str, str]:
    """chunk_push_log.rs `chunk_push_line` (golden: `chunk_push`). The push starts
    in real time, `late_ms` after it (a pause of the pusher before this chunk)."""
    start = WALL0 + first_ts + late_ms
    return ("chunk_push", f"chunk_push alias={alias} ingest={ingest} chunk_id={cid} "
            f"first_ts={first_ts} last_ts={first_ts + 1980} start_unix_ms={start} "
            f"end_unix_ms={start + 990}")


def fault(ingest: str, last: int | str, alias: str = ALIAS,
          unix_ms: int | None = None) -> tuple[str, str]:
    """ingest_fault.rs `fault_injected_line` (golden: `fault_injected`). The sever
    lands in the middle of the chunk after the last pushed one."""
    if unix_ms is None:
        unix_ms = WALL0 + ts(8 if last == "-" else int(last)) + 3000
    return ("rs_delivery::api_fault", f"fault_injected alias={alias} ingest={ingest} "
            f"last_pushed_chunk_id={last} unix_ms={unix_ms} (#469)")


def carries(cid: int, alias: str = ALIAS) -> tuple[str, str]:
    """chunk_push_log.rs `backup_carries_line` (golden: `backup_carries`)."""
    return ("rs_delivery::endpoint_consumer_helpers",
            "rtmp_push: the backup ingest carries the failed chunk at the same wire timestamps: "
            "no re-send, the primary resumes with the next chunk on its unchanged mapping "
            f"(#467): alias={alias} chunk_id={cid}")


def resend(cid: int, alias: str = ALIAS) -> tuple[str, str]:
    """chunk_push_log.rs `resend_line` (golden: `resend`)."""
    return ("rs_delivery::endpoint_consumer_helpers",
            f"rtmp_push: re-sending the failed chunk on the fresh session (#368): "
            f"alias={alias} chunk_id={cid}")


def stalled(ingest: str = "backup", last: int | str = 30, alias: str = ALIAS) -> tuple[str, str]:
    """ingest_fault.rs `fault_stalled_line` (golden: `fault_stalled`)."""
    return ("rs_delivery::api_fault", f"fault_stalled alias={alias} ingest={ingest} "
            f"stall_ms=14000 last_pushed_chunk_id={last} unix_ms=1793139612345 (#469)")


def dropped(cid: int | str, n: int = 4, alias: str = ALIAS) -> tuple[str, str]:
    """chunk_push_log.rs `backup_dropped_line` (golden: `backup_dropped`)."""
    return ("rs_delivery::backup_mirror",
            "backup ingest behind by a full queue: its stale chunks are mapped without being "
            "sent, the backup goes on at the primary's wire timestamps (#437, #467): "
            f"dropped={n} alias={alias} chunk_id={cid}")


GAP = ("log_buffer::gap", "1234 log entries between the session start and the newest ones were evicted")


def ts(cid: int) -> int:
    return 1 + cid * 2000


def both(cids, shift: int = 0, backup_shift: int = 0) -> list[tuple[str, str]]:
    out = []
    for cid in cids:
        out.append(push("backup", cid, ts(cid) + backup_shift))  # the backup runs one ahead
        out.append(push("primary", cid, ts(cid) + shift))
    return out


def good_log() -> list[tuple[str, str]]:
    """Chronological: steady 1..8, primary sever mid-9 (backup carries 9 and is
    alone to 39: the primary rests about a minute, #476), steady 40..46, backup
    sever mid-47 (the primary is alone to 77), steady 78..84. An unrelated
    endpoint dies and re-sends meanwhile."""
    lines = both(range(1, 9))
    lines += [push("backup", 9, ts(9)), fault("primary", 8), carries(9)]
    lines += [resend(40, alias="e2e fast"), push("primary", 40, 999, alias="e2e fast")]
    lines += [push("backup", c, ts(c)) for c in range(10, 40)]
    lines += both(range(40, 47))
    lines += [fault("backup", 46)]
    lines += [push("primary", c, ts(c)) for c in range(47, 78)]
    lines += both(range(78, 85))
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
    check("log: both severs, aligned, backup carries -> pass", code == 0, (code, err))
    check("log: summary counts the windows", out is not None
          and out["misaligned"] == 0 and out["carried_after_primary"] == [9]
          and out["resent_after_primary"] == [] and out["common_after_primary"] >= 5
          and out["common_after_backup"] >= 5, out)

    lines = good_log()
    i = lines.index(fault("primary", 8))
    # shift the primary's first_ts after its sever (the 17.12. reconnect shape)
    shifted = lines[:i]
    for t, m in lines[i:]:
        if m.startswith(f"chunk_push alias={ALIAS} ingest=primary"):
            first = int(m.split("first_ts=")[1].split(" ")[0])
            m = m.replace(f"first_ts={first} ", f"first_ts={first + 1400} ")
        shifted.append((t, m))
    code, out, err = run_log(tmp, shifted)
    check("log: the primary reconnected 1.4 s off the backup -> fail", code == 1
          and "different wire timestamps" in err and "chunk 40:" in err, (code, err))

    code, _, err = run_log(tmp, good_log() + [resend(9)])
    check("log: a re-send after the primary sever -> fail", code == 1
          and "re-sent chunk(s) [9]" in err, (code, err))

    code, _, err = run_log(tmp, [resend(3)] + good_log())
    check("log: a re-send of a chunk older than the sever is not the injected one -> pass",
          code == 0, (code, err))

    lines = good_log()
    i = lines.index(fault("primary", 8))
    code, _, err = run_log(tmp, lines[:i] + [resend(9)] + lines[i:])
    check("log: a re-send of the severed chunk logged just BEFORE the fault line -> fail",
          code == 1 and "re-sent chunk(s) [9]" in err, (code, err))

    code, _, err = run_log(tmp, [x for x in good_log() if x != carries(9)])
    check("log: no carries line after the primary sever -> fail", code == 1
          and "the backup ingest carries the failed chunk" in err, (code, err))

    raced = [x for x in good_log() if x != carries(9)]
    i = raced.index(fault("primary", 8))
    code, out, err = run_log(tmp, raced[:i] + [carries(9)] + raced[i:])
    check("log: the carries line logged a moment BEFORE the fault line (race) -> pass",
          code == 0 and out["carried_after_primary"] == [9], (code, out, err))

    code, _, err = run_log(tmp, [carries(5)] + [x for x in good_log() if x != carries(9)])
    check("log: only an older chunk was carried (a real death before the sever) -> fail",
          code == 1 and "the #467 decision never ran" in err, (code, err))

    nolast = [fault("primary", "-") if x == fault("primary", 8) else x for x in good_log()]
    code, _, err = run_log(tmp, nolast)
    check("log: no last pushed id: the carries line after the fault line counts -> pass",
          code == 0, (code, err))
    nolast = [x for x in nolast if x != carries(9)]
    i = nolast.index(fault("primary", "-"))
    code, _, err = run_log(tmp, nolast[:i] + [carries(9)] + nolast[i:])
    check("log: no last pushed id: a carries line before the fault line does not count -> fail",
          code == 1 and "the #467 decision never ran" in err, (code, err))

    # The id keying, checked where the line order alone would judge differently.
    after_primary = lambda extra, drop=(): _insert_after(  # noqa: E731
        [x for x in good_log() if x not in drop], fault("primary", 8), extra)
    code, _, err = run_log(tmp, after_primary([resend(5)]))
    check("log: a re-send of an OLDER chunk logged after the fault line is not the injected one "
          "-> pass", code == 0, (code, err))
    code, _, err = run_log(tmp, after_primary([resend(8)]))
    check("log: a re-send of the last chunk the primary had pushed is not the injected one "
          "-> pass", code == 0, (code, err))
    for older in (5, 8):
        code, _, err = run_log(tmp, after_primary([carries(older)], drop=(carries(9),)))
        check(f"log: only an older chunk {older} carried, logged after the fault line -> fail",
              code == 1 and "the #467 decision never ran" in err, (code, err))
    code, _, err = run_log(tmp, after_primary([carries(10)], drop=(carries(9),)))
    check("log: the carries line names the chunk after the severed one (a push completed "
          "between the snapshot and the sever) -> pass", code == 0, (code, err))
    code, _, err = run_log(tmp, after_primary([carries(14)], drop=(carries(9),)))
    check("log: a carries line only for a LATER real death (chunk 14) is not the injected "
          "one -> fail", code == 1 and "the #467 decision never ran" in err, (code, err))

    code, _, err = run_log(tmp, [x for x in good_log() if x != fault("backup", 46)])
    check("log: no backup fault line -> fail", code == 1
          and f"fault_injected alias={ALIAS} ingest=backup" in err, (code, err))

    code, _, err = run_log(tmp, [x for x in good_log() if x != fault("primary", 8)])
    check("log: no primary fault line -> fail", code == 1
          and f"fault_injected alias={ALIAS} ingest=primary" in err, (code, err))

    code, _, err = run_log(tmp, good_log() + [fault("primary", 84)])
    check("log: a second primary sever -> fail", code == 1
          and "more than one" in err, (code, err))

    swapped = [fault("backup", 8) if x == fault("primary", 8) else
               fault("primary", 46) if x == fault("backup", 46) else x for x in good_log()]
    code, _, err = run_log(tmp, swapped)
    check("log: the backup severed first -> fail", code == 1
          and "the backup was severed before the primary" in err, (code, err))

    code, out, err = run_log(tmp, good_log()[:good_log().index(fault("backup", 46)) + 5])
    check("log: the log ends right after the backup sever -> fail", code == 1
          and "after the backup sever" in err and out["common_after_backup"] < 5, (code, err, out))

    code, _, err = run_log(tmp, good_log(), "--min-common", "8")
    check("log: --min-common is honoured", code == 1 and "need >= 8" in err, (code, err))

    lines = good_log()
    j = lines.index(fault("primary", 8)) + 1
    code, _, err = run_log(tmp, lines[:j] + [GAP] + lines[j:])
    check("log: an eviction gap after a sever -> fail", code == 1
          and "eviction gap" in err, (code, err))

    code, _, err = run_log(tmp, [push("primary", 0, 5), GAP] + good_log())
    check("log: an eviction gap before both severs -> pass", code == 0, (code, err))

    code, _, err = run_log(tmp, good_log() + [push("backup", 5, ts(5) + 40)])
    check("log: a chunk pushed twice on one ingest at another ts -> fail", code == 1
          and "chunk 5:" in err, (code, err))

    code, _, err = run_log(tmp, good_log() + [push("backup", 5, ts(5))])
    check("log: a chunk pushed twice at the same ts -> pass", code == 0, (code, err))

    other = good_log() + [push("primary", 3, 77, alias="e2e rtmp 2"),
                          push("backup", 3, 88, alias="e2e rtmp 2")]
    code, _, err = run_log(tmp, other)
    check("log: another endpoint's misalignment is not judged here", code == 0, (code, err))

    clips = good_log() + [("chunk_push", f"chunk_push alias={ALIAS} ingest=primary chunk_id=- "
                           "first_ts=5 last_ts=6 start_unix_ms=1 end_unix_ms=2")]
    code, _, err = run_log(tmp, clips)
    check("log: a clip segment (chunk_id=-) is never compared", code == 0, (code, err))

    rest_cases(tmp)

    code, _, err = run(tmp, "log", "--alias", ALIAS, log="{not json")
    check("log: unreadable log -> exit 2", code == 2 and "unreadable input" in err, (code, err))
    code, _, err = run(tmp, "log", "--alias", ALIAS, log={"rows": []})
    check("log: wrong shape -> exit 2", code == 2, (code, err))


def rest_cases(tmp: Path) -> None:
    """#476: an ingest that died stays away for about a minute, its twin alone."""
    code, out, err = run_log(tmp, good_log())
    check("rest: both ingests were away for about a minute -> pass", code == 0
          and out.get("away_ms") == {"primary": 61000, "backup": 61000}, (code, out, err))

    for ingest, last, alone in (("primary", 8, range(10, 40)), ("backup", 46, range(47, 78))):
        # The state of 23.12.2026: the dead ingest is back with the next chunk.
        early = _insert_after(good_log(), fault(ingest, last), [push(ingest, last + 2, ts(last + 2))])
        code, _, err = run_log(tmp, early)
        check(f"rest: the {ingest} ingest is back after 1 s -> fail", code == 1
              and f"the {ingest} ingest was back 1.0 s after its sever" in err, (code, err))

        # Away 40 s only, then 80 s.
        for back, secs in ((last + 21, "39.0"), (last + 41, "79.0")):
            moved = [x for x in good_log()
                     if x not in [push(ingest, c, ts(c)) for c in range(last + 1, back)]]
            if back < last + 32:
                moved = _insert_after(moved, fault(ingest, last), [push(ingest, back, ts(back))])
            else:
                twin = "backup" if ingest == "primary" else "primary"
                moved += [push(twin, c, ts(c)) for c in range(85, back)]
                moved += both(range(max(85, back), 100))
            code, _, err = run_log(tmp, moved)
            check(f"rest: the {ingest} ingest was away {secs} s -> fail", code == 1
                  and f"back {secs} s after its sever" in err, (code, err))

        twin = "backup" if ingest == "primary" else "primary"
        hole = alone[5]
        code, _, err = run_log(tmp, [x for x in good_log() if x != push(twin, hole, ts(hole))])
        check(f"rest: the {twin} ingest missed a chunk while the {ingest} one was away -> fail",
              code == 1 and f"the {twin} ingest did not push chunk(s) [{hole}]" in err, (code, err))

    # A push that ended between the handler's snapshot and the sever started before it.
    code, _, err = run_log(tmp, _insert_after(good_log(), push("backup", 9, ts(9)),
                                              [push("primary", 9, ts(9))]))
    check("rest: a push that started before the sever is no return -> pass", code == 0, (code, err))


def _insert_after(lines, anchor, extra):
    i = lines.index(anchor) + 1
    return lines[:i] + list(extra) + lines[i:]


def run_align(tmp: Path, lines, *extra: str):
    return run(tmp, "align", "--alias", ALIAS, *extra, log=as_api(lines))


def align_cases(tmp: Path) -> None:
    code, out, err = run_align(tmp, good_log())
    check("align: the whole log aligned -> pass", code == 0 and out["misaligned"] == 0
          and out["common_ids"] == 22, (code, out, err))
    code, _, err = run_align(tmp, both(range(30, 40)))
    check("align: no fault lines needed (evicted by the end of the window) -> pass",
          code == 0, (code, err))
    code, _, err = run_align(tmp, both(range(30, 40)) + both(range(40, 45), shift=1400))
    check("align: the twins drifted apart later in the window -> fail", code == 1
          and "chunk 40:" in err, (code, err))
    code, _, err = run_align(tmp, [push("primary", c, ts(c)) for c in range(30, 40)])
    check("align: nothing pushed on both ingests -> fail", code == 1
          and "nothing to compare" in err, (code, err))
    code, _, err = run_align(tmp, both(range(30, 34)), "--min-common", "4")
    check("align: --min-common is honoured", code == 0, (code, err))


def stall_log() -> list[tuple[str, str]]:
    """Chronological: steady 25..30, the backup stalled after 30; the primary
    pushes 31..35 alone, the mirror maps 31..34 as skeletons (drop line naming
    35, the chunk it jumps to), then both push 35..42 at the same ts."""
    lines = both(range(25, 31))
    lines += [stalled()]
    lines += [push("primary", c, ts(c)) for c in range(31, 35)]
    lines += [dropped(35)]
    lines += both(range(35, 43))
    return lines


def run_stall(tmp: Path, lines, *extra: str):
    return run(tmp, "stall", "--alias", ALIAS, *extra, log=as_api(lines))


def stall_cases(tmp: Path) -> None:
    code, out, err = run_stall(tmp, stall_log())
    check("stall: the backup jumped forward in step -> pass", code == 0
          and out["dropped_after_stall"] == [35] and out["common_from_jump"] == 8
          and out["misaligned"] == 0, (code, out, err))

    code, out, err = run_stall(tmp, [x for x in stall_log() if x != dropped(35)])
    check("stall: no drop line (the stall never reached the queue bound) -> fail", code == 1
          and "never fell past its queue bound" in err, (code, out, err))

    lines = stall_log()
    i = lines.index(stalled())
    moved = [x for x in lines if x != dropped(35)]
    code, _, err = run_stall(tmp, moved[:i] + [dropped(35)] + moved[i:])
    check("stall: a drop line only BEFORE the stall (a real backlog) -> fail", code == 1
          and "never fell past its queue bound" in err, (code, err))

    code, _, err = run_stall(tmp, [x for x in stall_log() if x != stalled()])
    check("stall: no fault_stalled line -> fail", code == 1
          and f"no `fault_stalled alias={ALIAS}`" in err, (code, err))

    code, _, err = run_stall(tmp, stall_log() + [stalled(last=42)])
    check("stall: two stall lines -> fail", code == 1 and "exactly once" in err, (code, err))

    swapped = [stalled("primary") if x == stalled() else x for x in stall_log()]
    code, _, err = run_stall(tmp, swapped)
    check("stall: the primary was stalled -> fail", code == 1
          and "the primary ingest was stalled" in err, (code, err))

    lines = stall_log()
    j = lines.index(dropped(35))
    code, _, err = run_stall(tmp, lines[:j] + [GAP] + lines[j:])
    check("stall: an eviction gap after the stall -> fail", code == 1
          and "eviction gap" in err, (code, err))
    code, _, err = run_stall(tmp, [push("primary", 0, 5), GAP] + stall_log())
    check("stall: an eviction gap before the stall -> pass", code == 0, (code, err))

    shifted = both(range(25, 31)) + [stalled()]
    shifted += [push("primary", c, ts(c)) for c in range(31, 35)] + [dropped(35)]
    shifted += both(range(35, 43), backup_shift=-1400)
    code, _, err = run_stall(tmp, shifted)
    check("stall: the backup jumped onto its own mapping (1.4 s off) -> fail", code == 1
          and "different wire timestamps" in err and "chunk 35:" in err, (code, err))

    nojump = [x for x in stall_log() if x != push("backup", 35, ts(35))]
    code, _, err = run_stall(tmp, nojump)
    check("stall: the backup never pushed the chunk it jumped to -> fail", code == 1
          and "never pushed chunk 35" in err, (code, err))

    twice = stall_log()
    k = twice.index(push("backup", 37, ts(37)))
    twice = twice[:k] + [dropped(38)] + [x for x in twice[k:] if x != push("backup", 37, ts(37))]
    code, out, err = run_stall(tmp, twice)
    check("stall: a second drop: the backup must follow from the LAST jump -> pass",
          code == 0 and out["dropped_after_stall"] == [35, 38]
          and out["common_from_jump"] == 5, (code, out, err))

    short = stall_log()[:stall_log().index(dropped(35)) + 1] + both(range(35, 39))
    code, out, err = run_stall(tmp, short)
    check("stall: the log ends 4 chunks after the jump -> fail", code == 1
          and "did not follow the primary again" in err and out["common_from_jump"] == 4,
          (code, out, err))
    code, _, err = run_stall(tmp, short, "--min-common", "4")
    check("stall: --min-common is honoured", code == 0, (code, err))

    other = stall_log() + [stalled(alias="e2e fast"), dropped(77, alias="e2e fast")]
    code, _, err = run_stall(tmp, other)
    check("stall: another endpoint's stall and drop lines are not this one's", code == 0,
          (code, err))
    clip = stall_log() + [dropped("-")]
    code, out, err = run_stall(tmp, clip)
    check("stall: a clip segment's drop line (chunk_id=-) names no jump", code == 0
          and out["dropped_after_stall"] == [35], (code, out, err))

    # The primary must keep real time from the stall on: the gate excuses YouTube's
    # videoIngestionStarved for the stalled endpoint over the same span, so a pause
    # of the PRIMARY there would otherwise go unseen.
    code, out, err = run_stall(tmp, stall_log())
    check("stall: the primary kept real time -> its offset spread is reported",
          code == 0 and (out or {}).get("primary_offset_spread_ms") == 0, (code, out, err))

    def primary_late(lines, late: dict[int, int]):
        """`lines` with the primary push of each chunk in `late` started that late."""
        out = []
        for x in lines:
            c = chunk_of(x)
            out.append(push("primary", c, ts(c), late_ms=late[c]) if c in late else x)
        return out

    paused = primary_late(stall_log(), {c: 1500 for c in range(33, 43)})
    code, out, err = run_stall(tmp, paused)
    check("stall: the primary paused 1.5 s after the stall -> fail", code == 1
          and "the primary did not keep real time after the stall" in err
          and (out or {}).get("primary_offset_spread_ms") == 1500, (code, out, err))

    jitter = primary_late(stall_log(), {c: 300 * (c % 2) for c in range(25, 43)})
    code, out, err = run_stall(tmp, jitter)
    check("stall: 300 ms of push jitter is real time -> pass", code == 0
          and (out or {}).get("primary_offset_spread_ms") == 300, (code, out, err))

    early = primary_late(stall_log(), {c: (-1781 if c < 28 else 0) for c in range(25, 43)})
    code, out, err = run_stall(tmp, early)
    check("stall: a primary jump BEFORE the stall (a sever) is not this check's -> pass",
          code == 0 and (out or {}).get("primary_offset_spread_ms") == 0, (code, out, err))

    alone = stall_log()[:stall_log().index(stalled()) + 1]
    code, _, err = run_stall(tmp, alone)
    check("stall: no primary push after the stall -> fail", code == 1
          and "no primary push after the stall" in err, (code, err))


def chunk_of(line: tuple[str, str]) -> int | None:
    """The chunk id of a primary `e2e rtmp` chunk_push fixture line, else None."""
    m = gate.CHUNK_PUSH.match(line[1])
    if m is None or m["alias"] != ALIAS or m["ingest"] != "primary" or m["id"] == "-":
        return None
    return int(m["id"])


# --- the YouTube excuse inside the stall window ---------------------------------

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


def run_starved(tmp: Path, streams, alias: str = ALIAS):
    doc = streams if isinstance(streams, (dict, str)) else {"streams": streams}
    return run(tmp, "starved", "--alias", alias, youtube=doc)


def severed_cases(tmp: Path) -> None:
    """#476: YouTube grades a stream 'ok' for a while around a planned death."""
    for cmd in ("severed", "starved"):
        for types in ((), ("typeUnspecified",), ("typeUnspecified", "audioBitrateLow")):
            code, out, err = run(tmp, cmd, "--alias", ALIAS,
                                 youtube={"streams": [yt_stream(ALIAS, "ok", *types)]})
            check(f"{cmd}: grade ok with {'+'.join(types) or 'no issue'} -> excused", code == 0
                  and titles(out) == [ALIAS], (code, out, err))
        for health, types in (("bad", ()), ("noData", ()), ("bad", ("typeUnspecified",)),
                              ("ok", ("bitrateLow",)), ("ok", ("videoResolutionMismatch",)),
                              ("ok", ("typeUnspecified", "videoIngestionFasterThanRealtime"))):
            code, out, err = run(tmp, cmd, "--alias", ALIAS,
                                 youtube={"streams": [yt_stream(ALIAS, health, *types)]})
            check(f"{cmd}: {health} with {'+'.join(types) or 'no issue'} -> not excused",
                  code == 0 and excused(out) == [], (code, out, err))
        code, out, err = run(tmp, cmd, "--alias", ALIAS,
                             youtube={"streams": [yt_stream("YT-BB-RTMP", "ok")]})
        check(f"{cmd}: another stream graded ok -> not excused", code == 0
              and excused(out) == [], (code, out, err))
    code, out, err = run(tmp, "severed", "--alias", ALIAS,
                         youtube={"streams": [yt_stream(ALIAS, "bad", "videoIngestionStarved")]})
    check("severed: starvation before the stall is real -> not excused", code == 0
          and excused(out) == [], (code, out, err))


def starved_cases(tmp: Path) -> None:
    starved = "videoIngestionStarved"
    code, out, err = run_starved(tmp, [yt_stream(ALIAS, "bad", starved),
                                       yt_stream("Default stream key", "good")])
    check("starved: the stalled endpoint's stream, starved only -> excused", code == 0
          and titles(out) == [ALIAS]
          and excused(out)[0].get("health") == "bad"
          and excused(out)[0].get("issues") == [starved], (code, out, err))

    code, out, err = run_starved(tmp, [yt_stream(ALIAS, "bad")])
    check("starved: bad health with no issue is no proof of the stall's hole -> not excused",
          code == 0 and excused(out) == [], (code, out, err))

    code, out, err = run_starved(tmp, [yt_stream(ALIAS, "noData")])
    check("starved: noData with no issue -> not excused", code == 0
          and excused(out) == [], (code, out, err))

    code, out, err = run_starved(tmp, [yt_stream(ALIAS, "bad", starved),
                                       yt_stream(ALIAS, "bad", "bitrateLow")])
    check("starved: two active streams share the title and one is not starved-only"
          " -> nothing excused (the caller drops by title)", code == 0
          and excused(out) == [], (code, out, err))

    code, out, err = run_starved(tmp, [yt_stream(ALIAS, "bad", starved),
                                       yt_stream(ALIAS, "ok", starved)])
    check("starved: two active streams share the title, both starved-only -> both excused",
          code == 0 and titles(out) == [ALIAS, ALIAS], (code, out, err))

    code, out, err = run_starved(tmp, [yt_stream(ALIAS, "ok", starved)])
    check("starved: the issue on a still-ok stream -> excused", code == 0
          and titles(out) == [ALIAS], (code, out, err))

    code, out, err = run_starved(tmp, [yt_stream(ALIAS, "good")])
    check("starved: a good stream without issues needs no excuse", code == 0
          and excused(out) == [], (code, out, err))

    # Dev run 51196643366: YouTube added its two bitrate advices to the same hole.
    for types in ((starved, "bitrateLow", "audioBitrateLow"), ("bitrateLow", starved)):
        code, out, err = run_starved(tmp, [yt_stream(ALIAS, "bad", *types)])
        check(f"starved: {'+'.join(types)} is the stall's hole -> excused", code == 0
              and titles(out) == [ALIAS], (code, out, err))

    for types, name in ((("bitrateLow", "audioBitrateLow"), "a low bitrate without starvation"),
                        ((starved, "videoIngestionFasterThanRealtime"), "starved + too fast"),
                        ((starved, "bitrateLow", "videoResolutionMismatch"), "starved + mismatch"),
                        (("videoIngestionFasterThanRealtime",), "faster than real time"),
                        (("videoResolutionMismatch",), "a primary/backup mismatch")):
        code, out, err = run_starved(tmp, [yt_stream(ALIAS, "bad", *types)])
        check(f"starved: {name} is not the stall's hole -> not excused", code == 0
              and excused(out) == [], (code, out, err))

    code, out, err = run_starved(tmp, [yt_stream("YT-BB-RTMP", "bad", starved)])
    check("starved: another stream starved -> not excused", code == 0
          and excused(out) == [], (code, out, err))

    code, out, err = run_starved(tmp, [yt_stream(ALIAS, "bad", starved, status="inactive")])
    check("starved: an inactive stream is not excused (no active stream fails apart)",
          code == 0 and excused(out) == [], (code, out, err))

    code, out, err = run_starved(tmp, [{"title": ALIAS, "stream_status": "active",
                                        "health_status": "bad",
                                        "configuration_issues": None}])
    check("starved: configuration_issues null reads as none -> not excused", code == 0
          and excused(out) == [], (code, out, err))

    for doc, name in (({"items": []}, "no streams"), ("[]", "not an object"),
                      ({"streams": ["x"]}, "a stream that is no object")):
        code, _, err = run_starved(tmp, doc)
        check(f"starved: {name} -> exit 2", code == 2 and "unreadable input" in err, (code, err))


def golden_cases() -> None:
    g = json.loads(GOLDEN.read_text())
    cp, fi = g["chunk_push"], g["fault_injected"]
    check("golden: the chunk_push fixture is the Rust line",
          push(cp["ingest"], cp["chunk_id"], cp["first_ts"], cp["alias"])[1] == cp["line"]
          and cp["last_ts"] == cp["first_ts"] + 1980, cp)
    m = gate.CHUNK_PUSH.match(cp["line"])
    check("golden: the gate parses the chunk_push line", m is not None
          and (m["alias"], m["ingest"], m["id"], m["first"], m.groupdict().get("start"))
          == (cp["alias"], cp["ingest"], str(cp["chunk_id"]), str(cp["first_ts"]),
              str(cp["start_unix_ms"])), cp)
    check("golden: the fault_injected fixture is the Rust line",
          fault(fi["ingest"], fi["last_pushed_chunk_id"], fi["alias"], fi["unix_ms"])[1] == fi["line"], fi)
    m = gate.FAULT.match(fi["line"])
    check("golden: the gate parses the fault_injected line", m is not None
          and (m["alias"], m["ingest"], m["id"], m["ms"])
          == (fi["alias"], fi["ingest"], str(fi["last_pushed_chunk_id"]), str(fi["unix_ms"])), fi)
    for key, builder, regex in (("backup_carries", carries, gate.CARRIES),
                                ("resend", resend, gate.RESEND)):
        line = g[key]
        check(f"golden: the {key} fixture is the Rust line",
              builder(line["chunk_id"], line["alias"])[1] == line["line"], line)
        m = regex.match(line["line"])
        check(f"golden: the gate parses the {key} line", m is not None
              and (m["alias"], m["id"]) == (line["alias"], str(line["chunk_id"])), line)
    st = g["fault_stalled"]
    check("golden: the fault_stalled fixture is the Rust line",
          stalled(st["ingest"], st["last_pushed_chunk_id"], st["alias"])[1] == st["line"]
          and st["stall_ms"] == 14000, st)
    m = gate.STALLED.match(st["line"])
    check("golden: the gate parses the fault_stalled line", m is not None
          and (m["alias"], m["ingest"], m["id"], m["stall"])
          == (st["alias"], st["ingest"], str(st["last_pushed_chunk_id"]), str(st["stall_ms"])), st)
    dr = g["backup_dropped"]
    check("golden: the backup_dropped fixture is the Rust line",
          dropped(dr["chunk_id"], dr["dropped"], dr["alias"])[1] == dr["line"], dr)
    m = gate.DROPPED.match(dr["line"])
    check("golden: the gate parses the backup_dropped line", m is not None
          and (m["alias"], m["n"], m["id"]) == (dr["alias"], str(dr["dropped"]),
                                                str(dr["chunk_id"])), dr)


# --- deaths ---------------------------------------------------------------------

T0 = "2026-12-18T01:30:00.000Z"


def at(seconds: float) -> str:
    base = gate.parse_ts(T0)
    return (base + gate.timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")


def row(action: str, sec: float, endpoint: str = ALIAS, ingest: str | None = None) -> dict:
    detail = {"ingest": ingest} if ingest else {"backend": "rust_rtmp_push"}
    return {"id": 1, "ts": at(sec), "severity": "warn", "source": "vps", "event_id": 9278,
            "instance_id": None, "endpoint": endpoint, "action": action, "detail": detail}


def fault_row(ingest: str, sec: float, endpoint: str = ALIAS) -> dict:
    return row("fault_injected", sec, endpoint, ingest)


def pdeath(sec: float, endpoint: str = ALIAS) -> dict:
    return row("endpoint_rtmp_push_died", sec, endpoint)


def bdeath(sec: float, endpoint: str = ALIAS) -> dict:
    return row("endpoint_backup_push_died", sec, endpoint, "youtube_backup")


def run_deaths(tmp: Path, faults, deaths, backups, *extra: str):
    return run(tmp, "deaths", *extra, faults={"rows": faults}, deaths={"rows": deaths},
               backup_deaths={"rows": backups})


def deaths_cases(tmp: Path) -> None:
    faults = [fault_row("primary", 0), fault_row("backup", 60)]
    real = [pdeath(-300), pdeath(-120), pdeath(1.2, "e2e fast")]
    code, out, err = run_deaths(tmp, faults, real + [pdeath(1.5)], [bdeath(60.4)])
    check("deaths: each sever matched its death -> pass, one excused, net counts", code == 0
          and out == {"excused": {ALIAS: 1}, "net": {ALIAS: 2, "e2e fast": 1}}, (code, out, err))

    code, out, err = run_deaths(tmp, [dict(fault_row("primary", 0), endpoint=None),
                                      fault_row("backup", 60)],
                                [dict(pdeath(1.5), endpoint=None)], [bdeath(60.4)])
    check("deaths: a fault_injected row without an endpoint fails cleanly (no traceback)",
          code == 1 and "name no endpoint" in err and "Traceback" not in err, (code, err))

    code, out, err = run_deaths(tmp, faults, [pdeath(1.5), dict(pdeath(9), endpoint=None)],
                                [bdeath(60.4)])
    check("deaths: a death row without an endpoint counts as <unknown>", code == 0
          and out["net"] == {ALIAS: 0, "<unknown>": 1}, (code, out, err))

    code, _, err = run_deaths(tmp, faults, real + [pdeath(31)], [bdeath(60.4)])
    check("deaths: the primary death outside the 30 s window -> fail", code == 1
          and "wrote no endpoint_rtmp_push_died row within 30 s" in err, (code, err))

    code, out, err = run_deaths(tmp, faults, [pdeath(31)], [bdeath(60.4)], "--window-s", "40")
    check("deaths: --window-s is honoured", code == 0 and out["excused"] == {ALIAS: 1},
          (code, out, err))

    code, out, err = run_deaths(tmp, faults, [pdeath(-3)], [bdeath(60.4)])
    check("deaths: a death logged 3 s before the fault row (race) matches", code == 0
          and out["excused"] == {ALIAS: 1}, (code, out, err))

    code, _, err = run_deaths(tmp, faults, [pdeath(-6)], [bdeath(60.4)])
    check("deaths: a death 6 s before the sever is a real one -> fail", code == 1, (code, err))

    code, _, err = run_deaths(tmp, faults, [pdeath(1, "e2e fast")], [bdeath(60.4)])
    check("deaths: another endpoint's death never excuses -> fail", code == 1
          and "the primary sever of 'e2e rtmp'" in err, (code, err))

    code, _, err = run_deaths(tmp, faults, [pdeath(1)], [])
    check("deaths: the backup sever wrote no backup death -> fail", code == 1
          and "endpoint_backup_push_died" in err, (code, err))

    code, _, err = run_deaths(tmp, [fault_row("primary", 0)], [pdeath(1)], [bdeath(60)])
    check("deaths: no backup fault row -> fail", code == 1
          and "no backup `fault_injected` audit row" in err, (code, err))

    code, _, err = run_deaths(tmp, [fault_row("backup", 60)], [pdeath(1)], [bdeath(60)])
    check("deaths: no primary fault row -> fail", code == 1
          and "no primary `fault_injected` audit row" in err, (code, err))

    two = [fault_row("primary", 0), fault_row("primary", 5), fault_row("backup", 60)]
    code, out, err = run_deaths(tmp, two, [pdeath(1)], [bdeath(60.4)])
    check("deaths: one death excuses at most one fault -> fail", code == 1
          and err.count("wrote no endpoint_rtmp_push_died") == 1, (code, err))

    code, out, err = run_deaths(tmp, two, [pdeath(1), pdeath(6)], [bdeath(60.4)])
    check("deaths: two primary faults excuse two deaths", code == 0
          and out == {"excused": {ALIAS: 2}, "net": {ALIAS: 0}}, (code, out, err))

    bad = [dict(fault_row("primary", 0), detail={}), fault_row("backup", 60)]
    code, _, err = run_deaths(tmp, bad + [fault_row("primary", 1)], [pdeath(1.5)], [bdeath(60.4)])
    check("deaths: a fault row without detail.ingest -> fail", code == 1
          and "name no ingest" in err, (code, err))

    mixed = {"items": [dict(fault_row("primary", 0), ts="2026-12-18 01:30:00"),
                       dict(fault_row("backup", 60), ts="2026-12-18T01:31:00.123456789+00:00")]}
    code, out, err = run(tmp, "deaths", faults=mixed,
                         deaths={"rows": [dict(pdeath(0), ts="2026-12-18T01:30:01Z")]},
                         backup_deaths={"rows": [bdeath(60.5)]})
    check("deaths: `items` shape, naive / 9-digit / no-fraction timestamps", code == 0
          and out["excused"] == {ALIAS: 1}, (code, out, err))

    code, _, err = run_deaths(tmp, faults, [pdeath(1), row("rescue_activated", 2)], [bdeath(60.4)])
    check("deaths: a row of another action in the answer -> exit 2", code == 2
          and "unreadable input" in err, (code, err))

    code, _, err = run(tmp, "deaths", faults={"rows": faults}, deaths={"rows": [{"ts": "x"}]},
                       backup_deaths={"rows": []})
    check("deaths: an unparseable ts -> exit 2", code == 2, (code, err))

    code, _, err = run(tmp, "deaths", faults="[]", deaths={"rows": []}, backup_deaths={"rows": []})
    check("deaths: wrong shape -> exit 2", code == 2, (code, err))


def main() -> int:
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        golden_cases()
        log_cases(tmp)
        align_cases(tmp)
        stall_cases(tmp)
        severed_cases(tmp)
        starved_cases(tmp)
        deaths_cases(tmp)
    print(f"\n{len(FAILS)} failed" if FAILS else "\nall ingest fault gate cases pass")
    return 1 if FAILS else 0


if __name__ == "__main__":
    sys.exit(main())
