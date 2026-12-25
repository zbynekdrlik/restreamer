#!/usr/bin/env python3
"""#469: the ingest fault gate of the sustained YouTube gate (ci.yml).

The gate severs the YouTube ingest of one endpoint ('e2e rtmp') once, through the
host route `POST /api/v1/delivery/fault/sever-ingest`. The VPS shuts the live TCP
socket down, so the in-flight write fails like the 17.12.2026 death. This script
judges what the VPS did with it.

  log     The VPS delivery log (`GET /api/logs?limit=20000`, newest first):
          - exactly one `fault_injected` line;
          - a "re-sending the failed chunk" line for the chunk the sever killed
            (#368: no hole in the content). The chunk is one of the SEVERED_SPAN
            ids after the fault line's `last_pushed_chunk_id`: keyed on ids, not
            line order, because the push task can log its re-send a moment before
            the handler logs the sever;
          - no chunk id missing over the whole log, the severed one included;
          - no eviction gap after the sever, and >= --min-after pushes there;
          - the wire goes on where the sever cut it: the re-sent chunk does not go
            back over what the dead session sent, and no later chunk steps away
            from the one before it (unless a real death made it a re-send);
          - the push was back within seconds (BACK_MS, a jump ahead on the wire
            counted: the push sleeps it out) and ends in real time again: the last
            --min-after pushes start within REAL_TIME_MS of where the last push
            before the sever did against their wire ts, and spread by at most that.
  severed The host `/api/v1/youtube/status` answer of one sample between the sever
          and the log check: prints the active streams of the severed alias that
          YouTube only grades 'ok' instead of 'good', which it does for a while
          around an ingest's death (#476). 'ok' with no issue, or with only
          GRADE_NOTES, is excused; 'bad', 'noData' and every real issue are not.
          When ANY active stream of the alias carries something else nothing is
          excused (the caller drops by title). Everything not excused is judged by
          the gate as usual.
  deaths  The host audit rows: each `fault_injected` row EXCUSES the one
          `endpoint_rtmp_push_died` row of its endpoint that it caused (and must
          have caused one: proof the sever killed the session). Prints the excused
          and the NET death count per endpoint as JSON: the death-rate gate reads
          the net counts, so it stays strict for every real death.

Exit 0 = pass, 1 = the gate failed (reasons on stderr), 2 = unreadable input.
Stdlib only. Tested by tests/ci/test_ingest_fault_gate.py.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

GAP_TARGET = "log_buffer::gap"
# rs-delivery chunk_push_log.rs `chunk_push_line`; the alias may hold spaces.
CHUNK_PUSH = re.compile(
    r"^chunk_push alias=(?P<alias>.+?) ingest=primary "
    r"chunk_id=(?P<id>\d+|-) first_ts=(?P<first>\d+) last_ts=(?P<last>\d+) "
    r"start_unix_ms=(?P<start>\d+) "
)
# rs-delivery ingest_fault.rs `fault_injected_line`.
FAULT = re.compile(
    r"^fault_injected alias=(?P<alias>.+?) ingest=primary "
    r"last_pushed_chunk_id=(?P<id>-?\d+) unix_ms=(?P<ms>\d+) \(#469\)$"
)
# rs-delivery chunk_push_log.rs `resend_line`.
RESEND = re.compile(
    r"^rtmp_push: re-sending the failed chunk on the fresh session \(#368\): "
    r"alias=(?P<alias>.+) chunk_id=(?P<id>-?\d+)$"
)
# How far the push may have fallen behind when it is back. The reconnect after a
# healthy minute is immediate; when YouTube still holds the old session and rejects
# it, the next try comes 3 s later. The 30 s ladder must fail here.
BACK_MS = 10_000
# A pusher in real time starts every chunk at the same wall-clock offset from its
# wire ts (24 ms of spread in dev run 50273021417). After a reconnect it catches up
# at most at 1.2x, so a 10 s delay is gone after about a minute. The same bound holds
# for a step of the wire ts between two chunks (one frame in a healthy stream).
REAL_TIME_MS = 500
# Issues that may stand next to the grade 'ok' after a planned death (#476).
GRADE_NOTES = frozenset({"typeUnspecified", "audioBitrateLow"})
# The death is written when the failed push returns, which can race the handler's
# `fault_injected` row by a moment either way.
DEATH_SLACK = timedelta(seconds=5)
# The severed chunk is the one after the last pushed id, or the one after that when
# a push completed between the handler's snapshot and the sever.
SEVERED_SPAN = 2


class InputError(Exception):
    """The input file is missing or not the expected JSON shape (exit 2)."""


@dataclass(frozen=True)
class Push:
    line: int  # index in log order
    chunk: int
    start: int  # wall clock (unix ms) of its first try
    first: int  # wire ts of its first media tag
    last: int  # and of its highest one

    @property
    def offset(self) -> int:
        """Constant while the push keeps real time."""
        return self.start - self.first


@dataclass(frozen=True)
class Sever:
    line: int  # index in log order
    pushed: int  # the last chunk id that had gone out
    ms: int  # wall clock (unix ms)


@dataclass
class LogFacts:
    """What the VPS log says about one endpoint, in log order."""

    faults: list[Sever] = field(default_factory=list)
    pushes: list[Push] = field(default_factory=list)
    resends: list[tuple[int, int]] = field(default_factory=list)  # (index, chunk id)
    gaps: list[int] = field(default_factory=list)  # index of evicted-entries lines


def read_json(path: str) -> object:
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError) as exc:
        raise InputError(f"{path}: {exc}") from exc


def log_messages(doc: object) -> list[tuple[str, str]]:
    """(target, message) of every entry, OLDEST first (the API answers newest first)."""
    if not isinstance(doc, dict) or not isinstance(doc.get("entries"), list):
        raise InputError("the VPS log is not {\"entries\": [...]}")
    out = []
    for entry in doc["entries"]:
        if not isinstance(entry, dict) or not isinstance(entry.get("message"), str):
            raise InputError(f"a VPS log entry has no message: {entry!r}")
        out.append((str(entry.get("target", "")), entry["message"]))
    out.reverse()
    return out


def collect(messages: list[tuple[str, str]], alias: str) -> LogFacts:
    facts = LogFacts()
    for i, (target, msg) in enumerate(messages):
        if target == GAP_TARGET:
            facts.gaps.append(i)
        elif m := CHUNK_PUSH.match(msg):
            if m["alias"] == alias and m["id"] != "-":
                facts.pushes.append(Push(i, int(m["id"]), int(m["start"]), int(m["first"]),
                                         int(m["last"])))
        elif m := FAULT.match(msg):
            if m["alias"] == alias:
                facts.faults.append(Sever(i, int(m["id"]), int(m["ms"])))
        elif m := RESEND.match(msg):
            if m["alias"] == alias:
                facts.resends.append((i, int(m["id"])))
    return facts


def missing_chunks(facts: LogFacts) -> list[int]:
    """The chunk ids skipped between two pushes. Nothing is known about the ids
    around an eviction gap."""
    pushed = {p.chunk for p in facts.pushes}
    out: set[int] = set()
    for a, b in zip(facts.pushes, facts.pushes[1:]):
        if not any(a.line < g < b.line for g in facts.gaps):
            out |= set(range(a.chunk + 1, b.chunk)) - pushed
    return sorted(out)


def severed_chunks(facts: LogFacts, sever: Sever) -> list[int]:
    """The re-sent ids that can be the severed chunk itself; a later one belongs to a
    later (real) death."""
    return sorted({cid for _, cid in facts.resends
                   if sever.pushed < cid <= sever.pushed + SEVERED_SPAN})


def judge_wire(facts: LogFacts, failed: int, sever: Sever, offset: int) -> tuple[list[str], int]:
    """The wire timestamps from the severed chunk on, and how far the re-sent chunk
    jumped against the point the push had reached at the sever (`offset`: wall clock
    minus wire ts of the push before it). The dead session sent up to that point."""
    fails = []
    jump = 0
    resent = next((p for p in facts.pushes if p.chunk == failed), None)
    if resent is not None:  # else it is a missing chunk
        jump = resent.first - (sever.ms - offset)
        if jump < -REAL_TIME_MS:
            fails.append(f"the re-sent chunk {failed} went {-jump} ms back on the wire, over what "
                         "the dead session had already sent")
    again = {cid for _, cid in facts.resends}
    after = [p for p in facts.pushes if p.chunk >= failed]
    steps = [(b.chunk, b.first - a.last) for a, b in zip(after, after[1:])
             if b.chunk == a.chunk + 1 and b.chunk not in again]
    torn = [f"{step} ms before chunk {cid}" for cid, step in steps if abs(step) > REAL_TIME_MS]
    if torn:
        fails.append(f"the wire ts step away between two chunks after the sever (max "
                     f"{REAL_TIME_MS} ms): {', '.join(torn[:3])}")
    return fails, jump


def judge_return(facts: LogFacts, failed: int, sever: Sever,
                 min_after: int) -> tuple[list[str], dict]:
    """The push after the sever: back within seconds, then in real time again. The
    failed chunk's own line counts for neither: it starts at its first, dead try."""
    before = [p for p in facts.pushes if p.chunk < failed and p.line < sever.line]
    after = [p for p in facts.pushes if p.chunk > failed]
    if not before:
        return ["no push before the sever: nothing to compare the push after it with"], {}
    if len(after) < min_after:
        return [f"only {len(after)} chunk(s) went out after the severed one (need >= "
                f"{min_after}): the push did not come back"], {}
    offset = before[-1].offset
    fails, jump = judge_wire(facts, failed, sever, offset)
    late = [p.offset - offset for p in after]
    behind = max(late) + max(jump, 0)
    settled = late[-min_after:]
    off = max(settled, key=abs)
    spread = max(settled) - min(settled)
    if behind > BACK_MS:
        fails.append(f"the push fell {behind / 1000:.1f} s behind after the sever (max "
                     f"{BACK_MS // 1000} s): it was not back within seconds")
    if abs(off) > REAL_TIME_MS or spread > REAL_TIME_MS:
        fails.append(f"the push does not keep real time after the sever: its last {min_after} "
                     f"chunks started up to {off} ms late and drifted {spread} ms against the "
                     f"wire ts (max {REAL_TIME_MS})")
    return fails, {"behind_ms": behind, "wire_jump_ms": jump, "settled_late_ms": off,
                   "spread_ms": spread}


def judge_log(facts: LogFacts, alias: str, min_after: int) -> tuple[list[str], dict]:
    missing = missing_chunks(facts)
    summary = {"alias": alias, "pushed": len({p.chunk for p in facts.pushes}),
               "missing": len(missing)}
    fails = []
    if missing:
        fails.append(f"{len(missing)} chunk id(s) of '{alias}' were never pushed, a hole in the "
                     f"video: {missing[:5]}")
    if len(facts.faults) != 1:
        fails.append(f"{len(facts.faults)} `fault_injected alias={alias}` lines in the VPS log, "
                     "need exactly one: the sever never reached the VPS, its line was evicted, "
                     "or something severed the ingest again")
        return fails, summary
    sever = facts.faults[0]
    if any(g > sever.line for g in facts.gaps):
        fails.append("the VPS log lost entries after the sever (eviction gap): the window after "
                     "it is incomplete, so nothing after it can be judged")
        return fails, summary
    resent = severed_chunks(facts, sever)
    summary["resent"] = resent
    if not resent:
        fails.append("no \"re-sending the failed chunk\" line for the chunk the sever killed: "
                     "its rest is missing on YouTube (#368)")
        return fails, summary
    return_fails, numbers = judge_return(facts, resent[0], sever, min_after)
    return fails + return_fails, summary | numbers


def judge_severed(doc: object, alias: str) -> dict:
    """The active streams of `alias` that YouTube only grades 'ok' after the sever."""
    if not isinstance(doc, dict) or not isinstance(doc.get("streams"), list):
        raise InputError("the YouTube status is not {\"streams\": [...]}")
    excused, judged = [], 0
    for s in doc["streams"]:
        if not isinstance(s, dict):
            raise InputError(f"a YouTube stream is not an object: {s!r}")
        if s.get("title") != alias or s.get("stream_status") != "active":
            continue
        issues = s.get("configuration_issues") or []
        if not isinstance(issues, list) or not all(isinstance(x, dict) for x in issues):
            raise InputError(f"unreadable configuration_issues of '{alias}': {issues!r}")
        types = [str(x.get("type")) for x in issues]
        health = str(s.get("health_status"))
        if health == "ok" and set(types) <= GRADE_NOTES:
            excused.append({"title": alias, "health": health, "issues": types})
        elif health != "good" or types:
            judged += 1
    # The gate drops excused streams by title, so one excuse would also hide every
    # other active stream of that title: excuse none unless all of them qualify.
    return {"alias": alias, "excused": [] if judged else excused}


@dataclass(frozen=True)
class Row:
    ts: datetime
    endpoint: str


def parse_ts(value: object) -> datetime:
    if not isinstance(value, str) or not value:
        raise InputError(f"an audit row has no ts: {value!r}")
    text = value.strip().replace(" ", "T")
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    head, dot, rest = text.partition(".")
    if dot:  # fromisoformat before 3.11 takes exactly 3 or 6 fraction digits
        digits = re.match(r"\d*", rest).group(0)
        text = head + "." + digits[:6].ljust(6, "0") + rest[len(digits):]
    try:
        ts = datetime.fromisoformat(text)
    except ValueError as exc:
        raise InputError(f"unparseable audit ts {value!r}") from exc
    return ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)


def audit_rows(doc: object, action: str) -> list[Row]:
    """The rows of one host `/api/v1/audit` answer (`rows`, or `items`), oldest first."""
    if not isinstance(doc, dict):
        raise InputError(f"the {action} audit answer is not a JSON object")
    raw = doc.get("rows", doc.get("items"))
    if not isinstance(raw, list):
        raise InputError(f"the {action} audit answer has no rows list")
    out = []
    for r in raw:
        if not isinstance(r, dict):
            raise InputError(f"a {action} audit row is not an object: {r!r}")
        if r.get("action", action) != action:
            raise InputError(f"a row of action {r.get('action')!r} in the {action} answer")
        out.append(Row(parse_ts(r.get("ts")), str(r.get("endpoint") or "")))
    return sorted(out, key=lambda row: row.ts)


def match_deaths(faults: list[Row], deaths: list[Row], window: timedelta) -> tuple[dict, list[Row]]:
    """Pair each fault with the earliest unclaimed death of its endpoint inside
    [fault - DEATH_SLACK, fault + window]. Returns (count per endpoint, unmatched faults)."""
    claimed: set[int] = set()
    excused: dict[str, int] = {}
    unmatched = []
    for fault in faults:
        hit = next((k for k, d in enumerate(deaths) if k not in claimed
                    and d.endpoint == fault.endpoint
                    and fault.ts - DEATH_SLACK <= d.ts <= fault.ts + window), None)
        if hit is None:
            unmatched.append(fault)
            continue
        claimed.add(hit)
        excused[fault.endpoint] = excused.get(fault.endpoint, 0) + 1
    return excused, unmatched


def judge_deaths(faults: list[Row], deaths: list[Row],
                 window: timedelta) -> tuple[list[str], dict]:
    fails: list[str] = []
    nameless = [f for f in faults if not f.endpoint]
    if nameless:
        fails.append(f"{len(nameless)} fault_injected row(s) name no endpoint: their deaths "
                     "cannot be told from a real one")
        faults = [f for f in faults if f.endpoint]
    if not faults:
        fails.append("no `fault_injected` audit row reached the host: the death gate cannot tell "
                     "the injected death from a real one")
    excused, unmatched = match_deaths(faults, deaths, window)
    for f in unmatched:
        fails.append(f"the sever of '{f.endpoint}' at {f.ts.isoformat()} wrote no "
                     f"endpoint_rtmp_push_died row within {int(window.total_seconds())} s: "
                     "the injected death did not happen, or its row is missing")
    net: dict[str, int] = {}
    for d in deaths:
        key = d.endpoint or "<unknown>"
        net[key] = net.get(key, 0) + 1
    for endpoint, n in excused.items():
        net[endpoint] -= n
    return fails, {"excused": excused, "net": net}


def report(fails: list[str], summary: dict) -> int:
    for reason in fails:
        print(f"FAILED (#469): {reason}", file=sys.stderr)
    print(json.dumps(summary, sort_keys=True))
    return 1 if fails else 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    lg = sub.add_parser("log", help="judge the VPS delivery log after the sever")
    lg.add_argument("--log", required=True, help="the VPS /api/logs JSON")
    lg.add_argument("--alias", required=True, help="the severed endpoint")
    lg.add_argument("--min-after", type=int, default=5)
    se = sub.add_parser("severed", help="name the stream whose grade ok the sever explains")
    se.add_argument("--youtube", required=True, help="the host /api/v1/youtube/status JSON")
    se.add_argument("--alias", required=True, help="the severed endpoint (= its stream title)")
    de = sub.add_parser("deaths", help="match the injected death, print the excused counts")
    de.add_argument("--faults", required=True, help="host audit JSON, action fault_injected")
    de.add_argument("--deaths", required=True, help="host audit JSON, endpoint_rtmp_push_died")
    de.add_argument("--window-s", type=int, default=30)
    args = ap.parse_args(argv)
    try:
        if args.cmd == "log":
            facts = collect(log_messages(read_json(args.log)), args.alias)
            return report(*judge_log(facts, args.alias, args.min_after))
        if args.cmd == "severed":
            return report([], judge_severed(read_json(args.youtube), args.alias))
        faults = audit_rows(read_json(args.faults), "fault_injected")
        deaths = audit_rows(read_json(args.deaths), "endpoint_rtmp_push_died")
        return report(*judge_deaths(faults, deaths, timedelta(seconds=args.window_s)))
    except InputError as exc:
        print(f"FAILED (#469): unreadable input: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
