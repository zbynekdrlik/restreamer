#!/usr/bin/env python3
"""#469: the ingest fault gate of the sustained YouTube gate (ci.yml).

The gate severs the YouTube PRIMARY ingest of one endpoint ('e2e rtmp') once,
and about 2 minutes later its BACKUP ingest once, through the host route
`POST /api/v1/delivery/fault/sever-ingest`. The VPS shuts the live TCP socket
of that ingest down, so the in-flight write fails like the 17.12.2026 death.
This script judges what the VPS did with it.

  log     The VPS delivery log (`GET /api/logs?limit=20000`, newest first):
          - one `fault_injected` line per ingest, the primary one first;
          - every chunk id pushed on BOTH ingests has the SAME first_ts (the
            #467 twin mapping survived both reconnects);
          - after each sever, at least --min-common chunk ids went out on both
            ingests (the check saw the ingests reconnect, not an empty window);
          - the backup carried the primary's failed chunk (the #467 decision
            line, for one of the SEVERED_SPAN ids after the fault line's
            `last_pushed_chunk_id`: a carries line for a later chunk belongs
            to a later, real death), and no "re-sending the failed chunk"
            line names the endpoint for any id after that one. Both are
            keyed on chunk ids, not line order: the push task can log its
            decision a moment before the handler logs the sever.
          - #476: after its sever each ingest stayed away for about a minute
            (REST_MS) and its twin pushed every chunk of that time. YouTube
            joins a session that is back within seconds to the dead one: a
            jump in the finished video.
  align   The same log at the end of the window: every chunk id pushed on
          both ingests still has the same first_ts (no fault lines needed, so
          an evicted sever line cannot fail it).
  stall   The same log after the gate STALLED the backup ingest past its
          queue bound (`POST /api/v1/delivery/fault/stall-ingest`, nothing
          cut): the #467 backup-only gap.
          - exactly one `fault_stalled` line for the endpoint, of the backup;
          - after it, a "backup ingest behind by a full queue" line: the
            backup fell past its bound and its stale chunks became timeline
            skeletons (the stall reached the case it exists for);
          - no eviction gap after the stall line;
          - the backup pushed the chunk it jumped to (the last such line's
            id) and >= --min-common ids from there on went out on BOTH
            ingests;
          - every chunk id pushed on both ingests has the same first_ts;
          - the PRIMARY kept real time from the stall on: its push starts
            minus first_ts spread by at most PRIMARY_SPREAD_MS. The gate
            excuses YouTube's videoIngestionStarved on this stream for the
            stall window (`starved`), so a primary pause there must fail here.
  starved The host `/api/v1/youtube/status` answer of one sample inside the
          stall window: prints the active streams of the stalled alias whose
          issues are videoIngestionStarved and nothing else. That is the
          backup's injected hole. Bad or noData health with no issue is no
          proof of it, and when ANY active stream of the alias carries
          something else nothing is excused (the caller drops by title).
          Everything not excused is judged by the gate as usual.
  severed The same for a sample between the first sever and the stall: only the
          grade excuse. YouTube grades a stream 'ok' instead of 'good' for a
          while around an ingest's death (#476). 'ok' with no issue, or with
          only GRADE_NOTES, is excused, here and inside the stall window; 'bad',
          'noData' and every real issue are not.
  deaths  The host audit rows: each primary `fault_injected` row EXCUSES the
          one `endpoint_rtmp_push_died` row of its endpoint that it caused,
          and each backup one must match an `endpoint_backup_push_died` row
          (proof the sever killed the session). Prints the excused and the NET
          death count per endpoint as JSON: the death-rate gate reads the net
          counts, so it stays strict for every real death.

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

INGESTS = ("primary", "backup")
GAP_TARGET = "log_buffer::gap"
# rs-delivery chunk_push_log.rs `chunk_push_line`; the alias may hold spaces.
CHUNK_PUSH = re.compile(
    r"^chunk_push alias=(?P<alias>.+?) ingest=(?P<ingest>primary|backup) "
    r"chunk_id=(?P<id>\d+|-) first_ts=(?P<first>\d+) last_ts=\d+ "
    r"start_unix_ms=(?P<start>\d+) "
)
# rs-delivery ingest_fault.rs `fault_injected_line`.
FAULT = re.compile(
    r"^fault_injected alias=(?P<alias>.+?) ingest=(?P<ingest>primary|backup) "
    r"last_pushed_chunk_id=(?P<id>-?\d+|-) unix_ms=(?P<ms>\d+) \(#469\)$"
)
# rs-delivery chunk_push_log.rs `backup_carries_line` / `resend_line`: both
# END with `alias=<a> chunk_id=<id>`.
CARRIES = re.compile(
    r"^rtmp_push: the backup ingest carries the failed chunk .*"
    r": alias=(?P<alias>.+) chunk_id=(?P<id>-?\d+)$"
)
RESEND = re.compile(
    r"^rtmp_push: re-sending the failed chunk on the fresh session \(#368\): "
    r"alias=(?P<alias>.+) chunk_id=(?P<id>-?\d+)$"
)
# rs-delivery ingest_fault.rs `fault_stalled_line`.
STALLED = re.compile(
    r"^fault_stalled alias=(?P<alias>.+?) ingest=(?P<ingest>primary|backup) "
    r"stall_ms=(?P<stall>\d+) last_pushed_chunk_id=(?P<id>-?\d+|-) "
    r"unix_ms=(?P<ms>\d+) \(#469\)$"
)
# rs-delivery chunk_push_log.rs `backup_dropped_line`; the id is the chunk the
# backup jumps to (`-` for a clip segment).
DROPPED = re.compile(
    r"^backup ingest behind by a full queue: .*"
    r": dropped=(?P<n>\d+) alias=(?P<alias>.+) chunk_id=(?P<id>-?\d+|-)$"
)
# #476: the time from a sever to the severed ingest's next chunk. rs-delivery
# ingest_rest.rs `INGEST_REST` is 60 s from the death; the ingest is back with
# the next whole chunk (2 s), and a reconnect takes its moment.
REST_MS = (55_000, 70_000)
# A primary pushing in real time starts every chunk at the same wall-clock
# offset from its wire ts (24 ms of spread in dev run 50273021417); a pause
# that YouTube could read as starvation is seconds.
PRIMARY_SPREAD_MS = 500
STARVED = "videoIngestionStarved"
# YouTube may add these to the starvation (dev run 51196643366, at the same
# 19.25 Mbps as the green runs). Alone they are never excused.
STARVED_COMPANIONS = frozenset({"bitrateLow", "audioBitrateLow"})
# Issues that may stand next to the grade 'ok' after a planned death (#476).
GRADE_NOTES = frozenset({"typeUnspecified", "audioBitrateLow"})
# A primary death is written when the failed push returns, which can race the
# handler's `fault_injected` row by a moment either way.
DEATH_SLACK = timedelta(seconds=5)


class InputError(Exception):
    """The input file is missing or not the expected JSON shape (exit 2)."""


@dataclass
class LogFacts:
    """What the VPS log says about one endpoint, in log order."""

    faults: dict[str, int] = field(default_factory=dict)  # ingest -> line index
    last_pushed: dict[str, int | None] = field(default_factory=dict)  # ingest -> chunk id
    fault_ms: dict[str, int] = field(default_factory=dict)  # ingest -> unix ms
    duplicate_faults: list[str] = field(default_factory=list)
    # (ingest, chunk id) -> [(line index, first_ts)]
    pushes: dict[tuple[str, int], list[tuple[int, int]]] = field(default_factory=dict)
    starts: list[tuple[int, str, int, int]] = field(default_factory=list)  # (index, ingest, id, start)
    carries: list[tuple[int, int]] = field(default_factory=list)  # (index, chunk id)
    resends: list[tuple[int, int]] = field(default_factory=list)
    gaps: list[int] = field(default_factory=list)  # index of evicted-entries lines
    stalls: list[tuple[int, str]] = field(default_factory=list)  # (index, ingest)
    drops: list[tuple[int, int]] = field(default_factory=list)  # (index, jumped-to id)
    # (index, start_unix_ms - first_ts) of every primary push, clip segments too
    primary_offsets: list[tuple[int, int]] = field(default_factory=list)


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
            continue
        m = CHUNK_PUSH.match(msg)
        if m:
            if m["alias"] == alias and m["ingest"] == "primary":
                facts.primary_offsets.append((i, int(m["start"]) - int(m["first"])))
            if m["alias"] == alias and m["id"] != "-":
                key = (m["ingest"], int(m["id"]))
                facts.pushes.setdefault(key, []).append((i, int(m["first"])))
                facts.starts.append((i, m["ingest"], int(m["id"]), int(m["start"])))
            continue
        m = FAULT.match(msg)
        if m:
            if m["alias"] == alias:
                if m["ingest"] in facts.faults:
                    facts.duplicate_faults.append(m["ingest"])
                else:
                    facts.faults[m["ingest"]] = i
                    facts.fault_ms[m["ingest"]] = int(m["ms"])
                    facts.last_pushed[m["ingest"]] = None if m["id"] == "-" else int(m["id"])
            continue
        m = CARRIES.match(msg)
        if m:
            if m["alias"] == alias:
                facts.carries.append((i, int(m["id"])))
            continue
        m = RESEND.match(msg)
        if m:
            if m["alias"] == alias:
                facts.resends.append((i, int(m["id"])))
            continue
        m = STALLED.match(msg)
        if m:
            if m["alias"] == alias:
                facts.stalls.append((i, m["ingest"]))
            continue
        m = DROPPED.match(msg)
        if m and m["alias"] == alias and m["id"] != "-":
            facts.drops.append((i, int(m["id"])))
    return facts


def misaligned(facts: LogFacts) -> list[str]:
    """Every chunk id pushed on both ingests whose first_ts values differ."""
    out = []
    ids = sorted({cid for (ing, cid) in facts.pushes if ing == "primary"})
    for cid in ids:
        backup = facts.pushes.get(("backup", cid))
        if backup is None:
            continue
        primary = facts.pushes[("primary", cid)]
        values = {ts for _, ts in primary} | {ts for _, ts in backup}
        if len(values) > 1:
            out.append(
                f"chunk {cid}: primary first_ts={[ts for _, ts in primary]} "
                f"backup first_ts={[ts for _, ts in backup]}"
            )
    return out


def common_after(facts: LogFacts, index: int) -> int:
    """Chunk ids pushed on BOTH ingests after log line `index`."""
    after = {
        ing: {cid for (i_ing, cid), lines in facts.pushes.items()
              if i_ing == ing and any(i > index for i, _ in lines)}
        for ing in INGESTS
    }
    return len(after["primary"] & after["backup"])


# The severed chunk is the one after the ingest's last pushed id, or the one
# after that when a push completed between the handler's snapshot and the sever.
SEVERED_SPAN = 2


def after_sever(lines: list[tuple[int, int]], at: int, last: int | None) -> list[int]:
    """The chunk ids of `lines` (index, id) that belong to the time after a sever:
    ids past the one the ingest had last pushed (wherever the line sits: the push
    task may log before the sever handler does), or, without that id, the lines
    after the fault line."""
    if last is None:
        return [cid for i, cid in lines if i > at]
    return [cid for _, cid in lines if cid > last]


def severed_chunk(carried: list[int], last: int | None) -> list[int]:
    """The carried ids that can be the severed chunk itself; a later carries line
    belongs to a later (real) death, which proves nothing about the injected one."""
    if last is None:
        return carried
    return [cid for cid in carried if last < cid <= last + SEVERED_SPAN]


def judge_rest(facts: LogFacts, ingest: str) -> tuple[list[str], int | None]:
    """#476: how long `ingest` stayed away after its sever, and that its twin
    pushed every chunk of that time."""
    severed_ms = facts.fault_ms[ingest]
    back = min(((start, cid) for _, ing, cid, start in facts.starts
                if ing == ingest and start >= severed_ms), default=None)
    if back is None:
        return [f"the {ingest} ingest never came back after its sever"], None
    start, back_id = back
    away = start - severed_ms
    fails = []
    if not REST_MS[0] <= away <= REST_MS[1]:
        fails.append(f"the {ingest} ingest was back {away / 1000:.1f} s after its sever (need "
                     f"{REST_MS[0] // 1000}-{REST_MS[1] // 1000} s): YouTube joins a session that "
                     "is back early to the dead one, a jump in the finished video (#476)")
    twin = "backup" if ingest == "primary" else "primary"
    before = [cid for _, ing, cid, at in facts.starts if ing == ingest and at < severed_ms]
    first = max(before) + 1 if before else back_id
    missing = [cid for cid in range(first, back_id) if (twin, cid) not in facts.pushes]
    if missing:
        fails.append(f"the {twin} ingest did not push chunk(s) {missing[:5]} while the {ingest} "
                     "one was away: nobody sent them (#476)")
    return fails, away


def judge_align(facts: LogFacts, alias: str, min_common: int) -> tuple[list[str], dict]:
    bad = misaligned(facts)
    common = len({c for (g, c) in facts.pushes if g == "primary"}
                 & {c for (g, c) in facts.pushes if g == "backup"})
    fails = []
    if bad:
        fails.append(f"{len(bad)} chunk id(s) went out at different wire timestamps on the "
                     f"two ingests (#467 twin mapping broken): " + "; ".join(bad[:5]))
    if common < min_common:
        fails.append(f"only {common} chunk id(s) of '{alias}' went out on both ingests "
                     f"(need >= {min_common}): nothing to compare")
    return fails, {"alias": alias, "misaligned": len(bad), "common_ids": common}


def judge_log(facts: LogFacts, alias: str, min_common: int) -> tuple[list[str], dict]:
    fails: list[str] = []
    for ingest in INGESTS:
        if ingest not in facts.faults:
            fails.append(f"no `fault_injected alias={alias} ingest={ingest}` line in the VPS log: "
                         "the sever never reached the VPS, or its line was evicted")
    for ingest in facts.duplicate_faults:
        fails.append(f"more than one `fault_injected` line for the {ingest} ingest: "
                     "the gate severs each ingest exactly once")
    # The whole log's alignment; the per-sever minimum is checked below.
    align_fails, summary = judge_align(facts, alias, 0)
    fails += align_fails
    if len(facts.faults) < 2:  # nothing after a sever can be placed
        return fails, summary
    primary_at, backup_at = facts.faults["primary"], facts.faults["backup"]
    if backup_at < primary_at:
        fails.append("the backup was severed before the primary: the gate severs the primary first")
    gap_after = [g for g in facts.gaps if g > min(primary_at, backup_at)]
    if gap_after:
        fails.append("the VPS log lost entries after a sever (eviction gap): the window "
                     "after the severs is incomplete, so nothing after them can be judged")
    for ingest, at in (("primary", primary_at), ("backup", backup_at)):
        n = common_after(facts, at)
        summary[f"common_after_{ingest}"] = n
        if n < min_common:
            fails.append(f"only {n} chunk id(s) went out on both ingests after the {ingest} sever "
                         f"(need >= {min_common}): the ingests did not come back")
    summary["away_ms"] = {}
    for ingest in INGESTS:
        rest_fails, summary["away_ms"][ingest] = judge_rest(facts, ingest)
        fails += rest_fails
    last = facts.last_pushed["primary"]
    carried = after_sever(facts.carries, primary_at, last)
    resent = after_sever(facts.resends, primary_at, last)
    summary["carried_after_primary"] = carried
    summary["resent_after_primary"] = resent
    if not severed_chunk(carried, last):
        fails.append("no \"the backup ingest carries the failed chunk\" line for the chunk the "
                     "primary sever killed: the #467 decision never ran for the injected death")
    if resent:
        fails.append(f"the primary re-sent chunk(s) {resent} after its sever although the "
                     "backup was in step (#467: the re-send shifts the primary)")
    return fails, summary


def common_from(facts: LogFacts, first_id: int) -> int:
    """Chunk ids >= `first_id` pushed on BOTH ingests."""
    ids = {ing: {cid for (i_ing, cid) in facts.pushes if i_ing == ing and cid >= first_id}
           for ing in INGESTS}
    return len(ids["primary"] & ids["backup"])


def judge_stall(facts: LogFacts, alias: str, min_common: int) -> tuple[list[str], dict]:
    fails: list[str] = []
    align_fails, summary = judge_align(facts, alias, 0)
    fails += align_fails
    if not facts.stalls:
        fails.append(f"no `fault_stalled alias={alias}` line in the VPS log: the stall never "
                     "reached the VPS, or its line was evicted")
        return fails, summary
    if len(facts.stalls) > 1:
        fails.append(f"{len(facts.stalls)} `fault_stalled` lines: the gate stalls the backup "
                     "exactly once")
    at, ingest = facts.stalls[0]
    if ingest != "backup":
        fails.append(f"the {ingest} ingest was stalled: the gate stalls the backup")
    if any(g > at for g in facts.gaps):
        fails.append("the VPS log lost entries after the stall (eviction gap): the window "
                     "after it is incomplete, so nothing after it can be judged")
    offsets = [o for i, o in facts.primary_offsets if i > at]
    if not offsets:
        fails.append("no primary push after the stall: nothing proves the primary kept "
                     "real time while YouTube's starvation of this stream is excused")
    else:
        spread = max(offsets) - min(offsets)
        summary["primary_offset_spread_ms"] = spread
        if spread > PRIMARY_SPREAD_MS:
            fails.append(f"the primary did not keep real time after the stall: its push starts "
                         f"drifted {spread} ms against the wire ts (max {PRIMARY_SPREAD_MS}); "
                         "YouTube's starvation in the window is then not only the backup's")
    drops = [cid for i, cid in facts.drops if i > at]
    summary["dropped_after_stall"] = drops
    if not drops:
        fails.append("no \"backup ingest behind by a full queue\" line after the stall: the "
                     "backup never fell past its queue bound, so the backup-only gap (#467) "
                     "was not exercised")
        return fails, summary
    target = drops[-1]
    if ("backup", target) not in facts.pushes:
        fails.append(f"the backup never pushed chunk {target}, the one it jumped to")
    n = common_from(facts, target)
    summary["common_from_jump"] = n
    if n < min_common:
        fails.append(f"only {n} chunk id(s) from chunk {target} on went out on both ingests "
                     f"(need >= {min_common}): the backup did not follow the primary again")
    return fails, summary


def judge_starved(doc: object, alias: str, stalled: bool) -> dict:
    """The active streams of `alias` that a planned fault explains: the grade 'ok'
    after a sever, and with `stalled` only the starvation and its companions."""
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
        starved = stalled and STARVED in types and set(types) <= STARVED_COMPANIONS | {STARVED}
        if starved or (health == "ok" and set(types) <= GRADE_NOTES):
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
    ingest: str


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
        detail = r.get("detail") if isinstance(r.get("detail"), dict) else {}
        out.append(Row(parse_ts(r.get("ts")), str(r.get("endpoint") or ""),
                       str(detail.get("ingest", ""))))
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


def judge_deaths(faults: list[Row], primary_deaths: list[Row], backup_deaths: list[Row],
                 window: timedelta) -> tuple[list[str], dict]:
    fails: list[str] = []
    nameless = [f for f in faults if not f.endpoint]
    if nameless:
        fails.append(f"{len(nameless)} fault_injected row(s) name no endpoint: their deaths "
                     "cannot be told from a real one")
        faults = [f for f in faults if f.endpoint]
    by_ingest = {ing: [f for f in faults if f.ingest == ing] for ing in INGESTS}
    odd = [f for f in faults if f.ingest not in INGESTS]
    if odd:
        fails.append(f"{len(odd)} fault_injected row(s) name no ingest (detail.ingest)")
    for ingest in INGESTS:
        if not by_ingest[ingest]:
            fails.append(f"no {ingest} `fault_injected` audit row reached the host: the death "
                         "gate cannot tell the injected death from a real one")
    excused, unmatched = match_deaths(by_ingest["primary"], primary_deaths, window)
    for f in unmatched:
        fails.append(f"the primary sever of '{f.endpoint}' at {f.ts.isoformat()} wrote no "
                     f"endpoint_rtmp_push_died row within {int(window.total_seconds())} s: "
                     "the injected death did not happen, or its row is missing")
    _, unmatched = match_deaths(by_ingest["backup"], backup_deaths, window)
    for f in unmatched:
        fails.append(f"the backup sever of '{f.endpoint}' at {f.ts.isoformat()} wrote no "
                     f"endpoint_backup_push_died row within {int(window.total_seconds())} s")
    net: dict[str, int] = {}
    for d in primary_deaths:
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
    lg = sub.add_parser("log", help="judge the VPS delivery log after both severs")
    lg.add_argument("--log", required=True, help="the VPS /api/logs JSON")
    lg.add_argument("--alias", required=True, help="the severed endpoint")
    lg.add_argument("--min-common", type=int, default=5)
    al = sub.add_parser("align", help="re-check the twin alignment at the end of the window")
    al.add_argument("--log", required=True, help="the VPS /api/logs JSON")
    al.add_argument("--alias", required=True, help="the severed endpoint")
    al.add_argument("--min-common", type=int, default=5)
    st = sub.add_parser("stall", help="judge the backup's jump after the stall")
    st.add_argument("--log", required=True, help="the VPS /api/logs JSON")
    st.add_argument("--alias", required=True, help="the stalled endpoint")
    st.add_argument("--min-common", type=int, default=5)
    sv = sub.add_parser("starved", help="name the stream whose starvation the stall explains")
    sv.add_argument("--youtube", required=True, help="the host /api/v1/youtube/status JSON")
    sv.add_argument("--alias", required=True, help="the stalled endpoint (= its stream title)")
    se = sub.add_parser("severed", help="name the stream whose grade ok a sever explains")
    se.add_argument("--youtube", required=True, help="the host /api/v1/youtube/status JSON")
    se.add_argument("--alias", required=True, help="the severed endpoint (= its stream title)")
    de = sub.add_parser("deaths", help="match the injected deaths, print the excused counts")
    de.add_argument("--faults", required=True, help="host audit JSON, action fault_injected")
    de.add_argument("--deaths", required=True, help="host audit JSON, endpoint_rtmp_push_died")
    de.add_argument("--backup-deaths", required=True,
                    help="host audit JSON, endpoint_backup_push_died")
    de.add_argument("--window-s", type=int, default=30)
    args = ap.parse_args(argv)
    try:
        if args.cmd in ("log", "align", "stall"):
            facts = collect(log_messages(read_json(args.log)), args.alias)
            judge = {"log": judge_log, "align": judge_align, "stall": judge_stall}[args.cmd]
            return report(*judge(facts, args.alias, args.min_common))
        if args.cmd in ("starved", "severed"):
            return report([], judge_starved(read_json(args.youtube), args.alias,
                                            args.cmd == "starved"))
        faults = audit_rows(read_json(args.faults), "fault_injected")
        primary = audit_rows(read_json(args.deaths), "endpoint_rtmp_push_died")
        backup = audit_rows(read_json(args.backup_deaths), "endpoint_backup_push_died")
        return report(*judge_deaths(faults, primary, backup, timedelta(seconds=args.window_s)))
    except InputError as exc:
        print(f"FAILED (#469): unreadable input: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
