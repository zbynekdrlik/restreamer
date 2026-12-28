---
paths:
  - "crates/rs-rtmp-push/src/skew.rs"
  - "crates/rs-rtmp-push/src/skew_tests.rs"
  - "crates/rs-rtmp-push/src/pusher.rs"
  - "crates/rs-inpoint/src/ingest_skew.rs"
---

# A/V-skew guard: it only reports (#369)

One measurement, `rs_rtmp_push::SkewTracker` (limit, debounce of 3 chunks, end at 80 % of the
limit), used twice:

- **Ingest** (`crates/rs-inpoint/src/ingest_skew.rs`, #354), limit 2 s: dashboard banner, gate of
  `Start Delivering`, audit rows `ingest_skew_*` and the Discord alert.
- **Every pusher on the VPS** (`RtmpPusher::evaluate_skew`), limit 4 s: audit rows
  `endpoint_av_skew_exceeded` / `endpoint_av_skew_cleared`. No alert on purpose: it reads the
  same timestamps ~120 s later with twice the limit, so it can only repeat the ingest's alert,
  once per output and often after the operator has already restarted OBS.

**No guard may drop the connection.** Until 28.12.2026 the pusher reconnected on a skew. Since #367
both tracks go through one shared origin and base, so the new connection has exactly the same
relation of sound and picture: the reconnect cuts the broadcast and repairs nothing. A drift even
looped (#359: baseline zeroed, same drift, next reconnect).

## The metric

`raw_skew_ms = video_max_ts - audio_max_ts` over each track's INPUT (chunker-stamped) PTS on a
SHARED origin. `current_skew_ms = raw_skew - baseline`, the baseline being the first chunk with
both tracks after a reset. So a constant offset from the first chunk reads ~0 (it is the
publisher's own); only a skew that CHANGES mid-stream shows. An offset the PIPELINE makes is the
job of the absolute `AvInvariantGuard`, see `.claude/rules/av-time-model.md`.

`reset_tracks()` returns the skew it was reporting. The chunker writes `IngestSkewRecovered`
(`state: "reset"`) from it, or the notifier would never alert again (`outage-notifier.md`).
