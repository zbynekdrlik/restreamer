---
paths:
  - "crates/rs-api/src/streamer*.rs"
  - "crates/rs-api/src/broadcast_app*.rs"
  - "crates/rs-core/src/broadcast.rs"
  - "leptos-ui/src/broadcast_app.rs"
  - "e2e/broadcast-app.spec.ts"
---

# The program from streamer in place of OBS (#488)

streamer is our own application (`zbynekdrlik/streamer`, API v1 in its `docs/API.md`). Which
of the two sends the program says `broadcast.app` in the config of the house; the default is OBS.
What is missing in its API becomes a ticket there.

- **A wanted end is `broadcast.on: false` with a `by`.** Without `by` nobody has asked, or
  streamer lost its memory (alert `forgotten`): no end, or a live service would be cut. An outage
  is `on: true` with another state than `live`.
- **Its end needs no disconnect at the same time**, unlike a stop of OBS (`source_end.rs`,
  `Inputs::wanted`): a person may end it minutes into an outage, or while restreamer is away. It
  is refused only when it is older than the publisher that dropped, or than the delivery. Asked
  for again before the publisher is back, the stored end is cleared and the server is told
  `{"ended_at_chunk_id": null}` until it takes it: a gap is an outage again.
- **Names decide what streamer allows.** `restreamer-page` (a press on our page) must stand among
  the people in streamer's settings (`--people`), everything else goes on as `restreamer-ci`, a
  tool: it begins and ends a broadcast only with TEST on the air.
- **Its recording is not judged** in `GET /api/status`: it runs only while PRO is on the air, and
  streamer reports a failed one to dcontroller itself.
- **Try a change against its simulator**, one of your own, because the shared one on dev1 has
  other people: `streamer-sim --listen 127.0.0.1:28785 --people companion,page,restreamer-page`,
  and `restreamer-service <config.json>` with `RESTREAMER_DATA_DIR`, `RESTREAMER_API_PORT`,
  `RESTREAMER_API_BIND`, `RESTREAMER_RTMP_PORT` of its own and `dist/` as `www` beside the
  program. `PUT /sim/restreamer {"works": false}` makes an outage.
- **Our CI speaks only to OBS** (`scripts/ci/obs-*.ps1`, `program-audio-guard.ps1`,
  `verify_no_obs_mutation.py`). It must learn streamer before stream.lan gets it.
