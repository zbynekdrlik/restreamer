---
paths:
  - ".github/workflows/*.yml"
  - "scripts/ci/camera_box_gate.py"
  - "scripts/ci/verify_camera_box_gate.py"
  - "tests/ci/test_camera_box_gate.py"
---

# Camera-box release gate (#357)

Every main run waits for camera-box's full-path measurement of what YouTube recorded. A red
YouTube leg blocks the release. Contract: camera-box issue 1404, `measure=true` dispatch.

- **Job `camera-box-release-gate`** (hosted, main push only, needed by `e2e-gate`) runs after all
  three stream-lan jobs, because camera-box takes the rig lease itself. It adds ~50-65 min to a
  main run, up to 225 min when camera-box's hardware queue is busy.
- **The gate sits in the `stream-lan-box` concurrency group** on a hosted runner. A dev deploy
  during the wait would be the build camera-box measures, and main would be tagged unmeasured.
  The verdict carries no Restreamer version, so this group is the only binding of verdict to
  build; a deploy by hand during the wait is not covered.
- **`scripts/ci/camera_box_gate.py`**: `measure`, `token-check`, `release-check`. Only
  `.youtube_leg.pass is True` passes. `.overall_pass` also covers cameras, and a camera fault does
  not block us. A missing or malformed verdict, a cancelled run, an expired token and a run with
  another caller all fail.
- **The verdict file is `verdict-<harness id>.json`**, not the GitHub run id. There must be exactly
  one at the artifact's top level.
- **The dispatch returns no run id.** The newest workflow_dispatch run not listed before is the
  candidate, and `E2E_CALLER: restreamer@<version>` in its log proves it is ours.
- **A second dispatch on camera-box `main` cancels the first** (their workflow concurrency): the
  gate then fails as `unknown`. So does a newer pending job on their `loopback-e2e-hardware` group.
  Rerun the job once; two of the same failure are real.
- **"A camera fault never blocks" holds only once a verdict exists.** A camera-box failure before
  it (a box off `origin/main`, the version-integrity gate, no `recording-verdict.exe` for its
  commit) leaves no verdict file, which is `unknown` and blocks the release. One such failure is
  camera-box's venue-network preflight (`NETCFG-RULES-FAIL`, e.g. a new VLAN on the SNV switches,
  0.29.66): the baseline lives on camera-box `main`, so a rerun fails the same way until camera-box
  re-captures it and releases. Ask camera-box, wait for "rig ready for measurement", then rerun
  only the failed jobs of the main run (the tag follows on green). It recurs (0.29.66, 0.29.69):
  a baseline re-captured on camera-box `dev` does not help until their release reaches `main`.
  Another is their disk preflight (`insufficient disk for a 300s run`, 0.29.69): dev1 filled by
  another project's build, transient. Before any rerun, read the camera-box run's
  `--log-failed` for the cause, so you know if it is transient (rerun once it clears) or waits
  for their release.
- **A session-video red after a camera-box deploy is theirs, not ours.** camera-box's
  session-video check needs the whole strih OBS session to be loss-free. A camera-box deploy or
  camera restart inside that session reddens every later run until strih OBS restarts
  (0.29.69, camera-box#1534). Before blaming our egress, read the VPS log of that run: on
  stream.lan (Linux `stream-snv`, reach it via `mcp__fleet__Call machine=linux-stream-snv`) it
  is in `~/.local/share/restreamer/restreamer.db`, table `delivery_logs` (`sqlite3 -readonly`,
  strip ANSI with `sed -E 's/\x1b\[[0-9;]*m//g'` before grepping " WARN "). Clean
  `rs_rtmp_push` "chunk done" lines (no reconnect, `reanchor=0`, small `av_skew_ms`) mean the
  fault is not in our egress. Then ask camera-box for a fresh OBS session plus its 60 s
  settle, and rerun only the failed jobs.
- **A red verdict** keeps the evidence, because the next delivery of E2E-Test wipes the S3 prefix:
  artifact `camera-box-red-chunks` (chunks + verdict, from the gate job) and
  `camera-box-red-delivery-log` (job `camera-box-red-evidence`, on the box).
- **`camera-box-token-check`** runs on every CI run. It POSTs a dispatch for a ref that does not
  exist: 422 "No ref found" = may dispatch, nothing started; 401/403 = token lost. The secret is
  readable only by CI, so this is how its write access gets proved.
- **`release.yml` `validate`** runs `release-check`: E2E Gate and the measurement must be green on
  the tagged commit, also for a manual dispatch or a hand-pushed tag. Releases of commits older
  than the gate fail it.
- **Wiring** is pinned by `verify_camera_box_gate.py` (test-integrity, with `--self-test`); the
  script is tested by `tests/ci/test_camera_box_gate.py` with a fake `gh` (obs-scripts-test).
- **Attach by hand** to a run: `python3 scripts/ci/camera_box_gate.py measure --run-id <id>
  --caller restreamer@<version> --out <new dir>`.

## Measuring from another camera-box ref

`camera_box_gate.py` dispatches camera-box's workflow on `CAMERA_BOX_REF`. The value comes from the repo variable
`vars.CAMERA_BOX_REF` and defaults to `main`. Change it only when camera-box asks.

- **Example (11.12.2026):** camera-box's dev pinned intercom 1.9.57, which the rig ran. Its main still pinned 1.9.54,
  so the pin gate failed. camera-box also does not release main the night before an event.
- **How:** `gh variable set CAMERA_BOX_REF --body dev`. Rerun only the measurement and E2E Gate jobs.
- **Afterwards:** set it back with `gh variable delete CAMERA_BOX_REF` once camera-box releases main.
