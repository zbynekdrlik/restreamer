---
paths:
  - ".github/workflows/*.yml"
  - "scripts/ci/release_test_gate.py"
  - "scripts/ci/verify_release_test_gate.py"
  - "tests/ci/test_release_test_gate.py"
---

# Release test gate (#357, #486)

Every main run waits for the release test of the rig, which measures what YouTube recorded. A red
YouTube part blocks the release. Since #486 (1.1.0) dcontroller runs the test; before that it was
camera-box's `full-path-e2e.yml`. Contract: dcontroller's `rig/README.md`, "The release test" and
"For a release of another project".

- **Job `release-test-gate`** (hosted, main push only, needed by `e2e-gate`) runs after all three
  stream-lan jobs, because the test takes the rig lease itself. The test takes about 50 min with
  YouTube, and holds the rig for the first 30 of them. It waits up to 120 min for a free rig, and
  starts nothing while an event runs at SNV or begins within 125 min.
- **The gate sits in the `stream-lan-box` concurrency group** on a hosted runner. A dev deploy
  during the wait would be the build under test, and main would be tagged unmeasured. The report
  carries no Restreamer version, so this group is the only binding of verdict to build. Not
  covered: a deploy by hand during the wait, and a rerun of the failed job after another version
  was deployed. In that case rerun ALL jobs of the main run, so that its own build is on the box.
- **`scripts/ci/release_test_gate.py`**: `start`, `measure`, `release-check`. Only the report's
  steps `YouTube` (the broadcast went out) and `video` (YouTube's video against what was sent)
  decide. One that failed is `red`, one that is missing is `unknown`, both block. The run's own
  colour also covers cameras, Dante and the hall, and their fault does not block us.
- **"A camera fault never blocks" holds only once YouTube was measured.** A test that ends before
  it (a camera that is not ready, the painter on cam2, a held rig) has no such steps: `unknown`.
  The gate prints that step's own reason. Rerun the job once the cause is gone; dcontroller owns
  the test, mediabox the cameras and OBS.
- **`red` on the step `YouTube` is not always ours:** foreign sound in the program, a cut on the
  strih or a graphic over the picture ends the test under that name too. Read its line before you
  look at our egress; the kept chunks may then be those of an earlier delivery.
- **The token of the start** is `START_DCONTROLLER_TOKEN` in the environment `start-runs`, which
  lets only `main` in. airuleset's controller renews it every 30 min and it lives for an hour, so
  it serves the first step alone; the run and its artifact are read with `github.token` (the job
  has `actions: read`). A refused start (401: the controller stood still) is repeated by a rerun
  of the job. Nothing on `dev` can prove the token, and a dev or pull request job that names the
  environment would fail: the wiring check forbids it.
- **A start is never repeated by the script:** an answer that got lost may have started a test,
  and a second one takes the rig again.
- **A red verdict** keeps the evidence, because the next delivery of E2E-Test wipes the S3 prefix:
  artifact `release-test-red-chunks` (chunks + report, from the gate job) and
  `release-test-red-delivery-log` (job `release-test-red-evidence`, on the box).
- **`release.yml` `validate`** runs `release-check`: E2E Gate and the release test must be green on
  the tagged commit, also for a manual dispatch or a hand-pushed tag. It finds them by the job
  names, so a renamed job has to be renamed in `RELEASE_CHECKS` too.
- **Wiring** is pinned by `verify_release_test_gate.py` (test-integrity, with `--self-test`). It
  holds the steps `start`, `measure` and `release-check` word for word: change both together. The
  script is tested by `tests/ci/test_release_test_gate.py` with a fake `gh` (obs-scripts-test).
- **Read a finished run by hand:** `python3 scripts/ci/release_test_gate.py measure --run-id <id>
  --caller <project>@<version> --out <new dir>`. The caller is the one in the run's title.
