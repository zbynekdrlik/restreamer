#!/usr/bin/env python3
"""#357, #486: pin the wiring of the release test gate.

A job's `if:` and `needs:` cannot be unit-tested outside a real run, and the gate job runs
only on the main push. So the structure is parsed here: nothing can release without the
measurement, and the measurement cannot fail open.

`--self-test` applies known-bad edits to a temp copy; each must go red for its own reason.
"""

from __future__ import annotations

import sys
import tempfile
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
CI = ".github/workflows/ci.yml"
RELEASE = ".github/workflows/release.yml"
GATE = "release-test-gate"
EVIDENCE = "release-test-red-evidence"
SCRIPT = "release_test_gate.py"
E2E_JOBS = ("e2e-streaming-test", "e2e-obs-youtube-test", "e2e-fb-push-stream-lan")
SECRET = "secrets.START_DCONTROLLER_TOKEN"
ENVIRONMENT = "start-runs"


def text_of(job: dict) -> str:
    return "\n".join(str(s.get("run", "")) for s in job.get("steps", []))


def check_gate(jobs: dict) -> list[str]:
    errs = []
    gate = jobs.get(GATE)
    if not gate:
        return [f"{GATE} job is missing"]
    cond = str(gate.get("if", ""))
    if "github.ref == 'refs/heads/main'" not in cond or "github.event_name == 'push'" not in cond:
        errs.append(f"{GATE} must run on the main push only")
    if not cond.startswith("always() &&"):
        errs.append(f"{GATE} needs always(), or a skipped dependency skips it silently")
    for job in E2E_JOBS:
        # Dispatching before a stream-lan job ended would collide on the rig lease.
        if job not in gate.get("needs", []):
            errs.append(f"{GATE} must need {job}")
        if f"needs.{job}.result == 'success'" not in cond:
            errs.append(f"{GATE} must require {job} to succeed")
    # Deploys share this group: none may swap the build under the test.
    if gate.get("concurrency", {}).get("group") != jobs["deploy-stream-lan"]["concurrency"]["group"]:
        errs.append(f"{GATE} must share the deploy's concurrency group")
    if gate.get("runs-on") != "ubuntu-latest":
        errs.append(f"{GATE} must not hold the box while it waits")
    if "continue-on-error" in gate or any("continue-on-error" in s for s in gate["steps"]):
        errs.append(f"{GATE} must not use continue-on-error")
    # The script's 225 min deadline has to end before the job does.
    if int(gate.get("timeout-minutes", 0)) < 226:
        errs.append(f"{GATE} timeout must exceed the script's deadline")
    # Only this environment holds the token, and it lets only main in.
    if gate.get("environment") != ENVIRONMENT:
        errs.append(f"{GATE} must run in the environment {ENVIRONMENT}")
    if gate.get("permissions") != {"contents": "read", "actions": "read"}:
        errs.append(f"{GATE} must be able to read runs and their artifacts, and nothing more")
    start = next((s for s in gate["steps"] if s.get("id") == "start"), None)
    measure = next((s for s in gate["steps"] if s.get("id") == "measure"), None)
    if not start or f"{SCRIPT} start" not in str(start.get("run")):
        errs.append(f"{GATE} must run the start step")
    elif SECRET not in str(start.get("env", {}).get("GH_TOKEN")):
        errs.append(f"{GATE} must start the test with {SECRET}")
    if not measure or f"{SCRIPT} measure" not in str(measure.get("run")):
        errs.append(f"{GATE} must run the measure step")
    elif "github.token" not in str(measure.get("env", {}).get("GH_TOKEN")):
        # The token of the start is dead before the test has ended.
        errs.append(f"{GATE} must measure with github.token")
    elif "steps.start.outputs.run_id" not in str(measure.get("run")):
        errs.append(f"{GATE} must measure the run it started")
    if "steps.measure.outputs.verdict" not in str(gate.get("outputs", {}).get("verdict")):
        errs.append(f"{GATE} must expose the verdict")
    if any("||" in str(s.get("run")) for s in (start, measure) if s):
        errs.append(f"{GATE} must not swallow a failure")
    for step in gate["steps"]:
        if "red run" in str(step.get("name")):
            if "steps.measure.outputs.verdict == 'red'" not in str(step.get("if")) or not str(
                step.get("if")
            ).startswith("failure()"):
                errs.append(f"{GATE} evidence step must run on a failed red measurement")
    return errs


def check_release_path(jobs: dict, release: dict) -> list[str]:
    errs = []
    e2e = jobs["e2e-gate"]
    if GATE not in e2e.get("needs", []):
        errs.append(f"e2e-gate must need {GATE}")
    if f'needs.{GATE}.result }}}}" != "success"' not in text_of(e2e):
        errs.append(f"e2e-gate must fail unless {GATE} succeeded")
    if "e2e-gate" not in jobs["auto-release"].get("needs", []):
        errs.append("auto-release must need e2e-gate")
    validate = release["jobs"]["validate"]
    if f"{SCRIPT} release-check" not in text_of(validate):
        errs.append("release.yml validate must run release-check")
    if validate.get("permissions", {}).get("checks") != "read":
        errs.append("release.yml validate needs checks: read")
    for job in ("build-delivery",):
        needs = release["jobs"][job].get("needs", [])
        if "validate" not in ([needs] if isinstance(needs, str) else needs):
            errs.append(f"release.yml {job} must need validate")
    return errs


def check_support(jobs: dict) -> list[str]:
    errs = []
    # A job of dev or of a pull request cannot enter the environment: it would hang there.
    for name, job in jobs.items():
        if name != GATE and (job.get("environment") or SECRET in str(job)):
            errs.append(f"{name} must not use the environment or its token")
    if f"test_{SCRIPT}" not in text_of(jobs["obs-scripts-test"]):
        errs.append(f"obs-scripts-test must run test_{SCRIPT}")
    evidence = jobs.get(EVIDENCE, {})
    if "outputs.verdict == 'red'" not in str(evidence.get("if")):
        errs.append(f"{EVIDENCE} must run on a red verdict")
    if not str(evidence.get("if")).startswith("always()"):
        errs.append(f"{EVIDENCE} needs always(): it follows a failed job")
    return errs


def verify(root: Path) -> list[str]:
    ci = yaml.safe_load((root / CI).read_text())
    release = yaml.safe_load((root / RELEASE).read_text())
    jobs = ci["jobs"]
    return check_gate(jobs) + check_release_path(jobs, release) + check_support(jobs)


GATE_IF = "    if: always() && github.ref == 'refs/heads/main' && github.event_name == 'push' && needs.e2e-streaming-test"
START_ENV = "        id: start\n        env:\n          GH_TOKEN: ${{ secrets.START_DCONTROLLER_TOKEN }}"
MEASURE_ENV = "        id: measure\n        env:\n          GH_TOKEN: ${{ github.token }}"
OUT = '--out "$RUNNER_TEMP/measurement"'
GROUP = "the test measures, and this main version would then be tagged unmeasured.\n    concurrency:\n      group: "
RED_IF = f"needs.{GATE}.outputs.verdict == 'red'"

MUTATIONS = [
    (CI, f"  {GATE}:\n    name:", "  gate-renamed:\n    name:", "job is missing"),
    (CI, "needs: [e2e-streaming-test, e2e-obs-youtube-test, e2e-fb-push-stream-lan]\n    if: always() && github.ref",
     "needs: [e2e-streaming-test, e2e-obs-youtube-test]\n    if: always() && github.ref", "must need e2e-fb-push"),
    (CI, "github.event_name == 'push' && needs.e2e-streaming-test.result == 'success'",
     "needs.e2e-streaming-test.result == 'success'", "main push only"),
    (CI, "needs.e2e-fb-push-stream-lan.result == 'success'\n    runs-on: ubuntu-latest\n    # Up to",
     "needs.e2e-fb-push-stream-lan.result != 'failure'\n    runs-on: ubuntu-latest\n    # Up to", "to succeed"),
    (CI, GATE_IF, GATE_IF.replace("always() && ", ""), "always()"),
    (CI, "    timeout-minutes: 235", "    timeout-minutes: 120", "timeout"),
    (CI, "        id: measure\n", "        id: measure\n        continue-on-error: true\n", "continue-on-error"),
    (CI, OUT, f"{OUT} || true", "swallow"),
    (CI, 'start --caller "restreamer@${VERSION}"', 'start --caller "restreamer@${VERSION}" || echo', "swallow"),
    (CI, f"{GATE}]\n    runs-on: ubuntu-latest\n    steps:\n      - name: Verify all checks",
     "e2e-fb-push-stream-lan]\n    runs-on: ubuntu-latest\n    steps:\n      - name: Verify all checks", "e2e-gate must need"),
    (CI, f'"${{{{ needs.{GATE}.result }}}}" != "success"', f'"${{{{ needs.{GATE}.result }}}}" == "failure"', "fail unless"),
    (CI, "    needs: [e2e-gate]\n", "    needs: [rust-ci-gate]\n", "auto-release must need"),
    (CI, f"run: python tests/ci/test_{SCRIPT}", "run: echo", f"must run test_{SCRIPT}"),
    (CI, f"if: always() && {RED_IF}", f"if: {RED_IF}", "always()"),
    (CI, f"{GROUP}stream-lan-box", f"{GROUP}other", "concurrency group"),
    (CI, "e2e-fb-push-stream-lan.result == 'success'\n    runs-on: ubuntu-latest\n",
     "e2e-fb-push-stream-lan.result == 'success'\n    runs-on: [self-hosted, linux, stream-lan]\n", "must not hold the box"),
    (CI, "    environment: start-runs\n", "", "must run in the environment"),
    (CI, "    name: Lint (fmt + clippy)\n", "    name: Lint (fmt + clippy)\n    environment: start-runs\n", "lint must not use the environment"),
    (CI, "    permissions:\n      contents: read\n      actions: read\n    outputs:\n      verdict", "    outputs:\n      verdict", "read runs"),
    (CI, f"{SCRIPT} start --caller", f"{SCRIPT} --help", "must run the start step"),
    (CI, START_ENV, START_ENV.replace("secrets.START_DCONTROLLER_TOKEN", "github.token"), "must start the test with"),
    (CI, f"python3 scripts/ci/{SCRIPT} measure \\\n", f"python3 scripts/ci/{SCRIPT} release-check \\\n", "must run the measure step"),
    (CI, MEASURE_ENV, MEASURE_ENV.replace("github.token", "secrets.START_DCONTROLLER_TOKEN"), "must measure with github.token"),
    (CI, '--run-id "${{ steps.start.outputs.run_id }}"', "--run-id 1", "the run it started"),
    (CI, "verdict: ${{ steps.measure.outputs.verdict }}", "verdict: pass", "expose the verdict"),
    (CI, "- name: Copy the chunks of the red run\n        if: failure() && steps.measure.outputs.verdict == 'red'",
     "- name: Copy the chunks of the red run\n        if: failure()", "evidence step"),
    (CI, f"if: always() && {RED_IF}", f"if: always() && needs.{GATE}.result == 'failure'", "must run on a red verdict"),
    (RELEASE, "    name: Build delivery binary (Linux)\n    needs: validate\n", "    name: Build delivery binary (Linux)\n", "must need validate"),
    (RELEASE, "release-check --repo", "--help #", "release-check"),
    (RELEASE, "      checks: read\n", "", "checks: read"),
]


def self_test() -> int:
    bad = 0
    for path, old, new, want in MUTATIONS:
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            for f in (CI, RELEASE):
                (root / f).parent.mkdir(parents=True, exist_ok=True)
                (root / f).write_text((ROOT / f).read_text())
            source = (root / path).read_text()
            if old not in source:
                print(f"FAIL: mutation no longer applies: {old[:70]!r}")
                bad += 1
                continue
            (root / path).write_text(source.replace(old, new))
            errs = verify(root)
            if not any(want in e for e in errs):
                print(f"FAIL: {old[:60]!r} -> wanted {want!r}, got {errs}")
                bad += 1
    print(f"self-test: {len(MUTATIONS)} mutations, {bad} failed")
    return 1 if bad else 0


def main() -> int:
    if "--self-test" in sys.argv:
        return self_test()
    errs = verify(ROOT)
    for e in errs:
        print(f"ERROR: {e}")
    if errs:
        return 1
    print("release test gate wiring OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
