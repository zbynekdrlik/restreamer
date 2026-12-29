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

from release_test_gate import RELEASE_CHECKS

ROOT = Path(__file__).resolve().parents[2]
CI = ".github/workflows/ci.yml"
RELEASE = ".github/workflows/release.yml"
GATE = "release-test-gate"
EVIDENCE = "release-test-red-evidence"
SCRIPT = "release_test_gate.py"
E2E_JOBS = ("e2e-streaming-test", "e2e-obs-youtube-test", "e2e-fb-push-stream-lan")
TOKEN_NAME = "START_DCONTROLLER_TOKEN"
ENVIRONMENT = "start-runs"
# Whole, not by their parts: an `if:`, a `shell:`, a pipe or a `;` more, and the step stays
# green without a pass.
STEPS = {
    "start": {
        "name": "Start the release test",
        "id": "start",
        "env": {"GH_TOKEN": "${{ secrets.%s }}" % TOKEN_NAME},
        "run": """VERSION=$(grep '^version' Cargo.toml | head -1 | cut -d'"' -f2)
echo "CALLER=restreamer@${VERSION}" >> "$GITHUB_ENV"
python3 scripts/ci/release_test_gate.py start --caller "restreamer@${VERSION}"
""",
    },
    "measure": {
        "name": "Measure this version on YouTube",
        "id": "measure",
        # The token of the start is dead before the test has ended.
        "env": {"GH_TOKEN": "${{ github.token }}"},
        "run": """python3 scripts/ci/release_test_gate.py measure \\
  --run-id "${{ steps.start.outputs.run_id }}" \\
  --caller "$CALLER" \\
  --out "$RUNNER_TEMP/measurement"
""",
    },
}
RELEASE_STEP = {
    "name": "Require the green gates on this commit",
    "env": {"GH_TOKEN": "${{ github.token }}"},
    "run": 'python3 scripts/ci/release_test_gate.py release-check --repo "$GITHUB_REPOSITORY" --sha "$(git rev-parse HEAD)"',
}
MAIN_PUSH = "github.ref == 'refs/heads/main' && github.event_name == 'push'"
GATE_IF = f"always() && {MAIN_PUSH} && " + " && ".join(f"needs.{j}.result == 'success'" for j in E2E_JOBS)
RELEASE_IF = f"always() && {MAIN_PUSH} && needs.e2e-gate.result == 'success'"
E2E_GATE_TEST = f"""
  if [[ "${{{{ github.ref }}}}" == "refs/heads/main" && "${{{{ github.event_name }}}}" == "push" && "${{{{ needs.{GATE}.result }}}}" != "success" ]]; then
    echo "FAIL: the release test with YouTube did not succeed (result: ${{{{ needs.{GATE}.result }}}})"
    exit 1
  fi
"""


def text_of(job: dict) -> str:
    return "\n".join(str(s.get("run", "")) for s in job.get("steps", []))


def check_gate(jobs: dict) -> list[str]:
    errs = []
    gate = jobs.get(GATE)
    if not gate:
        return [f"{GATE} job is missing"]
    # always(): or a skipped dependency skips it silently. All three jobs done and green: a
    # test that starts earlier collides with them on the rig lease.
    if gate.get("if") != GATE_IF:
        errs.append(f"{GATE} must run on every main push after the three E2E jobs passed, and only then")
    for job in E2E_JOBS:
        if job not in gate.get("needs", []):
            errs.append(f"{GATE} must need {job}")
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
    for name, want in STEPS.items():
        if [s for s in gate["steps"] if s.get("id") == name] != [want]:
            errs.append(f"{GATE} must run the {name} step as it is pinned here")
    if "steps.measure.outputs.verdict" not in str(gate.get("outputs", {}).get("verdict")):
        errs.append(f"{GATE} must expose the verdict")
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
    if E2E_GATE_TEST not in text_of(e2e):
        errs.append(f"e2e-gate must fail unless {GATE} succeeded")
    if "e2e-gate" not in jobs["auto-release"].get("needs", []) or jobs["auto-release"].get("if") != RELEASE_IF:
        errs.append("auto-release must need a green e2e-gate")
    # release-check looks for the two by their names.
    if (e2e.get("name"), jobs.get(GATE, {}).get("name")) != RELEASE_CHECKS:
        errs.append(f"e2e-gate and {GATE} must be named as in RELEASE_CHECKS")
    validate = release["jobs"]["validate"]
    if RELEASE_STEP not in validate["steps"]:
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
    # A job of dev or of a pull request cannot enter the environment: it would fail there.
    for name, job in jobs.items():
        if name != GATE and (job.get("environment") or TOKEN_NAME in str(job)):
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


IF = "    if: always() && github.ref == 'refs/heads/main' && github.event_name == 'push' && needs."
START_ENV = "        id: start\n        env:\n          GH_TOKEN: ${{ secrets.%s }}" % TOKEN_NAME
MEASURE = "        id: measure\n"
MEASURE_ENV = f"{MEASURE}        env:\n          GH_TOKEN: ${{{{ github.token }}}}"
OUT = '--out "$RUNNER_TEMP/measurement"\n'
START_CALL = 'start --caller "restreamer@${VERSION}"'
GROUP = "the test measures, and this main version would then be tagged unmeasured.\n    concurrency:\n      group: "
RED_IF = f"needs.{GATE}.outputs.verdict == 'red'"
E2E_RESULT = f'&& "${{{{ needs.{GATE}.result }}}}" != "success"'
RELEASE_CALL = '--sha "$(git rev-parse HEAD)"\n'

MUTATIONS = [
    (CI, f"  {GATE}:\n    name:", "  gate-renamed:\n    name:", "job is missing"),
    (CI, "needs: [e2e-streaming-test, e2e-obs-youtube-test, e2e-fb-push-stream-lan]\n    if: always() && github.ref",
     "needs: [e2e-streaming-test, e2e-obs-youtube-test]\n    if: always() && github.ref", "must need e2e-fb-push"),
    (CI, f"{IF}e2e-streaming", f"{IF}e2e-streaming".replace("github.event_name == 'push' && ", ""), "on every main push"),
    (CI, f"{IF}e2e-streaming", f"{IF}e2e-streaming".replace("always() && ", ""), "on every main push"),
    (CI, "needs.e2e-fb-push-stream-lan.result == 'success'\n    runs-on: ubuntu-latest\n    # Up to",
     "needs.e2e-fb-push-stream-lan.result != 'failure'\n    runs-on: ubuntu-latest\n    # Up to", "on every main push"),
    (CI, "    timeout-minutes: 235", "    timeout-minutes: 120", "timeout"),
    (CI, MEASURE, f"{MEASURE}        continue-on-error: true\n", "continue-on-error"),
    (CI, MEASURE, f"{MEASURE}        if: false\n", "the measure step"),
    (CI, MEASURE, f"{MEASURE}        shell: sh\n", "the measure step"),
    (CI, OUT, OUT.replace("\n", " | tee log\n"), "the measure step"),
    (CI, OUT, OUT.replace("\n", " || true\n"), "the measure step"),
    (CI, OUT, OUT.replace("\n", "; echo done\n"), "the measure step"),
    (CI, MEASURE_ENV, MEASURE_ENV.replace("github.token", f"secrets.{TOKEN_NAME}"), "the measure step"),
    (CI, '--run-id "${{ steps.start.outputs.run_id }}"', "--run-id 1", "the measure step"),
    (CI, START_CALL, f"{START_CALL} || echo", "the start step"),
    (CI, START_ENV, START_ENV.replace(f"secrets.{TOKEN_NAME}", "github.token"), "the start step"),
    (CI, f"{GATE}]\n    runs-on: ubuntu-latest\n    steps:\n      - name: Verify all checks",
     "e2e-fb-push-stream-lan]\n    runs-on: ubuntu-latest\n    steps:\n      - name: Verify all checks", "e2e-gate must need"),
    (CI, E2E_RESULT, E2E_RESULT.replace('!= "success"', '== "failure"'), "fail unless"),
    (CI, f'"refs/heads/main" && "${{{{ github.event_name }}}}" == "push" {E2E_RESULT}',
     f'"refs/heads/master" && "${{{{ github.event_name }}}}" == "push" {E2E_RESULT}', "fail unless"),
    (CI, "    needs: [e2e-gate]\n", "    needs: [rust-ci-gate]\n", "auto-release must need"),
    (CI, f"{IF}e2e-gate.result == 'success'\n", f"{IF[:-10]}\n", "auto-release must need"),
    (CI, f"  {GATE}:\n    name: Release test", f"  {GATE}:\n    name: The release test", "RELEASE_CHECKS"),
    (CI, f"run: python tests/ci/test_{SCRIPT}", "run: echo", f"must run test_{SCRIPT}"),
    (CI, f"if: always() && {RED_IF}", f"if: {RED_IF}", "always()"),
    (CI, f"{GROUP}stream-lan-box", f"{GROUP}other", "concurrency group"),
    (CI, "e2e-fb-push-stream-lan.result == 'success'\n    runs-on: ubuntu-latest\n",
     "e2e-fb-push-stream-lan.result == 'success'\n    runs-on: [self-hosted, linux, stream-lan]\n", "must not hold the box"),
    (CI, "    environment: start-runs\n", "", "must run in the environment"),
    (CI, "    name: Lint (fmt + clippy)\n", "    name: Lint (fmt + clippy)\n    environment: start-runs\n", "lint must not use the environment"),
    (CI, "    permissions:\n      contents: read\n      actions: read\n    outputs:\n      verdict", "    outputs:\n      verdict", "read runs"),
    (CI, "verdict: ${{ steps.measure.outputs.verdict }}", "verdict: pass", "expose the verdict"),
    (CI, "- name: Copy the chunks of the red run\n        if: failure() && steps.measure.outputs.verdict == 'red'",
     "- name: Copy the chunks of the red run\n        if: failure()", "evidence step"),
    (CI, f"if: always() && {RED_IF}", f"if: always() && needs.{GATE}.result == 'failure'", "must run on a red verdict"),
    (RELEASE, "    name: Build delivery binary (Linux)\n    needs: validate\n", "    name: Build delivery binary (Linux)\n", "must need validate"),
    (RELEASE, "release-check --repo", "--help #", "release-check"),
    (RELEASE, RELEASE_CALL, RELEASE_CALL.replace("\n", " || true\n"), "release-check"),
    (RELEASE, "      - name: Require the green gates on this commit\n",
     "      - name: Require the green gates on this commit\n        if: github.event_name == 'push'\n", "release-check"),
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
