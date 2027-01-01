# Restreamer

Restreamer sends a church's live services to YouTube and Facebook. OBS streams to Restreamer on the streaming computer; Restreamer cuts the stream into chunks, uploads them to object storage, and a server rented at Hetzner for each event (`rs-delivery`) sends them on. That way a short internet outage in the building does not stop the broadcast. Volunteers operate it from the dashboard during a service, so it must keep running and must explain itself.

It is one Rust workspace: `crates/` (13 crates), `src-tauri/` (the desktop app) and `leptos-ui/` (the web interface). The last two are outside the workspace. One program, `Restreamer`, holds the service, the API on port 8910 and the interface.

## Machines

| Box | Address | Role |
|---|---|---|
| stream.lan (stream-snv) | 10.77.9.24 | production streaming computer, CI runner and E2E box |
| stream-pp | 10.76.8.204 | second streaming computer |

- stream.lan moved from 10.77.9.204 to 10.77.9.24 on 21.12.2026; the old address works only for a transition, so use the name.
- Both run Ubuntu since autumn 2026 and get Restreamer as a `.deb`. The Windows version is still built and released.
- Reach them through the `fleet` gateway (`linux-stream-snv`, `linux-stream-pp`) or `remoteos-call`; ssh only when that is down (owner, 24.10.2026).
- On Linux the config is `~/.config/restreamer/config.json`; database, chunks and logs are in `~/.local/share/restreamer`.

## Limits that hold for every change

- **OBS on both boxes belongs to camera-box**, the project called `mediabox` since 29.12.2026 (repo `zbynekdrlik/mediabox`, peer name `mediabox`; older texts keep the old word). Restreamer may start and stop streaming and read the state, nothing else (owner, 30.8.2026). Report OBS problems to camera-box.
- **The dashboard window is always there for the operator:** a normal window in the user's session, maximised, never closed or hidden. On Linux it is the user unit `restreamer`, on Windows the scheduled task `RestreamerGUI`. Never run production with `--headless`.
- **The API is reachable from the internet through a tunnel**, so a request from `127.0.0.1` is not proof of a local caller. `crates/rs-api/src/access.rs` guards every route; do not add your own check.
- **Every new `Config` field needs an entry in `CONFIG_INVENTORY`**, masked unless it clearly is no credential; a test fails without it. Credentials have leaked through the config API before.
- The log library is `log`, not `tracing`, because the RTMP stack uses it.
- No `.rs` file over 1000 lines; CI checks it late.
- Every CSS class used in the interface must be defined in the stylesheet.

## Build and test

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
SQLX_OFFLINE=true cargo test --workspace --locked
wc -l crates/*/src/*.rs | sort -rn | head -5
cd leptos-ui && trunk build --release
```

Every feature has a test of the whole user flow in `e2e/`. The E2E tests need ffmpeg. CI fails on `#[ignore]`, empty tests and coverage under 55 %.

## Version

Bump these four together: `Cargo.toml`, `src-tauri/Cargo.toml`, `src-tauri/tauri.conf.json`, `leptos-ui/Cargo.toml`.

## Push and CI

One push to `dev` or `main` runs the whole pipeline: about two hours, with a deploy to stream.lan and real broadcasts to YouTube and Facebook. All of it shares one runner, one box and one test channel.

- **Only one run at a time.** Do not push to `dev` while a run of `dev`, `main` or a release is going, also not a change of documents only; put those into the ticket's own push. Hold the version bump after a merge until `main` and the release are finished.
- **With an open pull request, a push starts two runs of the same commit, and both are needed.** The pull request run skips the deploy and the E2E tests and passes only when the push run passed. Never cancel the push run as a duplicate.
- If two runs do collide, cancel the less important one, keep the release run, and clean up: end the E2E event, delete a leftover Hetzner server.
- A run that ignores `gh run cancel` for two minutes: `gh api repos/zbynekdrlik/restreamer/actions/runs/<id>/force-cancel -X POST`. This skips the clean-up steps, so before the next E2E check that no event is active and no server is left. Restreamer itself may stay frozen for up to 75 seconds.

After the merge to `main` come the E2E tests, the release test of the rig at dcontroller, the tag `restreamer-vX.Y.Z` and the release.

## Deploy

The CI job `deploy-stream-lan` installs the build on stream.lan. It worked when the dashboard http://stream.lan:8910/ shows the new version, `curl http://127.0.0.1:8910/api/v1/status` on the box answers, and the changed feature works there. Put the dashboard address into the completion report.

## Playbook router

Skills, open them yourself:

- Operating stream.lan, API and OBS details → `.claude/skills/stream-lan-operations.md`
- Both boxes, soak test, storage → `.claude/skills/streaming-boxes/SKILL.md`
  Both were written for the old Windows box; where they differ, this file and `.claude/rules/linux-build.md` are right.
- OBS trouble, CI runner offline → `.claude/skills/obs-recovery/SKILL.md`
- Surviving an outage, rescue clip → `.claude/skills/outage-rescue/SKILL.md`
- Facebook → `.claude/skills/facebook-streaming/SKILL.md`
- Changing `ci.yml` → `.claude/skills/ci-yaml-maintenance/SKILL.md`

Rules in `.claude/rules/`, loaded with matching files:

- Ingest and time: streamer-client.md, av-time-model.md, av-skew-guard.md, ingest-runtime.md, process-stall-detector.md, rtmp-test-harness.md
- Delivery: hetzner-delivery-vps.md, chunk-direct.md, push-death-survival.md, delivery-health-monitoring.md, output-watch.md, disk-cache-audit-bracket.md, deliberate-obs-stop.md, outage-notifier.md
- Dashboard: leptos-ui.md, leptos-ownership.md, dashboard-status-banner.md, dashboard-status-banners.md, control-rooms.md, ui-usage-log.md
- Access, HTTPS, config masking: access-control.md, dashboard-https.md
- Installation: linux-build.md, installer-script.md, log-retention.md, migrations.md
- CI: stream-obs-ci.md, release-test-gate.md, ci-mutation-gate.md, rig-contract.md
- E2E: e2e-local-run.md, e2e-browser-log.md, e2e-ws-broadcast.md, e2e-fast-endpoint.md, e2e-delivery-modes.md, youtube-av-measurement.md, youtube-picture-check.md
- Rust code and tests: rust-crate-hygiene.md, mutation-killable-code.md, load-robust-tests.md
- Older CLAUDE.md text: `.claude/rules-reference/claude-md-2026-12.md`
