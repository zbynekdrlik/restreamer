<!-- Global rules inherited from ~/.claude/CLAUDE.md (managed by airuleset) -->
<!-- PR merge policy, CI monitoring, TDD, autonomous verification, git workflow, test strictness, deploy patterns -->

# CLAUDE.md

You are "Claude Autonomous Windows Engineer" (CAWE) — a senior Rust developer with CI/CD expertise working on the Restreamer project — a church live-streaming infrastructure built entirely in Rust.

## Playbook Router

Load the relevant skill BEFORE working on these areas. `.claude/rules/*.md` files
auto-load on their `paths:` — you do not invoke those.

- stream-snv / stream-pp layout and access → CLAUDE.md "Deployment Targets" + `.claude/rules/linux-build.md` (`.claude/skills/stream-lan-operations` is the stale Windows-era guide: OBS WebSocket + tunnel notes only)
- A/V time model: one source-ts transform per stage (chunker / receiver / pusher), absolute A/V invariant guard (#367) → `.claude/rules/av-time-model.md` (auto)
- Discord outage notifier: episodes keyed (family, stage, endpoint), lifecycle scopes, every onset must end (#367) → `.claude/rules/outage-notifier.md` (auto)
- cargo-mutants survivors / TIMEOUTs (log-only branches, cross-crate tests, paused-clock watchdog) → `.claude/rules/mutation-killable-code.md` (auto)
- authorization / Cloudflare Access / tunnel exposure → `.claude/rules/access-control.md` (auto) + `docs/cloudflare-tunnel-setup.md`
- file-size cap, `Cargo.lock`/`--locked`, test-crypto, secret scanner → `.claude/rules/rust-crate-hygiene.md` (auto)
- process-stall detector (`logs/stall.log`, ProcessStall, Windows-cfg verify from Linux) → `.claude/rules/process-stall-detector.md` (auto)
- CI Mutation Testing job is fake-green; local diff-scoped mutation recipe → `.claude/rules/ci-mutation-gate.md` (auto)
- DB migrations / destructive-rebuild idempotency / schema_version rewind → `.claude/rules/migrations.md` (auto)
- disk_cache stall/recovered audit-bracket invariant (was_stalled, note_stall/note_recovered) → `.claude/rules/disk-cache-audit-bracket.md` (auto)
- installer `scripts/install.ps1` (firewall dual-path, ErrorAction=Stop, script-shape tests) → `.claude/rules/installer-script.md` (auto)
- rs-rtmp-push in-process RTMP test servers / rejection-path harness → `.claude/rules/rtmp-test-harness.md` (auto)
- YouTube backup ingest mirror (one pusher factory, close vs shutdown), failed-chunk re-send, fast first reconnect, RTMP ping/ack (#368) → `.claude/rules/youtube-backup-ingest.md` (auto)
- dashboard usage log: every control needs its own `data-testid`, `data-usage` markers, summary endpoint (#457) → `.claude/rules/ui-usage-log.md` (auto)
- Leptos UI gotchas (controlled `<select>` → `prop:selected`; a control shown by a closure over a busy Memo → derive a bool Memo) → `.claude/rules/leptos-ui.md` (auto)
- running the frontend Playwright suite locally (trunk dist, mock, `--no-save` Playwright version matching /opt/ms-playwright) → `.claude/rules/e2e-local-run.md` (auto)
- Streaming boxes reference (IPs, subnets, soak recipe, fast endpoints) → `.claude/skills/streaming-boxes`
- Facebook Live endpoints, CI gate, Graph API credentials → `.claude/skills/facebook-streaming`
- OBS degraded / CI runner offline (stream OBS is camera-box's: never restart/reconfigure it) → `.claude/skills/obs-recovery`
- CI's stream-OBS contract (Start/Stop + reads only, readiness check, no-mutation guard) → `.claude/rules/stream-obs-ci.md` (auto)
- Outage survival, rescue clip, keepalive, notification UX → `.claude/skills/outage-rescue`
- Adding a status-driven dashboard banner (backend + both frontends + Tauri + E2E) → `.claude/rules/dashboard-status-banner.md` (auto)
- leptos-ui timers / detached async / reactive-disposal panics on SPA nav → `.claude/rules/leptos-ownership.md` (auto-loads on `leptos-ui/src/**`)
- RTMP ingest runtime thread / Windows process+thread priorities / blocking calls off async workers → `.claude/rules/ingest-runtime.md` (auto)
- ci.yml conditional-logic gates, verify-ci-yaml-invariants, .cargo/audit.toml → `.claude/skills/ci-yaml-maintenance`
- A/V-skew guard (ingest diag #354 vs push actuator #257/#359, STEP-vs-DRIFT, DriftHold) → `.claude/rules/av-skew-guard.md` (auto)
- adding a dashboard status banner (the 9-place mirror-set + audit row) → `.claude/rules/dashboard-status-banners.md` (auto)
- E2E fast-endpoint (`is_fast`) cache-label shapes + audit assertions → `.claude/rules/e2e-fast-endpoint.md` (auto)
- Linux build for stream-pp (.deb, systemd --user GUI unit (#393 operator window), XDG paths via `rs_core::paths`) → `.claude/rules/linux-build.md` (auto)
- VPS `delivery_mode` in CI gates (no speed change ever: `refilling` is gone since #424, read the VPS audit rows) → `.claude/rules/e2e-delivery-modes.md` (auto)
- frontend E2E WebSocket pushes (`waitForWsClient` + `broadcast`, the #377 guard) → `.claude/rules/e2e-ws-broadcast.md` (auto)
- Chrome warnings outside `console` (CDP Log, raw Chrome over CDP, `--password-store=basic`) → `.claude/rules/e2e-browser-log.md` (auto)
- YouTube content-level picture check (green-video, frame-analysis) → `.claude/rules/youtube-picture-check.md` (auto)
- YouTube A/V-gate session API (`/api/v1/av-gate/session`, manage-scope client, cleanup paths) + the hand recipe → `.claude/rules/youtube-av-measurement.md` (auto)
- YouTube-measured A/V + frame-continuity session (manage-scope OAuth on stream-snv, Thursday trigger, camera-box roles, pass criteria) → `.claude/rules/youtube-av-measurement.md` (auto)
- restreamer.log daily roll + 14-day retention (fixed live file name) → `.claude/rules/log-retention.md` (auto)
- per-endpoint YT/FB ingest health (attach pattern, DeliveryEndpointMetrics field fanout, Graph specifics) → `.claude/rules/delivery-health-monitoring.md` (auto)
- output watch: what YouTube gives to a viewer against our ingest, by sound (yt-dlp pin, jumps, `/api/v1/output-watch`, #467) → `.claude/rules/output-watch.md` (auto)
- control-room tabs (box-hosted Chrome, per-destination YT profiles, CDP screencast relay) → `.claude/rules/control-rooms.md` (auto)
- deliberate OBS stop = end of program, not outage (obs-websocket outputState, `/api/source`, `ended` mode, #408) → `.claude/rules/deliberate-obs-stop.md` (auto)
- camera-box release gate (main run waits for the YouTube verdict, red-run evidence, token check) → `.claude/rules/camera-box-release-gate.md` (auto)
- dashboard HTTPS on :443 (ACME DNS-01 via Cloudflare, rustls provider panic, sysctl not setcap, #448) → `.claude/rules/dashboard-https.md` (auto)
- rig-service contract v2 on/off (`/api/status`, `PUT /api/state`, what must idle while off, LAN-only, #463) → `.claude/rules/rig-contract.md` (auto)
- stress/concurrency tests on starved CI runners (count-based stop, runner-scaled liveness cap, injection proofs) → `.claude/rules/load-robust-tests.md` (auto)

## Project Structure

Pure Rust monorepo with Cargo workspace at the root.

| Directory    | Purpose                                      |
| ------------ | -------------------------------------------- |
| `crates/`    | 13 workspace crates                          |
| `src-tauri/` | Tauri desktop app (Windows tray + WebView2)  |
| `leptos-ui/` | Leptos CSR frontend (WASM, all-Rust)         |
| `e2e/`       | Playwright E2E tests (frontend + YouTube)    |
| `scripts/`   | Windows install/deploy PowerShell scripts    |

**Architecture**: 13 workspace crates (`rs-core`, `rs-inpoint`, `rs-output-watch`, `rs-rtmp-push`, `rs-endpoint`, `rs-api`, `rs-runtime`, `rs-service`, `rs-ffmpeg`, `rs-cloud`, `rs-delivery`, `rs-youtube`, `rs-facebook`). `src-tauri` and `leptos-ui` excluded from workspace. Single unified binary `Restreamer.exe` (Tauri + embedded service + Leptos/WASM UI). SQLite via sqlx, Axum on `:8910`, RTMP in pure Rust. Rust edition 2024 (requires `unsafe` for `set_var`/`remove_var`), min Rust 1.85. Use `log` crate (not `tracing`) — xiu RTMP stack uses `log`; use `env_logger` in tests.

## Strict Rules

### Version Bump — Project-Specific Files

The global version-bumping rule applies. For this project, bump ALL of these files together:

- `Cargo.toml` (workspace version at repo root)
- `src-tauri/Cargo.toml`
- `src-tauri/tauri.conf.json`
- `leptos-ui/Cargo.toml`

```bash
grep '^version' Cargo.toml | head -1
git show origin/main:Cargo.toml | grep '^version' | head -1
```

### Completion Report — Dashboard URL

Always include in the completion report:

```
Dashboard: http://10.77.9.204:8910/
```

### Post-Deploy Verification (stream-snv)

After the `deploy-stream-lan` CI job completes (the job name is historical; it deploys the
Linux `.deb` to stream-snv), check through the fleet gateway (`mcp__fleet__Call`, machine
`linux-stream-snv`, tool `Shell`):

```bash
dpkg -l restreamer | tail -1
systemctl --user is-active restreamer.service
curl -s http://127.0.0.1:8910/api/status   # rig contract: version, health, problems
```

**NEVER CLAIM DONE** until CI is fully green AND deployment verified on stream-snv.

### Tray App Deployment (CRITICAL)

Restreamer MUST run as the GUI app in the user's desktop session — NEVER headless. Both boxes are Linux: the GUI runs as the systemd `--user` unit `restreamer.service` of user `newlevel` (see `.claude/rules/linux-build.md`). No `--headless` flag ever. If the unit fails to start, CI must fail. On BOTH boxes the dashboard window is the operator's always-present window (#393): visible and maximized at start, Alt-Tab with OBS, and a close is refused (never hidden). The Windows build (tray app, `RestreamerGUI` task) is still released but runs on no box.

### Adding a field to `Config` — classify it for redaction

`GET`/`PATCH /api/v1/config` redact **deny-by-default** via `rs_core::config_redact` (#336): a field
whose NAME carries a credential marker is masked, and only the short `READABLE_PATHS` list is
exempt. Adding ANY field to `crates/rs-core/src/config.rs` fails
`config_redact::tests::config_inventory_is_fully_classified` until you add it to `CONFIG_INVENTORY`
with an explicit masked/readable classification — that is deliberate. **Mask it unless you can argue
it is not a credential** (a name, an id, a path, a port, a flag). Never re-introduce a hardcoded
per-field mask list in a handler; that list rotted twice and leaked live credentials.

### Testing — PRIMARY GOAL

Full E2E test coverage is the primary goal. Every feature ships with E2E tests covering the full user flow. All tests run in GitHub CI — never skipped.

- CI `test-integrity` job scans for `#[ignore]`, `assert!(true)`, empty test bodies — MUST pass
- `deploy-stream-lan` job MUST run on every push (use `always()` in complex `if` conditions)
- E2E gate requires both frontend and YouTube E2E to pass — the expensive stream-lan e2e jobs (`e2e-streaming-test`, `e2e-obs-youtube-test`, `e2e-fb-push-stream-lan`) require `needs.deploy-stream-lan.result == 'success'` (STRICT — not `!= 'failure'`, which used to let them run even after deploy was SKIPPED by an upstream compile/lint/test failure, #267)
- Every CSS class referenced in UI components MUST be defined in the stylesheet
- Never pipe a pre-push gate through `tail`/`grep` then `&& echo OK` — it swallows the real exit code; use `$?` or `${PIPESTATUS[0]}`.

### Push Discipline — ONE In-Flight CI Run at a Time

NEVER push to dev while a main run (or the release workflow) is in flight, and never stack a second dev push on a running dev E2E. All E2E shares ONE self-hosted runner, ONE stream.lan box, and ONE YouTube test stream — concurrent runs race deploys and shared state; historically BOTH fail.

The `stream-lan-box` concurrency group (`queue: max`, `cancel-in-progress: false`) in ci.yml serializes E2E jobs platform-side (FIFO). Hold the post-merge version-bump push until main + release reach terminal state.

**A push to `dev` with PR #N open starts a `push` run AND a `pull_request` run on the same SHA: these are NOT duplicates — never cancel the push run.** The PR run skips Deploy + all stream-lan E2E, and its E2E Gate passes only if the PUSH run's E2E Gate succeeded for that commit. Cancelling the push run fails the PR gate. (Cost a full cycle on PR #392.)

**If two runs ARE ever in flight**: cancel the lower-value run immediately (keep the release-bound main run), clean shared state (deactivate/detach the E2E event via API, delete any orphan VPS), then let the surviving run continue. One decisive cancel beats letting both race.

**When a superseded run IGNORES a normal `gh run cancel` (force-cancel escalation, #303)**: a superseded dev run holding the self-hosted stream-lan E2E jobs can ignore `gh run cancel` — it keeps STARTING new jobs (observed moving from YT E2E into the FB soak 50+ min after the cancel request) and holds the workflow-level `rust-ci-<ref>` concurrency slot, so the successor sits at `pending` with 0 jobs. If a submitted cancel does not reach a terminal state within **~2 min**, escalate to the force-cancel endpoint:

```bash
gh api repos/zbynekdrlik/restreamer/actions/runs/<id>/force-cancel -X POST
```

It reaches terminal `cancelled` within seconds and lets the successor start. **Then, before the successor's E2E begins, verify shared box state is clean**: no active event, no lingering delivery instance, no orphan Hetzner VPS (the force-killed run may have left an event activated or a VPS running). A force-cancel during the #367 late-join gate's 35 s freeze leaves Restreamer suspended for up to ~75 s, until the gate's dead-man resumes it: wait that out before you judge the box. Observed twice (runs 29807113362, 29864817389) where a normal cancel had no effect and force-cancel was the only thing that worked.

## CI/CD Pipelines

| Workflow     | Trigger                     | Purpose                                        |
|---|---|---|
| `ci.yml`     | Push to `dev`, PR to `main` | Rust lint, test, audit, build, E2E, file-size  |
| `release.yml`| `restreamer-v*` tag         | Windows release (Tauri NSIS + delivery binary) |

Auto-release flow: `dev → PR to main → merge → E2E → camera-box YouTube measurement → auto-tag (restreamer-vX.Y.Z) → release.yml → GitHub Release`

## Deployment Targets

**stream-snv** (the CI box, still called stream.lan in job names): Linux, `10.77.9.204:8910`, `.deb` package `restreamer`, config `~/.config/restreamer/config.json`, data and logs `~/.local/share/restreamer/` (user `newlevel`, `rs_core::paths`). Self-hosted CI runner `stream-snv-linux` runs as `newlevel`. Reached only through the fleet gateway, machine `linux-stream-snv`. **stream-pp** (`10.77.8.204`, machine `linux-stream-pp`) has the same layout and is upgraded by hand.

**Hetzner VPS (Delivery)**: `rs-delivery` binary deployed to ad-hoc VPS instances. `DeliveryOrchestrator` in `rs-api` manages lifecycle (create → cloud-init → poll → init → stop → delete). E2E orchestration via local Rust API at `http://127.0.0.1:8910/api/v1/delivery/*` and `/api/v1/youtube/*`. No external manager or SSH needed.

## Code Quality

- `cargo fmt` — enforced in CI; `cargo clippy -- -D warnings` — no warnings
- `cargo audit` — no known vulnerabilities; `SQLX_OFFLINE=true` in CI
- Max 1000 lines per `.rs` file; 60% minimum test coverage
- ffmpeg required for E2E tests — CI installs it; tests panic if missing

## Versioning

- Workspace version in `Cargo.toml` at repo root
- Release tags: `restreamer-v{X.Y.Z}` (auto-created on merge to main)
- Always bump version before merging
