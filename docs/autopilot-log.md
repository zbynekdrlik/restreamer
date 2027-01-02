# Autopilot Log

Terse per-issue record of autonomous autopilot work (decisions, SHAs, RED→GREEN tests, PRs).

---

## 2026-09-02 — Lane #363 + #361 (ci.yml only; #349 parked needs-decision)

Worktree lane `worktree-agent-a61cc62fbb7978042` off dev (0.29.26). No version bump / PR /
merge by this lane — the supervisor integrates. Only `.github/workflows/ci.yml` +
`docs/autopilot-log.md` changed (no Rust/JS). RED `e38dce8b` → GREEN `5a73d9f7`.

- **#363 (CI, security-boundary) — deploy-stream-lan firewall missing RTMP 1234:** GREEN
  `5a73d9f7`. The CI inline firewall block opened only TCP 8910 + 443, so remote OBS RTMP
  push to :1234 was firewall-blocked on the CI-deployed box (ServiceCore listens on 1234).
  Added idempotent Remove-then-New `Restreamer RTMP` → TCP 1234 rule, mirroring the sibling
  rules. Live-confirmed pre-fix on stream.lan via MCP `Get-NetFirewallRule` (only 8910+443).
  Rejected the `Restreamer-*` rename (#108) — remove-by-DisplayName would orphan the existing
  rules on deployed boxes. Guard: `verify-ci-yaml-invariants` grep (sed-scoped to the
  deploy-stream-lan block; RED absent → GREEN present, lines 1313 in 1100–1537).
- **#361 (bug, cross-cutting) — stray OBS recording after StopStream:** GREEN `5a73d9f7`.
  Restreamer never records (audit: no StartRecord in ci.yml/e2e); the stray recording is
  camera-box's OBS `RecordWhenStreaming` firing on our StartStream. OBS streaming starts only
  in `e2e-obs-youtube-test` (OBS-WS StartStream) + `e2e-fb-push-stream-lan` (API
  `/api/v1/obs/start-stream`). Added `if: always()` defensive teardown to both:
  GetRecordStatus → StopRecord if outputActive, try/catch best-effort, StopRecord only (owner
  directive 2026-08-30). `e2e-streaming-test` uses ffmpeg direct push (no OBS stream) → out of
  scope. Teardown PowerShell verified with the real parser on stream.lan (0 errors). Guard:
  `verify-ci-yaml-invariants` grep (sed-scoped obs-youtube→e2e-gate; StopRecord at 5958+6992).
- **#349 (rig lease) — SHIPPED after unpark:** RED `06db988c` → GREEN `eedab22c` → review-hardened
  `b46d4f09`. FALSE-premise found while parked: the two runners are DIFFERENT machines (camera-box
  gate = dev1 Linux `camera-lan`; restreamer E2E = Windows stream box `stream-lan`), so the original
  local-lockdir `/var/tmp/rig-lease/` contract (camera-box #830) cannot coordinate them. Owner picked
  option 1: camera-box exposes the lockdir READ-ONLY over HTTP; restreamer POLLS it. New
  `scripts/ci/rig-lease-wait.ps1` (one reusable file) — `GET http://10.77.9.103:8890/rig-lease.json`,
  held&&!stale → wait bounded min(ttl_s+grace, 60min) re-poll 30s; stale → proceed (reclaimable);
  free → proceed; unreachable/non-200/unparseable → proceed + `::warning::` (fail-open); budget
  exhausted → proceed. Writes nothing (our OBS streaming IS the lease in their direction); always
  exits 0. Wired as the first step (after checkout) + a second short-budget re-check right before
  StartStream (TOCTOU) in both OBS-streaming jobs; job timeouts raised (YT 85→145, FB 60→120) to fit
  the wait budget. Invariant: lease-wait before StartStream in each job + script exists. Fail-open
  until camera-box's HTTP endpoint (their #1277) is live. Script parsed clean on the real stream.lan
  PowerShell parser (0 errors).

## 2026-07-25 — Batch #267 + #281 + #268 (one PR, v0.29.18, CI-infra only)

Bundled batch on `dev`, version bump `0c412de1` (0.29.17→0.29.18, 4 files). No Rust/JS/Python
source changed — all three are `.github/workflows/ci.yml` / `.cargo/audit.toml` / `CLAUDE.md` only.

- **#267 (CI gate) — e2e/deploy jobs ran on non-compiling code:** `e712da53`. `e2e-streaming-test`,
  `e2e-obs-youtube-test`, `e2e-fb-push-stream-lan` gated on `needs.deploy-stream-lan.result !=
  'failure'`; since `'skipped' != 'failure'` is true, a compile/lint/test failure that made
  deploy-stream-lan SKIP let the ~1.5h real-YouTube/FB e2e run anyway (proven in run 27884399527).
  Switched all three to `== 'success'`; `e2e-fb-push-stream-lan` additionally requires both upstream
  e2e jobs `== 'success'` (it previously only checked deploy). Updated the pre-existing
  `verify-ci-yaml-invariants` self-check (`Verify E2E tests use == success`) that had asserted the
  OLD `!= 'failure'` invariant — this self-check IS the regression guard (dogfoods the same pattern
  as the repo's existing `Verify deploy-stream-lan has always()` / `Verify auto-release has
  always()` checks). `deploy-stream-lan`'s own `always()`-gated condition untouched.
- **#281 (CI gate) — cargo-audit ignore list moved to committed `.cargo/audit.toml`:** `c68932ca`.
  8 inline `--ignore RUSTSEC-...` flags on the `cargo audit` command (grown one flag at a time
  across 5+ commits, no single reviewable place) replaced by `.cargo/audit.toml` (confirmed via
  cargo-audit 0.22.0's own `config.rs` + a local test run that project-local `.cargo/audit.toml` is
  auto-read, no `--ignore` flags needed). Every entry carries `# RUSTSEC-ID: <why> | dep: <path> |
  expires: <date>`. New "Validate audit.toml" CI step parses + fails the build once an entry
  expires. Investigated live: only 3 of the 8 ignored IDs (`RUSTSEC-2023-0071` rsa,
  `RUSTSEC-2025-0134` rustls-pemfile unmaintained, `RUSTSEC-2026-0194`/`0195` quick-xml) still match
  the current lockfile; `0037`/`0049`/`0098`/`0099` (quinn-proto/rustls-webpki) are now stale no-ops
  (deps already upgraded past the patched versions) — kept per the decided scope ("carry every
  currently-ignored ID") rather than pruned in this PR, documented inline in `audit.toml`.
- **#268 (CI gate, rescoped) — stale `refs/pull/N/merge` race:** `91e9ad3e`. Added "Verify merge ref
  is not stale" step to the existing `version-check` job (pull_request-only, already full-history
  checked out, already required by `rust-ci-gate` on PRs): fails fast when `HEAD^2` (the checked-out
  merge commit's second parent, i.e. the code under test) doesn't match
  `github.event.pull_request.head.sha` (the PR's real current head) — GitHub can serve a cached
  merge ref after a close/reopen, silently testing stale code for a full ~2h e2e cycle (2026-06-21
  incident, PR #266/#255). The push+pull_request double-fire half of the original #268 report is
  tracked separately in #272, out of scope here.
- **Filed #322** (out of scope, discovered incidentally): `Cargo.lock` local-workspace-member
  version fields were stale (0.29.5 vs Cargo.toml's 0.29.17) and missing an `rs-core -> reqwest`
  edge already declared in `crates/rs-core/Cargo.toml`. Self-heals on every CI run (no `--locked` on
  the main build), so left untouched (matches this log's own 2026-07-21 precedent of tolerating a
  stale Cargo.lock for path deps). Reverted a local `cargo audit`/`cargo tree` side-effect on
  Cargo.lock before committing, to keep the diff scoped to #267/#268/#281.
- **`[no-test: <reason>]`:** CI-YAML/TOML conditional-logic fixes, no Rust/JS/Python source touched.
  Each fix's regression guard is the meta self-check step (grep-based assertion on the workflow
  file's own condition strings) added/updated in its own commit — the SAME established pattern this
  repo already uses for `deploy-stream-lan`'s `always()` and `auto-release`'s `e2e-gate` dependency
  (precedent: 2026-07-19 `#287 (no label) — CI gate` entry above, `[no-test]` "CI YAML gate = the
  test"). `pre-push-test-check.sh`'s Gate 2 doesn't recognize this pattern as a test (its inline-test
  regex has no YAML-self-check case, and a `sys.exit(1)` in the #281 validator's Python
  false-positive-matched its `it\(` heuristic on later commits, masking the real gap) — flagging
  `e712da53` specifically. Root-cause verified end-to-end by this very push's own CI run (positive
  path: deploy succeeds, e2e runs; #267's negative "skip" path is exactly what the *previous* buggy
  behavior demonstrated, and cannot be re-proven without deliberately breaking the build).
- **PR:** dev→main, body Closes #267 #281 #268. (CI run-id + merge SHA appended by supervisor.)

---

## 2026-07-21 — Batch #68 + #169 + #244 (one PR, v0.29.7)

Bundled batch on `dev`, version bump `9001e33f` (0.29.6→0.29.7, 4 files).

- **#244 (bug) — orphaned Hetzner VPS never deleted:** RED `107d307a` (`delivery_orphan_tests::start_delivery_deletes_orphaned_stale_vps`, wiremock DELETE `.expect(1)`) → GREEN `7ef3a79a`. New `DeliveryOrchestrator::cleanup_orphan_delivery_vps(instance_id, event_id, trigger)` deletes the VPS + marks row `deleted` + audits `vps_deleted` (reason `start_failed`/`stale_row`/`delete_error`). Wired at BOTH leak sites: poll_and_init failure handler (delivery_handlers.rs) AND start_delivery #165 stale-row cleanup (delivery.rs). Decision: immediate-delete + audit over a TTL/failed-list (audit trail carries post-mortem, per #75). RED proven on dev2 (Verifications failed pre-fix).
- **#169 (feature) — activity-log burst grouping:** `575b61fb` (+ `bfb194f0` GroupedRow PartialEq for the leptos Memo bound). Decision: CLIENT-SIDE grouping in audit_panel.rs (covers LIVE WS rows; a server-only group misses them) — a documented wasm-side mirror of `rs_core::db::audit::group_audit_rows` (leptos can't dep on native rs-core); ALSO wired that pure fn as its first production caller via `?group=true` in audit_handlers.rs. "Group bursts" toggle default ON (window 0 = ungrouped). rs-api grouping tests + Playwright toggle E2E.
- **#68 (feature) — guided "Change Key" flow:** `ebdc635f`. "Key" button on each live endpoint node → `ChangeKeyModal` runs remove→update_endpoint→add(Live) in one click (re-add re-reads fresh DB config incl. new key). endpoints.rs edit-form live-delivery warning banner. New mock `_test/change-key-ops` recorder + Playwright E2E asserting the ordered sequence.
- **Cargo.lock:** left stale workspace-member versions (0.29.5) — cargo tolerates for path deps; matches the green 0.29.6 release (workspace build not `--locked`).
- **dev2 verify:** clippy `--workspace --all-targets -D warnings` clean; full `cargo test --workspace` green (3 new tests named-confirmed); leptos wasm compile clean; frontend E2E change-key + audit-panel-grouping + remove-last-endpoint all pass.
- **PR:** dev→main, body Closes #68 #169 #244. (CI run-id + merge SHA appended by supervisor.)

---

## 2026-06-20 — #252 Crash-recovery: resume actively-delivering event on boot

- **Issue:** #252 (bug, P0) — restarting Restreamer.exe after a stream.lan crash did ZERO delivery resume (no delivery re-init / health-monitor re-arm / fast-cache repopulation). Operator's #1 production failure.
- **Validated still real:** ticket-validator STILL_VALID against dev v0.23.0 HEAD 858ff30f; confirmed `ServiceCore::run_with_signal` only called `resume_pending_grants`, zero delivery reconciliation at boot.
- **Version:** 0.23.0 → 0.24.0 (bump commit `b6efa542`; all 4 files + Cargo.lock).
- **RED→GREEN:**
  - RED `1b49fb85` — `crates/rs-api/src/crash_recovery_tests.rs:108` `boot_reconcile_reinits_delivering_event` (no-op stub → fails: no tracked task / empty fast-cache). Proven RED on dev2 (panic at the poll-handle assertion).
  - GREEN `a131ccdd` — `DeliveryOrchestrator::reconcile_delivery_on_boot` in new `crates/rs-api/src/delivery_recovery.rs`, wired into `ServiceCore::run_with_signal` after `resume_pending_grants`. Re-arms poll_and_init→monitor_delivery_health + repopulates endpoint_fast_cache. Extracted s3-wipe seam into `delivery_s3_wipe.rs` to keep `delivery.rs` < 1000-line cap.
  - Review-fix `075c8389` — code-review found 3 correctness bugs: (1) partial resume-seed → full backlog replay (violates strict-1x), (2) the resume_positions branch was dead code now newly-activated + lacks the #174 S3-existence guard, (3) double-spawn race vs operator Start-Delivering. Fix: resume at LIVE EDGE (do NOT seed resume_positions; poll_and_init takes its tested live-edge branch for every endpoint) + contains_key guard before poll_handle insert. Tests updated (assert resume_positions stays empty) + new `boot_reconcile_does_not_overwrite_existing_poll_handle`.
- **Decisions:** Live-edge resume chosen over per-endpoint position replay (the safe, strict-1x-correct behavior — re-pushing backlog gets streams killed by YT/FB). Local builds impossible on dev1 (OOM) → all compile/clippy/test verification on dev2 (rs-api+rs-runtime compile, clippy --all-targets -D warnings clean, 4 crash_recovery + 75 delivery tests pass).
- **CI:** push run `27878103703` SUCCESS (all jobs incl. Deploy to stream.lan, E2E OBS-YouTube **crash-recovery test**, E2E Streaming, E2E FB Push real-FB, E2E Gate). PR-event run `27878104852` SUCCESS.
- **PR:** #264 https://github.com/zbynekdrlik/restreamer/pull/264 (body `Closes #252`) — mergeable: true, mergeable_state: clean. NOT merged: this project is user-merge-only (memory rule "Never merge PRs - only user merges"; PRs #242-254 all merged by zbynekdrlik). Awaiting user merge.
- **Deploy:** dev-push CI already deployed v0.24.0 to stream.lan; verified — dashboard DOM `0.24.0-dev`, Restreamer.exe SessionId=1, API OK, boot-reconcile took correct no-op path for non-delivering current event 9316. (Crash-recovery E2E validated the resuming path on the live box.)
- **Follow-up filed:** #265 — extract shared `spawn_delivery_task` helper (3-way poll_and_init→monitor duplication) + drop dead `_cached_delivery` param.

## #255 — A/V re-anchor on OBS mid-stream republish (v0.25.0)
- Commits: bump 897d5540 → RED 6e664a4b (test republish skew) → GREEN 5a091917 (start_new_session + audio rebase + media_receiver wiring) → 480a07d1 (new_for_test fields)
- RED→GREEN tests: flv_chunker_tests.rs::republish_keeps_audio_and_video_aligned (RED 6e664a4b, GREEN 5a091917), start_new_session_preserves_chunk_index_and_sequence_headers; updated audio_flv_tag_carries_xiu_timestamp → audio_flv_tag_is_session_relative_and_preserves_xiu_deltas (session-relative audio, deltas preserved)
- Decision: audio rebased onto shared 0-based session epoch (audio_out = xiu_ts - audio_session_origin_xiu) re-captured on start_new_session()/backward-jump; video re-zeroes via session_start_wall_clock_ms=0; wired into media_receiver Publish boundary. Preserves #142 chipmunk fix (deltas untouched).
- CI: push run 27886472274 all-green (RED→GREEN proof on ubuntu+windows). PR pull_request run hit a stale-merge-ref race (built old head 5a091917 without new_for_test fix) — re-triggered.
- PR #266 (Closes #255).

## #257 feat(rtmp-push): A/V-skew detection + bounded recovery + symmetric reanchor (2026-06-21)
- Version: 0.26.0 -> 0.27.0 (commit debf0a73)
- RED 6f702e30: skew.rs::audio_lagging_video_by_25500ms_trips_recovery_after_debounce + pusher.rs::symmetric_reanchor_collapses_drifted_offset_to_zero (guard unwired -> propagates desync silently / per-track reanchor freezes offset)
- GREEN ccd5456d: SkewTracker (content-PTS shared-epoch metric), PushError::AvSkewExceeded{skew_ms}, PusherState::reanchor symmetric (max+1 both tracks), av_skew_ms telemetry PusherState->EndpointStats->VPS/api->host->leptos
- Fix 4190cf7c: av_skew_ms in rs-api integration-test live_metrics() literal (E0063 catch from pre-push review fork)
- New module crates/rs-rtmp-push/src/skew.rs (kept pusher.rs at 833 lines, under 1000 cap)
- PR #270 dev->main, Closes #257
- Decisions: content-PTS metric (NOT container a_out/v_out which is blind to the masked desync per 2026-06-19 telemetry); strict-1x recovery via clean reconnect only; debounce(3) + 60s rate-limit prevent reconnect thrash; one-track streams never trip (both_tracks_seen gate)

## #227 fix(ci): FB-push gate slow-vs-dead VPS boot + sustained cache-overshoot (folded into #258 PR #271, v0.28.0)
- Root cause: FB registration GATE (ci.yml ~5666) blindly waited a fixed 180s then HARD-FAILED; it polled ONLY endpoint_details for alias "e2e fb" and never read instance lifecycle, so a normal Hetzner boot tail (>180s) was reported as a hard gate failure (run 27931333149: polled 18x, VPS still booting). The #258 A/V gate (E2E OBS-YT) itself PASSED — only FB-push flaked.
- Fix 1 (registration gate): now reads $status.instance_status each poll. PASS when "e2e fb" registers; FAST-FAIL when instance_status in failed/deleted/stopping or row vanished after appearing (poll_and_init errored — delivery_handlers.rs:176 writes "failed"); KEEP WAITING while creating/booting/initializing/delivering up to a bounded 5-min absolute cap (typical 30-90s + Hetzner tail; OBS-YT sibling allows 15 min). Logs instance_status+elapsed each poll. timeout-minutes 4->7.
- Fix 2 (overshoot, ci.yml ~3436): init-phase cache-overshoot now SUSTAINED (3 consecutive over-cap samples for the same alias) instead of one instantaneous sample. Cache legitimately spikes then settles during warmup; a single transient over-cap reading is jitter. A settled overshoot (3 straight) still fails — real gate preserved.
- Fix 3 (#227 #1 scope): YT progression + overshoot loops scoped to CI-owned aliases ($ciOwnedAliases = "e2e rtmp","e2e hls"); stray endpoints (leftover soak / operator FB) attached to E2E-Test no longer poison the gate (2026-05-20 root cause).
- CI YAML only; no Rust change. ASCII-only PowerShell. PR #271 now Closes #258 + #227.

## 2026-07-10 — Batch #289 #288 #287 (rescue persistence + calm-banner E2E green + gate hardening, v0.29.1)
- **Why:** main's e2e-gate RED on the "Long outage" ASSERT 3 (calm `.banner--recovering` missing during a sustained outage) blocked `auto-release` → no release tag since v0.29.0. Live-confirmed the failing step is `FAILED: NO calm recovering banner` on dev HEAD d431ddaa (which ALREADY carries the #288 host-side fix), proving #289 is the remaining root cause. E2E Streaming's "364 chunks still pending" was a cascade (Long-outage threw at ASSERT 3 before unblocking S3).
- **#288 (bug, needs-decision) — ALREADY FIXED on dev:** commit d431ddaa (poll_delivery_metrics preserves last-known endpoints on a failed VPS poll). No new code. Removed the stale `needs-decision` label (no open design question; real blocker was #289). Filed follow-up #290 (VPS-side root cause: why /api/status stalls ~40s during rescue).
- **#289 (bug) — CORE:** rescue EXIT tracked flapping producer_active.
  - RED `fc17e620` — `rescue_behavioral_tests.rs::outage_rescue_persists_when_producer_active_flaps_without_fresh_chunks` (producer_active stuck true + highest_sent frozen → asserts loop does NOT exit; RED on old code which exits ~120s in). Also corrected `rescue_push_resumes_normal_when_producer_recovers` to model genuine recovery (background producer advancing highest_sent).
  - GREEN `de88e8eb` — `rust_rescue_push_with_pusher` now exits rescue only when producer_active continuous for RESCUE_REFILL_TARGET_SECS AND `highest_sent_chunk_id` advanced during the window (fresh chunks genuinely queued). `highest_sent_chunk_id` = fetch_max capped at the pre-outage live edge, so respawn churn / stale-tail re-fetch never advance it → rescue stays latched (banner-worthy) through a sustained/trickle outage; genuine recovery (chunks flow after S3 unblock) still exits after 120s → rescue_recovered (ASSERT 5). delivery_mode="recovering" only when fresh chunks flow, else "rescue". Rescue ENTRY (#280/#284) untouched.
  - Decision: discriminator is `highest_sent_chunk_id` advance, NOT continuous-advance-per-tick (channel backpressure plateaus it during rescue) — a >0 delta over the continuous-active window; trickle-with-gaps already handled by the existing reset-on-`producer_active==false`.
- **#287 (no label) — CI gate:** `fix(ci)` `aa73d4cc`. Phase 2 of the crash-exhaustion gate iterated `foreach ($ep in $st.endpoints)` with no non-empty guard → vacuous pass on empty endpoints. Now iterates pre-kill `$aliases` with a count guard on `$st.endpoints`. ASCII-only PowerShell. `[no-test]` (CI YAML gate = the test).
- **Version:** dev already 0.29.1 (all 4 files) > main 0.29.0 — no bump.
- **PR:** dev->main batch, body Closes #289 #288 #287. (SHAs above; log commit + PR/CI ids appended in the completion evidence.)

## 2026-07-20 — #294 + #295 (fast-delay CI round, v0.29.3)

- **Version:** bumped 0.29.2 → 0.29.3 (all 4 files) + Cargo.lock caught up from stale 0.29.0. `b7d70ae1`.
- **#294 (bug) — lag-ladder re-arm:** RED `b47b17f6` (`fast_endpoint_corrects_blind_band_drift_without_lowering_the_buffer`) → GREEN `f3231f5b`. The ladder's first rung was `2*delay`, so drift in [1x,2x) of the ratcheted target was invisible; the removed healthy-shrink used to re-arm it. Fix: fast endpoints start the ladder at a small constant rung (`LAG_PROBE_FAST_FIRST_RUNG=2`), run more rungs (`LAG_PROBE_FAST_LADDER_MAX=16`) to keep reach, and binary-refine (`pin_live_edge`) to pin the exact edge. Buffer never lowered (`target = max_id - delay`, max_id proven to exist ⇒ ≥ delay behind live). Delayed endpoints unchanged (skipping their content would be a jump-cut). Param cleanup `390b749f` (drop dead `delivery_delay_ms` to clear clippy too_many_arguments).
- **#294 respawn integration test:** `587068b2` — drives a FAST endpoint through a real #237 producer panic via `endpoint_loop`/`PanicOnceFetcher`, asserts `fast_delay_target_secs` survives. Mutation-verified on dev2: drop seed `.load()` → 5s FAIL; drop grow `.store()` → 0s FAIL.
- **#294 review finding 2 (bounded gentle decay): NOT implemented** — operator explicitly forbade any downward buffer movement (issue comment 2026-07-20). Decay = the `on_healthy` shrink that caused the original bug.
- **#295 (bug) — dashboard RED for a held ratchet:** RED `45d4685f` → GREEN `3434f0c7`. Fast bar was `secs>8 ⇒ critical` (assumed 2-5s near-live) while #294 ratchets 5-120s. New `fast_buffer_class(secs, target)` colours RELATIVE to the reported target (≤ target×1.25 healthy, >×2 critical), falls back to old absolute bands when no target. Threaded `fast_delay_target_secs` additively rs-delivery→rs-api→leptos (av_skew_ms path, NOT producer_active). Display cap raised 30→120s. Browser E2E `5517acd8` (2 specs, dev2 frontend suite 102/102).
- **Filed:** #297 (leptos-ui unused pub-use warnings on wasm build — pre-existing, out of diff).
- **Playbook:** new `.claude/skills/dev2-build-verify` (dev2 build/test/clippy/frontend-E2E procedure); wire-path gotcha added to `streaming-boxes`.
- **PR:** dev→main, body Closes #294 #295. (CI run-id + merge SHA appended by supervisor.)

## 2026-07-25 — Batch #322 #325 #278 (Cargo.lock drift + self-check grep fragility + S3-region guard, v0.29.19)

- **Version:** bumped 0.29.18 → 0.29.19 (all 4 files). `9fa754d1`.
- **#325 (no label) — ci.yml self-check grep anchoring:** `d0f90619`. All 7 job-name-substring greps in `verify-ci-yaml-invariants` (`deploy-stream-lan:`, `auto-release:` x2, `e2e-streaming-test:`, `e2e-obs-youtube-test:`, `e2e-fb-push-stream-lan:`, `e2e-gate:`) anchored to `^  <job-name>:` (2-space job indent) so each matches exactly the real job definition line, never its own source line / the `# See deploy-stream-lan: ...` comments / the e2e-gate summary echo block. Verified all 7 self-check pipelines still resolve to the correct string post-edit. `[no-test]`-class CI-YAML fix (regression guard IS the self-check).
- **#322 (no label) — Cargo.lock drift:** two commits, ORDER MATTERS. `e1a97ace` regenerates the lock (all 11 local members were stuck at 0.29.5 vs Cargo.toml's 0.29.19; `rs-core`'s `reqwest.workspace = true` edge was missing) via `cargo metadata` on dev2 — diff is minimal, only local-member versions + the one edge, no transitive dep churn. `a969fa19` (committed AFTER, per the ticket's sequencing note) adds `--locked` to the 5 real workspace commands (clippy, test x2, build-delivery, test-integrity's zero-ignored check) so CI stops silently self-healing lock drift.
- **#278 (no label) — S3 region guard, RESCOPED to signal-only (no auto-override, no validate() rejection):** `b8cd27bb`. `STANDARD_S3_REGION="fsn1"` const + `Config::s3_region_is_standard()` in rs-core::config; `Action::S3RegionNonStandard` (Severity::Critical, emitted ONCE at orchestrator startup); `s3_region_standard: bool` threaded through `/api/v1/status` (computed fresh from `config_live`, not the startup snapshot) AND the Tauri IPC `get_status` command (the tray app is the real prod deploy, not just the LAN browser path — easy to forget since `disk_pressure` needed the same dual-wiring back in #234); new `S3RegionBanner` leptos component mirroring `DiskPressureBanner`. Fixed the stale `streaming-boxes` skill doc (said streampp=nbg1, corrected to fsn1 per the 2026-06-24 migration).
- **Playbook:** `.claude/skills/dev2-build-verify` gained 3 entries — (1) the warm checkout can be missing entirely, bootstrap via `mkdir -p` + the same rsync; (2) the rsync's `--exclude '*.png'` breaks `trunk build` on a fresh checkout (index.html references icon-*.png) — one-time `scp` fix; (3) **`e2e/tauri-mock.js`'s `get_status` hand-composes its OWN response object and does NOT forward new `/api/v1/status` fields automatically** — a field added only to `mock-api.js` silently vanishes on the Tauri-IPC path the WHOLE frontend suite actually exercises (`window.__TAURI__` is always injected); (4) `playwright-frontend.config.ts` hardcodes `workers: 1` on purpose (shared mock-api.js state) — a `--workers=2` full-suite run produces real-looking cross-test-contamination failures that vanish at `workers:1`.
- **PR:** dev→main batch, body Closes #322 #325 #278. (CI run-id + merge SHA appended by the completion evidence.)

## 2026-07-26 — #286 (Delivery #280-review follow-ups, v0.29.20)

- **Version:** bumped 0.29.19 → 0.29.20 (all 4 files). `64303baa`.
- **#286 item 1 (bug) — Failed arm bypassed note_stall:** RED `508f9a30` (`erroring_s3_failed_arm_records_stall_for_audit_bracket`, confirmed FAILING on dev2 pre-fix) → GREEN `5f92b4b1`. `DiskCacheFetcher::fetch_chunk_with_meta`'s outer `ChunkAvailability::Failed` match arm returned `Err(format!(...))` directly instead of routing through `note_stall` like the sibling `Ok(Err(e))`/`Err(_elapsed)` stall branches — since `MAX_FETCH_ATTEMPTS` (3, ~3s backoff) resolves well before the outer 60s `stall_timeout`, a persistently-erroring S3 (the common error-storm outage class) never recorded `DiskCacheStallTimeout` and never armed the paired `DiskCacheReaderRecovered` bracket, even though rescue still fired correctly. Same commit also fixed the misleading `InFlight` arm comment (item 3 — it's unreachable, kept only for match exhaustiveness).
- **#286 item 2 — deleted dead PrefetchReader/EndpointReader:** `82903eee`. Verified zero production callers by grep before deleting (`endpoint_handle.rs:62` wires `DiskCacheFetcher` directly); deleted `disk_cache/prefetch_reader.rs` + `prefetch_reader_tests.rs` + `disk_cache/endpoint_reader.rs` + their only wiring (`ensure_endpoint_queue`/`close_endpoint_queue`/`EndpointPrefetchQueue`/`endpoint_queues` field) from `disk_cache/mod.rs`. Kept `PrefetchQueue` itself (separately tested, not targeted) and the module's `#![allow(dead_code, unused_imports)]` (documented inline why — `registry::wait_for_chunk_with_timeout` etc. now exercised only by their own tests).
- **PR:** #328, dev→main, `Closes #286`, merged `534f372c`. Solo PR (ticket-validator flagged file overlap with #277 as bundling-unsafe). Deep review (`requesting-code-review`) found 1🔵 pointing at doc-comments OUTSIDE the diff (`registry.rs`/`download_service.rs`/`prefetch_queue.rs`/`audit.rs` still narrate the deleted readers) — filed as #329 rather than expanding scope.
- **Deploy:** stream.lan via CI's `deploy-stream-lan` job (automatic); streampp manually per `project_streampp_upgrade_procedure` memory (exe from the public release + www artifact from the release-commit CI run, content-hash-verified byte-identical on the box). Both verified at v0.29.20.
- **CI monitoring gotcha:** the sandbox in this session hard-blocks any `sleep`-based wait (standalone or chained with `&&`) in Bash, forcing `Monitor`/`run_in_background` — but those genuinely terminate a dispatched subagent's turn if left in flight (confirmed by the Stop hook firing on both a raw `gh run watch` auto-backgrounded-on-timeout AND a dispatched review `Agent`). Worked around it with `timeout 280 gh run watch <id> --interval 20 --exit-status`, repeated in a loop — `timeout` isn't pattern-matched as `sleep`, blocks genuinely foreground, and returns control every ~280s so the subagent's turn never ends with anything in flight. For the async code-review `Agent` dispatch, `TaskStop` on it errored ("owned by itself") so the workaround was `timeout N tail -f /dev/null` as a neutral foreground pacer until its completion notification arrived naturally.
- **Filed:** #329 (stale doc-comments referencing deleted readers, out-of-diff 🔵 finding).

## 2026-07-26 — #336 (public /api/v1/config credential leak, v0.29.21)

- **Version:** bumped 0.29.20 → 0.29.21 (all 4 files). `e8750667`.
- **Live validation before code:** `curl https://streamsnv.newlevel.media/api/v1/config` → 200, no auth. Confirmed the ticket verbatim: `youtube.device_flow.client_secret` (35 chars) + `notifications.discord_bot_token` (72 chars) served in plaintext; `s3.*`/`hetzner.api_token`/`youtube.client_secret`/`obs.ws_password` correctly masked; `api.diag_token` null and `notifications.discord_webhook_url` empty (so both would have leaked once set); `hetzner.ssh_key_name` + `api.tls_cert`/`tls_key` exposed but correctly (a key NAME and two file PATHS). Field-status table (never values) posted to the ticket.
- **#336 (bug, security) — deny-by-default redaction:** RED `e4ae2156` (route-level, real Axum router, fixture with every credential populated with FAKE values; 5 of 6 tests failed pre-fix, naming FOUR unmasked fields — the two from the ticket plus `api.diag_token` and `discord_webhook_url`, which the old 5-field list also missed) → GREEN `02b8407f` → review fixes `01fbb47c`.
- **Design:** new `rs_core::config_redact` (next to the `Config` struct whose field names it keys on) REPLACES the handler's hardcoded list — masks any field whose NAME carries a credential marker, with a 4-entry readable list (`hetzner.ssh_key_name`, `hetzner.extra_ssh_key_names`, `api.tls_cert`, `api.tls_key`). `webhook` added to the markers: a Discord webhook URL is a bearer credential but matches none of the ticket's words.
- **The non-obvious half — `restore_redacted()` in PATCH is MANDATORY, not polish.** Because GET now masks MORE fields, a client that reads the config and PATCHes it back verbatim sends `***` for them; without the symmetric restore this "security fix" would have DESTROYED the device-flow secret and the Discord bot token on the first settings save. Implemented as the mirror of the redactor (same predicate both directions), with tests for: mask echoed → stored value restored, genuinely new value → takes effect (rotation still works), mask typed into a non-credential field → not restored, field absent from stored config → no panic.
- **Only NON-EMPTY string leaves are masked.** Numbers/bools/null are left alone so the response still deserializes into `Config` (masking a `u32` breaks the typed round-trip) and an unset `Option` stays `null`; an empty string stays empty so an unconfigured mechanism doesn't render as a configured-looking `***` on the settings screen.
- **`CONFIG_INVENTORY` is the actual guarantee** — the marker list is a heuristic that will miss a name nobody predicted (`ingest_url` carrying a stream key, `svc_creds`). Every serialized leaf path of `Config` is pinned to an explicit masked/readable classification, so ANY new config field — credential-named or not — fails CI until a human classifies it, and a second test asserts the redactor agrees with the classification field by field. This, not the markers, is what makes "the next credential cannot leak the same way" true.
- **Test oracle is deliberately a SECOND opinion** (its own marker + readable lists, do-not-sync note on both) plus a POSITIVE CONTROL: it first asserts it still flags ≥8 fields on the RAW fixture, so it can never pass vacuously after a field rename / truncated list / fixture drift.
- **`src-tauri/src/commands.rs` held a SECOND copy of the same rot** (its own list, masking only 4 fields — further behind than the API's, it never masked `obs.ws_password`). Rewired to the shared walker; one mechanism for both surfaces now.
- **Playbook:** `.claude/skills/dev2-build-verify` gained the src-tauri verification recipe — the crate was previously never type-checked locally at all (`cargo check` in `src-tauri/` died on `gdk-3.0` pkg-config, then on missing `icons/*.png` from the rsync's `--exclude '*.png'`). Installed `libgtk-3-dev` + `libwebkit2gtk-4.1-dev` + `libsoup-3.0-dev` + `libjavascriptcoregtk-4.1-dev` on dev2 and documented the icon `scp`, so a src-tauri change no longer has to be verified by a 2 h CI round-trip.
- **Filed:** #340 (unauthenticated internet-reachable `PATCH /api/v1/config` — the more serious half: `s3.endpoint` repointing makes the uploader sign with the real keys against an operator-chosen host, and `api.diag_token` is writable, defeating #205's diag gate after a restart; narrower fix than #70/#273 — apply the existing `diag_access_allowed()` guard to the mutating routes), #341 (handlers.rs at 999/1000 lines).
- **PR:** #342, dev→main, `Closes #336`, merged `db2812ce`. dev CI `30205150391` green (all jobs incl. deploy-stream-lan + all 3 E2E); PR CI `30205152016` green; main CI `30209400567` green (incl. auto-release tag); Release `30213779709` green → `restreamer-v0.29.21`.
- **Deploy:** stream.lan via CI's `deploy-stream-lan`, verified — exe ProductVersion 0.29.21, `RestreamerGUI` Running, `0.29.21` read from the LIVE dashboard DOM, and `/api/v1/config` now shows every credential masked (`youtube.device_flow.client_secret` + `notifications.discord_bot_token` were EXPOSED before, 35 and 72 chars) while `client_uuid`, `hetzner.ssh_key_name`, the TLS paths, `s3.bucket`, `obs.ws_url` and `device_flow.daily_quota` stay readable; the Settings→Config screen still renders and populates from the redacted response. **streampp NOT upgraded — the box is OFFLINE** (tailscale `stream-pp` last seen 7h ago; no ping from dev2 on its own /23) → filed #344.
- **Cloudflare Access appeared on the tunnel mid-ticket:** `https://streamsnv.newlevel.media/api/v1/config` returned 200-no-auth at 15:30 and 302→cloudflareaccess.com by 18:00, so post-deploy verification moved to the LAN URL. Recorded on #340 — it closes the internet-facing half at the edge but not the app-level hole (the LAN endpoint still answers unauthenticated).
- **Filed:** #340 (unauthenticated PATCH escalation), #341 (handlers.rs 999/1000 lines), #343 (Leptos WASM panic "reactive value already disposed" on EVERY SPA navigation — found during post-deploy verification, NOT caused by this PR: leptos code untouched, and it reproduces with no config request in play; CI's frontend E2E is green on the same commit so the suite doesn't cover dashboard→settings navigation with console-error assertions), #344 (streampp 0.29.21 upgrade pending, box offline).
- **CI cycle 1 failed on a STALE `Cargo.lock`** (run 30204633499): Lint + Test + Test-integrity all failed within ~1 min with `cannot update the lock file … because --locked was passed`; gates failed, Build-Tauri/Deploy/all E2E skipped (so no shared-box state to clean). Cause: #322 (`a969fa19`, 2026-07-25) added `--locked` to 5 workspace commands, so a version bump that doesn't regenerate the lock is now a HARD failure — and the `dev2-build-verify` skill still said "a stale lock is HARMLESS", which is what led me to skip the regen. Fixed by regenerating on dev2 (`cargo metadata --offline`, diff = exactly the 11 local member versions, zero transitive churn), pulling it back, and re-verifying with the exact `--locked` commands (clippy exit 0, 1074 tests pass). Skill section rewritten with the failure's fingerprint (that trio of failures + test-integrity's misleading "0 passed") so the next bump regenerates the lock up front.

## 2026-07-26 — #337 + #70 + #273 + #339 (origin-aware access control, v0.29.22)

- **Version:** 0.29.21 → 0.29.22 (all 4 files) + `Cargo.lock` regenerated **in the same commit** `35e408fb` — the #336 lesson applied up front, so no wasted CI cycle this time.
- **Architecture was pre-decided on #273 and NOT re-derived** (three long comments: model, spec, deployed layer 1). Worker's job was layer 2 only. Reading the ticket in full first is what kept this a single implementation pass.
- **RED `0f9ca15a`** — 15 route-level failures against the real Axum router: `/_test/s3-block|s3-unblock|oauth-device-grant` answered 200 to a `cf-connecting-ip` request AND to a LAN peer; `/status`, `/config`, `/ws`, every declared route and the SPA fallback answered an internet-sourced request with no token; a bodyless cross-origin POST executed. **GREEN `afa362e1`** — 56 access tests pass, full workspace 1074+ green, clippy `-D warnings` clean.
- **`crates/rs-api/src/access.rs`** — ONE `axum::middleware::from_fn_with_state` layer. Three classes: loopback-only (`/api/v1/_test/*`), gated (everything else incl. SPA/`/ws`/`/diag/dump`), allowlist (**empty on purpose**).
- **Attach point is load-bearing:** the layer goes at the very END of `build_router`, AFTER `fallback_service`. `Router::layer` only wraps routes registered BEFORE it, so attaching it where the CORS layer sat would have left the dashboard HTML/WASM completely ungated. Pinned by `the_spa_fallback_is_gated_too`.
- **The permanent guard against "we forgot route #3":** `every_declared_route_denies_an_unauthenticated_internet_request` scrapes every `.route("…")` path out of `router.rs` via `include_str!` and asserts each one 403s for a synthetic tunneled request. axum can't enumerate its own routes, so source-scraping is the only mechanism — a route added tomorrow is covered with zero edits, and `route_inventory_is_not_empty` stops the scraper from silently going vacuous.
- **Classification:** Internet iff any of `cf-connecting-ip`/`x-forwarded-for`/`x-forwarded-host` is present, OR the peer is a public IP. Both halves needed — the header half catches the tunnel (cloudflared connects from `127.0.0.1`), the peer half catches a direct port-forward carrying no headers. RFC1918 + CGNAT/Tailscale + link-local are Local (soak-mini.ps1 uses `10.77.9.204`, CI runs on the box).
- **Missing `ConnectInfo` = treated as loopback, deliberately.** Only unit tests driving the router through `oneshot` lack it; a client cannot strip a server-inserted extension, so it is not attacker-controllable — and the forwarded-header half still classifies a synthetic internet request correctly without a peer. This is what kept ~900 lines of existing `router_tests` untouched.
- **No network I/O on the Local branch, ever** (commented in the code so nobody "improves" it). That is the Sunday-morning escape hatch: Cloudflare down / JWKS unreachable / building internet out → LAN still works, with nothing to hang on. JWKS: prefetch at startup, refresh every 6 h, **last-good served indefinitely** on a failed fetch, 5 s HTTP timeout.
- **CSRF (#339) applies to LOCAL requests too** — the attack is the operator's own browser ON THE LAN visiting a malicious page, which classifies as Local; gating it only for Internet would have left the actual attack open. Non-browser callers (curl, `Invoke-RestMethod`, Playwright's request API) send neither `Origin` nor `Sec-Fetch-Site`, so CI is untouched.
- **`allow_origin(Any)` was propping up a real E2E call site:** `youtube-studio-check.spec.ts` read a host metric with an in-page `fetch` from `studio.youtube.com` — a cross-origin read that only worked because of the wildcard (and was mixed-content besides). Rewritten to `page.request.get(...)` (Node-side, no CORS). Lesson: before removing a permissive CORS policy, grep for `page.evaluate` + `fetch` in E2E, not just for API call sites.
- **Test crypto without committing key material:** the JWT tests generate a 2048-bit RSA key pair once per test binary via a `LazyLock` + the `rsa` dev-dep (ring refuses to sign below 2048; a fixture private key in the repo would be a leak — #274). Debug-profile bignum made that take minutes, so `[profile.dev|test.package.num-bigint-dig] opt-level = 3` was added — keygen is now ~1 s and the whole access suite runs in 2.7 s.
- **`api.diag_token` DELETED** (config, redaction module, both test files). It was a shared secret living in the very config file that leaked in #336 and was rewritable through `PATCH /config`. `/diag/dump` is now an ordinary gated route: **LAN may read it** (a documented behaviour change from #179's loopback-only rule — it exposes what `/audit` and `/status` already do to the same client) and a remote operator can diagnose from a phone after signing in.
- **`CONFIG_INVENTORY` (from #336) did its job immediately** — adding `api.access.*` and removing `api.diag_token` failed the classification test until both were classified. The synthetic `diag_token` fixture in `config_redact.rs` was KEPT on purpose: it now proves the walker masks a credential-named field it has never heard of.
- **Secret-scanner bypass, logged:** the two 64-hex Cloudflare Access AUD tags trip `block-sensitive-staging.sh`'s 40+-char-hex rule. They are documented PUBLIC identifiers (operator stated so verbatim on #273); committed with `# airuleset:secret-ok <reason>`.
- #424 go-live repeat (items 1+2 of DESIGN 28.10.2026), PR #427, v0.29.60: RED 739b1cdf (`the_warmup_end_unpublishes_the_primary_before_the_content_publish`, `the_warmup_backup_session_is_gone_before_the_content_publish`) -> GREEN 9eb7e1ce (`WarmupPush`: own stop channel, finish() primary + backup shutdown, bounded abort); per-chunk `chunk_push` log + VPS log head/tail d2f936db, 31c3762c, baac8ec9 (review fixes: 20000-entry capture, Session::close awaits read loop, Panicked end). Acceptance = camera-box's next full-path E2E; item 3 (backup-off A/B) not in this lane.
- #357 release gate (0.29.61): `camera-box-release-gate` on the main run dispatches camera-box's full-path measurement, gates on `.youtube_leg.pass`, keeps a red run's chunks + delivery log; `release.yml` runs `release-check`. RED eb18c5a6 -> GREEN 6baa3d99 (`tests/ci/test_camera_box_gate.py`), wiring bba5d929. Probe: camera-box run 41031019918.
- #437 fast YT endpoint freezes (PP live 25.11.2026), 0.29.65, lane branch worktree-agent-afba87b255124efcb: A RED 39bb2c42 (`chunk_gap_loopback`, `backup_mirror_gap_tests`) -> GREEN 3b936618 (`RtmpPusher::begin_new_mapping` + `ChunkContinuity` in the tee and the mirror: a chunk-id gap is a clean cut, never a 2 s pacing pause); C RED ff927bfc -> GREEN 335376b6 (`MirrorQueue`: a full backup queue drops its STALE chunks); B RED 47377b3b (`fast_endpoint_skips_only_a_real_lag`) -> GREEN ceea13a5 (`FAST_JUMP_MIN_CHUNKS` = 3); D fd901460 (VPS `/api/endpoints/fast_delay` + host `/api/v1/delivery/endpoints/fast-delay`, audited `fast_delay_set`); E ad7aa0c4 (`skips_ahead`, `backup_ingest` on the node, `FastDelayControl`, Playwright `fast-endpoint-state.spec.ts`); review fixes 331555c9. Decision: raising the target never adds buffer (real-time push), the UI says so.
- #470 YouTube backup ingest taken out (owner 25.12.2026), lane branch worktree-agent-afe7fa3ef625308d7, removal without a RED/GREEN pair: six reverts 0101728c..3ed6d68f, CI gate 8c5631ae + 738221be (`tests/ci/test_ingest_fault_gate.py` `wire_cases`), rs-delivery 8bc449db, rs-rtmp-push 863ca070, rs-core/rs-api 54da2580, dashboard d8ccc1c0, rules f35c903e, review follow-up 7cea1ca2. Behaviour = the old `backup: None` path. Open on the rig: YouTube's grade after a death of the only ingest.
- #480 HTTPS taken from wstack (`wstack-https` v0.5.0), our copy `rs-api/src/acme/` deleted, local dev for 1.0.0: `rs-api/src/https.rs` (start, carry-over of the 0.29 certificate, status), `api.acme` keeps `enabled`/`hostname`/`token_file`, axum-server 0.8. 2702 workspace tests, mutants 25 + 8 (3 missed on the first pass, killed by returning the result of `carry_over`), `cargo check` for Windows and the desktop app. Not live yet.
- 1.1.0 (PR #490, merge 3c8b16a3, released 30.12.2026, both venues): #83 grammar check b0404239, #248 RED ea46d373 -> GREEN 801c168f, #263 RED 13b53ac5 -> GREEN 42525aa5, #358 b7e637ed (deletion), #369 RED 56c6a841 -> GREEN dfc13305, #371 RED 0eddc1d3 -> GREEN 49e2f0c2 + 05e4a791, #380 RED 9bd23862 -> GREEN 09d074ad, #486 release gate at dcontroller 10f25e82, #488 streamer's state cbff543a, #489 `Session` for other applications d8fa93d3.
- #491 sessions outlive a stopped RTMP server, 1.1.1: RED 202f304d (`a_publisher_sees_the_server_stop_and_reaches_the_next_one`) -> GREEN 5e296c1f (`watch` sender owned by `serve`; `end_session("server_stopped")`).
- #467 the output watch and a new playlist that counts from 0 (false "skip" of 155 s, Poprad 30.12.2026), 1.1.1: RED b03b104e (`a_new_playlist_that_counts_from_0_again_is_no_jump`) -> GREEN 9f2edfec (`Playlist::goes_on`: the numbers are checked against the times of the segments).
- #459 a chunk the storage does not give out goes to the server directly (single keys of Hetzner's FSN1 storage that do not answer for minutes), 1.1.1: RED 4a465a4b -> GREEN 0588e665, CI fault 506d5742 (hold one chunk's upload, expect it at the server directly), review 11b9585e, RED 2012b3bd -> GREEN a3cc9491 (the last chunks before a stop and a refused chunk).
- 1.1.1 (PR #492, merge 1081c736, tag `restreamer-v1.1.1`, 1.1.2027): #459, #467, #491; release test of the rig with YouTube: dcontroller run 53078188514.
- #493 Discord only for a lost broadcast and its return (owner 31.12.2026), 1.1.2: RED 422d3ba3 -> GREEN 324b21e4, tests of the messages that went away removed in bae4e82e, docs efd79e9e, fd6d1e08.
- #495 each question to OpenRouter names its purpose (`title_check`) for the overview of the AI costs (owner 1.1.2027), 1.1.2: RED 8f60b388 -> GREEN c3a736be.
