---
paths:
  - "crates/rs-core/src/rig.rs"
  - "crates/rs-core/src/db/rig_state.rs"
  - "crates/rs-api/src/rig_contract*.rs"
  - "crates/rs-api/src/obs.rs"
  - "crates/rs-api/src/obs_rig_gate*.rs"
  - "crates/rs-api/src/internet_probe.rs"
  - "crates/rs-api/src/handlers.rs"
  - "crates/rs-api/src/handlers_events.rs"
  - "crates/rs-api/src/delivery*.rs"
  - "crates/rs-api/src/stream_handlers.rs"
  - "crates/rs-runtime/src/inpoint_loop*.rs"
  - "crates/rs-runtime/src/orchestrator.rs"
---

# Rig-service contract v2: on/off (#463)

dcontroller drives every rig app through `GET /api/status` + `PUT /api/state`
(dcontroller `docs/rig-service-contract.md`). `rs_core::rig::RigSwitch` is the one
source of truth; `AppState.rig` holds it.

- **Off = nothing touches the rig or goes live.** Closed: the RTMP ingest listener
  (`inpoint_loop.rs` parks), the OBS websocket client, the internet probe, the 2 s
  delivery poll. Refused (409): delivery start, start-stream, event activate,
  start-delivering, toggling a live flag ON. Switching a flag OFF is never refused.
- **Still running while off, on purpose:** the API/dashboard, the status broadcast,
  the disk monitor, the audit writer, and the **orphan-VPS reaper** (Hetzner cost
  safety: a teardown that failed before the off must still be reaped).
- **A new background poller or a new way to make an event live must follow the
  switch.** Pollers: `rig.is_on()` per tick, or `rs_core::rig::switched_off(&mut rx)`
  as a `select!` branch next to the work. Live flags: hold
  `handlers::live_flag_guard` / `rig.begin_delivery_start()` until the flag is written,
  or an off can land between the live-event check and its commit.
- **Off is two-phase** (`begin_off` -> `OffPending::commit`): the pending off already
  refuses starts but publishes nothing, so a refused off (a live event) never reaches
  the ingest. Dropping `OffPending` abandons it.
- **The switch is BUILT in the stored state** (`AppState::new_with_rig_state`, read
  from table `rig_state` before AppState exists). Never create it `On` and set it
  later: the OBS client spawned inside `AppState::new` would dial once.
- **`PUT /api/state` applies inside a spawned task holding the change slot**
  (`try_begin_change`), so a dropped request cannot split DB and memory state.
- **Both routes are LAN-only** on top of the access gate (`access::classify` ==
  `Local`): 403 `lan_only` even with a valid Access JWT.
- `health`/`problems` come only from signals `/api/v1/status` already has
  (`rig_contract::judge`); no new probes. `machine`: `/etc/mediabox/machine.json`,
  else config `rig.machine`, else omitted, never the hostname.
- **During an event the stream PC must stream AND record (#473, dcontroller#294).**
  `judge_event`: while a real event (receiving or delivering, name not `E2E-`)
  runs, OBS not answering / not streaming / not recording each make `health`
  `bad` with a problem naming the event (a deliberate stop says so). Outside an
  event OBS is not judged. The facts are service fields: `event_live`,
  `obs_streaming`, `obs_recording` (the last two absent without an OBS
  connection). Read-only: restreamer never starts a recording. `ArrivalWatch`:
  OBS says it streams but the event's received bytes stand still for 20 s, seen
  between two status reads, is `bad` too.
- **Tests:** the real ingest listener off/on (`inpoint_loop_tests.rs`), the real OBS
  client against a TCP listener that never completes the handshake
  (`obs_rig_gate_tests.rs`, only an off can end that connection), the probe against
  wiremock with a 20 ms period (`internet_probe.rs`).
