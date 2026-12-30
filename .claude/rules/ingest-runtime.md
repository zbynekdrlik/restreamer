---
paths:
  - "crates/rs-runtime/src/ingest_runtime*.rs"
  - "crates/rs-runtime/src/ingest_priority*.rs"
  - "crates/rs-runtime/src/inpoint_service*.rs"
  - "crates/rs-runtime/src/orchestrator.rs"
  - "crates/rs-endpoint/src/disk_pressure.rs"
  - "crates/rs-inpoint/src/flv_chunker_drain_tests.rs"
  - "crates/rs-inpoint/src/media_receiver.rs"
  - "crates/rs-inpoint/src/rtmp_server.rs"
  - "crates/rs-core/src/stable_since*.rs"
  - "crates/rs-core/src/ingest_gaps.rs"
  - "crates/rs-inpoint/src/ingest_gap*.rs"
  - "crates/rs-inpoint/src/media_receiver_gap_tests.rs"
  - "crates/rs-inpoint/clippy.toml"
---

# The dedicated ingest runtime and the Windows priorities (#368)

OBS drops frames when its RTMP send stalls for more than ~700 ms. Whatever
runtime polls the xiu session tasks decides whether that happens. On the
app-wide runtime, two ~5-7 s stalls on 2026-10-04 cost 416 frames.

## Topology

- `InpointService::start` (the orchestrator's only way to start the inpoint)
  starts an `IngestRuntime`: a `current_thread` tokio runtime driven by ONE
  `std::thread` named `restreamer-ingest`. Its blocking pool is
  `restreamer-ingest-io`.
- `run_inpoint_loop` (bind probe, restart, crash backoff, heartbeat) stays on
  the MAIN runtime. It only spawns the RTMP server onto the ingest handle.
  Everything the server spawns follows it: xiu `ServerSession`s, the
  streams hub, `MediaReceiver`, the chunker's `tokio::fs` writes.
- Chunks and events cross to the main runtime through the existing tokio
  channels, which work across runtimes. Never `Handle::current()` or
  `tokio::spawn` main-runtime work from the ingest path, and never make the
  ingest path await something only the main runtime drives.
- **Never share an awaited lock between the ingest path and the API.** The
  publisher-stable cell (`rtmp_stable_since`) is `rs_core::stable_since::
  StableSince`: one `AtomicI64` of nanoseconds from an `Instant` anchor
  (monotonic, never wall-clock), `i64::MIN` = no publisher. Its methods are
  synchronous, so `InpointState::mark_connected`/`mark_disconnected` are too.
  It used to be a tokio `Mutex` that API handlers also locked: while an API
  task held it, a connecting publisher's first frame waited the whole hold
  (3.0 s in the RED test), and a session shorter than the hold was LOST,
  because the receiver subscribes only after `mark_connected` returns.
  Frames that arrive before the subscription are not buffered.
- **A stop must never be lost before the server subscribes.** The loop
  stops the server with `shutdown.send(())` and then `handle.await`s it.
  `RtmpServer::new` keeps the first receiver of its shutdown channel, and
  `serve()` uses it. Before the fix, `serve()` subscribed only after the
  bind on the ingest runtime, so a stop sent earlier went nowhere. The await
  then hung forever, and `stop_shuts_the_ingest_runtime_down` timed out
  about 1 run in 12 on dev2. Never subscribe to a stop signal lazily inside
  a task that someone else spawns and then awaits.
- **The sessions end with the server that accepted them (#491).** Each runs in
  its own task and ends when the `watch` sender in `serve` is dropped. They
  used to live on: the publisher sent into a hub that was gone, saw no error
  and never came to the next server, while `is_connected()` stayed true. No
  `JoinSet`: an abort drops the session on the ingest thread (see
  `retire_session`).
- `RtmpServer::serve`'s own `flush()` runs on the ingest runtime when the
  server stops. The loop's `flush()` afterwards (main runtime) finds the
  buffer empty.
- `InpointService::stop` does three things in order.
  1. It waits for the loop.
  2. It waits up to 5 s for the chunker's background writes
     (`FlvChunkSink::wait_for_writes`). Shutting a runtime down CANCELS its
     tasks, so a chunk still being written would never be reported. No report
     means no DB row and no upload.
  3. It shuts the ingest runtime down through `spawn_blocking`, because
     joining a thread must never block an async worker.
- Dropping an `IngestRuntime` also stops it (its stop sender drops).
- `IngestRuntime::shutdown` waits at most 15 s for the thread and returns
  whether it joined. A wedged thread does not hang THAT join. But `stop()`
  first awaits the supervision loop, which awaits the server task without a
  limit, so a wedge while the server runs still holds `stop()`. The tray's
  quit calls `exit(0)` after 500 ms anyway.
- If the ingest runtime cannot start, `InpointService::start` runs the
  server on the app runtime and logs an error. The service stays up
  (#106: degraded beats dead).

## Local players: the session drop and the queue limit (#368, 0.29.51)

- **xiu gives every RTMP subscriber an UNBOUNDED queue.**
  - The operator's VLC on stream.lan (`rtmp://127.0.0.1:1234/live`) read slower
    than real time, and its queue grew to 8 GB.
  - Closing VLC dropped the finished `ServerSession` ON `restreamer-ingest`, and
    tokio's `Rx::drop` frees every queued frame. That stalled the ingest for up
    to 7 s, so OBS dropped 117 frames (2026-10-18).
  - Signature: a `ProcessStall` on the ingest runtime only, starting at
    `RTMP session ended … bytes writer error` and ending at the hub's
    `unsubscribe`, with Restreamer's private memory collapsing across it.
- `accept_loop` hands every finished session to `retire_session` (a
  `spawn_blocking` drop). Never let a session or a frame receiver drop on the
  ingest thread.
- `vendor/rtmp` is xiu rtmp 0.6.5 with `Common::play_queue_limit`, patched in
  through `[patch.crates-io]` in BOTH the workspace root and
  `src-tauri/Cargo.toml`. A `[patch]` applies only in the root of a build, and
  the exe/.deb are built from src-tauri.
  - `RtmpServer` sets `PLAY_QUEUE_LIMIT_FRAMES` (2000) on every session. A
    player past it ends with `PlayQueueOverflow`; it is logged on the
    `RTMP session ended` line.
  - The hub replays the GOP so far into a new player's queue BEFORE it
    answers the subscription. xiu records that count (`play_replayed`), and
    those frames count on top of the limit. Without that, a long keyframe
    interval cut every new player on its first frame.
  - **The queue check alone does not catch a player that stops reading.**
    The write to it blocks forever, so the loop never returns to the check
    while the hub keeps queueing. Every play write is bounded by
    `PLAY_WRITE_STALL` (10 s, vendor), and the session ends with
    `PlayerStalled`.
  - A very slow reader (~80 KB/s against 16 Mbit/s) hits the stall too: one
    ~1 MB keyframe write takes longer than 10 s.
  - `with_play_queue_limit` exists for tests.
  - See `vendor/rtmp/VENDORED.md`. The vendor dir is excluded from the
    workspace, and its `Cargo.toml` allows `non_local_definitions`.
- Test: `crates/rs-inpoint/tests/slow_player_e2e.rs`.
  - A real CBR ffmpeg publisher, and an in-process player (xiu
    `SimpleHandshakeClient` + `NetConnection`/`NetStreamWriter`) that plays
    and never reads, with a 4 KB receive buffer.
  - Its socket is `try_clone`d BEFORE `TcpIO` takes it, so the test can read
    it later.
  - The verdict is read from the server's own `RTMP session ended … <reason>`
    log line (a tracing writer captured once per test binary), NEVER by
    reading the player's socket. Reading unblocks a stalled write, which is
    how the first version passed while the stall case was still broken.
  - The queue-limit test paces its reader at ~1 MB/s (half the stream), so
    no write stalls, and it asserts the player read >= 2 MB before the cut.
    The stall test never reads before the verdict. Only it uses a 4 KB
    receive buffer: a tiny buffer also slows a "slow" reader to ~200 KB/s.
  - Every test publishes its own stream name, and a verdict counts only with
    `stream=<name>,` in the line. The captured log is global to the binary,
    and tests run in parallel.
  - The mid-GOP test (10 s GOP, joins 6 s in, limit 50) must NOT be cut.
  - The whole-function mutants of `serve`/`accept_loop` are killed only by
    these integration tests: never run that crate's mutants with `-- --lib`.

## Priorities (Windows)

- The task runs at `-Priority 4` (Normal) from `install.ps1` AND from the CI
  deploy step. Both unregister and re-register the task every run.
  `install_script_defaults.rs` pins both.
- `apply_process_priority` at `ServiceCore` startup raises a process still
  below Normal (a task registered before #368) and switches EcoQoS throttling off. It NEVER raises above
  Normal: stream OBS runs BelowNormal (camera-box's domain).
- Task priority 7 also sets memory priority 2 (LOW) and I/O priority 1
  (Low) (measured on stream.lan, #368 issuecomment-6012351712), so startup
  restores those too (`apply_level`, issuecomment-6013075985):
  - memory: `SetProcessInformation(ProcessMemoryPriority)`, from windows-sys;
  - I/O: `NtSetInformationProcess(ProcessIoPriority = 33)`. windows-sys 0.61
    has no `NtSetInformationProcess` (and `NtQueryInformationProcess` only
    behind a WDK feature), so both are declared in a
    `#[link(name = "ntdll", kind = "raw-dylib")]` block in
    `ingest_priority_windows.rs`. No import library is needed.
  - Each level is raised only from a KNOWN value below Normal
    (`ProcessLevel::action`): never lowered (I/O High/Critical stays), never
    above Normal. It is read back after the set. The startup line shows
    before and after, and warns when a read failed, the set was refused, or
    the value did not reach Normal.
- Only the `restreamer-ingest` thread gets `THREAD_PRIORITY_HIGHEST`. It is
  raised ON that thread (`SetThreadPriority(GetCurrentThread())`), before
  its runtime is built.
- Decisions live in `ingest_priority.rs` behind `PriorityOs`, tested with a
  fake. `ingest_priority_windows.rs` holds only the kernel32 calls and is
  in `.cargo/mutants.toml` `exclude_globs`.
- Type-check the Windows branch from Linux with a scratch crate that pulls
  only `ingest_priority.rs` in through `#[path]` (deps: `log`, `windows-sys`
  0.61.2 with `Win32_System_Threading`), then
  `cargo +1.99.0 clippy --offline --all-targets --target x86_64-pc-windows-msvc -- -D warnings`
  (needs that toolchain's `x86_64-pc-windows-msvc` std target).

## Blocking calls stay off async workers

`disk_pressure::VolumeSampler` runs `sysinfo`'s volume enumeration with
`spawn_blocking` and waits at most 5 s. A timed-out enumeration stays in
flight, and the next sample waits for that same one: one stuck blocking
thread, never one per tick. Do the same for any new blocking call.

## No blocking call can land in rs-inpoint (clippy guard)

`crates/rs-inpoint/clippy.toml` bans (`disallowed-methods`) `std::thread::sleep`,
`std::fs` sync IO, std `Mutex`/`RwLock` locks, blocking std channel receives,
thread joins, blocking std net calls, nested `block_on`/`block_in_place`, and
tokio's `blocking_*` methods. Clippy `-D warnings` fails on any of them.
- Clippy reads only the NEAREST clippy.toml, no merge: the root thresholds are
  repeated there. Change both together.
- `#[tokio::test]` expands to `Runtime::block_on`, so every test module with a
  tokio test trips the guard. The test modules allow it on their `mod`
  declaration with a `reason` (flv_chunker tests + drain tests,
  media_receiver tests and children, rtmp_server tests,
  `tests/rtmp_server_e2e.rs`). A NEW test module with `#[tokio::test]` needs
  the same allow; production code never gets one.
- Call sites in THIS crate only: a blocking call inside rs-core or xiu is
  not seen. The two on the ingest path were fixed by hand: `LogBuffer::push`
  (every tracing call) uses `try_lock` and counts a dropped entry instead of
  waiting for an API `recent()` copy; the stall probe's `ProbeAck` is atomic.
- Proven on dev2 (#368 lane c): a scratch `std::thread::sleep` in
  `MediaReceiver::on_frame` failed `cargo clippy -p rs-inpoint --lib -- -D
  warnings` with `use of a disallowed method`.

## Ingest frame-gap metric (#368 observability lane)

`ingest_gap.rs` (rs-inpoint) measures every media frame in `on_frame`:
- arrival gap >= 300 ms (any media frame) -> logged + counted;
- video source-ts delta > 1.5 measured frame intervals -> OBS dropped
  `round(delta / interval) - 1` frames before sending. The interval is the
  median-filtered window mean until 32 deltas are counted, then the
  cumulative mean since the subscription (cancels 29.97 fps' 33/34 ms
  rounding). Warm-up deltas never enter the cumulative mean. A backward step or one > 30 s is a
  discontinuity: re-based, never counted.
- `reset_session()` in `begin_session` (a new publisher: everything starts
  over); `reset_subscription()` on every accepted subscription forgets only
  the video timeline. The arrival clock survives a re-subscription, so a
  FRAME_TIMEOUT stall plus its re-subscription is ONE measured gap of 30 s+
  (#368 review: resetting it there lost the biggest dropout of all). The
  audit throttles survive both.
- A replayed AVC sequence header (`data[1] == 0`, ts 0 from OBS) counts as an
  arrival but is never a video step: `note_gaps(None)`.
- The count is exact once the cumulative mean has taken over (32 normal
  deltas); before that a jump of 100+ frames can be off by one, and drops
  during the 8-delta warm-up show only as an arrival gap.
- `frame_interval_us` goes back to 0 at `end_session`. The wall clock is
  read only for a frame with an incident (`on_frame` takes a closure).
- Counters: `InpointState::ingest_gaps()` atomics (lock-free, the API reads
  them on `/status` as `inpoint.details.ingest_gaps`). Rows: `IngestFrameGap`
  (Warn, Inpoint), one `AuditThrottle` per kind (10 s), aggregates flushed on
  the first frame after the interval or at `end_session`.
- The `stream` parameter is generic `&S: Display + ?Sized`, so the per-frame
  path never allocates; the identifier is stringified only into a row.

## Testing

- `inpoint_service_tests.rs` drives the inpoint as the orchestrator starts
  it, with an in-process `RtmpPusher` publisher on its own thread and
  runtime. It observes the chunker through an injected `WallClock`: the
  chunker reads it at every chunk boundary, on the thread that processes the
  frames, so the clock's call log gives both WHEN and WHICH thread. With
  `CHUNK = 50 ms` and a keyframe every 33 ms there is a clock read every
  ~66 ms while frames flow.
- Starve the main runtime with `std::thread::sleep` tasks, never with CPU
  hogs. `cargo test` runs a crate's tests as threads of one process.
- These tests pick a port by bind-0-and-drop, because the inpoint binds by
  address (as in production). Never use a fixed port.
- **Prove a restart reached the NEW server.** A publisher that connects just
  before the old server stops publishes into nothing. So wait until the loop
  has TAKEN the request: `restart_tx.capacity()` is back to
  `max_capacity()`. Then count only frames processed 300 ms after that, and
  retry the publish if there are none.
- **A deterministic write in flight:** give the chunker a fixed `WallClock`,
  so the chunk file name `chunk_<ms>_<index:06>.bin` is known. Then `mkfifo`
  that path (Unix only). The write blocks until the test opens the read end
  (`stop_still_reports_a_chunk_that_is_being_written`,
  `flv_chunker_drain_tests.rs`).
- **Prove the ingest never waits for the API side**
  (`ingest_never_waits_for_an_api_task_holding_the_stable_since_cell`):
  1. Run a short warm-up session, then let it settle for 500 ms, so no read
     from its last chunk lands in the measured window.
  2. Have an API-side task on the main runtime take the shared cell and stay
     in the "handler" for 3 s.
  3. Publish a session LONGER than that hold. If the session is shorter,
     the old bug shows as a lost session, not as a measured wait.
  4. Assert that the first processed frame comes within 1 s of the connect.
- **Prove that a stop JOINED the thread**, not only dropped it: a 300 ms
  `spawn_blocking` task on the ingest handle must be finished when `stop`
  returns. `is_ingest_running()` is false either way, so it proves nothing.
- A test-only accessor in production code gets `#[cfg(test)]`. Otherwise
  clippy `-D warnings` fails on dead code (`is_ingest_running`,
  `VolumeSampler::with_timeout`).
- clippy's `too_many_arguments` already fires at 7 parameters. Fold related
  settings into a struct (`VolumeSampler` carries the probe and the interval).
