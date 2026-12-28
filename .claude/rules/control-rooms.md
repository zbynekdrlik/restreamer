---
paths:
  - "crates/rs-api/src/control_room/**"
  - "leptos-ui/src/components/control_room.rs"
  - "leptos-ui/src/api/control_rooms.rs"
  - "e2e/control-rooms.spec.ts"
  - "e2e/hls-cors-hook.unit.spec.ts"
  - "src-tauri/src/native_dialog.rs"
  - "crates/rs-core/src/native_picker.rs"
---

# Control rooms: the YT/FB tabs in the dashboard (#388)

- **Shape.** One box-hosted Chrome (debugging port `127.0.0.1:9231`, user-data-dir
  `<data_dir>/browser-profiles/control-rooms`). It starts on the first `open`, and it
  survives a Restreamer restart on purpose: the next start reuses it, logins included.
  - Windows: a real window parked at -32000,-32000.
  - Linux: Chrome draws on Restreamer's own `Xvfb :93`, so the kiosk screen and tint2
    never show it. The .deb `Depends: xvfb`.
  - Linux under systemd (`INVOCATION_ID` set): Chrome and Xvfb start through
    `systemd-run --user --scope --collect`. The unit's `KillMode=control-group`
    otherwise kills them on every `systemctl --user restart restreamer`, and all
    room tabs close (stream-pp, 0.29.41). The handover run exits at once and needs
    no scope. Do NOT set `KillMode=process` on the unit: Restreamer's ffmpeg
    children must die with it.
  - If systemd-run itself fails before the program is up (no user manager or
    bus: its own `Failed to connect to bus` / `Failed to start transient scope
    unit` lines), a warning carries the line and the program starts directly.
    Any other non-zero exit is the program's own (with `--scope` systemd-run
    becomes it): it stays scoped, and is never restarted in the service cgroup. Chrome and Xvfb stderr go to
    `<data_dir>/browser-profiles/{chrome,xvfb}.stderr.log` (truncated per start;
    read them first when a room never comes up).
  - Chrome and Xvfb run at `--nice=10` (#465), so OBS and the program ingest win a short
    CPU. The renderers put themselves back to 0 (stream-pp, 28.12.2026), the gpu-process and
    the browser process, which do the capture, stay at 10. Chrome moves its browser process into its own `app-com.google.Chrome-<pid>.scope`
    (renderers and gpu-process stay in ours): a scope property such as `CPUWeight` or
    `MemoryMax` does not cover that one process. A new launch option applies only at the
    next Chrome start.
  - `RESTREAMER_CHROME` overrides the binary. stream-pp uses the system
    `google-chrome-stable`, installed by camera-box setup-strih step 16j.
- **Memory (stream-pp OOM, 2026-10-14).** Each room tab costs ~500 MB; 7 tabs (4.4 GB)
  plus no swap on the box made the OOM killer hit strih OBS and Chrome, and
  restreamer.service (`OOMPolicy=stop`) died with its in-cgroup Chrome. Now:
  - Chrome's scope carries `CHROME_SCOPE_PROPS`: MemoryHigh=3G, MemoryMax=3584M,
    OOMPolicy=continue. An OOM stays inside Chrome (a renderer dies);
  - at most `MAX_LIVE_ROOMS` (4) room tabs are open. `open()` updates `TabMap.recent`
    and closes the least recently viewed beyond that. A tab Chrome refuses to close
    stays tracked and is closed on a later view.
- **Each room reopens at its last page.** The relay reports every main-frame URL:
  `Page.frameNavigated` plus `Page.navigatedWithinDocument` (YT Studio is an SPA; a page
  target's id is its main frame id). `remember_url` keeps only `https://studio.youtube.com/*`
  and `facebook.com/live/producer*`, never sign-in or picker pages. The URL is stored in
  `control-room-tabs.json` (`url`) and dropped when the account is edited.
  - A page's Live Producer runs on `business.facebook.com/live/producer/<id>`. Until
    0.29.50 it was never stored, so a reopen loaded a stale `www` producer URL and
    showed the profile's timeline target, not the page (FB-Poprad, 2026-10-19).
  - A reopen happens more often than it seems: a Chrome restart (a new launch flag
    needs one), an OOM, a reboot. Before restarting the room Chrome, record each open
    room's live URL from `:9231/json/list`. Compare after reopening it with
    `POST /api/v1/control-rooms/{id}/open`.
- **One Google profile = ONE active YouTube channel identity.** A second brand channel
  in the same profile gets "Select a channel" or "Oops, you don't have permission"
  (probed 2026-10-13).
  - So every destination has its own profile (`dest-<id>`), FB too. A shared FB
    account profile made one room's sign-in change every FB room (2026-10-14). A room
    still open in a profile it no longer owns is closed and reopened in its own.
  - A missing profile is CLONED from a signed-in profile of the same account and
    service (`acct-*`, or another room's `dest-*`; caches skipped). On YouTube the
    operator then only clicks "Switch account" and picks the channel.
- **Account mapping** lives box-local in `<data_dir>/control-rooms.json`, keyed by
  endpoint id. It holds emails, so it never goes in the repo. Set it with
  `PUT /api/v1/control-rooms/{id}/account`, or from the room's "Zmeniť účet".
- **Linux cookies need `--password-store=basic`.** The kiosk has no keyring. A profile
  copied between user-data-dirs keeps its SID.
- **A profile's own startup window adds `about:blank` / `chrome://newtab/` tabs** next
  to the requested URL. `new_target` skips them; never take the first new page blindly.
- **Clone BEFORE `ensure_running`.** Chrome starts in its `Local State`
  `profile.last_used` and creates that directory when it is missing. A clone
  checked after the start then sees the directory and skips, and the room opens
  signed out (stream-pp, 2026-10-14).
- **Only `acct-*` profiles carry a session.** On stream-pp the spike's `dest-*`
  were never signed in. To check, count the `SID` (Google) or `c_user` (FB) rows
  in `<profile>/Cookies` with python's sqlite3 (the box has no `sqlite3` CLI).
- **Files into a room (thumbnails, #399).** The relay turns on
  `Page.setInterceptFileChooserDialog`. A `Page.fileChooserOpened` goes to the
  dashboard as `{t:file-chooser}`, which shows a bar with a real `<input type=file>`:
  an automatic picker needs a user gesture that WebKitGTK may not grant.
  - The dashboard sends `{t:file,name,b64,x,y}` from the bar, from a drop on the canvas,
    or from an image or file pasted with Ctrl+V.
  - The relay caps it at 20 MB and makes the name one safe path component. It writes
    the file to `<data_dir>/browser-profiles/uploads/<uuid>-<name>`; files older than
    1 h are pruned on each upload.
  - A pending chooser then gets `DOM.setFileInputFiles` on its `backendNodeId`.
    Otherwise the file is dropped at (x, y) with `Input.dispatchDragEvent`
    (dragEnter/dragOver/drop, `data.files`).
  - The relay answers `{t:file-done,name,how}` or `{t:file-error,error}`. The room
    WebSocket allows 32 MB messages AND 32 MB frames: a browser sends each message as one
    frame, and tungstenite's 16 MiB frame default dropped the room on a file over ~12 MB.
  - A main-frame navigation ends a pending chooser (its input is gone with the old
    document): the relay sends `{t:file-chooser-closed}` and the room hides the bar.
  - Decoding and writing a file run in `spawn_blocking`, so a 20 MB upload never stalls
    the frames.
  - **On the box's own screen the box's dialog opens at once (#414).** The kiosk
    operators never found the bar's second button (7 clicks on "Upload thumbnail" in
    4 s, stream-pp 2026-10-21).
    - The desktop app installs its dialog into `rs_core::native_picker`
      (`src-tauri/src/native_dialog.rs`). On Linux it is our own GTK
      `FileChooserDialog` on the main thread: transient for, modal over and kept
      above the dashboard window. rfd's GTK backend (tauri-plugin-dialog) ignores
      the parent there, and the desktop portal cannot attach its dialog at all.
      Windows keeps the plugin's dialog, which takes the window as its owner.
    - The room socket hands the dialog to the relay only for a viewer on the box,
      `access::is_genuinely_local` (loopback peer, no proxy header), via
      `handlers::viewer_picker`. A notebook or the tunnel never opens a dialog on the
      box's screen.
    - The relay opens it only for a chooser that followed THIS viewer's own click or
      key within 3 s (`kiosk_picker::opens_box_dialog`, `is_own_press`). It never
      opens for the page by itself or for a second viewer of the same tab.
    - One dialog serves the whole box: the `ControlRooms::dialog_open` flag is
      shared by every relay. A chooser while the dialog is open shows the bar, so
      the operator never gets nothing.
    - `spawn_pick` holds the page and the viewer only weakly. A relay that ends with
      the dialog open lets its CDP session go at once, and a late pick goes nowhere.
    - The picked file goes into the chooser BY ITS PATH (`DOM.setFileInputFiles`, no
      upload), answered with `{t:file-done,how:"picker"}`. A cancel sends the bar.
    - Never take a PATH from a dashboard message instead: any client could then make
      Chrome upload any file of the box (the config holds credentials).
    - The dashboard window loads `http://127.0.0.1:8910` as a REMOTE page with no
      Tauri IPC (`window.__TAURI__` is undefined there; only the E2E's tauri-mock
      sets it). So GUI-side help for the dashboard goes through the backend, as here.
    - Chrome's OWN chooser (interception off, no viewer attached) goes through the
      desktop portal with an empty parent (`Unhandled parent window type`): its
      dialog lands somewhere on `:0`, unattached.
- **YouTube Studio's live preview needs the HLS hook (#415).** Chrome 151+ plays HLS
  natively and refuses segments from another origin than the manifest unless the
  media element asked in CORS mode ("insecure media request",
  `hls_network_access_impl.cc`; reported over CDP only as
  `DEMUXER_ERROR_COULD_NOT_PARSE` <- `HlsDemuxerStatus::Network read error`). Studio's
  manifest is on `www.youtube.com/api/manifest/hls_*`, its segments on
  `rr*.c.youtube.com`, and its `<video>` had no `crossorigin`: the preview sat at
  `0:00 / 0:00` (player state 3, `readyState` 0) forever.
  - `page_hooks.rs` installs `hls_cors_hook.js` next to the copy hook: on YouTube
    pages an element whose `src` is such a manifest gets `crossOrigin =
    'use-credentials'` (YouTube answers ACAO `https://studio.youtube.com` + ACAC true;
    a segment without cookies is 403, so `anonymous` would fail).
  - In the page already open (a room's first document, a tab that outlived a
    restart) the hook repairs a preview whose manifest was set before it came: CORS
    mode, then `load()`. An element it marked gets its own mode back when it gets
    another source.
  - `--disable-features=BuiltInHlsPlayer` does nothing since M145 (the flag is gone);
    hiding HLS from `canPlayType` makes Studio show "An error occurred".
  - To diagnose a room's media: a second CDP client on the page
    (`websocket-client` with `suppress_origin=True`, Chrome rejects the Origin
    header) with `Media.enable` shows `playerErrorsRaised`; the player's
    `getPlayerState()`, `getStatsForNerds()` and `getPlayerResponse().streamingData`
    are readable with `Runtime.evaluate`. Read-only on a production room.
  - `e2e/hls-cors-hook.unit.spec.ts` runs the same file in Chromium on a routed
    `studio.youtube.com` page.
- **Popups.** Studio "Switch account" opens `youtube.com/account` in a new tab.
  The relay polls `Target.getTargets` for tabs whose `openerId` is the room tab,
  navigates the room tab there, and closes the popup.
  - **Except a popup with `canAccessOpener: true`** (a `window.open` popup; a
    `noopener` tab is false, verified on Chrome 155). Google's "Overte svoju
    totožnosť" challenge hands its proof back to `window.opener` from
    `studio.youtube.com/reauth`; moving it into the room tab destroyed the opener and
    the flow hung on "Spracúva sa. Čakajte." forever (#405). The relay shows such a
    popup in place, one `relay_tab` session per shown tab, until it leaves the target
    list, then shows the tab under it again (popups stack: Google's flow can nest). A
    popup that lands on a room page is handed to the tab under it. `/reauth` is never
    remembered. The pure decisions live in `popups.rs`.
  - The dashboard gets `{t:"popup",open}` and shows "Zavrieť okno a späť na
    stránku" (`{t:"close-popup"}`): a popped-out chat never closes itself.
  - A popup the room is done with (closed, handed over, left, or unattachable) is
    never shown or moved again, so a refused `Target.closeTarget` cannot loop. A room
    closed at `MAX_LIVE_ROOMS` takes its popups with it (`opened_by`).
  - Test harness: `FakeChrome` closes a page's socket when the page leaves the
    target list, like Chrome, so the real return path (the popup's socket ends) is
    what the relay tests exercise. `refuse_attach` / `attaches` cover attach failures.
  - To see what a room shows without the dashboard, screenshot its tab over CDP on the
    box (`Page.captureScreenshot` on `ws://127.0.0.1:9231/devtools/page/<id>`; the
    box has python `websocket-client`). Chrome's own sign-in bubble
    (`chrome://signin-dice-web-intercept...`) is a separate target the viewer never
    sees; it is harmless.
- **Rooms nobody views are hidden (#407).** The control-room Chrome renders in software
  through ONE compositor thread (gpu-process; `gpu_compositing: disabled_software`,
  llvmpipe). Without a window manager no window is ever occluded or minimized, so every
  open room kept decoding and compositing its live previews. On stream-pp, 2026-10-18,
  the thread ran at 100 % and the shown room dropped 56 % of its frames.
  - `visibility.rs`:
    - `ShownTabs` counts the tabs relays show now, from all viewers: the kiosk and a
      notebook may watch two rooms at once.
    - `to_hide` returns every opener-less web page nobody shows; popups are the
      room's business.
    - `hide_if_visible` runs `Runtime.evaluate document.visibilityState`; a
      `visible` page gets `Page.setWebLifecycleState frozen` then `active`. Hidden,
      but its JS runs on, so a sign-in popup can still `postMessage` its opener.
  - The relay sends `Page.setWebLifecycleState active` (idempotent),
    `Page.bringToFront` and `Emulation.setFocusEmulationEnabled {enabled:true}`
    on attach.
    - The `active` covers a hide that froze the page but failed its `active`;
      without it the room would stay dead for the next viewer.
    - `hide_others` and the leave-hide re-check `is_shown` right before freezing.
      A viewer may open the room meanwhile.
    - It hides the others only when the bringToFront REPLY arrives (`front_id` in
      the page reader), because activation re-shows the window it leaves.
    - A viewer leaving (`TabEnd::Over`) hides its room unless another relay still
      shows it.
  - **What did NOT work** (dev2 spike): `setWindowBounds` minimized or off-screen
    (no WM: still visible); `active` alone or `setDeviceMetricsOverride` to show a
    hidden page. `startScreencast` on a hidden page gives one stale frame, then 0 fps.
  - **`--disable-back-forward-cache-for-web-sockets`** (`launch_args`): without it, a
    freeze closes every WebSocket of the page (code 1006); the page reconnects when
    shown. It applies only at the next Chrome start, since Chrome survives
    Restreamer restarts.
  - Measured on dev2 under load: the shown room dropped 46.5 % of frames before, 5.1 %
    after, and the screencast went from 34 to 51 fps. The rest of the gpu-process load is
    the screencast capture itself (~65 points) and JPEG encoding in the browser process.
  - **Windows** has urgent tab discarding: a hidden room may be discarded under memory
    pressure and reload when shown. This is not measured.
  - Tests: FakeChrome `visibility` answers `Runtime.evaluate`;
    `relay_visibility_tests.rs`; `visibility_tests.rs`.
- **Frames are paced by the viewer.** Chrome sends the next screencast frame only after
  the last one is acked. The relay acks when the dashboard reports `{t:drawn}` after
  drawing, never on queueing: acking on queueing let a playing video (a YouTube seek, a
  freshly opened tab) flood an unbounded queue, and the room froze (stream-pp,
  2026-10-14).
- **A room nobody touches is watched by screenshots (#465, `pacing.rs`).** While a page
  moves, a running screencast costs ~1.6 cores on stream-pp (q75, 1920x1000, 30 fps),
  against 0.3 for the visible page alone. Chrome captures EVERY frame of the whole page
  in the gpu-process (~45 points) and only then drops what it does not send, so
  `everyNthFrame`, a smaller `maxWidth`, a lower quality or a late ack save only the JPEG
  encoding (browser process) and never get under ~80 %. Only stopping the screencast, or a
  smaller viewport, saves the capture.
  - **Live** = the screencast. After 10 s without any message of the viewer but `drawn`,
    and only while at least 8 frames came in 2 s, the relay stops it and asks for
    `Page.captureScreenshot` (same size, q75), at most 5/s, the next one only after the
    last was drawn: ~0.6 core. The first mouse or key message starts the screencast again.
  - A page that (almost) stands still, fewer than 4 new pictures in 2 s, gets its screencast
    back: there it costs next to nothing, screenshots would not. An unanswered, refused or
    never drawn screenshot also goes back to the screencast.
  - A tab with a second viewer keeps the screencast: a screenshot puts the viewport of its
    own session on the page for a moment, under the other viewer's clicks.
  - Chrome puts the viewport of the moment it was ASKED back when a screenshot is done. A
    resize meanwhile is sent again with the answer (`Shot::resized`).
  - `Pacer` decides (pure, own clock in the tests), `Frames` sends. Never call
    `Page.startScreencast` elsewhere: `frames.restart()` keeps the two in step.
- **Restart a screencast with `Page.stopScreencast` + `Page.startScreencast`.** Chrome
  (155-157, checked live on 157) answers a start of a running one with "Screencast is
  already active" and does nothing: it goes on waiting for acks of its old frames (at most
  3 in flight). A restart that also forgot the undrawn frame froze the room for good.
  `playing_page` in `relay_pacing_tests.rs` follows these rules; the relay logs every
  request Chrome refuses.
  - `grep "(#465)" restreamer.log` shows every change of a room.
  - Measure a room's CPU per Chrome process type from `/proc/<pid>/stat`: Chrome rewrites
    its title, so `/proc/<pid>/cmdline` is ONE space-joined string. Use a tab of your own
    with a local page that plays a video, never the operator's room.
- **A cross-site navigation swaps the renderer.** The relay restarts the screencast on
  every main-frame `Page.frameNavigated` (older Chromes stopped it with the old renderer).
- **Drags (#419).** A `mouseMoved` must name the held button (`button` + the
  `buttons` bitmask, both whitelisted): Chrome drags a scrollbar thumb only then, a
  move with `button: none` is a hover. A press on the canvas keeps sending its moves
  and its release from `window` listeners once the pointer leaves the canvas.
- **Room sound (#420).** The room Chrome plays through pipewire-pulse to the box's ONE
  sink, `stream-operator-headphones` (camera-box's design, camera-box issue 1465: no
  extra sinks, loopbacks or WirePlumber rules from us; volume/mute = the page's own
  player). Chrome's audio service connects to PulseAudio once: after a pipewire-pulse
  restart it plays into nothing (`pa_operation is nullptr` in chrome.stderr.log). Every
  room open ends an audio service older than the newest pipewire-pulse
  (`audio_service.rs`); Chrome starts a fresh one on the next sound. Chrome clobbers
  its own `/proc/<pid>/environ`, so an empty environ there proves nothing. Check with
  a probe tab (`AudioContext` + oscillator at gain 0.0005, `userGesture: true`), then
  `XDG_RUNTIME_DIR=/run/user/1000 wpctl status`: a "Google Chrome" stream appears under
  Streams.
- **Relay.** Dashboard to Chrome carries only the whitelisted mouse/key fields, paste,
  `{t:copy}`, `{t:reload,hard?}` (`Page.reload`), `history.back()`, http(s)
  `Page.navigate`, and `{t:size,w,h}`. Anything else is dropped. Frames are JPEG binary
  messages.
- **Reload.** F5 or Ctrl+R sent as a CDP key never reloads: Chrome handles them in the
  browser UI, which `Input.dispatchKeyEvent` does not reach. The room catches F5, Ctrl+R
  (Shift = skip the cache) and its "⟳ Obnoviť" button as `{t:reload}`, and keeps their
  keyup local too. "↻" only reattaches the screencast.
- **Copy out of a room.** A copy inside the box Chrome lands in Xvfb's clipboard, which
  the operator never sees. The relay installs `copy_hook_source()` (new documents AND the
  open one) plus the `Runtime.addBinding` `__restreamerCopy`. The hook reports a `copy`
  event (page data, else the selection) and `navigator.clipboard.writeText` (Studio's
  "Copy" buttons). `Runtime.bindingCalled` then goes to the dashboard as `{t:clip,text}`
  (max 64 KB). Ctrl+C on the canvas sends `{t:copy}`: `execCommand('copy')` with
  `userGesture: true`. The dashboard tries `navigator.clipboard` (secure context only;
  `http://<box-ip>` is not one), then `execCommand`, and always shows the text with a
  "Kopírovať" button: a real click works where the automatic copy is refused.
- **Activity log (#466).** The PP crew "could not press Go live" (16.12.2026), and the
  log could not say what they pressed. `activity_hook.js` (installed like the copy hook,
  binding `__restreamerActivity`) reports a TRUSTED `pointerdown` (the viewer's own press;
  `composedPath()` finds the control inside Studio's shadow roots: aria-label, else its
  text, plus `disabled`/`aria-disabled`) and every dialog/alertdialog/alert/toast that
  becomes visible or goes away (a scan 1.5 s after a press and every 3 s while the page
  is visible; ~1-3 ms on a real Studio page, 2800 nodes). `activity.rs` turns each report
  into one line, `control rooms: tab <id>: viewer pressed "Go live" (ytcp-button,
  disabled) at x,y (#466)` / `page shows "..."` / `page closed "..."`; a native
  `alert`/`confirm`/`beforeunload` (`Page.javascriptDialogOpening`) is logged as blocking
  the page. Never a typed key or a field value (sign-in pages). Page text is quoted with
  escapes and cut at 300 chars, so a page cannot forge a log line. Read a room's story
  with `grep "control rooms: tab <id>"`; map the tab to its room from the open lines.
  `e2e/activity-hook.unit.spec.ts` runs the same file in Chromium.
- **The page viewport follows the dashboard canvas.** The canvas fills the window below
  it; its content size goes as `{t:size}` to `Emulation.setDeviceMetricsOverride`
  (scaled down to fit 2560x1600 keeping its aspect ratio, at least 320x240, re-applied
  after a navigation). One viewer per room: with two, the last resize wins. The screencast's
  maxWidth/maxHeight is that maximum, so frames arrive 1:1 with the canvas: big AND
  sharp. The Chrome window and Xvfb stay 1600x900; the emulated viewport may exceed them.
- **Tests.**
  - `control_room/*_tests.rs` use a fake CDP websocket page and a real axum relay.
  - The Playwright spec uses the mock's `/api/v1/control-rooms*` routes and a second
    noServer WebSocketServer, `/api/v1/control-rooms/ws`. Its fixture frame is
    `e2e/fixtures/control-room-frame.jpg`; an inline base64 JPEG trips the secret scanner.
- **`trunk build` writes to the repo-root `dist/`**, not `leptos-ui/dist/`; the mock serves
  that, so a stale or missing `dist/` means a stale UI. Re-run `trunk build` before Playwright.
