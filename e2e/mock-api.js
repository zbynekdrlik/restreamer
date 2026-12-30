// Mock API server for frontend E2E tests.
// Provides fake responses for all API endpoints used by the Leptos WASM frontend.
// Also serves the WASM dist/ and WebSocket for unified testing.

const express = require("express");
const cors = require("cors");
const path = require("path");

const app = express();
app.use(cors());
app.use(express.json());

// #377 broadcast-readiness bookkeeping, read by GET /api/v1/_test/ws-clients.
// The app's WS-connect path (leptos-ui/src/ws.rs `connect_with_backoff`)
// also runs `load_initial_state`, five SEQUENTIAL HTTP fetches whose
// responses overwrite store state a test broadcast may have set
// (`/status` -> inpoint_connected, `/delivery/status/cached` -> delivery).
// Its LAST fetch is `GET /api/v1/obs/status` (no mock route: it falls through
// to the SPA catch-all, which is fine, the client only needs it answered; a
// JSON route here would add a store write landing AFTER readiness).
// A page load is a document navigation (Accept: text/html, non-API path).
// Each socket gets a connection number; its `load_initial_state` is done
// once an `obs/status` arrives for the same page load with a connection
// number >= the socket's own (the chain starts right after
// `WebSocket::open`, and a WS reconnect re-runs it). See isWsClientReady().
let pageLoadSeq = 0; // incremented per document navigation
let wsConnSeq = 0; // incremented per WebSocket connection
let obsStatusMark = { pageLoad: -1, conn: -1 }; // the last `obs/status` arrival
app.use((req, _res, next) => {
  if (req.method === "GET") {
    if (req.path === "/api/v1/obs/status") {
      obsStatusMark = { pageLoad: pageLoadSeq, conn: wsConnSeq };
    } else if (
      !req.path.startsWith("/api/") &&
      (req.headers.accept || "").includes("text/html")
    ) {
      pageLoadSeq += 1;
    }
  }
  next();
});

// Serve the WASM frontend from dist/ for unified WebSocket + static serving
const distDir = path.join(__dirname, "..", "dist");
app.use(express.static(distDir));

// --- Mock data ---

// OAuth Device Flow state for the OAuthAuthorize E2E test.
// Keyed by label.  Each entry: { user_code, verification_url, status, channel_id }
let oauthGrants = {};
let oauthRows = []; // persisted rows returned by GET /api/v1/youtube/oauths
let oauthSuggestByEndpoint = {}; // #199: { endpointId: {oauth_id, owners, probed_ok} }
// #83: what GET /api/v1/text-check answers; a box without the key checks nothing.
const textCheckOff = {
  enabled: false,
  checked_at: null,
  problem: null,
  unread: [],
  checked: 0,
  broadcasts: [],
};
let textCheck = textCheckOff;

// Scenario selection — set by `POST /api/v1/_test/scenario` before page.goto.
// Supported values:
//   - "default" (initial state)
//   - "zero-endpoints"  — delivering_activated=true, endpoints=[]
//   - "last-endpoint"   — delivering_activated=true, 1 endpoint configured
//   - "rtmp-gate-tick"  — rtmp_stable_secs ticks from 0 upward on each /status poll
//   - "outage-rescue"   — 1 endpoint lifecycle="rescue" (survivable outage, calm blue UX)
//   - "outage-silent"   — the same outage on an endpoint that sends nothing instead of the clip (#455)
//   - "outage-attention" — 1 endpoint lifecycle="attention" (auth-reject, red, no calm banner)
//   - "source-ended"    — 1 endpoint lifecycle="ended" (#408: OBS stopped on purpose, grey, no banner)
//   - "fast-endpoint"   — a fast YT endpoint with skips, and a clean normal one (#437)
//   - "disk-warn"       — status.disk_pressure="warn" (amber DiskPressureBanner)
//   - "disk-critical"   — status.disk_pressure="critical" (red DiskPressureBanner)
//   - "s3-region-nonstandard" — status.s3_region_standard=false (red S3RegionBanner, #278)
//   - "ingest-skew"     — inpoint.details.ingest_skew_active=true (red IngestSkewBanner + gate, #354)
//   - "vps-orphan"      — status.vps_orphan_count=2 (amber VpsOrphanBanner, #352)
//   - "long-stream"     — status.long_stream_warning=true (amber LongStreamBanner, #84)
//   - "rtmp-bind-error" — inpoint.details.rtmp_bind_error set (red RtmpBindErrorBanner, #106)
//   - "no-rescue-video" — active event with rescue_video_url=null (amber NoRescueVideoBanner, #260)
//   - "rescue-video-set" — active event with a rescue_video_url set (NoRescueVideoBanner hidden, #260)
let scenario = "default";
let rtmpStableSecs = 999; // default: stream has been stable plenty long
let rtmpTickStartMs = null; // when the tick scenario started
// Explicit override set via POST /api/v1/_test/set-rtmp-stable-secs.
// When non-null, this takes precedence over the time-based tick and the
// default `rtmpStableSecs`. This is the race-free way for tests to
// control the RTMP-stable gate: parallel workers that reset scenario
// state cannot clobber a value another worker has pinned, because each
// test sets this explicitly between assertions.
let rtmpStableSecsOverride = null;

function currentRtmpStableSecs() {
  if (rtmpStableSecsOverride !== null) {
    return rtmpStableSecsOverride;
  }
  if (scenario === "rtmp-gate-tick") {
    if (rtmpTickStartMs === null) rtmpTickStartMs = Date.now();
    // Advance 15 simulated seconds per real second so the button
    // enables within ~1s of real time.
    const elapsedMs = Date.now() - rtmpTickStartMs;
    return Math.floor((elapsedMs / 1000) * 15);
  }
  return rtmpStableSecs;
}

function buildStatusResponse() {
  // The DEFAULT scenario simulates an IDLE dashboard (no RTMP connection,
  // no streaming event active) so the pipeline tests for "Disconnected" /
  // "RTMP Idle" / gray dots pass. Non-default scenarios opt into an active
  // RTMP stream by setting `scenario` via /api/v1/_test/scenario.
  //
  // `rtmp_stable_secs` is kept at its non-zero default (999s) even when
  // `rtmp_connected` is false so legacy tests that click `.start-btn`
  // without a WebSocket broadcast still pass the RTMP-stable gate. The
  // backend would never return this combination, but the Start button's
  // gate only reads `rtmp_stable_secs`, not `rtmp_connected`, so this
  // "loose" mock keeps pre-gate tests green without forcing every
  // `.start-btn` test to first broadcast an InpointStatus event.
  const rtmpActive =
    scenario === "zero-endpoints" ||
    scenario === "last-endpoint" ||
    scenario === "rtmp-gate-tick";
  // #231: disk-pressure level drives the dashboard DiskPressureBanner.
  let diskPressure = "ok";
  if (scenario === "disk-warn") diskPressure = "warn";
  else if (scenario === "disk-critical") diskPressure = "critical";
  // #278: s3_region_standard drives the dashboard S3RegionBanner.
  const s3RegionStandard = scenario !== "s3-region-nonstandard";
  // #354: ingest A/V-skew drives the IngestSkewBanner + the Start-Delivering
  // gate. The "ingest-skew" scenario feeds a large sustained skew.
  const ingestSkewActive = scenario === "ingest-skew";
  const ingestSkewMs = ingestSkewActive ? 25470 : 0;
  // #352: vps_orphan_count drives the dashboard VpsOrphanBanner.
  const vpsOrphanCount = scenario === "vps-orphan" ? 2 : 0;
  // #84: long_stream_warning drives the dashboard LongStreamBanner.
  const longStreamWarning = scenario === "long-stream";
  // #106: RTMP port-bind failure drives the RtmpBindErrorBanner.
  const rtmpBindError =
    scenario === "rtmp-bind-error"
      ? "Port 1234 is already in use by another process (PID 4321: inpoint_service.exe). RTMP streaming will not work until the conflict is resolved."
      : null;
  // #260: rescue_video_url on the active streaming_event drives the dashboard
  // NoRescueVideoBanner (no dedicated status scalar — the banner reads the
  // event that already rides on /api/v1/status). Two scenarios exercise the
  // discriminator: an active event with NO rescue video (banner shows) and one
  // WITH a rescue video (banner hidden — proving it keys on rescue_video_url,
  // not merely "an event is active").
  let streamingEvent = currentStreamingEvent();
  if (scenario === "no-rescue-video" || scenario === "rescue-video-set") {
    streamingEvent = {
      id: 99,
      name: "No-Rescue Test",
      received_bytes: 0,
      receiving_activated: true,
      delivering_activated: true,
      cache_delay_secs: null,
      rescue_video_url:
        scenario === "rescue-video-set"
          ? "https://s3.example/rescue.flv"
          : null,
    };
  }
  return {
    inpoint: {
      state: rtmpActive ? "connected" : "idle",
      details: {
        rtmp_connected: rtmpActive,
        rtmp_stable_secs: currentRtmpStableSecs(),
        ingest_skew_ms: ingestSkewMs,
        ingest_skew_active: ingestSkewActive,
        rtmp_bind_error: rtmpBindError,
      },
    },
    streaming_event: streamingEvent,
    disk_pressure: diskPressure,
    s3_region_standard: s3RegionStandard,
    vps_orphan_count: vpsOrphanCount,
    long_stream_warning: longStreamWarning,
    chunk_stats: {
      total_chunks: 42,
      pending_chunks: 3,
      sent_chunks: 39,
      in_process_chunks: 0,
      total_bytes: 52428800,
      buffer_duration_secs: 126.5,
    },
  };
}

// Mirrors the real backend's query (crates/rs-core/src/db/mod.rs::
// get_streaming_event): "prefer the event with receiving_activated=1,
// fall back to highest ID". Previously this was a scenario-keyed
// hardcoded object, decoupled from the actual `events` array mutations
// made by /activate, /start-stream, /stop-stream etc — so an event
// activated (not delivered) via /activate never showed up in /status's
// streaming_event, and the dashboard's auto-select effect (keyed off
// streaming_event) could never see it (#151).
function currentStreamingEvent() {
  if (events.length === 0) return null;
  const active = events.reduce((best, e) => {
    if (!best) return e;
    if (e.receiving_activated && !best.receiving_activated) return e;
    if (!e.receiving_activated && best.receiving_activated) return best;
    return e.id > best.id ? e : best;
  }, null);
  return {
    id: active.id,
    name: active.name,
    received_bytes: active.received_bytes,
    receiving_activated: active.receiving_activated,
    delivering_activated: active.delivering_activated,
    cache_delay_secs: active.cache_delay_secs,
    rescue_video_url: active.rescue_video_url,
  };
}

let events = [
  {
    id: 1,
    name: "Sunday Service",
    received_bytes: 52428800,
    receiving_activated: false,
    delivering_activated: false,
    cache_delay_secs: null,
    created_from: null,
    rescue_video_url: null,
  },
  {
    id: 2,
    name: "Wednesday Bible Study",
    received_bytes: 0,
    receiving_activated: false,
    delivering_activated: false,
    cache_delay_secs: 300,
    created_from: null,
    rescue_video_url: null,
  },
];

let templates = [
  {
    id: 1,
    name: "sunday-service",
    cache_delay_secs: 120,
  },
  {
    id: 2,
    name: "wednesday-study",
    cache_delay_secs: null,
  },
];

let templateEndpoints = {
  1: [1], // sunday-service has YouTube Main
  2: [],
};

let endpoints = [
  {
    id: 1,
    alias: "YouTube Main",
    service_type: "YT_RTMP",
    stream_key: "xxxx-xxxx-xxxx",
    enabled: true,
    position_last: 0,
    delivered_bytes: 1048576,
    is_fast: false,
    youtube_oauth_id: null,
    rtmp_url: "",
    created_at: "2026-03-01T00:00:00Z",
    updated_at: "2026-03-09T10:00:00Z",
  },
  {
    id: 2,
    alias: "Facebook Page",
    service_type: "FB",
    stream_key: "fb-key-123",
    enabled: false,
    position_last: 0,
    delivered_bytes: 0,
    is_fast: true,
    youtube_oauth_id: null,
    rtmp_url: "",
    created_at: "2026-03-05T00:00:00Z",
    updated_at: "2026-03-09T10:00:00Z",
  },
];

// Event-endpoint assignments (M2M)
let eventEndpoints = {
  1: [1], // Event 1 has YouTube Main assigned
  2: [],
};

// Store initial data snapshots for test reset
const initialEvents = JSON.parse(JSON.stringify(events));
const initialEndpoints = JSON.parse(JSON.stringify(endpoints));
const initialTemplates = JSON.parse(JSON.stringify(templates));
const initialEventEndpoints = JSON.parse(JSON.stringify(eventEndpoints));
const initialTemplateEndpoints = JSON.parse(JSON.stringify(templateEndpoints));

// --- Status endpoint (Tauri invoke mock handled client-side) ---
app.get("/api/v1/status", (_req, res) => {
  res.json(buildStatusResponse());
});

// --- Events endpoints ---
app.get("/api/v1/events", (_req, res) => {
  res.json(events);
});

app.post("/api/v1/events", (req, res) => {
  let name;
  let createdFrom = null;
  let cacheDelaySecs = null;

  if (req.body.template_id) {
    const tmpl = templates.find((t) => t.id === parseInt(req.body.template_id));
    if (!tmpl) {
      return res.status(404).json({ error: "template not found" });
    }
    const dateStr = new Date().toISOString().split("T")[0];
    let candidate = `${tmpl.name}-${dateStr}`;
    // Deduplicate: if name exists, append -2, -3, etc.
    let suffix = 2;
    while (events.some((e) => e.name === candidate)) {
      candidate = `${tmpl.name}-${dateStr}-${suffix}`;
      suffix++;
    }
    name = candidate;
    createdFrom = tmpl.name;
    cacheDelaySecs = tmpl.cache_delay_secs;
  } else {
    name = req.body.name || "New Event";
  }

  const newEvent = {
    id: events.length + 1,
    name,
    received_bytes: 0,
    receiving_activated: false,
    delivering_activated: false,
    cache_delay_secs: cacheDelaySecs,
    created_from: createdFrom,
    rescue_video_url: null,
  };
  events.push(newEvent);
  eventEndpoints[newEvent.id] = [];
  // Emit audit row so audit-panel E2E can assert a visible entry.
  broadcastAudit("event_started", "operator", "info", null, {
    event_id: newEvent.id,
    event_name: newEvent.name,
  });
  res.json(newEvent);
});

app.get("/api/v1/events/:id", (req, res) => {
  const evt = events.find((e) => e.id === parseInt(req.params.id));
  if (evt) {
    res.json(evt);
  } else {
    res.status(404).json({ error: "not found" });
  }
});

app.delete("/api/v1/events/:id", (req, res) => {
  const id = parseInt(req.params.id);
  events = events.filter((e) => e.id !== id);
  delete eventEndpoints[id];
  res.status(204).send();
});

app.post("/api/v1/events/:id/activate", (req, res) => {
  const evt = events.find((e) => e.id === parseInt(req.params.id));
  if (evt) {
    evt.receiving_activated = true;
    res.json({ status: "ok" });
  } else {
    res.status(404).json({ error: "not found" });
  }
});

app.post("/api/v1/events/:id/start-delivering", (req, res) => {
  const evt = events.find((e) => e.id === parseInt(req.params.id));
  if (evt) {
    evt.delivering_activated = true;
    res.json({ status: "ok" });
  } else {
    res.status(404).json({ error: "not found" });
  }
});

app.post("/api/v1/events/:id/deactivate", (req, res) => {
  const evt = events.find((e) => e.id === parseInt(req.params.id));
  if (evt) {
    evt.receiving_activated = false;
    evt.delivering_activated = false;
    res.json({ status: "ok" });
  } else {
    res.status(404).json({ error: "not found" });
  }
});

app.post("/api/v1/events/:id/start-stream", (req, res) => {
  const id = parseInt(req.params.id);
  const evt = events.find((e) => e.id === id);
  if (!evt) {
    return res.status(404).json({ error: "not found" });
  }
  // Check for conflict - another active event
  const conflict = events.find(
    (e) => e.id !== id && (e.receiving_activated || e.delivering_activated),
  );
  if (conflict) {
    return res.status(409).send(`Ešte beží vysielanie „${conflict.name}“. Najprv ho zastav.`);
  }
  // #354: mirrors the REAL backend's ingest-skew gate on this same endpoint
  // (stream_handlers::start_stream) -- the operator dashboard's Start
  // Delivering button calls THIS path, not the separate /delivery/start
  // handler, so the E2E gate test must exercise it here.
  const force = req.query.force === "true";
  if (scenario === "ingest-skew" && !force) {
    return res.status(400).json({
      error: "ingest_skew_too_high",
      skew_ms: 25470,
      reason: "Zvuk a obraz z OBS sú rozídené o ~25 s — reštartuj stream v OBS pred spustením delivery.",
    });
  }
  evt.receiving_activated = true;
  evt.delivering_activated = true;

  // Broadcast activity feed and pipeline state via WebSocket
  broadcastWs({
    type: "ActivityFeed",
    data: {
      timestamp: new Date().toISOString(),
      severity: "info",
      message: `Stream started: ${evt.name}`,
      source: "system",
    },
  });
  broadcastWs({
    type: "PipelineState",
    data: {
      state: "buffering",
      event_id: id,
      event_name: evt.name,
      target_delay_secs: 120,
      session_start: null,
      local_buffer_chunks: 0,
      s3_queue_chunks: 0,
    },
  });

  res.json({ status: "ok" });
});

app.post("/api/v1/events/:id/stop-stream", (req, res) => {
  const evt = events.find((e) => e.id === parseInt(req.params.id));
  if (evt) {
    evt.receiving_activated = false;
    evt.delivering_activated = false;

    broadcastWs({
      type: "ActivityFeed",
      data: {
        timestamp: new Date().toISOString(),
        severity: "info",
        message: `Stream stopped: ${evt.name}`,
        source: "system",
      },
    });
    broadcastWs({
      type: "PipelineState",
      data: {
        state: "idle",
        event_id: null,
        event_name: null,
        target_delay_secs: 0,
        session_start: null,
        local_buffer_chunks: 0,
        s3_queue_chunks: 0,
      },
    });

    res.json({ status: "ok" });
  } else {
    res.status(404).json({ error: "not found" });
  }
});

app.patch("/api/v1/events/:id", (req, res) => {
  const evt = events.find((e) => e.id === parseInt(req.params.id));
  if (!evt) {
    return res.status(404).json({ error: "not found" });
  }
  if (req.body.name) evt.name = req.body.name;
  if (req.body.cache_delay_secs !== undefined)
    evt.cache_delay_secs = req.body.cache_delay_secs;
  if (req.body.rescue_video_url !== undefined)
    evt.rescue_video_url = req.body.rescue_video_url;
  res.json({ status: "ok" });
});

// --- Templates API ---
app.get("/api/v1/templates", (_req, res) => res.json(templates));

app.post("/api/v1/templates", (req, res) => {
  const t = {
    id: templates.length + 1,
    name: req.body.name,
    cache_delay_secs: req.body.cache_delay_secs || null,
  };
  templates.push(t);
  templateEndpoints[t.id] = [];
  res.status(201).json({ id: t.id });
});

app.get("/api/v1/templates/:id", (req, res) => {
  const t = templates.find((t) => t.id === parseInt(req.params.id));
  if (!t) return res.status(404).json({ error: "not found" });
  res.json(t);
});

app.patch("/api/v1/templates/:id", (req, res) => {
  const t = templates.find((t) => t.id === parseInt(req.params.id));
  if (!t) return res.status(404).json({ error: "not found" });
  if (req.body.name) t.name = req.body.name;
  if (req.body.cache_delay_secs !== undefined)
    t.cache_delay_secs = req.body.cache_delay_secs;
  res.json(t);
});

app.delete("/api/v1/templates/:id", (req, res) => {
  const id = parseInt(req.params.id);
  templates = templates.filter((t) => t.id !== id);
  delete templateEndpoints[id];
  res.status(204).send();
});

// #391: the real read routes serve the stream key masked (`***` + last 4,
// bare `***` for keys of 8 chars or fewer) and a PUT whose key is empty or
// still masked keeps the stored key. The mock mirrors both so the dashboard
// is exercised against the real contract.
function maskKey(key) {
  const chars = Array.from(key || "");
  return chars.length < 13 ? "***" : "***" + chars.slice(-4).join("");
}
function maskedEndpoints(list) {
  return list.map((e) => ({ ...e, stream_key: maskKey(e.stream_key) }));
}

app.get("/api/v1/templates/:id/endpoints", (req, res) => {
  const id = parseInt(req.params.id);
  const epIds = templateEndpoints[id] || [];
  res.json(maskedEndpoints(endpoints.filter((e) => epIds.includes(e.id))));
});

app.post("/api/v1/templates/:tid/endpoints/:eid", (req, res) => {
  const tid = parseInt(req.params.tid);
  const eid = parseInt(req.params.eid);
  if (!templateEndpoints[tid]) templateEndpoints[tid] = [];
  if (!templateEndpoints[tid].includes(eid)) templateEndpoints[tid].push(eid);
  res.status(201).send();
});

app.delete("/api/v1/templates/:tid/endpoints/:eid", (req, res) => {
  const tid = parseInt(req.params.tid);
  const eid = parseInt(req.params.eid);
  if (templateEndpoints[tid]) {
    templateEndpoints[tid] = templateEndpoints[tid].filter((e) => e !== eid);
  }
  res.status(204).send();
});

// --- Event-Endpoint M2M ---
app.get("/api/v1/events/:id/endpoints", (req, res) => {
  const id = parseInt(req.params.id);
  const epIds = eventEndpoints[id] || [];
  const eps = endpoints.filter((e) => epIds.includes(e.id));
  res.json(maskedEndpoints(eps));
});

app.post("/api/v1/events/:eventId/endpoints/:endpointId", (req, res) => {
  const eventId = parseInt(req.params.eventId);
  const endpointId = parseInt(req.params.endpointId);
  if (!eventEndpoints[eventId]) {
    eventEndpoints[eventId] = [];
  }
  if (!eventEndpoints[eventId].includes(endpointId)) {
    eventEndpoints[eventId].push(endpointId);
  }
  res.status(201).json({ status: "ok" });
});

app.delete("/api/v1/events/:eventId/endpoints/:endpointId", (req, res) => {
  const eventId = parseInt(req.params.eventId);
  const endpointId = parseInt(req.params.endpointId);
  if (eventEndpoints[eventId]) {
    eventEndpoints[eventId] = eventEndpoints[eventId].filter(
      (id) => id !== endpointId,
    );
  }
  res.status(204).send();
});

// --- Endpoints API ---
app.get("/api/v1/endpoints", (_req, res) => {
  res.json(maskedEndpoints(endpoints));
});

// #444: mirrors rs_core::custom_rtmp::validate_server_url (the real API's
// 400 contract): rtmp:// or rtmps://, a host, an optional port, an app path,
// no credentials or whitespace. Returns the normalized URL or null.
function validCustomRtmpUrl(raw) {
  const url = String(raw || "").trim().replace(/\/+$/, "");
  const m = /^rtmps?:\/\/([^/@\s]+)\/([^/\s][^\s]*)$/.exec(url);
  if (!m) return null;
  const hostPort = /^([^:]+)(?::(\d{1,5}))?$/.exec(m[1]);
  if (!hostPort) return null;
  if (hostPort[2] !== undefined) {
    const port = Number(hostPort[2]);
    if (port < 1 || port > 65535) return null;
  }
  return url;
}

// #444: the store's rtmp_url for a service type, or undefined = 400.
function rtmpUrlFor(serviceType, rawUrl) {
  if (serviceType !== "CUSTOM_RTMP") return "";
  const url = validCustomRtmpUrl(rawUrl);
  return url === null ? undefined : url;
}

app.post("/api/v1/endpoints", (req, res) => {
  const serviceType = req.body.service_type || "YT_RTMP";
  const rtmpUrl = rtmpUrlFor(serviceType, req.body.rtmp_url);
  if (rtmpUrl === undefined) {
    return res.status(400).json({ error: "invalid custom RTMP server URL" });
  }
  const newEp = {
    id: endpoints.length + 1,
    alias: req.body.alias || "New Endpoint",
    service_type: serviceType,
    stream_key: req.body.stream_key || "",
    enabled: true,
    position_last: 0,
    delivered_bytes: 0,
    is_fast: false,
    youtube_oauth_id: null,
    rtmp_url: rtmpUrl,
    created_at: new Date().toISOString(),
    updated_at: new Date().toISOString(),
  };
  endpoints.push(newEp);
  res.json(newEp);
});

app.put("/api/v1/endpoints/:id", (req, res) => {
  const ep = endpoints.find((e) => e.id === parseInt(req.params.id));
  if (!ep) {
    return res.status(404).json({ error: "not found" });
  }
  const nextType =
    req.body.service_type !== undefined ? req.body.service_type : ep.service_type;
  const nextUrl = rtmpUrlFor(
    nextType,
    req.body.rtmp_url !== undefined ? req.body.rtmp_url : ep.rtmp_url,
  );
  if (nextUrl === undefined) {
    return res.status(400).json({ error: "invalid custom RTMP server URL" });
  }
  ep.rtmp_url = nextUrl;
  if (req.body.alias !== undefined) ep.alias = req.body.alias;
  if (req.body.service_type !== undefined)
    ep.service_type = req.body.service_type;
  const key = req.body.stream_key;
  if (key !== undefined && key.trim() !== "" && !key.trim().startsWith("***")) {
    ep.stream_key = key;
    // #68: record key updates so the guided Change Key E2E can assert the
    // remove -> update -> re-add sequence fired with the new key.
    changeKeyOps.push({ op: "update", id: ep.id, stream_key: req.body.stream_key });
  }
  if (req.body.enabled !== undefined) ep.enabled = req.body.enabled;
  if (req.body.is_fast !== undefined) ep.is_fast = req.body.is_fast;
  res.json({ status: "ok" });
});

app.delete("/api/v1/endpoints/:id", (req, res) => {
  endpoints = endpoints.filter((e) => e.id !== parseInt(req.params.id));
  res.json({ status: "ok" });
});

// #199: link/unlink an OAuth grant to an endpoint. Real backend returns 204.
app.post("/api/v1/endpoints/:id/link-oauth", (req, res) => {
  const ep = endpoints.find((e) => e.id === parseInt(req.params.id));
  if (!ep) {
    return res.status(404).json({ error: "not found" });
  }
  const oauthId =
    req.body && req.body.oauth_id !== undefined ? req.body.oauth_id : null;
  ep.youtube_oauth_id = oauthId;
  res.status(204).end();
});

// #199: server-side auto-suggest verdict for one endpoint. Seeded per-endpoint
// via _test/seed-oauth-grants; defaults to "no owner, probed_ok".
app.get("/api/v1/endpoints/:id/oauth-suggest", (req, res) => {
  const ep = endpoints.find((e) => e.id === parseInt(req.params.id));
  if (!ep) {
    return res.status(404).json({ error: "not found" });
  }
  const v = oauthSuggestByEndpoint[req.params.id] ||
    oauthSuggestByEndpoint[parseInt(req.params.id)] || {
      oauth_id: null,
      owners: 0,
      probed_ok: true,
    };
  res.json(v);
});

// Delivery endpoint add/remove. The real backend has these for adding /
// removing endpoints from an actively delivering event. Mock as no-ops
// (200) so frontend tests that fire these requests don't get a 404
// response which the browser would log as a console error and trip the
// global afterEach console-clean assertion.
// #68: the guided Change Key flow drives remove -> update -> add. Record the
// mid-delivery add/remove calls (alongside the PUT update above) so the E2E can
// assert the full guided sequence.
let changeKeyOps = [];
app.post("/api/v1/delivery/endpoints/add", (req, res) => {
  changeKeyOps.push({
    op: "add",
    endpoint_id: req.body && req.body.endpoint_id,
    start_position: req.body && req.body.start_position,
  });
  res.json({ status: "ok" });
});
app.post("/api/v1/delivery/endpoints/remove", (req, res) => {
  changeKeyOps.push({
    op: "remove",
    alias: req.body && req.body.alias,
    event_id: req.body && req.body.event_id,
  });
  res.json({ status: "ok" });
});
app.get("/api/v1/_test/change-key-ops", (_req, res) => {
  res.json(changeKeyOps);
});
// #391: the STORED (unmasked) key, so a spec can prove a save kept it.
app.get("/api/v1/_test/stored-key/:id", (req, res) => {
  const ep = endpoints.find((e) => e.id === parseInt(req.params.id));
  res.json({ stream_key: ep ? ep.stream_key : null });
});

// --- Standalone delivery start/stop (#136) ---
// The REAL backend exposes POST /api/v1/delivery/start and /delivery/stop
// (delivery_handlers::delivery_start / delivery_stop) as a path DISTINCT from
// the "Start Delivering" button's /events/{id}/start-stream. CI scripts,
// tooling and future external integrations hit these directly. The handlers
// flip streaming_events.delivering_activated and broadcast a WS StreamingEvent
// so connected dashboards flip IDLE<->STREAMING without waiting for the 2s
// poll. This mock mirrors that observable behavior (the RTMP-stable + skew
// gates, the DeliveryStartResponse shape, the StreamingEvent broadcast) PLUS
// the PipelineState/DeliveryStatus broadcasts the delivery-monitor loop emits
// as delivery actually comes up — the end-to-end observable an operator sees.
app.post("/api/v1/delivery/start", (req, res) => {
  const eventId = req.body && req.body.event_id;
  const force = !!(req.body && req.body.force);

  // RTMP-stable gate (mirror of delivery_handlers::RTMP_STABLE_REQUIRED_SECS).
  const stableSecs = currentRtmpStableSecs();
  if (stableSecs < 15) {
    return res.status(400).json({
      error: "rtmp_not_stable",
      current_secs: stableSecs,
      need_secs: 15,
    });
  }

  // Ingest A/V-skew gate (#354): refuse a paid VPS while OBS is desynced,
  // unless the operator forces the override.
  if (scenario === "ingest-skew" && !force) {
    return res.status(400).json({
      error: "ingest_skew_too_high",
      skew_ms: 25470,
      reason:
        "Zvuk a obraz z OBS sú rozídené o ~25 s — reštartuj stream v OBS pred spustením delivery.",
    });
  }

  const evt = events.find((e) => e.id === eventId);
  if (!evt) {
    return res.status(404).json({ error: "not found" });
  }

  // Mirror db::set_delivering_activated(true). The real handler does NOT touch
  // receiving_activated here (the caller /activate set it first).
  evt.delivering_activated = true;

  // Mirror the real handler's WS StreamingEvent broadcast (dashboard flips
  // events_list + streaming_event delivering flag immediately).
  broadcastWs({
    type: "StreamingEvent",
    data: {
      action: "delivering_activated",
      name: null,
      receiving: true,
      delivering: true,
    },
  });

  // Simulate the delivery-monitor's follow-up broadcasts that realize the
  // STREAMING state + the VPS/endpoint view (a warming-up endpoint).
  broadcastWs({
    type: "PipelineState",
    data: {
      state: "streaming",
      event_id: eventId,
      event_name: evt.name,
      target_delay_secs: 120,
      session_start: new Date().toISOString(),
      local_buffer_chunks: 10,
      s3_queue_chunks: 5,
      cache_duration_secs: 118.0,
    },
  });
  const deliveryData = {
    instance_name: `rs-delivery-evt${eventId}`,
    status: "running",
    server_ip: "1.2.3.4",
    endpoint_count: 1,
    endpoints: [
      {
        alias: "YouTube Main",
        alive: true,
        current_chunk_id: 1,
        bytes_processed_total: 0,
        chunks_processed: 0,
        chunk_delay_secs: 0.0,
        stall_reason: null,
        ffmpeg_restart_count: 0,
        reconnect_count: 0,
        last_error: null,
        is_fast: false,
        delivery_mode: "warmup",
        rescue_eta_secs: 30,
        lifecycle: "pending",
      },
    ],
  };
  cachedDelivery = deliveryData;
  broadcastWs({ type: "DeliveryStatus", data: deliveryData });

  broadcastAudit("delivery_started", "operator", "info", null, {
    event_id: eventId,
    instance_id: 1,
  });

  // Mirror DeliveryStartResponse. The real StartDeliveryResult for a fresh
  // new-VPS start returns status "creating" (delivery.rs) — "running" is only
  // the already-active early-return branch. The eventual running/warmup state
  // is carried by the DeliveryStatus broadcast above (the monitor's push).
  res.json({
    instance_id: 1,
    hetzner_id: 12345,
    name: `rs-delivery-evt${eventId}`,
    server_type: "cx22",
    status: "creating",
  });
});

app.post("/api/v1/delivery/stop", (req, res) => {
  const eventId = req.body && req.body.event_id;
  const evt = events.find((e) => e.id === eventId);
  if (!evt) {
    return res.status(404).json({ error: "not found" });
  }

  // Mirror db::set_delivering_activated(false). Leaves receiving_activated as
  // is (the real stop handler only clears delivering).
  evt.delivering_activated = false;
  const stillReceiving = evt.receiving_activated;

  broadcastWs({
    type: "StreamingEvent",
    data: {
      action: "delivering_deactivated",
      name: null,
      receiving: stillReceiving,
      delivering: false,
    },
  });
  broadcastWs({
    type: "PipelineState",
    data: {
      state: "idle",
      event_id: null,
      event_name: null,
      target_delay_secs: 0,
      session_start: null,
      local_buffer_chunks: 0,
      s3_queue_chunks: 0,
    },
  });
  const noneDelivery = {
    instance_name: "",
    status: "none",
    server_ip: null,
    endpoint_count: 0,
    endpoints: [],
  };
  cachedDelivery = noneDelivery;
  broadcastWs({ type: "DeliveryStatus", data: noneDelivery });

  broadcastAudit("delivery_stopped", "operator", "info", null, {
    event_id: eventId,
  });

  // Mirror the real delivery_stop: an empty 200 (no JSON body).
  res.status(200).send();
});

// S3 usage + per-event clear stubs for the new Settings tab UI. Both
// no-op so frontend tests that visit /settings don't 404.
app.get("/api/v1/s3/usage", (_req, res) => {
  res.json({ total_bytes: 0, total_objects: 0, by_event: [] });
});
app.post("/api/v1/events/:id/clear-s3", (_req, res) => {
  res.json({ deleted: 0 });
});

// --- Chunks endpoints (used by dashboard/chunk_list) ---
app.get("/api/v1/chunks/stats", (_req, res) => {
  res.json(buildStatusResponse().chunk_stats);
});

// --- Upload telemetry (issue #118, #65; state classifier #168) ---
let uploadStats = {
  chunks_per_sec: 2.5,
  median_ms: 180,
  p95_ms: 540,
  error_rate: 0,
  in_flight: 3,
  adaptive_target: 8,
  permanent_recent: 0,
  state: { kind: "healthy" },
  render: {
    class: "ok",
    label: "Uploads OK",
    tooltip: "S3 uploads steady, no failures in the last minute.",
  },
};
app.get("/api/v1/uploads/stats", (_req, res) => {
  res.json(uploadStats);
});

let uploadRecent = [
  { chunk_id: 101, event_identifier: "sunday-service", sequence_number: 42, size_bytes: 102400, attempts: 1, duration_ms: 180, status: "sent",     last_error: null,      first_attempt_at: 1735000000000, completed_at: 1735000000180 },
  { chunk_id: 100, event_identifier: "sunday-service", sequence_number: 41, size_bytes: 102400, attempts: 2, duration_ms: 450, status: "retrying", last_error: "timeout", first_attempt_at: 1734999999800, completed_at: null },
  { chunk_id: 99,  event_identifier: "sunday-service", sequence_number: 40, size_bytes: 102400, attempts: 1, duration_ms: 150, status: "sent",     last_error: null,      first_attempt_at: 1734999999000, completed_at: 1734999999150 },
];
app.get("/api/v1/uploads/recent", (_req, res) => {
  res.json(uploadRecent);
});

// --- Outgoing-Mbps history graph (#77) ---
// A short synthetic series with >=2 points so the dashboard graph draws a
// path. `t_ms` are bucket starts 15s apart; `mbps` varies incl. an idle 0.
app.get("/api/v1/uploads/throughput", (_req, res) => {
  const base = 1735000000000;
  const step = 15000;
  const mbps = [4.2, 5.1, 3.8, 0.0, 6.4, 5.9];
  res.json({
    interval_ms: step,
    samples: mbps.map((m, i) => ({ t_ms: base + i * step, mbps: m })),
  });
});

// --- Cached delivery status (for instant initial load) ---
let cachedDelivery = {
  instance_name: "",
  status: "none",
  server_ip: null,
  endpoint_count: 0,
  endpoints: [],
};

app.get("/api/v1/delivery/status/cached", (_req, res) => {
  res.json(cachedDelivery);
});

// --- Last VPS destroy confirmation (#75) ---
// Keyed by event_id -> { ts, hetzner_id, reason }. Mirrors the real
// vps_deleted-audit-trail-backed GET /api/v1/delivery/last-destroy.
let lastDestroyByEvent = {};

app.get("/api/v1/delivery/last-destroy", (req, res) => {
  const eventId = parseInt(req.query.event_id, 10);
  res.json(lastDestroyByEvent[eventId] || null);
});

// Test-only: seed a VPS-destroy confirmation for an event.
// Body: { event_id, reason: "operator_stop" | "delete_error" }
app.post("/api/v1/_test/set-last-destroy", (req, res) => {
  const eventId = parseInt(req.body.event_id, 10);
  lastDestroyByEvent[eventId] = {
    ts: new Date().toISOString(),
    hetzner_id: 99,
    reason: req.body.reason || "operator_stop",
  };
  res.json({ status: "ok" });
});

// Build the DeliveryStatus payload for the outage-survival UX scenarios
// (Task T19). Used for BOTH the HTTP cached-status response and the
// WebSocket DeliveryStatus broadcast on connect, so the dashboard's initial
// HTTP load and the follow-up WS push stay coherent (otherwise the WS would
// clobber the routed lifecycle with the default "live").
function buildOutageDelivery(which) {
  const base = {
    alias: "yt1",
    alive: true,
    current_chunk_id: 142,
    bytes_processed_total: 1073741824,
    chunks_processed: 1847,
    chunk_delay_secs: 3.2,
    stall_reason: null,
    ffmpeg_restart_count: 0,
    reconnect_count: 0,
    last_error: null,
    is_fast: false,
    delivery_mode: "normal",
    rescue_eta_secs: null,
    lifecycle: "live",
  };
  let endpoint;
  if (which === "source-ended") {
    // #408: OBS stopped on purpose; the endpoint played its buffer out and
    // stopped sending. The stale stall reason of its last push must not show.
    endpoint = {
      ...base,
      alive: true,
      delivery_mode: "ended",
      stall_reason: "connection refused",
      lifecycle: "ended",
    };
  } else if (which === "outage-rescue") {
    // Survivable outage: rescue video is live, recovering automatically.
    endpoint = {
      ...base,
      alive: true,
      delivery_mode: "rescue",
      rescue_eta_secs: 45,
      lifecycle: "rescue",
    };
  } else if (which === "outage-silent") {
    // #455: the same survivable outage, but YouTube gets nothing.
    endpoint = {
      ...base,
      alive: true,
      delivery_mode: "silent",
      rescue_eta_secs: 120,
      lifecycle: "rescue",
    };
  } else {
    // Auth-reject: endpoint is dead and needs operator attention (red).
    endpoint = {
      ...base,
      alive: false,
      last_error: "PublishRejected: bad stream key",
      lifecycle: "attention",
    };
  }
  return {
    instance_name: "rs-delivery-evt1",
    status: "running",
    server_ip: "1.2.3.4",
    endpoint_count: 1,
    endpoints: [endpoint],
  };
}

// #437: the PP live 25.11.2026 shape: the fast endpoint KS-PP-TEST skipped
// ahead 25 times; the normal YT_PP_4K_RTMP is clean.
let fastDelayRequests = [];
function buildFastEndpointDelivery(targetSecs) {
  const base = {
    alive: true,
    bytes_processed_total: 1073741824,
    chunks_processed: 1847,
    stall_reason: null,
    ffmpeg_restart_count: 0,
    reconnect_count: 0,
    last_error: null,
    delivery_mode: "normal",
    rescue_eta_secs: null,
    lifecycle: "live",
  };
  return {
    instance_name: "rs-delivery-evt16",
    status: "running",
    server_ip: "1.2.3.4",
    endpoint_count: 2,
    endpoints: [
      {
        ...base,
        alias: "KS-PP-TEST",
        current_chunk_id: 1810,
        chunk_delay_secs: 28.0,
        is_fast: true,
        fast_delay_target_secs: targetSecs,
        skips_ahead: 25,
      },
      {
        ...base,
        alias: "YT_PP_4K_RTMP",
        current_chunk_id: 1810,
        chunk_delay_secs: 118.0,
        is_fast: false,
        skips_ahead: 0,
      },
    ],
  };
}

// #437: set a fast endpoint's read-delay target live. Mirrors the host
// handler: forwards to the VPS, which clamps to 5..=120 and answers
// {alias, from_secs, to_secs}; a non-fast / unknown alias is a 409 / 404.
app.post("/api/v1/delivery/endpoints/fast-delay", (req, res) => {
  const { event_id, alias, target_secs } = req.body || {};
  fastDelayRequests.push({ event_id, alias, target_secs });
  const ep = (cachedDelivery.endpoints || []).find((e) => e.alias === alias);
  if (!ep) return res.status(404).send("not_found");
  if (!ep.is_fast) return res.status(409).send("not_fast");
  const from = ep.fast_delay_target_secs || 5;
  const to = Math.min(120, Math.max(5, Number(target_secs)));
  ep.fast_delay_target_secs = to;
  res.json({ alias, from_secs: from, to_secs: to });
});

// Test-only: what the dashboard sent to the fast-delay route (#437).
app.get("/api/v1/_test/fast-delay-requests", (_req, res) => {
  res.json(fastDelayRequests);
});

// Build a DeliveryStatus payload with one FB endpoint carrying facebook_health
// (#166). Health is "bad"/NO_LIVE_VIDEO — the silent-discard case: we push
// bytes but FB has zero receiving live_video, so the badge must read RED.
function buildFbHealthDelivery() {
  return {
    instance_name: "rs-delivery-evt1",
    status: "running",
    server_ip: "1.2.3.4",
    endpoint_count: 1,
    endpoints: [
      {
        alias: "Facebook Page",
        alive: true,
        current_chunk_id: 142,
        bytes_processed_total: 1073741824,
        chunks_processed: 1847,
        chunk_delay_secs: 3.2,
        stall_reason: null,
        ffmpeg_restart_count: 0,
        reconnect_count: 0,
        last_error: null,
        is_fast: false,
        delivery_mode: "normal",
        rescue_eta_secs: null,
        facebook_health: {
          status: "NO_LIVE_VIDEO",
          health: "bad",
          age_secs: 3,
        },
        lifecycle: "live",
      },
    ],
  };
}

// --- Logs endpoint ---
app.get("/api/v1/logs", (_req, res) => {
  res.json([
    {
      level: "INFO",
      target: "rs_inpoint",
      message: "RTMP server started on port 1234",
    },
    {
      level: "WARN",
      target: "rs_endpoint",
      message: "S3 upload retrying after timeout",
    },
    {
      level: "ERROR",
      target: "rs_runtime",
      message: "Connection lost",
    },
    {
      level: "INFO",
      target: "rs_inpoint",
      message: "Stream connected: live/test",
    },
    {
      level: "INFO",
      target: "rs_endpoint",
      message: "Chunk uploaded: chunk_042.ts",
    },
  ]);
});

// --- YouTube status endpoint ---
app.get("/api/v1/youtube/status", (_req, res) => {
  res.json({
    authenticated: true,
    stream_receiving: true,
    broadcast_testing: false,
    broadcast_statuses: [],
    stream_count: 1,
    streams: [
      {
        title: "Live Stream",
        stream_status: "active",
        health_status: "good",
        configuration_issues: [],
        cdn_resolution: "1080p",
        cdn_frame_rate: "30fps",
        cdn_ingestion_type: "hls",
      },
    ],
    error: null,
  });
});

// --- OAuth Device Flow mock endpoints ---

// List authorized channels (initially empty; grows when _test/oauth-device-grant fires).
app.get("/api/v1/youtube/oauths", (_req, res) => {
  res.json(oauthRows);
});

// Test fixture: seed OAuth grants + per-endpoint auto-suggest verdicts for
// #199 tests. `suggest` is { endpointId: {oauth_id, owners, probed_ok} }.
app.post("/api/v1/_test/seed-oauth-grants", (req, res) => {
  oauthRows = (req.body && req.body.grants) || [];
  oauthSuggestByEndpoint = (req.body && req.body.suggest) || {};
  res.json({ seeded: true });
});

// Start device authorization: always returns a fixed mock code.
app.post("/api/v1/youtube/oauth/device-start", (req, res) => {
  const label = (req.body && req.body.label) || "unknown";
  if (oauthGrants[label]) {
    return res.status(409).json({ error: "Already authorized" });
  }
  oauthGrants[label] = {
    user_code: "AB-CD-12",
    verification_url: "https://google.com/device",
    status: "pending",
    channel_id: null,
  };
  res.json({
    user_code: "AB-CD-12",
    verification_url: "https://google.com/device",
    expires_in: 1800,
  });
});

// Poll status: returns "pending" until the test fixture calls _test/oauth-device-grant.
app.get("/api/v1/youtube/oauth/device-status", (req, res) => {
  const label = req.query.label || "";
  const grant = oauthGrants[label];
  if (!grant) {
    return res.status(404).json({ error: "No pending grant for label" });
  }
  res.json({
    status: grant.status,
    user_code: grant.user_code,
    verification_url: grant.verification_url,
    channel_id: grant.channel_id,
    error: null,
  });
});

// Test fixture: simulate the user completing Device Flow.
app.post("/api/v1/_test/oauth-device-grant", (req, res) => {
  const label = (req.body && req.body.label) || "unknown";
  const channel_id = (req.body && req.body.channel_id) || null;
  if (oauthGrants[label]) {
    oauthGrants[label].status = "granted";
    oauthGrants[label].channel_id = channel_id;
  }
  // Persist as a row so GET /api/v1/youtube/oauths reflects the new channel.
  const existing = oauthRows.findIndex((r) => r.label === label);
  const row = {
    id: existing >= 0 ? oauthRows[existing].id : oauthRows.length + 1,
    label,
    channel_id,
    connected_at: new Date().toISOString(),
  };
  if (existing >= 0) {
    oauthRows[existing] = row;
  } else {
    oauthRows.push(row);
  }
  res.json({ ok: true });
});

// #83: the grammar check. A spec sets the answer with _test/text-check; a word
// put aside disappears from it, as on the server.
app.get("/api/v1/text-check", (_req, res) => res.json(textCheck));
app.post("/api/v1/text-check/ignored", (req, res) => {
  const wrong = req.body.wrong.toLowerCase();
  const broadcasts = textCheck.broadcasts
    .map((b) => ({ ...b, mistakes: b.mistakes.filter((m) => m.wrong.toLowerCase() !== wrong) }))
    .filter((b) => b.mistakes.length > 0);
  textCheck = { ...textCheck, broadcasts };
  res.status(204).end();
});
app.post("/api/v1/_test/text-check", (req, res) => {
  textCheck = { ...textCheckOff, enabled: true, ...req.body };
  res.json({ ok: true });
});

// Diagnostics: pacing time-series (empty series for all E2E tests — no real
// chunks exist in the mock, but the endpoint must return a valid response so
// the panel renders without errors).
app.get("/api/v1/diagnostics/pacing", (_req, res) => {
  res.json({
    producer_rate: [],
    consumer_rate: [],
    clock_skew: [],
  });
});

// #457: the dashboard's usage log. Every batch the page POSTs (by fetch as
// application/json, by navigator.sendBeacon as text/plain) is kept with its
// content type; GET /api/v1/_test/ui-usage lists them, and the summary
// aggregates them like rs-core `ui_usage::UsageSummary` (`live` is always 0:
// the mock has no delivering event).
let uiUsagePosts = [];
const UI_USAGE_KINDS = ["click", "change", "submit", "page"];
app.post("/api/v1/ui-usage", express.text({ type: "text/plain" }), (req, res) => {
  let body = req.body;
  if (typeof body === "string") {
    try {
      body = JSON.parse(body);
    } catch (_e) {
      return res.status(400).send("a usage batch is not JSON");
    }
  }
  const events = body && Array.isArray(body.events) ? body.events : null;
  const valid =
    events &&
    events.length <= 200 &&
    events.every(
      (e) =>
        Number.isInteger(e.ts_ms) &&
        e.ts_ms >= 0 &&
        typeof e.page === "string" &&
        typeof e.control === "string" &&
        // 120 characters (code points, like Rust's chars()), as rs-core.
        [...e.page].length <= 120 &&
        [...e.control].length <= 120 &&
        UI_USAGE_KINDS.includes(e.kind),
    );
  if (!valid) return res.status(400).send("a usage batch is malformed");
  const now = Date.now();
  uiUsagePosts.push({
    content_type: req.headers["content-type"] || "",
    events: events.map((e) => ({ ...e, ts_ms: Math.min(e.ts_ms, now) })),
  });
  res.status(204).end();
});
app.get("/api/v1/ui-usage/summary", (req, res) => {
  const days = req.query.days === undefined ? 400 : Number(req.query.days);
  if (!Number.isInteger(days) || days < 1 || days > 400) {
    return res.status(400).send("days must be a whole number from 1 to 400");
  }
  const now = Date.now();
  const fromMs = now - days * 86400000;
  const rows = new Map();
  for (const e of uiUsagePosts.flatMap((p) => p.events)) {
    if (e.ts_ms < fromMs || e.ts_ms > now) continue;
    const key = JSON.stringify([e.page, e.control, e.kind]);
    const row = rows.get(key) || {
      page: e.page,
      control: e.control,
      kind: e.kind,
      count: 0,
      dates: new Set(),
      first_ms: e.ts_ms,
      last_ms: e.ts_ms,
      live: 0,
    };
    row.count += 1;
    row.dates.add(new Date(e.ts_ms).toDateString());
    row.first_ms = Math.min(row.first_ms, e.ts_ms);
    row.last_ms = Math.max(row.last_ms, e.ts_ms);
    rows.set(key, row);
  }
  const out = [...rows.values()]
    .map(({ dates, ...row }) => ({ ...row, days_used: dates.size }))
    .sort((a, b) => b.count - a.count);
  res.json({
    now_ms: now,
    days,
    from_ms: fromMs,
    events: out.reduce((n, r) => n + r.count, 0),
    first_ms: out.length ? Math.min(...out.map((r) => r.first_ms)) : null,
    rows: out,
  });
});
app.get("/api/v1/_test/ui-usage", (_req, res) => res.json({ posts: uiUsagePosts }));
app.post("/api/v1/_test/ui-usage-reset", (_req, res) => {
  uiUsagePosts = [];
  res.status(204).end();
});

// Test-only: reset all mock data to initial state between tests
// #488: the two buttons of the application that sends the program. The mock
// keeps who asked for what, and refuses when a test says so.
let broadcastCommands = [];
let broadcastRefusal = null; // { status, text }
let config = null;
const initialConfig = {
  broadcast: { app: "obs", streamer_url: "http://127.0.0.1:8785" },
  obs: { enabled: true, ws_url: "ws://127.0.0.1:4455", ws_password: "" },
};
for (const [command, on] of [["start-stream", true], ["stop-stream", false]]) {
  app.post(`/api/v1/obs/${command}`, (req, res) => {
    broadcastCommands.push({ on, by: req.headers["x-client"] ?? null });
    if (broadcastRefusal) {
      return res.status(broadcastRefusal.status).send(broadcastRefusal.text);
    }
    res.sendStatus(200);
  });
}
app.get("/api/v1/_test/broadcast-commands", (_req, res) => res.json(broadcastCommands));
app.post("/api/v1/_test/broadcast-refusal", (req, res) => {
  broadcastRefusal = req.body;
  res.json({ ok: true });
});
app.get("/api/v1/config", (_req, res) => res.json(config ?? initialConfig));
app.patch("/api/v1/config", (req, res) => {
  const { app: application, streamer_url: url = "" } = req.body.broadcast ?? {};
  if (application === "streamer" && !url.startsWith("http://")) {
    return res.status(400).send("broadcast.streamer_url must begin with http://");
  }
  config = { ...(config ?? initialConfig), ...req.body };
  res.json(config);
});

app.post("/api/v1/__reset", (_req, res) => {
  uiUsagePosts = [];
  broadcastCommands = [];
  broadcastRefusal = null;
  config = null;
  events = JSON.parse(JSON.stringify(initialEvents));
  endpoints = JSON.parse(JSON.stringify(initialEndpoints));
  templates = JSON.parse(JSON.stringify(initialTemplates));
  eventEndpoints = JSON.parse(JSON.stringify(initialEventEndpoints));
  templateEndpoints = JSON.parse(JSON.stringify(initialTemplateEndpoints));
  scenario = "default";
  rtmpStableSecs = 999;
  rtmpTickStartMs = null;
  rtmpStableSecsOverride = null;
  auditIdCounter = 0;
  oauthGrants = {};
  oauthRows = [];
  oauthSuggestByEndpoint = {};
  textCheck = textCheckOff;
  lastDestroyByEvent = {};
  changeKeyOps = [];
  controlRooms = { event: null, destinations: [] };
  controlRoomOpens = [];
  controlRoomInputs = [];
  controlRoomAccounts = {};
  // #136: the standalone /delivery/start sets cachedDelivery to a running +
  // warmup state no scenario default produces; clear it so it can't leak into
  // the next spec's pre-WS instant load if a test fails before /delivery/stop.
  cachedDelivery = {
    instance_name: "",
    status: "none",
    server_ip: null,
    endpoint_count: 0,
    endpoints: [],
  };
  res.json({ reset: true });
});

// Test-only: set the active scenario. Tests call this BEFORE page.goto().
// Body: { scenario: "default" | "zero-endpoints" | "last-endpoint" | "rtmp-gate-tick" }
app.post("/api/v1/_test/scenario", (req, res) => {
  scenario = req.body.scenario || "default";
  if (scenario === "rtmp-gate-tick") {
    rtmpStableSecs = 0;
    rtmpTickStartMs = null;
  } else {
    rtmpStableSecs = 999;
    rtmpTickStartMs = null;
  }
  // Reshape endpoint/event state to match the scenario.
  if (scenario === "zero-endpoints") {
    events = events.map((e) =>
      e.id === 1
        ? { ...e, receiving_activated: true, delivering_activated: true }
        : e,
    );
    eventEndpoints[1] = [];
    cachedDelivery = {
      instance_name: "rs-delivery-evt1",
      status: "running",
      server_ip: "1.2.3.4",
      endpoint_count: 0,
      endpoints: [],
    };
  } else if (scenario === "last-endpoint") {
    events = events.map((e) =>
      e.id === 1
        ? { ...e, name: "test-event", receiving_activated: true, delivering_activated: true }
        : e,
    );
    eventEndpoints[1] = [1];
    cachedDelivery = {
      instance_name: "rs-delivery-evt1",
      status: "running",
      server_ip: "1.2.3.4",
      endpoint_count: 1,
      endpoints: [
        {
          alias: "yt1",
          alive: true,
          current_chunk_id: 142,
          bytes_processed_total: 1073741824,
          chunks_processed: 1847,
          chunk_delay_secs: 3.2,
          stall_reason: null,
          ffmpeg_restart_count: 0,
          // reconnect_count mirrors ffmpeg_restart_count for PusherKind::Rust
          // endpoints (#103). Always present so the dashboard can read it
          // uniformly regardless of which pusher the endpoint uses.
          reconnect_count: 0,
          last_error: null,
          is_fast: false,
          delivery_mode: "normal",
          rescue_eta_secs: null,
        },
      ],
    };
  } else if (
    scenario === "outage-rescue" ||
    scenario === "outage-silent" ||
    scenario === "outage-attention" ||
    scenario === "source-ended"
  ) {
    // Outage-survival UX scenarios (Task T19), and #408's deliberate stop. Both keep the event active and
    // delivering so the dashboard renders the endpoint tree. The endpoint's
    // `lifecycle` field drives the calm/blue vs. red semaphore:
    //   - outage-rescue:    lifecycle="rescue" -> blue node + calm banner.
    //   - outage-silent:    the same, with delivery_mode="silent" (#455).
    //   - outage-attention: lifecycle="attention" -> red node, NO calm banner.
    events = events.map((e) =>
      e.id === 1
        ? { ...e, receiving_activated: true, delivering_activated: true }
        : e,
    );
    eventEndpoints[1] = [1];
    cachedDelivery = buildOutageDelivery(scenario);
  } else if (scenario === "fast-endpoint") {
    events = events.map((e) =>
      e.id === 1
        ? { ...e, receiving_activated: true, delivering_activated: true }
        : e,
    );
    eventEndpoints[1] = [1];
    fastDelayRequests = [];
    cachedDelivery = buildFastEndpointDelivery(9);
  } else if (scenario === "fb-health") {
    // #166: one FB endpoint whose Graph ingest health reads RED (silent
    // discard). Keeps the event active/delivering so the endpoint tree renders.
    events = events.map((e) =>
      e.id === 1
        ? { ...e, receiving_activated: true, delivering_activated: true }
        : e,
    );
    eventEndpoints[1] = [2];
    cachedDelivery = buildFbHealthDelivery();
  }
  res.json({ scenario });
});

// Test-only: explicit override for `rtmp_stable_secs` returned by /status.
// Takes precedence over the scenario's time-based tick. Pass `secs: null`
// or omit the body to clear the override. This lets tests pin an exact
// value for the RTMP-stable gate without racing against a shared ticker
// that other parallel workers can reset by changing the scenario.
//
// Body: { secs: number | null }
app.post("/api/v1/_test/set-rtmp-stable-secs", (req, res) => {
  const { secs } = req.body || {};
  if (secs === null || secs === undefined) {
    rtmpStableSecsOverride = null;
  } else {
    rtmpStableSecsOverride = Number(secs);
  }
  res.json({ rtmp_stable_secs_override: rtmpStableSecsOverride });
});

// Audit row broadcaster used by operator action handlers below.
// Mock audit query endpoint to match the real backend. Returns an empty
// rows list — tests that want pre-populated audit data can drive it via
// `/api/v1/_test/ws-broadcast`. Without this route the frontend's
// `AuditPanel` mount-time backfill `GET /api/v1/audit?limit=50` returns
// HTML (Express 404) → JSON parse error → console warning → every
// Playwright test's zero-warnings assertion trips.
app.get("/api/v1/audit", (_req, res) => {
  res.json({ rows: [] });
});

let auditIdCounter = 0;
function broadcastAudit(action, source = "operator", severity = "info", endpoint = null, detail = {}) {
  auditIdCounter += 1;
  broadcastWs({
    type: "AuditAppended",
    data: {
      id: auditIdCounter,
      ts: new Date().toISOString(),
      source,
      severity,
      event_id: null,
      instance_id: null,
      endpoint,
      action,
      detail,
    },
  });
}

// Test-only: emit a single MetricsSample for the first endpoint so the
// sparkline has ≥2 points to draw.
app.post("/api/v1/_test/emit-metrics-sample", (req, res) => {
  const alias = req.body.alias || "yt1";
  const count = req.body.count || 5;
  const base_ts = Date.now();
  // #377: report the minimum reach across the samples (0 = some were lost).
  let delivered = Infinity;
  let ready = Infinity;
  for (let i = 0; i < count; i++) {
    const reached = broadcastWs({
      type: "MetricsSample",
      data: {
        ts_ms: base_ts + i * 1000,
        event_id: 1,
        instance_id: 1,
        alias,
        chunk_delay_secs: 3.0 + i * 0.5,
        current_chunk_id: 100 + i,
        chunks_processed: 1800 + i,
        alive: true,
      },
    });
    delivered = Math.min(delivered, reached.delivered);
    ready = Math.min(ready, reached.ready);
  }
  if (delivered === Infinity) delivered = 0;
  if (ready === Infinity) ready = 0;
  console.log(`[ws] _test/emit-metrics-sample alias=${alias} count=${count} delivered_to=${delivered} ready=${ready}`);
  res.json({ emitted: count, delivered, ready });
});

// Test-only: broadcast arbitrary WebSocket events for E2E pipeline state tests.
// Specs MUST NOT post here directly -- go through `broadcast()` in
// e2e/lib/ws.ts after `waitForWsClient()` (#377; enforced by
// e2e/check-ws-broadcast.js). A message sent before the page's socket is
// connected is silently dropped.
app.post("/api/v1/_test/ws-broadcast", (req, res) => {
  const { delivered, ready } = broadcastWs(req.body);
  console.log(`[ws] _test/ws-broadcast type=${req.body && req.body.type} delivered_to=${delivered} ready=${ready}`);
  res.json({ status: "ok", delivered, ready });
});

// Test-only (#377): how many WebSocket clients can safely receive a
// `_test/ws-broadcast` right now (`count`, see isWsClientReady()). `open`
// (every OPEN socket), `snapshot_sent` (latest-page sockets whose snapshot
// went out), `page_load` and `obs_status` are diagnostics for a failed wait.
app.get("/api/v1/_test/ws-clients", (_req, res) => {
  let open = 0;
  let snapshotSent = 0;
  let ready = 0;
  wss.clients.forEach((client) => {
    if (client.readyState !== 1) return;
    open += 1;
    if (client.pageLoadSeq === pageLoadSeq && client.snapshotSent) snapshotSent += 1;
    if (isWsClientReady(client)) ready += 1;
  });
  res.json({
    count: ready,
    open,
    snapshot_sent: snapshotSent,
    page_load: pageLoadSeq,
    obs_status: obsStatusMark,
  });
});

// Test-only: simulate VPS disconnect — cache bar drains at real-time rate
let disconnectTimer = null;
app.post("/api/v1/_test/simulate-disconnect", (req, res) => {
  const { start_delay = 120, target_delay = 120, drain_rate = 2 } = req.body;
  let currentDelay = start_delay;
  if (disconnectTimer) clearInterval(disconnectTimer);
  disconnectTimer = setInterval(() => {
    currentDelay = Math.max(0, currentDelay - drain_rate);
    const state = currentDelay <= 0 ? "buffer_exhausted" : "streaming";
    broadcastWs({
      type: "PipelineState",
      data: {
        state,
        event_id: 1,
        event_name: "Test Event",
        target_delay_secs: target_delay,
        session_start: null,
        local_buffer_chunks: Math.floor(currentDelay / 2),
        s3_queue_chunks: 0,
      },
    });
    if (currentDelay <= 0) {
      clearInterval(disconnectTimer);
      disconnectTimer = null;
    }
  }, 2000);
  res.json({ status: "ok", start_delay: currentDelay });
});

app.post("/api/v1/_test/simulate-reconnect", (req, res) => {
  if (disconnectTimer) {
    clearInterval(disconnectTimer);
    disconnectTimer = null;
  }
  res.json({ status: "ok" });
});

// --- Control rooms (#388) ---
// Default: no destinations (the tab strip stays hidden in every other spec).
// A spec seeds them with POST /api/v1/_test/control-rooms.
let controlRooms = { event: null, destinations: [] };
let controlRoomOpens = [];
let controlRoomInputs = [];
let controlRoomAccounts = {};
// A 16x16 solid red JPEG: the frame the fake screencast sends.
const CONTROL_ROOM_FRAME = require("fs").readFileSync(path.join(__dirname, "fixtures", "control-room-frame.jpg"));

app.get("/api/v1/control-rooms", (_req, res) => {
  const destinations = controlRooms.destinations.map((d) => ({
    ...d,
    ...(controlRoomAccounts[d.endpoint_id] || {}),
  }));
  res.json({ event: controlRooms.event, destinations });
});

app.post("/api/v1/control-rooms/:id/open", (req, res) => {
  const id = Number(req.params.id);
  if (!controlRooms.destinations.some((d) => d.endpoint_id === id)) {
    return res.status(404).send("unknown endpoint");
  }
  controlRoomOpens.push(id);
  res.json({ target_id: `T${id}` });
});

app.put("/api/v1/control-rooms/:id/account", (req, res) => {
  controlRoomAccounts[Number(req.params.id)] = {
    account: req.body.account || null,
    channel: req.body.channel || null,
    sure: !!req.body.sure,
  };
  res.status(204).end();
});

app.post("/api/v1/_test/control-rooms", (req, res) => {
  controlRooms = req.body;
  controlRoomOpens = [];
  controlRoomInputs = [];
  controlRoomAccounts = {};
  res.json({ ok: true });
});

// Send one relay message (e.g. {t:"clip"}) to every open room socket of a target.
let controlRoomSockets = [];
app.post("/api/v1/_test/control-rooms/send", (req, res) => {
  const open = controlRoomSockets.filter((s) => s.target === req.body.target && s.ws.readyState === 1);
  for (const s of open) s.ws.send(JSON.stringify(req.body.msg));
  res.json({ sent: open.length });
});

app.get("/api/v1/_test/control-rooms", (_req, res) => {
  res.json({ opens: controlRoomOpens, inputs: controlRoomInputs, accounts: controlRoomAccounts });
});

// SPA fallback: serve index.html for any non-API route that wasn't matched by static
app.get("*", (req, res) => {
  res.sendFile(path.join(distDir, "index.html"));
});

// --- WebSocket endpoint (broadcasts delivery status) ---
const { WebSocketServer } = require("ws");

const PORT = 8910;
const server = app.listen(PORT, () => {
  console.log(`Mock API server running on http://127.0.0.1:${PORT}`);
});

// Two websocket endpoints share the server, so both run in noServer mode
// (a `{server, path}` WebSocketServer aborts every upgrade for other paths).
const wss = new WebSocketServer({ noServer: true });
const crWss = new WebSocketServer({ noServer: true });
server.on("upgrade", (req, socket, head) => {
  const { pathname } = new URL(req.url, "http://127.0.0.1");
  const target = pathname === "/api/v1/ws" ? wss : pathname === "/api/v1/control-rooms/ws" ? crWss : null;
  if (!target) {
    socket.destroy();
    return;
  }
  target.handleUpgrade(req, socket, head, (ws) => target.emit("connection", ws, req));
});

// #388: the fake control-room screencast: the tab's URL, the frame size,
// one JPEG frame; every input message is recorded for the spec to read.
crWss.on("connection", (ws, req) => {
  const target = new URL(req.url, "http://127.0.0.1").searchParams.get("target") || "";
  const id = Number(target.replace(/^T/, ""));
  const dest = controlRooms.destinations.find((d) => d.endpoint_id === id);
  ws.send(JSON.stringify({ t: "url", url: dest ? dest.url : "about:blank" }));
  ws.send(JSON.stringify({ t: "meta", w: 16, h: 16 }));
  ws.send(CONTROL_ROOM_FRAME);
  controlRoomSockets.push({ target, ws });
  ws.on("message", (data) => {
    try {
      controlRoomInputs.push({ target, ...JSON.parse(String(data)) });
    } catch (_) {
      // not JSON: ignored, as the real relay does
    }
  });
});

// #377: a client can safely receive a test push only when ALL hold:
//  - it is OPEN;
//  - it belongs to the LATEST page load (a socket left over from a previous
//    test's page or from before a page.reload() never counts);
//  - its connect-time snapshot (sent 200 ms after `connection`, see
//    wss.on("connection")) already went out, so it cannot overwrite the push;
//  - its page's `load_initial_state` HTTP chain finished (the bookkeeping
//    middleware at the top), so no in-flight initial fetch can overwrite it.
// The page's FIRST socket may connect before or after its chain's
// `obs/status` arrives (both start together), so the page load is the key for
// it. A RECONNECT socket of the same page re-runs the chain, so it also needs
// an `obs/status` that arrived after it connected.
function isWsClientReady(client) {
  return (
    client.readyState === 1 &&
    client.pageLoadSeq === pageLoadSeq &&
    client.snapshotSent === true &&
    obsStatusMark.pageLoad === pageLoadSeq &&
    (client.firstOfPageLoad || obsStatusMark.conn >= client.connSeq)
  );
}
let lastConnPageLoad = -1; // page load of the most recent WebSocket connection

// Broadcast a message to all connected WebSocket clients. Returns how many
// OPEN clients it was sent to (`delivered`, 0 = dropped on the floor) and how
// many of those were broadcast-ready (`ready`, the number lib/ws.ts asserts).
function broadcastWs(message) {
  const data = JSON.stringify(message);
  let delivered = 0;
  let ready = 0;
  wss.clients.forEach((client) => {
    if (client.readyState === 1) {
      if (isWsClientReady(client)) ready += 1;
      client.send(data);
      delivered += 1;
    }
  });
  return { delivered, ready };
}

wss.on("connection", (ws) => {
  // #377: tie the socket to the page load that opened it and number it
  // (see isWsClientReady()).
  ws.pageLoadSeq = pageLoadSeq;
  wsConnSeq += 1;
  ws.connSeq = wsConnSeq;
  ws.firstOfPageLoad = lastConnPageLoad !== pageLoadSeq;
  lastConnPageLoad = pageLoadSeq;
  console.log(
    `[ws] Client connected (page_load=${pageLoadSeq} conn=${wsConnSeq} first_of_page=${ws.firstOfPageLoad})`,
  );

  // Choose the initial delivery payload based on the active scenario.
  let deliveryData;
  if (
    scenario === "outage-rescue" ||
    scenario === "outage-silent" ||
    scenario === "outage-attention" ||
    scenario === "source-ended"
  ) {
    deliveryData = buildOutageDelivery(scenario);
  } else if (scenario === "fb-health") {
    deliveryData = buildFbHealthDelivery();
  } else if (scenario === "fast-endpoint") {
    // Keep the target the operator set (a reload must show it).
    deliveryData = cachedDelivery.endpoints && cachedDelivery.endpoints.length
      ? cachedDelivery
      : buildFastEndpointDelivery(9);
  } else if (scenario === "zero-endpoints") {
    deliveryData = {
      instance_name: "rs-delivery-evt1",
      status: "running",
      server_ip: "1.2.3.4",
      endpoint_count: 0,
      endpoints: [],
    };
  } else if (scenario === "last-endpoint") {
    deliveryData = {
      instance_name: "rs-delivery-evt1",
      status: "running",
      server_ip: "1.2.3.4",
      endpoint_count: 1,
      endpoints: [
        {
          alias: "yt1",
          alive: true,
          current_chunk_id: 142,
          bytes_processed_total: 1073741824,
          chunks_processed: 1847,
          chunk_delay_secs: 3.2,
          stall_reason: null,
          ffmpeg_restart_count: 0,
          // reconnect_count mirrors ffmpeg_restart_count for PusherKind::Rust
          // endpoints (#103). Always present so the dashboard can read it
          // uniformly regardless of which pusher the endpoint uses.
          reconnect_count: 0,
          last_error: null,
          is_fast: false,
          delivery_mode: "normal",
          rescue_eta_secs: null,
        },
      ],
    };
  } else {
    deliveryData = {
      instance_name: "rs-delivery-evt1",
      status: "running",
      server_ip: "1.2.3.4",
      endpoint_count: 2,
      endpoints: [
        {
          alias: "YouTube Main",
          alive: true,
          current_chunk_id: 142,
          bytes_processed_total: 1073741824,
          chunks_processed: 1847,
          chunk_delay_secs: 3.2,
          stall_reason: null,
          ffmpeg_restart_count: 0,
          last_error: null,
          is_fast: false,
          delivery_mode: "normal",
          rescue_eta_secs: null,
        },
        {
          alias: "Facebook Page",
          alive: true,
          current_chunk_id: 140,
          bytes_processed_total: 943718400,
          chunks_processed: 1620,
          chunk_delay_secs: 45.0,
          stall_reason: "chunk_gap",
          ffmpeg_restart_count: 3,
          last_error: "S3 fetch timeout",
          is_fast: false,
          delivery_mode: "normal",
          rescue_eta_secs: null,
        },
      ],
    };
  }

  // For scenarios that need an "active" pipeline (zero-endpoints,
  // last-endpoint), also emit a PipelineState event so the frontend
  // knows we're in streaming/buffering and shows the banner/controls.
  const activePipelineScenarios = [
    "zero-endpoints",
    "last-endpoint",
    "outage-rescue",
    "outage-silent",
    "outage-attention",
    "source-ended",
    "fb-health",
    "fast-endpoint",
  ];
  const pipelineData = activePipelineScenarios.includes(scenario)
    ? {
        state: "streaming",
        event_id: 1,
        event_name:
          scenario === "last-endpoint" ? "test-event" : "Sunday Service",
        target_delay_secs: 120,
        session_start: new Date().toISOString(),
        local_buffer_chunks: 10,
        s3_queue_chunks: 5,
        cache_duration_secs: 118.0,
      }
    : null;

  // Update cache and send after a brief delay
  cachedDelivery = deliveryData;
  setTimeout(() => {
    if (ws.readyState === ws.OPEN) {
      ws.send(JSON.stringify({ type: "DeliveryStatus", data: deliveryData }));
      if (pipelineData) {
        ws.send(JSON.stringify({ type: "PipelineState", data: pipelineData }));
      }
      // #377: from here on a `_test/ws-broadcast` can no longer be
      // overwritten by this connect-time snapshot -- /_test/ws-clients
      // counts this client as ready.
      ws.snapshotSent = true;
    }
  }, 200);

  ws.on("close", () => {
    console.log("[ws] Client disconnected");
  });
});
