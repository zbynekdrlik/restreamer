import { test, expect } from "@playwright/test";
import * as fs from "fs";
import * as path from "path";
import { broadcast, waitForWsClient } from "./lib/ws";

// Inject the Tauri mock so the Leptos app runs in browser mode (fetch over
// HTTP, not Tauri IPC), matching every other frontend spec in this suite.
const tauriMockScript = fs.readFileSync(
  path.join(__dirname, "tauri-mock.js"),
  "utf-8",
);

// Chromium-level warnings that are not application bugs.
const ALLOWED_CONSOLE = [
  /integrity.*attribute.*currently ignored.*subresource integrity/i,
];

// Task T19 — outage-survival UX, #263 — what it says.
//
// The dashboard semaphore must read CALM, not alarming, for a survivable
// outage: a single BLUE banner that names the outputs, what each of them sends
// and how long the return takes, and a blue endpoint node — never a wall of
// red. Only a genuine auth-reject (lifecycle="attention") goes RED, and when
// anything is red the calm banner must be suppressed so the operator's eye
// lands on the thing that actually needs them.
//
// Data is seeded through the existing scenario-based mock-api harness rather
// than `page.route`: the mock backs BOTH the HTTP cached-status load and the
// WebSocket DeliveryStatus push that follows it, so the two stay coherent. A
// `page.route` that fulfilled only cached-status would be clobbered ~200ms
// later by the mock's WS broadcast resetting lifecycle to the default "live".

// #455: an outage with the rescue clip and one that sends nothing (YouTube) are
// the same calm state; the banner and the badge say what viewers get.
for (const { scenario, badge, line } of [
  {
    scenario: "outage-rescue",
    badge: "RESCUE ~45s",
    line: "yt1: beží náhradné video, vysielanie sa vráti asi 45 s po obnovení signálu",
  },
  {
    scenario: "outage-silent",
    badge: "VÝPADOK, NEPOSIELA SA NIČ ~2m 0s",
    line: "yt1: neposiela sa nič, vysielanie sa vráti asi 2 min po obnovení signálu",
  },
]) {
  test(`survivable outage (${scenario}) shows calm blue banner, not red wall, clean console`, async ({
    page,
    request,
  }) => {
    const consoleMessages: string[] = [];
    page.on("console", (msg) => {
      if (msg.type() === "error" || msg.type() === "warning") {
        consoleMessages.push(`[${msg.type()}] ${msg.text()}`);
      }
    });

    await page.addInitScript(tauriMockScript);
    await request.post("http://127.0.0.1:8910/api/v1/__reset");
    // Seed BEFORE navigating so cached-status + the WS connect payload both
    // describe one endpoint in the survivable "rescue" lifecycle.
    await request.post("http://127.0.0.1:8910/api/v1/_test/scenario", {
      data: { scenario },
    });

    await page.goto("/");

    // Calm, single blue banner — survivable outage, recovering automatically.
    const banner = page.locator(".banner--recovering");
    await expect(banner).toBeVisible({ timeout: 10000 });
    await expect(banner).toContainText(
      "Výpadok na 1 z 1 výstupov. Obnoví sa sám, netreba nič robiť.",
    );
    await expect(banner.locator("li")).toHaveText([line]);

    // The endpoint node is blue (recovering), and NOTHING is red (attention).
    await expect(page.locator(".endpoint-node.recovering")).toBeVisible();
    await expect(page.locator(".endpoint-node.attention")).toHaveCount(0);
    await expect(page.locator(".endpoint-mode-rescue")).toHaveText(badge);

    // Zero browser console errors / warnings (subresource integrity exempted).
    const real = consoleMessages.filter(
      (m) => !ALLOWED_CONSOLE.some((r) => r.test(m)),
    );
    expect(real).toEqual([]);
  });
}

test("auth-reject endpoint is red and suppresses the calm banner", async ({
  page,
  request,
}) => {
  const consoleMessages: string[] = [];
  page.on("console", (msg) => {
    if (msg.type() === "error" || msg.type() === "warning") {
      consoleMessages.push(`[${msg.type()}] ${msg.text()}`);
    }
  });

  await page.addInitScript(tauriMockScript);
  await request.post("http://127.0.0.1:8910/api/v1/__reset");
  // One endpoint in the "attention" lifecycle (rejected stream key) — this is
  // the case that genuinely needs the operator, so it MUST be red.
  await request.post("http://127.0.0.1:8910/api/v1/_test/scenario", {
    data: { scenario: "outage-attention" },
  });

  await page.goto("/");

  // The endpoint node is red (attention).
  await expect(page.locator(".endpoint-node.attention")).toBeVisible({
    timeout: 10000,
  });
  // The calm banner is suppressed whenever anything needs attention, so the
  // operator's eye is not lulled by a "no action needed" message.
  await expect(page.locator(".banner--recovering")).toHaveCount(0);

  // Zero browser console errors / warnings (subresource integrity exempted).
  const real = consoleMessages.filter(
    (m) => !ALLOWED_CONSOLE.some((r) => r.test(m)),
  );
  expect(real).toEqual([]);
});

// --- #263: several outputs, a server that does not answer, the end ---

const endpoint = (alias: string, over: Record<string, unknown> = {}) => ({
  alias,
  alive: true,
  current_chunk_id: 100,
  bytes_processed_total: 1000000,
  chunks_processed: 90,
  chunk_delay_secs: 120.0,
  delivery_mode: "normal",
  rescue_eta_secs: null,
  lifecycle: "live",
  ...over,
});
const deliveryStatus = (endpoints: unknown[]) => ({
  type: "DeliveryStatus",
  data: {
    instance_name: "rs-delivery-evt1",
    status: "running",
    server_ip: "1.2.3.4",
    endpoint_count: endpoints.length,
    endpoints,
  },
});
const pipelineTick = {
  type: "PipelineState",
  data: {
    state: "streaming",
    event_id: 1,
    event_name: "Sunday Service",
    target_delay_secs: 120,
    session_start: null,
    local_buffer_chunks: 10,
    s3_queue_chunks: 5,
    cache_duration_secs: 118.0,
  },
};

test("the outage banner says per output what viewers get, and when it is over", async ({
  page,
  request,
}) => {
  const consoleMessages: string[] = [];
  page.on("console", (msg) => {
    if (msg.type() === "error" || msg.type() === "warning") {
      consoleMessages.push(`[${msg.type()}] ${msg.text()}`);
    }
  });
  await page.clock.install();
  await page.addInitScript(tauriMockScript);
  await request.post("http://127.0.0.1:8910/api/v1/__reset");
  await request.post("http://127.0.0.1:8910/api/v1/_test/scenario", {
    data: { scenario: "outage-silent" },
  });
  await page.goto("/");
  await waitForWsClient(page, request);

  const banner = page.locator(".banner--recovering");
  await broadcast(
    request,
    deliveryStatus([
      endpoint("YT A", { delivery_mode: "silent", rescue_eta_secs: 120, lifecycle: "rescue" }),
      endpoint("YT B", { delivery_mode: "silent", rescue_eta_secs: 120, lifecycle: "rescue" }),
      endpoint("FB", { delivery_mode: "rescue", rescue_eta_secs: 120, lifecycle: "rescue" }),
      endpoint("VK", { delivery_mode: "recovering", rescue_eta_secs: 30, lifecycle: "recovering" }),
      endpoint("RTMP", { stall_reason: "connection refused", lifecycle: "buffering" }),
      endpoint("OK"),
    ]),
  );
  await expect(banner).toContainText("Výpadok na 5 z 6 výstupov.");
  await expect(banner.locator("li")).toHaveText([
    "YT A, YT B: neposiela sa nič, vysielanie sa vráti asi 2 min po obnovení signálu",
    "FB: beží náhradné video, vysielanie sa vráti asi 2 min po obnovení signálu",
    "VK: vysielanie sa vracia, ešte asi 30 s",
    "RTMP: spojenie sa obnovuje",
  ]);

  // Everything sends again: said for 30 s, then the dashboard is plain.
  const restored = page.locator(".banner--restored");
  await expect(restored).toHaveCount(0);
  await broadcast(request, deliveryStatus([endpoint("YT A"), endpoint("FB")]));
  await expect(banner).toHaveCount(0);
  await expect(restored).toHaveText("Výpadok skončil, všetky výstupy opäť vysielajú.");
  await page.clock.fastForward(31_000);
  await expect(restored).toHaveCount(0);

  // The buffer filling up at the start of a broadcast is no outage, and its
  // end is no recovery.
  await broadcast(
    request,
    deliveryStatus([
      endpoint("YT A", { delivery_mode: "warmup", rescue_eta_secs: 60, lifecycle: "recovering" }),
    ]),
  );
  await expect(page.locator(".endpoint-mode-warmup")).toBeVisible();
  await expect(banner).toHaveCount(0);
  await broadcast(request, deliveryStatus([endpoint("YT A")]));
  await expect(page.locator(".endpoint-mode-warmup")).toHaveCount(0);
  await expect(restored).toHaveCount(0);

  // A late chunk is said as that: no clip, no broken connection, and no
  // "outage over" when it comes.
  await broadcast(
    request,
    deliveryStatus([
      endpoint("YT A", { delivery_mode: "waiting", lifecycle: "rescue" }),
      endpoint("FB", { stall_reason: "chunk_gap", lifecycle: "buffering" }),
    ]),
  );
  await expect(banner).toHaveText(
    "Ďalšia časť vysielania mešká (YT A, FB). Zvyčajne dobehne sama, netreba nič robiť.",
  );
  await expect(page.locator(".endpoint-mode-rescue")).toHaveText("ČAKÁ NA DÁTA");
  await broadcast(request, deliveryStatus([endpoint("YT A"), endpoint("FB")]));
  await expect(banner).toHaveCount(0);
  await expect(restored).toHaveCount(0);

  const real = consoleMessages.filter((m) => !ALLOWED_CONSOLE.some((r) => r.test(m)));
  expect(real).toEqual([]);
});

test("a delivery server that stopped answering is said, not hidden behind old data", async ({
  page,
  request,
}) => {
  const consoleMessages: string[] = [];
  page.on("console", (msg) => {
    if (msg.type() === "error" || msg.type() === "warning") {
      consoleMessages.push(`[${msg.type()}] ${msg.text()}`);
    }
  });
  // The page's own connection can be cut, and the server's status held back:
  // the mock sends one to every new socket, the real host does not.
  let cutPage = () => {};
  let holdStatus = false;
  await page.routeWebSocket(/\/api\/v1\/ws$/, (ws) => {
    const server = ws.connectToServer();
    server.onMessage((m) => {
      if (!(holdStatus && String(m).includes('"DeliveryStatus"'))) ws.send(m);
    });
    cutPage = () => {
      void server.close();
      void ws.close();
    };
  });
  await page.clock.install();
  await page.addInitScript(tauriMockScript);
  await request.post("http://127.0.0.1:8910/api/v1/__reset");
  await request.post("http://127.0.0.1:8910/api/v1/_test/scenario", {
    data: { scenario: "outage-silent" },
  });
  await page.goto("/");
  await waitForWsClient(page, request);
  await broadcast(request, deliveryStatus([endpoint("YT A")]));
  await expect(page.locator(".banner--recovering")).toHaveCount(0);

  // The host keeps sending PipelineState every 2 s; only the server's own
  // status is missing. A pause of ~40 s is normal in an outage (#288).
  const silent = page.getByTestId("server-silent-banner");
  await page.clock.fastForward(45_000);
  await broadcast(request, pipelineTick);
  await expect(silent).toHaveCount(0);
  await page.clock.fastForward(80_000);
  await broadcast(request, pipelineTick);
  await expect(silent).toHaveText(
    "Server, ktorý posiela vysielanie ďalej, neodpovedá už 2 min. Zvyčajne vypadol internet v budove, skontrolujte pripojenie. Stav výstupov nižšie je spred výpadku.",
  );

  // The page reconnects while the server is still silent: no false end.
  holdStatus = true;
  cutPage();
  await page.clock.fastForward(2_000);
  await waitForWsClient(page, request);
  await broadcast(request, pipelineTick);
  await expect(silent).toBeVisible();
  await expect(page.locator(".banner--restored")).toHaveCount(0);
  holdStatus = false;

  // It answers again and every output sends.
  await broadcast(request, deliveryStatus([endpoint("YT A")]));
  await expect(silent).toHaveCount(0);
  await expect(page.locator(".banner--restored")).toBeVisible();

  // The operator stops the broadcast: nothing to warn about, however long.
  await page.clock.fastForward(31_000);
  await broadcast(request, {
    ...pipelineTick,
    data: { ...pipelineTick.data, state: "idle", event_id: null, event_name: null },
  });
  await page.clock.fastForward(120_000);
  await broadcast(request, {
    ...pipelineTick,
    data: { ...pipelineTick.data, state: "idle", event_id: null, event_name: null },
  });
  await expect(silent).toHaveCount(0);

  const real = consoleMessages.filter((m) => !ALLOWED_CONSOLE.some((r) => r.test(m)));
  expect(real).toEqual([]);
});
