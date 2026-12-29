import { test, expect, APIRequestContext } from "@playwright/test";
import * as fs from "fs";
import * as path from "path";
import { broadcast, waitForWsClient } from "./lib/ws";

// #488: the program comes from OBS or from streamer. The dashboard names the
// one that is chosen, its button asks for a broadcast in the name of a
// person, and what streamer refuses stands on the page.

const API = "http://127.0.0.1:8910/api/v1";
const tauriMockScript = fs.readFileSync(path.join(__dirname, "tauri-mock.js"), "utf-8");
const ALLOWED_CONSOLE = [/integrity.*attribute.*currently ignored.*subresource integrity/i];

let consoleMessages: string[] = [];
let allowed: RegExp[] = [];

test.beforeEach(async ({ page, request }) => {
  consoleMessages = [];
  allowed = [...ALLOWED_CONSOLE];
  page.on("console", (msg) => {
    if (msg.type() === "error" || msg.type() === "warning") {
      consoleMessages.push(`[${msg.type()}] ${msg.text()}`);
    }
  });
  page.on("pageerror", (e) => consoleMessages.push(`[pageerror] ${e.message}`));
  await page.addInitScript(tauriMockScript);
  await request.post(`${API}/__reset`);
});

test.afterEach(async ({ request }) => {
  await request.post(`${API}/__reset`);
  expect(consoleMessages.filter((m) => !allowed.some((r) => r.test(m)))).toEqual([]);
});

/** The state of the application, as the server sends it to an open page. */
function status(data: object) {
  return {
    type: "ObsStatus",
    data: { connected: true, streaming: false, recording: false, summary: "", ...data },
  };
}

async function commands(request: APIRequestContext) {
  return (await request.get(`${API}/_test/broadcast-commands`)).json();
}

test("streamer is named, and its button ends a broadcast also during an outage", async ({ page, request }) => {
  await page.goto("/");
  await waitForWsClient(page, request);
  const name = page.getByTestId("broadcast-app");
  const state = page.getByTestId("broadcast-state");
  const button = page.getByTestId("obs-stream-toggle");

  await broadcast(request, status({ app: "streamer", wanted: false }));
  await expect(name).toHaveText("streamer");
  await expect(state).toHaveText("Connected");
  await expect(button).toHaveText("Start");
  await button.click();
  await expect.poll(() => commands(request)).toEqual([{ on: true, by: "restreamer-page" }]);

  await broadcast(request, status({ app: "streamer", wanted: true, streaming: true }));
  await expect(state).toHaveText("Streaming");
  await expect(button).toHaveText("Stop");

  // Asked for, and nothing gets through: a person must be able to end it.
  await broadcast(request, status({ app: "streamer", wanted: true }));
  await expect(state).toHaveText("Connecting …");
  await expect(button).toHaveText("Stop");
  await button.click();
  await expect
    .poll(() => commands(request))
    .toEqual([
      { on: true, by: "restreamer-page" },
      { on: false, by: "restreamer-page" },
    ]);
  await expect(page.getByTestId("action-error")).toHaveCount(0);
});

test("what streamer refuses stands on the page until the next press", async ({ page, request }) => {
  // The browser itself writes a refused request into its console.
  allowed.push(/Failed to load resource.*403/);
  await page.goto("/");
  await waitForWsClient(page, request);
  await broadcast(request, status({ app: "streamer", wanted: false }));
  const text = "Streamer to dovolí len ľuďom a meno „restreamer-page“ medzi nimi nemá.";
  await request.post(`${API}/_test/broadcast-refusal`, { data: { status: 403, text } });

  const button = page.getByTestId("obs-stream-toggle");
  const error = page.getByTestId("action-error");
  await button.click();
  await expect(error).toContainText(text);
  await page.getByTestId("action-error-dismiss").click();
  await expect(error).toHaveCount(0);

  // The page lives on: refused once more, then done.
  await expect(button).toBeEnabled();
  await button.click();
  await expect(error).toContainText(text);
  await request.post(`${API}/_test/broadcast-refusal`, { data: { status: 200, text: "" } });
  await button.click();
  await expect(error).toHaveCount(0);
  await expect.poll(async () => (await commands(request)).length).toBe(3);
});

test("a refused start of the delivery says why", async ({ page }) => {
  allowed.push(/Failed to load resource.*409/);
  // Another person began another event a moment ago.
  const body = "Ešte beží vysielanie „Skúška“. Najprv ho zastav.";
  await page.route("**/events/1/start-stream", (route) => route.fulfill({ status: 409, body }));
  await page.goto("/");
  await page.getByTestId("event-selector").selectOption("1");
  await page.getByTestId("start-delivering").click();
  await expect(page.getByTestId("action-error")).toContainText(`Spustenie sa nepodarilo: ${body}`);
});

test("OBS stays as it was", async ({ page, request }) => {
  await page.goto("/");
  await waitForWsClient(page, request);
  // A server that says nothing about the application is one with OBS.
  await broadcast(request, status({ streaming: true }));
  await expect(page.getByTestId("broadcast-app")).toHaveText("OBS");
  await expect(page.getByTestId("broadcast-state")).toHaveText("Streaming");
  const button = page.getByTestId("obs-stream-toggle");
  await expect(button).toHaveText("Stop");
  await button.click();
  await expect.poll(() => commands(request)).toEqual([{ on: false, by: "restreamer-page" }]);
});

test("the application is chosen in the settings", async ({ page, request }) => {
  // The browser itself writes a refused request into its console.
  allowed.push(/Failed to load resource.*400/);
  await page.goto("/settings");
  await page.getByTestId("settings-tab-config").click();
  const app = page.getByTestId("broadcast-app-select");
  await expect(app).toHaveValue("obs");
  await expect(page.getByTestId("obs-ws-url")).toHaveValue("ws://127.0.0.1:4455");
  await expect(page.getByTestId("streamer-url")).toHaveCount(0);

  await app.selectOption("streamer");
  await expect(page.getByTestId("obs-ws-url")).toHaveCount(0);
  const url = page.getByTestId("streamer-url");
  await expect(url).toHaveValue("http://127.0.0.1:8785");
  await url.fill("10.0.0.5:8785");
  await page.getByTestId("obs-settings-save").click();
  await expect(page.getByText("Error: broadcast.streamer_url must begin with http://")).toBeVisible();
  await url.fill("http://10.0.0.5:8785");
  await page.getByTestId("obs-settings-save").click();
  await expect(page.getByText("Saved")).toBeVisible();
  const config = await (await request.get(`${API}/config`)).json();
  expect(config.broadcast).toEqual({ app: "streamer", streamer_url: "http://10.0.0.5:8785" });

  await page.reload();
  await page.getByTestId("settings-tab-config").click();
  await expect(app).toHaveValue("streamer");
  await expect(url).toHaveValue("http://10.0.0.5:8785");
});
