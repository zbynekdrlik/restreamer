// #466: the page hook that logs what the operator pressed in a control room
// and the dialogs, alerts and toasts the page showed. On 16.12.2026 the PP
// crew "could not press Go live" in a room, and nothing could say what they
// pressed or what YouTube Studio answered.
//
// This runs the very file the relay installs in every room page
// (crates/rs-api/src/control_room/activity_hook.js) in a real browser, on a
// routed studio.youtube.com page with Studio's shape: controls and dialogs
// inside shadow roots. The binding is a Playwright-exposed function here.
import { test, expect, Page } from "@playwright/test";
import * as fs from "fs";
import * as path from "path";

const BINDING = "__restreamerActivity";
const HOOK = fs
  .readFileSync(
    path.join(__dirname, "..", "crates", "rs-api", "src", "control_room", "activity_hook.js"),
    "utf-8",
  )
  .replace(/BINDING/g, BINDING);

type Report = { k: string; x?: number; y?: number; tag?: string; text?: string; disabled?: boolean };

function collectConsole(page: Page): string[] {
  const out: string[] = [];
  page.on("console", (m) => {
    if (m.type() === "error" || m.type() === "warning") out.push(`[${m.type()}] ${m.text()}`);
  });
  page.on("pageerror", (e) => out.push(`[pageerror] ${e.message}`));
  return out;
}

// A Studio-like page: a Go live button and a password field inside a shadow root.
const ROOM = `<!doctype html><title>room</title><body>
<ytcp-header id="host"></ytcp-header>
<script>
  const root = document.getElementById('host').attachShadow({ mode: 'open' });
  root.innerHTML = '<ytcp-button id="go" aria-disabled="true" style="display:inline-block;width:120px;height:40px">' +
    '<div class="label">Go live</div></ytcp-button>' +
    '<input id="pw" type="password" value="hunter2" placeholder="Enter your password" style="width:200px;height:30px">';
</script></body>`;

async function openRoom(page: Page): Promise<Report[]> {
  const reports: Report[] = [];
  await page.exposeFunction(BINDING, (payload: string) => {
    reports.push(JSON.parse(payload));
  });
  await page.route("https://studio.youtube.com/**", (r) =>
    r.fulfill({ status: 200, contentType: "text/html", body: ROOM }),
  );
  await page.addInitScript(HOOK);
  await page.goto("https://studio.youtube.com/video/x/livestreaming");
  return reports;
}

async function centerOf(page: Page, id: string) {
  return page.evaluate((id) => {
    const el = document.getElementById("host")!.shadowRoot!.getElementById(id)!;
    const r = el.getBoundingClientRect();
    return { x: r.x + r.width / 2, y: r.y + r.height / 2 };
  }, id);
}

test("a press names the control inside the shadow root and whether it was disabled", async ({ page }) => {
  const consoleMessages = collectConsole(page);
  const reports = await openRoom(page);

  const go = await centerOf(page, "go");
  await page.mouse.click(go.x, go.y);
  await expect.poll(() => reports.filter((r) => r.k === "press").length).toBe(1);
  expect(reports.find((r) => r.k === "press")).toEqual({
    k: "press",
    x: Math.round(go.x),
    y: Math.round(go.y),
    tag: "ytcp-button",
    text: "Go live",
    disabled: true,
  });

  // A page's own synthetic events are not the viewer's presses.
  await page.evaluate(() => {
    const el = document.getElementById("host")!.shadowRoot!.getElementById("go")!;
    el.dispatchEvent(new PointerEvent("pointerdown", { bubbles: true, composed: true }));
    (el as HTMLElement).click();
  });
  await page.waitForTimeout(300);
  expect(reports.filter((r) => r.k === "press").length).toBe(1);

  expect(consoleMessages).toEqual([]);
});

test("a press on a field reports its name, never what is typed in it", async ({ page }) => {
  const consoleMessages = collectConsole(page);
  const reports = await openRoom(page);

  const pw = await centerOf(page, "pw");
  await page.mouse.click(pw.x, pw.y);
  await page.keyboard.type("secret");
  await expect.poll(() => reports.filter((r) => r.k === "press").length).toBe(1);
  const press = reports.find((r) => r.k === "press")!;
  expect(press.tag).toBe("input");
  expect(press.text).toBe("Enter your password");
  expect(JSON.stringify(reports)).not.toContain("hunter2");
  expect(JSON.stringify(reports)).not.toContain("secret");

  expect(consoleMessages).toEqual([]);
});

test("a dialog or alert in a shadow root is reported when shown and when it goes", async ({ page }) => {
  const consoleMessages = collectConsole(page);
  const reports = await openRoom(page);

  // Studio's error dialog: an outer dialog with a nested role=dialog box.
  await page.evaluate(() => {
    const root = document.getElementById("host")!.shadowRoot!;
    const d = document.createElement("tp-yt-paper-dialog");
    d.id = "err";
    d.style.display = "block";
    d.innerHTML =
      '<h2>Something went wrong</h2><div role="dialog">Stream is not receiving data</div>' +
      '<div role="alert" style="display:none">hidden alert</div>';
    root.appendChild(d);
  });
  await expect
    .poll(() => reports.filter((r) => r.k === "dialog").map((r) => r.text), { timeout: 8000 })
    .toEqual(["Something went wrong Stream is not receiving data"]);

  await page.evaluate(() => document.getElementById("host")!.shadowRoot!.getElementById("err")!.remove());
  await expect
    .poll(() => reports.filter((r) => r.k === "dialog-closed").map((r) => r.text), { timeout: 8000 })
    .toEqual(["Something went wrong Stream is not receiving data"]);

  // Nothing about the hidden alert, nothing twice.
  expect(reports.filter((r) => r.k === "dialog").length).toBe(1);
  expect(JSON.stringify(reports)).not.toContain("hidden alert");
  expect(consoleMessages).toEqual([]);
});
