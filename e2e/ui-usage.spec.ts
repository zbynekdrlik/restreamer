import { test, expect, type APIRequestContext, type Page } from "@playwright/test";
import * as fs from "fs";
import * as path from "path";

// #457: the dashboard records how it is used (leptos-ui `usage.rs`): one
// capture-phase listener on `document` per click / change / submit, plus a
// `page` event per route change, sent to `POST /api/v1/ui-usage` every 10 s
// and by `navigator.sendBeacon` when the page is hidden. A control is named
// by its own `data-testid`. An automated session (`navigator.webdriver`,
// which Playwright sets) records nothing, so the positive tests make the
// page look like a person's browser first (`asAPerson`). The mock keeps
// every batch (`/api/v1/_test/ui-usage`) and answers the summary from them.
// Zero console errors is each test's last assertion.

const tauriMockScript = fs.readFileSync(path.join(__dirname, "tauri-mock.js"), "utf-8");

const ALLOWED_CONSOLE = [/integrity.*attribute.*currently ignored.*subresource integrity/i];

/** The flush period (`usage.rs` FLUSH_EVERY_MS). */
const FLUSH_MS = 10_000;

type UsageEvent = { ts_ms: number; page: string; control: string; kind: string };
type Post = { content_type: string; events: UsageEvent[] };
type Row = {
  page: string;
  control: string;
  kind: string;
  count: number;
  days_used: number;
  first_ms: number;
  last_ms: number;
  live: number;
};

let consoleMessages: string[] = [];

function watchConsole(page: Page) {
  page.on("console", (msg) => {
    if (msg.type() === "error" || msg.type() === "warning") {
      consoleMessages.push(`[${msg.type()}] ${msg.text()}`);
    }
  });
}

/** Playwright sets `navigator.webdriver`, which turns the log off: make the
 * page read as a person's browser. */
async function asAPerson(page: Page) {
  await page.addInitScript(() => {
    Object.defineProperty(navigator, "webdriver", { configurable: true, get: () => false });
  });
}

async function posts(request: APIRequestContext): Promise<Post[]> {
  const resp = await request.get("/api/v1/_test/ui-usage");
  expect(resp.status()).toBe(200);
  return ((await resp.json()) as { posts: Post[] }).posts;
}

/** What each recorded event says, without its time. */
async function recorded(request: APIRequestContext) {
  return (await posts(request))
    .flatMap((p) => p.events)
    .map((e) => ({ page: e.page, control: e.control, kind: e.kind }));
}

/** The page is being hidden (a tab switched away or closed). */
async function hide(page: Page) {
  await page.evaluate(() => {
    Object.defineProperty(document, "visibilityState", { configurable: true, get: () => "hidden" });
    Object.defineProperty(document, "hidden", { configurable: true, get: () => true });
    document.dispatchEvent(new Event("visibilitychange"));
  });
}

test.beforeEach(async ({ page, request }) => {
  consoleMessages = [];
  await page.addInitScript(tauriMockScript);
  await request.post("/api/v1/__reset");
});

test.afterEach(async ({ request }) => {
  await request.post("/api/v1/_test/ui-usage-reset");
  const real = consoleMessages.filter((m) => !ALLOWED_CONSOLE.some((r) => r.test(m)));
  expect(real).toEqual([]);
});

test("a person's clicks and changes arrive as exactly those events, page by page", async ({
  page,
  request,
}) => {
  watchConsole(page);
  await asAPerson(page);
  const startedAt = Date.now();
  await page.goto("/");
  await expect(page.locator(".audit-panel")).toBeVisible();
  await page.getByTestId("audit-source-filter").selectOption("operator");
  await page.getByTestId("nav-settings").click();
  await expect(page.getByTestId("settings-tab-templates")).toBeVisible();
  await page.getByTestId("settings-tab-templates").click();
  await expect(page.getByTestId("template-create")).toBeVisible();
  await page.getByTestId("nav-dashboard").click();
  await expect(page.locator(".audit-panel")).toBeVisible();
  await hide(page);

  const expected = [
    { page: "/", control: "", kind: "page" },
    // selectOption sets the value and fires change, no click.
    { page: "/", control: "audit-source-filter", kind: "change" },
    { page: "/", control: "nav-settings", kind: "click" },
    { page: "/settings", control: "", kind: "page" },
    { page: "/settings", control: "settings-tab-templates", kind: "click" },
    { page: "/settings", control: "nav-dashboard", kind: "click" },
    { page: "/", control: "", kind: "page" },
  ];
  await expect.poll(() => recorded(request), { timeout: 5000 }).toEqual(expected);

  // The hide handed the batch to sendBeacon (text/plain), and each stamp is
  // the browser's clock at the event, in order.
  const all = await posts(request);
  expect(all.map((p) => p.content_type.split(";")[0])).toEqual(["text/plain"]);
  const stamps = all.flatMap((p) => p.events).map((e) => e.ts_ms);
  const doneAt = Date.now();
  for (const [i, ts] of stamps.entries()) {
    expect(ts, `event ${i}`).toBeGreaterThanOrEqual(startedAt);
    expect(ts, `event ${i}`).toBeLessThanOrEqual(doneAt);
    if (i > 0) expect(ts, `event ${i}`).toBeGreaterThanOrEqual(stamps[i - 1]);
  }
});

test("using a control shows up in the read endpoint, a label click counted once", async ({
  page,
  request,
}) => {
  watchConsole(page);
  await asAPerson(page);
  await page.goto("/uploads");
  const filter = page.getByTestId("uploads-filter");
  await expect(filter).toBeVisible();
  // Clicking the label's text: the browser then clicks the checkbox itself.
  await page.locator("label.uploads-filter").click({ position: { x: 60, y: 5 } });
  await expect(filter).toBeChecked();
  await filter.click();
  await expect(filter).not.toBeChecked();
  await hide(page);
  await expect.poll(async () => (await posts(request)).length, { timeout: 5000 }).toBe(1);

  const resp = await request.get("/api/v1/ui-usage/summary?days=1");
  expect(resp.status()).toBe(200);
  const summary = (await resp.json()) as { days: number; events: number; rows: Row[] };
  expect(summary.days).toBe(1);
  const row = (control: string, kind: string) =>
    summary.rows.find((r) => r.page === "/uploads" && r.control === control && r.kind === kind);
  expect(row("uploads-filter", "click")?.count).toBe(2);
  expect(row("uploads-filter", "change")?.count).toBe(2);
  expect(row("", "page")?.count).toBe(1);
  expect(row("uploads-filter", "click")?.days_used).toBe(1);
  expect(summary.rows.some((r) => r.control === "<label>")).toBe(false);
  expect(summary.events).toBe(5);
});

test("what was recorded goes out every 10 s by fetch", async ({ page, request }) => {
  watchConsole(page);
  await asAPerson(page);
  await page.goto("/");
  await expect(page.locator(".audit-panel")).toBeVisible();
  await page.getByTestId("nav-settings").click();
  await expect(page.getByTestId("settings-tab-events")).toBeVisible();

  await expect
    .poll(async () => (await posts(request)).length, { timeout: FLUSH_MS + 5000 })
    .toBe(1);
  const [post] = await posts(request);
  expect(post.content_type).toMatch(/^application\/json/);
  expect(post.events.map((e) => [e.page, e.control, e.kind])).toEqual([
    ["/", "", "page"],
    ["/", "nav-settings", "click"],
    ["/settings", "", "page"],
  ]);
});

test("an automated session and a browser with restreamer_no_usage send nothing", async ({
  page,
  browser,
  request,
}) => {
  // `page` keeps Playwright's navigator.webdriver === true; `marked` reads
  // as a person's browser but carries the opt-out key.
  watchConsole(page);
  const markedContext = await browser.newContext({ baseURL: test.info().project.use.baseURL });
  try {
    const marked = await markedContext.newPage();
    watchConsole(marked);
    await marked.addInitScript(tauriMockScript);
    await asAPerson(marked);
    await marked.addInitScript(() => localStorage.setItem("restreamer_no_usage", "1"));
    for (const p of [page, marked]) {
      await p.goto("/");
      await expect(p.locator(".audit-panel")).toBeVisible();
      await p.getByTestId("nav-settings").click();
      await expect(p.getByTestId("settings-tab-events")).toBeVisible();
      await hide(p);
    }
    await page.waitForTimeout(1000);
    expect(await posts(request)).toEqual([]);
  } finally {
    await markedContext.close();
  }
});

test("a page loaded and left untouched records no view (the operator window's own start)", async ({
  page,
  request,
}) => {
  watchConsole(page);
  await asAPerson(page);
  await page.goto("/");
  await expect(page.locator(".audit-panel")).toBeVisible();
  await page.reload();
  await expect(page.locator(".audit-panel")).toBeVisible();
  await hide(page);
  await page.waitForTimeout(1000);
  expect(await posts(request), "no input, no view").toEqual([]);
});

test("a view owed while the page cannot be seen is recorded once it is seen and used", async ({
  page,
  request,
}) => {
  watchConsole(page);
  await asAPerson(page);
  // The window is not focused at load (a Tauri window behind OBS).
  await page.addInitScript(() => {
    let focused = false;
    document.hasFocus = () => focused;
    (window as unknown as { rsFocus: () => void }).rsFocus = () => {
      focused = true;
      window.dispatchEvent(new Event("focus"));
    };
  });
  await page.goto("/");
  await expect(page.locator(".audit-panel")).toBeVisible();
  // A key press while unfocused: a use, but the page cannot be seen yet.
  await page.keyboard.press("Shift");
  await page.evaluate(() => (window as unknown as { rsFocus: () => void }).rsFocus());
  await hide(page);
  await expect.poll(() => recorded(request), { timeout: 5000 }).toEqual([
    { page: "/", control: "", kind: "page" },
  ]);
});

test("a click on a modal backdrop counts, a click inside the modal does not", async ({
  page,
  request,
}) => {
  watchConsole(page);
  await asAPerson(page);
  await page.goto("/settings");
  await page.getByTestId("event-new-from-template").click();
  const overlay = page.getByTestId("template-modal-overlay");
  await expect(overlay).toBeVisible();
  // Inside the modal's body (a heading, no control): not counted.
  await page.getByRole("heading", { name: "New Event from Template" }).click();
  await expect(overlay).toBeVisible();
  // On the backdrop itself: the dismiss control.
  await overlay.click({ position: { x: 5, y: 5 } });
  await expect(overlay).toBeHidden();
  await hide(page);
  await expect.poll(() => recorded(request), { timeout: 5000 }).toEqual([
    { page: "/settings", control: "", kind: "page" },
    { page: "/settings", control: "event-new-from-template", kind: "click" },
    { page: "/settings", control: "template-modal-overlay", kind: "click" },
  ]);
});

test("every control rendered on every page carries its own data-testid", async ({ page }) => {
  watchConsole(page);
  const CONTROLS = "button, input, select, textarea, a[href], form, [data-usage=control]";
  const missing = async (where: string) =>
    (
      await page.locator(CONTROLS).evaluateAll((els) =>
        els
          .filter((el) => !el.getAttribute("data-testid"))
          .map((el) => `${el.tagName.toLowerCase()} "${(el.textContent || "").trim().slice(0, 40)}"`),
      )
    ).map((m) => `${where}: ${m}`);
  const gaps: string[] = [];
  let seen = 0;

  await page.goto("/");
  await expect(page.locator(".audit-panel")).toBeVisible();
  seen += await page.locator(CONTROLS).count();
  gaps.push(...(await missing("/")));
  await page.getByTestId("nav-settings").click();
  for (const tab of ["events", "templates", "config"]) {
    await page.getByTestId(`settings-tab-${tab}`).click();
    await expect(page.getByTestId(`settings-tab-${tab}`)).toHaveClass(/active/);
    seen += await page.locator(CONTROLS).count();
    gaps.push(...(await missing(`/settings ${tab}`)));
  }
  await page.goto("/uploads");
  await expect(page.getByTestId("uploads-filter")).toBeVisible();
  seen += await page.locator(CONTROLS).count();
  gaps.push(...(await missing("/uploads")));

  expect(seen, "the walk must see controls").toBeGreaterThan(20);
  expect(gaps).toEqual([]);
});
