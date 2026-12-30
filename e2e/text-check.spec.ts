import { test, expect, Page, APIRequestContext } from "@playwright/test";
import * as fs from "fs";
import * as path from "path";

// #83: grammar mistakes in the texts of our broadcasts on YouTube, shown to
// the operator on the dashboard.

const API = "http://127.0.0.1:8910/api/v1";
const tauriMockScript = fs.readFileSync(path.join(__dirname, "tauri-mock.js"), "utf-8");
const ALLOWED_CONSOLE = [/integrity.*attribute.*currently ignored.*subresource integrity/i];

const CHECKED_AT = "2027-01-03T08:15:00Z";
const SUNDAY = {
  id: "abc123",
  channel: "Nový domov",
  title: "Boh nás pozíva",
  live: true,
  mistakes: [
    { field: "title", wrong: "pozíva", right: "pozýva" },
    { field: "description", wrong: "nedelnej", right: "nedeľnej" },
  ],
};

let consoleMessages: string[] = [];

test.beforeEach(async ({ page, request }) => {
  consoleMessages = [];
  page.on("console", (msg) => {
    if (msg.type() === "error" || msg.type() === "warning") {
      consoleMessages.push(`[${msg.type()}] ${msg.text()}`);
    }
  });
  await request.post(`${API}/__reset`);
});

test.afterEach(async ({ request }) => {
  await request.post(`${API}/__reset`);
  const real = consoleMessages.filter((m) => !ALLOWED_CONSOLE.some((r) => r.test(m)));
  expect(real).toEqual([]);
});

async function opened(page: Page, request: APIRequestContext, answer: object) {
  await request.post(`${API}/_test/text-check`, {
    data: { checked_at: CHECKED_AT, checked: 3, ...answer },
  });
  await page.goto("/");
  const panel = page.getByTestId("text-check");
  await expect(panel).toBeVisible({ timeout: 10000 });
  return panel;
}

test("a mistake is shown with its correction and the way to correct it", async ({ page, request }) => {
  const panel = await opened(page, request, { broadcasts: [SUNDAY] });

  await expect(panel).toContainText("Nový domov · naživo");
  await expect(panel).toContainText("Boh nás pozíva");
  await expect(panel.locator("li")).toHaveCount(2);
  await expect(panel.locator("li").first()).toContainText("názov");
  await expect(panel.locator("li").first()).toContainText("pozíva → pozýva");
  await expect(panel.locator("li").last()).toContainText("popis");
  await expect(panel.getByTestId("text-check-studio")).toHaveAttribute(
    "href",
    "https://studio.youtube.com/video/abc123/edit",
  );
  await expect(panel).not.toContainText("Bez chýb");
});

test("a word that is no mistake disappears, the last one leaves a clean check", async ({ page, request }) => {
  const panel = await opened(page, request, { broadcasts: [SUNDAY] });

  await panel.getByTestId("text-check-ignore").first().click();
  await expect(panel.locator("li")).toHaveCount(1);
  await expect(panel).not.toContainText("pozýva");

  await panel.getByTestId("text-check-ignore").click();
  await expect(panel.getByTestId("text-check-text")).toHaveCount(0);
  // 08:15 UTC in the time zone of the test browser (New York).
  await expect(panel).toContainText("Bez chýb (3 texty, kontrola 03:15)");
});

test("a check that does not work says why", async ({ page, request }) => {
  const panel = await opened(page, request, { problem: "credit", unread: ["Kapela"] });

  await expect(panel).toContainText("mesačný limit OpenRouter je vyčerpaný");
  await expect(panel).toContainText("Z YouTube sa nedá prečítať: Kapela.");
  await expect(panel).not.toContainText("Bez chýb");
});

test("the desktop window names the channel and has no link it cannot open", async ({ page, request }) => {
  await page.addInitScript(tauriMockScript);
  const panel = await opened(page, request, { broadcasts: [SUNDAY] });

  await expect(panel).toContainText("Nový domov");
  await expect(panel.getByTestId("text-check-studio")).toHaveCount(0);
});

test("a box that checks nothing has no panel", async ({ page }) => {
  const answered = page.waitForResponse(`${API}/text-check`);
  await page.goto("/");
  await answered;
  await expect(page.getByTestId("pacing-panel")).toBeVisible({ timeout: 10000 });
  await expect(page.getByTestId("text-check")).toHaveCount(0);
});
