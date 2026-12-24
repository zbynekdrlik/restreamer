import { test, expect, Page } from "@playwright/test";
import * as fs from "fs";
import * as path from "path";

// #476: a YouTube key with a fixed resolution breaks the finished video when a
// dropped backup connection returns. The dashboard names such an endpoint and
// says what to do; the endpoint list shows every key's setting.

const tauriMockScript = fs.readFileSync(
  path.join(__dirname, "tauri-mock.js"),
  "utf-8",
);

// Chromium-level warnings that are not application bugs.
const ALLOWED_CONSOLE = [
  /integrity.*attribute.*currently ignored.*subresource integrity/i,
];

function watchConsole(page: Page): () => string[] {
  const seen: string[] = [];
  page.on("console", (msg) => {
    if (msg.type() === "error" || msg.type() === "warning") {
      seen.push(`[${msg.type()}] ${msg.text()}`);
    }
  });
  return () => seen.filter((m) => !ALLOWED_CONSOLE.some((r) => r.test(m)));
}

test.beforeEach(async ({ page, request }) => {
  await page.addInitScript(tauriMockScript);
  await request.post("http://127.0.0.1:8910/api/v1/__reset");
});

test("a fixed key shows the banner with the endpoint, the setting and the step to take", async ({
  page,
  request,
}) => {
  const badConsole = watchConsole(page);
  await request.post("http://127.0.0.1:8910/api/v1/_test/youtube-key-settings", {
    data: [
      { endpoint_id: 1, alias: "YT-BB-RTMP", verdict: "fixed", setting: "2160p 30fps" },
      { endpoint_id: 2, alias: "YT dobrý", verdict: "variable", setting: null },
      { endpoint_id: 3, alias: "YT cudzí", verdict: "unknown", setting: null },
    ],
  });
  await page.goto("/");

  const banner = page.locator('[data-testid="youtube-key-banner"]');
  await expect(banner).toBeVisible({ timeout: 10000 });
  await expect(banner).toHaveClass(/banner--warn/);
  await expect(banner).toContainText("YT-BB-RTMP (2160p 30fps)");
  await expect(banner).toContainText("YouTube Studi");
  await expect(banner).not.toContainText("YT dobrý");
  await expect(banner).not.toContainText("YT cudzí");
  expect(badConsole()).toEqual([]);
});

test("no banner when every known key is variable", async ({ page, request }) => {
  const badConsole = watchConsole(page);
  await request.post("http://127.0.0.1:8910/api/v1/_test/youtube-key-settings", {
    data: [
      { endpoint_id: 2, alias: "YT dobrý", verdict: "variable", setting: null },
      { endpoint_id: 3, alias: "YT cudzí", verdict: "unknown", setting: null },
    ],
  });
  const answered = page.waitForResponse(
    (r) => r.url().endsWith("/api/v1/youtube/key-settings") && r.ok(),
    { timeout: 10000 },
  );
  await page.goto("/");
  await answered;
  await page.waitForTimeout(500);
  await expect(page.locator('[data-testid="youtube-key-banner"]')).toHaveCount(0);
  expect(badConsole()).toEqual([]);
});
