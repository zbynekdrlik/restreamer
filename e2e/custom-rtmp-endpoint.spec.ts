import { test, expect, Page } from "@playwright/test";

// #444: the operator adds a "Vlastná RTMP adresa" endpoint (e.g. Castr:
// rtmp://fr.castr.io/static + a stream key) in the add-endpoint form. The URL
// field is shown only for that type, the request carries the URL, and the
// edit form shows and updates the stored URL. Runs against mock-api.js, which
// mirrors the real API's URL validation (400) and key masking.

const ALLOWED_CONSOLE = [
  /integrity.*attribute.*currently ignored.*subresource integrity/i,
];

const CASTR_URL = "rtmp://fr.castr.io/static";
const CASTR_KEY = "live_castr_fixture_key_9xYz";

function collectConsoleErrors(page: Page): string[] {
  const msgs: string[] = [];
  page.on("console", (m) => {
    if (m.type() === "error" || m.type() === "warning") {
      msgs.push(`[${m.type()}] ${m.text()}`);
    }
  });
  return msgs;
}

function expectCleanConsole(msgs: string[]) {
  expect(msgs.filter((m) => !ALLOWED_CONSOLE.some((r) => r.test(m)))).toEqual(
    [],
  );
}

async function openEndpoints(page: Page) {
  await page.goto("/settings");
  await page.locator(".settings-tabs button:has-text('Config')").click();
  const section = page.locator(".endpoints-tab");
  await expect(section.locator(".endpoint-card").first()).toBeVisible({
    timeout: 10000,
  });
  return section;
}

async function addCastr(page: Page) {
  const section = await openEndpoints(page);
  const form = section.locator(".create-form");
  const urlInput = form.getByTestId("new-rtmp-url-input");
  await expect(urlInput).toHaveCount(0);

  await form.locator('input[placeholder="Alias (e.g. YouTube)"]').fill("Castr");
  await form.locator("select").selectOption({ label: "Vlastná RTMP adresa" });
  await expect(urlInput).toBeVisible();
  await urlInput.fill(CASTR_URL);
  await form.locator('input[placeholder="Stream key..."]').fill(CASTR_KEY);

  const post = page.waitForRequest(
    (r) => r.method() === "POST" && /\/api\/v1\/endpoints$/.test(r.url()),
  );
  await form.locator('button:has-text("Add Endpoint")').click();
  const sent = (await post).postDataJSON();
  expect(sent).toEqual({
    alias: "Castr",
    service_type: "CUSTOM_RTMP",
    stream_key: CASTR_KEY,
    rtmp_url: CASTR_URL,
  });
  const card = section.locator(".endpoint-card", { hasText: "Castr" });
  await expect(card).toContainText("CUSTOM_RTMP", { timeout: 5000 });
  return { section, card };
}

async function storedCastr(page: Page) {
  const list = await (await page.request.get("/api/v1/endpoints")).json();
  return list.find((e: { alias: string }) => e.alias === "Castr");
}

test.describe("Custom RTMP endpoint (#444)", () => {
  test.beforeEach(async ({ page }) => {
    await page.request.post("/api/v1/__reset");
  });

  test("adding a Vlastná RTMP adresa endpoint sends the URL and key", async ({
    page,
  }) => {
    const msgs = collectConsoleErrors(page);
    const { section } = await addCastr(page);

    const ep = await storedCastr(page);
    expect(ep.service_type).toBe("CUSTOM_RTMP");
    expect(ep.rtmp_url).toBe(CASTR_URL);
    expect(ep.stream_key).toBe("***9xYz");

    // The form is cleared and the URL field goes away for a fixed service.
    const form = section.locator(".create-form");
    await expect(form.getByTestId("new-rtmp-url-input")).toHaveValue("");
    await form.locator("select").selectOption({ label: "YouTube RTMP" });
    await expect(form.getByTestId("new-rtmp-url-input")).toHaveCount(0);

    expectCleanConsole(msgs);
  });

  test("a custom endpoint without a URL is not sent", async ({ page }) => {
    const msgs = collectConsoleErrors(page);
    const section = await openEndpoints(page);
    const form = section.locator(".create-form");
    let posts = 0;
    page.on("request", (r) => {
      if (r.method() === "POST" && /\/api\/v1\/endpoints$/.test(r.url())) posts++;
    });

    await form.locator('input[placeholder="Alias (e.g. YouTube)"]').fill("Castr");
    await form.locator("select").selectOption({ label: "Vlastná RTMP adresa" });
    await form.locator('input[placeholder="Stream key..."]').fill(CASTR_KEY);
    await form.locator('button:has-text("Add Endpoint")').click();

    await expect(section.locator(".error-message")).toHaveText(
      "Zadaj RTMP adresu servera",
    );
    expect(posts).toBe(0);
    expect(await storedCastr(page)).toBeUndefined();

    expectCleanConsole(msgs);
  });

  test("the edit form shows the stored URL and saves a new one", async ({
    page,
  }) => {
    const msgs = collectConsoleErrors(page);
    const { card } = await addCastr(page);

    await card.locator('button:has-text("Edit")').click();
    const edit = page.locator(".endpoint-edit-form");
    const urlInput = edit.getByTestId("edit-rtmp-url-input");
    await expect(urlInput).toHaveValue(CASTR_URL);

    const put = page.waitForRequest(
      (r) => r.method() === "PUT" && /\/api\/v1\/endpoints\/\d+$/.test(r.url()),
    );
    await urlInput.fill("rtmps://de.castr.io:443/static");
    await edit.locator(".edit-actions button.save").click();
    const sent = (await put).postDataJSON();
    expect(sent.rtmp_url).toBe("rtmps://de.castr.io:443/static");
    expect(sent.service_type).toBe("CUSTOM_RTMP");
    expect(sent).not.toHaveProperty("stream_key");
    await expect(edit).toBeHidden({ timeout: 5000 });
    expect((await storedCastr(page)).rtmp_url).toBe(
      "rtmps://de.castr.io:443/static",
    );

    // Re-open after a reload (fresh store): the persisted URL and type show.
    await page.reload();
    const section = await openEndpoints(page);
    await section
      .locator(".endpoint-card", { hasText: "Castr" })
      .locator('button:has-text("Edit")')
      .click();
    const reopened = page.locator(".endpoint-edit-form");
    await expect(reopened.locator("select").first()).toHaveValue("CUSTOM_RTMP");
    await expect(reopened.getByTestId("edit-rtmp-url-input")).toHaveValue(
      "rtmps://de.castr.io:443/static",
    );

    expectCleanConsole(msgs);
  });

  test("a URL the server rejects shows the error and stores nothing", async ({
    page,
  }) => {
    const msgs = collectConsoleErrors(page);
    // The 400 is an expected network failure the page reports itself.
    const section = await openEndpoints(page);
    const form = section.locator(".create-form");
    await form.locator('input[placeholder="Alias (e.g. YouTube)"]').fill("Castr");
    await form.locator("select").selectOption({ label: "Vlastná RTMP adresa" });
    await form.getByTestId("new-rtmp-url-input").fill("https://fr.castr.io/static");
    await form.locator('input[placeholder="Stream key..."]').fill(CASTR_KEY);
    await form.locator('button:has-text("Add Endpoint")').click();

    await expect(section.locator(".error-message")).toBeVisible();
    expect(await storedCastr(page)).toBeUndefined();

    expectCleanConsole(
      msgs.filter((m) => !/Failed to load resource.*400/.test(m)),
    );
  });
});
