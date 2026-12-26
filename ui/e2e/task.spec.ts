import { expect, type Page } from "@playwright/test";
import { ANY, forget, newKey, runState, test, trigger } from "./stack";

const plate = (page: Page, task: string) =>
  page.getByLabel("Graph of the tasks").getByRole("link", { name: new RegExp(`^${task} `) });
const sheet = (page: Page, task: string) => page.getByRole("dialog", { name: task });

test("a flow's graph says what a task takes and returns, and a plate opens what is declared of it", async ({
  page,
}) => {
  await page.goto(`${ANY}/flows/chain`);
  const double = plate(page, "double");
  await expect(double).toContainText("from parameter n");
  await expect(double).toContainText("returns whole number");
  const parameters = page.getByLabel("Graph of the tasks").getByRole("group", { name: "Parameters" });
  await expect(parameters).toContainText("n whole number");
  // By the keyboard alone, there and back.
  await double.focus();
  await page.keyboard.press("Enter");
  await expect(page).toHaveURL(/\/flows\/chain\?task=double$/);
  const open = sheet(page, "double");
  await expect(open.getByRole("region", { name: "Takes" })).toContainText("from parameter n");
  await expect(open.getByRole("region", { name: "Declared settings" })).toContainText("double");
  await page.keyboard.press("Escape");
  await expect(open).toBeHidden();
  await expect(page).toHaveURL(/\/flows\/chain$/);
  await expect(double).toBeFocused();
  // A click beside the sheet closes it too.
  await double.click();
  await expect(open).toBeVisible();
  await page.mouse.click(100, 400);
  await expect(open).toBeHidden();
  await expect(page).toHaveURL(/\/flows\/chain$/);
});

test("a run's task opens from the graph with what it was given and returned, live, reloaded and from history", async ({
  page,
}) => {
  const key = newKey("given");
  await trigger(page, ANY, "chain", key, { n: 21, seconds: 0 });
  const told = async () => {
    const open = sheet(page, "double");
    await expect(open.getByRole("region", { name: "Given" })).toContainText(/n\s*whole number\s*from parameter n\s*21/);
    await expect(open.getByRole("region", { name: "Returned" })).toContainText(/whole number\s*42/);
    await expect(open.getByRole("status").filter({ hasText: "Succeeded" })).toBeVisible();
  };
  await plate(page, "double").click();
  await expect(page).toHaveURL(/\?task=double$/);
  await told();
  await page.goBack();
  await expect(sheet(page, "double")).toBeHidden();
  await expect(plate(page, "double")).toBeFocused();
  await page.goForward();
  await told();
  await page.reload();
  await told();
  await page.goBack();
  await expect(runState(page, "Succeeded")).toBeVisible({ timeout: 60_000 });
  const run = page.url();
  // As a server that has forgotten the run: page and values are history's.
  await forget(page);
  await page.goto(`${run}?task=double`);
  await expect(page.getByText("From history.", { exact: true })).toBeAttached({ timeout: 30_000 });
  await told();
  // The address itself opened it: closed, it leaves the run's page.
  await sheet(page, "double").getByRole("button", { name: "Close" }).click();
  await expect(page).toHaveURL(run);
});

test("over an address that names a row, a sheet opens and closes without moving the page or losing the focus", async ({
  page,
}) => {
  // Low enough that the row is not in view beside the graph.
  await page.setViewportSize({ width: 1280, height: 500 });
  await trigger(page, ANY, "chain", newKey("hash"), { n: 1, seconds: 0 });
  await expect(runState(page, "Succeeded")).toBeVisible({ timeout: 60_000 });
  const run = page.url();
  await page.goto(`${run}#task-total`);
  const row = page.getByRole("row", { name: /^total/ });
  await expect(row).toBeInViewport();
  await expect(row).toBeFocused();
  const scrolled = () => page.evaluate(() => scrollY);
  expect(await scrolled()).toBeGreaterThan(0);

  const double = plate(page, "double");
  await double.scrollIntoViewIfNeeded();
  const before = await scrolled();
  for (const close of ["Escape", "Back"]) {
    await double.click();
    await expect(sheet(page, "double")).toBeVisible();
    if (close === "Back") await page.goBack();
    else await page.keyboard.press(close);
    await expect(sheet(page, "double")).toBeHidden();
    await expect(page).toHaveURL(`${run}#task-total`);
    // Whatever the browser or the router would do on the way back is done by then.
    await page.waitForTimeout(300);
    expect(await scrolled()).toBe(before);
    await expect(double).toBeFocused();
  }

  // The address itself opened the sheet: nothing on the page did, so the heading takes the focus.
  await page.goto(`${run}?task=double#task-total`);
  await expect(sheet(page, "double")).toBeVisible();
  const opened = await scrolled();
  await page.keyboard.press("Escape");
  await expect(sheet(page, "double")).toBeHidden();
  await expect(page).toHaveURL(`${run}#task-total`);
  await page.waitForTimeout(300);
  expect(await scrolled()).toBe(opened);
  await expect(page.getByRole("heading", { level: 1 })).toBeFocused();
});

test("the page behind an open sheet does not scroll", async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 500 });
  await page.goto(`${ANY}/flows/chain`);
  await plate(page, "double").click();
  await expect(sheet(page, "double")).toBeVisible();
  const before = await page.evaluate(() => scrollY);
  await page.mouse.move(200, 300);
  await page.mouse.wheel(0, 400);
  await page.waitForTimeout(300);
  expect(await page.evaluate(() => scrollY)).toBe(before);
});

test("a stored table shows its address and its columns", async ({ page }) => {
  await trigger(page, ANY, "orders", newKey("table"), { day: "2026-12-24" });
  await expect(runState(page, "Succeeded")).toBeVisible({ timeout: 60_000 });
  await plate(page, "extract_orders").click();
  const returned = sheet(page, "extract_orders").getByRole("region", { name: "Returned" });
  await expect(returned).toContainText(/Address\s*s3:\/\//);
  await expect(returned).toContainText(/Size\s*[\d.]+ (bytes|kB|MB)/);
  await expect(returned.getByRole("columnheader", { name: "Column" })).toBeVisible();
  expect(await returned.getByRole("row").count()).toBeGreaterThan(1);
  await expect(returned.getByRole("button", { name: /^Copy the address/ })).toBeVisible();
});

test("on a narrow page the tag that counts the plates out of sight lies on no row of a plate", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto(`${ANY}/flows/chain`);
  const tag = await page.getByRole("button", { name: /more to the right$/ }).boundingBox();
  const rows = await page.locator(".plate-row").evaluateAll((all) => all.map((row) => row.getBoundingClientRect()));
  expect(rows.length).toBeGreaterThan(0);
  const { y, height } = tag ?? { y: 0, height: 0 };
  // One beside the tag would be past the page's edge.
  expect(rows.filter(({ top, bottom, left }) => left < 390 && top < y + height && bottom > y)).toHaveLength(0);
});

test("on a narrow page the sheet has the whole width and nothing scrolls sideways", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto(`${ANY}/flows/chain?task=double`);
  const open = sheet(page, "double");
  await expect(open).toBeVisible();
  expect(await open.evaluate((element) => [element.clientWidth, element.scrollWidth])).toEqual([390, 390]);
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(390);
});
