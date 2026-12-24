// What a page does when its server stops answering, where the focus goes, and what fits on a narrow screen.
import { expect, type Page } from "@playwright/test";
import { ANY, newKey, taskRow, test, trigger } from "./stack";

const OLD = /^This page has not been refreshed since \S+\.$/;
const bar = (page: Page) => page.getByRole("banner");

// Animations that would go on for ever. A page whose data is old or paused has none.
const loops = (page: Page) =>
  page.evaluate(
    () =>
      document
        .getAnimations()
        .filter(
          (each) =>
            each.playState === "running" && each.effect?.getComputedTiming().iterations === Number.POSITIVE_INFINITY,
        ).length,
  );

// The clock's line of now is where it was after more than two of the seconds in which it would move.
async function lineStands(page: Page) {
  const left = () => page.locator(".lanes").evaluate((lanes: HTMLElement) => lanes.style.getPropertyValue("--now"));
  const words = page.locator(".now b");
  const before = { left: await left(), words: await words.textContent() };
  expect(before.left).not.toBe("");
  await page.waitForTimeout(2_500);
  expect({ left: await left(), words: await words.textContent() }).toEqual(before);
}

// A run's page with a task at work, which is what moves.
async function working(page: Page, what: string) {
  const key = newKey(what);
  await trigger(page, ANY, "chain", key, { n: 3, seconds: 60 });
  await expect(taskRow(page, "slow")).toContainText("Running", { timeout: 30_000 });
  // It draws only what is on the screen.
  await page.getByLabel("Graph of the tasks").scrollIntoViewIfNeeded();
  await expect(bar(page)).toContainText("Live from");
  await expect.poll(() => loops(page), "a live page moves").toBeGreaterThan(0);
}

test("when its server stops answering a page says since when, is not called live, and stands still", async ({
  page,
}) => {
  await working(page, "silent");
  // Only this page's calls fail: the server itself is left alone.
  await page.route(/\.Console\//, (route) => route.abort());
  await expect(page.getByRole("main").getByText(OLD)).toBeVisible();
  await expect(bar(page)).not.toContainText("Live");
  await expect(bar(page)).toContainText("is not answering");
  await expect.poll(() => loops(page)).toBe(0);
  await expect(page.getByRole("button", { name: "Cancel run" })).toHaveAttribute("aria-disabled", "true");
  await lineStands(page);
  await page.unroute(/\.Console\//);
  await expect(bar(page)).toContainText("Live from");
  await expect(page.getByRole("main").getByText(OLD)).toHaveCount(0);
});

test("while updates are paused a page stands still and is not called unanswered", async ({ page }) => {
  await working(page, "paused");
  await page.getByRole("button", { name: "Settings" }).click();
  await page.getByRole("menuitemradio", { name: "Paused" }).click();
  await page.keyboard.press("Escape");
  await expect(bar(page)).toContainText(/Paused, .+ old/);
  await expect.poll(() => loops(page)).toBe(0);
  // Pausing asks the shown pages once more, and that answer may still move the line.
  await page.waitForTimeout(1_000);
  await lineStands(page);
  await expect(page.getByRole("main").getByText(OLD)).toHaveCount(0);
});

test("a link followed from the keyboard gives the focus to the heading of its page", async ({ page }) => {
  const key = newKey("focus");
  await trigger(page, ANY, "chain", key, { n: 3, seconds: 60 });
  await page.goto(ANY);
  const link = page.getByRole("region", { name: /^Unfinished runs/ }).getByRole("link", { name: `chain ${key}` });
  await link.focus();
  await page.keyboard.press("Enter");
  await expect(page.getByRole("heading", { level: 1, name: `chain, run ${key}` })).toBeFocused();
});

test("the overview fits a screen 390 pixels wide", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto(ANY);
  await expect(page.getByRole("heading", { name: /^Unfinished runs \d+$/ })).toBeVisible();
  const { scrollWidth, clientWidth } = await page.evaluate(() => {
    const { scrollWidth, clientWidth } = document.documentElement;
    return { scrollWidth, clientWidth };
  });
  expect(scrollWidth).toBeLessThanOrEqual(clientWidth);
});
