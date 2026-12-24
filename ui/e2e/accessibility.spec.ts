import AxeBuilder from "@axe-core/playwright";
import { expect, type Page } from "@playwright/test";
import { ANY, fillTrigger, listedRun, newKey, taskRow, test, trigger } from "./stack";

async function check(page: Page) {
  const { violations, passes } = await new AxeBuilder({ page }).analyze();
  const grave = violations.filter(({ impact }) => impact === "serious" || impact === "critical");
  const words = grave.map(({ id, nodes }) => `${id}: ${nodes.map(({ target }) => target.join(" ")).join(", ")}`);
  expect(words).toEqual([]);
  expect(passes.map(({ id }) => id)).toContain("color-contrast");
}

for (const colorScheme of ["light", "dark"] as const) {
  test.describe(colorScheme, () => {
    test.use({ colorScheme });

    test("the overview and a run's page have no serious violation", async ({ page }) => {
      const key = newKey(colorScheme);
      await trigger(page, ANY, "chain", key, { n: 3, seconds: 15 });
      // The page has everything then: a task done, one that failed once, one that runs and one that waits.
      await expect(taskRow(page, "slow")).toContainText("Running", { timeout: 30_000 });
      await expect(page.getByLabel("Graph of the tasks")).toBeVisible();
      await check(page);
      await page.goto(ANY);
      await expect(listedRun(page, /^Unfinished runs/, key)).toContainText("Running");
      await check(page);
    });

    test("a flow's page with the trigger dialog open has no serious violation", async ({ page }) => {
      const dialog = await fillTrigger(page, ANY, "chain", newKey("open"));
      await expect(page.getByLabel("Graph of the tasks")).toBeVisible();
      await expect(dialog).toBeVisible();
      await check(page);
    });
  });
}
