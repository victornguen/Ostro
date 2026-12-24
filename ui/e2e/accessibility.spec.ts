import AxeBuilder from "@axe-core/playwright";
import { expect, type Page, type TestInfo } from "@playwright/test";
import { ANY, fillTrigger, listedRun, newKey, taskRow, test, trigger } from "./stack";

async function check(page: Page, testInfo: TestInfo, what: string) {
  const { violations, passes, incomplete } = await new AxeBuilder({ page }).analyze();
  const grave = violations.filter(({ impact }) => impact === "serious" || impact === "critical");
  const words = grave.map(({ id, nodes }) => `${id}: ${nodes.map(({ target }) => target.join(" ")).join(", ")}`);
  expect(words).toEqual([]);
  // What axe could not decide is not a pass. Of contrast there is always some, over pictures: a person reads the list.
  const undecided = incomplete.flatMap(({ id, impact, nodes }) =>
    nodes.map(({ target, any }) => ({ rule: id, impact, target: target.join(" "), why: any[0]?.message })),
  );
  await testInfo.attach(`${what}: not decided by axe`, {
    body: JSON.stringify(undecided, null, 2),
    contentType: "application/json",
  });
  expect(undecided.filter(({ rule }) => rule !== "color-contrast")).toEqual([]);
  expect(passes.map(({ id }) => id)).toContain("color-contrast");
}

// How light the page's ground is: the sum of its three colours.
const ground = (page: Page) =>
  page.evaluate(() =>
    (getComputedStyle(document.body).backgroundColor.match(/[\d.]+/g) ?? []).slice(0, 3).reduce((a, b) => a + +b, 0),
  );

// The test's own theme is really what is drawn: dark is darker than light.
async function checkTheme(page: Page, colorScheme: "light" | "dark") {
  const shown = await ground(page);
  await page.emulateMedia({ colorScheme: colorScheme === "dark" ? "light" : "dark" });
  const other = await ground(page);
  await page.emulateMedia({ colorScheme });
  const [dark, light] = colorScheme === "dark" ? [shown, other] : [other, shown];
  expect(dark).toBeLessThan(light);
  expect(await ground(page)).toBe(shown);
}

for (const colorScheme of ["light", "dark"] as const) {
  test.describe(colorScheme, () => {
    test.use({ colorScheme });

    test("the overview and a run's page have no serious violation", async ({ page }, testInfo) => {
      const key = newKey(colorScheme);
      await trigger(page, ANY, "chain", key, { n: 3, seconds: 15 });
      // The page has everything then: a task done, one that failed once, one that runs and one that waits.
      await expect(taskRow(page, "slow")).toContainText("Running", { timeout: 30_000 });
      await expect(page.getByLabel("Graph of the tasks")).toBeVisible();
      await checkTheme(page, colorScheme);
      await check(page, testInfo, "run");
      await page.goto(ANY);
      await expect(listedRun(page, /^Unfinished runs/, key)).toContainText("Running");
      await checkTheme(page, colorScheme);
      await check(page, testInfo, "overview");
    });

    test("a flow's page with the trigger dialog open has no serious violation", async ({ page }, testInfo) => {
      const dialog = await fillTrigger(page, ANY, "chain", newKey("open"));
      await expect(page.getByLabel("Graph of the tasks")).toBeVisible();
      await expect(dialog).toBeVisible();
      await check(page, testInfo, "dialog");
    });
  });
}
