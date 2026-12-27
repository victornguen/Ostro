import AxeBuilder from "@axe-core/playwright";
import { expect, type Page, type TestInfo } from "@playwright/test";
import { ANY, fillTrigger, forget, listedRun, newKey, runState, taskRow, test, trigger } from "./stack";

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

    test("a task's sheet has no serious violation, declared, with a value and with a table", async ({
      page,
    }, testInfo) => {
      await page.goto(`${ANY}/flows/chain?task=double`);
      await expect(page.getByRole("dialog", { name: "double" })).toBeVisible();
      await expect(page.getByLabel("Graph of the tasks")).toBeAttached();
      // The source has come, so that it is looked at too.
      await expect(page.getByRole("region", { name: "Source of double" })).toContainText("def double");
      await check(page, testInfo, "declared task");
      await trigger(page, ANY, "orders", newKey(`sheet-${colorScheme}`), { day: "2026-12-24" });
      await expect(runState(page, "Succeeded")).toBeVisible({ timeout: 60_000 });
      await page.goto(`${page.url()}?task=extract_orders`);
      const open = page.getByRole("dialog", { name: "extract_orders" });
      await expect(open.getByRole("table")).toBeVisible();
      await expect(open.getByRole("region", { name: "Log of extract_orders, attempt 1" })).toContainText("extract_");
      await checkTheme(page, colorScheme);
      await check(page, testInfo, "a run's task");
      // A log with a choice of attempt.
      await trigger(page, ANY, "chain", newKey(`log-${colorScheme}`), { n: 1, seconds: 0 });
      await expect(runState(page, "Succeeded")).toBeVisible({ timeout: 60_000 });
      await page.goto(`${page.url()}?task=flaky`);
      await expect(page.getByRole("combobox", { name: "Attempt" })).toBeVisible();
      await expect(page.getByRole("region", { name: "Log of flaky, attempt 2" })).toContainText("flaky(2)");
      await check(page, testInfo, "a log with a choice of attempt");
    });

    test("the runs and a past run's page have no serious violation", async ({ page }, testInfo) => {
      const key = newKey(`past-${colorScheme}`);
      await trigger(page, ANY, "chain", key, { n: 3, seconds: 0 });
      await expect(runState(page, "Succeeded")).toBeVisible({ timeout: 60_000 });
      const run = page.url();
      await page.goto(`${ANY}/runs?key=${key}`);
      await expect(page.getByText(/Ended runs are from history, /)).toBeVisible();
      await expect(listedRun(page, /^Unfinished and ended/, key)).toContainText("Succeeded");
      await checkTheme(page, colorScheme);
      await check(page, testInfo, "runs");
      await forget(page);
      await page.goto(run);
      await expect(page.getByText("From history.", { exact: true })).toBeVisible({ timeout: 30_000 });
      await expect(page.getByLabel("Graph of the tasks")).toBeVisible();
      // Opened, so that the words of the attempts are looked at too.
      await taskRow(page, "flaky")
        .getByText(/^2 attempts/)
        .click();
      await checkTheme(page, colorScheme);
      await check(page, testInfo, "past run");
    });
  });
}
