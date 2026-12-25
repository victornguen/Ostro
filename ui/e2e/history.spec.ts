// The history of runs: what ended is listed from it, page after page, and a run that a server has forgotten opens from
// it.
import { expect, type Page } from "@playwright/test";
import { PROJECT } from "../src/api/project";
import { ANY, compose, forget, newKey, runState, taskRow, test, trigger } from "./stack";

// The list's rows, the one of the column heads among them.
const rows = (page: Page) => page.getByRole("region", { name: /^Unfinished and ended \d/ }).getByRole("row");

test("a run that ended is listed from history, alone under its state and its key", async ({ page }) => {
  const key = newKey("listed");
  await trigger(page, ANY, "chain", key, { n: 3, seconds: 0 });
  await expect(runState(page, "Succeeded")).toBeVisible({ timeout: 60_000 });
  await page.goto(`${ANY}/runs`);
  await page.getByLabel("State").selectOption("Succeeded");
  // The node lists a run that just ended too, so what history itself answers with is looked at.
  const answered = page.waitForResponse(
    async (response) => response.url().endsWith("/ListEndedRuns") && (await response.body()).includes(key),
    { timeout: 30_000 },
  );
  await page.getByLabel("Key or run number").fill(key);
  await answered;
  const alone = async () => {
    await expect(page).toHaveURL(
      ({ searchParams }) => searchParams.get("state") === "Succeeded" && searchParams.get("key") === key,
    );
    await expect(page.getByLabel("State")).toHaveValue("Succeeded");
    await expect(page.getByLabel("Key or run number")).toHaveValue(key);
    await expect(page.getByText(/Ended runs are from history, /)).toBeVisible();
    await expect(rows(page)).toHaveCount(2);
    await expect(rows(page).nth(1)).toContainText(key);
  };
  await alone();
  await page.reload();
  await alone();
});

test("older runs come page by page", async ({ page }) => {
  test.setTimeout(300_000);
  // One run more than a page holds, their keys with one start. One shell triggers them all: a call of compose for
  // each would take long.
  const start = `${newKey("paged")}-`;
  const servers = "http://server-1:7401,http://server-2:7402,http://server-3:7403";
  const command = `${PROJECT.toLowerCase()}-server`;
  const each = `${command} trigger chain ${start}$i '{"n": 1, "seconds": 0}' || exit 1`;
  const all = `for i in $(seq 51); do ${each}; done`;
  await compose("exec", "-T", "-e", `${PROJECT.toUpperCase()}_SERVERS=${servers}`, "server-1", "sh", "-c", all);
  await page.goto(`${ANY}/runs?key=${start}`);
  // It reads so only once history holds more than a page of them: all have ended.
  const heading = (count: string) => page.getByRole("heading", { name: `Unfinished and ended ${count}`, exact: true });
  await expect(heading("50 and older")).toBeVisible({ timeout: 180_000 });
  await expect(rows(page)).toHaveCount(51);
  await page.getByRole("button", { name: "Older" }).click();
  await expect(heading("51")).toBeVisible();
  await expect(rows(page)).toHaveCount(52);
  const named = await rows(page).getByRole("link").allTextContents();
  expect(new Set(named).size, "no run twice").toBe(51);
  await expect(page.getByRole("button", { name: /older/i })).toHaveCount(0);
});

test("a run its server has forgotten opens from history", async ({ page }) => {
  const key = newKey("forgotten");
  await trigger(page, ANY, "chain", key, { n: 3, seconds: 0 });
  await expect(runState(page, "Succeeded")).toBeVisible({ timeout: 60_000 });
  const run = page.url();
  await forget(page);
  await page.goto(run);
  await expect(page.getByText(/^From history, up to .+\.$/)).toBeVisible({ timeout: 30_000 });
  await expect(page.getByRole("heading", { level: 1, name: `chain ${key}` })).toBeVisible();
  await expect(runState(page, "Succeeded")).toBeVisible();
  for (const task of ["double", "flaky", "slow", "total"]) await expect(taskRow(page, task)).toContainText("Succeeded");
  const flaky = taskRow(page, "flaky");
  await flaky.getByText(/^2 attempts/).click();
  await expect(flaky.getByRole("listitem")).toHaveText([
    /^flaky, attempt 1 on agent-\d: failed at .+, in the task's own code, .*the first attempt fails on purpose/,
    /^flaky, attempt 2 on agent-\d: succeeded at /,
  ]);
  await expect(page.getByText("Every attempt that ran is drawn, from history.")).toBeVisible();
});
