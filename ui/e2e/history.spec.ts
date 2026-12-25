// The history of runs: what ended is listed from it, page after page, and a run that a server has forgotten opens from
// it.
import AxeBuilder from "@axe-core/playwright";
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
  await expect(page.getByText("From history.", { exact: true })).toBeVisible({ timeout: 30_000 });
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

test("a flow's page shows its last runs as a strip, in which the arrows move", async ({ page }) => {
  // Two runs, so that there is somewhere to move to.
  const [before, last] = [newKey("strip-before"), newKey("strip-last")];
  for (const key of [before, last]) {
    await trigger(page, ANY, "chain", key, { n: 3, seconds: 0 });
    await expect(runState(page, "Succeeded")).toBeVisible({ timeout: 60_000 });
  }
  await page.goto(`${ANY}/flows/chain`);
  const strip = page.getByRole("region", { name: "Last runs" });
  const mark = (key: string) => strip.getByRole("link", { name: new RegExp(`^${key}, Succeeded, took `) });
  await expect(mark(last)).toBeVisible({ timeout: 30_000 });
  await expect(mark(before)).toBeAttached();
  await expect(strip).toContainText(/Of the last \d+: \d+ succeeded.*Half took .+ or less\./);
  await expect(strip).toContainText(/Ended runs are from history, /);
  // The one stop of the keyboard is the latest; a run of another test may have ended since.
  const stop = strip.locator('a[tabindex="0"]');
  await expect(stop).toHaveCount(1);
  await mark(last).focus();
  await page.keyboard.press("ArrowLeft");
  await expect(stop).toBeFocused();
  await expect(mark(last)).not.toBeFocused();
  await page.keyboard.press("ArrowRight");
  await expect(mark(last)).toBeFocused();
  await page.keyboard.press("Home");
  await expect(strip.getByRole("link").first()).toBeFocused();
  await page.keyboard.press("End");
  await expect(strip.getByRole("link").last()).toBeFocused();
  await expect(strip.getByRole("link").last()).toBeInViewport();
  for (const colorScheme of ["light", "dark"] as const) {
    await page.emulateMedia({ colorScheme });
    // Colours cross-fade for 150 ms when the theme changes; half way a button's ink and ground are the same grey.
    await page.evaluate(() =>
      Promise.all(
        document
          .getAnimations()
          .filter((animation) => animation instanceof CSSTransition)
          .map((animation) => animation.finished),
      ),
    );
    const { violations, incomplete } = await new AxeBuilder({ page }).analyze();
    expect(
      violations.map(({ id, nodes }) => `${id}: ${nodes.map(({ target }) => target.join(" ")).join(", ")}`),
    ).toEqual([]);
    // Contrast over the graph's pictures is what axe cannot decide (see the other checks).
    expect(incomplete.filter(({ id }) => id !== "color-contrast")).toEqual([]);
  }
  // Narrower than its marks, the strip scrolls by itself and the page does not.
  await page.setViewportSize({ width: 390, height: 844 });
  await expect(mark(last)).toBeAttached();
  await expect
    .poll(() => page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth))
    .toBe(0);
});

// So many runs of one start of key, all triggered by one shell: a call of compose for each would take long.
async function triggerMany(start: string, count: number) {
  const servers = "http://server-1:7401,http://server-2:7402,http://server-3:7403";
  const command = `${PROJECT.toLowerCase()}-server`;
  const each = `${command} trigger chain ${start}$i '{"n": 1, "seconds": 0}' || exit 1`;
  const all = `for i in $(seq ${count}); do ${each}; done`;
  await compose("exec", "-T", "-e", `${PROJECT.toUpperCase()}_SERVERS=${servers}`, "server-1", "sh", "-c", all);
}

test("the Overview counts the runs that failed in the last 24 hours, and its link lists them", async ({ page }) => {
  const main = page.getByRole("main");
  const count = main.getByText(/^(At least )?\d+ failed in the last 24 hours\.$/);
  const counted = async () => Number((await count.allTextContents()).join("").match(/\d+/)?.[0] ?? 0);
  // Read once history has answered and the page has drawn it, and while its words stand rather than the node's: a
  // count that is not there yet is no count of none.
  const answered = page.waitForResponse((response) => response.url().endsWith("/GetRecentRuns"));
  await page.goto(`${ANY}/`);
  await (await answered).finished();
  await page.waitForTimeout(500);
  await expect(main.getByRole("link", { name: /ended runs? failed$/ })).toHaveCount(0, { timeout: 30_000 });
  const before = await counted();
  const key = newKey("failed");
  // A sleep of less than nothing is refused by the task, which has one attempt.
  await trigger(page, ANY, "chain", key, { n: 3, seconds: -1 });
  await expect(runState(page, "Failed")).toBeVisible({ timeout: 60_000 });
  await page.goto(`${ANY}/`);
  // History's count, moved by this run; while history may lack a failure the node's own words stand here.
  await expect.poll(counted, { timeout: 30_000 }).toBeGreaterThan(before);
  await main.getByRole("link", { name: "All failed runs, latest first" }).click();
  await expect(page).toHaveURL(
    ({ pathname, searchParams }) => pathname === "/runs" && searchParams.get("state") === "Failed",
  );
  await expect(page.getByLabel("State")).toHaveValue("Failed");
  await expect(rows(page).filter({ hasText: key })).toHaveCount(1, { timeout: 30_000 });
});

test("Back brings back the pages that Older added, and the place", async ({ page }) => {
  test.setTimeout(300_000);
  const start = `${newKey("back")}-`;
  await triggerMany(start, 51);
  await page.goto(`${ANY}/runs?key=${start}`);
  const heading = (count: string) => page.getByRole("heading", { name: `Unfinished and ended ${count}`, exact: true });
  await expect(heading("50 and older")).toBeVisible({ timeout: 180_000 });
  await page.getByRole("button", { name: "Older" }).click();
  await expect(heading("51")).toBeVisible();
  // Down to the last row, whose link takes the focus; the run is opened from the keyboard.
  const last = rows(page).getByRole("link").last();
  await last.focus();
  const place = await page.evaluate(() => scrollY);
  expect(place, "scrolled down").toBeGreaterThan(0);
  await page.keyboard.press("Enter");
  await expect(page.getByRole("heading", { level: 1, name: new RegExp(`^chain ${start}`) })).toBeVisible();
  await page.goBack();
  await expect(rows(page)).toHaveCount(52);
  await expect.poll(() => page.evaluate(() => scrollY)).toBe(place);
  await expect(last).toBeFocused();
});

// History's calls and no other: to the page, a server that answers for itself and not for history.
const OF_HISTORY = /\.Console\/(ListEndedRuns|GetRecentRuns|GetPastRun)$/;

test("when history's calls get no answer the pages say so, and take it back when they do", async ({ page }) => {
  // One run that ended, so that the strip has a mark.
  await trigger(page, ANY, "chain", newKey("silent"), { n: 3, seconds: 0 });
  await expect(runState(page, "Succeeded")).toBeVisible({ timeout: 60_000 });
  const main = page.getByRole("main");
  const silence = () => page.route(OF_HISTORY, (route) => route.abort());
  const lift = () => page.unroute(OF_HISTORY);
  const fromHistory = main.getByText(/Ended runs are from history, /);
  const lost = main.getByText(/The call for ended runs got no answer/);
  // What is read out, which has no times.
  const aloud = main.locator("p.heard");
  const dated = /The call for ended runs got no answer\. The ended runs are as of .*\d\d:\d\d:\d\d\./;

  for (const path of ["/runs", "/flows/chain"]) {
    await page.goto(`${ANY}${path}`);
    await expect(fromHistory).toBeVisible({ timeout: 30_000 });
    await silence();
    await expect(main.getByText(dated)).toBeVisible();
    await expect(aloud).toHaveText("The call for ended runs got no answer.");
    // What history gave stays, and the node is not blamed.
    await expect(main.getByRole("link", { name: /silent-/ }).first()).toBeVisible();
    await expect(page.getByRole("banner")).toContainText("Live from");
    await lift();
    await expect(lost).toHaveCount(0);
    await expect(fromHistory).toBeVisible();
  }

  await page.goto(`${ANY}/`);
  // Silence is told of only once history is known to be kept.
  await page.waitForResponse(/\.Console\/GetRecentRuns$/);
  await silence();
  const unknown = main.getByText("The call for ended runs got no answer, so recent failures are not known.");
  await expect(unknown).toBeVisible();
  await lift();
  await expect(unknown).toHaveCount(0);
});

test("Runs does not scroll sideways on a page 320 px wide", async ({ page }) => {
  await page.setViewportSize({ width: 320, height: 800 });
  await page.goto(`${ANY}/runs`);
  await expect(page.getByLabel("Key or run number")).toBeVisible();
  await expect
    .poll(() => page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth))
    .toBe(0);
});
