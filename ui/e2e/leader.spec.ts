import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { expect } from "@playwright/test";
import { leaderOf, newKey, nodeOf, runState, SERVERS, taskRow, test, trigger } from "./stack";

// Compose finds the stack's file, and with it the project, in the directory above.
const compose = (...what: string[]) =>
  promisify(execFile)("docker", ["compose", ...what], { cwd: `${import.meta.dirname}/..`, timeout: 60_000 });

// The service whose container this file stopped.
let stopped: string | undefined;

// Not in the test: this runs too when the test fails or its time is up.
test.afterAll(async () => {
  if (!stopped) return;
  await compose("start", stopped);
  for (const server of SERVERS)
    await expect.poll(() => fetch(server).then(({ status }) => status, String), { timeout: 60_000 }).toBe(200);
});

test("another server leads when the leader stops, and the run goes on to its end", async ({ page }) => {
  test.setTimeout(180_000);
  // A page of a server that does not lead, since that of the leader goes with it.
  let server = "";
  for (const each of SERVERS) {
    await page.goto(each);
    const { address } = await leaderOf(page);
    if (address !== (await nodeOf(page))) server = each;
  }
  const key = newKey("leader");
  await trigger(page, server, "chain", key, { n: 3, seconds: 45 });
  const slow = taskRow(page, "slow");
  await expect(slow).toContainText("Running", { timeout: 30_000 });
  const agent = await slow.getByRole("cell").nth(3).textContent();
  expect(agent).toMatch(/^agent-/);

  const before = await leaderOf(page);
  stopped = new URL(before.address).hostname;
  await compose("stop", stopped);
  await expect(async () => {
    const after = await leaderOf(page);
    expect(after.address).not.toBe(before.address);
    expect(after.epoch).toBeGreaterThan(before.epoch);
  }).toPass({ timeout: 30_000 });
  // The new leader has the run as it was: the same attempt on the same agent.
  await expect(runState(page, "Running")).toBeVisible();
  await expect(slow).toContainText("Running");

  await expect(runState(page, "Succeeded")).toBeVisible({ timeout: 90_000 });
  await expect(slow).toContainText("Succeeded");
  await expect(slow).toContainText("1 of 1");
  await expect(slow).toContainText(agent ?? "");
  await expect(slow).not.toContainText("Failed");
});
