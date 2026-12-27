import { expect } from "@playwright/test";
import {
  ANY,
  countTriggers,
  fillTrigger,
  leaderOf,
  listedRun,
  newKey,
  nodeOf,
  runState,
  SERVERS,
  taskRow,
  test,
  trigger,
} from "./stack";

test("the overview loads from each server, and all name the same leader", async ({ page }) => {
  const leaders = new Set<string>();
  const nodes = new Set<string>();
  for (const server of SERVERS) {
    await page.goto(server);
    await expect(page.getByRole("heading", { level: 1, name: "Overview" })).toBeVisible();
    await expect(page.getByRole("heading", { name: /^Unfinished runs \d+$/ })).toBeVisible();
    leaders.add(JSON.stringify(await leaderOf(page)));
    nodes.add(await nodeOf(page));
  }
  expect([...leaders]).toHaveLength(1);
  expect(nodes.size, "each address is another server's").toBe(SERVERS.length);
});

test("a run of orders succeeds, on the board and on its own page", async ({ page, context }) => {
  const key = newKey("orders");
  const board = await context.newPage();
  await board.goto(ANY);
  await expect(board.getByRole("heading", { name: /^Latest ended \d+$/ })).toBeVisible();
  // `n` is left empty, so that its default applies.
  await trigger(page, ANY, "orders", key, { day: "2026-12-24" });
  await expect(page.getByRole("region", { name: "Run", exact: true })).toContainText("n = 1000");
  await expect(runState(page, "Succeeded")).toBeVisible({ timeout: 30_000 });
  for (const task of ["extract_orders", "order_total"]) await expect(taskRow(page, task)).toContainText("Succeeded");
  await expect(listedRun(board, /^Latest ended/, key)).toContainText("Succeeded");
});

test("a trigger without a required parameter is refused, and no run is made", async ({ page }) => {
  const key = newKey("refused");
  const calls = countTriggers(page);
  const dialog = await fillTrigger(page, ANY, "chain", key);
  await dialog.getByRole("button", { name: "Trigger run" }).click();
  // The page itself says so, at the field.
  const field = dialog.getByLabel(/^n\b/);
  await expect(field).toHaveAccessibleDescription(/Needs a value: this parameter has no default\.$/);
  await expect(field).toBeFocused();
  expect(calls, "the server was not asked").toEqual([]);
  await dialog.getByRole("button", { name: "Close" }).click();
  await expect(dialog).toBeHidden();
  await page.goto(`${ANY}/runs`);
  // The heading of a list that history has answered.
  await expect(page.getByRole("heading", { name: /^Unfinished and ended \d+( and older)?$/ })).toBeVisible();
  await expect(page.getByText(key)).toHaveCount(0);
});

test("what only the server refuses is said in the server's words", async ({ page }) => {
  const calls = countTriggers(page);
  const dialog = await fillTrigger(page, ANY, "chain", newKey("long").padEnd(251, "-"), { n: 3 });
  await dialog.getByRole("button", { name: "Trigger run" }).click();
  // It names the field, so it stands there and the focus goes to it.
  const field = dialog.getByLabel(/^Key/);
  await expect(field).toHaveAccessibleDescription(/key: must have 1 to 250 bytes and no zero character/);
  await expect(field).toBeFocused();
  await expect(dialog.getByRole("alert")).toBeEmpty();
  expect(calls).toHaveLength(1);
});

test("Run again on an ended run starts a new one with the same parameters", async ({ page }) => {
  const key = newKey("again");
  await trigger(page, ANY, "chain", key, { n: 5, seconds: 0 });
  await expect(runState(page, "Succeeded")).toBeVisible({ timeout: 30_000 });
  const parameters = page.getByRole("region", { name: "Run", exact: true }).getByText("n = 5, seconds = 0");
  await expect(parameters).toBeVisible();
  const old = page.url();

  await page.getByRole("button", { name: "Run again" }).click();
  const dialog = page.getByRole("dialog", { name: "Run chain again" });
  await expect(dialog).toHaveAccessibleDescription(
    `A new run of chain, on the flow's current version, with the parameters of run ${key}.`,
  );
  await expect(dialog.getByLabel(/^n\b/)).toHaveValue("5");
  await expect(dialog.getByLabel(/^seconds\b/)).toHaveValue("0");
  await dialog.getByRole("button", { name: "Run again" }).click();

  await expect(page.getByRole("heading", { level: 1, name: /^chain again-[0-9a-f]{12}$/ })).toBeVisible();
  expect(page.url()).not.toBe(old);
  await expect(parameters).toBeVisible();
});

test("a run that is cancelled reads Cancelled", async ({ page }) => {
  const key = newKey("cancel");
  await trigger(page, ANY, "chain", key, { n: 3, seconds: 300 });
  await expect(taskRow(page, "slow")).toContainText("Running", { timeout: 30_000 });
  await page.getByRole("button", { name: "Cancel run" }).click();
  const dialog = page.getByRole("dialog", { name: `Cancel run ${key} of chain?` });
  await dialog.getByRole("button", { name: "Cancel run" }).click();
  await expect(dialog).toBeHidden();
  // An agent gives a task ten seconds to stop.
  await expect(runState(page, "Cancelled")).toBeVisible({ timeout: 30_000 });
  await expect(taskRow(page, "slow")).toContainText("Cancelled");
  await page.goto(ANY);
  await expect(listedRun(page, /^Latest ended/, key)).toContainText("Cancelled");
});
