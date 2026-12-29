// The demo's flow with a schedule, `tick`: paused from its page, seen as paused wherever its next time stands, and
// resumed. It is left resumed, however the test ends.
import { expect, type Page } from "@playwright/test";
import { PROJECT } from "../src/api/project";
import { ANY, test } from "./stack";

const SENTENCE =
  "The schedule creates no runs while paused. Publishing the flow again does not resume it. " +
  "Times missed during the pause get no run.";
const TIME = /\d\d:\d\d:\d\d$/;

const head = (page: Page) => page.getByRole("heading", { level: 1, name: "tick" }).locator("..");
const nextDue = (page: Page) => page.getByText("Next due", { exact: true }).locator("..");

// By a call of its own, not by the button that is under test: `SetPaused { flow: "tick" }`, not paused. Asked until it
// is taken: during a change of leader a call is refused, and saying it again is safe.
test.afterEach(async ({ request }) => {
  const message = Buffer.from("\n\x04tick");
  const frame = Buffer.concat([Buffer.from([0, 0, 0, 0, message.length]), message]);
  await expect(async () => {
    const reply = await request.post(`${ANY}/${PROJECT.toLowerCase()}.console.v1.Console/SetPaused`, {
      headers: { "content-type": "application/grpc-web+proto", origin: new URL(ANY).origin },
      data: frame,
      timeout: 5_000,
    });
    expect((await reply.body()).toString(), "tick is resumed").toContain("grpc-status:0");
  }).toPass({ timeout: 30_000 });
});

test("a schedule is paused from its flow's page, shows as paused, and is resumed", async ({ page }) => {
  await page.goto(`${ANY}/flows/tick`);
  const pause = head(page).getByRole("button", { name: "Pause schedule" });
  await expect(nextDue(page)).toHaveText(TIME);

  await pause.focus();
  await page.keyboard.press("Enter");
  const resume = head(page).getByRole("button", { name: "Resume schedule" });
  await expect(resume).toBeFocused();
  await expect(head(page).getByText("Paused", { exact: true })).toBeVisible();
  await expect(nextDue(page)).toHaveText("Next duepaused");
  await expect(page.getByText(SENTENCE)).toBeVisible();

  await page.getByRole("banner").getByRole("link", { name: "Flows" }).click();
  const row = page.getByRole("row").filter({ has: page.getByRole("link", { name: "tick", exact: true }) });
  await expect(row.getByText("Paused", { exact: true })).toBeVisible();
  await expect(row.getByText("paused", { exact: true })).toBeVisible();

  await page.getByRole("banner").getByRole("link", { name: "Overview" }).click();
  await expect(page.getByRole("img", { name: /^Due by schedule:.* Paused: tick\.$/ })).toBeVisible();

  await page.goto(`${ANY}/flows/tick`);
  await resume.click();
  await expect(pause).toBeVisible();
  await expect(nextDue(page)).toHaveText(TIME);
  await expect(head(page).getByText("Paused", { exact: true })).toHaveCount(0);
  await expect(page.getByText(SENTENCE)).toHaveCount(0);
});
