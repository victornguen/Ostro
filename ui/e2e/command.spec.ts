import { expect } from "@playwright/test";
import { ANY, test } from "./stack";

// `mixed` has both kinds of task: `square` is a program of the pool's image, `double` a Python function.
test("a command task's sheet shows its command where a Python task has its source", async ({ page }) => {
  await page.goto(`${ANY}/flows/mixed?task=square`);
  const square = page.getByRole("dialog", { name: "square" });
  const command = square.getByRole("region", { name: "Command", exact: true });
  await expect(command).toContainText("ostro-example-task");
  await expect(command).toContainText("Runs in the pool's image");
  await expect(command.getByRole("button", { name: "Copy the command of square" })).toBeVisible();
  await expect(command).not.toContainText("{");
  await expect(square.getByRole("region", { name: "Code", exact: true })).toHaveCount(0);
  await expect(square.getByRole("region", { name: "Declared settings" })).not.toContainText("{");

  await page.goto(`${ANY}/flows/mixed?task=double`);
  const double = page.getByRole("dialog", { name: "double" });
  await expect(double.getByRole("region", { name: "Code", exact: true })).toBeVisible();
  await expect(double.getByRole("region", { name: "Command", exact: true })).toHaveCount(0);
});
