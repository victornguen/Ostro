// The console in a real browser against the local stack of `compose.yaml`, which must be up: `npm run e2e`.
import { defineConfig, devices } from "@playwright/test";

export default defineConfig({
  testDir: "e2e",
  // One at a time: one of the tests stops a server that the others would be reading from.
  workers: 1,
  forbidOnly: Boolean(process.env.CI),
  // A test that passes only when it is run again has found something.
  retries: 0,
  timeout: 60_000,
  expect: { timeout: 15_000 },
  use: { ...devices["Desktop Chrome"], actionTimeout: 10_000, navigationTimeout: 15_000, trace: "retain-on-failure" },
  reporter: [["list"], ["html", { open: "never" }]],
});
