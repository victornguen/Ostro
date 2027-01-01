// What the tests share: where the servers are, the rule every page is held to, and the steps a person takes.
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import AxeBuilder from "@axe-core/playwright";
import { test as base, expect, type Page, type Request, type TestInfo } from "@playwright/test";

// The console of each server.
export const SERVERS = (
  process.env.CONSOLE_URLS ?? "http://localhost:7481,http://localhost:7482,http://localhost:7483"
).split(",");
export const [ANY = ""] = SERVERS;

// Compose finds the stack's file, and with it the project, in the directory above.
export const compose = (...what: string[]) =>
  promisify(execFile)("docker", ["compose", ...what], { cwd: `${import.meta.dirname}/..`, timeout: 60_000 });

// From now on this page hears of any run that its server knows none, as of one it has forgotten. History is asked as
// ever.
export const forget = (page: Page) =>
  page.route(/\.Console\/GetRun$/, (route) =>
    route.fulfill({ status: 200, contentType: "application/grpc-web+proto", headers: { "grpc-status": "5" } }),
  );

export const test = base.extend<{ ownOrigin: undefined }>({
  // For every test: the page asks nobody but the server it came from, and goes to no other. Only a test does, by `goto`.
  ownOrigin: [
    async ({ context }, use) => {
      const wrong: string[] = [];
      let seen = 0;
      // Where the test last sent each page. A window that a page opens was sent nowhere.
      const sent = new Map<Page, string>();
      context.on("page", (page) => {
        const goto = page.goto.bind(page);
        page.goto = (url, options) => {
          sent.set(page, new URL(url).origin);
          return goto(url, options);
        };
      });
      const allowed = (request: Request) => {
        // A subresource goes by its own document, which may still ask while the next one is on its way.
        if (!request.isNavigationRequest()) return new URL(request.frame().url()).origin;
        try {
          return sent.get(request.frame().page());
        } catch {
          return undefined; // A new window's first request comes before its page is known.
        }
      };
      context.on("request", (request) => {
        const { protocol, origin } = new URL(request.url());
        if (["data:", "blob:", "about:"].includes(protocol)) return;
        seen += 1;
        if (origin !== allowed(request)) wrong.push(request.url());
      });
      // The servers' content policy stops some requests before they are made. The browser says so here.
      context.on("console", (message) => {
        if (message.text().includes("Content Security Policy")) wrong.push(message.text());
      });
      await use(undefined);
      expect(wrong, "requests to another origin").toEqual([]);
      expect(seen, "requests that were looked at").toBeGreaterThan(0);
    },
    { auto: true },
  ],
});

// The accessibility rule that every page is held to.
export async function check(page: Page, testInfo: TestInfo, what: string) {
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

// A key no other run has, so that the tests can run again on the same stack.
export const newKey = (what: string) => `${what}-${Date.now().toString(36)}`;

// The top bar's words: "Leader ADDRESS, epoch N".
export async function leaderOf(page: Page): Promise<{ address: string; epoch: number }> {
  const words = page.getByRole("banner").getByText(/^Leader \S+, epoch \d+$/);
  const [, address = "", epoch] = /^Leader (\S+), epoch (\d+)$/.exec((await words.textContent()) ?? "") ?? [];
  return { address, epoch: Number(epoch) };
}

// The address of the server that answers this page.
export async function nodeOf(page: Page): Promise<string> {
  const words = await page
    .getByRole("banner")
    .getByText(/^Live from \S+$/)
    .textContent();
  return (words ?? "").replace("Live from ", "");
}

// Opens the dialog on a flow's page and fills it in. `fields` are by the names of the flow's parameters.
export async function fillTrigger(page: Page, server: string, flow: string, key: string, fields: object = {}) {
  await page.goto(`${server}/flows/${flow}`);
  await page.getByRole("button", { name: "Trigger run" }).click();
  const dialog = page.getByRole("dialog", { name: `Trigger a run of ${flow}` });
  await dialog.getByLabel(/^Key/).fill(key);
  for (const [name, value] of Object.entries(fields))
    await dialog.getByLabel(new RegExp(`^${name}\\b`)).fill(String(value));
  return dialog;
}

export async function trigger(page: Page, server: string, flow: string, key: string, fields: object) {
  const dialog = await fillTrigger(page, server, flow, key, fields);
  await dialog.getByRole("button", { name: "Trigger run" }).click();
  await expect(page.getByRole("heading", { level: 1, name: `${flow} ${key}` })).toBeVisible();
}

// The calls to `Trigger` that this page makes from now on.
export function countTriggers(page: Page) {
  const calls: string[] = [];
  page.on("request", (request) => {
    if (request.url().endsWith("/Trigger")) calls.push(request.url());
  });
  return calls;
}

// The state that stands beside the run's name.
export const runState = (page: Page, word: string) =>
  page.getByRole("heading", { level: 1 }).locator("..").getByText(word, { exact: true });

export const taskRow = (page: Page, task: string) =>
  page
    .getByRole("region", { name: /^Tasks \d/ })
    .getByRole("row")
    .filter({ has: page.getByRole("cell", { name: task, exact: true }) });

export const listedRun = (page: Page, list: RegExp, key: string) =>
  page.getByRole("region", { name: list }).getByRole("row").filter({ hasText: key });
