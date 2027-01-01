// Signing in: each state of the pages with the server's answers stood in for, and the whole way at a server that asks.
import { create, type MessageInitShape, toBinary } from "@bufbuild/protobuf";
import { expect, type Page } from "@playwright/test";
import { WhoAmIReplySchema } from "../src/gen/console_pb";
import { ANY, check, test } from "./stack";

const ALL = ["read", "read-data", "run", "operate", "publish", "admin"];
const PROVIDER = { way: "provider", path: "/auth/login" };
const TOKEN = { way: "token", path: "/auth/token" };
type Who = MessageInitShape<typeof WhoAmIReplySchema>;
const nobody = (...ways: Who["ways"] & object): Who => ({ asked: true, decidedBy: "roles", ways });
const alice = (permissions = ALL): Who => ({
  ...{ asked: true, name: "alice", proven: "oidc", groups: ["data-eng", "platform-admins"], roles: ["operator"] },
  ...{ permissions, decidedBy: "roles", ways: [PROVIDER, TOKEN], expiresMs: BigInt(Date.now() + 8 * 3_600_000) },
});

const WEB = "application/grpc-web+proto";
const frame = (flag: number, bytes: Uint8Array) => {
  const head = Buffer.alloc(5);
  head.writeUInt8(flag);
  head.writeUInt32BE(bytes.length, 1);
  return Buffer.concat([head, bytes]);
};
const refusal = (code: number, words: string) => ({
  ...{ status: 200, contentType: WEB },
  headers: { "grpc-status": String(code), "grpc-message": encodeURIComponent(words) },
});

// Who is there, as the page hears it from now on. Called again it says somebody else, with no moment between in which
// the page would reach the server itself.
type Answer = Who | { code: number; words: string } | "silent" | "waiting";
const answers = new WeakMap<Page, Answer>();
async function setWho(page: Page, answer: Answer) {
  const routed = answers.has(page);
  answers.set(page, answer);
  if (routed) return;
  await page.route(/\.Console\/WhoAmI$/, (route) => {
    const who = answers.get(page) ?? "silent";
    if (who === "waiting") return;
    if (who === "silent") return route.abort();
    if ("code" in who) return route.fulfill(refusal(who.code, who.words));
    const body = toBinary(WhoAmIReplySchema, create(WhoAmIReplySchema, who));
    return route.fulfill({
      ...{ status: 200, contentType: WEB },
      body: Buffer.concat([frame(0, body), frame(0x80, Buffer.from("grpc-status: 0\r\n"))]),
    });
  });
}
const main = (page: Page) => page.getByRole("main");
const signIn = (page: Page) => page.getByRole("heading", { level: 1, name: "Sign in" });
const byToken = (page: Page) => page.getByRole("button", { name: "Sign in with a token" });
const fits = async (page: Page) =>
  expect(await page.evaluate(() => document.documentElement.scrollWidth - innerWidth)).toBeLessThanOrEqual(0);

for (const colorScheme of ["light", "dark"] as const) {
  for (const width of [390, 1280]) {
    test.describe(`${colorScheme}, ${width} px wide`, () => {
      test.use({ colorScheme, viewport: { width, height: 844 } });

      test("each state of the sign-in page fits and has no serious violation", async ({ page }, testInfo) => {
        // Nine states, each held to every rule.
        test.slow();
        const look = async (what: string) => {
          await fits(page);
          await check(page, testInfo, what);
          await page.screenshot({ path: testInfo.outputPath(`${what}.png`) });
        };
        await setWho(page, "waiting");
        for (const [what, path] of [
          ["waiting, a page", "/flows"],
          ["waiting, signing in", "/signin"],
        ]) {
          await page.goto(`${ANY}${path}`);
          await expect(main(page)).toContainText("Waiting for the first answer.");
          await look(what);
        }
        await setWho(page, nobody(PROVIDER, TOKEN));
        await page.goto(`${ANY}/flows/chain`);
        await expect(page.getByRole("link", { name: "Sign in with your account" })).toBeVisible();
        // The one thing to do here is as high as the field.
        for (const each of [
          page.getByRole("link", { name: "Sign in with your account" }),
          page.getByLabel(/^Token/),
          byToken(page),
        ])
          expect((await each.boundingBox())?.height).toBe(38);
        await look("both ways");
        await page.route("**/auth/token", (route) =>
          route.fulfill({
            status: 401,
            contentType: "text/plain",
            body: "This token is not in the server's file of tokens.",
          }),
        );
        await page.getByLabel(/^Token/).fill("made up");
        await byToken(page).click();
        await expect(page.getByRole("alert")).toContainText("This token is not in the server's file of tokens.");
        await look("refused");
        for (const [what, who, words] of [
          ["token alone", nobody(TOKEN), "Token"],
          ["provider alone", nobody(PROVIDER), "Sign in with your account"],
          ["no way", nobody(), "This console has no sign-in for a browser."],
          ["older server", { code: 16, words: "no token" }, "This server cannot sign a person in from a browser."],
          ["silent", "silent", "No server has answered yet."],
        ] as const) {
          await setWho(page, who);
          await page.reload();
          await expect(main(page)).toContainText(words);
          await look(what);
        }
      });

      test("who is signed in, and what they may not do, fit and have no serious violation", async ({
        page,
      }, testInfo) => {
        test.slow();
        const look = async (what: string) => {
          await fits(page);
          await check(page, testInfo, what);
          await page.screenshot({ path: testInfo.outputPath(`${what}.png`) });
        };
        await setWho(page, alice(["read"]));
        await page.goto(`${ANY}/flows/chain?task=double`);
        await expect(page.getByRole("dialog", { name: "double" })).toContainText("The source needs the permission");
        await look("no source");
        await page.goto(`${ANY}/flows/chain`);
        await expect(page.getByRole("button", { name: "Trigger run" })).toHaveAttribute("aria-disabled", "true");
        await expect(main(page)).toContainText("Triggering a run needs the permission run.");
        await look("may not run");
        await page.getByRole("button", { name: "Account of alice" }).click();
        await expect(page.getByRole("dialog", { name: "Account" })).toContainText("data-eng");
        await look("account");
        await page.goto(`${ANY}/flows/tick`);
        await expect(main(page)).toContainText("Pausing or resuming the schedule needs the permission operate.");
        await look("may not pause");
        // Rights that were taken away since: the server says so, in its words.
        await setWho(page, alice());
        await page.reload();
        const pause = page.getByRole("button", { name: "Pause schedule" });
        await expect(pause).toHaveAttribute("aria-disabled", "false");
        await setWho(page, alice(["read", "run"]));
        const words = '"alice", proven by oidc, may not call SetPaused: it needs the permission `operate`';
        await page.route(/\.Console\/SetPaused$/, (route) => route.fulfill(refusal(7, words)));
        await pause.click();
        await expect(main(page)).toContainText(words);
        await expect(pause).toHaveAttribute("aria-disabled", "true");
        // Said once.
        await expect(main(page).locator(".needs")).toHaveCount(0);
        await look("denied all the same");
        await setWho(page, nobody(PROVIDER, TOKEN));
        await page.route(/\.Console\/GetFlow$/, (route) => route.fulfill(refusal(16, "no token")));
        await expect(main(page)).toContainText("Your session has ended.");
        await look("ended");
        await page.route("**/auth/token", (route) =>
          route.fulfill({
            ...{ status: 403, contentType: "text/plain" },
            body: "This console is at https://console.example.com: sign in and out there.",
          }),
        );
        await page.getByLabel(/^Token/).fill("made up");
        await byToken(page).click();
        await expect(page.getByRole("link", { name: "https://console.example.com" })).toBeVisible();
        await look("another address");
        await page.unroute(/\.Console\/GetFlow$/);
        await setWho(page, alice());
        await page.route(/\.Console\/GetFlow$/, (route) => route.fulfill(refusal(7, "a service said no")));
        await page.goto(`${ANY}/flows/chain`);
        await expect(main(page)).toContainText("The server refuses this: a service said no.");
        await look("read refused");
        await page.unroute(/\.Console\/GetFlow$/);
        await setWho(page, { ...alice([]), roles: [] });
        await page.reload();
        await expect(main(page)).toContainText("You are signed in as alice");
        await look("may not read");
      });
    });
  }
}

test("the top bar has room for a long name at every width", async ({ page }) => {
  await setWho(page, { ...alice(), name: "alice.with.a.very.long.name@console.example.com" });
  await page.goto(ANY);
  await expect(page.getByRole("banner")).toContainText("Live from");
  for (const width of [320, 720, 721, 960, 961, 1024, 1200, 1201, 1280]) {
    await page.setViewportSize({ width, height: 800 });
    await fits(page);
    // Nothing of the bar lies over its neighbour.
    const boxes = await page
      .locator(".brand, .areas, .cluster")
      .evaluateAll((all) =>
        all.map((each) => each.getBoundingClientRect()).map(({ left, right, top }) => [left, right, top]),
      );
    if (width > 960) expect(boxes[1][1], `${width}`).toBeLessThanOrEqual(boxes[2][0]);
    const settings = await page.getByRole("button", { name: "Settings" }).boundingBox();
    expect((settings?.x ?? 0) + (settings?.width ?? 0), `${width}`).toBeLessThanOrEqual(width);
  }
});

test("the way by the provider leaves the page, and takes the way back along", async ({ page }) => {
  await setWho(page, nobody(PROVIDER));
  await page.route("**/auth/login?*", (route) =>
    route.fulfill({ contentType: "text/html", body: "<h1>Provider</h1>" }),
  );
  await page.goto(`${ANY}/runs?state=failed`);
  await page.getByRole("link", { name: "Sign in with your account" }).click();
  await expect(page.getByRole("heading", { name: "Provider" })).toBeVisible();
  const { pathname, searchParams } = new URL(page.url());
  expect([pathname, searchParams.get("next")]).toEqual(["/auth/login", "/runs?state=failed"]);
});

test("a token opens the page that was wanted, a session that ends leads back, and signing out says nothing of it", async ({
  page,
}) => {
  await setWho(page, nobody(TOKEN));
  await page.route("**/auth/token", async (route) => {
    expect(route.request().postDataJSON()).toEqual({ token: "made up" });
    await setWho(page, alice());
    await route.fulfill({ status: 204 });
  });
  await page.goto(`${ANY}/flows/chain`);
  // The first thing on the screen: nothing has given way to it, and nothing is marked.
  await expect(page.getByLabel(/^Token/)).toBeVisible();
  await expect(signIn(page)).not.toBeFocused();
  await page.getByLabel(/^Token/).fill("made up");
  await page.keyboard.press("Enter");
  await expect(page.getByRole("heading", { level: 1, name: "chain" })).toBeFocused();
  expect(page.url()).toBe(`${ANY}/flows/chain`);

  await setWho(page, nobody(TOKEN));
  await page.route(/\.Console\/GetFlow$/, (route) =>
    route.fulfill(refusal(16, "the session has ended: sign in again")),
  );
  await expect(main(page)).toContainText("The session has ended: sign in again.");
  await expect(signIn(page)).toBeFocused();
  expect(new URL(page.url()).searchParams.get("next")).toBe("/flows/chain");
  await page.unroute(/\.Console\/GetFlow$/);

  await setWho(page, alice());
  await page.goto(ANY);
  // By the keyboard alone.
  await page.getByRole("button", { name: "Account of alice" }).focus();
  await page.keyboard.press("Enter");
  await expect(page.getByRole("button", { name: "Sign out" })).toBeFocused();
  await page.route("**/auth/logout", async (route) => {
    await setWho(page, nobody(TOKEN));
    await route.fulfill({ status: 204 });
  });
  await page.keyboard.press("Enter");
  await expect(signIn(page)).toBeFocused();
  await expect(main(page)).not.toContainText("ended");
});

test.describe("at a server that asks who calls", () => {
  const server = process.env.CONSOLE_SIGNIN_URL ?? "";
  test.skip(!server, "CONSOLE_SIGNIN_URL is not set: no server that asks who calls is there to sign in at");

  async function enter(page: Page, token: string) {
    await page.goto(`${server}/flows`);
    await expect(signIn(page)).toBeVisible();
    await page.getByLabel(/^Token/).fill(token);
    await byToken(page).click();
  }

  test("a token signs a person in, the pages answer, and after signing out they are refused again", async ({
    page,
  }) => {
    await enter(page, "not a token");
    await expect(page.getByRole("alert")).toContainText("This token is not in the server's file of tokens");
    await enter(page, "ostro-play-alice");
    await expect(page.getByRole("heading", { level: 1, name: "Flows" })).toBeVisible();
    await expect(main(page)).toContainText("No flow has been published.");
    await expect(page.getByRole("banner")).toContainText("Live from");
    await page.reload();
    await page.getByRole("button", { name: "Account of alice" }).click();
    await expect(page.getByRole("dialog", { name: "Account" })).toContainText("read, read-data, run, operate");
    await page.getByRole("button", { name: "Sign out" }).click();
    await expect(signIn(page)).toBeVisible();
    await page.goto(server);
    await expect(signIn(page)).toBeVisible();
    const refused = await page.request.post(`${server}/ostro.console.v1.Console/GetOverview`, {
      headers: { origin: server, "content-type": WEB, "x-grpc-web": "1" },
      data: frame(0, new Uint8Array()),
    });
    expect(refused.headers()["grpc-status"]).toBe("16");
  });

  test("a person without a role is told who they are and what they lack", async ({ page }) => {
    await enter(page, "ostro-play-bob");
    await expect(main(page)).toContainText("You are signed in as bob, without the permission read");
    await expect(page.getByRole("button", { name: "Account of bob" })).toBeVisible();
  });

  test("a session whose cookie is gone ends while the page is open", async ({ page, context }) => {
    await enter(page, "ostro-play-alice");
    await expect(main(page)).toContainText("No flow has been published.");
    await context.clearCookies();
    await expect(main(page)).toContainText("Your session has ended.");
  });
});
