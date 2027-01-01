import { create, fromBinary, toBinary } from "@bufbuild/protobuf";
import { expect, type Locator, type Page } from "@playwright/test";
import { GetTaskLogRequestSchema, TaskLogSchema } from "../src/gen/console_pb";
import { ANY, forget, newKey, runState, test, trigger } from "./stack";

const plate = (page: Page, task: string) =>
  page.getByLabel("Graph of the tasks").getByRole("link", { name: new RegExp(`^${task} `) });
const sheet = (page: Page, task: string) => page.getByRole("dialog", { name: task });
const source = (page: Page, task: string) => sheet(page, task).getByRole("region", { name: `Source of ${task}` });

test("a flow's graph says what a task takes and returns, and a plate opens what is declared of it", async ({
  page,
}) => {
  await page.goto(`${ANY}/flows/chain`);
  const double = plate(page, "double");
  await expect(double).toContainText("from parameter n");
  await expect(double).toContainText("returns whole number");
  const parameters = page.getByLabel("Graph of the tasks").getByRole("group", { name: "Parameters" });
  await expect(parameters).toContainText("n whole number");
  // By the keyboard alone, there and back.
  await double.focus();
  await page.keyboard.press("Enter");
  await expect(page).toHaveURL(/\/flows\/chain\?task=double$/);
  const open = sheet(page, "double");
  await expect(open.getByRole("region", { name: "Takes" })).toContainText("from parameter n");
  await expect(open.getByRole("region", { name: "Declared settings" })).toContainText("double");
  await page.keyboard.press("Escape");
  await expect(open).toBeHidden();
  await expect(page).toHaveURL(/\/flows\/chain$/);
  await expect(double).toBeFocused();
  // A click beside the sheet closes it too.
  await double.click();
  await expect(open).toBeVisible();
  await page.mouse.click(100, 400);
  await expect(open).toBeHidden();
  await expect(page).toHaveURL(/\/flows\/chain$/);
});

test("a run's task opens from the graph with what it was given and returned, live, reloaded and from history", async ({
  page,
}) => {
  const key = newKey("given");
  await trigger(page, ANY, "chain", key, { n: 21, seconds: 0 });
  const told = async () => {
    const open = sheet(page, "double");
    await expect(open.getByRole("region", { name: "Given" })).toContainText(/n\s*whole number\s*from parameter n\s*21/);
    await expect(open.getByRole("region", { name: "Returned" })).toContainText(/whole number\s*42/);
    await expect(source(page, "double")).toContainText("def double");
    await expect(open.getByRole("status").filter({ hasText: "Succeeded" })).toBeVisible();
  };
  await plate(page, "double").click();
  await expect(page).toHaveURL(/\?task=double$/);
  await told();
  await page.goBack();
  await expect(sheet(page, "double")).toBeHidden();
  await expect(plate(page, "double")).toBeFocused();
  await page.goForward();
  await told();
  await page.reload();
  await told();
  await page.goBack();
  await expect(runState(page, "Succeeded")).toBeVisible({ timeout: 60_000 });
  const run = page.url();
  // As a server that has forgotten the run: page and values are history's.
  await forget(page);
  await page.goto(`${run}?task=double`);
  await expect(page.getByText("From history.", { exact: true })).toBeAttached({ timeout: 30_000 });
  await told();
  // The address itself opened it: closed, it leaves the run's page.
  await sheet(page, "double").getByRole("button", { name: "Close" }).click();
  await expect(page).toHaveURL(run);
});

test("over an address that names a row, a sheet opens and closes without moving the page or losing the focus", async ({
  page,
}) => {
  // Low enough that the row is not in view beside the graph.
  await page.setViewportSize({ width: 1280, height: 500 });
  await trigger(page, ANY, "chain", newKey("hash"), { n: 1, seconds: 0 });
  await expect(runState(page, "Succeeded")).toBeVisible({ timeout: 60_000 });
  const run = page.url();
  await page.goto(`${run}#task-total`);
  const row = page.getByRole("row", { name: /^total/ });
  await expect(row).toBeInViewport();
  await expect(row).toBeFocused();
  const scrolled = () => page.evaluate(() => scrollY);
  expect(await scrolled()).toBeGreaterThan(0);

  const double = plate(page, "double");
  await double.scrollIntoViewIfNeeded();
  const before = await scrolled();
  for (const close of ["Escape", "Back"]) {
    await double.click();
    await expect(sheet(page, "double")).toBeVisible();
    if (close === "Back") await page.goBack();
    else await page.keyboard.press(close);
    await expect(sheet(page, "double")).toBeHidden();
    await expect(page).toHaveURL(`${run}#task-total`);
    // Whatever the browser or the router would do on the way back is done by then.
    await page.waitForTimeout(300);
    expect(await scrolled()).toBe(before);
    await expect(double).toBeFocused();
  }

  // The address itself opened the sheet: nothing on the page did, so the heading takes the focus.
  await page.goto(`${run}?task=double#task-total`);
  await expect(sheet(page, "double")).toBeVisible();
  const opened = await scrolled();
  await page.keyboard.press("Escape");
  await expect(sheet(page, "double")).toBeHidden();
  await expect(page).toHaveURL(`${run}#task-total`);
  await page.waitForTimeout(300);
  expect(await scrolled()).toBe(opened);
  await expect(page.getByRole("heading", { level: 1 })).toBeFocused();
});

test("the page behind an open sheet does not scroll", async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 500 });
  await page.goto(`${ANY}/flows/chain`);
  await plate(page, "double").click();
  await expect(sheet(page, "double")).toBeVisible();
  const before = await page.evaluate(() => scrollY);
  await page.mouse.move(200, 300);
  await page.mouse.wheel(0, 400);
  await page.waitForTimeout(300);
  expect(await page.evaluate(() => scrollY)).toBe(before);
});

test("a stored table shows its address and its columns", async ({ page }) => {
  await trigger(page, ANY, "orders", newKey("table"), { day: "2026-12-24" });
  await expect(runState(page, "Succeeded")).toBeVisible({ timeout: 60_000 });
  await plate(page, "extract_orders").click();
  const returned = sheet(page, "extract_orders").getByRole("region", { name: "Returned" });
  await expect(returned).toContainText(/Address\s*s3:\/\//);
  await expect(returned).toContainText(/Size\s*[\d.]+ (bytes|kB|MB)/);
  await expect(returned.getByRole("columnheader", { name: "Column" })).toBeVisible();
  expect(await returned.getByRole("row").count()).toBeGreaterThan(1);
  await expect(returned.getByRole("button", { name: /^Copy the address/ })).toBeVisible();
});

test("a task's sheet shows the source it was published with, and selected whole it has no line number", async ({
  page,
}) => {
  await page.goto(`${ANY}/flows/chain?task=double`);
  const code = sheet(page, "double").getByRole("region", { name: "Code", exact: true });
  await expect(source(page, "double")).toContainText("def double");
  await expect(code).toContainText(/demo:double\s*source hash [0-9a-f]{12}/);
  await expect(code).toContainText("The function as published with this version. What it calls is not shown.");
  await expect(code.getByRole("button", { name: "Copy the source of double" })).toBeVisible();
  const [selected, text] = await source(page, "double").evaluate((box) => {
    getSelection()?.selectAllChildren(box);
    // A browser draws no line after the last one, and selects none.
    return [getSelection()?.toString(), box.querySelector("pre")?.textContent?.trimEnd()];
  });
  expect(selected).toBe(text);
});

// An answer of gRPC-web with this message, as a route gives it.
function framed(message: Uint8Array) {
  const frame = (flags: number, body: Uint8Array) => {
    const head = Buffer.alloc(5, flags);
    head.writeUInt32BE(body.length, 1);
    return Buffer.concat([head, body]);
  };
  const body = Buffer.concat([frame(0, message), frame(0x80, Buffer.from("grpc-status: 0\r\n"))]);
  return { status: 200, contentType: "application/grpc-web+proto", body };
}

// Gives this text for any source from now on: the stack holds none that is long. The text is the message's first field.
function sends(page: Page, text: string) {
  const bytes = Buffer.from(text);
  const length = [];
  for (let rest = bytes.length; ; rest >>= 7) {
    length.push(rest < 128 ? rest : (rest & 127) | 128);
    if (rest < 128) break;
  }
  const message = Buffer.concat([Buffer.from([0x0a, ...length]), bytes]);
  return page.route(/\.Console\/GetSource$/, (route) => route.fulfill(framed(message)));
}

test("a long source stays in a box of 24 lines with a number to each, also with larger text", async ({ page }) => {
  await sends(page, Array.from({ length: 100 }, (_, line) => `line_${line} = ${line}\n`).join(""));
  await page.goto(`${ANY}/flows/chain?task=double`);
  const box = source(page, "double");
  await expect(box).toContainText("line_99 = 99");
  // Heights in px: the text's size, a line, what the box shows and holds, and the numbers and the text left to their own.
  const measure = () =>
    box.evaluate((element) => {
      const lines = element.firstElementChild as HTMLElement;
      lines.style.alignItems = "flex-start";
      const { fontSize, lineHeight } = getComputedStyle(element);
      const [numbers, text] = [...lines.children].map((each) => each.getBoundingClientRect().height);
      const [font, line] = [Number.parseFloat(fontSize), Number.parseFloat(lineHeight)];
      return { font, line, shown: element.clientHeight, all: element.scrollHeight, numbers, text };
    });
  for (const large of [false, true]) {
    if (large) await page.addStyleTag({ content: "html { font-size: 32px }" });
    const { font, line, shown, all, numbers, text } = await measure();
    expect(line).toBeGreaterThan(font);
    expect(shown).toBe(24 * line + 20);
    expect(all).toBeGreaterThan(shown);
    expect(text).toBe(100 * line + 20);
    expect(numbers).toBe(text);
  }
});

for (const colorScheme of ["light", "dark"] as const) {
  test(`the focused box of source shows its ring on all four sides, ${colorScheme}`, async ({ page }) => {
    await page.emulateMedia({ colorScheme });
    await page.goto(`${ANY}/flows/chain?task=double`);
    const box = source(page, "double");
    await expect(box).toContainText("def double");
    await sheet(page, "double").getByRole("button", { name: "Copy the source of double" }).focus();
    await page.keyboard.press("Tab");
    await expect(box).toBeFocused();
    // Looked for in the pixels: the styles would not tell what is painted over the ring.
    const { x, y, width, height } = (await box.boundingBox()) ?? { x: 0, y: 0, width: 0, height: 0 };
    const picture = await page.screenshot({ clip: { x: x - 4, y: y - 4, width: width + 8, height: height + 8 } });
    const sides = await box.evaluate(
      async (element, data) => {
        const image = new Image();
        image.src = data;
        await image.decode();
        const canvas = document.createElement("canvas");
        [canvas.width, canvas.height] = [image.width, image.height];
        const paint = canvas.getContext("2d");
        paint?.drawImage(image, 0, 0);
        const ring = getComputedStyle(element).outlineColor.match(/\d+/g)?.join();
        // Whether a strip of the picture, eight pixels across one edge at its middle, has the ring's colour.
        const has = (left: number, top: number, wide: number, high: number) => {
          const { data } = paint?.getImageData(left, top, wide, high) ?? { data: new Uint8ClampedArray() };
          return Array.from({ length: wide * high }, (_, at) => data.slice(4 * at, 4 * at + 3).join()).includes(
            ring ?? "",
          );
        };
        const [middle, centre] = [Math.floor(image.height / 2), Math.floor(image.width / 2)];
        return {
          top: has(centre, 0, 1, 8),
          bottom: has(centre, image.height - 8, 1, 8),
          left: has(0, middle, 8, 1),
          right: has(image.width - 8, middle, 8, 1),
        };
      },
      `data:image/png;base64,${picture.toString("base64")}`,
    );
    expect(sides).toEqual({ top: true, bottom: true, left: true, right: true });
  });
}

// How far the page scrolls sideways: none when it is 0 or less. The page's own width is not asked, since a browser
// that draws its scrollbar beside the page (on Linux) gives it that much less than the screen has.
const sidewaysOfPage = () => document.documentElement.scrollWidth - document.documentElement.clientWidth;

test("on a narrow page a long line of source scrolls in its box and the sheet does not", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto(`${ANY}/flows/orders?task=extract_orders`);
  const box = source(page, "extract_orders");
  await expect(box).toContainText("def extract_orders");
  const [wide, room] = await box.evaluate((element) => [element.scrollWidth, element.clientWidth]);
  expect(wide).toBeGreaterThan(room);
  const open = sheet(page, "extract_orders");
  expect(await open.evaluate((element) => [element.clientWidth, element.scrollWidth])).toEqual([390, 390]);
  expect(await page.evaluate(sidewaysOfPage)).toBeLessThanOrEqual(0);
});

test("on a narrow page the tag that counts the plates out of sight lies on no row of a plate", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto(`${ANY}/flows/chain`);
  // The graph opens on a task that is not over yet, so a run that an earlier test left going puts the tag at the left.
  const tags = page.getByRole("button", { name: /more to the (left|right)$/ });
  await expect(tags.first()).toBeVisible();
  const rows = await page.locator(".plate-row").evaluateAll((all) => all.map((row) => row.getBoundingClientRect()));
  expect(rows.length).toBeGreaterThan(0);
  for (const tag of await tags.all()) {
    const { y, height } = (await tag.boundingBox()) ?? { y: 0, height: 0 };
    expect(height).toBeGreaterThan(0);
    // One beside the tag would be past the page's edge.
    expect(rows.filter(({ top, bottom, left }) => left < 390 && top < y + height && bottom > y)).toHaveLength(0);
  }
});

test("on a narrow page the sheet has the whole width and nothing scrolls sideways", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto(`${ANY}/flows/chain?task=double`);
  const open = sheet(page, "double");
  await expect(open).toBeVisible();
  expect(await open.evaluate((element) => [element.clientWidth, element.scrollWidth])).toEqual([390, 390]);
  expect(await page.evaluate(sidewaysOfPage)).toBeLessThanOrEqual(0);
});

const logOf = (page: Page, task: string, attempt = 1) =>
  sheet(page, task).getByRole("region", { name: `Log of ${task}, attempt ${attempt}` });
const newest = (page: Page) => sheet(page, "slow").getByRole("button", { name: "Newest" });
// So many numbered lines, as one chunk of a log.
const chunk = (first: number, count: number, wide = 0) =>
  Array.from({ length: count }, (_, line) => `line ${first + line}${".".repeat(wide)}\n`).join("");
// How far the box is scrolled, and how much is under what it shows.
const place = (box: Locator) =>
  box.evaluate((element) => ({
    top: element.scrollTop,
    under: element.scrollHeight - element.scrollTop - element.clientHeight,
  }));

// Gives any log from these chunks from now on, so many to an answer at most, and no end of it: the stack's own logs
// are a few lines long. Counts what is asked.
async function holds(page: Page, chunks: (attempt: number) => string[], most = 64) {
  const asked: string[] = [];
  await page.route(/\.Console\/GetTaskLog$/, (route) => {
    const sent = route.request().postDataBuffer() ?? Buffer.alloc(5);
    const { attempt, where } = fromBinary(GetTaskLogRequestSchema, sent.subarray(5));
    asked.push(`${attempt} ${where.case ?? "newest"} ${where.value ?? ""}`);
    const stored = chunks(attempt);
    const value = where.value ?? 0;
    const next = where.case === "from" ? Math.min(stored.length, value + most) : where.case ? value : stored.length;
    const first = where.case === "from" ? value : Math.max(0, next - most);
    const text = new TextEncoder().encode(stored.slice(first, next).join(""));
    const answer = create(TaskLogSchema, { text, first, next: text.length ? next : first });
    return route.fulfill(framed(toBinary(TaskLogSchema, answer)));
  });
  return asked;
}

// A run of `chain` whose `slow` task goes on for a minute, with the sheet of that task open.
async function underWay(page: Page) {
  await trigger(page, ANY, "chain", newKey("log"), { n: 1, seconds: 60 });
  await page.goto(`${page.url()}?task=slow`);
  await expect(logOf(page, "slow")).toBeVisible({ timeout: 60_000 });
}

test("a task's log grows while it runs, and each attempt's is there after the run, a reload and in history", async ({
  page,
}) => {
  await trigger(page, ANY, "chain", newKey("log"), { n: 2, seconds: 15 });
  const run = page.url();
  await page.goto(`${run}?task=slow`);
  const slow = logOf(page, "slow");
  await expect(slow).toContainText("slow attempt 1] slow(5) sleeps 15 s", { timeout: 60_000 });
  await expect(sheet(page, "slow").getByText("Live", { exact: true })).toBeVisible();
  await expect(slow).not.toContainText("slept 15 s");
  // It grows without a reload.
  await expect(slow).toContainText("slept 15 s", { timeout: 30_000 });

  const attempts = async () => {
    await page.goto(`${run}?task=flaky`);
    await expect(logOf(page, "flaky", 2)).toContainText("flaky attempt 2] flaky(4)");
    const choice = sheet(page, "flaky").getByRole("combobox", { name: "Attempt" });
    await expect(choice.locator("option")).toHaveText(["Attempt 1 · failed", "Attempt 2 · succeeded"]);
    await choice.selectOption("1");
    await expect(logOf(page, "flaky", 1)).toContainText("Traceback (most recent call last):");
    await expect(logOf(page, "flaky", 1)).toContainText("RuntimeError: the first attempt fails on purpose");
  };
  await page.goto(run);
  await expect(runState(page, "Succeeded")).toBeVisible({ timeout: 60_000 });
  await attempts();
  await page.reload();
  await attempts();
  await forget(page);
  await attempts();
  await expect(page.getByText("From history.", { exact: true })).toBeAttached();
});

test("a log follows its newest lines until its reader goes elsewhere in it, and nothing else moves", async ({
  page,
}) => {
  const chunks = [chunk(0, 100), chunk(100, 100), chunk(200, 100)];
  await holds(page, () => chunks, 2);
  await underWay(page);
  const box = logOf(page, "slow");
  await expect(box).toContainText("line 299");
  expect((await place(box)).under).toBeLessThan(4);
  const around = () =>
    page.evaluate(() => [window.scrollX, window.scrollY, document.querySelector("dialog.task-sheet")?.scrollTop]);
  const still = await around();

  chunks.push(chunk(300, 20));
  await expect(box).toContainText("line 319");
  await expect.poll(async () => (await place(box)).under).toBeLessThan(4);
  await expect(newest(page)).toBeHidden();
  const below = () =>
    sheet(page, "slow")
      .getByRole("region", { name: "Given" })
      .evaluate((element) => element.getBoundingClientRect().top);
  const stood = await below();

  // By the keyboard, up: from then on what is read stays where it is.
  await box.focus();
  await page.keyboard.press("PageUp");
  await page.keyboard.press("PageUp");
  await expect(newest(page)).toBeVisible();
  expect(await below()).toBe(stood);
  // A key scrolls smoothly, so where it ends is waited for: two looks apart that see it at one place.
  let held = -1;
  await expect
    .poll(async () => {
      const was = held;
      await page.waitForTimeout(200);
      held = (await place(box)).top;
      return held === was;
    })
    .toBe(true);
  // A line that is selected stays selected while more arrives.
  const selected = await box.evaluate((element) => {
    const text = element.querySelector("pre span")?.firstChild as Text;
    getSelection()?.setBaseAndExtent(text, 0, text, 8);
    return getSelection()?.toString();
  });
  expect(selected).toBe("line 100");
  chunks.push(chunk(320, 20));
  await expect(box).toContainText("line 339");
  expect((await place(box)).top).toBe(held);
  expect(await page.evaluate(() => getSelection()?.toString())).toBe(selected);

  await newest(page).click();
  await expect(newest(page)).toBeHidden();
  await expect(box).toBeFocused();
  expect((await place(box)).under).toBeLessThan(4);
  chunks.push(chunk(340, 20));
  await expect(box).toContainText("line 359");
  await expect.poll(async () => (await place(box)).under).toBeLessThan(4);

  // Text selected at the newest lines is read as well: the box stays, and offers the way down.
  await box.evaluate((element) => {
    const text = element.querySelector("pre span:last-child")?.firstChild as Text;
    getSelection()?.setBaseAndExtent(text, 0, text, 8);
  });
  const end = (await place(box)).top;
  chunks.push(chunk(360, 20));
  await expect(box).toContainText("line 379");
  await expect(newest(page)).toBeVisible();
  expect((await place(box)).top).toBe(end);
  await newest(page).click();

  // Earlier lines come above without moving what is read.
  await box.evaluate((element) => {
    element.scrollTop = 0;
  });
  const first = await box.locator("pre span").first().elementHandle();
  const before = (await first?.boundingBox())?.y ?? 0;
  await sheet(page, "slow").getByRole("button", { name: "Show earlier" }).click();
  await expect(box).toContainText("line 0");
  await expect(sheet(page, "slow").getByText("The beginning of the log.")).toBeAttached();
  expect(Math.abs(((await first?.boundingBox())?.y ?? 0) - before)).toBeLessThan(1);
  expect(await around()).toEqual(still);
});

test("of a long log the page keeps 2 MiB, and takes no more beside a reader who is elsewhere", async ({ page }) => {
  // About 700 kB a chunk, of 7,000 lines.
  const big = (number: number) => chunk(number * 10_000, 7_000, 90);
  const chunks = [big(0), big(1)];
  const asked = await holds(page, () => chunks, 1);
  await underWay(page);
  const box = logOf(page, "slow");
  await expect(box).toContainText("line 16999");
  for (const number of [2, 3, 4]) {
    chunks.push(big(number));
    await expect(box).toContainText(`line ${number * 10_000 + 6_999}`);
    await expect.poll(async () => (await place(box)).under).toBeLessThan(4);
  }
  // Some 30,000 lines are not so many elements.
  expect(await box.locator("*").count()).toBeLessThan(20);
  // Following: what is over the bound has gone from the top.
  await expect(box).not.toContainText("line 10000.");
  await expect(sheet(page, "slow").getByRole("button", { name: "Show earlier" })).toBeAttached();

  await box.evaluate((element) => {
    element.scrollTop = element.scrollHeight / 2;
  });
  await expect(newest(page)).toBeVisible();
  const start = () => box.evaluate((element) => element.querySelector("pre")?.textContent?.slice(0, 20));
  const from = await start();
  chunks.push(big(5), big(6), big(7));
  // What would not fit beside what is read is not taken: the window says that it is not at the newest lines.
  const later = sheet(page, "slow").getByRole("button", { name: "Show later" });
  await expect(later).toBeVisible();
  await expect(sheet(page, "slow").getByText("Later lines are not shown here.")).toBeVisible();
  const questions = asked.length;
  await page.waitForTimeout(3000);
  expect(asked.length).toBe(questions);
  expect(await start()).toBe(from);
  await expect(box).not.toContainText("line 50000.");
  await newest(page).click();
  await expect(box).toContainText("line 76999");
  await expect.poll(async () => (await place(box)).under).toBeLessThan(4);
  await expect(later).toBeHidden();
});

test("a window that Show earlier moved off the newest lines stays until its reader moves it", async ({ page }) => {
  // About 700 kB a chunk: the third is one more than the page holds.
  const big = (number: number) => chunk(number * 10_000, 7_000, 90);
  const chunks = [0, 1, 2, 3, 4].map(big);
  const asked = await holds(page, () => chunks, 1);
  await underWay(page);
  const box = logOf(page, "slow");
  await expect(box).toContainText("line 46999");
  const earlier = sheet(page, "slow").getByRole("button", { name: "Show earlier" });
  const later = sheet(page, "slow").getByRole("button", { name: "Show later" });
  for (const line of ["line 30000.", "line 20000."]) {
    await box.evaluate((element) => {
      element.scrollTop = 0;
    });
    await earlier.click();
    await expect(box).toContainText(line);
  }
  await expect(box).not.toContainText("line 40000.");
  await expect(sheet(page, "slow").getByText("Later lines are not shown here.")).toBeVisible();

  // Read down to its end: nothing jumps and nothing is asked.
  await box.evaluate((element) => {
    element.scrollTop = element.scrollHeight;
  });
  const end = (await place(box)).top;
  const questions = asked.length;
  await page.waitForTimeout(3000);
  expect(asked.length).toBe(questions);
  expect((await place(box)).top).toBe(end);
  await expect(box).not.toContainText("line 40000.");

  // The next lines come below what is read, which stays where it is.
  const last = await box.locator("pre span").last().elementHandle();
  const stood = (await last?.boundingBox())?.y ?? 0;
  await later.click();
  await expect(box).toContainText("line 46999");
  await expect(later).toBeHidden();
  await expect(box).toBeFocused();
  expect(Math.abs(((await last?.boundingBox())?.y ?? 0) - stood)).toBeLessThan(1);
  expect((await place(box)).under).toBeGreaterThan(100);
  expect(asked.slice(questions, questions + 2)).toStrictEqual(["1 from 4", "1 from 5"]);
  // At the newest again, what arrives is asked for.
  chunks.push(chunk(50_000, 3));
  await expect(box).toContainText("line 50002");
});

test("the wheel over a log that does not scroll moves the sheet", async ({ page }) => {
  await holds(page, () => ["one line\n"]);
  await trigger(page, ANY, "chain", newKey("log"), { n: 1, seconds: 0 });
  await expect(runState(page, "Succeeded")).toBeVisible({ timeout: 60_000 });
  await page.setViewportSize({ width: 1440, height: 500 });
  await page.goto(`${page.url()}?task=double`);
  const box = logOf(page, "double");
  await expect(box).toContainText("one line");
  const scrolled = () => page.evaluate(() => document.querySelector("dialog.task-sheet")?.scrollTop);
  expect(await scrolled()).toBe(0);
  await box.hover();
  await page.mouse.wheel(0, 200);
  await expect.poll(scrolled).toBeGreaterThan(0);
});

test("another attempt's log is opened at its newest lines, also from the middle of one", async ({ page }) => {
  await holds(page, (attempt) => [chunk(attempt * 1000, 200)]);
  await trigger(page, ANY, "chain", newKey("log"), { n: 1, seconds: 0 });
  await expect(runState(page, "Succeeded")).toBeVisible({ timeout: 60_000 });
  await page.goto(`${page.url()}?task=flaky`);
  await expect(logOf(page, "flaky", 2)).toContainText("line 2199");
  await logOf(page, "flaky", 2).evaluate((element) => {
    element.scrollTop = 100;
  });
  await sheet(page, "flaky").getByRole("combobox", { name: "Attempt" }).selectOption("1");
  const box = logOf(page, "flaky", 1);
  await expect(box).toContainText("line 1199");
  await expect.poll(async () => (await place(box)).under).toBeLessThan(4);
});

test("on a narrow page a log's long line is wrapped, and nothing scrolls sideways", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await holds(page, () => [`${"x".repeat(5000)}\n${chunk(0, 3)}`]);
  await trigger(page, ANY, "chain", newKey("log"), { n: 1, seconds: 0 });
  await expect(runState(page, "Succeeded")).toBeVisible({ timeout: 60_000 });
  await page.goto(`${page.url()}?task=double`);
  const box = logOf(page, "double");
  await expect(box).toContainText("line 2");
  const sideways = await page.evaluate(() =>
    [document.documentElement, ...document.querySelectorAll("dialog.task-sheet, .log, .log-text")].map(
      (element) => element.scrollWidth - element.clientWidth,
    ),
  );
  expect(sideways.map((over) => Math.max(over, 0))).toEqual([0, 0, 0, 0]);
});
