import { expect, type Page } from "@playwright/test";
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

// Gives this text for any source from now on: the stack holds none that is long. One frame of gRPC-web with the text as
// the message's first field, and the trailers.
function sends(page: Page, text: string) {
  const bytes = Buffer.from(text);
  const length = [];
  for (let rest = bytes.length; ; rest >>= 7) {
    length.push(rest < 128 ? rest : (rest & 127) | 128);
    if (rest < 128) break;
  }
  const frame = (flags: number, body: Buffer) => {
    const head = Buffer.alloc(5, flags);
    head.writeUInt32BE(body.length, 1);
    return Buffer.concat([head, body]);
  };
  const body = Buffer.concat([
    frame(0, Buffer.concat([Buffer.from([0x0a, ...length]), bytes])),
    frame(0x80, Buffer.from("grpc-status: 0\r\n")),
  ]);
  return page.route(/\.Console\/GetSource$/, (route) =>
    route.fulfill({ status: 200, contentType: "application/grpc-web+proto", body }),
  );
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

test("on a narrow page a long line of source scrolls in its box and the sheet does not", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto(`${ANY}/flows/orders?task=extract_orders`);
  const box = source(page, "extract_orders");
  await expect(box).toContainText("def extract_orders");
  const [wide, room] = await box.evaluate((element) => [element.scrollWidth, element.clientWidth]);
  expect(wide).toBeGreaterThan(room);
  const open = sheet(page, "extract_orders");
  expect(await open.evaluate((element) => [element.clientWidth, element.scrollWidth])).toEqual([390, 390]);
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(390);
});

test("on a narrow page the tag that counts the plates out of sight lies on no row of a plate", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto(`${ANY}/flows/chain`);
  const tag = await page.getByRole("button", { name: /more to the right$/ }).boundingBox();
  const rows = await page.locator(".plate-row").evaluateAll((all) => all.map((row) => row.getBoundingClientRect()));
  expect(rows.length).toBeGreaterThan(0);
  const { y, height } = tag ?? { y: 0, height: 0 };
  // One beside the tag would be past the page's edge.
  expect(rows.filter(({ top, bottom, left }) => left < 390 && top < y + height && bottom > y)).toHaveLength(0);
});

test("on a narrow page the sheet has the whole width and nothing scrolls sideways", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto(`${ANY}/flows/chain?task=double`);
  const open = sheet(page, "double");
  await expect(open).toBeVisible();
  expect(await open.evaluate((element) => [element.clientWidth, element.scrollWidth])).toEqual([390, 390]);
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(390);
});
