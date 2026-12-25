// @vitest-environment node
// The contrasts of the tokens that carry the main action and a pressed choice, in both themes, the tab's icon, and the
// rules by which the top bar cuts a long name.
import { readFileSync } from "node:fs";
import { expect, test } from "vitest";

const file = (path: string) => readFileSync(new URL(path, import.meta.url), "utf8");
const tokens = file("./tokens.css");

const LIGHT = 0;
const DARK = 1;

function colour(name: string, theme: number): string {
  const found = tokens.match(new RegExp(`--${name}: light-dark\\((#\\w{6}), (#\\w{6})\\)`));
  if (!found) throw new Error(`no light and dark pair named ${name}`);
  return found[theme + 1];
}

// WCAG 2.2, relative luminance.
function luminance(hex: string): number {
  const [r, g, b] = [1, 3, 5].map((at) => {
    const value = Number.parseInt(hex.slice(at, at + 2), 16) / 255;
    return value <= 0.04045 ? value / 12.92 : ((value + 0.055) / 1.055) ** 2.4;
  });
  return 0.2126 * r + 0.7152 * g + 0.0722 * b;
}

function contrast(one: string, other: string, theme: number): number {
  const [dim, bright] = [luminance(colour(one, theme)), luminance(colour(other, theme))].sort((a, b) => a - b);
  return (bright + 0.05) / (dim + 0.05);
}

test.each([
  ["light", LIGHT],
  ["dark", DARK],
])("in %s the main action and the segmented control can be seen and read", (_name, theme) => {
  // The button's fill against the page and a sheet, and the pressed choice's line on its sheet.
  for (const ground of ["ground", "sheet"]) expect(contrast("action", ground, theme)).toBeGreaterThanOrEqual(3);
  expect(contrast("ink", "sheet", theme)).toBeGreaterThanOrEqual(4.5);
  expect(contrast("ink-2", "ground", theme)).toBeGreaterThanOrEqual(4.5);
  for (const fill of ["action", "action-hover"])
    expect(contrast("action-ink", fill, theme)).toBeGreaterThanOrEqual(4.5);
});

test("the dark main action has the contrasts it was chosen for", () => {
  expect(
    [contrast("action", "ground", DARK), contrast("action", "sheet", DARK), contrast("action-ink", "action", DARK)].map(
      (ratio) => ratio.toFixed(2),
    ),
  ).toStrictEqual(["12.76", "11.82", "10.04"]);
});

test("the page links its own icon, drawn in the shell's blue", () => {
  expect(file("../../index.html")).toContain('<link rel="icon" type="image/svg+xml" href="/icon.svg" />');
  const shell = tokens.match(/--shell: (#\w{6});/)?.[1];
  expect(file("../../public/icon.svg")).toContain(`stroke="${shell}"`);
});

// The tests have no layout: this holds the rules that do the cutting. What they give was measured in a browser.
test("on one line the bar cuts the leader's name, and never its epoch", () => {
  const shell = file("./shell.css");
  const rule = (selector: string) => shell.split(`\n    ${selector} {`)[1]?.split("}")[0] ?? "";
  expect(rule(".cluster .leader b")).toContain("text-overflow: ellipsis");
  expect(rule(".cluster .leader")).not.toContain("overflow");
  expect(rule(".cluster .leader .epoch")).toContain("flex: none");
});
