// @vitest-environment node
// The contrasts of the tokens in both themes: of text on every surface it stands on, of what carries a state, and of
// the controls. Then the tab's icon, and the rules by which the top bar cuts a long name.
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

const THEMES: [string, number][] = [
  ["light", LIGHT],
  ["dark", DARK],
];

// The pairs that miss the floor, so that a failure names them all.
const below = (floor: number, theme: number, pairs: string[][]) =>
  pairs
    .map(([one, other]) => ({ pair: `${one} on ${other}`, ratio: contrast(one, other, theme) }))
    .filter(({ ratio }) => ratio < floor)
    .map(({ pair, ratio }) => `${pair}: ${ratio.toFixed(2)}`);

test.each(THEMES)("in %s the main action and the segmented control can be seen and read", (_name, theme) => {
  const text = [
    ["action-ink", "action"],
    ["action-ink", "action-hover"],
    // The chosen chip's words, and those of the others on the track.
    ["ink", "raised"],
    ["ink-2", "track"],
  ];
  expect(below(4.5, theme, text)).toStrictEqual([]);
  // The button's fill against the page and a sheet, and a field's frame.
  const shapes = [
    ["action", "ground"],
    ["action", "sheet"],
    ["edge", "sheet"],
  ];
  expect(below(3, theme, shapes)).toStrictEqual([]);
});

test.each(THEMES)("in %s every ink can be read on every surface", (_name, theme) => {
  const surfaces = ["ground", "sheet", "layer", "track", "raised", "over", "select"];
  const inks = ["ink", "ink-2", "ink-3", "accent"];
  expect(
    below(
      4.5,
      theme,
      inks.flatMap((ink) => surfaces.map((surface) => [ink, surface])),
    ),
  ).toStrictEqual([]);
});

test.each(THEMES)(
  "in %s a state's words can be read and its shape can be seen, on its tint and off it",
  (_name, theme) => {
    const tones = ["run", "wait", "fail", "done", "off"];
    const words = tones.flatMap((tone) =>
      [`${tone}-soft`, "ground", "sheet", "layer", "select"].map((surface) => [`${tone}-ink`, surface]),
    );
    expect(below(4.5, theme, words)).toStrictEqual([]);
    const shapes = tones.flatMap((tone) => [`${tone}-soft`, "sheet", "layer"].map((surface) => [tone, surface]));
    expect(below(3, theme, shapes)).toStrictEqual([]);
  },
);

test("the dark main action has the contrasts it was chosen for", () => {
  expect(
    [contrast("action", "ground", DARK), contrast("action", "sheet", DARK), contrast("action-ink", "action", DARK)].map(
      (ratio) => ratio.toFixed(2),
    ),
  ).toStrictEqual(["3.92", "3.58", "4.81"]);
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
