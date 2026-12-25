import { expect, test } from "vitest";
import { layout } from "./layout";
import { sheetHeight } from "./shape";

const edge = (from: string, to: string) => ({ from, to, orderOnly: false });
const chain = (ids: string[]) => ids.slice(1).map((id, index) => edge(ids[index], id));
const fan = (count: number) => Array.from({ length: count }, (_, index) => `f${index}`);

test.each([
  ["no task", [], []],
  ["a chain with a line that skips a task", ["a", "b", "c"], [...chain(["a", "b", "c"]), edge("a", "c")]],
  ["two into one into a chain", ["a", "b", "c", "d"], [edge("a", "c"), edge("b", "c"), edge("c", "d")]],
  ["three side by side", ["a", ...fan(3)], fan(3).map((id) => edge("a", id))],
  ["a wide fan", ["a", ...fan(18)], fan(18).map((id) => edge("a", id))],
  [
    "one that feeds in late",
    ["a", "b", "c", "d", "e", "f"],
    [...chain(["a", "b", "c", "e"]), edge("b", "d"), edge("d", "e"), edge("f", "e")],
  ],
  ["listed against their order", ["c", "b", "a", "x", "y"], [...chain(["a", "b", "c"]), edge("x", "y")]],
])("the sheet has the height of the laid out graph before it is laid out: %s", (_name, ids, edges) => {
  for (const most of [320, 560]) {
    const laidOut = Math.min(most, Math.max(180, layout(ids, edges).height + 72));
    expect(sheetHeight(ids, edges, most)).toBe(laidOut);
  }
});
