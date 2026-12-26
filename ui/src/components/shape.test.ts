import { expect, test } from "vitest";
import type { Logic } from "../api/task";
import { layout } from "./layout";
import { lines, listed, sheetDrawn, sheetHeight, toDraw } from "./shape";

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
  const drawn = toDraw(
    ids.map((id) => ({ id })),
    edges,
  );
  for (const most of [320, 560]) {
    const laidOut = Math.min(most, Math.max(180, layout(drawn).height + 72));
    expect(sheetHeight(drawn, most)).toBe(laidOut);
  }
});

const logic = (inputs: number, readsParams = false, more = 0): Logic => ({
  inputs: Array.from({ length: inputs }, (_, index) => ({ name: `i${index}`, source: "from x" })),
  ...{ more, moreFrom: "", returns: "whole number", readsParams },
});
const params = (count: number) => Array.from({ length: count }, (_, index) => ({ name: `p${index}`, words: "text" }));

const reading = (count: number) => fan(count).map((id) => ({ id, logic: logic(1, true) }));

test.each<[string, ...Parameters<typeof toDraw>]>([
  ["one task lower than its parameters", [{ id: "a", logic: logic(3, true, 3) }], [], params(6)],
  [
    "two in a row",
    [
      { id: "a", logic: logic(2, true) },
      { id: "b", logic: logic(1) },
    ],
    [edge("a", "b")],
    params(2),
  ],
  [
    "a fan of plates of several heights",
    [{ id: "a", logic: logic(1, true) }, ...fan(3).map((id, index) => ({ id, logic: logic(index) }))],
    fan(3).map((id) => edge("a", id)),
    params(1),
  ],
  ["four in a row that all read a parameter", reading(4), chain(fan(4)), params(1)],
  ["six in a row that all read a parameter", reading(6), chain(fan(6)), params(1)],
  ["eight in a row that all read a parameter", reading(8), chain(fan(8)), params(1)],
  [
    "the only reader stands late, just before the one that waits for it",
    [...fan(3).map((id) => ({ id, logic: logic(1) })), { id: "late", logic: logic(3, true) }],
    [...chain(fan(3)), edge("late", "f2")],
    params(1),
  ],
  ["more parameters than the plate lists", reading(1), [], params(40)],
])("nor does it move for what the plates say: %s", (_name, tasks, links, given) => {
  const drawn = toDraw(tasks, links, given);
  const laidOut = layout(drawn);
  expect(sheetHeight(drawn, 560)).toBe(Math.min(560, Math.max(180, laidOut.height + 72)));
  // The legend goes by the lines, and it too is there before the layout.
  expect(new Set(lines(drawn.ids, drawn.links).map(({ from, to }) => `${from} ${to}`))).toStrictEqual(
    new Set(laidOut.edges.map(({ from, to }) => `${from} ${to}`)),
  );
});

test("the plate of the parameters lists the first six and says how many more there are", () => {
  expect(listed(params(6))).toStrictEqual({ shown: params(6), more: 0 });
  expect(listed(params(9))).toStrictEqual({ shown: params(6), more: 3 });
  // Then it is no higher than the highest plate of a task.
  expect(toDraw(reading(1), [], params(40)).heights[0]).toBe(36 + 13 + 7 * 18);
});

test("a drawn sheet keeps the height held for it while the drawing has room there, and else takes its own", () => {
  const one = toDraw([{ id: "a", logic: logic(3) }], []);
  // The plate is 158 high, so 230 is held.
  expect([158, 198, 199, 600].map((drawing) => sheetDrawn(one, drawing, 560))).toStrictEqual([230, 230, 271, 560]);
});
