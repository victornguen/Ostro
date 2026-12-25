import { expect, test } from "vitest";
import { layout, middle, opening, outOfSight, PLATE, turned } from "./layout";

const edge = (from: string, to: string, orderOnly = false) => ({ from, to, orderOnly });
const ids = ["double", "flaky", "slow", "total"];
const edges = [edge("double", "flaky"), edge("flaky", "slow"), edge("double", "total"), edge("slow", "total")];

test("the same graph is always laid out the same", () => {
  expect(layout(ids, edges)).toStrictEqual(layout([...ids], [...edges]));
});

test("tasks go from left to right along their edges, and are listed in that order", () => {
  const { nodes } = layout(["total", "slow", "flaky", "double"], edges);
  expect(nodes.map(({ id }) => id)).toStrictEqual(ids);
  for (let next = 1; next < nodes.length; next++)
    expect(nodes[next].x).toBeGreaterThan(nodes[next - 1].x + PLATE.width);
});

test("an edge that skips tasks passes beside them, not under them", () => {
  const { nodes, edges: drawn } = layout(ids, edges);
  const long = drawn.find(({ from, to }) => from === "double" && to === "total");
  const passed = nodes.filter(({ id }) => id === "flaky" || id === "slow");
  // Where the line is level: it ends at a plate's right side, at a height outside the plate.
  const levels = [...(long?.path.matchAll(/ L(\S+) (\S+)/g) ?? [])].map(([, x, y]) => [Number(x), Number(y)]);
  expect(levels).toHaveLength(passed.length);
  for (const [index, { x, y }] of passed.entries()) {
    expect(levels[index][0]).toBe(x + PLATE.width);
    expect(levels[index][1] < y || levels[index][1] > y + PLATE.height).toBe(true);
  }
});

// Ten tasks in a chain, the first of which also feeds all the others, and four of which each feeds all the later ones.
const ten = Array.from({ length: 10 }, (_, index) => `t${index}`);
const skipping = [...ten.slice(1).map((to, i) => edge(ten[i], to)), ...ten.slice(2).map((to) => edge("t0", to))];
const four = ten.slice(0, 4);
const allPairs = four.flatMap((from, i) => four.slice(i + 1).map((to) => edge(from, to)));

// Lines that skip tasks pass beside the plates: in the first graph below the last of them, in the second above the first.
test.each([
  ["below", ten, skipping],
  ["above", four, allPairs],
])("the drawing's size takes in a line that passes %s the plates", (_name, tasks, links) => {
  const { nodes, edges: drawn, height } = layout(tasks, links);
  // Every number of a path comes in pairs, across and down.
  const downs = drawn.flatMap(({ path }) => [...path.matchAll(/(\S+) (\S+?)(?= |$)/g)].map(([, , y]) => Number(y)));
  expect(Math.min(...downs, ...nodes.map(({ y }) => y))).toBeGreaterThanOrEqual(0);
  expect(Math.max(...downs, ...nodes.map(({ y }) => y + PLATE.height))).toBeLessThanOrEqual(height);
});

test("two edges between the same tasks are one, and an edge to an unknown task is none", () => {
  const { edges: drawn } = layout(["a", "b"], [edge("a", "b", true), edge("a", "b"), edge("a", "c")]);
  expect(drawn).toHaveLength(1);
  expect(drawn[0]).toMatchObject({ from: "a", to: "b", orderOnly: false });
  expect(layout([], [])).toMatchObject({ nodes: [], edges: [] });
});

test("a graph too wide to be read whole opens at the task that matters, at a size that can be read", () => {
  const names = Array.from({ length: 9 }, (_, place) => `t${place}`);
  const placed = layout(
    names,
    names.slice(1).map((to, place) => edge(names[place], to)),
  );
  const sheet = { width: 360, height: 180 };
  const whole = { x: 1, y: 2, zoom: 0.15 };
  const open = (isOpen: (id: string) => boolean) => opening(placed, sheet, whole, isOpen);
  const seen = (id: string, { x, zoom }: { x: number; zoom: number }) => {
    const left = (placed.nodes.find((node) => node.id === id)?.x ?? 0) * zoom + x;
    return left >= 0 && left + PLATE.width * zoom <= sheet.width;
  };
  const isLate = (id: string) => id > "t3";
  expect(open(isLate).zoom).toBeGreaterThanOrEqual(0.85);
  expect(seen("t4", open(isLate))).toBe(true);
  expect(seen("t0", open(isLate))).toBe(false);
  // Everything is over: from the roots. At the last task the drawing ends at the sheet's edge, not in its middle.
  expect(
    seen(
      "t0",
      open(() => false),
    ),
  ).toBe(true);
  const last = open((id) => id === "t8");
  expect(last.x + placed.width * last.zoom).toBeCloseTo(sheet.width - 14);
  // One that can be read whole is shown whole.
  expect(opening(placed, sheet, { ...whole, zoom: 0.95 }, isLate)).toStrictEqual({ ...whole, zoom: 0.95 });
});

test("a long name is cut in the middle", () => {
  expect(middle("extract_orders")).toBe("extract_orders");
  const cut = middle("load_customer_addresses_from_warehouse_eu");
  expect(cut).toMatch(/^load_cust.*….*house_eu$/);
  expect(cut.length).toBeLessThanOrEqual(26);
});

const chain = () => {
  const names = Array.from({ length: 9 }, (_, place) => `t${place}`);
  return layout(
    names,
    names.slice(1).map((to, place) => edge(names[place], to)),
  );
};

test("a run's named task is where the drawing opens, also where nothing is open", () => {
  const placed = chain();
  const sheet = { width: 360, height: 180 };
  const whole = { x: 1, y: 2, zoom: 0.15 };
  const { x, zoom } = opening(placed, sheet, whole, () => false, "t6");
  const left = (placed.nodes.find(({ id }) => id === "t6")?.x ?? 0) * zoom + x;
  // Far enough in that the tag at the sheet's edge does not cover its name.
  expect(left).toBeGreaterThanOrEqual(80);
  expect(left + PLATE.width * zoom).toBeLessThanOrEqual(sheet.width);
  // A name that is no task of the drawing opens it as without one.
  expect(opening(placed, sheet, whole, () => false, "gone")).toStrictEqual(opening(placed, sheet, whole, () => false));
});

test("plates out of sight are counted at each side, and a press turns the view by one screen", () => {
  const placed = chain();
  const view = { x: -700, y: 0, zoom: 1 };
  // Plates are 212 wide and stand 276 apart: three lie left of a sheet of 500, one within it and five right of it.
  expect(outOfSight(placed.nodes, view, 500)).toStrictEqual([3, 5]);
  expect(outOfSight(placed.nodes, { x: 0, y: 0, zoom: 0.1 }, 500)).toStrictEqual([0, 0]);
  expect(turned(placed, view, 500, -1)).toStrictEqual({ ...view, x: -200 });
  expect(turned(placed, view, 500, 1)).toStrictEqual({ ...view, x: -1200 });
  // Not past the drawing's edge.
  expect(turned(placed, { ...view, x: -100 }, 500, -1).x).toBe(14);
  expect(turned(placed, { ...view, x: -1900 }, 500, 1).x).toBe(500 - placed.width - 14);
});
