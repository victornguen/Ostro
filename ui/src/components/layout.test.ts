import { expect, test } from "vitest";
import { layout, middle, PLATE } from "./layout";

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

test("two edges between the same tasks are one, and an edge to an unknown task is none", () => {
  const { edges: drawn } = layout(["a", "b"], [edge("a", "b", true), edge("a", "b"), edge("a", "c")]);
  expect(drawn).toHaveLength(1);
  expect(drawn[0]).toMatchObject({ from: "a", to: "b", orderOnly: false });
  expect(layout([], [])).toMatchObject({ nodes: [], edges: [] });
});

test("a long name is cut in the middle", () => {
  expect(middle("extract_orders")).toBe("extract_orders");
  const cut = middle("load_customer_addresses_from_warehouse_eu");
  expect(cut).toMatch(/^load_cust.*….*house_eu$/);
  expect(cut.length).toBeLessThanOrEqual(26);
});
