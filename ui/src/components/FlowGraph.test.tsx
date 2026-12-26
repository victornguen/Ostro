import "@testing-library/jest-dom/vitest";
import { createRootRoute, createRouter, RouterProvider } from "@tanstack/react-router";
import { act, cleanup, fireEvent, render, screen } from "@testing-library/react";
import { useState } from "react";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { changeSettings } from "../api/settings";
import { TaskState } from "../gen/console_pb";
import { FlowGraph, type GraphTask, whatChanged } from "./FlowGraph";

const { PENDING, RUNNING, SUCCEEDED, FAILED } = TaskState;
const edges = [
  { from: "a", to: "b", orderOnly: false },
  { from: "a", to: "c", orderOnly: true },
];
type Props = {
  tasks: GraphTask[];
  edges?: typeof edges;
  run?: string;
  answeredAt?: number;
  frozen?: boolean;
  most?: number;
  named?: string;
  params?: { name: string; words: string }[];
  leadsTo?: string;
};
const states = (a: TaskState, b: TaskState, c: TaskState, run = "7"): Props => ({
  tasks: [
    { id: "c", state: c, attempt: 0 },
    { id: "b", state: b, attempt: 0 },
    { id: "a", state: a, attempt: 2 },
  ],
  run,
});

let first: Props;
let change: (props: Props) => void;
function App() {
  const [props, setProps] = useState(first);
  change = (next) => act(() => setProps(next));
  return <FlowGraph edges={edges} {...props} />;
}
async function show(props: Props) {
  first = props;
  const router = createRouter({ routeTree: createRootRoute({ component: App }) });
  render(<RouterProvider router={router as never} />);
  await screen.findByRole("application");
}
// In the drawing, not in its legend.
const count = (selector: string) => screen.getByRole("application").querySelectorAll(`:is(${selector})`).length;

beforeEach(() => {
  vi.stubGlobal(
    "ResizeObserver",
    class {
      observe() {}
      unobserve() {}
      disconnect() {}
    },
  );
  vi.stubGlobal("scrollTo", () => {});
});
afterEach(() => {
  cleanup();
  changeSettings({ motion: "full" });
  vi.useRealTimers();
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

test("a task of a run says its state in words and opens its sheet, in graph order", async () => {
  await show(states(SUCCEEDED, RUNNING, PENDING));
  const links = screen.getAllByRole("link");
  expect(links.map((link) => link.textContent)).toStrictEqual(["a Succeeded attempt 2", "b Running ", "c Waiting "]);
  expect(links[0]).toHaveAttribute("href", "/?task=a");
});

test("without a run the plates have no state and can still be reached", async () => {
  await show({ tasks: [{ id: "a", kind: "python" }, { id: "b" }, { id: "c" }] });
  expect(screen.getByRole("link", { name: "a python" })).toHaveAttribute("href", "/?task=a");
  expect(count(".plate-band, .way-flow, .way-pulse")).toBe(0);
});

test("a long id is cut on the plate, and whole in its name and title", async () => {
  const id = "find_differences_against_the_warehouse_ledger";
  await show({ tasks: [{ id, state: PENDING }], run: "7" });
  const link = screen.getByRole("link", { name: `${id} Waiting` });
  expect(link).toHaveAttribute("title", id);
  expect(link).toHaveTextContent("…");
});

const logic = (inputs: [string, string][], returns: string, more = 0, moreFrom = "") => ({
  inputs: inputs.map(([name, source]) => ({ name, source })),
  ...{ more, moreFrom, returns, readsParams: inputs.some(([, source]) => source.startsWith("from parameter")) },
});

test("a plate says what goes into its task and what it returns, and the parameters have one of their own", async () => {
  await show({
    tasks: [
      { id: "a", kind: "python", logic: logic([["n", "from parameter n"]], "whole number") },
      { id: "b", kind: "python", logic: logic([["x", "from a"]], "date", 2) },
      { id: "c", state: RUNNING, logic: logic([["x", "from a"]], "nothing", 1, "from parameter day") },
    ],
    params: [{ name: "n", words: "whole number" }],
  });
  expect(screen.getAllByRole("link").map((link) => link.textContent)).toStrictEqual([
    "a python n from parameter n returns whole number",
    "b python x from a2 more returns date",
    "c Running x from a1 more from parameter day returns nothing",
  ]);
  expect(screen.getByRole("group", { name: "Parameters" })).toHaveTextContent("Parametersn whole number");
  // Its line is of a kind of its own, also in the legend.
  expect(count(".is-param")).toBe(1);
  expect(legend()).toContain("Gives a parameter");
  // The same tasks without a word of what they take: a run's page.
  cleanup();
  await show(states(RUNNING, PENDING, PENDING));
  expect(screen.queryByRole("group", { name: "Parameters" })).toBeNull();
  expect(count(".plate-part")).toBe(0);
});

test("a plate may lead to the page of the run that it is of", async () => {
  await show({ ...states(RUNNING, PENDING, PENDING), leadsTo: "7" });
  expect(screen.getByRole("link", { name: /^a / })).toHaveAttribute("href", "/runs/7?task=a");
});

test("no work flows out of the parameters, and the view opens on the task under way and not on them", async () => {
  giveSize(300, 200);
  await show({
    tasks: [
      { id: "a", state: SUCCEEDED, logic: logic([["n", "from parameter n"]], "whole number") },
      { id: "b", state: RUNNING, logic: logic([["n", "from parameter n"]], "whole number") },
    ],
    params: [{ name: "n", words: "whole number" }],
    edges: [{ from: "a", to: "b", orderOnly: false }],
  });
  expect(count(".way-flow")).toBe(1);
  const [params, , running] = sides();
  expect(params[1]).toBeLessThan(0);
  expect(running[0]).toBeGreaterThanOrEqual(0);
});

test("work flows into a running task; the first answer is still, whatever its states", async () => {
  await show(states(SUCCEEDED, RUNNING, SUCCEEDED));
  expect(count(".way-flow")).toBe(1);
  expect(count(".way-pulse, .is-changed")).toBe(0);
});

test("a task that succeeds between two answers hands over once along each line out of it", async () => {
  await show(states(RUNNING, PENDING, PENDING));
  vi.useFakeTimers();
  change(states(SUCCEEDED, PENDING, PENDING));
  expect(count(".way-pulse")).toBe(2);
  expect(count(".plate.is-changed")).toBe(1);
  // The same answer again changes nothing, and when the motion is over nothing is left to be played again.
  change(states(SUCCEEDED, PENDING, PENDING));
  expect(count(".way-pulse")).toBe(2);
  act(() => void vi.advanceTimersByTime(1000));
  expect(count(".way-pulse, .is-changed")).toBe(0);
});

test("a task that fails settles without a pulse and its lines go quiet", async () => {
  await show(states(RUNNING, PENDING, PENDING));
  change(states(FAILED, PENDING, PENDING));
  expect(count(".way-pulse")).toBe(0);
  expect(count(".is-quiet")).toBe(2);
});

test("choosing another run is not a change of its tasks", async () => {
  await show(states(RUNNING, PENDING, PENDING));
  change(states(SUCCEEDED, RUNNING, RUNNING, "8"));
  expect(screen.getByRole("link", { name: /^b Running/ })).toHaveAttribute("href", "/?task=b");
  expect(count(".way-pulse, .is-changed")).toBe(0);
  const run = { run: "7", states: { a: "Running" }, shape: "1" };
  expect(whatChanged(run, { run: "7", states: { a: "Failed", b: "Running" }, shape: "2" })).toStrictEqual({
    changed: ["a"],
    moved: true,
  });
  expect(whatChanged(run, { ...run, run: "8", states: { a: "Failed" } })).toStrictEqual({ changed: [], moved: false });
});

test("nothing plays while the tab is hidden", async () => {
  await show(states(SUCCEEDED, RUNNING, PENDING));
  const graph = screen.getByRole("application");
  expect(graph).not.toHaveClass("is-hidden");
  vi.spyOn(document, "hidden", "get").mockReturnValue(true);
  act(() => void document.dispatchEvent(new Event("visibilitychange")));
  expect(graph).toHaveClass("is-hidden");
});

// jsdom has no layout: the sheet's size is given, and the rest follows from it.
function giveSize(width: number, height: number) {
  vi.spyOn(HTMLElement.prototype, "offsetWidth", "get").mockReturnValue(width);
  vi.spyOn(HTMLElement.prototype, "offsetHeight", "get").mockReturnValue(height);
  vi.spyOn(Element.prototype, "clientWidth", "get").mockReturnValue(width);
  vi.spyOn(Element.prototype, "clientHeight", "get").mockReturnValue(height);
}
const numbers = (element: Element | null) =>
  ((element as HTMLElement | null)?.style.transform.match(/-?[\d.]+/g) ?? []).map(Number);
const view = () => numbers(screen.getByRole("application").querySelector(".react-flow__viewport"));
// Each plate's left and right side on the sheet.
const sides = () =>
  [...screen.getByRole("application").querySelectorAll(".react-flow__node")].map((node) => {
    const [x, , zoom] = view();
    const left = numbers(node)[0] * zoom + x;
    return [left, left + 212 * zoom];
  });

test("every line is drawn between two plates that have a place for it", async () => {
  await show(states(SUCCEEDED, RUNNING, PENDING));
  expect(count(".way")).toBe(2);
  // Without these a browser, which measures them, draws no line at all.
  expect(count(".react-flow__node .react-flow__handle.source")).toBe(3);
  expect(count(".react-flow__node .react-flow__handle.target")).toBe(3);
});

test("another run's layout is shown whole, its new tasks too", async () => {
  giveSize(1400, 300);
  await show(states(SUCCEEDED, RUNNING, PENDING));
  const ids = ["a", "b", "c", "d"];
  change({
    tasks: ids.map((id) => ({ id, state: PENDING })),
    edges: ids.slice(1).map((to, place) => ({ from: ids[place], to, orderOnly: false })),
    run: "8",
  });
  await vi.waitFor(() => {
    expect(sides()).toHaveLength(4);
    for (const [left, right] of sides()) {
      expect(left).toBeGreaterThanOrEqual(0);
      expect(right).toBeLessThanOrEqual(1400);
    }
  });
});

test("the keys move the graph, zoom it and fit it", async () => {
  giveSize(300, 200);
  changeSettings({ motion: "simple" }); // Without the glide each key's effect is there at once.
  await show(states(SUCCEEDED, RUNNING, PENDING));
  const graph = screen.getByRole("application");
  const press = async (key: string) => {
    const before = view();
    fireEvent.keyDown(graph, { key });
    await vi.waitFor(() => expect(view()).not.toStrictEqual(before));
    return view().map((value, place) => value - before[place]);
  };
  // Too wide to be read whole: it opens at the task under way, which is not the first.
  const opened = view();
  expect(opened[2]).toBeGreaterThanOrEqual(0.85);
  expect(sides()[0][1]).toBeLessThan(sides()[1][0]);
  expect(sides()[1][0]).toBeGreaterThanOrEqual(0);
  expect(await press("ArrowRight")).toStrictEqual([-80, 0, 0]);
  expect(await press("ArrowLeft")).toStrictEqual([80, 0, 0]);
  expect(await press("ArrowDown")).toStrictEqual([0, -60, 0]);
  expect(await press("ArrowUp")).toStrictEqual([0, 60, 0]);
  expect((await press("+"))[2]).toBeGreaterThan(0);
  expect((await press("-"))[2]).toBeLessThan(0);
  await press("0");
  await vi.waitFor(() => {
    for (const [left, right] of sides()) {
      expect(left).toBeGreaterThanOrEqual(0);
      expect(right).toBeLessThanOrEqual(300);
    }
  });
});

describe("what happened unseen is not played", () => {
  const MINUTE = 60_000;
  const at = (answeredAt: number, a: TaskState, run = "7") => ({ ...states(a, PENDING, PENDING, run), answeredAt });
  let shownAt: number;
  beforeEach(() => {
    shownAt = Date.now();
  });
  function hide(hidden: boolean) {
    vi.spyOn(document, "hidden", "get").mockReturnValue(hidden);
    act(() => void document.dispatchEvent(new Event("visibilitychange")));
  }

  test("a kept answer drawn on return is not what changes are told from", async () => {
    await show(at(shownAt - MINUTE, RUNNING));
    change(at(shownAt + MINUTE, SUCCEEDED));
    expect(count(".plate[data-look=done]")).toBe(1);
    expect(count(".way-pulse, .is-changed")).toBe(0);
    // From here on every answer is seen.
    change(at(shownAt + 2 * MINUTE, FAILED));
    expect(count(".plate.is-changed")).toBe(1);
  });

  test("nor is the last answer before the tab was hidden", async () => {
    await show(at(shownAt - 1, PENDING));
    change(at(shownAt + 1000, RUNNING));
    vi.useFakeTimers({ now: shownAt + MINUTE, toFake: ["Date"] });
    hide(true);
    // One that was under way arrives after all.
    change(at(shownAt + MINUTE, SUCCEEDED));
    expect(count(".way-pulse, .is-changed")).toBe(0);
    hide(false);
    change(at(shownAt + 2 * MINUTE, RUNNING));
    expect(count(".way-pulse, .is-changed")).toBe(0);
    change(at(shownAt + 3 * MINUTE, SUCCEEDED));
    expect(count(".way-pulse")).toBe(2);
  });

  test("nor is what changed while the states could not be refreshed, and the view stays where it was moved", async () => {
    giveSize(300, 200);
    changeSettings({ motion: "simple" });
    await show(at(shownAt - 1, RUNNING));
    change(at(shownAt + 1000, RUNNING));
    const graph = screen.getByRole("application");
    fireEvent.keyDown(graph, { key: "ArrowLeft" });
    fireEvent.keyDown(graph, { key: "+" });
    const moved = view();
    const frozen = { ...at(shownAt + 1000, RUNNING), frozen: true };
    change(frozen);
    expect(graph.closest(".is-frozen")).not.toBeNull();
    expect(count(".plate[data-look=run]")).toBe(1);
    expect(view()).toStrictEqual(moved);
    change(at(shownAt + 2000, SUCCEEDED));
    expect(graph.closest(".is-frozen")).toBeNull();
    expect(count(".plate[data-look=done]")).toBe(1);
    expect(count(".way-pulse, .is-changed")).toBe(0);
    expect(view()).toStrictEqual(moved);
    change(at(shownAt + 3000, FAILED));
    expect(count(".plate.is-changed")).toBe(1);
  });

  test("nor is what was kept of a run that is chosen again", async () => {
    await show(at(shownAt - 1, RUNNING));
    change(at(shownAt + 1000, RUNNING));
    change(at(shownAt + MINUTE, RUNNING, "8"));
    change(at(shownAt + 1000, RUNNING));
    change(at(shownAt + 2 * MINUTE, SUCCEEDED));
    expect(count(".way-pulse, .is-changed")).toBe(0);
  });
});

const legend = () => [...document.querySelectorAll(".graph-legend span")].map((entry) => entry.textContent);

test("the legend lists only the kinds of line that are drawn", async () => {
  await show(states(SUCCEEDED, RUNNING, PENDING));
  expect(legend()).toStrictEqual([
    "Passes a value",
    "Order only",
    "Work flows into a running task",
    "From a task that succeeded",
  ]);
  cleanup();
  await show({ tasks: [{ id: "a" }, { id: "b" }], edges: [{ from: "a", to: "b", orderOnly: false }] });
  expect(legend()).toStrictEqual(["Passes a value"]);
});

const long = Array.from({ length: 8 }, (_, index) => `t${index}`);
const chain = {
  tasks: long.map((id) => ({ id })),
  edges: long.slice(1).map((to, i) => ({ from: long[i], to, orderOnly: false })),
};
const more = (side: "left" | "right") => screen.queryByRole("button", { name: new RegExp(`more to the ${side}$`) });

test("a graph wider than its sheet says how many plates are at either side, and a press moves there", async () => {
  changeSettings({ motion: "simple" });
  await show(chain);
  await vi.waitFor(() => expect(more("right")).toHaveTextContent(/^\d more/));
  expect(more("left")).toBeNull();
  const count = () => Number.parseInt(more("right")?.textContent ?? "0", 10);
  const before = count();
  fireEvent.click(more("right") as HTMLElement);
  await vi.waitFor(() => expect(more("left")).not.toBeNull());
  expect(count()).toBeLessThan(before);
});

test("the last press on a tag leaves the focus on the graph", async () => {
  changeSettings({ motion: "simple" });
  await show(chain);
  for (const side of ["right", "left"] as const) {
    await vi.waitFor(() => expect(more(side)).not.toBeNull());
    const tag = more(side) as HTMLElement;
    act(() => tag.focus());
    for (let press = 0; press < long.length && more(side); press++) fireEvent.click(tag);
    expect(more(side)).toBeNull();
    expect(screen.getByRole("application")).toHaveFocus();
  }
});

test("the graph opens on the task that the page is about", async () => {
  await show({ ...chain, named: "t6" });
  await vi.waitFor(() => expect(more("left")).toHaveTextContent("6 more"));
});

test("a page may keep the graph lower than the library's page does", async () => {
  const fan = {
    tasks: long.map((id) => ({ id })),
    edges: long.slice(1).map((to) => ({ from: "t0", to, orderOnly: false })),
  };
  await show({ ...fan, most: 320 });
  expect((screen.getByRole("application").parentElement as HTMLElement).style.height).toBe("320px");
});

const link = (from: string, to: string) => ({ from, to, orderOnly: false });
const sheetOfDrawing = () => (screen.getByRole("application").parentElement as HTMLElement).style.height;

// Ten tasks in a chain, the first of which feeds every later one too: the lines that pass a column take room of their own.
test("the sheet of a graph with passing lines is as tall as its drawing needs, up to the page's limit", async () => {
  const ids = Array.from({ length: 10 }, (_, index) => `t${index}`);
  const skipping = {
    tasks: ids.map((id) => ({ id })),
    edges: [...ids.slice(1).map((to, i) => link(ids[i], to)), ...ids.slice(2).map((to) => link("t0", to))],
  };
  await show(skipping);
  // The plates take 268px and the lowest passing line goes on to 327px; the sheet has 72px around the drawing.
  expect(sheetOfDrawing()).toBe("403px");
  cleanup();
  await show({ ...skipping, most: 320 });
  expect(sheetOfDrawing()).toBe("320px");
});

// The placeholder stands only until the library is here, so each case takes the module afresh.
test.each([
  ["a plain chain", chain],
  [
    "a plain fan-out",
    { tasks: ["a", "b", "c", "d"].map((id) => ({ id })), edges: ["b", "c", "d"].map((to) => link("a", to)) },
  ],
  [
    "plates that say what goes in and out, and the parameters",
    {
      tasks: [
        { id: "a", logic: logic([["n", "from parameter n"]], "whole number") },
        { id: "b", logic: logic([["x", "from a"]], "date", 3) },
      ],
      edges: [link("a", "b")],
      params: ["n", "m", "k", "l"].map((name) => ({ name, words: "text" })),
    },
  ],
  [
    "eight in a row that all read one parameter",
    {
      tasks: long.map((id) => ({ id, logic: logic([["n", "from parameter n"]], "whole number") })),
      edges: chain.edges,
      params: [{ name: "n", words: "whole number" }],
    },
  ],
  [
    // Its line from the first to the last passes two columns, which moves the plates in them.
    "the demo flow `chain`",
    {
      tasks: [
        { id: "double", logic: logic([["n", "from parameter n"]], "whole number") },
        { id: "flaky", logic: logic([["n", "from double"]], "whole number") },
        {
          id: "slow",
          logic: logic(
            [
              ["n", "from flaky"],
              ["seconds", "from parameter seconds"],
            ],
            "whole number",
          ),
        },
        {
          id: "total",
          logic: logic(
            [
              ["a", "from double"],
              ["b", "from slow"],
            ],
            "whole number",
          ),
        },
      ],
      edges: [link("double", "flaky"), link("flaky", "slow"), link("double", "total"), link("slow", "total")],
      params: ["n", "seconds"].map((name) => ({ name, words: "whole number" })),
    },
  ],
])("the placeholder is as high as the sheet then drawn: %s", async (_name, graph) => {
  vi.resetModules();
  const { LazyGraph } = await import("./LazyGraph");
  const router = createRouter({ routeTree: createRootRoute({ component: () => <LazyGraph {...graph} /> }) });
  render(<RouterProvider router={router as never} />);
  const reserved = (await screen.findByText("Drawing the graph.")).style.height;
  await screen.findByRole("application", {}, { timeout: 5000 });
  expect(sheetOfDrawing()).toBe(reserved);
});
