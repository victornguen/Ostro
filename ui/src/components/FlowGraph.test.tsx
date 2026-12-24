import "@testing-library/jest-dom/vitest";
import { createRootRoute, createRouter, RouterProvider } from "@tanstack/react-router";
import { act, cleanup, render, screen } from "@testing-library/react";
import { useState } from "react";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { TaskState } from "../gen/console_pb";
import { FlowGraph, type GraphTask, whatChanged } from "./FlowGraph";

const { PENDING, RUNNING, SUCCEEDED, FAILED } = TaskState;
const edges = [
  { from: "a", to: "b", orderOnly: false },
  { from: "a", to: "c", orderOnly: true },
];
type Props = { tasks: GraphTask[]; run?: string };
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
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

test("a task of a run says its state in words and leads to its row on the run's page, in graph order", async () => {
  await show(states(SUCCEEDED, RUNNING, PENDING));
  const links = screen.getAllByRole("link");
  expect(links.map((link) => link.textContent)).toStrictEqual(["a Succeeded attempt 2", "b Running ", "c Waiting "]);
  expect(links[0]).toHaveAttribute("href", "/runs/7#task-a");
});

test("without a run the plates have no state and can still be reached", async () => {
  await show({ tasks: [{ id: "a", kind: "python" }, { id: "b" }, { id: "c" }] });
  expect(screen.queryAllByRole("link")).toHaveLength(0);
  expect(screen.getByRole("group", { name: "a, python" })).toHaveAttribute("tabindex", "0");
  expect(count(".plate-band, .way-flow, .way-pulse")).toBe(0);
});

test("a long id is cut on the plate, and whole in its name and title", async () => {
  const id = "find_differences_against_the_warehouse_ledger";
  await show({ tasks: [{ id, state: PENDING }], run: "7" });
  const link = screen.getByRole("link", { name: `${id} Waiting` });
  expect(link).toHaveAttribute("title", id);
  expect(link).toHaveTextContent("…");
});

test("work flows into a running task; the first answer is still, whatever its states", async () => {
  await show(states(SUCCEEDED, RUNNING, SUCCEEDED));
  expect(count(".way-flow")).toBe(1);
  expect(count(".way-pulse, .is-changed")).toBe(0);
});

test("a task that succeeds between two answers hands over once along each line out of it", async () => {
  await show(states(RUNNING, PENDING, PENDING));
  change(states(SUCCEEDED, PENDING, PENDING));
  expect(count(".way-pulse")).toBe(2);
  expect(count(".plate.is-changed")).toBe(1);
  // The same answer again changes nothing, and when the motion is over nothing is left to be played again.
  change(states(SUCCEEDED, PENDING, PENDING));
  expect(count(".way-pulse")).toBe(2);
  await act(() => new Promise((resolve) => setTimeout(resolve, 1000)));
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
  expect(screen.getByRole("link", { name: /^b Running/ })).toHaveAttribute("href", "/runs/8#task-b");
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
