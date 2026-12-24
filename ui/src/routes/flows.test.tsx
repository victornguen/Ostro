import "@testing-library/jest-dom/vitest";
import { create, type MessageInitShape } from "@bufbuild/protobuf";
import { Code, ConnectError } from "@connectrpc/connect";
import { QueryClientProvider } from "@tanstack/react-query";
import { RouterProvider } from "@tanstack/react-router";
import { act, cleanup, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import * as client from "../api/client";
import { noteAnswer } from "../api/clock";
import { changeSettings } from "../api/settings";
import {
  FlowPageSchema,
  HeadSchema,
  OverviewSchema,
  RunPageSchema,
  RunState,
  TaskState,
  TriggerReplySchema,
} from "../gen/console_pb";
import { router } from "../router";
import { node, resetNode } from "../test/transport";

vi.mock("@connectrpc/connect-web", () => import("../test/transport"));
// The picture has tests of its own; here it says what it was given.
vi.mock("../components/FlowGraph", () => ({
  FlowGraph: ({ tasks, run }: { tasks: { id: string }[]; run?: string }) => (
    <p data-testid="graph">
      {run ?? "no run"}: {tasks.map(({ id }) => id).join(" ")}
    </p>
  ),
}));

const NOW = BigInt(Date.UTC(2026, 11, 24, 3, 12, 30));
const head = create(HeadSchema, { node: "server-1", leader: "server-3", nowMs: NOW, asOfMs: NOW });
const { queryClient, overviewQuery, flowQuery, runQuery } = client;

async function show(path: string, heading: string) {
  noteAnswer(head);
  render(
    <QueryClientProvider client={queryClient}>
      <RouterProvider router={router} />
    </QueryClientProvider>,
  );
  // Once it is mounted: only then does the router follow the address.
  act(() => router.history.push(path));
  await screen.findByRole("heading", { level: 1, name: heading });
}

const type = (kind: string) => JSON.stringify({ kind });
const chain: MessageInitShape<typeof FlowPageSchema> = {
  flow: { id: "chain", active: true, version: "f4017147ad3d5c0b", pool: "default", maxActiveRuns: 2 },
  tasks: [
    { id: "double", kind: "python" },
    { id: "total", kind: "container" },
  ],
  edges: [
    { from: "double", to: "total" },
    { from: "double", to: "total", orderOnly: true },
  ],
  params: [
    { name: "n", typeJson: type("int") },
    { name: "seconds", typeJson: type("int"), defaultJson: "20" },
  ],
  maxActiveTasks: 16,
  versions: ["f4017147ad3d5c0b"],
};
const run = (id: string, key: string, createdMs: bigint, state = RunState.RUNNING) => ({
  run: id,
  flow: "chain",
  key,
  createdMs,
  state,
});

function giveFlow(more: MessageInitShape<typeof FlowPageSchema> = {}) {
  const page = create(FlowPageSchema, { ...chain, ...more } as typeof chain);
  page.head = head;
  act(() => void queryClient.setQueryData(flowQuery("chain").queryKey, page));
}
function giveRun(id: string, key: string, more: MessageInitShape<typeof RunPageSchema> = {}) {
  const ofChain: MessageInitShape<typeof RunPageSchema> = {
    run: run(id, key, 1n),
    version: "f4017147ad3d5c0b",
    tasksKept: true,
    tasks: [
      { id: "double", state: TaskState.SUCCEEDED, attempt: 1 },
      { id: "total", state: TaskState.PENDING },
    ],
    edges: [{ from: "double", to: "total" }],
  };
  const page = create(RunPageSchema, { ...ofChain, ...more } as typeof ofChain);
  page.head = head;
  queryClient.setQueryData(runQuery(id).queryKey, page);
}
const taskRows = () =>
  within(within(screen.getByRole("region", { name: /^Tasks/ })).getByRole("table"))
    .getAllByRole("row")
    .map((row) =>
      [...row.children]
        .map((cell) => cell.textContent)
        .join(" | ")
        .trim(),
    );

beforeEach(() => {
  localStorage.clear();
  vi.stubGlobal("scrollTo", () => {});
  // jsdom has the element, but not the calls that open it.
  HTMLDialogElement.prototype.showModal = function () {
    this.open = true;
  };
  HTMLDialogElement.prototype.close = function () {
    this.open = false;
    this.dispatchEvent(new Event("close"));
  };
  resetNode();
  queryClient.setDefaultOptions({ queries: { ...queryClient.getDefaultOptions().queries, staleTime: Infinity } });
  changeSettings({ updates: 0, times: "utc", motion: "full" });
});
afterEach(() => {
  cleanup();
  queryClient.clear();
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

test("the list says of each flow when it runs, where, and how much is unfinished", async () => {
  queryClient.setQueryData(
    overviewQuery().queryKey,
    create(OverviewSchema, {
      head,
      flows: [
        {
          id: "chain",
          active: true,
          version: "f4017147ad3d5c0b",
          pool: "default",
          schedule: { kind: { case: "everyMs", value: 900_000n } },
          nextDueMs: NOW + 750_000n,
          queued: 1,
          running: 2,
          maxActiveRuns: 2,
        },
        { id: "old", pool: "default", maxActiveRuns: 1 },
      ],
      flowsLeftOut: 1,
    }),
  );
  await show("/flows", "Flows");
  const cells = within(screen.getByRole("table"))
    .getAllByRole("row")
    .slice(1)
    .map((row) => within(row).getAllByRole("cell"))
    .map((row) => row.map((cell) => cell.textContent));
  expect(cells).toStrictEqual([
    ["chain", "Active", "every 15 min", "03:25:00", "default", "f4017147ad3d", "1", "2 of 2"],
    ["old", "Not active", "none", "none", "default", "none activated", "0", "0 of 1"],
  ]);
  expect(screen.getByRole("link", { name: "chain" })).toHaveAttribute("href", "/flows/chain");
  expect(screen.getByText("1 more flow is not listed here.")).toBeVisible();
});

test("without an unfinished run the graph and its table have no states", async () => {
  giveFlow();
  await show("/flows/chain", "chain");
  expect(await screen.findByTestId("graph")).toHaveTextContent("no run: double total");
  expect(taskRows()).toStrictEqual(["Task | Kind | Upstream", "double | python | none", "total | container | double"]);
  expect(screen.queryByRole("combobox")).toBeNull();
  const params = screen.getByRole("region", { name: /^Parameters/ });
  expect(params).toHaveTextContent("nrequiredint");
  expect(params).toHaveTextContent("secondsdefault 20int");
});

test("the newest unfinished run is shown, another can be chosen, and a run that ends stays", async () => {
  const runs = [run("1", "first", 1n), run("2", "second", 2n)];
  giveFlow({ runs: { runs } });
  giveRun("1", "first", {
    version: "09be33c1a7742f80",
    tasks: [{ id: "earlier", state: TaskState.RUNNING }],
    edges: [],
  });
  giveRun("2", "second");
  await show("/flows/chain", "chain");
  expect(await screen.findByTestId("graph")).toHaveTextContent("2: double total");
  expect(taskRows()).toStrictEqual([
    "Task | State | Attempt | Kind | Upstream",
    "double | Succeeded | 1 | python | none",
    "total | Waiting | none | container | double",
  ]);
  expect(screen.getByRole("link", { name: "double" })).toHaveAttribute("href", "/runs/2#task-double");
  // All of them end: the one last shown stays.
  giveFlow({ runs: { ended: runs } });
  expect(screen.getByTestId("graph")).toHaveTextContent("2: double total");
  giveFlow({ runs: { runs } });
  await userEvent.selectOptions(screen.getByRole("combobox", { name: "As in run" }), "first, running");
  // A run of an earlier version has the tasks of that version.
  expect(screen.getByTestId("graph")).toHaveTextContent("1: earlier");
  expect(screen.getByText(/version 09be33c1a774 and not of the flow's current one/)).toBeVisible();
});

test("a run whose tasks are not kept says so", async () => {
  giveFlow({ runs: { runs: [run("1", "first", 1n)] } });
  giveRun("1", "first", { tasksKept: false, tasks: [], edges: [] });
  await show("/flows/chain", "chain");
  expect(await screen.findByTestId("graph")).toHaveTextContent("no run: double total");
  expect(screen.getByText(/Its tasks are not kept yet/)).toBeVisible();
});

test("a flow that was never published is told from a server that is silent", async () => {
  node.fails.getFlow = Code.NotFound;
  await show("/flows/nothing", "nothing");
  expect(await screen.findByText("No flow is named nothing.")).toBeVisible();
  cleanup();
  queryClient.clear();
  node.fails.getFlow = Code.Unavailable;
  await show("/flows/chain", "chain");
  expect(screen.queryByText(/No flow is named/)).toBeNull();
});

async function openDialog(more = {}) {
  giveFlow(more);
  await show("/flows/chain", "chain");
  await userEvent.click(screen.getByRole("button", { name: "Trigger run" }));
  return within(screen.getByRole("dialog", { name: "Trigger a run of chain" }));
}

test("empty required fields are marked and nothing is sent", async () => {
  const dialog = await openDialog();
  expect(dialog.getByLabelText(/^seconds/)).toHaveAttribute("placeholder", "20");
  await userEvent.click(dialog.getByRole("button", { name: "Trigger run" }));
  const key = dialog.getByLabelText(/^Key/);
  expect(key).toBeInvalid();
  expect(key).toHaveFocus();
  expect(key).toHaveAccessibleDescription(
    "A key names one run. The same key returns the run that exists. Needs a key.",
  );
  expect(dialog.getByLabelText(/^n/)).toHaveAccessibleDescription(/no default/);
  expect(dialog.getByLabelText(/^seconds/)).toBeValid();
  expect(node.calls.filter((call) => call.startsWith("trigger"))).toStrictEqual([]);
});

test("a run is triggered once, and its page opens", async () => {
  const dialog = await openDialog();
  node.delay = 50;
  await userEvent.type(dialog.getByLabelText(/^Key/), "today");
  await userEvent.type(dialog.getByLabelText(/^n/), "3{Enter}");
  const button = dialog.getByRole("button", { name: "Triggering" });
  await userEvent.click(button);
  await waitFor(() => expect(router.state.location.pathname).toBe("/runs/4294967297"));
  expect(node.calls.filter((call) => call.startsWith("trigger"))).toStrictEqual(['trigger chain today {"n":3}']);
  expect(router.state.location.state.note).toBeUndefined();
  expect(screen.queryByRole("dialog")).toBeNull();
});

test("a key that had a run leads to that run, and says so", async () => {
  vi.spyOn(client, "trigger").mockResolvedValue(create(TriggerReplySchema, { run: "5", existed: true }));
  const dialog = await openDialog({ params: [] });
  await userEvent.type(dialog.getByLabelText(/^Key/), "today{Enter}");
  await waitFor(() => expect(router.state.location.pathname).toBe("/runs/5"));
  expect(router.state.location.state.note).toBe("This key already had a run.");
});

test("a refusal is shown as the server worded it and stays, with what was typed, while the page goes on", async () => {
  const words = "params: no value for n, which the flow declares without a default";
  vi.spyOn(client, "trigger").mockRejectedValue(new ConnectError(words, Code.InvalidArgument));
  const dialog = await openDialog();
  await userEvent.type(dialog.getByLabelText(/^Key/), "today");
  await userEvent.type(dialog.getByLabelText(/^n/), "3{Enter}");
  await waitFor(() => expect(dialog.getByRole("alert")).toHaveTextContent(words));
  expect(dialog.getByRole("alert").textContent).toBe(words);
  giveFlow();
  expect(dialog.getByRole("alert")).toHaveTextContent(words);
  expect(dialog.getByLabelText(/^Key/)).toHaveValue("today");
  expect(dialog.getByRole("button", { name: "Trigger run" })).toBeVisible();
  expect(router.state.location.pathname).toBe("/flows/chain");
});

test("a schema that cannot be read gets one JSON field", async () => {
  const dialog = await openDialog({ params: [], paramsJson: '{"new": true}' });
  await userEvent.type(dialog.getByLabelText(/^Key/), "today");
  const field = dialog.getByLabelText(/^Parameters/);
  await userEvent.type(field, "[[1]");
  await userEvent.click(dialog.getByRole("button", { name: "Trigger run" }));
  expect(field).toHaveAccessibleDescription(/Needs a JSON object/);
  await userEvent.clear(field);
  await userEvent.type(field, '{{"n": 1}');
  await userEvent.click(dialog.getByRole("button", { name: "Trigger run" }));
  await waitFor(() => expect(node.calls).toContain('trigger chain today {"n": 1}'));
});
