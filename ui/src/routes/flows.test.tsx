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
  FlowGraph: ({ tasks, run, frozen }: { tasks: { id: string }[]; run?: string; frozen?: boolean }) => (
    <p data-testid="graph" data-frozen={frozen}>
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
        { id: "past", active: true, schedule: { kind: { case: "dates", value: 2 } } },
        { id: "timed", active: true, schedule: { kind: { case: "everyMs", value: 1000n } } },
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
    // Planned times that are all past leave nothing due; an interval always has a next time.
    ["past", "Active", "2 planned times", "none", "none", "none activated", "0", "0 of 0"],
    ["timed", "Active", "every 1 s", "not recorded", "none", "none activated", "0", "0 of 0"],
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
  expect(params).toHaveTextContent("nrequiredwhole number");
  expect(params).toHaveTextContent("secondsdefault 20whole number");
});

const options = () => screen.getAllByRole("option").map((option) => option.textContent);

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
  // It ends while another begins: it stays, with its last states.
  const newer = run("3", "third", 3n);
  act(() =>
    giveRun("2", "second", {
      run: { ...run("2", "second", 2n, RunState.SUCCEEDED), endedMs: 9n },
      tasks: [
        { id: "double", state: TaskState.SUCCEEDED, attempt: 1 },
        { id: "total", state: TaskState.SUCCEEDED, attempt: 1 },
      ],
    }),
  );
  giveFlow({ runs: { runs: [runs[0], newer], ended: [runs[1]] } });
  await waitFor(() => expect(taskRows()[2]).toBe("total | Succeeded | 1 | container | double"));
  expect(screen.getByTestId("graph")).toHaveTextContent("2: double total");
  expect(options()).toStrictEqual(["second, ended", "third, running", "first, running"]);
  await userEvent.selectOptions(screen.getByRole("combobox", { name: "As in run" }), "first, running");
  // A run of an earlier version has the tasks of that version.
  expect(screen.getByTestId("graph")).toHaveTextContent("1: earlier");
  expect(screen.getByText(/version 09be33c1a774 and not of the flow's current one/)).toBeVisible();
});

test("a page that shows no run takes the first that starts, and then stays with it", async () => {
  giveFlow();
  giveRun("1", "first");
  giveRun("2", "second");
  await show("/flows/chain", "chain");
  expect(await screen.findByTestId("graph")).toHaveTextContent("no run: double total");
  expect(screen.queryByRole("combobox")).toBeNull();
  const runs = [run("1", "first", 1n), run("2", "second", 2n)];
  giveFlow({ runs: { runs: runs.slice(0, 1) } });
  await waitFor(() => expect(screen.getByTestId("graph")).toHaveTextContent("1: double total"));
  giveFlow({ runs: { runs } });
  await waitFor(() => expect(options()).toStrictEqual(["second, running", "first, running"]));
  expect(screen.getByRole("combobox", { name: "As in run" })).toHaveValue("1");
  expect(screen.getByTestId("graph")).toHaveTextContent("1: double total");
  // It ends, and the other goes on.
  giveFlow({ runs: { runs: runs.slice(1), ended: runs.slice(0, 1) } });
  await waitFor(() => expect(options()).toStrictEqual(["first, ended", "second, running"]));
  expect(screen.getByTestId("graph")).toHaveTextContent("1: double total");
});

test("one run's states are never shown as another's, whether its answer is late or fails", async () => {
  giveFlow({ runs: { runs: [run("1", "first", 1n), run("2", "second", 2n)] } });
  giveRun("2", "second");
  await show("/flows/chain", "chain");
  expect(await screen.findByTestId("graph")).toHaveTextContent("2: double total");
  node.delay = 50;
  node.fails.getRun = Code.Unavailable;
  await userEvent.selectOptions(screen.getByRole("combobox", { name: "As in run" }), "first, running");
  const isPlain = () => {
    expect(screen.getByTestId("graph")).toHaveTextContent("no run: double total");
    expect(taskRows()[0]).toBe("Task | Kind | Upstream");
    expect(screen.queryByRole("link", { name: "double" })).toBeNull();
  };
  expect(screen.getByText("Waiting for this run's tasks.")).toBeVisible();
  isPlain();
  expect(await screen.findByText("This run's tasks could not be read.")).toBeVisible();
  isPlain();
  // Asked again, as on each interval: the words stay while the request is out.
  act(() => void queryClient.refetchQueries({ queryKey: runQuery("1").queryKey }));
  await waitFor(() => expect(node.calls.filter((call) => call === "getRun 1")).toHaveLength(2));
  expect(screen.getByText("This run's tasks could not be read.")).toBeVisible();
  isPlain();
});

const askAgain = (id: string) => act(() => queryClient.refetchQueries({ queryKey: runQuery(id).queryKey }));

test("a run that the server no longer knows is not drawn from its last answer", async () => {
  const words =
    "This server no longer knows this run: it ended before this server started, or this server no longer remembers it.";
  giveFlow({ runs: { runs: [run("1", "first", 1n), run("2", "second", 2n)] } });
  giveRun("2", "second", { tasks: [{ id: "double", state: TaskState.RUNNING, attempt: 1 }], edges: [] });
  await show("/flows/chain", "chain");
  expect(await screen.findByTestId("graph")).toHaveTextContent("2: double");
  const isPlain = () => {
    expect(screen.getByText(words)).toBeVisible();
    expect(screen.getByTestId("graph")).toHaveTextContent("no run: double total");
    expect(taskRows()[0]).toBe("Task | Kind | Upstream");
    expect(screen.getByRole("combobox", { name: "As in run" })).toHaveValue("2");
    expect(options()).toStrictEqual(["second, no longer known", "first, running"]);
  };
  node.fails.getRun = Code.NotFound;
  await askAgain("2");
  await screen.findByText(words);
  isPlain();
  // The same while the page asks again.
  node.delay = 50;
  const asked = askAgain("2");
  await waitFor(() => expect(node.calls.filter((call) => call === "getRun 2")).toHaveLength(2));
  isPlain();
  await asked;
  // Answered again, it is drawn again.
  act(() => giveRun("2", "second"));
  await waitFor(() => expect(screen.getByTestId("graph")).toHaveTextContent("2: double total"));
  expect(screen.queryByText(words)).toBeNull();
});

test("after a request that fails the last states stay, frozen and with their time, until the next answer", async () => {
  changeSettings({ updates: 5000 });
  const runs = [run("1", "first", 1n), run("2", "second", 2n)];
  giveFlow({ runs: { runs } });
  giveRun("2", "second");
  await show("/flows/chain", "chain");
  const graph = await screen.findByTestId("graph");
  const tasks = within(screen.getByRole("region", { name: /^Tasks/ }));
  const line = tasks.getByRole("status");
  expect(line).toBeEmptyDOMElement();
  const states = taskRows();
  const isFrozen = () => {
    expect(line).toHaveTextContent(/^These states have not been refreshed since 03:12:30\.$/);
    expect(graph).toHaveTextContent("2: double total");
    expect(graph).toHaveAttribute("data-frozen", "true");
    expect(taskRows()).toStrictEqual(states);
  };
  node.fails.getRun = Code.Unavailable;
  await askAgain("2");
  await waitFor(() => expect(line).not.toBeEmptyDOMElement());
  isFrozen();
  expect(options()).toStrictEqual(["second, running", "first, running"]);
  // The same while the page asks again.
  node.delay = 50;
  const asked = askAgain("2");
  await waitFor(() => expect(node.calls.filter((call) => call === "getRun 2")).toHaveLength(2));
  isFrozen();
  await asked;
  // The flow's page no longer lists it either: nothing says that it still runs.
  giveFlow({ runs: { runs: runs.slice(0, 1) } });
  await waitFor(() => expect(options()).toStrictEqual(["second, state not known", "first, running"]));
  act(() => giveRun("2", "second"));
  await waitFor(() => expect(line).toBeEmptyDOMElement());
  // The line and the graph are the same elements all along.
  expect(tasks.getByRole("status")).toBe(line);
  expect(screen.getByTestId("graph")).toBe(graph);
  expect(graph).toHaveAttribute("data-frozen", "false");
});

test("a run that is not known from the first answer on says so", async () => {
  giveFlow({ runs: { runs: [run("1", "first", 1n)] } });
  node.fails.getRun = Code.NotFound;
  await show("/flows/chain", "chain");
  expect(await screen.findByText(/no longer knows this run/)).toBeVisible();
  expect(options()).toStrictEqual(["first, no longer known"]);
  // Asked again, the words stay while the request is out.
  node.delay = 50;
  const asked = askAgain("1");
  await waitFor(() => expect(node.calls.filter((call) => call === "getRun 1")).toHaveLength(2));
  expect(screen.getByText(/no longer knows this run/)).toBeVisible();
  await asked;
});

test("while updates are paused the graph of a run stands still, and nothing says that it is old", async () => {
  giveFlow({ runs: { runs: [run("1", "first", 1n)] } });
  giveRun("1", "first");
  await show("/flows/chain", "chain");
  const graph = await screen.findByTestId("graph");
  expect(graph).toHaveTextContent("1: double total");
  expect(graph).toHaveAttribute("data-frozen", "true");
  expect(screen.queryByText(/not been refreshed/)).toBeNull();
});

test("a flow that the server knows no more is not shown as it was", async () => {
  giveFlow();
  await show("/flows/chain", "chain");
  expect(screen.getByRole("button", { name: "Trigger run" })).toBeVisible();
  node.fails.getFlow = Code.NotFound;
  await act(() => queryClient.refetchQueries({ queryKey: flowQuery("chain").queryKey }));
  expect(await screen.findByText("No flow is named chain.")).toBeVisible();
  expect(screen.queryByRole("button", { name: "Trigger run" })).toBeNull();
  expect(screen.queryByRole("table")).toBeNull();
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
  expect(await screen.findByText(/No server has answered yet/)).toBeVisible();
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
  expect(dialog.getByLabelText(/^Key/)).toHaveFocus();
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

test("a date that is half typed is marked, and not sent as the default or as none", async () => {
  const date = JSON.stringify({ kind: "date" });
  const dialog = await openDialog({
    params: [
      { name: "day", typeJson: date, defaultJson: '"2026-12-24"' },
      { name: "until", typeJson: JSON.stringify({ kind: "optional", of: { kind: "date" } }) },
    ],
  });
  await userEvent.type(dialog.getByLabelText(/^Key/), "today");
  const fields = [dialog.getByLabelText(/^day/), dialog.getByLabelText(/^until/)];
  // jsdom has no half-typed date: this is what a browser says of one, next to a value that is empty.
  const half = fields.map((field) => vi.spyOn((field as HTMLInputElement).validity, "badInput", "get"));
  for (const each of half) each.mockReturnValue(true);
  await userEvent.click(dialog.getByRole("button", { name: "Trigger run" }));
  for (const field of fields) {
    expect(field).toHaveValue("");
    expect(field).toHaveAccessibleDescription(/This is not a complete date\./);
  }
  expect(fields[0]).toHaveFocus();
  expect(node.calls.filter((call) => call.startsWith("trigger"))).toStrictEqual([]);
  for (const each of half) each.mockReturnValue(false);
  await userEvent.click(dialog.getByRole("button", { name: "Trigger run" }));
  await waitFor(() => expect(node.calls).toContain('trigger chain today {"until":null}'));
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
  // The run's page forgets how it was reached, once it has read it.
  await waitFor(() => expect(router.state.location.state.triggered).toBeUndefined());
  expect(screen.queryByRole("dialog")).toBeNull();
});

test("the new run's page has the focus on its heading", async () => {
  const dialog = await openDialog({ params: [] });
  await userEvent.type(dialog.getByLabelText(/^Key/), "today{Enter}");
  const heading = await screen.findByRole("heading", { level: 1, name: "Run 4294967297" });
  await waitFor(() => expect(heading).toHaveFocus());
});

test("a key that had a run leads to that run, and says so", async () => {
  vi.spyOn(client, "trigger").mockResolvedValue(create(TriggerReplySchema, { run: "5", existed: true }));
  const dialog = await openDialog({ params: [] });
  await userEvent.type(dialog.getByLabelText(/^Key/), "today{Enter}");
  await waitFor(() => expect(router.state.location.pathname).toBe("/runs/5"));
  expect(router.state.location.state.triggered).toBe("existed");
});

test("a refusal is shown as the server worded it and stays, with what was typed, while the page goes on", async () => {
  const words = "params: no value for n, which the flow declares without a default";
  vi.spyOn(client, "trigger").mockRejectedValue(new ConnectError(words, Code.InvalidArgument));
  const dialog = await openDialog();
  await userEvent.type(dialog.getByLabelText(/^Key/), "today");
  await userEvent.type(dialog.getByLabelText(/^n/), "3{Enter}");
  await waitFor(() => expect(dialog.getByRole("alert")).toHaveTextContent(words));
  expect(dialog.getByRole("alert").textContent).toBe(words);
  expect(dialog.getByRole("alert")).toHaveFocus();
  giveFlow();
  expect(dialog.getByRole("alert")).toHaveTextContent(words);
  expect(dialog.getByLabelText(/^Key/)).toHaveValue("today");
  expect(dialog.getByRole("button", { name: "Trigger run" })).toBeVisible();
  expect(router.state.location.pathname).toBe("/flows/chain");
  await userEvent.click(dialog.getByRole("button", { name: "Close" }));
  expect(screen.queryByRole("dialog")).toBeNull();
  expect(screen.getByRole("button", { name: "Trigger run" })).toHaveFocus();
});

test.each([
  ["key: this form is reserved for scheduled runs", /^Key/],
  ["n: needs a whole number", /^n/],
])("a refusal that names a field is shown at it, with the focus there: %s", async (words, label) => {
  vi.spyOn(client, "trigger").mockRejectedValue(new ConnectError(words, Code.InvalidArgument));
  const dialog = await openDialog();
  await userEvent.type(dialog.getByLabelText(/^Key/), "today");
  await userEvent.type(dialog.getByLabelText(/^n/), "3{Enter}");
  const field = dialog.getByLabelText(label);
  await waitFor(() => expect(field).toHaveFocus());
  await waitFor(() => expect(field).toBeInvalid());
  expect(field).toHaveAccessibleDescription(new RegExp(words));
  expect(dialog.getByRole("alert")).toBeEmptyDOMElement();
});

test("a flow counts its unfinished runs by its row, and never says that none of its runs ended", async () => {
  giveFlow({ flow: { ...chain.flow, queued: 2, running: 3 } as never, runs: { runs: [run("1", "first", 1n)] } });
  await show("/flows/chain", "chain");
  const unfinished = screen.getByRole("region", { name: "Unfinished runs 5" });
  expect(unfinished).toHaveTextContent("4 more unfinished runs are not listed here.");
  expect(screen.getByRole("region", { name: /^Latest ended runs that server-1 remembers/ })).toHaveTextContent(
    "None of the ended runs that server-1 still remembers is of this flow.",
  );
  expect(within(screen.getByRole("navigation", { name: "Breadcrumb" })).getByRole("link")).toHaveAttribute(
    "href",
    "/flows",
  );
});

test.each([Code.Unavailable, Code.DeadlineExceeded, Code.Internal, Code.Unknown])(
  "without a clear no (code %i) the dialog says that the same key may be sent again",
  async (code) => {
    vi.spyOn(client, "trigger").mockRejectedValue(new ConnectError("the leader stepped down", code));
    const dialog = await openDialog({ params: [] });
    await userEvent.type(dialog.getByLabelText(/^Key/), "today{Enter}");
    await waitFor(() => expect(dialog.getByRole("alert")).toHaveTextContent(/^No answer from the server\./));
    expect([...dialog.getByRole("alert").querySelectorAll("p")].map((line) => line.textContent)).toStrictEqual([
      "No answer from the server. Triggering again with the same key is safe: it returns the run if it was created.",
      "the leader stepped down",
    ]);
  },
);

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
