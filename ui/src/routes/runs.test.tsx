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
  CancelReplySchema,
  FlowPageSchema,
  HeadSchema,
  OverviewSchema,
  RunPageSchema,
  RunState,
  SpanKind,
  TaskState,
} from "../gen/console_pb";
import { router } from "../router";
import { node, resetNode } from "../test/transport";

vi.mock("@connectrpc/connect-web", () => import("../test/transport"));
// The picture has tests of its own; here it says what it was given.
vi.mock("../components/FlowGraph", () => ({
  FlowGraph: ({ tasks, run, frozen }: { tasks: { id: string }[]; run?: string; frozen?: boolean }) => (
    <p data-testid="graph" data-frozen={frozen}>
      {run}: {tasks.map(({ id }) => id).join(" ")}
    </p>
  ),
}));

const at = (hour: number, minute: number, second = 0) => BigInt(Date.UTC(2026, 11, 24, hour, minute, second));
const NOW = at(3, 12, 30);
const HEAD = { node: "server-1", leader: "server-3", nowMs: NOW, asOfMs: NOW, agentsKnown: true };
const { queryClient, overviewQuery, flowQuery, runQuery } = client;

async function show(path: string, heading: string) {
  noteAnswer(create(HeadSchema, HEAD));
  render(
    <QueryClientProvider client={queryClient}>
      <RouterProvider router={router} />
    </QueryClientProvider>,
  );
  act(() => router.history.push(path));
  await screen.findByRole("heading", { level: 1, name: heading });
}

type OverviewInit = MessageInitShape<typeof OverviewSchema>;
type RunInit = MessageInitShape<typeof RunPageSchema>;

function giveOverview(overview: OverviewInit, head = {}) {
  const message = create(OverviewSchema, overview);
  message.head = create(HeadSchema, { ...HEAD, ...head });
  queryClient.setQueryData(overviewQuery().queryKey, message);
}
function giveRun(more: RunInit = {}, row: RunInit["run"] = {}) {
  const page: RunInit = {
    run: { run: "7", flow: "chain", key: "first", state: RunState.RUNNING, createdMs: at(3, 10, 42), ...row } as never,
    version: "f4017147ad3d5c0b",
    trigger: "manual",
    paramsJson: '{"n":3,"mode":"fast"}',
    tasksKept: true,
    tasks: [
      {
        id: "double",
        state: TaskState.SUCCEEDED,
        attempt: 1,
        most: 3,
        agent: "agent-2",
        sinceMs: at(3, 10, 50),
        spans: [{ task: "double", attempt: 1, kind: SpanKind.SUCCEEDED, fromMs: at(3, 10, 44), toMs: at(3, 10, 50) }],
      },
      {
        id: "flaky",
        state: TaskState.RETRY_WAIT,
        attempt: 2,
        most: 3,
        userFailures: 1,
        platformFailures: 1,
        sinceMs: at(3, 11, 10),
        remark: { why: { case: "retryWait", value: { attempt: 2, reason: "no", retryMs: at(3, 13, 40) } } },
        spans: [{ task: "flaky", kind: SpanKind.WAITING, fromMs: at(3, 11, 10), dueMs: at(3, 13, 40) }],
      },
    ],
    edges: [{ from: "double", to: "flaky" }],
  };
  const message = create(RunPageSchema, { ...page, ...more } as typeof page);
  message.head = create(HeadSchema, HEAD);
  act(() => void queryClient.setQueryData(runQuery("7").queryKey, message));
}

const cells = (table: HTMLElement) =>
  within(table)
    .getAllByRole("row")
    .slice(1)
    .map((row) =>
      within(row)
        .getAllByRole("cell")
        .map((cell) => cell.textContent?.trim()),
    );
const names = () =>
  within(screen.getByRole("table"))
    .getAllByRole("link")
    .map((link) => link.textContent);
const header = () => screen.getByRole("heading", { level: 1 }).parentElement as HTMLElement;
const button = (name: string) => within(header()).queryByRole("button", { name });
const region = (name: string | RegExp) => screen.getByRole("region", { name });

beforeEach(() => {
  localStorage.clear();
  vi.stubGlobal("scrollTo", () => {});
  vi.stubGlobal(
    "ResizeObserver",
    class {
      observe() {}
      disconnect() {}
    },
  );
  Element.prototype.scrollIntoView = vi.fn();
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

const listed: OverviewInit = {
  runs: [
    { run: "3", flow: "orders", key: "c", state: RunState.RUNNING, sinceMs: at(3, 1), tasks: 2, tasksDone: 1 },
    { run: "1", flow: "chain", key: "a", state: RunState.QUEUED, sinceMs: at(3, 0), tasks: 4 },
  ],
  runsLeftOut: 2,
  ended: [
    { run: "2", flow: "chain", key: "b", state: RunState.FAILED, sinceMs: at(2, 0), endedMs: at(3, 5) },
    { run: "0", flow: "orders", key: "z", state: RunState.SUCCEEDED, endedMs: at(3, 4) },
  ],
};

test("unfinished runs come first, then those that ended, and what is left out is said", async () => {
  giveOverview(listed);
  await show("/runs", "Runs");
  expect(names()).toStrictEqual(["orders c", "chain a", "chain b", "orders z"]);
  // A run that ended has been as it is since it ended.
  expect(cells(screen.getByRole("table")).map((row) => row.slice(1, 3))).toStrictEqual([
    ["Running", "03:01:00, for 11 min 30 s"],
    ["Queued", "03:00:00"],
    ["Failed", "Ended 03:05:00"],
    ["Succeeded", "Ended 03:04:00"],
  ]);
  // The task and the agent: what an unfinished run has none of is said; a run that ended has them no more.
  expect(cells(screen.getByRole("table")).map((row) => row.slice(4, 6))).toStrictEqual([
    ["none", "none"],
    ["none", "none"],
    ["", ""],
    ["", ""],
  ]);
  expect(screen.getByRole("columnheader", { name: "Tasks ended" })).toBeInTheDocument();
  expect(screen.getByText(/2 more unfinished runs are not listed/)).toBeVisible();
  // That says nothing of the runs that ended.
  await userEvent.selectOptions(screen.getByRole("combobox", { name: "State" }), "Ended");
  expect(screen.queryByText(/not listed/)).toBeNull();
});

test("the filters are chosen, stand in the address, and offer the states there are", async () => {
  giveOverview(listed);
  await show("/runs", "Runs");
  const state = screen.getByRole("combobox", { name: "State" });
  expect(
    within(state)
      .getAllByRole("option")
      .map((option) => option.textContent),
  ).toStrictEqual(["All", "Unfinished", "Ended", "Running", "Queued", "Failed", "Succeeded"]);
  await userEvent.selectOptions(state, "Ended");
  expect(names()).toStrictEqual(["chain b", "orders z"]);
  await userEvent.selectOptions(screen.getByRole("combobox", { name: "Flow" }), "chain");
  expect(names()).toStrictEqual(["chain b"]);
  expect(new URLSearchParams(router.state.location.searchStr).toString()).toBe("state=ended&flow=chain");
  await userEvent.selectOptions(state, "Unfinished");
  expect(names()).toStrictEqual(["chain a"]);
  await userEvent.selectOptions(state, "All");
  expect(router.state.location.searchStr).toBe("?flow=chain");
});

test("a linked filter that nothing passes says so and is cleared", async () => {
  giveOverview(listed);
  await show("/runs?flow=gone&state=Cancelling", "Runs");
  expect(screen.getByRole("combobox", { name: "Flow" })).toHaveValue("gone");
  expect(screen.getByRole("combobox", { name: "State" })).toHaveValue("Cancelling");
  expect(screen.getByText(/No listed run of flow gone is in the state "Cancelling"/)).toBeVisible();
  await userEvent.click(screen.getByRole("button", { name: "Show all runs" }));
  expect(names()).toHaveLength(4);
  expect(router.state.location.searchStr).toBe("");
});

test("a flow without a listed run", async () => {
  giveOverview(listed);
  await show("/runs?flow=gone", "Runs");
  expect(screen.getByText("No run of flow gone is listed.")).toBeVisible();
});

test("with no runs at all no filter is blamed", async () => {
  giveOverview({});
  await show("/runs", "Runs");
  expect(screen.getByText("No run is unfinished, and server-1 remembers none that ended.")).toBeVisible();
  expect(screen.queryByRole("button", { name: "Show all runs" })).toBeNull();
});

test.each([
  [RunState.QUEUED, "Queued", true],
  [RunState.RUNNING, "Running", true],
  [RunState.SUCCEEDED, "Succeeded", false],
  [RunState.FAILED, "Failed", false],
  [RunState.CANCELLED, "Cancelled", false],
])("the header of a run in state %s", async (state, word, cancellable) => {
  giveRun({}, { state } as never);
  await show("/runs/7", "chain, run first");
  expect(within(header()).getByText(word)).toBeVisible();
  expect(button("Cancel run") !== null).toBe(cancellable);
  expect(button("Trigger another run")).toBeVisible();
});

test("a run that is cancelling keeps the button, without a use", async () => {
  giveRun({}, { state: RunState.CANCELLING } as never);
  await show("/runs/7", "chain, run first");
  expect(within(header()).getByText("Cancelling", { selector: ".state" })).toBeVisible();
  await userEvent.click(button("Cancelling") as HTMLElement);
  expect(button("Cancelling")).toHaveAttribute("aria-disabled", "true");
  expect(screen.queryByRole("dialog")).toBeNull();
});

test("a run says what it is, and its tasks what they do", async () => {
  giveRun();
  await show("/runs/7", "chain, run first");
  const facts = region("Run");
  for (const words of ["Run7", "Versionf4017147ad3d", "Triggeredby hand", "Created03:10:42", "Startednot recorded"])
    expect(facts).toHaveTextContent(words);
  expect(facts).toHaveTextContent("Parametersn = 3, mode = fast");
  expect(facts).not.toHaveTextContent("Ended");
  expect(cells(within(region(/^Tasks \d/)).getByRole("table"))).toStrictEqual([
    ["double", "Succeeded", "1 of 3", "agent-2", "03:10:50", "Took 6 s."],
    ["flaky", "Waiting to retry", "2 of 3", "none", "03:11:10", "Attempt 2 failed: no. Retries at 03:13:40."],
  ]);
  const clock = region("Tasks against the clock");
  expect(within(clock).getByRole("img", { name: /^flaky: Waiting to retry\. flaky: waiting since/ })).toBeVisible();
  expect(within(clock).getByRole("link", { name: "flaky" })).toHaveAttribute("href", "/runs/7#task-flaky");
  expect(within(clock).queryByRole("img", { name: /^Due/ })).toBeNull();
  expect(await screen.findByTestId("graph")).toHaveTextContent("7: double flaky");
});

test("a queued run says why it waits", async () => {
  const remark = { why: { case: "flowFull", value: { running: 1, most: 1 } } };
  giveRun({}, { state: RunState.QUEUED, remark } as never);
  await show("/runs/7", "chain, run first");
  expect(screen.getByText("The flow runs 1 at a time and 1 is running.")).toBeVisible();
  expect(region("Run")).toHaveTextContent("Startednot yet");
});

test("a finished task without spans has lost them; one that never ran has not", async () => {
  const tasks = [
    { id: "a", state: TaskState.SUCCEEDED, attempt: 1 },
    { id: "b", state: TaskState.NOT_TAKEN },
    // Whether it ever started the answer does not say.
    { id: "c", state: TaskState.CANCELLED, attempt: 1 },
  ];
  giveRun({ tasks, edges: [] }, { state: RunState.SUCCEEDED, endedMs: at(3, 5) } as never);
  await show("/runs/7", "chain, run first");
  const lane = (name: string) => within(region("Tasks against the clock")).getByRole("img", { name });
  expect(lane("a: Succeeded. Attempts not kept")).toHaveTextContent("Attempts not kept");
  expect(lane("b: Not taken")).toBeEmptyDOMElement();
  expect(lane("c: Cancelled")).toBeEmptyDOMElement();
  // The line stands at the end of the run and not at now.
  expect(document.querySelector(".now b")).toHaveTextContent("03:05:00");
  expect(region("Tasks against the clock")).toHaveTextContent("The line stands where the run ended.");
});

test.each([
  [RunState.QUEUED, "This run has no tasks yet."],
  [RunState.CANCELLED, "This run ended before it started any task."],
])("a run without tasks in state %s", async (state, words) => {
  giveRun({ tasks: [], edges: [] }, { state } as never);
  await show("/runs/7", "chain, run first");
  expect(screen.getByText(words)).toBeVisible();
});

test("a named task is gone to when the tasks come after the first paint", async () => {
  node.delay = 60_000;
  await show("/runs/7#task-flaky", "Run 7");
  expect(document.getElementById("task-flaky")).toBeNull();
  giveRun();
  await waitFor(() => expect(document.getElementById("task-flaky")).toHaveFocus());
});

test("a link to the task that the address already names goes there again, and an answer does not", async () => {
  giveRun();
  await show("/runs/7", "chain, run first");
  const link = within(region("Tasks against the clock")).getByRole("link", { name: "flaky" });
  for (const _time of [1, 2]) {
    link.focus();
    await userEvent.click(link);
    await waitFor(() => expect(document.getElementById("task-flaky")).toHaveFocus());
  }
  link.focus();
  giveRun({ trigger: "schedule" });
  await waitFor(() => expect(region("Run")).toHaveTextContent("by schedule"));
  expect(link).toHaveFocus();
});

test("an address that names a task marks its row", async () => {
  giveRun();
  await show("/runs/7#task-flaky", "chain, run first");
  const row = document.getElementById("task-flaky");
  expect(row).toHaveAttribute("aria-current", "true");
  expect(row).toHaveFocus();
  expect(document.getElementById("task-double")).not.toHaveAttribute("aria-current");
});

const giveEnded = () => {
  const row = { run: "7", state: RunState.FAILED, sinceMs: at(3, 5), endedMs: at(3, 5) };
  const page = create(RunPageSchema, { head: HEAD, run: row });
  act(() => void queryClient.setQueryData(runQuery("7").queryKey, page));
};

test("a run whose tasks are not kept shows its end and nothing it does not know", async () => {
  giveEnded();
  await show("/runs/7", "Run 7");
  expect(within(header()).getByText("Failed")).toBeVisible();
  expect(screen.getByRole("main")).toHaveTextContent("This run ended. Its tasks are not kept yet.");
  expect(region("Run")).toHaveTextContent("Run7Ended03:05:00");
  expect(screen.getByRole("main")).not.toHaveTextContent(/1970|Created|Version/);
  expect(within(header()).queryByRole("button")).toBeNull();
});

test("a run that this server does not know", async () => {
  node.fails.getRun = Code.NotFound;
  await show("/runs/99", "Run 99");
  expect(
    await screen.findByText(
      "This server knows no run 99: it never existed, it ended before this server started, or this server no longer remembers it.",
    ),
  ).toBeVisible();
  // The overview tells the bar who leads; the page itself offers a way on.
  expect(node.calls).toContain("getOverview");
  expect(within(screen.getByRole("main")).getByRole("link", { name: "Runs" })).toHaveAttribute("href", "/runs");
  // What a server did not know stays unknown when a later call fails in another way.
  node.fails.getRun = Code.Unavailable;
  await act(() => queryClient.refetchQueries({ queryKey: runQuery("99").queryKey }));
  await act(() => new Promise((resolve) => setTimeout(resolve, 20)));
  expect(queryClient.getQueryState(runQuery("99").queryKey)?.error).toMatchObject({ code: Code.Unavailable });
  expect(screen.getByText(/This server knows no run 99:/)).toBeVisible();
});

test("a number written in another way leads to the one address of its run", async () => {
  giveRun();
  await show("/runs/007#task-flaky", "chain, run first");
  expect(router.state.location.href).toBe("/runs/7#task-flaky");
});

test("a run just triggered is asked for again before it is called unknown", async () => {
  await show("/pools", "Pools");
  node.calls.length = 0;
  node.fails.getRun = Code.NotFound;
  act(() => router.history.push("/runs/7", { triggered: "new" }));
  await waitFor(() => expect(node.calls.filter((call) => call === "getRun 7").length).toBeGreaterThan(1));
  expect(screen.queryByText(/This server knows no run/)).toBeNull();
  expect(await screen.findByText(/This server knows no run 7:/, {}, { timeout: 3000 })).toBeVisible();
  expect(node.calls.filter((call) => call === "getRun 7")).toHaveLength(6);
});

test("a run just triggered that stays unknown is then asked for at the ordinary interval", async () => {
  changeSettings({ updates: 1000 });
  await show("/pools", "Pools");
  node.fails.getRun = Code.NotFound;
  act(() => router.history.push("/runs/7", { triggered: "new" }));
  await screen.findByText(/This server knows no run 7:/, {}, { timeout: 3000 });
  node.calls.length = 0;
  await act(() => new Promise((resolve) => setTimeout(resolve, 2300)));
  const asked = node.calls.filter((call) => call === "getRun 7").length;
  expect(asked).toBeGreaterThan(0);
  expect(asked).toBeLessThanOrEqual(3);
});

test.each(["abc", "-1", "9223372036854775808"])("%s names no run, and no server is asked for it", async (id) => {
  await show(`/runs/${id}`, `Run ${id}`);
  expect(screen.getByText(new RegExp(`This server knows no run ${id}:`))).toBeVisible();
  // The router still shows the page of the test before when this one begins.
  expect(node.calls).not.toContain(`getRun ${id}`);
});

const note = () => within(screen.getByRole("main")).queryByText(/^This key already had a run\. Nothing was started/);

test.each([
  ["with its tasks", () => giveRun(), "chain, run first", "; these are its parameters."],
  ["without its tasks", giveEnded, "Run 7", "."],
  [
    "that the server does not know",
    () => {
      node.fails.getRun = Code.NotFound;
    },
    "Run 7",
    ".",
  ],
])("the note of the page before is shown once, on a run %s", async (_which, give, heading, end) => {
  give();
  await show("/pools", "Pools");
  act(() => router.history.push("/runs/7", { triggered: "existed" }));
  await screen.findByRole("heading", { level: 1, name: heading });
  // The line is there before its text, so that it is read out.
  expect(note()).toBeNull();
  const line = within(screen.getByRole("main")).getAllByRole("status");
  await waitFor(() => expect(note()).toBeVisible());
  expect(line).toContain(note());
  expect(note()).toHaveTextContent(new RegExp(`Nothing was started${end}$`));
  // Not in the history any more, so that a reload does not say it again.
  await waitFor(() => expect(router.history.location.state.triggered).toBeUndefined());
  expect(note()).toBeVisible();
});

const again = () => act(() => queryClient.refetchQueries({ queryKey: runQuery("7").queryKey }));

test("a run that the server knows no more is not shown as it was", async () => {
  giveRun();
  await show("/runs/7", "chain, run first");
  node.fails.getRun = Code.NotFound;
  await again();
  expect(await screen.findByRole("heading", { level: 1, name: "Run 7" })).toBeVisible();
  expect(screen.getByText(/This server knows no run 7:/)).toBeVisible();
  expect(header()).toHaveTextContent(/^Run 7$/);
  expect(screen.queryByRole("table")).toBeNull();
});

test("a page that could not be refreshed says since when, stands still and offers nothing until an answer", async () => {
  changeSettings({ updates: 5000 });
  giveRun();
  await show("/runs/7", "chain, run first");
  // The servers' clock is ahead of the answer on screen, as it is while the page is live.
  const later = NOW + 7000n;
  act(() => noteAnswer(create(HeadSchema, { ...HEAD, nowMs: later, asOfMs: later })));
  expect((await screen.findByTestId("graph")).dataset.frozen).toBe("false");
  await waitFor(() => expect(document.querySelector(".now b")?.textContent).toMatch(/^03:12:3[789]$/), {
    timeout: 2000,
  });
  const lines = within(screen.getByRole("main")).getAllByRole("status");
  node.fails.getRun = Code.Unavailable;
  await again();
  const line = await screen.findByText("This page has not been refreshed since 03:12:30.");
  expect(lines).toContain(line);
  expect(screen.getByTestId("graph").dataset.frozen).toBe("true");
  expect(document.querySelector(".now b")).toHaveTextContent("03:12:30");
  for (const name of ["Cancel run", "Trigger another run"]) {
    expect(button(name)).toHaveAttribute("aria-disabled", "true");
    await userEvent.click(button(name) as HTMLElement);
  }
  expect(screen.queryByRole("dialog")).toBeNull();
  expect(node.calls).toStrictEqual(["getRun 7"]);
  giveRun();
  await waitFor(() => expect(line).toBeEmptyDOMElement());
  expect(button("Cancel run")).toHaveAttribute("aria-disabled", "false");
});

test("while updates are paused the run's clock and its graph stand still, and nothing says that they are old", async () => {
  giveRun();
  await show("/runs/7", "chain, run first");
  const later = NOW + 7000n;
  act(() => noteAnswer(create(HeadSchema, { ...HEAD, nowMs: later, asOfMs: later })));
  expect(await screen.findByTestId("graph")).toHaveAttribute("data-frozen", "true");
  // Longer than the second in which the line would move.
  await act(() => new Promise((resolve) => setTimeout(resolve, 1200)));
  expect(document.querySelector(".now b")).toHaveTextContent("03:12:30");
  expect(screen.queryByText(/has not been refreshed/)).toBeNull();
});

test("another run is triggered with the flow's parameters, asked for once per click", async () => {
  giveRun();
  const page = create(FlowPageSchema, {
    head: HEAD,
    flow: { id: "chain", active: true },
    params: [{ name: "n", typeJson: '{"kind":"int"}' }],
  });
  await show("/runs/7", "chain, run first");
  expect(node.calls).toStrictEqual([]);
  node.fails.getFlow = Code.Unavailable;
  node.delay = 20;
  await userEvent.click(button("Trigger another run") as HTMLElement);
  await userEvent.click(button("Opening") as HTMLElement);
  expect(button("Opening")).toHaveAttribute("aria-disabled", "true");
  const line = within(header()).getByRole("status");
  expect(line).toBeEmptyDOMElement();
  await waitFor(() => expect(line).toHaveTextContent("The parameters of chain could not be asked for."));
  expect(node.calls).toStrictEqual(["getFlow chain"]);
  // An answer that comes later opens nothing: only a click does.
  act(() => void queryClient.setQueryData(flowQuery("chain").queryKey, page));
  await act(() => new Promise((resolve) => setTimeout(resolve, 50)));
  expect(screen.queryByRole("dialog")).toBeNull();
  await userEvent.click(button("Trigger another run") as HTMLElement);
  const dialog = within(await screen.findByRole("dialog", { name: "Trigger a run of chain" }));
  expect(dialog.getByLabelText(/^n/)).toBeVisible();
  expect(line).toBeEmptyDOMElement();
  await userEvent.click(dialog.getByRole("button", { name: "Close" }));
  expect(button("Trigger another run")).toHaveFocus();
});

async function openCancel() {
  // Once the call has settled the run is asked for again; the answers here are given by hand.
  node.delay = 60_000;
  giveRun();
  await show("/runs/7", "chain, run first");
  await userEvent.click(screen.getByRole("button", { name: "Cancel run" }));
  return within(screen.getByRole("dialog"));
}

test("cancelling names the run, is sent once, and holds until the run says so", async () => {
  let answer = () => {};
  const sent = vi.spyOn(client, "cancel").mockImplementation(
    () =>
      new Promise((resolve) => {
        answer = () => resolve(create(CancelReplySchema));
      }),
  );
  const dialog = await openCancel();
  expect(screen.getByRole("dialog")).toHaveAccessibleName("Cancel run first of chain?");
  expect(screen.getByRole("dialog")).toHaveAccessibleDescription(
    "Tasks that have not started will not run. Running tasks are told to stop.",
  );
  await userEvent.click(dialog.getByRole("button", { name: "Cancel run" }));
  await userEvent.click(dialog.getByRole("button", { name: "Cancelling" }));
  expect(sent.mock.calls.map(([run]) => run)).toStrictEqual(["7"]);
  await act(async () => answer());
  await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
  expect(button("Cancelling")).toHaveAttribute("aria-disabled", "true");
  expect(button("Cancelling")).toHaveFocus();
  // Updates are paused, and the run is asked for all the same.
  expect(node.calls).toStrictEqual(["getRun 7"]);
  await userEvent.click(button("Cancelling") as HTMLElement);
  expect(screen.queryByRole("dialog")).toBeNull();
  giveRun({}, { state: RunState.CANCELLING } as never);
  expect(await within(header()).findByText("Cancelling", { selector: ".state" })).toBeVisible();
  expect(button("Cancelling")).toHaveFocus();
  giveRun({}, { state: RunState.CANCELLED } as never);
  await waitFor(() => expect(button("Cancelling")).toBeNull());
  expect(screen.getByRole("heading", { level: 1 })).toHaveFocus();
});

test("closing the question gives the focus back", async () => {
  const dialog = await openCancel();
  await userEvent.click(dialog.getByRole("button", { name: "Keep running" }));
  expect(button("Cancel run")).toHaveFocus();
});

test("a run that ends while the question is open leaves nothing to confirm", async () => {
  const dialog = await openCancel();
  dialog.getByRole("button", { name: "Cancel run" }).focus();
  giveRun({}, { state: RunState.SUCCEEDED } as never);
  expect(await dialog.findByText("This run has ended. There is nothing left to cancel.")).toBeVisible();
  expect(dialog.getAllByRole("button").map((each) => each.textContent)).toStrictEqual(["Close"]);
  expect(dialog.getByRole("button", { name: "Close" })).toHaveFocus();
  await userEvent.click(dialog.getByRole("button", { name: "Close" }));
  expect(screen.queryByRole("dialog")).toBeNull();
  expect(screen.getByRole("heading", { level: 1 })).toHaveFocus();
});

test("a run that is known no more while the question is open says so there", async () => {
  const dialog = await openCancel();
  Object.assign(node, { delay: 0, fails: { getRun: Code.NotFound } });
  await again();
  expect(await dialog.findByText(/This server no longer knows this run\./)).toBeVisible();
  expect(screen.getByRole("dialog")).toHaveAccessibleName("Cancel run first of chain?");
  await userEvent.click(dialog.getByRole("button", { name: "Close" }));
  expect(screen.getByRole("heading", { level: 1, name: "Run 7" })).toHaveFocus();
});

test("a refused cancel is shown as worded, and no answer as no answer", async () => {
  const cancel = vi.spyOn(client, "cancel");
  cancel.mockRejectedValueOnce(new ConnectError("no unfinished run with this id", Code.NotFound));
  const dialog = await openCancel();
  await userEvent.click(dialog.getByRole("button", { name: "Cancel run" }));
  const alert = dialog.getByRole("alert");
  await waitFor(() =>
    expect([...alert.querySelectorAll("p")].map((line) => line.textContent)).toStrictEqual([
      "no unfinished run with this id",
      "This run has already ended, or this server no longer knows it.",
    ]),
  );
  expect(alert).toHaveFocus();
  expect(node.calls).toStrictEqual(["getRun 7"]);
  cancel.mockRejectedValueOnce(new ConnectError("the leader stepped down", Code.Unavailable));
  await userEvent.click(dialog.getByRole("button", { name: "Cancel run" }));
  await waitFor(() =>
    expect(dialog.getByRole("alert")).toHaveTextContent(
      "No answer from the server. Cancelling again is safe.the leader stepped down",
    ),
  );
  // The run ends meanwhile: the message stays until it is read.
  giveRun({}, { state: RunState.SUCCEEDED } as never);
  expect(await within(header()).findByText("Succeeded")).toBeVisible();
  expect(dialog.getByRole("alert")).toHaveTextContent("No answer from the server.");
});

test("a server that could not say whether it cancelled is quoted, and the advice follows", async () => {
  const words = "the leader stepped down; the change may or may not have been made";
  vi.spyOn(client, "cancel").mockRejectedValueOnce(new ConnectError(words, Code.Unavailable, { "grpc-status": "14" }));
  const dialog = await openCancel();
  await userEvent.click(dialog.getByRole("button", { name: "Cancel run" }));
  await waitFor(() =>
    expect([...dialog.getByRole("alert").querySelectorAll("p")].map((line) => line.textContent)).toStrictEqual([
      words,
      "Cancelling again is safe.",
    ]),
  );
});

test("a run's clock opens on the whole run, and now stands where the end will", async () => {
  const place = () => document.querySelector<HTMLElement>(".lanes")?.style.getPropertyValue("--now");
  const started = { startedMs: at(3, 10, 42) };
  giveRun({}, started as never);
  await show("/runs/7", "chain, run first");
  expect(screen.getByRole("button", { name: "Whole run" })).toHaveAttribute("aria-pressed", "true");
  const clock = region("Tasks against the clock");
  const [ran] = within(clock)
    .getByRole("img", { name: /^double/ })
    .querySelectorAll<HTMLElement>(".bar");
  expect(Number.parseFloat(ran.style.width)).toBeGreaterThan(0);
  const where = place();
  giveRun({}, { ...started, state: RunState.SUCCEEDED, endedMs: NOW } as never);
  await waitFor(() => expect(clock).toHaveTextContent("The line stands where the run ended."));
  expect(place()).toBe(where);
  await userEvent.click(screen.getByRole("button", { name: "10 min" }));
  const inTen = place();
  giveRun({}, started as never);
  await waitFor(() => expect(clock).not.toHaveTextContent("The line stands"));
  expect(place()).toBe(inTen);
});

test("a refusal that comes after the dialog was closed opens it again", async () => {
  let refuse = () => {};
  vi.spyOn(client, "cancel").mockImplementation(
    () =>
      new Promise((_resolve, reject) => {
        refuse = () => reject(new ConnectError("not now", Code.InvalidArgument));
      }),
  );
  const dialog = await openCancel();
  await userEvent.click(dialog.getByRole("button", { name: "Cancel run" }));
  await userEvent.click(dialog.getByRole("button", { name: "Close" }));
  expect(button("Cancelling")).toBeVisible();
  await act(async () => refuse());
  await waitFor(() => expect(within(screen.getByRole("dialog")).getByRole("alert")).toHaveTextContent("not now"));
});

test("a limit lists who holds it, and one that does not exist says so", async () => {
  giveOverview({
    limits: [
      {
        name: "w",
        exists: true,
        capacity: 4,
        held: 3,
        waiting: 1,
        waitingSinceMs: at(3, 0),
        holders: [{ run: "7", flow: "chain", key: "first", task: "slow", weight: 2 }],
        holdersLeftOut: 1,
      },
      { name: "crm", waiting: 1 },
    ],
  });
  await show("/limits", "Limits");
  const main = screen.getByRole("main");
  expect(main).toHaveTextContent("w3 of 4 held");
  expect(main).toHaveTextContent("1 task waits for it, since 03:00:00.");
  expect(within(main).getByRole("link", { name: "chain first" })).toHaveAttribute("href", "/runs/7");
  expect(main).toHaveTextContent("chain firstslowholds 2");
  expect(main).toHaveTextContent("1 more holder is not listed.");
  expect(main).toHaveTextContent("crmDoes not exist");
});

test("a pool says since when its tasks wait and every fact of its agents", async () => {
  giveOverview({
    pools: [
      {
        name: "default",
        ready: 2,
        readySinceMs: at(3, 11, 2),
        agents: [
          { name: "a1", known: true, held: 2, capacity: 8, sinceMs: at(3, 9, 12), presumedGoneMs: at(3, 14, 12) },
          { name: "a2", known: true, connected: true, held: 8, capacity: 8, sinceMs: at(2, 40) },
          { name: "a3", held: 1 },
        ],
      },
      { name: "empty" },
    ],
  });
  await show("/pools", "Pools");
  const main = screen.getByRole("main");
  expect(main).toHaveTextContent("2 tasks ready");
  expect(main).toHaveTextContent("The longest has been ready since 03:11:02.");
  expect(main).toHaveTextContent("a1Not connectedholds 2 of 8Since 03:09:12.");
  expect(main).toHaveTextContent("the first at 03:14:12");
  expect(main).toHaveTextContent("a2Connected8 of 8 in useSince 02:40:00.");
  expect(main).toHaveTextContent("a3Not knownholds 1The leader does not know this agent");
  expect(main).toHaveTextContent("emptynothing waitsThe leader knows no agent of this pool.");
});

test("the pools claim nothing of agents while the leader could not be asked", async () => {
  giveOverview({ pools: [{ name: "default", ready: 1 }] }, { agentsKnown: false });
  await show("/pools", "Pools");
  const main = screen.getByRole("main");
  expect(main).toHaveTextContent("Only the leader knows the agents, and it could not be asked.");
  expect(main).not.toHaveTextContent(/connected|no agent/i);
});
