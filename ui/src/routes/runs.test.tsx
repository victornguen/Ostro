import "@testing-library/jest-dom/vitest";
import { create, type MessageInitShape } from "@bufbuild/protobuf";
import { Code, ConnectError } from "@connectrpc/connect";
import { focusManager, QueryClientProvider } from "@tanstack/react-query";
import { RouterProvider } from "@tanstack/react-router";
import { act, cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import * as client from "../api/client";
import { noteAnswer } from "../api/clock";
import { PROJECT } from "../api/project";
import { changeSettings } from "../api/settings";
import {
  CancelReplySchema,
  FailedBy,
  FlowPageSchema,
  HeadSchema,
  OverviewSchema,
  Rank,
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
  FlowGraph: (props: { tasks: { id: string }[]; run?: string; frozen?: boolean; most?: number; named?: string }) => (
    <p data-testid="graph" data-frozen={props.frozen} data-most={props.most} data-named={props.named}>
      {props.run}: {props.tasks.map(({ id }) => id).join(" ")}
    </p>
  ),
}));

const at = (hour: number, minute: number, second = 0) => BigInt(Date.UTC(2026, 11, 24, hour, minute, second));
const NOW = at(3, 12, 30);
const HEAD = { node: "server-1", leader: "server-3", nowMs: NOW, asOfMs: NOW, agentsKnown: true };
const { queryClient, overviewQuery, flowQuery, runQuery } = client;

// The router's own: the one it gets when it is mounted cannot finish a load after it is gone.
const { startTransition } = router;

async function show(path: string, heading: string) {
  noteAnswer(create(HeadSchema, HEAD));
  // At the address before anything is drawn: the router keeps the page it drew last, and would draw that one first,
  // whose questions to the node would count as this test's.
  router.startTransition = startTransition;
  router.history.push(path);
  await router.load();
  render(
    <QueryClientProvider client={queryClient}>
      <RouterProvider router={router} />
    </QueryClientProvider>,
  );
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
  changeSettings({ updates: 0, times: "utc", motion: "full", shortcuts: "on" });
});
afterEach(() => {
  cleanup();
  queryClient.clear();
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
  vi.useRealTimers();
  focusManager.setFocused(undefined);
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
  expect(screen.getByText("No run is unfinished, and server-1 lists none that ended.")).toBeVisible();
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
  await show("/runs/7", "chain first");
  expect(within(header()).getByText(word)).toBeVisible();
  expect(button("Cancel run") !== null).toBe(cancellable);
  expect(button("Run again")).toBeVisible();
});

test("a run that is cancelling keeps the button, without a use", async () => {
  giveRun({}, { state: RunState.CANCELLING } as never);
  await show("/runs/7", "chain first");
  expect(within(header()).getByText("Cancelling", { selector: ".state" })).toBeVisible();
  await userEvent.click(button("Cancelling") as HTMLElement);
  expect(button("Cancelling")).toHaveAttribute("aria-disabled", "true");
  expect(screen.queryByRole("dialog")).toBeNull();
});

test("a run says what it is, and its tasks what they do", async () => {
  giveRun();
  await show("/runs/7", "chain first");
  const facts = region("Run");
  for (const words of [
    "Run7",
    "Keyfirst",
    "Versionf4017147ad3d",
    "Triggeredby hand",
    "Created03:10:42",
    "Startednot recorded",
  ])
    expect(facts).toHaveTextContent(words);
  // The parameters tell two runs of a flow apart, so they come first.
  expect(facts).toHaveTextContent(/^Parametersn = 3, mode = fast/);
  expect(facts).not.toHaveTextContent("Ended");
  expect(cells(within(region(/^Tasks \d/)).getByRole("table"))).toStrictEqual([
    ["double", "Succeeded", "1 of 3", "agent-2", "03:10:50", "6.0 s", ""],
    ["flaky", "Waiting to retry", "2 of 3", "none", "03:11:10", "", "Attempt 2 failed: no. Retries at 03:13:40."],
  ]);
  const clock = region("Tasks against the clock");
  expect(within(clock).getByRole("img", { name: /^flaky: Waiting to retry\. flaky: waiting since/ })).toBeVisible();
  expect(within(clock).getByRole("link", { name: "flaky" })).toHaveAttribute("href", "/runs/7?task=flaky");
  expect(within(clock).queryByRole("img", { name: /^Due/ })).toBeNull();
  expect(await screen.findByTestId("graph")).toHaveTextContent("7: double flaky");
});

test("a queued run says why it waits", async () => {
  const remark = { why: { case: "flowFull", value: { running: 1, most: 1 } } };
  giveRun({}, { state: RunState.QUEUED, remark } as never);
  await show("/runs/7", "chain first");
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
  await show("/runs/7", "chain first");
  const lane = (name: string) => within(region("Tasks against the clock")).getByRole("img", { name });
  expect(lane("a: Succeeded. Attempts not kept")).toHaveTextContent("Attempts not kept");
  // Nothing is claimed of their attempts: the lane says the state and no more.
  expect(lane("b: Not taken").textContent).toBe("Not taken");
  expect(lane("c: Cancelled").textContent).toBe("Cancelled");
  // It ran and finished, and when is not known: the column says that.
  expect(cells(within(region(/^Tasks \d/)).getByRole("table")).map((row) => row[5])).toStrictEqual([
    "not recorded",
    "",
    "",
  ]);
  // The line stands at the end of the run and not at now.
  expect(document.querySelector(".now b")).toHaveTextContent("03:05:00");
  expect(region("Tasks against the clock")).toHaveTextContent("The line stands where the run ended.");
});

test.each([
  [RunState.QUEUED, "This run has no tasks yet."],
  [RunState.CANCELLED, "This run ended before it started any task."],
])("a run without tasks in state %s", async (state, words) => {
  giveRun({ tasks: [], edges: [] }, { state } as never);
  await show("/runs/7", "chain first");
  expect(screen.getByText(words)).toBeVisible();
});

test("a named task is gone to when the tasks come after the first paint", async () => {
  node.delay = 60_000;
  await show("/runs/7#task-flaky", "Run 7");
  expect(document.getElementById("row-of-flaky")).toBeNull();
  giveRun();
  await waitFor(() => expect(document.getElementById("row-of-flaky")).toHaveFocus());
});

test("a link to the task that the address already names goes there again, and an answer does not", async () => {
  const why = { case: "retryWait" as const, value: { attempt: 2, reason: "no", retryMs: at(3, 13, 40) } };
  const waits = { task: "flaky", remark: { why } };
  giveRun({}, waits);
  await show("/runs/7", "chain first");
  const link = within(line()).getByRole("link", { name: "flaky" });
  for (const _time of [1, 2]) {
    link.focus();
    await userEvent.click(link);
    await waitFor(() => expect(document.getElementById("row-of-flaky")).toHaveFocus());
  }
  link.focus();
  giveRun({ trigger: "schedule" }, waits);
  await waitFor(() => expect(region("Run")).toHaveTextContent("by schedule"));
  expect(link).toHaveFocus();
});

test("an address that names a task marks its row", async () => {
  giveRun();
  await show("/runs/7#task-flaky", "chain first");
  const row = document.getElementById("row-of-flaky");
  expect(row).toHaveAttribute("aria-current", "true");
  expect(row).toHaveFocus();
  expect(document.getElementById("row-of-double")).not.toHaveAttribute("aria-current");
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
  await waitFor(() =>
    expect(screen.getByRole("main")).toHaveTextContent("This run ended. Its tasks are not kept yet."),
  );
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
  await show("/runs/007#task-flaky", "chain first");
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
  ["with its tasks", () => giveRun(), "chain first", "; these are its parameters."],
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
  await show("/runs/7", "chain first");
  node.fails.getRun = Code.NotFound;
  await again();
  expect(await screen.findByRole("heading", { level: 1, name: "Run 7" })).toBeVisible();
  expect(await screen.findByText(/This server knows no run 7:/)).toBeVisible();
  expect(header()).toHaveTextContent(/^Run 7$/);
  expect(screen.queryByRole("table")).toBeNull();
});

test("a page that could not be refreshed says since when, stands still and offers nothing until an answer", async () => {
  changeSettings({ updates: 5000 });
  giveRun();
  await show("/runs/7", "chain first");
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
  for (const name of ["Cancel run", "Run again"]) {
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
  await show("/runs/7", "chain first");
  const later = NOW + 7000n;
  act(() => noteAnswer(create(HeadSchema, { ...HEAD, nowMs: later, asOfMs: later })));
  expect(await screen.findByTestId("graph")).toHaveAttribute("data-frozen", "true");
  // Longer than the second in which the line would move.
  await act(() => new Promise((resolve) => setTimeout(resolve, 1200)));
  expect(document.querySelector(".now b")).toHaveTextContent("03:12:30");
  expect(screen.queryByText(/has not been refreshed/)).toBeNull();
});

test("run again asks for the flow's parameters once per click", async () => {
  giveRun();
  const page = create(FlowPageSchema, {
    head: HEAD,
    flow: { id: "chain", active: true },
    params: [{ name: "n", typeJson: '{"kind":"int"}' }],
  });
  await show("/runs/7", "chain first");
  expect(node.calls).toStrictEqual([]);
  node.fails.getFlow = Code.Unavailable;
  // Long enough for the two clicks and the look at the button on a slow machine: the button is asked while the call is out.
  node.delay = 200;
  await userEvent.click(button("Run again") as HTMLElement);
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
  await userEvent.click(button("Run again") as HTMLElement);
  const dialog = within(await screen.findByRole("dialog", { name: "Run chain again" }));
  expect(dialog.getByLabelText(/^n/)).toBeVisible();
  expect(line).toBeEmptyDOMElement();
  await userEvent.click(dialog.getByRole("button", { name: "Close" }));
  expect(button("Run again")).toHaveFocus();
});

async function openCancel() {
  // Once the call has settled the run is asked for again; the answers here are given by hand.
  node.delay = 60_000;
  giveRun();
  await show("/runs/7", "chain first");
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
  await show("/runs/7", "chain first");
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

test("an agent's slots are drawn as a limit's are, where its capacity is known", async () => {
  const agents = [
    { name: "a1", known: true, connected: true, held: 2, capacity: 8 },
    { name: "a2", known: true, held: 4, capacity: 4 },
    { name: "a3", held: 1 },
  ];
  giveOverview({ pools: [{ name: "default", agents }] });
  await show("/pools", "Pools");
  const measures = () =>
    screen.getAllByRole("listitem").map((item) => {
      const measure = item.querySelector(".measure");
      return measure && `${measure.querySelectorAll(".held").length} of ${measure.childElementCount}`;
    });
  expect(measures()).toStrictEqual([null, "2 of 8", "4 of 4", null]);
  cleanup();
  queryClient.clear();
  giveOverview({ pools: [{ name: "default", agents }] }, { agentsKnown: false });
  await show("/pools", "Pools");
  expect(measures()).toStrictEqual([null, null, null, null]);
});

test("the pools claim nothing of agents while the leader could not be asked", async () => {
  giveOverview({ pools: [{ name: "default", ready: 1 }] }, { agentsKnown: false });
  await show("/pools", "Pools");
  const main = screen.getByRole("main");
  expect(main).toHaveTextContent("Only the leader knows the agents, and it could not be asked.");
  expect(main).not.toHaveTextContent(/connected|no agent/i);
});

const tab = (words: string) => `${words} - ${PROJECT}`;

test("the tab of a run tells its state, and names none once that is old", async () => {
  changeSettings({ updates: 5000 });
  node.delay = 60_000;
  giveRun();
  await show("/runs/7", "chain first");
  expect(document.title).toBe(tab("Running: chain first"));
  giveRun({}, { state: RunState.FAILED, endedMs: NOW } as never);
  await waitFor(() => expect(document.title).toBe(tab("Failed: chain first")));
  act(() => changeSettings({ updates: 0 }));
  expect(document.title).toBe(tab("Not live: chain first"));
});

test("the tab of a run whose tasks are not kept names it by its number", async () => {
  changeSettings({ updates: 5000 });
  node.delay = 60_000;
  giveRun({ tasksKept: false, tasks: [], edges: [] }, { state: RunState.SUCCEEDED, endedMs: NOW } as never);
  await show("/runs/7", "Run 7");
  expect(document.title).toBe(tab("Succeeded: Run 7"));
});

test("a click anywhere on a listed run's row opens the run", async () => {
  giveOverview(listed);
  await show("/runs", "Runs");
  await userEvent.click(screen.getByRole("cell", { name: "Queued" }));
  await waitFor(() => expect(router.state.location.pathname).toBe("/runs/1"));
});

test("a task's lane opens the task's sheet, and a task's row leads nowhere", async () => {
  giveRun();
  await show("/runs/7", "chain first");
  const rows = within(region(/^Tasks \d/))
    .getAllByRole("row")
    .slice(1);
  for (const row of rows) expect(row).not.toHaveAttribute("data-opens");
  await userEvent.click(rows[1]);
  expect(router.state.location.hash).toBe("");
  await userEvent.click(within(region("Tasks against the clock")).getByRole("img", { name: /^flaky/ }));
  expect(await screen.findByRole("dialog", { name: "flaky" })).toBeVisible();
  expect(router.state.location.href).toBe("/runs/7?task=flaky");
});

const line = () => document.querySelector(".why-line") as HTMLElement;
const clock = () => region("Tasks against the clock");
const diagram = () => clock().querySelector(".diagram") as HTMLElement;
const span = (task: string, kind: SpanKind, from: bigint, to?: bigint) => ({
  ...{ task, attempt: 1, kind, fromMs: from, toMs: to },
});

test("the page goes from what happened to the facts, the graph, the clock and the table", async () => {
  giveRun();
  await show("/runs/7", "chain first");
  const sections = screen.getAllByRole("heading", { level: 2 });
  expect(sections.map((heading) => heading.textContent)).toStrictEqual(["Graph", "Tasks against the clock", "Tasks 2"]);
  const order = [screen.getByRole("heading", { level: 1 }), line(), region("Run"), sections[0]];
  for (const [index, element] of order.slice(1).entries())
    expect(order[index].compareDocumentPosition(element) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  // The graph is lower here than on a flow's page, and opens on the task that the run's state is about.
  expect(await screen.findByTestId("graph")).toHaveAttribute("data-most", "320");
});

test("the line under the heading says what failed, and leads to that task's row", async () => {
  const failed = { state: TaskState.FAILED, attempt: 2, most: 2 };
  giveRun(
    {
      tasks: [
        { id: "double", ...failed },
        { id: "flaky", ...failed },
        { id: "total", state: TaskState.UPSTREAM_FAILED },
      ] as never,
      edges: [],
    },
    {
      state: RunState.FAILED,
      task: "double",
      agent: "agent-2",
      sinceMs: at(3, 11),
      endedMs: at(3, 11),
      remark: { why: { case: "failed", value: { reason: "exit code 1", attempts: 2 } } },
    } as never,
  );
  await show("/runs/7", "chain first");
  expect(line()).toHaveTextContent("double failed on agent-2 at 03:11:00. exit code 1. 1 more task failed.");
  const link = within(line()).getByRole("link", { name: "double" });
  expect(link).toHaveAttribute("href", "/runs/7#task-double");
  expect(await screen.findByTestId("graph")).toHaveAttribute("data-named", "double");
  await userEvent.click(link);
  await waitFor(() => expect(document.getElementById("row-of-double")).toHaveFocus());
});

test("the line keeps its place while there is nothing to say", async () => {
  giveRun();
  await show("/runs/7", "chain first");
  expect(line()).toBeEmptyDOMElement();
  const remark = { why: { case: "retryWait", value: { attempt: 2, reason: "no", retryMs: at(3, 13, 40) } } };
  giveRun({}, { task: "flaky", remark } as never);
  const words = "flaky waits. Attempt 2 failed: no. Retries at 03:13:40. As of 03:12:30.";
  await waitFor(() => expect(line().textContent).toBe(words));
});

// Running for 32 s at the answer's time.
const slow = { task: "slow", agent: "agent-1", rank: Rank.RUNNING, sinceMs: NOW - 32_000n } as never;

test("on a paused page the line of an unfinished run ends with its time, and that of an ended run does not", async () => {
  giveRun({}, slow);
  await show("/runs/7", "chain first");
  expect(line().textContent).toBe("slow runs on agent-1, for 32 s. As of 03:12:30.");
  giveRun({}, { state: RunState.FAILED, task: "flaky", sinceMs: at(3, 11), endedMs: at(3, 11) } as never);
  await waitFor(() => expect(line().textContent).toBe("flaky failed at 03:11:00."));
});

test("the line of a live page has no time, and gets its answer's once the page is old", async () => {
  changeSettings({ updates: 5000 });
  giveRun({}, slow);
  await show("/runs/7", "chain first");
  expect(line().textContent).toBe("slow runs on agent-1, for 32 s.");
  node.fails.getRun = Code.Unavailable;
  await again();
  await waitFor(() => expect(line().textContent).toBe("slow runs on agent-1, for 32 s. As of 03:12:30."));
});

test("the run's number and its key are copied by their buttons", async () => {
  const user = userEvent.setup();
  giveRun();
  await show("/runs/7", "chain first");
  const facts = region("Run");
  await user.click(within(facts).getByRole("button", { name: "Copy the run's number" }));
  expect(await navigator.clipboard.readText()).toBe("7");
  await user.click(within(facts).getByRole("button", { name: "Copy the key" }));
  expect(await navigator.clipboard.readText()).toBe("first");
  expect(
    within(facts)
      .getAllByRole("status")
      .map((status) => status.textContent),
  ).toContain("Copied");
});

test("a copy that the browser refuses says so", async () => {
  const user = userEvent.setup();
  giveRun();
  await show("/runs/7", "chain first");
  vi.spyOn(navigator.clipboard, "writeText").mockRejectedValue(new Error("not allowed"));
  await user.click(within(region("Run")).getByRole("button", { name: "Copy the key" }));
  expect(within(region("Run")).getByText("Not copied")).toHaveAttribute("role", "status");
});

// The lane's words are placed by the room there is: here the clock is told a width.
const measure = (width: number) =>
  vi.stubGlobal(
    "ResizeObserver",
    class {
      tell: ResizeObserverCallback;
      constructor(tell: ResizeObserverCallback) {
        this.tell = tell;
      }
      observe() {
        this.tell([{ contentRect: { width } } as ResizeObserverEntry], this as unknown as ResizeObserver);
      }
      disconnect() {}
    },
  );

// The line of now stands at four fifths of a run that goes on, and near the end of one that is over.
test.each<[string, number, RunState, string | undefined]>([
  ["after the line with 160px there", 860, RunState.RUNNING, "lane-note is-right"],
  ["before the line with less after it", 840, RunState.RUNNING, "lane-note is-before"],
  ["before the line with just enough there", 215, RunState.RUNNING, "lane-note is-before"],
  ["nowhere with less on both sides", 210, RunState.RUNNING, undefined],
  ["at the start once all is over", 860, RunState.FAILED, "lane-note is-left"],
])("a lane's words stand %s", async (_name, width, state, placed) => {
  measure(width);
  const ended = state === RunState.FAILED ? { endedMs: at(3, 12) } : {};
  giveRun(
    {
      tasks: [
        { id: "total", state: TaskState.PENDING, remark: { why: { case: "upstream", value: { tasks: ["x"] } } } },
      ] as never,
      edges: [],
    },
    { state, startedMs: at(3, 10, 42), ...ended } as never,
  );
  await show("/runs/7", "chain first");
  expect(diagram().querySelector(".lane-note")?.className).toBe(placed);
});

test("a lane with no mark and no remark says its state in a word", async () => {
  measure(860);
  giveRun({ tasks: [{ id: "total", state: TaskState.CANCELLED, attempt: 1 }] as never, edges: [] }, {
    state: RunState.RUNNING,
    startedMs: at(3, 10, 42),
  } as never);
  await show("/runs/7", "chain first");
  expect(diagram().querySelector(".lane-note")).toHaveTextContent("Cancelled");
  expect(within(diagram()).getByRole("img", { name: "total: Cancelled" })).toHaveAttribute("title", "Cancelled");
});

// A fitted axis goes 4% past the end: 32px of a lane that is 832px wide.
test.each([
  [830, "now at-edge"],
  [840, "now"],
])("the end's tag turns to the left of its line near the edge: a lane of %spx", async (width, classes) => {
  measure(width);
  giveRun({}, { state: RunState.FAILED, startedMs: at(3, 10, 42), endedMs: at(3, 12) } as never);
  await show("/runs/7", "chain first");
  expect(diagram().querySelector(".now")?.className).toBe(classes);
});

test("created and started in the same second are one fact", async () => {
  giveRun({}, { startedMs: at(3, 10, 42) + 300n } as never);
  await show("/runs/7", "chain first");
  expect(region("Run")).toHaveTextContent("Created and started03:10:42");
  expect(region("Run")).not.toHaveTextContent(/Created0|Started/);
});

const int = '{"kind":"int"}';
const sentence = "A new run of chain, on the flow's current version, with the parameters of run first.";
const manual = `${sentence} It is a manual run: it does not replace the scheduled one`;
const due = "2026-12-24T03:00:00Z";

async function runAgain() {
  await userEvent.click(button("Run again") as HTMLElement);
  return screen.findByRole("dialog", { name: "Run chain again" });
}
const chain = (params: object[] = []) => ({ flow: { id: "chain", active: true }, params });
const giveFlow = (params: object[] = []) =>
  queryClient.setQueryData(flowQuery("chain").queryKey, create(FlowPageSchema, { head: HEAD, ...chain(params) }));
const triggers = () => node.calls.filter((call) => call.startsWith("trigger "));
// The sentence under the title as it reads. Not the dialog's description: jsdom sets a space around each span there,
// which no browser does.
const noted = (dialog: HTMLElement) => within(dialog).getByText(/^A new run of/).textContent;

test("run again opens filled in with the run's values, and sends none that the flow declares no more", async () => {
  const nested = '{"a":[1,9007199254740993]}';
  giveRun({
    paramsJson: `{"day":"2026-12-24","n":3,"since":null,"extra":${nested},"seconds":20,"region":"north","mode":"fast","size":"xl"}`,
  });
  const page = create(FlowPageSchema, {
    head: HEAD,
    flow: { id: "chain", active: true },
    params: [
      { name: "day", typeJson: '{"kind":"date"}', defaultJson: '"2026-12-01"' },
      { name: "n", typeJson: int },
      { name: "since", typeJson: '{"kind":"optional","of":{"kind":"datetime"}}' },
      { name: "extra", typeJson: '{"kind":"json"}' },
      { name: "seconds", typeJson: int, defaultJson: "20" },
      { name: "size", typeJson: '{"kind":"enum","values":["s","m"]}', defaultJson: '"s"' },
      { name: "region", typeJson: '{"kind":"str"}' },
    ],
  });
  queryClient.setQueryData(flowQuery("chain").queryKey, page);
  await show("/runs/7", "chain first");
  const dialog = within(await runAgain());
  expect(dialog.getByText(/^A new run of/)).toHaveTextContent(sentence);
  // Keys are read letter by letter here as everywhere.
  expect(dialog.getByText("first")).toHaveClass("mono");
  expect(dialog.getByLabelText(/^region/)).toHaveValue("north");
  expect(dialog.getByLabelText(/^n/)).toHaveValue("3");
  expect(dialog.getByLabelText(/^since/)).toHaveValue("");
  expect(dialog.getByLabelText(/^extra/)).toHaveValue(nested);
  // Also where it is the flow's present default: the field holds what the run had.
  expect(dialog.getByLabelText(/^seconds/)).toHaveValue("20");
  expect(dialog.queryByText(/mode/)).toBeNull();
  expect(dialog.getByText(/not a choice/)).toHaveTextContent("size was xl, which is not a choice now.");
  const day = dialog.getByLabelText(/^day/);
  expect(day).toHaveValue("2026-12-24");
  expect(day).toHaveAccessibleDescription(/Sent as 2026-12-24\./);
  fireEvent.change(day, { target: { value: "2026-12-25" } });
  expect(day).toHaveAccessibleDescription(/Sent as 2026-12-25\./);
  const key = dialog.getByLabelText<HTMLInputElement>(/^Key/);
  expect(key).toHaveFocus();
  expect(key.value).toMatch(/^again-[0-9a-f]{12}$/);
  expect(key).toHaveClass("mono");
  await userEvent.click(dialog.getByRole("button", { name: "Run again" }));
  await waitFor(() =>
    expect(triggers()).toStrictEqual([
      `trigger chain ${key.value} {"day":"2026-12-25","n":3,"since":null,"extra":${nested},"seconds":20,"region":"north"}`,
    ]),
  );
});

test("run again keeps its key for as long as the dialog is open, and takes another the next time", async () => {
  giveRun({ paramsJson: "{}" });
  const page = create(FlowPageSchema, { head: HEAD, flow: { id: "chain", active: true } });
  queryClient.setQueryData(flowQuery("chain").queryKey, page);
  await show("/runs/7", "chain first");
  let dialog = within(await runAgain());
  const first = dialog.getByLabelText<HTMLInputElement>(/^Key/).value;
  await userEvent.click(dialog.getByRole("button", { name: "Close" }));
  expect(button("Run again")).toHaveFocus();
  dialog = within(await runAgain());
  const second = dialog.getByLabelText<HTMLInputElement>(/^Key/).value;
  expect(second).not.toBe(first);
  node.fails.trigger = Code.Unavailable;
  node.delay = 200;
  await userEvent.click(dialog.getByRole("button", { name: "Run again" }));
  // Said while the servers have not answered.
  expect(dialog.getByRole("button", { name: "Starting" })).toHaveAttribute("aria-disabled", "true");
  await dialog.findByText(/Triggering again with the same key is safe/);
  delete node.fails.trigger;
  await userEvent.click(dialog.getByRole("button", { name: "Run again" }));
  await waitFor(() => expect(triggers()).toStrictEqual(Array(2).fill(`trigger chain ${second} {}`)));
});

test("typing as the dialog opens replaces the key that was filled in", async () => {
  giveRun({ paramsJson: "{}" });
  giveFlow();
  await show("/runs/7", "chain first");
  const dialog = within(await runAgain());
  await userEvent.keyboard("mine");
  expect(dialog.getByLabelText(/^Key/)).toHaveValue("mine");
  await userEvent.click(dialog.getByRole("button", { name: "Run again" }));
  await waitFor(() => expect(triggers()).toStrictEqual(["trigger chain mine {}"]));
});

test.each<[string, RunInit, RunInit["run"], string]>([
  ["a run triggered by hand", {}, {}, sentence],
  ["a scheduled run without a partition", { trigger: "schedule" }, {}, `${manual}.`],
  [
    "a scheduled run whose key is its partition, as the schedule makes it",
    { trigger: "schedule", partition: due },
    { key: due } as never,
    `${manual}, and its tasks get no partition.`.replace("run first.", `run ${due}.`),
  ],
  [
    "a scheduled run whose key is not its partition",
    { trigger: "schedule", partition: due },
    {},
    `${manual}, and its tasks get no partition (the scheduled run's was ${due}).`,
  ],
  ["a run without a key", {}, { key: "" } as never, sentence.replace("run first.", "run 7.")],
])("run again says what %s gives", async (_name, more, row, said) => {
  giveRun(more, row);
  giveFlow();
  await show("/runs/7", `chain ${(row as { key?: string }).key ?? "first"}`.trim());
  const dialog = await runAgain();
  expect(noted(dialog)).toBe(said);
  expect(dialog).toHaveAccessibleDescription(/^A new run of chain, /);
  for (const value of within(dialog).queryAllByText(due)) expect(value).toHaveClass("mono");
});

test("run again takes the run as it was at the click, also when the flow is slow to answer", async () => {
  giveRun({ paramsJson: '{"n":3}' });
  node.answers.getFlow = chain([{ name: "n", typeJson: int }]);
  await show("/runs/7", "chain first");
  node.delay = 100;
  await userEvent.click(button("Run again") as HTMLElement);
  giveRun({ tasksKept: false, tasks: [], paramsJson: "" }, { key: "", state: RunState.SUCCEEDED } as never);
  await waitFor(() => expect(header()).toHaveTextContent("Run 7"));
  const dialog = await screen.findByRole("dialog", { name: "Run chain again" });
  expect(within(dialog).getByLabelText(/^n/)).toHaveValue("3");
  expect(noted(dialog)).toBe(sentence);
});

test("the dialog says with its name what was not carried over, and keeps the run it was opened from", async () => {
  const paramsJson = '{"day":"next Tuesday","note":"a\\nb","n":3}';
  giveRun({ paramsJson, trigger: "schedule", partition: due });
  const page = create(FlowPageSchema, {
    head: HEAD,
    flow: { id: "chain", active: true },
    params: [
      { name: "day", typeJson: '{"kind":"date"}', defaultJson: '"2026-12-01"' },
      { name: "note", typeJson: '{"kind":"str"}' },
      { name: "n", typeJson: int },
    ],
  });
  queryClient.setQueryData(flowQuery("chain").queryKey, page);
  await show("/runs/7", "chain first");
  await userEvent.click(button("Run again") as HTMLElement);
  const dialog = await screen.findByRole("dialog", { name: "Run chain again" });
  expect(noted(dialog)).toContain("with the parameters of run first.");
  expect(dialog).toHaveAccessibleDescription(/^A new run of chain, /);
  expect(dialog).toHaveAccessibleDescription(/day was next Tuesday, which is not a date\./);
  expect(dialog).toHaveAccessibleDescription(/note had several lines, which this field cannot hold\./);
  // Nothing is said to be sent that is not.
  expect(within(dialog).getByLabelText(/^day/)).toHaveAccessibleDescription(/Sent as YYYY-MM-DD\./);
  // The servers forget the run while the dialog is open, and with it its key, how it was made and what it was given.
  const forgotten = { tasksKept: false, tasks: [], paramsJson: "", trigger: "", partition: undefined };
  giveRun(forgotten, { key: "", state: RunState.SUCCEEDED } as never);
  await waitFor(() => expect(header()).toHaveTextContent("Run 7"));
  expect(noted(dialog)).toBe(`${manual}, and its tasks get no partition (the scheduled run's was ${due}).`);
  expect(within(dialog).getByLabelText(/^n\b/)).toHaveValue("3");
});

const quick = {
  tasks: [
    {
      id: "a",
      state: TaskState.SUCCEEDED,
      attempt: 1,
      spans: [span("a", SpanKind.SUCCEEDED, at(3, 5), at(3, 5) + 400n)],
    },
  ] as never,
  edges: [],
};

test("the clock of a run that ended fits the run", async () => {
  giveRun(quick, { state: RunState.SUCCEEDED, startedMs: at(3, 5), endedMs: at(3, 5) + 400n } as never);
  await show("/runs/7", "chain first");
  expect(diagram()).toHaveClass("is-ended");
  // 400 ms of five seconds.
  expect(diagram().querySelector<HTMLElement>(".lane .bar")?.style.width).toBe("8%");
  await userEvent.click(within(clock()).getByRole("button", { name: "10 min" }));
  expect(diagram()).not.toHaveClass("is-ended");
});

test("a run that ends while it is watched keeps its axis until the whole run is asked for again", async () => {
  giveRun({}, { startedMs: at(3, 10, 42) } as never);
  await show("/runs/7", "chain first");
  expect(diagram()).not.toHaveClass("is-ended");
  giveRun({}, { state: RunState.FAILED, startedMs: at(3, 10, 42), endedMs: at(3, 12) } as never);
  await waitFor(() => expect(header()).toHaveTextContent("Failed"));
  expect(diagram()).not.toHaveClass("is-ended");
  await userEvent.click(within(clock()).getByRole("button", { name: "Whole run" }));
  expect(diagram()).toHaveClass("is-ended");
});

test("a task's lane has its state's mark, and one with nothing to draw says why", async () => {
  giveRun(
    {
      tasks: [
        { id: "slow", state: TaskState.FAILED, attempt: 1, spans: [span("slow", SpanKind.FAILED, at(3, 1), at(3, 2))] },
        {
          id: "total",
          state: TaskState.UPSTREAM_FAILED,
          remark: { why: { case: "upstreamFailed", value: { tasks: ["slow"] } } },
        },
      ] as never,
      edges: [],
    },
    { state: RunState.FAILED, endedMs: at(3, 2) } as never,
  );
  await show("/runs/7", "chain first");
  const lane = within(clock()).getByRole("img", { name: "total: Upstream failed. slow failed, so this was not run." });
  expect(lane).toHaveTextContent("slow failed, so this was not run.");
  expect(lane).toHaveAttribute("title", "slow failed, so this was not run.");
  const marks = [...clock().querySelectorAll(".lane-row .label .state")];
  expect(marks.map((mark) => mark.getAttribute("title"))).toStrictEqual(["Failed", "Upstream failed"]);
  expect(marks.every((mark) => mark.getAttribute("aria-hidden") === "true" && mark.textContent === "")).toBe(true);
  expect(within(clock()).getByRole("link", { name: "total" })).toBeVisible();
});

test("a hidden tab of a run names the state of an answer that is fresh by the slow pace", async () => {
  changeSettings({ updates: 1000 });
  node.delay = 60_000;
  giveRun();
  await show("/runs/7", "chain first");
  act(() => focusManager.setFocused(false));
  // Twenty seconds on by the servers' clock: old by the chosen second, not by the hidden tab's fifteen.
  const later = NOW + 20_000n;
  act(() => noteAnswer(create(HeadSchema, { ...HEAD, nowMs: later, asOfMs: later })));
  giveRun({}, { state: RunState.FAILED, endedMs: NOW } as never);
  await waitFor(() => expect(document.title).toBe(tab("Failed: chain first")));
});

test("a task cancelled before it started says so in its lane and in its row", async () => {
  const tasks = [{ id: "total", state: TaskState.CANCELLED }];
  giveRun({ tasks, edges: [] } as never, { state: RunState.CANCELLED, endedMs: at(3, 5) } as never);
  await show("/runs/7", "chain first");
  const words = "Cancelled before it started.";
  expect(within(clock()).getByRole("img", { name: `total: Cancelled. ${words}` })).toHaveTextContent(words);
  expect(cells(within(region(/^Tasks \d/)).getByRole("table"))[0].at(-1)).toBe(words);
});

test("a sentence over many tasks names two of them, and its title names them all", async () => {
  const remark = { why: { case: "upstream", value: { tasks: ["a", "b", "c", "d"] } } };
  giveRun({ tasks: [{ id: "report", state: TaskState.PENDING, remark }], edges: [] } as never);
  await show("/runs/7", "chain first");
  const [short, full] = ["Waiting for a, b, and 2 more.", "Waiting for a, b, c, and d."];
  const lane = within(clock()).getByRole("img", { name: `report: Waiting. ${short}` });
  expect(lane).toHaveTextContent(short);
  expect(lane).toHaveAttribute("title", full);
  expect(within(region(/^Tasks \d/)).getByText(short)).toHaveAttribute("title", full);
});

const keyField = () => screen.getByRole("searchbox", { name: "Key or run number" });

test("a run is found by any part of its key as one types, and the key stands in the address", async () => {
  giveOverview(listed);
  await show("/runs", "Runs");
  // The first of the filters.
  expect(keyField().closest(".filters")?.querySelector("input, select")).toBe(keyField());
  // The scope is said beside the count while a key narrows it.
  expect(screen.queryByText("among the runs listed")).toBeNull();
  await userEvent.type(keyField(), "B");
  expect(names()).toStrictEqual(["chain b"]);
  expect(router.state.location.searchStr).toBe("?key=B");
  // A letter typed in the middle stays there, and so does the caret after it.
  await userEvent.type(keyField(), "{Backspace}ac");
  await userEvent.type(keyField(), "b", { initialSelectionStart: 1, initialSelectionEnd: 1 });
  expect(keyField()).toHaveValue("abc");
  expect((keyField() as HTMLInputElement).selectionStart).toBe(2);
  await userEvent.type(keyField(), "{Backspace>3}B");
  const counted = screen.getByRole("heading", { name: "Unfinished and latest ended 1" });
  expect(counted.parentElement).toHaveTextContent("among the runs listed");
  await userEvent.type(keyField(), "{Escape}");
  expect(keyField()).toHaveValue("");
  expect(names()).toHaveLength(4);
  expect(router.state.location.searchStr).toBe("");
});

test("the field follows the address when a link or the way back changes it", async () => {
  giveOverview(listed);
  await show("/runs?key=b", "Runs");
  expect(keyField()).toHaveValue("b");
  const areas = within(screen.getByRole("navigation", { name: "Areas" }));
  await userEvent.click(areas.getByRole("link", { name: "Runs" }));
  await waitFor(() => expect(keyField()).toHaveValue(""));
  expect(names()).toHaveLength(4);
  act(() => router.history.back());
  await waitFor(() => expect(keyField()).toHaveValue("b"));
  expect(names()).toStrictEqual(["chain b"]);
});

test("the way back and forward change the field also while it has the focus", async () => {
  giveOverview(listed);
  await show("/runs?key=b", "Runs");
  const areas = within(screen.getByRole("navigation", { name: "Areas" }));
  await userEvent.click(areas.getByRole("link", { name: "Runs" }));
  await waitFor(() => expect(keyField()).toHaveValue(""));
  act(() => keyField().focus());
  act(() => router.history.back());
  await waitFor(() => expect(keyField()).toHaveValue("b"));
  expect(names()).toStrictEqual(["chain b"]);
  expect(keyField()).toHaveFocus();
  act(() => router.history.forward());
  await waitFor(() => expect(keyField()).toHaveValue(""));
  expect(names()).toHaveLength(4);
});

test("a pasted key or number is found without the spaces around it", async () => {
  giveOverview(listed);
  await show("/runs", "Runs");
  act(() => keyField().focus());
  await userEvent.paste(" b ");
  expect(names()).toStrictEqual(["chain b"]);
  expect(router.state.location.searchStr).toBe("?key=b");
  await userEvent.clear(keyField());
  await userEvent.paste("81604378627 ");
  expect(screen.getByRole("link", { name: "Open run 81604378627" })).toBeVisible();
  // A space within a key is typed as any letter is.
  await userEvent.clear(keyField());
  await userEvent.type(keyField(), "my run");
  expect(keyField()).toHaveValue("my run");
});

test("a key with signs that an address has to encode is found, and comes back from the address", async () => {
  const key = "a b&c#d%e+f=g";
  giveOverview({ runs: [{ run: "5", flow: "chain", key, state: RunState.RUNNING }] });
  await show("/runs", "Runs");
  await userEvent.type(keyField(), key);
  expect(names()).toStrictEqual([`chain ${key}`]);
  const address = router.state.location.href;
  cleanup();
  await show(address, "Runs");
  expect(keyField()).toHaveValue(key);
  expect(names()).toStrictEqual([`chain ${key}`]);
});

test("digits that a listed key has narrow to it and offer no run of that number", async () => {
  giveOverview({ runs: [{ run: "5", flow: "chain", key: "123", state: RunState.RUNNING }] });
  await show("/runs", "Runs");
  await userEvent.type(keyField(), "123");
  expect(names()).toStrictEqual(["chain 123"]);
  expect(screen.queryByRole("link", { name: /^Open run/ })).toBeNull();
});

test("what narrowing gave is said once it has settled, and not for every letter", async () => {
  giveOverview(listed);
  await show("/runs", "Runs");
  const status = within(region(/^Unfinished and latest ended/)).getByRole("status");
  const heard: string[] = [];
  const observer = new MutationObserver(() => heard.push(status.textContent ?? ""));
  observer.observe(status, { childList: true, characterData: true, subtree: true });
  const said = (words: string) => waitFor(() => expect(status.textContent).toBe(words), { timeout: 3000 });
  await userEvent.type(keyField(), "2026-12-2");
  expect(status.textContent).toBe("");
  await said('0 runs shown. No listed run has a key with "2026-12-2".');
  expect(heard).toHaveLength(1);
  await userEvent.clear(keyField());
  await userEvent.type(keyField(), "81604378627");
  await said('0 runs shown. No listed run has a key with "81604378627". Open run 81604378627 is offered below.');
  await userEvent.clear(keyField());
  await userEvent.type(keyField(), "b");
  await said("1 run shown.");
  await userEvent.selectOptions(screen.getByRole("combobox", { name: "State" }), "Unfinished");
  await said('0 runs shown. With these filters no listed run has a key with "b".');
  await userEvent.click(screen.getByRole("button", { name: "Show all runs" }));
  await said("4 runs shown.");
  observer.disconnect();
  // An answer that changes the rows is nothing that was asked for: it is not read out.
  act(() => giveOverview({ runs: listed.runs?.slice(0, 1) }));
  await new Promise((resolve) => setTimeout(resolve, 700));
  expect(status.textContent).toBe("4 runs shown.");
});

test("a choice that gives the same words as the last one is told again", async () => {
  giveOverview(listed);
  await show("/runs", "Runs");
  const status = within(region(/^Unfinished and latest ended/)).getByRole("status");
  const heard: string[] = [];
  const observer = new MutationObserver(() => status.textContent && heard.push(status.textContent));
  observer.observe(status, { childList: true, characterData: true, subtree: true });
  const told = (times: number) => waitFor(() => expect(heard).toHaveLength(times), { timeout: 3000 });
  await userEvent.type(keyField(), "a");
  await told(1);
  await userEvent.clear(keyField());
  await userEvent.type(keyField(), "c");
  await told(2);
  observer.disconnect();
  expect(heard).toStrictEqual(["1 run shown.", "1 run shown."]);
});

test("what was said is taken away again, so that it does not stand beside other rows", async () => {
  giveOverview(listed);
  await show("/runs", "Runs");
  const status = within(region(/^Unfinished and latest ended/)).getByRole("status");
  vi.useFakeTimers();
  const pass = (milliseconds: number) => act(() => vi.advanceTimersByTimeAsync(milliseconds));
  fireEvent.change(keyField(), { target: { value: "b" } });
  await pass(500);
  expect(status.textContent).toBe("1 run shown.");
  // Long enough to be read out.
  await pass(4000);
  expect(status.textContent).toBe("1 run shown.");
  await pass(1000);
  expect(status.textContent).toBe("");
});

test("a key that no listed run has is said so, and digits offer the run of that number", async () => {
  giveOverview(listed);
  await show("/runs", "Runs");
  await userEvent.type(keyField(), "2026-12-2");
  expect(screen.getByText('No listed run has a key with "2026-12-2".')).toBeVisible();
  expect(screen.getByText(/Older runs are not kept yet\./)).toBeVisible();
  expect(screen.queryByRole("link", { name: /^Open run/ })).toBeNull();
  await userEvent.click(screen.getByRole("button", { name: "Show all runs" }));
  expect(names()).toHaveLength(4);
  expect(keyField()).toHaveValue("");
  // The button went with its sheet: the focus is where the next key is typed.
  expect(keyField()).toHaveFocus();
  await userEvent.type(keyField(), "81604378627");
  const open = screen.getByRole("link", { name: "Open run 81604378627" });
  expect(open).toHaveAttribute("href", "/runs/81604378627");
  // Under another filter the sentence says that there is one.
  await userEvent.selectOptions(screen.getByRole("combobox", { name: "Flow" }), "chain");
  expect(screen.getByText('With these filters no listed run has a key with "81604378627".')).toBeVisible();
});

test("a key of many digits in the address keeps every one of them", async () => {
  giveOverview(listed);
  await show("/runs?key=4294967301123456789", "Runs");
  expect(keyField()).toHaveValue("4294967301123456789");
  const open = screen.getByRole("link", { name: "Open run 4294967301123456789" });
  expect(open).toHaveAttribute("href", "/runs/4294967301123456789");
});

test("/ goes to the runs and puts the focus in the field, from a page that shows another thing", async () => {
  giveOverview(listed);
  giveRun();
  await show("/runs/7", "chain first");
  await userEvent.keyboard("/");
  await waitFor(() => expect(keyField()).toHaveFocus());
  expect(router.state.location.pathname).toBe("/runs");
  // In the field it is a character like any other.
  await userEvent.keyboard("a/b");
  expect(keyField()).toHaveValue("a/b");
});

test("/ keeps the focus in the field when the runs are there at once, and works on the runs' own page", async () => {
  giveOverview(listed);
  await show("/", "Overview");
  await userEvent.keyboard("/");
  await waitFor(() => expect(keyField()).toHaveFocus());
  // The page's heading takes the focus of a page change, but not from the field that was asked for.
  await new Promise((resolve) => setTimeout(resolve, 50));
  expect(keyField()).toHaveFocus();
  act(() => keyField().blur());
  await userEvent.keyboard("/");
  expect(keyField()).toHaveFocus();
  expect(keyField()).toHaveValue("");
});

test("/ is left alone while a field or a dialog has the focus, and with a modifier", async () => {
  giveOverview(listed);
  await show("/runs", "Runs");
  const state = screen.getByRole("combobox", { name: "State" });
  act(() => state.focus());
  await userEvent.keyboard("/");
  expect(state).toHaveFocus();
  act(() => state.blur());
  await userEvent.keyboard("{Control>}/{/Control}");
  expect(keyField()).not.toHaveFocus();
  const dialog = document.body.appendChild(document.createElement("dialog"));
  dialog.setAttribute("open", "");
  await userEvent.keyboard("/");
  expect(keyField()).not.toHaveFocus();
  dialog.remove();
  await userEvent.keyboard("/");
  expect(keyField()).toHaveFocus();
});

test("a held / does not go on into the field that it led to", async () => {
  giveOverview(listed);
  await show("/", "Overview");
  await userEvent.keyboard("/");
  await waitFor(() => expect(keyField()).toHaveFocus());
  // The same press, still down: the system repeats it, and the repeat is stopped. A press of its own types.
  expect(fireEvent.keyDown(keyField(), { key: "/", repeat: true })).toBe(false);
  expect(fireEvent.keyDown(keyField(), { key: "/" })).toBe(true);
});

test("/ is left alone in the menu, and with Alt or Meta", async () => {
  giveOverview(listed);
  await show("/", "Overview");
  await userEvent.keyboard("{Alt>}/{/Alt}{Meta>}/{/Meta}");
  await userEvent.click(screen.getByRole("button", { name: "Settings" }));
  act(() => screen.getByRole("menuitemradio", { name: "Dark" }).focus());
  await userEvent.keyboard("/");
  await new Promise((resolve) => setTimeout(resolve, 50));
  expect(router.state.location.pathname).toBe("/");
});

test("with shortcut keys off, / types a slash and does nothing else", async () => {
  changeSettings({ shortcuts: "off" });
  giveOverview(listed);
  await show("/", "Overview");
  await userEvent.keyboard("/");
  expect(router.state.location.pathname).toBe("/");
  await act(() => router.navigate({ to: "/runs" }));
  await screen.findByRole("heading", { level: 1, name: "Runs" });
  await userEvent.keyboard("/");
  expect(keyField()).not.toHaveFocus();
  expect(keyField()).not.toHaveAttribute("aria-keyshortcuts");
  await userEvent.type(keyField(), "/");
  expect(keyField()).toHaveValue("/");
  // Turned on again while the page is open, the key works at once.
  act(() => changeSettings({ shortcuts: "on" }));
  expect(keyField()).toHaveAttribute("aria-keyshortcuts", "/");
  act(() => keyField().blur());
  await userEvent.keyboard("/");
  expect(keyField()).toHaveFocus();
});

test("an ended run says when it ended and how long it took, where both were recorded", async () => {
  const over = { flow: "chain", state: RunState.SUCCEEDED };
  giveOverview({
    ended: [
      { ...over, run: "1", key: "a", startedMs: at(3, 3, 29), endedMs: at(3, 5) },
      { ...over, run: "2", key: "b", endedMs: at(3, 4) },
      { ...over, run: "3", key: "c", startedMs: at(3, 2), endedMs: at(3, 2) + 400n },
    ],
  });
  await show("/runs", "Runs");
  expect(cells(screen.getByRole("table")).map((row) => row[2])).toStrictEqual([
    "Ended 03:05:00, took 1 min 31 s",
    "Ended 03:04:00",
    "Ended 03:02:00, took 0.4 s",
  ]);
});

// Of history, what the stand-in node is told to answer. Without this it keeps none.
type Ended = NonNullable<OverviewInit["ended"]>;
function giveHistory(runs: Ended, more = false, history = {}) {
  node.answers.listEndedRuns = { history: { timeMs: at(3, 12, 29), nowMs: NOW, ...history }, runs, more };
}
const published: OverviewInit = { ...listed, flows: [{ id: "chain" }, { id: "orders" }, { id: "price_feed" }] };
const past = (run: string, key: string, endedMs: bigint, more = {}) => ({
  run,
  flow: "chain",
  key,
  state: RunState.SUCCEEDED,
  endedMs,
  ...more,
});

const asks = () => node.calls.filter((call) => call.startsWith("listEndedRuns"));
const main = () => screen.getByRole("main");
const section = () => region(/^Unfinished and/);
const title = () => within(main()).getByRole("heading", { level: 2 });
const older = () => within(main()).queryByRole("button", { name: /^(Older|Asking for older)$/ });
const says = (words: string | RegExp) => waitFor(() => expect(main()).toHaveTextContent(words));
const rows = (...expected: string[]) => waitFor(() => expect(names()).toStrictEqual(expected));
const options = (name: string) =>
  within(screen.getByRole("combobox", { name }))
    .getAllByRole("option")
    .map((option) => option.textContent);
const askAgain = () => act(() => queryClient.refetchQueries({ queryKey: ["history"] }));
// What a node whose history does not answer says.
const SILENT = "history did not answer";
const wait = (milliseconds: number) => act(() => new Promise((resolve) => setTimeout(resolve, milliseconds)));

test("ended runs come from history, under the unfinished ones, and the note says how far it has got", async () => {
  giveHistory(
    [
      past("2", "b", at(3, 5), { state: RunState.FAILED }),
      past("0", "z", at(3, 4), { flow: "orders" }),
      past("20", "last-week", at(1, 0), { state: RunState.CANCELLED }),
    ],
    false,
    { gaps: [{ toMs: at(0, 30) }] },
  );
  giveOverview(published);
  await show("/runs", "Runs");
  await rows("orders c", "chain a", "chain b", "orders z", "chain last-week");
  expect(title()).toHaveAccessibleName("Unfinished and ended 5");
  expect(main().querySelector(".note")?.textContent).toBe(
    "2 more unfinished runs are not listed: the servers list only so many. " +
      "Ended runs are from history, as of 03:12:30. " +
      "Runs that ended or were under way before 00:30:00 may be missing: the journal no longer had them.",
  );
  // Offered whether or not such a run is on the page, and every published flow.
  expect(options("State")).toStrictEqual([
    "All",
    "Unfinished",
    "Ended",
    "Running",
    "Queued",
    "Failed",
    "Succeeded",
    "Cancelled",
  ]);
  expect(options("Flow")).toStrictEqual(["All", "chain", "orders", "price_feed"]);
  expect(older()).toBeNull();
});

test("behind the node, history's time is that of its latest fact", async () => {
  giveHistory([past("2", "b", at(3, 5))], false, { seq: 4n });
  giveOverview(published, { seq: 5n });
  await show("/runs", "Runs");
  await says("Ended runs are from history, up to 03:12:29.");
});

test("the filters reach history and the address, and a key is asked for once it has been typed", async () => {
  giveHistory([]);
  giveOverview(published);
  await show("/runs", "Runs");
  await waitFor(() => expect(asks()).toStrictEqual(["listEndedRuns  [4,5,6]  "]));
  await userEvent.selectOptions(screen.getByRole("combobox", { name: "Flow" }), "chain");
  await userEvent.selectOptions(screen.getByRole("combobox", { name: "State" }), "Failed");
  await waitFor(() => expect(asks().at(-1)).toBe("listEndedRuns chain [5]  "));
  const before = asks().length;
  await userEvent.type(keyField(), "night");
  await waitFor(() => expect(asks().at(-1)).toBe("listEndedRuns chain [5] night "));
  // Not once for each letter.
  expect(asks()).toHaveLength(before + 1);
  expect(router.state.location.searchStr).toBe("?flow=chain&state=Failed&key=night");
  await says("History finds a key by its start, capitals counted; an unfinished run is found by any part of its key.");
  expect(screen.queryByText("among the runs listed")).toBeNull();

  // Only unfinished runs are asked for: history is left alone, and nothing is said of what it holds.
  await userEvent.selectOptions(screen.getByRole("combobox", { name: "State" }), "Running");
  await userEvent.clear(keyField());
  await wait(400);
  expect(asks()).toHaveLength(before + 1);
  expect(main()).toHaveTextContent('No listed run of flow chain is in the state "Running".');
  expect(main()).not.toHaveTextContent(/history|Older|Waiting for/i);
  // As by a link to the same filter: history's rows are no part of this list.
  expect(title()).toHaveAccessibleName("Unfinished and latest ended 0");
  expect(options("State")).toContain("Failed");
  await userEvent.type(keyField(), "second");
  expect(screen.getByText("among the runs listed")).toBeVisible();
  expect(main().querySelector(".sheet strong")?.textContent).toBe(
    'With these filters no listed run has a key with "second".',
  );
});

test("a link to unfinished runs asks history nothing and claims nothing of older ones", async () => {
  giveOverview(listed);
  await show("/runs?state=Running", "Runs");
  await wait(20);
  expect(asks()).toStrictEqual([]);
  expect(main()).not.toHaveTextContent(/history|Older runs/i);
  expect(title()).toHaveAccessibleName("Unfinished and latest ended 1");
});

test("an end that history has takes a run off the unfinished ones, and one it lacks yet comes from the node", async () => {
  giveHistory([past("1", "a", at(3, 6))], false, { timeMs: at(3, 6) });
  giveOverview({
    runs: [{ run: "1", flow: "chain", key: "a", state: RunState.RUNNING }],
    ended: [past("9", "just-now", at(3, 12))],
  });
  await show("/runs", "Runs");
  await rows("chain just-now", "chain a");
  expect(cells(screen.getByRole("table")).map((row) => row[1])).toStrictEqual(["Succeeded", "Succeeded"]);
});

test("Older asks before the last row of history, adds its rows, takes the focus to them and then goes", async () => {
  giveHistory([past("30", "e", at(2, 50)), past("29", "d", at(2, 40))], true);
  giveOverview({});
  await show("/runs", "Runs");
  await rows("chain e", "chain d");
  expect(title()).toHaveAccessibleName("Unfinished and ended 2 and older");
  giveHistory([past("7", "c", at(2, 30)), past("6", "b", at(2, 20))]);
  act(() => older()?.focus());
  await userEvent.keyboard("{Enter}");
  await rows("chain e", "chain d", "chain c", "chain b");
  expect(asks().at(-1)).toBe(`listEndedRuns  [4,5,6]  ${at(2, 40)}/29`);
  await waitFor(() => expect(screen.getByRole("link", { name: "chain c" })).toHaveFocus());
  expect(older()).toBeNull();
  expect(title()).toHaveAccessibleName("Unfinished and ended 4");
  const status = within(section()).getByRole("status");
  await waitFor(() => expect(status).toHaveTextContent("4 runs shown."), { timeout: 3000 });
});

test("while older runs are out the button waits, and a reader who went on keeps the focus", async () => {
  giveHistory([past("30", "e", at(2, 50))], true);
  giveOverview({});
  await show("/runs", "Runs");
  await rows("chain e");
  giveHistory([past("7", "c", at(2, 30))]);
  node.delay = 500;
  await userEvent.click(older() as HTMLElement);
  await waitFor(() => expect(older()).toHaveAttribute("aria-disabled", "true"));
  expect(older()).toHaveTextContent("Asking for older");
  await userEvent.click(older() as HTMLElement);
  act(() => keyField().focus());
  await waitFor(() => expect(names()).toStrictEqual(["chain e", "chain c"]), { timeout: 3000 });
  expect(asks()).toHaveLength(2);
  expect(keyField()).toHaveFocus();
});

test("a run that ended between the reading of two pages is on neither, and comes from the node", async () => {
  giveHistory([past("30", "e", at(2, 50))], true, { timeMs: at(3, 0) });
  giveOverview({ ended: [past("40", "between", at(3, 5))] });
  await show("/runs", "Runs");
  await rows("chain between", "chain e");
  giveHistory([past("7", "c", at(2, 30))], false, { timeMs: at(3, 12) });
  await userEvent.click(older() as HTMLElement);
  await rows("chain between", "chain e", "chain c");
});

test("a second page stops the asking, and the ends that the node lists still come on top", async () => {
  vi.useFakeTimers({ shouldAdvanceTime: true });
  changeSettings({ updates: 1000 });
  giveHistory([past("30", "e", at(2, 50))], true);
  giveOverview({});
  await show("/runs", "Runs");
  await rows("chain e");
  const pass = (milliseconds: number) => act(() => vi.advanceTimersByTimeAsync(milliseconds));
  await pass(5000);
  expect(asks()).toHaveLength(2);
  giveHistory([past("7", "c", at(2, 30))]);
  fireEvent.click(older() as HTMLElement);
  await rows("chain e", "chain c");
  node.answers.getOverview = { ended: [past("41", "since", at(3, 12, 40))] };
  await pass(20_000);
  act(() => changeSettings({ updates: 2000 }));
  await pass(20_000);
  expect(asks()).toHaveLength(3);
  await rows("chain since", "chain e", "chain c");
});

test("a node that keeps no history says that older runs are not kept", async () => {
  giveOverview(listed);
  await show("/runs", "Runs");
  await says("Older runs are not kept yet.");
  expect(title()).toHaveAccessibleName("Unfinished and latest ended 4");
  expect(older()).toBeNull();
  // A choice does not make it wait to be told again.
  await userEvent.selectOptions(screen.getByRole("combobox", { name: "Flow" }), "chain");
  expect(main()).toHaveTextContent("Older runs are not kept yet.");
  expect(main()).not.toHaveTextContent("Waiting for history.");
});

test("until history answers the page is as without it, and says that it waits", async () => {
  node.delay = 60_000;
  giveOverview(listed);
  await show("/runs", "Runs");
  await says("Waiting for history.");
  expect(title()).toHaveAccessibleName("Unfinished and latest ended 4");
  expect(names()).toHaveLength(4);
  expect(main()).not.toHaveTextContent("Older runs are not kept yet.");
});

test("history that does not answer is said to, and the bar stays live", async () => {
  changeSettings({ updates: 5000 });
  node.says = SILENT;
  node.fails = { listEndedRuns: Code.Unavailable };
  giveOverview(listed);
  await show("/runs", "Runs");
  await says("History does not answer, so older runs are missing.");
  expect(title()).toHaveAccessibleName("Unfinished and latest ended 4");
  expect(screen.getByRole("banner")).toHaveTextContent("Live from server-1");
  // While it is asked again it has not answered either.
  node.delay = 60_000;
  act(() => void queryClient.refetchQueries({ queryKey: ["history"] }));
  await wait(20);
  expect(main()).toHaveTextContent("History does not answer, so older runs are missing.");
  await userEvent.selectOptions(screen.getByRole("combobox", { name: "Flow" }), "chain");
  // Of the new filter it has said nothing yet.
  expect(main()).toHaveTextContent("Waiting for history.");
});

test("rows that history gave stay when it stops answering, dated by what it held", async () => {
  changeSettings({ updates: 5000 });
  giveHistory([past("20", "old", at(1, 0))], true);
  giveOverview({});
  await show("/runs", "Runs");
  await rows("chain old");
  node.says = SILENT;
  node.fails = { listEndedRuns: Code.Unavailable };
  await askAgain();
  await says("History does not answer. Its runs are as of 03:12:30.");
  expect(names()).toStrictEqual(["chain old"]);
  expect(title()).toHaveAccessibleName("Unfinished and ended 1 and older");
  expect(screen.getByRole("banner")).toHaveTextContent("Live from server-1");
  // Older can be pressed again: nothing moved, and no focus was taken anywhere.
  await userEvent.click(older() as HTMLElement);
  await waitFor(() => expect(asks()).toHaveLength(3));
  expect(older()).toHaveFocus();
  node.fails = {};
  await askAgain();
  await says("Ended runs are from history, as of 03:12:30.");
});

test("with history kept and no run anywhere it is history that holds none", async () => {
  giveHistory([]);
  giveOverview({ flows: [{ id: "chain" }] });
  await show("/runs", "Runs");
  await says("No run is unfinished, and history holds none that ended.");
  expect(screen.queryByRole("button", { name: "Show all runs" })).toBeNull();
  // Of a filter that history has not answered yet nothing is said to be missing.
  node.delay = 500;
  await userEvent.selectOptions(screen.getByRole("combobox", { name: "Flow" }), "chain");
  expect(main().querySelector(".sheet")).toHaveTextContent(/^Waiting for history\.$/);
  await waitFor(() => expect(main()).toHaveTextContent("No run of flow chain is listed."), { timeout: 3000 });
  expect(screen.getByRole("button", { name: "Show all runs" })).toBeVisible();
});

test("a key that history refuses is no history that fails", async () => {
  node.fails = { listEndedRuns: Code.InvalidArgument };
  giveOverview(listed);
  await show("/runs?key=b", "Runs");
  await wait(20);
  expect(asks()).toHaveLength(1);
  expect(main()).not.toHaveTextContent(/history|Older runs/i);
  expect(names()).toStrictEqual(["chain b"]);
});

test("the count of what a choice gave is said once history has answered it", async () => {
  giveHistory([]);
  giveOverview(published);
  await show("/runs", "Runs");
  await says("Ended runs are from history");
  giveHistory([past("20", "old", at(1, 0))]);
  // Longer than the pause after which a count is said.
  node.delay = 900;
  const status = within(section()).getByRole("status");
  const heard: string[] = [];
  const observer = new MutationObserver(() => status.textContent && heard.push(status.textContent));
  observer.observe(status, { childList: true, characterData: true, subtree: true });
  await userEvent.selectOptions(screen.getByRole("combobox", { name: "State" }), "Succeeded");
  await waitFor(() => expect(heard).not.toHaveLength(0), { timeout: 3000 });
  observer.disconnect();
  expect(heard).toStrictEqual(["1 run shown."]);
});

test("a filter that history does not answer borrows no rows from the one before", async () => {
  giveHistory([past("30", "failed", at(2, 50), { state: RunState.FAILED })]);
  giveOverview({ ended: [past("31", "fine", at(2, 55))] });
  await show("/runs?state=Failed", "Runs");
  await rows("chain failed");
  node.says = SILENT;
  node.fails = { listEndedRuns: Code.Unavailable };
  await userEvent.selectOptions(screen.getByRole("combobox", { name: "State" }), "All");
  await says("History does not answer, so older runs are missing.");
  // As without history: the run that the node lists is there, though it ended before the time history had got to.
  expect(names()).toStrictEqual(["chain fine"]);
  expect(title()).toHaveAccessibleName("Unfinished and latest ended 1");
});

test("asking a silent history again changes nothing on the page and says no count again", async () => {
  giveHistory([]);
  giveOverview({ flows: [{ id: "chain" }] });
  await show("/runs", "Runs");
  await says("Ended runs are from history");
  node.says = SILENT;
  node.fails = { listEndedRuns: Code.Unavailable };
  await userEvent.selectOptions(screen.getByRole("combobox", { name: "Flow" }), "chain");
  await says("History does not answer");
  const status = within(section()).getByRole("status");
  await waitFor(() => expect(status).toHaveTextContent("0 runs shown."), { timeout: 3000 });
  const heard: string[] = [];
  const observer = new MutationObserver(() => status.textContent && heard.push(status.textContent));
  observer.observe(status, { childList: true, characterData: true, subtree: true });
  const page = () => [main().querySelector(".sheet")?.textContent, main().querySelector(".note")?.textContent];
  const before = page();
  node.delay = 200;
  act(() => void queryClient.refetchQueries({ queryKey: ["history"] }));
  await wait(50);
  expect(page()).toStrictEqual(before);
  // Longer than the answer takes and the pause after which a count is said.
  await wait(900);
  observer.disconnect();
  expect(page()).toStrictEqual(before);
  expect(heard).toStrictEqual([]);
});

// An ended run that has the typed text within its key, and not at its start: history does not find it.
const within_ = { ended: [past("31", "a-second", at(2, 55))] };

test.each([
  [
    "",
    'No listed unfinished run has a key with "second", and history finds no ended run whose key starts with it, capitals counted.',
  ],
  [
    "&flow=chain",
    'With these filters no listed unfinished run has a key with "second", and history finds no ended run whose key starts with it, capitals counted.',
  ],
  ["&state=ended", 'With these filters history finds no ended run whose key starts with "second", capitals counted.'],
  // History is not asked of these, and the node's runs are searched as ever.
  ["&state=Running", 'With these filters no listed run has a key with "second".'],
])("an empty list of a key says what was searched, with %j", async (more, words) => {
  giveHistory([]);
  giveOverview(within_);
  await show(`/runs?key=second${more}`, "Runs");
  await waitFor(() => expect(main().querySelector(".sheet strong")?.textContent).toBe(words));
});

test("what was searched for a typed key is read out too", async () => {
  giveHistory([]);
  giveOverview(within_);
  await show("/runs", "Runs");
  await says("Ended runs are from history");
  await userEvent.type(keyField(), "second");
  const status = within(section()).getByRole("status");
  await waitFor(() => expect(status).toHaveTextContent("history finds no ended run whose key starts with it"), {
    timeout: 3000,
  });
});

const OLDER_FAILED = "Older runs could not be fetched. Press Older to try again.";
const spoken = () => within(section()).getByRole("status");

test("a failed Older is said and read out, the rows stay, and it can be pressed again", async () => {
  giveHistory([past("30", "e", at(2, 50))], true);
  giveOverview({});
  await show("/runs", "Runs");
  await rows("chain e");
  node.says = SILENT;
  node.fails = { listEndedRuns: Code.Unavailable };
  await userEvent.click(older() as HTMLElement);
  await waitFor(() => expect(spoken().textContent).toBe(OLDER_FAILED), { timeout: 3000 });
  expect(main().querySelector(".note")).toHaveTextContent(OLDER_FAILED);
  expect(main()).not.toHaveTextContent("History does not answer");
  expect(names()).toStrictEqual(["chain e"]);
  expect(older()).toHaveFocus();
  // Pressed again with the same end, it is read out again.
  await waitFor(() => expect(spoken().textContent).toBe(""), { timeout: 6000 });
  await userEvent.click(older() as HTMLElement);
  await waitFor(() => expect(spoken().textContent).toBe(OLDER_FAILED), { timeout: 3000 });
}, 15_000);

test("with two pages a failed Older leaves no word that history is silent, and the next one clears it", async () => {
  giveHistory([past("30", "e", at(2, 50))], true);
  giveOverview({});
  await show("/runs", "Runs");
  await rows("chain e");
  giveHistory([past("7", "c", at(2, 30))], true);
  await userEvent.click(older() as HTMLElement);
  await rows("chain e", "chain c");
  node.says = SILENT;
  node.fails = { listEndedRuns: Code.Unavailable };
  await userEvent.click(older() as HTMLElement);
  await says(OLDER_FAILED);
  // History is back. Nothing asks it again, and nothing on the page says that it does not answer.
  node.fails = {};
  expect(main()).not.toHaveTextContent("History does not answer");
  giveHistory([past("6", "b", at(2, 20))]);
  await userEvent.click(older() as HTMLElement);
  await rows("chain e", "chain c", "chain b");
  expect(main()).not.toHaveTextContent(OLDER_FAILED);
  await says("Ended runs are from history");
});

test("asking again after a failed Older does not say that history is silent while it answers", async () => {
  giveHistory([past("30", "e", at(2, 50))], true);
  giveOverview({});
  await show("/runs", "Runs");
  await rows("chain e");
  node.says = SILENT;
  node.fails = { listEndedRuns: Code.Unavailable };
  await userEvent.click(older() as HTMLElement);
  await says(OLDER_FAILED);
  node.fails = {};
  node.delay = 300;
  act(() => void queryClient.refetchQueries({ queryKey: ["history"] }));
  await wait(50);
  expect(main()).not.toHaveTextContent("History does not answer");
  await waitFor(() => expect(main()).not.toHaveTextContent(OLDER_FAILED), { timeout: 3000 });
});

test("a widened filter does not pass for the whole answer while history has not given one", async () => {
  giveHistory([past("30", "failed", at(2, 50), { state: RunState.FAILED })]);
  giveOverview({});
  await show("/runs?state=Failed", "Runs");
  await rows("chain failed");
  node.delay = 500;
  await userEvent.selectOptions(screen.getByRole("combobox", { name: "State" }), "All");
  expect(names()).toStrictEqual(["chain failed"]);
  expect(main().querySelector(".note")?.textContent).toBe("Waiting for history.");
  await waitFor(() => expect(main()).toHaveTextContent("Ended runs are from history"), { timeout: 3000 });
});

test("a history that holds nothing yet claims none of the ended runs on the page", async () => {
  giveHistory([], false, { timeMs: 0n });
  giveOverview({ ended: [past("31", "fine", at(2, 55))] }, { seq: 5n });
  await show("/runs", "Runs");
  await says("History has not caught up yet.");
  expect(names()).toStrictEqual(["chain fine"]);
  expect(main()).not.toHaveTextContent(/holds nothing|are from history/);
});

test("a node that is gone is not told as a history that does not answer", async () => {
  changeSettings({ updates: 0 });
  giveHistory([past("30", "e", at(2, 50))]);
  giveOverview({ flows: [{ id: "chain" }] });
  await show("/runs", "Runs");
  await rows("chain e");
  // Only history is asked while updates are paused: nobody is reached, and no server has said anything.
  node.down = true;
  await askAgain();
  await says("The call for ended runs got no answer. The ended runs are as of 03:12:30.");
  await userEvent.selectOptions(screen.getByRole("combobox", { name: "Flow" }), "chain");
  await says("The call for ended runs got no answer, so older runs are missing.");
  expect(main()).not.toHaveTextContent("History does not answer");
  // The bar's own rule is as it was: history's calls say nothing of the node.
  expect(screen.getByRole("banner")).toHaveTextContent("Paused");
});

test("one call to history that gets no answer is not told of a server that answers the others", async () => {
  changeSettings({ updates: 5000 });
  // No server's words come with it, as when the call is lost on the way.
  node.fails = { listEndedRuns: Code.Unavailable };
  giveOverview(listed);
  await show("/runs", "Runs");
  await says("The call for ended runs got no answer, so older runs are missing.");
  expect(screen.getByRole("banner")).toHaveTextContent("Live from server-1");
  expect(main()).not.toHaveTextContent(/is not answering|does not answer/);
});

test("no count is read out before history has first answered", async () => {
  node.delay = 900;
  giveHistory([past("20", "old", at(1, 0)), past("19", "older", at(0, 50))]);
  giveOverview(published);
  await show("/runs", "Runs");
  const heard: string[] = [];
  const observer = new MutationObserver(() => spoken().textContent && heard.push(spoken().textContent as string));
  observer.observe(spoken(), { childList: true, characterData: true, subtree: true });
  await userEvent.selectOptions(screen.getByRole("combobox", { name: "Flow" }), "chain");
  await waitFor(() => expect(heard).not.toHaveLength(0), { timeout: 4000 });
  observer.disconnect();
  expect(heard).toStrictEqual(["3 runs shown."]);
});

test("a run's number is offered while history has not answered", async () => {
  giveHistory([]);
  giveOverview(published);
  await show("/runs", "Runs");
  await says("Ended runs are from history");
  node.delay = 60_000;
  await userEvent.type(keyField(), "81604378627");
  expect(main().querySelector(".sheet")).toHaveTextContent("Waiting for history.");
  // Said once: the note does not repeat what the sheet says.
  expect(within(section()).getAllByText(/Waiting for history/)).toHaveLength(1);
  expect(screen.getByRole("link", { name: "Open run 81604378627" })).toBeVisible();
});

// Back at a filter, its rows are held from before, and its query is a new one that has no answer yet.
test.each(["Unfinished", "All"])("a filter come back to by way of %s is waited for anew", async (between) => {
  giveHistory([past("30", "failed", at(2, 50), { state: RunState.FAILED })], true);
  giveOverview({});
  await show("/runs?state=Failed", "Runs");
  await rows("chain failed");
  node.delay = 500;
  const state = screen.getByRole("combobox", { name: "State" });
  await userEvent.selectOptions(state, between);
  await userEvent.selectOptions(state, "Failed");
  expect(main().querySelector(".note")?.textContent).toBe("Waiting for history.");
  await waitFor(() => expect(older()).not.toBeNull(), { timeout: 3000 });
});

test("after a failed Older a choice that asks history the same reads out its count and drops the sentence", async () => {
  giveHistory([past("30", "e", at(2, 50))], true);
  giveOverview({});
  await show("/runs", "Runs");
  await rows("chain e");
  node.says = SILENT;
  node.fails = { listEndedRuns: Code.Unavailable };
  await userEvent.click(older() as HTMLElement);
  await waitFor(() => expect(spoken().textContent).toBe(OLDER_FAILED), { timeout: 3000 });
  await userEvent.selectOptions(screen.getByRole("combobox", { name: "State" }), "ended");
  await waitFor(() => expect(spoken().textContent).toBe("1 run shown."), { timeout: 3000 });
  expect(main()).not.toHaveTextContent(OLDER_FAILED);
  // The press failed, and that is all that history was asked: it is not silent for it.
  expect(main()).not.toHaveTextContent("History does not answer");
  // A press that fails after the choice is told again.
  await userEvent.click(older() as HTMLElement);
  await says(OLDER_FAILED);
}, 10_000);

// A run that ended, as history answers for it: `flaky` was lost, failed outside its own code, then in it.
const attempt = (number: number, from: bigint, to: bigint, more = {}) => ({
  task: "flaky",
  attempt: number,
  agent: "agent-2",
  kind: SpanKind.FAILED,
  fromMs: from,
  toMs: to,
  ...more,
});
const tried = [
  attempt(1, at(3, 1, 0), at(3, 1, 30), { failedBy: FailedBy.LOST }),
  attempt(2, at(3, 2, 0), at(3, 2, 30), { failedBy: FailedBy.PLATFORM }),
  attempt(3, at(3, 3, 0), at(3, 5, 0), { failedBy: FailedBy.TASK, reason: "ValueError: no price" }),
];
function givePast(attemptsLeftOut = 0, spans: object[] = tried) {
  const why = { case: "failed" as const, value: { reason: "ValueError: no price", attempts: 3 } };
  node.answers.getPastRun = {
    history: { node: "server-1", nowMs: NOW, timeMs: at(3, 12, 29) },
    attemptsLeftOut,
    page: {
      run: {
        run: "7",
        flow: "chain",
        key: "first",
        state: RunState.FAILED,
        createdMs: at(3, 0),
        startedMs: at(3, 0),
        endedMs: at(3, 5),
        sinceMs: at(3, 5),
        task: "flaky",
        remark: { why },
        rank: Rank.ENDED,
      },
      version: "f4017147ad3d5c0b",
      trigger: "manual",
      paramsJson: '{"n":3}',
      tasksKept: true,
      tasks: [
        { id: "double", state: TaskState.SUCCEEDED, attempt: 1, most: 3, sinceMs: at(3, 0, 50) },
        {
          id: "flaky",
          state: TaskState.FAILED,
          attempt: 3,
          most: 3,
          userFailures: 1,
          platformFailures: 2,
          sinceMs: at(3, 5),
          remark: { why },
          spans,
        },
      ],
      edges: [{ from: "double", to: "flaky" }],
    },
  };
}

const pastAsks = () => node.calls.filter((call) => call.startsWith("getPastRun"));
const bar = () => screen.getByRole("banner");
// The history page of run 7, which the node does not know.
async function showPast() {
  node.fails.getRun = Code.NotFound;
  await show("/runs/7", "chain first");
}
const flaky = () => within(screen.getByRole("table")).getByRole("row", { name: /^flaky/ });
const lines = () =>
  within(flaky())
    .queryAllByRole("listitem")
    .map((item) => item.textContent);
// A page that names a date writes it before the time.
const time = (clock: string) => `(\\d{4}-\\d\\d-\\d\\d )?${clock}`;

test("run again on history's page opens filled in from what history holds", async () => {
  givePast();
  giveFlow([{ name: "n", typeJson: int }]);
  await showPast();
  const dialog = await runAgain();
  expect(within(dialog).getByLabelText(/^n/)).toHaveValue("3");
  expect(noted(dialog)).toBe(sentence);
});

test("a run that the node does not know is shown from history, with every attempt on the clock and in words", async () => {
  givePast();
  await showPast();
  expect(within(header()).getByText("Failed")).toBeVisible();
  expect(button("Run again")).not.toBeNull();
  expect(button("Cancel run")).toBeNull();
  expect(main()).toHaveTextContent("From history.");
  expect(main()).not.toHaveTextContent(/has not been refreshed|This server knows no run/);
  expect(region("Run")).toHaveTextContent("Parametersn = 3Run7");
  expect(await screen.findByTestId("graph")).toHaveTextContent("7: double flaky");
  expect(screen.getByTestId("graph")).toHaveAttribute("data-frozen", "false");
  expect(region("Tasks against the clock")).toHaveTextContent(
    "The line stands where the run ended. Every attempt that ran is drawn, from history.",
  );
  expect(document.querySelectorAll(".bar-fail:not(.swatch)")).toHaveLength(3);
  const summary = within(flaky()).getByText("3 attempts").closest("summary") as HTMLElement;
  expect(summary).toHaveTextContent("3 attempts of flaky");
  expect(summary.closest("details")).not.toHaveAttribute("open");
  await userEvent.click(summary);
  expect(summary.closest("details")).toHaveAttribute("open");
  expect(lines()).toStrictEqual([
    expect.stringMatching(/^flaky, attempt 1 on agent-2: failed at .*, lost: its agent stopped answering$/),
    expect.stringMatching(
      /^flaky, attempt 2 on agent-2: failed at .*, outside the task's own code, reason not recorded$/,
    ),
    expect.stringMatching(/^flaky, attempt 3 on agent-2: failed at .*, in the task's own code, ValueError: no price$/),
  ]);
  // The same words on the clock.
  expect(
    screen.getByRole("img", { name: /^flaky: Failed\. flaky, attempt 3 on agent-2: .*ValueError: no price$/ }),
  ).toBeVisible();
  expect(node.calls).toContain("getPastRun 7");
});

test("a run whose tasks the node does not have is shown from history, and the bar goes on with the node's answer", async () => {
  changeSettings({ updates: 5000 });
  givePast();
  giveEnded();
  await show("/runs/7", "Run 7");
  await screen.findByRole("heading", { level: 1, name: "chain first" });
  expect(main()).toHaveTextContent("From history.");
  expect(main()).not.toHaveTextContent("Its tasks are not kept yet");
  expect(button("Run again")).not.toBeNull();
  expect(lines()).toHaveLength(3);
  expect(bar()).toHaveTextContent("Live from server-1");
});

test("where history's page cannot trigger for want of the node, it says why as a live page does", async () => {
  changeSettings({ updates: 5000 });
  givePast();
  giveEnded();
  await show("/runs/7", "Run 7");
  await screen.findByRole("heading", { level: 1, name: "chain first" });
  expect(main()).not.toHaveTextContent("has not been refreshed");
  node.down = true;
  await again();
  await says(new RegExp(`This page has not been refreshed since ${time("03:12:30")}\\.`));
  expect(button("Run again")).toHaveAttribute("aria-disabled", "true");
  // History's part of the page stands.
  expect(main()).toHaveTextContent("From history.");
});

test("history is not asked while the node has the run's tasks", async () => {
  changeSettings({ updates: 1000 });
  giveRun();
  await show("/runs/7", "chain first");
  await wait(20);
  expect(pastAsks()).toHaveLength(0);
});

test("history is asked once where it answers with the run, also when the interval is changed", async () => {
  vi.useFakeTimers({ shouldAdvanceTime: true });
  changeSettings({ updates: 1000 });
  givePast();
  await showPast();
  const pass = (milliseconds: number) => act(() => vi.advanceTimersByTimeAsync(milliseconds));
  await pass(5000);
  act(() => changeSettings({ updates: 2000 }));
  await pass(10_000);
  act(() => focusManager.setFocused(false));
  act(() => focusManager.setFocused(true));
  await pass(100);
  expect(pastAsks()).toHaveLength(1);
});

// The bar says of the node what it has heard of it, and nothing of a page that holds nothing of the node's.
test("over a page of history alone the bar names no leader, no age and no live data", async () => {
  vi.useFakeTimers({ shouldAdvanceTime: true });
  changeSettings({ updates: 1000 });
  givePast();
  // As reached from another page: a head has been heard.
  await showPast();
  await act(() => vi.advanceTimersByTimeAsync(10_000));
  expect(bar()).toHaveTextContent("Answering");
  expect(bar()).not.toHaveTextContent(/Live|old|Leader|server-/);
  // The node is still asked, and is told of as ever.
  node.down = true;
  await act(() => vi.advanceTimersByTimeAsync(2000));
  expect(bar()).toHaveTextContent("Not answering");
  expect(bar()).not.toHaveTextContent(/old|history/i);
  expect(main()).toHaveTextContent("From history.");
});

const NOT_KEPT_PAGE = "This run ended. Its tasks are not kept yet.";
const UNREADABLE = "this server cannot read what history holds of this run";
const CANNOT_READ = "This server cannot read what history holds of this run. A newer server can.";
const UNBUILT = "the page could not be built";
const CANNOT_BUILD = "This server could not build this run's page from what history holds.";
const NO_RUN =
  "This server knows no run 7: it never existed, it ended before this server started, or this server no longer remembers it.";

test.each<[string, "ended" | "unknown", Code, string, string, "again" | "once"]>([
  [
    "history is silent",
    "ended",
    Code.Unavailable,
    SILENT,
    "This run ended, and history does not answer, so its tasks cannot be shown.",
    "again",
  ],
  [
    "history is silent",
    "unknown",
    Code.Unavailable,
    SILENT,
    "This server knows no run 7, and history does not answer.",
    "again",
  ],
  ["history cannot be read here", "ended", Code.Unavailable, UNREADABLE, CANNOT_READ, "once"],
  ["history cannot be read here", "unknown", Code.Unavailable, UNREADABLE, CANNOT_READ, "once"],
  // History answered: it is the server that could not make a page of it.
  ["the page cannot be built", "ended", Code.Internal, UNBUILT, CANNOT_BUILD, "again"],
  ["the page cannot be built", "unknown", Code.Internal, UNBUILT, CANNOT_BUILD, "again"],
  [
    "neither knows it",
    "unknown",
    Code.NotFound,
    "no such run",
    "Neither this server nor history knows a run 7.",
    "again",
  ],
  // Of a run that the node knows nothing is said of who does not: history may not have come to it yet.
  ["history has no such run", "ended", Code.NotFound, "no such run", NOT_KEPT_PAGE, "again"],
  ["no history is kept", "ended", Code.FailedPrecondition, "this server keeps no history", NOT_KEPT_PAGE, "once"],
  ["no history is kept", "unknown", Code.FailedPrecondition, "this server keeps no history", NO_RUN, "once"],
])("where %s, the page of a run that the node has %s says so", async (_why, which, code, words, sentence, asked) => {
  vi.useFakeTimers({ shouldAdvanceTime: true });
  changeSettings({ updates: 1000 });
  node.says = words;
  node.fails.getPastRun = code;
  if (which === "ended") {
    node.answers.getRun = { run: { run: "7", state: RunState.FAILED, endedMs: at(3, 5) } };
  } else node.fails.getRun = Code.NotFound;
  await show("/runs/7", "Run 7");
  await says(sentence);
  const before = pastAsks().length;
  await act(() => vi.advanceTimersByTimeAsync(5000));
  if (asked === "once") expect(pastAsks()).toHaveLength(before);
  else expect(pastAsks().length).toBeGreaterThan(before);
  expect(main()).toHaveTextContent(sentence);
  expect(bar()).not.toHaveTextContent(/history/i);
});

test("a silent history's sentence stays while it is asked again, and its later answer replaces it", async () => {
  node.says = SILENT;
  node.fails.getPastRun = Code.Unavailable;
  node.fails.getRun = Code.NotFound;
  await show("/runs/7", "Run 7");
  await says("This server knows no run 7, and history does not answer.");
  node.delay = 300;
  const again = () => act(() => void queryClient.refetchQueries({ queryKey: ["history"] }));
  again();
  await wait(50);
  expect(main()).toHaveTextContent("This server knows no run 7, and history does not answer.");
  node.fails.getPastRun = undefined;
  givePast();
  again();
  await screen.findByRole("heading", { level: 1, name: "chain first" }, { timeout: 3000 });
  expect(main()).not.toHaveTextContent("history does not answer");
});

test("a run that neither knows is told of history's gaps", async () => {
  vi.useFakeTimers({ shouldAdvanceTime: true });
  changeSettings({ updates: 1000 });
  node.says = "history has no such run that ended";
  node.fails = { getRun: Code.NotFound, getPastRun: Code.NotFound };
  giveHistory([], false, { gaps: [{ fromMs: at(1, 0), toMs: at(2, 0) }] });
  await show("/runs/7", "Run 7");
  await says(
    new RegExp(
      `Neither this server nor history knows a run 7\\. Runs that ended or were under way between ${time("01:00:00")} and ${time("02:00:00")} may be missing: the journal no longer had them\\.`,
    ),
  );
  // Asked for the gaps alone, and once: no run ended before all time.
  await act(() => vi.advanceTimersByTimeAsync(5000));
  expect(asks()).toStrictEqual(["listEndedRuns  []  0/0"]);
});

test.each<[string, string, () => void]>([
  ["has not answered", "ended", () => (node.delay = 60_000)],
  ["has not answered", "unknown", () => (node.delay = 500)],
  // Nobody that could answer was reached, so it is not history that is silent.
  ["was not reached", "ended", () => (node.fails.getPastRun = Code.Unavailable)],
  ["was not reached", "unknown", () => (node.fails.getPastRun = Code.Unavailable)],
])("while history %s, the page of a run that the node has %s says that it waits", async (_how, which, make) => {
  make();
  if (which === "ended") giveEnded();
  else node.fails.getRun = Code.NotFound;
  await show("/runs/7", "Run 7");
  await says("Waiting for history.");
  await wait(20);
  expect(main()).toHaveTextContent("Waiting for history.");
  expect(main()).not.toHaveTextContent(/not kept|knows no run|does not answer/);
});

test("history is not asked, and not said to be waited for, during a triggered run's first tries", async () => {
  await show("/pools", "Pools");
  node.calls.length = 0;
  node.fails.getRun = Code.NotFound;
  act(() => router.history.push("/runs/7", { triggered: "new" }));
  const tries = () => node.calls.filter((call) => call === "getRun 7").length;
  await waitFor(() => expect(tries()).toBeGreaterThan(2));
  expect(pastAsks()).toHaveLength(0);
  expect(main()).not.toHaveTextContent("Waiting for history.");
  expect(await screen.findByText(/This server knows no run 7:/, {}, { timeout: 3000 })).toBeVisible();
  expect(tries()).toBe(6);
  await waitFor(() => expect(pastAsks()).toHaveLength(1));
});

test("where neither knows the run, gaps that cannot be asked for are not asked for again", async () => {
  vi.useFakeTimers({ shouldAdvanceTime: true });
  changeSettings({ updates: 1000 });
  node.says = SILENT;
  node.fails = { getRun: Code.NotFound, getPastRun: Code.NotFound, listEndedRuns: Code.Unavailable };
  await show("/runs/7", "Run 7");
  await says("Neither this server nor history knows a run 7.");
  await act(() => vi.advanceTimersByTimeAsync(5000));
  act(() => changeSettings({ updates: 2000 }));
  await act(() => vi.advanceTimersByTimeAsync(5000));
  expect(asks()).toHaveLength(1);
});

const settingsMenu = async () => {
  screen.getByRole("button", { name: "Settings" }).focus();
  await userEvent.keyboard("{Enter}");
  return screen.getByRole("menu");
};

// On a narrow page the menu is where the leader and its epoch are read, so it says what the bar says of them.
test.each<[string, () => unknown, string | undefined]>([
  [
    "a page of history alone",
    () => {
      changeSettings({ updates: 5000 });
      node.fails.getRun = Code.NotFound;
    },
    undefined,
  ],
  // As every test here begins.
  ["a page of history alone while updates are paused", () => (node.fails.getRun = Code.NotFound), undefined],
  ["a page with the node's answer", () => giveRun(), "Leader server-3, epoch 2"],
  [
    "a page with no leader",
    () => {
      giveRun();
      noteAnswer(create(HeadSchema, { ...HEAD, epoch: undefined }));
    },
    "No leader",
  ],
])("over %s the settings menu says of the leader what the bar says", async (which, give, words) => {
  givePast();
  node.fails.getRun = undefined;
  await give();
  const head = create(HeadSchema, { ...HEAD, epoch: which === "a page with no leader" ? undefined : 2n });
  await show("/runs/7", "chain first");
  act(() => noteAnswer(head));
  const menu = await settingsMenu();
  if (words === undefined) {
    // Read by its class: the menu is open over the page, so the banner has no role while it is.
    const own = which.endsWith("paused") ? "Paused" : "Answering";
    expect(document.querySelector("header .age")).toHaveTextContent(own);
    expect(menu).not.toHaveTextContent(/Leader|leader|epoch|server-/);
    expect(bar()).not.toHaveTextContent(/Leader|leader|epoch|server-/);
  } else {
    expect(menu).toHaveTextContent(words);
    expect(bar()).toHaveTextContent(words);
  }
});

// A node keeps only the latest attempts, and history may leave some out: the summary counts the lines under it.
const summaryOf = () => flaky().querySelector("summary") as HTMLElement;
test.each<[number, string]>([
  [2, "2 of 5 attempts of flaky"],
  [5, "5 attempts of flaky"],
])("on a live page with %i of 5 attempts the summary counts its lines", async (kept, words) => {
  const spans = Array.from({ length: kept }, (_, index) => attempt(5 - index, at(3, index), at(3, index, 30)));
  giveRun({
    tasks: [{ id: "flaky", state: TaskState.FAILED, attempt: 5, most: 5, spans }],
    edges: [],
  });
  await show("/runs/7", "chain first");
  expect(summaryOf()).toHaveTextContent(words);
  await userEvent.click(summaryOf());
  expect(lines()).toHaveLength(kept);
  // In the order of the attempts, and nothing of who failed one or why, which a node does not send.
  expect(lines()[0]).toMatch(new RegExp(`^flaky, attempt ${6 - kept} on agent-2: failed at [^,]+, after 30 s$`));
  expect(pastAsks()).toHaveLength(0);
});

test("on history's page with attempts left out the summary counts its lines", async () => {
  givePast(2, tried.slice(2));
  await showPast();
  expect(summaryOf()).toHaveTextContent("1 of 3 attempts of flaky");
});

test.each([
  [1, "The latest attempts are drawn; 1 more is not."],
  [50, "The latest attempts are drawn; 50 more are not."],
])("with %i attempts left out the clock says so, and nothing is made of a task without a span", async (left, words) => {
  givePast(left, []);
  await showPast();
  expect(region("Tasks against the clock")).toHaveTextContent(`The line stands where the run ended. ${words}`);
  expect(region("Tasks against the clock")).not.toHaveTextContent("Every attempt");
  // The row's state, and nothing drawn from the absence of a span.
  expect(main()).not.toHaveTextContent(/Attempts not kept|not recorded|never|not accepted/);
  expect(screen.getByRole("img", { name: "flaky: Failed. ValueError: no price" })).toBeVisible();
  expect(screen.getByRole("img", { name: "double: Succeeded" })).toBeVisible();
  expect(within(flaky()).queryByText(/attempts$/)).toBeNull();
});

test.each([
  ["history's", true],
  ["the node's", false],
])("of a run that was cancelled while queued, %s page names no start", async (_whose, history) => {
  const run = {
    run: "7",
    flow: "chain",
    key: "first",
    state: RunState.CANCELLED,
    createdMs: at(3, 0),
    endedMs: at(3, 1),
  };
  if (history) {
    node.answers.getPastRun = { history: { timeMs: at(3, 12, 29), nowMs: NOW }, page: { run, tasksKept: true } };
    await showPast();
    expect(main()).toHaveTextContent("From history.");
  } else {
    giveRun({ tasks: [], edges: [] }, { ...run, run: "7" } as never);
    await show("/runs/7", "chain first");
  }
  expect(main()).toHaveTextContent("This run ended before it started any task.");
  expect(region("Run")).toHaveTextContent("Created");
  expect(region("Run")).not.toHaveTextContent(/Started|not recorded/);
});

test("over a page of history alone the bar says that updates are paused", async () => {
  givePast();
  await showPast();
  await waitFor(() => expect(bar()).toHaveTextContent("Paused"));
  expect(bar()).not.toHaveTextContent(/Answering|Live|old|Leader/);
});

// Leaves the list by a run's link, as the keyboard does.
async function open(name: string) {
  act(() => screen.getByRole("link", { name }).focus());
  await userEvent.keyboard("{Enter}");
  await waitFor(() => expect(router.state.location.pathname).not.toBe("/runs"));
}
const back = () => act(async () => router.history.back());
// Runs with a second page on it. The Overview is what the node answers, so that it is asked anew on a way back.
async function twoPages() {
  giveHistory([past("30", "e", at(2, 50))], true);
  node.answers.getOverview = {};
  // Another page before Runs, whatever the test before left in the browser's history. Written at once: two pushes in
  // one go are written to the history as one.
  router.history.push("/pools");
  router.history.flush();
  await show("/runs", "Runs");
  await rows("chain e");
  giveHistory([past("7", "c", at(2, 30))], true);
  await userEvent.click(older() as HTMLElement);
  await rows("chain e", "chain c");
}

// As the app has it. These tests otherwise keep what they are given for fresh, and then nothing that only switches to
// a list would ask for it.
const asTheApp = () =>
  queryClient.setDefaultOptions({ queries: { ...queryClient.getDefaultOptions().queries, staleTime: 0 } });

test("the pages that Older added are there on the way back and forth, with the place and the focus", async () => {
  const scrolled = vi.fn();
  vi.stubGlobal("scrollTo", scrolled);
  await twoPages();
  vi.stubGlobal("scrollY", 640);
  await open("chain c");
  vi.stubGlobal("scrollY", 0);
  const asked = asks().length;
  // The Overview takes a moment to come.
  node.delay = 30;
  await back();
  await rows("chain e", "chain c");
  await waitFor(() => expect(screen.getByRole("link", { name: "chain c" })).toHaveFocus());
  expect(scrolled).toHaveBeenLastCalledWith(0, 640);
  expect(asks()).toHaveLength(asked);
  // Left backwards, to the page before Runs, and come to again forwards.
  await back();
  await waitFor(() => expect(router.state.location.pathname).not.toBe("/runs"));
  scrolled.mockClear();
  await act(async () => router.history.forward());
  await rows("chain e", "chain c");
  await waitFor(() => expect(scrolled).toHaveBeenCalledWith(0, 0));
  expect(asks()).toHaveLength(asked);
});

test("a list of one page is asked anew on the way back, and moves nothing", async () => {
  const scrolled = vi.fn();
  vi.stubGlobal("scrollTo", scrolled);
  giveHistory([past("30", "e", at(2, 50))], true);
  node.answers.getOverview = {};
  await show("/runs", "Runs");
  await rows("chain e");
  vi.stubGlobal("scrollY", 640);
  await open("chain e");
  giveHistory([past("31", "f", at(2, 55))]);
  await back();
  await rows("chain f");
  await wait(30);
  expect(scrolled).not.toHaveBeenCalledWith(0, 640);
});

test("a link to Runs starts the list anew, whatever Older had added", async () => {
  await twoPages();
  await open("chain c");
  giveHistory([past("31", "f", at(2, 55))], true);
  const asked = asks().length;
  await userEvent.click(within(screen.getByRole("navigation", { name: "Areas" })).getByRole("link", { name: "Runs" }));
  await rows("chain f");
  expect(asks()).toHaveLength(asked + 1);
});

test.each<[string, number, string[]]>([
  ["are kept for half an hour", 29, ["chain e", "chain c"]],
  ["are then let go", 31, ["chain f"]],
])("the pages that Older added %s once Runs is left", async (_how, minutes, expected) => {
  vi.useFakeTimers({ shouldAdvanceTime: true });
  await twoPages();
  await open("chain c");
  giveHistory([past("31", "f", at(2, 55))]);
  await act(() => vi.advanceTimersByTimeAsync(minutes * 60_000));
  await back();
  await rows(...expected);
});

// Whether an element stands before another on the page.
const before = (first: Element, then: Element) =>
  Boolean(first.compareDocumentPosition(then) & Node.DOCUMENT_POSITION_FOLLOWING);
const said = (words: string) => within(main()).getByText(words, { exact: false, selector: ".note" });
const mayBeMissing = (since: string) =>
  `Runs that ended after ${since} may be missing: history has not been read up to now, ` +
  "and server-1 lists only the latest.";
// Runs 201 to 203 ended after the time history has got to, and the node lists no older one.
const newer = ["201", "202", "203"].map((run) => past(run, `n${run}`, at(3, 5, Number(run) - 200)));

test("history behind all that the node lists has runs that may be missing, said above the table", async () => {
  giveHistory([past("100", "old", at(2, 0))], false, { seq: 4n, timeMs: at(2, 0) });
  giveOverview({ ended: newer }, { seq: 9n });
  await show("/runs", "Runs");
  await rows("chain n201", "chain n202", "chain n203", "chain old");
  expect(before(said(mayBeMissing("02:00:00")), screen.getByRole("table"))).toBe(true);
});

test.each<[string, OverviewInit["ended"], bigint, bigint]>([
  // Then nothing lies between the two.
  ["the node's list reaches back past it", [...newer, past("99", "older", at(1, 0))], 4n, at(2, 0)],
  ["it has caught up", newer, 9n, at(2, 0)],
  ["it holds no fact yet", newer, 4n, 0n],
  ["the node lists no ended run", [], 4n, at(2, 0)],
])("nothing is said to be missing where %s", async (_why, ended, seq, timeMs) => {
  giveHistory([past("100", "old", at(2, 0))], false, { seq, timeMs });
  giveOverview({ ended }, { seq: 9n });
  await show("/runs", "Runs");
  await says("chain old");
  expect(main()).not.toHaveTextContent("may be missing");
});

test.each<[string, () => void, string]>([
  ["no history is kept", () => {}, "Older runs are not kept yet."],
  [
    "history is silent",
    () => {
      node.says = SILENT;
      node.fails = { listEndedRuns: Code.Unavailable };
    },
    "History does not answer, so older runs are missing.",
  ],
  [
    "the call gets no answer",
    () => {
      node.fails = { listEndedRuns: Code.Unavailable };
    },
    "The call for ended runs got no answer, so older runs are missing.",
  ],
])("where %s the sentence that says so stands above the table", async (_why, set, words) => {
  set();
  giveOverview(listed);
  await show("/runs", "Runs");
  await says(words);
  expect(before(said(words), screen.getByRole("table"))).toBe(true);
});

test("with the node failing history's rows are not said to be as of the present", async () => {
  giveHistory([past("30", "e", at(2, 50))]);
  giveOverview({});
  await show("/runs", "Runs");
  await says("Ended runs are from history, as of 03:12:30.");
  node.down = true;
  await act(() => queryClient.refetchQueries({ queryKey: overviewQuery().queryKey }));
  await says("Ended runs are from history, up to 03:12:30.");
  expect(main()).not.toHaveTextContent("as of");
});

// The one region that tells what became of history. It is always on the page, so that its words are read out.
const aloud = () => {
  const region = document.querySelector<HTMLElement>("main > .heard") as HTMLElement;
  expect(region).toHaveAttribute("role", "status");
  return region.textContent;
};

test("what became of history is said aloud once, without its times", async () => {
  node.delay = 50;
  giveHistory([past("30", "e", at(2, 50))]);
  giveOverview({ flows: [{ id: "chain" }] });
  await show("/runs", "Runs");
  expect(aloud()).toBe("");
  await waitFor(() => expect(aloud()).toBe("Ended runs are from history."));
  node.delay = 0;
  node.says = SILENT;
  node.fails = { listEndedRuns: Code.Unavailable };
  await askAgain();
  await waitFor(() => expect(aloud()).toBe("History does not answer."));
  // No other region tells of it.
  for (const region of within(main()).getAllByRole("status")) {
    if (!region.classList.contains("heard")) expect(region).not.toHaveTextContent(/history|answer/i);
  }
  node.says = undefined;
  await askAgain();
  await waitFor(() => expect(aloud()).toBe("The call for ended runs got no answer."));
  node.fails = {};
  await askAgain();
  await waitFor(() => expect(aloud()).toBe("Ended runs are from history."));
  // A choice that history answers as before says nothing new.
  node.delay = 100;
  const changes: string[] = [];
  const observer = new MutationObserver(() => changes.push(aloud() ?? ""));
  observer.observe(document.querySelector("main > .heard") as Element, {
    childList: true,
    characterData: true,
    subtree: true,
  });
  await userEvent.selectOptions(screen.getByRole("combobox", { name: "Flow" }), "chain");
  await wait(250);
  observer.disconnect();
  expect(changes).toStrictEqual([]);
});

test("that history is not kept is said aloud, and nothing of it where it is not asked", async () => {
  giveOverview(listed);
  await show("/runs", "Runs");
  await waitFor(() => expect(aloud()).toBe("No older runs are kept yet."));
  await userEvent.selectOptions(screen.getByRole("combobox", { name: "State" }), "unfinished");
  expect(aloud()).toBe("");
});

test.each<[string, () => void]>([
  ["ended", giveEnded],
  ["unknown", () => (node.fails.getRun = Code.NotFound)],
])(
  "where the call for history gets no answer, the page of a run that the node has %s says so",
  async (_which, give) => {
    give();
    node.fails.getPastRun = Code.Unavailable;
    await show("/runs/7", "Run 7");
    await says("The call for this run's history got no answer. Waiting for history.");
  },
);

test.each<[string, Code, string | undefined]>([
  ["history knows no such run either", Code.NotFound, "no such run"],
  ["no history is kept", Code.FailedPrecondition, "this server keeps no history"],
])("a run that the node does not know, where %s, is asked for every 5 s at most", async (_why, code, words) => {
  vi.useFakeTimers({ shouldAdvanceTime: true });
  changeSettings({ updates: 1000 });
  node.says = words;
  node.fails = { getRun: Code.NotFound, getPastRun: code };
  await show("/runs/7", "Run 7");
  await says(/knows (no|a) run 7/);
  await act(() => vi.advanceTimersByTimeAsync(6000));
  node.calls.length = 0;
  await act(() => vi.advanceTimersByTimeAsync(20_000));
  for (const call of ["getRun 7", "getPastRun 7"]) {
    expect(node.calls.filter((made) => made === call).length).toBeLessThanOrEqual(4);
  }
  expect(node.calls).toContain("getRun 7");
});

test("a choice starts its list anew, also a choice back to a list that Older had added to", async () => {
  await twoPages();
  const state = screen.getByRole("combobox", { name: "State" });
  // History answers this one with a run of its own, so that its list is seen to have come.
  giveHistory([past("9", "f", at(2, 40), { state: RunState.FAILED })]);
  await userEvent.selectOptions(state, "Failed");
  await rows("chain f");
  giveHistory([past("30", "e", at(2, 50))], true);
  await userEvent.selectOptions(state, "");
  await rows("chain e");
  expect(older()).not.toBeNull();
});

test("a link to another list, taken on Runs, starts that list anew, and Back still brings what was held", async () => {
  asTheApp();
  await twoPages();
  const toFailed = () => act(() => router.navigate({ to: "/runs", search: { state: "Failed" } }));
  giveHistory([past("9", "f", at(2, 40), { state: RunState.FAILED })]);
  await toFailed();
  await rows("chain f");
  // A way back: what "Older" added is still there, and still when any answer would have come.
  const asked = asks().length;
  await back();
  await wait(100);
  await rows("chain e", "chain c");
  expect(asks()).toHaveLength(asked);
  await toFailed();
  await rows("chain f");
  // A link: no way back.
  giveHistory([past("30", "e", at(2, 50))], true);
  await userEvent.click(screen.getByRole("link", { name: "Runs" }));
  await rows("chain e");
  expect(older()).not.toBeNull();
});

test("a time on screen never steps back when history falls silent after having caught up", async () => {
  giveHistory([past("20", "old", at(1, 0))]);
  giveOverview({});
  await show("/runs", "Runs");
  await says("Ended runs are from history, as of 03:12:30.");
  node.says = SILENT;
  node.fails = { listEndedRuns: Code.Unavailable };
  await askAgain();
  await says("History does not answer. Its runs are as of 03:12:30.");
  // The node goes on, past what history's last answer held, and lists a run that ended since.
  act(() => giveOverview({ ended: [past("31", "new", at(3, 12, 30))] }, { seq: 1n }));
  await says("Runs that ended after 03:12:30 may be missing");
  await says("History does not answer. Its runs are as of 03:12:30.");
  expect(main()).not.toHaveTextContent("03:12:29");
});

test("a failed Older is not told on the way back as a history that does not answer", async () => {
  asTheApp();
  await twoPages();
  node.says = SILENT;
  node.fails = { listEndedRuns: Code.Unavailable };
  await userEvent.click(older() as HTMLElement);
  await says("Older runs could not be fetched. Press Older to try again.");
  await open("chain c");
  node.says = undefined;
  node.fails = {};
  const asked = asks().length;
  await back();
  await rows("chain e", "chain c");
  // Past any answer.
  await wait(100);
  expect(asks()).toHaveLength(asked);
  expect(main()).not.toHaveTextContent(/does not answer|got no answer/);
  expect(aloud()).toBe("Ended runs are from history.");
  // "Older" still asks there.
  giveHistory([past("5", "a", at(2, 10))]);
  await userEvent.click(older() as HTMLElement);
  await rows("chain e", "chain c", "chain a");
});

test.each<[string, () => void]>([
  ["answers", () => {}],
  [
    "does not answer",
    () => {
      node.says = SILENT;
      node.fails = { listEndedRuns: Code.Unavailable };
    },
  ],
])("where history %s, a way back to another of the lists asks none of its kept pages", async (_how, then) => {
  asTheApp();
  const failed = { state: RunState.FAILED };
  giveHistory([past("30", "e", at(2, 50), failed)], true);
  node.answers.getOverview = {};
  await show("/runs?state=Failed", "Runs");
  await rows("chain e");
  giveHistory([past("7", "c", at(2, 30), failed)], true);
  await userEvent.click(older() as HTMLElement);
  await rows("chain e", "chain c");
  giveHistory([past("31", "f", at(2, 55))]);
  await userEvent.click(screen.getByRole("link", { name: "Runs" }));
  await rows("chain f");
  then();
  const asked = asks().length;
  await back();
  await wait(100);
  await rows("chain e", "chain c");
  expect(asks()).toHaveLength(asked);
  expect(main()).not.toHaveTextContent(/does not answer|got no answer/);
  expect(aloud()).not.toMatch(/answer/);
});

// History that has not got as far as the node has moved: its latest fact is of 03:01, and it had all that the node had
// when the page last said "as of".
const standing = { timeMs: at(3, 1), seq: 5n };
const asOfFirst = async () => {
  giveHistory([past("20", "old", at(1, 0))], false, standing);
  giveOverview({ flows: [{ id: "chain" }] }, { seq: 5n });
  await show("/runs", "Runs");
  await says("Ended runs are from history, as of 03:12:30.");
};

test.each<[string, object, OverviewInit, string]>([
  ["the node has only moved on", {}, {}, "03:12:30"],
  ["a gap lies before history's own time", { gaps: [{ toMs: at(3, 0) }] }, {}, "03:12:30"],
  ["a gap lies between the two times", { gaps: [{ fromMs: at(3, 2), toMs: at(3, 5) }] }, {}, "03:01:00"],
  ["the node lists an end between them", {}, { ended: [past("31", "new", at(3, 5))] }, "03:01:00"],
  ["history has been set back", { seq: 4n }, {}, "03:01:00"],
])("while history answers, where %s, the note says up to the right time", async (_why, history, overview, time) => {
  await asOfFirst();
  giveHistory([past("20", "old", at(1, 0))], false, { ...standing, ...history });
  act(() => giveOverview(overview, { seq: 6n }));
  // A later answer of history, not the one that the time was given for.
  await askAgain();
  // It is drawn once the words of its gap are there, where it has one.
  if ("gaps" in history) await says("the journal no longer had them.");
  await says(`Ended runs are from history, up to ${time}.`);
});

test("while history answers, the sentence about runs that may be missing has the note's time", async () => {
  await asOfFirst();
  act(() => giveOverview({ ended: [past("31", "new", at(3, 12, 31))] }, { seq: 6n }));
  await says(mayBeMissing("03:12:30"));
  await says("Ended runs are from history, up to 03:12:30.");
});

test("the time given for one list of Runs is not given for another", async () => {
  await asOfFirst();
  act(() => giveOverview({ flows: [{ id: "chain" }] }, { seq: 6n }));
  await says("Ended runs are from history, up to 03:12:30.");
  await userEvent.selectOptions(screen.getByRole("combobox", { name: "Flow" }), "chain");
  await says("Ended runs are from history, up to 03:01:00.");
  // Back to the first list, which is asked anew: what this page gave for it stands.
  await userEvent.selectOptions(screen.getByRole("combobox", { name: "Flow" }), "");
  await says("Ended runs are from history, up to 03:12:30.");
});

test("on the way back to kept pages the time stands, though the node has moved on", async () => {
  await twoPages();
  await open("chain c");
  node.answers.getOverview = { head: { node: "server-1", nowMs: NOW, asOfMs: NOW, seq: 1n } };
  await back();
  await rows("chain e", "chain c");
  await says("Ended runs are from history, up to 03:12:30.");
});
