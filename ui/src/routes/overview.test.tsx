import "@testing-library/jest-dom/vitest";
import { create, type MessageInitShape } from "@bufbuild/protobuf";
import { Code } from "@connectrpc/connect";
import { focusManager, QueryClientProvider } from "@tanstack/react-query";
import { RouterProvider } from "@tanstack/react-router";
import { act, cleanup, render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { overviewQuery, queryClient, recentRunsQuery } from "../api/client";
import { noteAnswer } from "../api/clock";
import { PROJECT } from "../api/project";
import { changeSettings } from "../api/settings";
import { HeadSchema, OverviewSchema, RunState, SpanKind } from "../gen/console_pb";
import { router } from "../router";
import { node, resetNode } from "../test/transport";

vi.mock("@connectrpc/connect-web", () => import("../test/transport"));

const NOW = Date.UTC(2026, 11, 24, 3, 12, 30);
const at = (hour: number, minute: number, second = 0) => BigInt(Date.UTC(2026, 11, 24, hour, minute, second));

type Init = MessageInitShape<typeof OverviewSchema>;
const head = {
  node: "server-1",
  leader: "server-3",
  nowMs: BigInt(NOW),
  asOfMs: BigInt(NOW),
  followingSinceMs: at(2, 53, 10),
  agentsKnown: true,
  features: ["attempt-times"],
};

const runs: Init["runs"] = [
  {
    run: "1",
    flow: "chain",
    key: "old",
    state: RunState.RUNNING,
    createdMs: 1n,
    rank: 2,
    tasks: 4,
    tasksDone: 1,
    task: "flaky",
    sinceMs: at(3, 11, 10),
    remark: { why: { case: "retryWait", value: { attempt: 1, reason: "it broke", retryMs: at(3, 13, 40) } } },
    spans: [
      { task: "double", attempt: 1, kind: SpanKind.SUCCEEDED, toMs: at(3, 10) },
      { task: "flaky", kind: SpanKind.WAITING, fromMs: at(3, 11, 10), dueMs: at(3, 13, 40) },
    ],
  },
  { run: "2", flow: "orders", key: "new", state: RunState.QUEUED, createdMs: 2n, rank: 4, tasks: 2 },
];

// The page as it is after one answer; updates are paused, so nothing replaces it.
async function show(overview: Init, headChange = {}) {
  const message = create(OverviewSchema, overview);
  message.head = create(HeadSchema, { ...head, ...headChange });
  noteAnswer(message.head);
  queryClient.setQueryData(overviewQuery().queryKey, message);
  render(
    <QueryClientProvider client={queryClient}>
      <RouterProvider router={router} />
    </QueryClientProvider>,
  );
  // Once it is mounted: only then does the router follow the address, from wherever the last test left it.
  act(() => router.history.push("/"));
  await screen.findByRole("heading", { level: 1, name: "Overview" });
}

const board = () => screen.getByRole("region", { name: /^Unfinished runs/ });
const clock = () => screen.getByRole("region", { name: "Against the clock" });
const rows = () => within(within(board()).getByRole("table")).getAllByRole("row").slice(1);
const lane = (name: RegExp) => within(clock()).getByRole("img", { name });
const nowLabel = () => clock().querySelector(".now b")?.textContent;
const pass = (milliseconds: number) => act(() => vi.advanceTimersByTimeAsync(milliseconds));

const DEFAULTS = queryClient.getDefaultOptions();

beforeEach(() => {
  localStorage.clear();
  vi.stubGlobal(
    "ResizeObserver",
    class {
      observe() {}
      disconnect() {}
    },
  );
  vi.stubGlobal("scrollTo", () => {});
  vi.useFakeTimers({ now: NOW, shouldAdvanceTime: true });
  resetNode();
  // Asking on mount would replace the answer a test put there.
  queryClient.setDefaultOptions({ queries: { ...DEFAULTS.queries, staleTime: Infinity } });
  changeSettings({ updates: 0, times: "utc", motion: "full" });
});
afterEach(() => {
  cleanup();
  queryClient.clear();
  // A test may set options of its own: none is left for the next.
  queryClient.setDefaultOptions(DEFAULTS);
  vi.useRealTimers();
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
  focusManager.setFocused(undefined);
});

test("a row says the state, the task and the reason, and what is absent", async () => {
  await show({ runs });
  const cells = (index: number) =>
    within(rows()[index])
      .getAllByRole("cell")
      .map((cell) => cell.textContent?.trim());
  expect(cells(0)).toStrictEqual([
    "chain old",
    "Waiting to retry",
    "03:11:10",
    "1 of 4",
    "flaky",
    "none",
    "Attempt 1 failed: it broke. Retries at 03:13:40.",
  ]);
  expect(cells(1)).toStrictEqual(["orders new", "Queued", "not recorded", "0 of 2", "none", "none", ""]);
  expect(within(rows()[0]).getByRole("link", { name: "chain old" })).toHaveAttribute("href", "/runs/1");
});

test("the order is chosen, for the board and the clock together", async () => {
  await show({ runs });
  const flows = () =>
    within(clock())
      .getAllByRole("link")
      .map((link) => link.textContent);
  expect(rows()[0]).toHaveTextContent("chain");
  expect(flows()).toStrictEqual(["chain old", "orders new"]);
  await userEvent.click(screen.getByRole("button", { name: "Newest first" }));
  expect(screen.getByRole("button", { name: "Newest first" })).toHaveAttribute("aria-pressed", "true");
  expect(rows()[0]).toHaveTextContent("orders");
  expect(flows()).toStrictEqual(["orders new", "chain old"]);
});

test("a run lights up in both places when pointed at and when focused in either", async () => {
  await show({ runs });
  const lit = () => [...document.querySelectorAll(".is-linked")].map((element) => element.textContent);
  expect(lit()).toHaveLength(0);
  await userEvent.hover(rows()[1]);
  expect(lit()).toHaveLength(2);
  expect(lit().every((text) => text?.startsWith("orders new"))).toBe(true);
  await userEvent.unhover(rows()[1]);
  expect(lit()).toHaveLength(0);
  act(() => within(clock()).getByRole("link", { name: "chain old" }).focus());
  expect(lit()).toHaveLength(2);
  expect(rows()[0]).toHaveClass("is-linked");
});

test("flows due at one time are named as a list is in a remark", async () => {
  await show({ flows: ["a", "b", "c"].map((id) => ({ id, nextDueMs: at(3, 25) })) });
  expect(lane(/^Due/)).toHaveAccessibleName("Due by schedule: a, b, and c 03:25:00");
});

test("a lane reads its run and its current span; a bar without a start fades in from the edge", async () => {
  await show({ runs, flows: [{ id: "chain", nextDueMs: at(3, 25) }] });
  const chain = lane(/^chain old/);
  expect(chain).toHaveAccessibleName("chain old: Waiting to retry. flaky: waiting since 03:11:10, retries 03:13:40");
  const [first, open] = chain.querySelectorAll<HTMLElement>(".bar");
  expect(first).toHaveClass("bar-done", "open-left");
  // Placed by its end, so that one drawn at the least width reaches back and never past now.
  expect(first.style.left).toBe("");
  expect(Number.parseFloat(first.style.right) + Number.parseFloat(first.style.width)).toBeCloseTo(100);
  expect(chain.querySelectorAll(".pin")).toHaveLength(1);
  expect(open.style.right).toContain("var(--now)");
  expect(chain.querySelector(".pin")).toHaveAttribute("data-label", "retries 03:13:40");
  expect(lane(/^orders new/)).toHaveAccessibleName("orders new: Queued");
  // It has no span and no reason: the lane says its state.
  expect(lane(/^orders new/).querySelector(".lane-note")).toHaveTextContent("Queued");
  expect(lane(/^Due/)).toHaveAccessibleName("Due by schedule: chain 03:25:00");
});

// Updates that are on, of which none is answered while the test looks.
function live() {
  changeSettings({ updates: 5000 });
  node.delay = 60_000;
}

test("the line of now moves with the servers' clock, not while the tab is hidden", async () => {
  live();
  await show({ runs });
  const lanes = () => clock().querySelector<HTMLElement>(".lanes")?.style.getPropertyValue("--now");
  const before = lanes();
  await pass(3000);
  expect(nowLabel()).toBe("03:12:33");
  expect(Number(lanes())).toBeGreaterThan(Number(before));
  const hidden = vi.spyOn(document, "hidden", "get").mockReturnValue(true);
  await pass(5000);
  expect(nowLabel()).toBe("03:12:33");
  hidden.mockReturnValue(false);
  act(() => void document.dispatchEvent(new Event("visibilitychange")));
  expect(nowLabel()).toBe("03:12:38");
});

test("while updates are paused the line of now stands at the answer, and nothing says that it is old", async () => {
  await show({ runs });
  await pass(9000);
  expect(nowLabel()).toBe("03:12:30");
  expect(screen.queryByText(/has not been refreshed/)).toBeNull();
});

test("an answer that is too old makes the page say so and stand still", async () => {
  live();
  changeSettings({ updates: 1000 });
  await show({ runs });
  const line = within(screen.getByRole("main")).getAllByRole("status")[0];
  await pass(2000);
  expect(line).toBeEmptyDOMElement();
  expect(nowLabel()).toBe("03:12:32");
  // The call is still out and has not failed, and the answer on screen is older than three intervals.
  await pass(3000);
  expect(screen.getByRole("banner")).not.toHaveTextContent("not answering");
  expect(line).toHaveTextContent("This page has not been refreshed since 03:12:30.");
  expect(nowLabel()).toBe("03:12:30");
  expect(screen.getByRole("banner")).not.toHaveTextContent("Live");
});

test("a call that fails makes the page say so at once, and the top bar with it", async () => {
  node.fails = { getOverview: Code.Unavailable };
  await show({ runs });
  await act(() => queryClient.refetchQueries({ queryKey: overviewQuery().queryKey }));
  expect(await screen.findByText("This page has not been refreshed since 03:12:30.")).toBeVisible();
  expect(screen.getByRole("banner")).not.toHaveTextContent("Live");
});

test("a running row says for how long, by the answer's time, and nothing where the clocks disagree", async () => {
  const running = { flow: "f", state: RunState.RUNNING, tasks: 1 };
  await show({
    runs: [
      { ...running, run: "1", key: "a", sinceMs: at(3, 10, 56) },
      { ...running, run: "2", key: "b", sinceMs: at(3, 12, 31) },
      { ...running, run: "3", key: "c" },
    ],
  });
  const since = () => rows().map((row) => within(row).getAllByRole("cell")[2].textContent);
  const words = ["03:10:56, for 1 min 34 s", "03:12:31", "not recorded"];
  expect(since()).toStrictEqual(words);
  await pass(3000);
  expect(since()).toStrictEqual(words);
});

test("the first line says how many of the ended runs failed, with the scope in its title, and leads to them", async () => {
  const row = { flow: "f", endedMs: at(1, 0) };
  await show({
    ended: [
      { ...row, run: "1", key: "a", state: RunState.FAILED },
      { ...row, run: "2", key: "b", state: RunState.SUCCEEDED },
      { ...row, run: "3", key: "c", state: RunState.FAILED },
    ],
  });
  const link = screen.getByRole("link", { name: "2 of 3 ended runs failed" });
  expect(link).toHaveAttribute("href", "/runs?state=Failed");
  expect(link).toHaveAttribute("title", "Among the runs that server-1 lists.");
  cleanup();
  await show({ ended: [{ ...row, run: "1", key: "a", state: RunState.FAILED }] });
  expect(screen.getByRole("link", { name: "1 of 1 ended run failed" })).toBeVisible();
  cleanup();
  await show({ runs });
  expect(screen.queryByText(/ended runs? failed/)).toBeNull();
});

const bars = (name: RegExp) => [...lane(name).querySelectorAll<HTMLElement>(".bar")];

test("only a failure that no later attempt followed has the cross", async () => {
  const span = (task: string, attempt: number, kind: SpanKind, from: bigint, to?: bigint) => ({
    ...{ task, attempt, kind, fromMs: from, toMs: to },
  });
  const spans = [
    span("a", 1, SpanKind.FAILED, at(3, 1), at(3, 2)),
    span("a", 2, SpanKind.SUCCEEDED, at(3, 3), at(3, 4)),
    // Failed for good, and one that waits to try again: the wait has no attempt of its own.
    span("b", 1, SpanKind.FAILED, at(3, 5), at(3, 6)),
    span("c", 1, SpanKind.FAILED, at(3, 7), at(3, 8)),
    span("c", 0, SpanKind.WAITING, at(3, 8)),
  ];
  await show({ runs: [{ run: "1", flow: "f", key: "k", state: RunState.RUNNING, spans }] });
  const crossed = bars(/^f k/).filter((bar) => bar.classList.contains("is-last-word"));
  expect(crossed.map((bar) => bar.title.slice(0, 1)).sort()).toStrictEqual(["b", "c"]);
  expect(crossed.every((bar) => bar.classList.contains("bar-fail"))).toBe(true);
  const legend = [...clock().querySelectorAll(".legend span")].map((entry) => entry.textContent);
  // A failure that was followed has no cross, and a word of its own.
  expect(legend).toStrictEqual(["Waiting", "Succeeded", "Failed, then tried again", "Failed"]);
  expect(clock().querySelectorAll(".legend .swatch.is-last-word")).toHaveLength(1);
  // No flow has a schedule.
  expect(within(clock()).queryByRole("img", { name: /^Due/ })).toBeNull();
});

test("bars outside the time shown take no row of their own", async () => {
  const span = (task: string, from: bigint, to: bigint) => ({
    ...{ task, attempt: 1, kind: SpanKind.SUCCEEDED, fromMs: from, toMs: to },
  });
  const spans = [span("a", at(1, 0), at(1, 10)), span("b", at(1, 5), at(1, 15)), span("c", at(3, 0), at(3, 5))];
  await show({ runs: [{ run: "1", flow: "f", key: "k", state: RunState.RUNNING, spans }] });
  expect(lane(/^f k/).style.getPropertyValue("--subrows")).toBe("1");
  expect(bars(/^f k/)).toHaveLength(1);
});

test("an attempt that was told to stop is one bar whose hatch changes at that time", async () => {
  const one = { task: "slow", attempt: 1, agent: "a1" };
  const spans = [
    { ...one, kind: SpanKind.RUNNING, fromMs: at(3, 1), toMs: at(3, 12) },
    { ...one, kind: SpanKind.CANCELLING, fromMs: at(3, 12) },
  ];
  await show({ runs: [{ run: "1", flow: "f", key: "k", task: "slow", state: RunState.CANCELLING, spans }] });
  const [ran, stopping] = bars(/^f k/);
  expect(lane(/^f k/).style.getPropertyValue("--subrows")).toBe("1");
  expect(ran).toHaveClass("bar-run", "goes-on");
  expect(stopping).toHaveClass("bar-off", "goes-on-from");
  // The one ends where the other begins.
  const start = Number(/ - ([\d.]+)\)/.exec(stopping.style.width)?.[1]);
  expect(100 - Number.parseFloat(ran.style.right)).toBeCloseTo(100 * start);
});

test("with simple animation the clock moves only when an answer arrives", async () => {
  changeSettings({ motion: "simple" });
  await show({ runs });
  await pass(5000);
  expect(nowLabel()).toBe("03:12:30");
  const next = create(OverviewSchema, { runs, head: { ...head, nowMs: at(3, 12, 36) } });
  act(() => void queryClient.setQueryData(overviewQuery().queryKey, next));
  await pass(0);
  expect(nowLabel()).toBe("03:12:36");
});

test("with nothing unfinished the board says what comes next", async () => {
  await show({ flows: [{ id: "chain", nextDueMs: at(3, 25) }] });
  expect(board()).toHaveTextContent("Nothing is running. Next by schedule: chain at 03:25:00.");
  expect(within(board()).queryByRole("table")).toBeNull();
  expect(screen.getByText("No run is unfinished.")).toBeVisible();
  expect(screen.getByText("There are no limits.").parentElement).toHaveTextContent(/A limit has a capacity/);
  expect(screen.getByText("There are no pools.")).toBeVisible();
});

test("limits, pools and agents say what is held and what is missing", async () => {
  await show({
    limits: [
      { name: "w", exists: true, capacity: 4, held: 4, waiting: 2, waitingSinceMs: at(3, 0, 2) },
      { name: "crm", waiting: 1 },
    ],
    pools: [
      {
        name: "default",
        ready: 1,
        agents: [
          { name: "a1", known: true, held: 2, capacity: 8, sinceMs: at(3, 9, 12), presumedGoneMs: at(3, 14, 12) },
          { name: "a2", known: true, connected: true, held: 8, capacity: 8 },
        ],
      },
      { name: "heavy", ready: 1, agents: [{ name: "a3", held: 1 }] },
    ],
  });
  const limits = screen.getByRole("region", { name: "Limits" });
  expect(limits).toHaveTextContent("w4 of 4 heldFull. 2 tasks wait for it, the longest since 03:00:02.");
  expect(limits).toHaveTextContent("crmDoes not exist1 task names this limit and waits until it is created.");
  const pools = screen.getByRole("region", { name: "Pools and agents" });
  expect(pools).toHaveTextContent("1 task ready, no agent has room");
  expect(pools).toHaveTextContent("a1Not connectedholds 2Since 03:09:12.");
  expect(pools).toHaveTextContent("a2Connected8 of 8 in use");
  // Nothing is said of the room on an agent the leader does not know.
  expect(pools).toHaveTextContent("heavy1 task readya3");
  expect(pools).toHaveTextContent("a3Not knownholds 1");
  expect(pools).toHaveTextContent("Agents as the leader, server-3, knows them.");
});

test("says when the leader could not be asked, and claims nothing of its agents", async () => {
  await show({ pools: [{ name: "default", ready: 1, agents: [{ name: "a1", held: 2 }] }] }, { agentsKnown: false });
  const pools = screen.getByRole("region", { name: "Pools and agents" });
  expect(pools).toHaveTextContent("Only the leader knows the agents, and it could not be asked.");
  expect(pools).not.toHaveTextContent(/connected|no agent/i);
});

test("says when attempt times are not recorded, and what is left out", async () => {
  const text = "Attempt times are not recorded: the feature attempt-times is not enabled.";
  await show({ runs, runsLeftOut: 3 }, { features: [] });
  expect(clock()).toHaveTextContent(text);
  expect(board()).toHaveTextContent("3 more unfinished runs are not listed here or on the clock.");
  cleanup();
  await show({ runs });
  expect(clock()).not.toHaveTextContent(text);
});

test("a run that ended says how, when and how long it took", async () => {
  const ended = { state: RunState.SUCCEEDED, endedMs: at(3, 4, 51) };
  await show({
    ended: [
      { ...ended, run: "8", flow: "orders", key: "a", startedMs: at(3, 2, 20) },
      { ...ended, run: "9", flow: "orders", key: "b" },
    ],
  });
  const region = screen.getByRole("region", { name: "Latest ended 2" });
  expect(within(region).getByRole("row", { name: "orders a Succeeded 03:04:51 2 min 31 s" })).toBeVisible();
  expect(within(region).getByRole("row", { name: "orders b Succeeded 03:04:51 not recorded" })).toBeVisible();
  expect(region).toHaveTextContent(
    "Among the runs that server-1 lists. The page Runs says whether older ones are kept.",
  );
});

test("claims nothing before the first answer", async () => {
  node.down = true;
  router.history.push("/");
  render(
    <QueryClientProvider client={queryClient}>
      <RouterProvider router={router} />
    </QueryClientProvider>,
  );
  expect(await screen.findByText(/No server has answered yet/)).toBeVisible();
  expect(screen.queryByText(/Nothing is running/)).toBeNull();
});

const parallel: Init["runs"] = [
  {
    run: "5",
    flow: "fan",
    key: "out",
    state: RunState.RUNNING,
    task: "b",
    remark: { why: { case: "agentSilent", value: { agent: "a1" } } },
    spans: [
      { task: "b", attempt: 1, agent: "a1", kind: SpanKind.AGENT_SILENT, fromMs: at(3, 9), dueMs: at(3, 14) },
      { task: "c", attempt: 1, agent: "a2", kind: SpanKind.RUNNING, fromMs: at(3, 10) },
      { task: "d", attempt: 1, agent: "a2", kind: SpanKind.CANCELLING, fromMs: at(3, 11), dueMs: at(3, 15) },
      { task: "e", kind: 99 as SpanKind, fromMs: at(3, 1), toMs: at(3, 2) },
    ],
  },
];

test("a lane reads the span of the run's named task, and tasks at the same time have rows of their own", async () => {
  await show({ runs: parallel });
  const fan = lane(/^fan out/);
  expect(fan).toHaveAccessibleName(
    "fan out: Running, agent not connected. " +
      "b, attempt 1 on a1: running, agent not connected since 03:09:00, presumed gone 03:14:00",
  );
  expect(fan.style.getPropertyValue("--subrows")).toBe("3");
  const bar = (kind: string) => fan.querySelector<HTMLElement>(`.bar-${kind}`)?.style.getPropertyValue("--subrow");
  expect([bar("risk"), bar("run"), bar("off")]).toStrictEqual(["0", "1", "2"]);
  // A kind this page does not know claims nothing, and only a retry and a silent agent have a time to come.
  expect(fan.querySelector(".bar-unknown")).toHaveAttribute("title", expect.stringContaining("state not known"));
  expect(fan.querySelectorAll(".pin")).toHaveLength(1);
});

test("a pin whose time has passed keeps its mark and loses its label", async () => {
  live();
  const spans = [{ task: "flaky", kind: SpanKind.WAITING, fromMs: at(3, 11, 10), dueMs: at(3, 12, 34) }];
  await show({ runs: [{ run: "1", flow: "chain", key: "old", state: RunState.RUNNING, spans }] });
  const pin = () => lane(/^chain old/).querySelector(".pin");
  expect(pin()).toHaveAttribute("data-label", "retries 03:12:34");
  await pass(6000);
  expect(pin()).toBeInTheDocument();
  expect(pin()).not.toHaveAttribute("data-label");
});

test("the time shown is chosen", async () => {
  await show({ runs, flows: [{ id: "chain", nextDueMs: at(3, 25) }] });
  const hours = () => [...clock().querySelectorAll(".ticks span")].map((tick) => tick.textContent);
  expect(lane(/^Due/)).toHaveAccessibleName(/chain 03:25:00/);
  await userEvent.click(screen.getByRole("button", { name: "10 min" }));
  expect(hours()).toStrictEqual(["03:08", "03:09", "03:10", "03:11", "03:12", "03:13", "03:14", "03:15", "03:16"]);
  expect(lane(/^Due/)).toHaveAccessibleName("Due by schedule: nothing in the time shown");
  await userEvent.click(screen.getByRole("button", { name: "2 h" }));
  expect(screen.getByRole("button", { name: "2 h" })).toHaveAttribute("aria-pressed", "true");
  expect(hours()).toStrictEqual(["02:15", "02:30", "02:45", "03:00", "03:15", "03:30", "03:45"]);
  expect(lane(/^Due/)).toHaveAccessibleName(/chain 03:25:00/);
});

test("says when flows are left out, and when no run has ended", async () => {
  await show({ flowsLeftOut: 2 });
  expect(clock()).toHaveTextContent("2 flows are left out, so what is due by schedule may be incomplete.");
  expect(clock()).toHaveTextContent("Only the latest attempts of a run are drawn.");
  // Said only where that moment lies in the time shown.
  expect(clock()).toHaveTextContent("server-1 has followed the journal since 02:53:10");
  await userEvent.click(screen.getByRole("button", { name: "10 min" }));
  expect(clock()).not.toHaveTextContent("has followed the journal");
  const ended = screen.getByRole("region", { name: /^Latest ended/ });
  expect(ended).toHaveTextContent("server-1 lists no run that ended.");
  expect(within(ended).queryByRole("table")).toBeNull();
});

function give(overview: Init) {
  const message = create(OverviewSchema, overview);
  message.head = create(HeadSchema, head);
  act(() => void queryClient.setQueryData(overviewQuery().queryKey, message));
}
const tab = (words: string) => `${words} - ${PROJECT}`;

test("the tab tells how many runs are unfinished and how many of them wait", async () => {
  live();
  await show({ runs: [runs[0], { ...runs[1], state: RunState.RUNNING }] });
  expect(document.title).toBe(tab("2 unfinished, 1 waits"));
  give({ runs });
  await vi.waitFor(() => expect(document.title).toBe(tab("2 unfinished, 2 wait")));
  // Of the runs left out nothing says whether they wait.
  give({ runs, runsLeftOut: 3 });
  await vi.waitFor(() => expect(document.title).toBe(tab("5 unfinished, at least 2 wait")));
  give({ runs: [{ ...runs[1], state: RunState.RUNNING }] });
  await vi.waitFor(() => expect(document.title).toBe(tab("1 unfinished")));
  give({});
  await vi.waitFor(() => expect(document.title).toBe(tab("No run is unfinished")));
});

test("a paused tab names no state", async () => {
  await show({ runs });
  expect(document.title).toBe(tab("Not live: Overview"));
});

test("a hidden tab goes on telling the state, and names none once the servers stop answering", async () => {
  changeSettings({ updates: 2000 });
  await show({ runs });
  expect(document.title).toBe(tab("2 unfinished, 2 wait"));
  focusManager.setFocused(false);
  // Longer than three chosen intervals: the answer of the fake node has no runs.
  await pass(20_000);
  expect(document.title).toBe(tab("No run is unfinished"));
  node.down = true;
  await pass(16_000);
  expect(document.title).toBe(tab("Not live: Overview"));
});

test("a tab that is shown again draws an old answer as old in the same turn, and as live with the new one", async () => {
  changeSettings({ updates: 1000 });
  act(() => focusManager.setFocused(false));
  // As in the app an answer is stale at once, so the return asks; only the ask on mount is held back.
  const defaults = queryClient.getDefaultOptions().queries;
  queryClient.setDefaultOptions({ queries: { ...defaults, staleTime: 0, refetchOnMount: false } });
  // An answer built 15 s ago, which the hidden tab's pace allows and the chosen one does not.
  await show({ runs }, { asOfMs: BigInt(NOW - 15_000) });
  const line = within(screen.getByRole("main")).getAllByRole("status")[0];
  expect(line).toBeEmptyDOMElement();
  expect(screen.getByRole("banner")).toHaveTextContent("Live from server-1");
  node.delay = 200;
  // No time passes, so neither a tick nor an answer can have come.
  act(() => focusManager.setFocused(true));
  expect(line).toHaveTextContent("This page has not been refreshed since");
  expect(screen.getByRole("banner")).not.toHaveTextContent("Live from");
  expect(document.title).toBe(tab("Not live: Overview"));
  // The answer takes 200 ms.
  await pass(300);
  expect(line).toBeEmptyDOMElement();
  expect(screen.getByRole("banner")).toHaveTextContent("Live from server-1");
  expect(document.title).toBe(tab("No run is unfinished"));
});

test("a hidden tab's title names no state once its answer is older than three slow intervals", async () => {
  changeSettings({ updates: 1000 });
  // Nothing is answered and nothing fails in the time of this test: only the answer's age can change the title.
  node.delay = 60_000;
  await show({ runs });
  act(() => focusManager.setFocused(false));
  // The clock jumps and only the second's tick follows.
  vi.setSystemTime(Date.now() + 40_000);
  await pass(1000);
  expect(document.title).toBe(tab("2 unfinished, 2 wait"));
  vi.setSystemTime(Date.now() + 5000);
  await pass(1000);
  expect(document.title).toBe(tab("Not live: Overview"));
});

test("a click anywhere on a lane or an ended row opens its run", async () => {
  await show({ runs, ended: [{ run: "9", flow: "chain", key: "done", state: RunState.SUCCEEDED, endedMs: at(3, 0) }] });
  await userEvent.click(lane(/^chain old/));
  await vi.waitFor(() => expect(router.state.location.pathname).toBe("/runs/1"));
  act(() => router.history.push("/"));
  const ended = await screen.findByRole("region", { name: /^Latest ended/ });
  await userEvent.click(within(ended).getByRole("cell", { name: "Succeeded" }));
  await vi.waitFor(() => expect(router.state.location.pathname).toBe("/runs/9"));
});

// Runs that ended one a minute, the latest first, as a server lists them: `n1` ended last.
const overAt = (count: number) =>
  Array.from({ length: count }, (_, index) => ({
    run: String(100 + index),
    flow: "f",
    key: `n${index + 1}`,
    state: RunState.SUCCEEDED,
    endedMs: at(3, 11 - index),
    spans: [{ task: "t", attempt: 1, kind: SpanKind.SUCCEEDED, fromMs: at(3, 0), toMs: at(3, 11 - index) }],
  }));
const region = (name: RegExp) => screen.getByRole("region", { name });
const endedRows = () =>
  within(within(region(/^Latest ended/)).getByRole("table"))
    .getAllByRole("row")
    .slice(1);

test("the limits and the pools stand before the ended runs, so that one column has them first", async () => {
  await show({ runs });
  const headings = screen.getAllByRole("heading", { level: 2 }).map((heading) => heading.textContent);
  expect(headings).toStrictEqual([
    "Unfinished runs 2",
    "Against the clock",
    "Limits",
    "Pools and agents",
    "Latest ended 0",
  ]);
});

test("the ten latest ended runs are listed, then how many there are, which leads to them all", async () => {
  await show({ ended: overAt(12) });
  expect(region(/^Latest ended 12$/)).toBeVisible();
  const listed = endedRows();
  expect(listed).toHaveLength(11);
  expect(listed[0]).toHaveTextContent("n1");
  expect(listed[9]).toHaveTextContent("n10");
  const all = within(listed[10]).getByRole("link", { name: "All 12 that server-1 lists" });
  expect(all).toHaveAttribute("href", "/runs?state=ended");
  await userEvent.click(within(listed[10]).getByRole("cell"));
  await vi.waitFor(() => expect(router.state.location.searchStr).toBe("?state=ended"));
  cleanup();
  await show({ ended: overAt(10) });
  expect(endedRows()).toHaveLength(10);
  expect(screen.queryByRole("link", { name: /^All / })).toBeNull();
});

test("an ended run's row says why it failed", async () => {
  const remark = { why: { case: "failed" as const, value: { reason: "it broke", attempts: 2 } } };
  await show({ ended: [{ run: "1", flow: "f", key: "k", state: RunState.FAILED, endedMs: at(3, 0), remark }] });
  const headers = within(region(/^Latest ended/))
    .getAllByRole("columnheader")
    .map((column) => column.textContent);
  expect(headers).toStrictEqual(["Run", "Ended", "At", "Took", "Remark"]);
  expect(within(endedRows()[0]).getAllByRole("cell").at(-1)).toHaveTextContent("it broke");
});

test("the clock draws the runs that ended in the time shown, under the unfinished ones, the latest end first", async () => {
  const before = { run: "9", flow: "f", key: "long-ago", state: RunState.FAILED, endedMs: at(2, 40) };
  await show({ runs, ended: [...overAt(2), before] });
  const names = () =>
    within(clock())
      .getAllByRole("link")
      .map((link) => link.textContent);
  expect(names()).toStrictEqual(["chain old", "orders new", "f n1", "f n2"]);
  // The board's order is not theirs.
  await userEvent.click(screen.getByRole("button", { name: "Newest first" }));
  expect(names()).toStrictEqual(["orders new", "chain old", "f n1", "f n2"]);
  const row = (name: RegExp) => lane(name).closest(".lane-row");
  expect(row(/^f n1/)).toHaveClass("is-over");
  expect(row(/^chain old/)).not.toHaveClass("is-over");
  expect(lane(/^f n1/)).toHaveAccessibleName("f n1: Succeeded. t, attempt 1: succeeded at 03:11:00, after 11 min 0 s");
  // 2 h reach back past the one that ended at 02:40.
  await userEvent.click(screen.getByRole("button", { name: "2 h" }));
  expect(names().at(-1)).toBe("f long-ago");
  expect(lane(/^f long-ago/)).toHaveAccessibleName("f long-ago: Failed");
  expect(lane(/^f long-ago/).querySelector(".lane-note")).toHaveTextContent(/^Failed$/);
});

// The overview sends no bar that ended over two hours before, and a task that never started has none. So a run that
// was cancelled after a long wait for its next task arrives without any, though that was not its first.
test("an ended lane without bars says the run's state, and nothing about its attempts", async () => {
  await show({ ended: [{ run: "1", flow: "f", key: "k", state: RunState.CANCELLED, endedMs: at(3, 10) }] });
  expect(lane(/^f k/)).toHaveAccessibleName("f k: Cancelled");
  expect(lane(/^f k/).querySelector(".lane-note")).toHaveTextContent(/^Cancelled$/);
});

test("at most eight ended runs are drawn, and the note counts the rest", async () => {
  await show({ ended: overAt(11) });
  const drawn = () => within(clock()).queryAllByRole("link");
  expect(drawn()).toHaveLength(8);
  expect(drawn().at(-1)).toHaveTextContent("f n8");
  // All that are listed ended in this time: the list may stop there, and the page cannot know of more.
  expect(clock()).toHaveTextContent("At least 3 more runs that ended in this time are not drawn.");
  cleanup();
  // One listed run ended before it: then every one that ended since is listed.
  await show({
    ended: [...overAt(11), { run: "9", flow: "f", key: "long-ago", state: RunState.FAILED, endedMs: at(1, 0) }],
  });
  expect(clock()).toHaveTextContent("3 more runs that ended in this time are not drawn.");
  expect(clock()).not.toHaveTextContent("At least");
  cleanup();
  await show({ ended: overAt(9) });
  expect(clock()).toHaveTextContent("1 more run that ended in this time is not drawn.");
  cleanup();
  await show({ ended: overAt(8) });
  expect(clock()).not.toHaveTextContent("not drawn.");
});

test("a lane lights up with its row among the ended runs", async () => {
  await show({ ended: overAt(1) });
  await userEvent.hover(endedRows()[0]);
  expect(lane(/^f n1/).closest(".lane-row")).toHaveClass("is-linked");
  expect(endedRows()[0]).toHaveClass("is-linked");
});

test("with nothing that ran in the time shown one lane says so, and offers the next longer time", async () => {
  const flows = [{ id: "chain", nextDueMs: at(3, 25) }];
  const ended = [{ run: "1", flow: "f", key: "k", state: RunState.SUCCEEDED, endedMs: at(2, 30) }];
  // Live, with no other answer in the time of this test.
  changeSettings({ updates: 1000 });
  node.delay = 60_000;
  // A node that has followed the journal for longer than any time shown.
  await show({ flows, ended }, { followingSinceMs: at(0, 0) });
  expect(clock()).toHaveTextContent("Nothing ran between 02:50 and now.");
  await userEvent.click(within(clock()).getByRole("button", { name: "Show 2 h" }));
  expect(screen.getByRole("button", { name: "2 h" })).toHaveAttribute("aria-pressed", "true");
  // The button that was pressed is gone: the focus goes to the one that now says what is shown.
  expect(screen.getByRole("button", { name: "2 h" })).toHaveFocus();
  expect(lane(/^f k/)).toBeVisible();
  expect(clock()).not.toHaveTextContent("Nothing ran");
  await userEvent.click(screen.getByRole("button", { name: "10 min" }));
  expect(clock()).toHaveTextContent("Nothing ran between 03:07 and now.");
  // Nothing ended in the next longer time either.
  expect(within(clock()).queryByRole("button", { name: /^Show/ })).toBeNull();
  cleanup();
  // It says no more than it can know: it has followed the journal only since then.
  await show({ flows }, { followingSinceMs: at(2, 53, 10) });
  expect(clock()).toHaveTextContent("Nothing ran between 02:53 and now.");
  expect(within(clock()).queryByRole("button", { name: /^Show/ })).toBeNull();
  cleanup();
  await show({ runs });
  expect(clock()).not.toHaveTextContent("Nothing ran");
});

test("on an answer that is paused or old the quiet lane names its time and not now", async () => {
  await show({}, { followingSinceMs: at(0, 0) });
  expect(clock()).toHaveTextContent("Nothing ran between 02:50 and 03:12.");
  cleanup();
  queryClient.clear();
  changeSettings({ updates: 1000 });
  node.delay = 60_000;
  await show({}, { followingSinceMs: at(0, 0), asOfMs: BigInt(NOW - 15_000) });
  expect(clock()).toHaveTextContent("and 03:12.");
});

test("an ended run's lane speaks of the run's own task, not of one that ran after it", async () => {
  const spans = [
    { task: "load_prices", attempt: 1, kind: SpanKind.FAILED, fromMs: at(3, 9), toMs: at(3, 10) },
    { task: "report_failure", attempt: 1, kind: SpanKind.SUCCEEDED, fromMs: at(3, 10), toMs: at(3, 11) },
  ];
  const over = {
    run: "1",
    flow: "f",
    key: "k",
    state: RunState.FAILED,
    task: "load_prices",
    endedMs: at(3, 11),
    spans,
  };
  await show({ ended: [over] });
  expect(lane(/^f k/)).toHaveAccessibleName(/^f k: Failed\. load_prices, attempt 1: failed at 03:10:00/);
});

test("a run that ends while the clock is watched goes on among the ended lanes", async () => {
  const span = { task: "t", attempt: 1, kind: SpanKind.RUNNING, fromMs: at(3, 10) };
  const running = { run: "1", flow: "f", key: "k", state: RunState.RUNNING, task: "t", spans: [span] };
  await show({ runs: [running] });
  expect(lane(/^f k/).closest(".lane-row")).not.toHaveClass("is-over");
  const done = { ...span, kind: SpanKind.SUCCEEDED, toMs: at(3, 12) };
  give({ ended: [{ ...running, state: RunState.SUCCEEDED, endedMs: at(3, 12), spans: [done] }] });
  await vi.waitFor(() => expect(lane(/^f k/).closest(".lane-row")).toHaveClass("is-over"));
  expect(lane(/^f k/)).toHaveAccessibleName(/^f k: Succeeded\. t, attempt 1: succeeded at 03:12:00/);
  expect(within(clock()).getAllByRole("link")).toHaveLength(1);
});

test("a lane whose spans all lie before the time shown says its state in a word", async () => {
  const span = { task: "t", attempt: 1, kind: SpanKind.FAILED, fromMs: at(1, 0), toMs: at(1, 1) };
  await show({ runs: [{ run: "1", flow: "f", key: "k", state: RunState.RUNNING, spans: [span] }] });
  expect(lane(/^f k/).querySelector(".lane-note")).toHaveTextContent(/^Running$/);
});

test("a long key on the clock has a cut name too, for a narrow page, and keeps its whole name", async () => {
  const key = "scheduled__2026-12-24T02:00:00+00:00_backfill";
  await show({ runs: [{ run: "1", flow: "chain", key, state: RunState.RUNNING }] });
  const link = within(clock()).getByRole("link", { name: `chain ${key}` });
  expect(link.querySelector(".key")).toHaveTextContent(key);
  const cut = link.querySelector(".key-cut");
  expect(cut?.textContent).toMatch(/^scheduled_.*….*_backfill$/);
  expect(cut?.textContent?.length).toBeLessThanOrEqual(34);
  expect(cut).toHaveAttribute("aria-hidden", "true");
  cleanup();
  await show({ runs });
  expect(clock().querySelector(".key-cut")).toBeNull();
});

const DAY = BigInt(24 * 3600 * 1000);
const SINCE = BigInt(NOW) - DAY;
// Two that failed among the ended runs that the node lists: today's words, "2 of 2 ended runs failed".
const failedOnNode: Init = {
  ended: ["1", "2"].map((run) => ({ run, flow: "f", key: run, state: RunState.FAILED, endedMs: at(1, 0) })),
};
const TODAY = "2 of 2 ended runs failed";

// History's time is 03:12:29. The stand-in's journal is at 0, as a page shown without a `seq` is: history that says
// as much has caught up.
function giveRecent(failed: number, gaps: { fromMs?: bigint; toMs: bigint }[] = [], seq = 0n) {
  const history = { seq, node: "server-1", timeMs: at(3, 12, 29), nowMs: BigInt(NOW), gaps };
  node.answers.getRecentRuns = { history, failed, failedSinceMs: SINCE };
}
// Once history has had its say, be it an answer or an error.
const historySaid = () =>
  vi.waitFor(() => expect(queryClient.getQueryState(recentRunsQuery("", 0).queryKey)?.status).not.toBe("pending"));
const failedLink = () => within(screen.getByRole("main")).queryByRole("link", { name: /failed/ });
// The count is text; beside it stands the link, whose words say what it opens.
const FAILED_RUNS = "All failed runs, latest first";
const counted = (words: string) => screen.findByText(`${words}.`);

test("with history the first line counts the runs that failed in the last 24 hours", async () => {
  giveRecent(3, [{ toMs: SINCE }]);
  await show(failedOnNode);
  const count = await counted("3 failed in the last 24 hours");
  const link = screen.getByRole("link", { name: FAILED_RUNS });
  expect(link).toHaveAttribute("href", "/runs?state=Failed");
  expect(link).toHaveTextContent(/^All failed runs, latest first$/);
  // The count is no part of the link, which opens more runs than are counted.
  expect(link).not.toContainElement(count);
  // The answer was built at the node's time, and history had all that the node had.
  expect(count.closest("[title]")).toHaveAttribute("title", "Ended runs are from history, as of 03:12:30.");
  expect(screen.queryByText(/ended runs? failed/)).toBeNull();
  expect(node.calls).toContain("getRecentRuns  0");
});

test("a gap of history that reaches into the 24 hours makes the count the least there are", async () => {
  giveRecent(3, [{ fromMs: SINCE - 1000n, toMs: SINCE + 1000n }]);
  await show(failedOnNode);
  const count = await counted("At least 3 failed in the last 24 hours");
  expect(count.closest("[title]")?.getAttribute("title")).toMatch(
    /^Ended runs are from history, .* may be missing: the journal no longer had them\.$/,
  );
});

test("with history and no run that failed in the 24 hours the first line says nothing of failures", async () => {
  giveRecent(0);
  await show(failedOnNode);
  await historySaid();
  await vi.waitFor(() => expect(failedLink()).toBeNull());
});

test.each<[string, () => void]>([
  ["is not kept", () => {}],
  [
    "does not answer",
    () => {
      node.fails = { getRecentRuns: Code.Unavailable };
    },
  ],
  [
    "has not answered",
    () => {
      node.delay = 60_000;
    },
  ],
])("where history %s the first line is as without it", async (name, set) => {
  set();
  await show(failedOnNode);
  if (name !== "has not answered") await historySaid();
  expect(screen.getByRole("link", { name: TODAY })).toHaveAttribute("title", "Among the runs that server-1 lists.");
  expect(screen.queryByText(/24 hours/)).toBeNull();
});

const ran = (run: string, state: RunState, endedMs: bigint) => ({ run, flow: "f", key: run, state, endedMs });
const good = (run: string, endedMs: bigint) => ran(run, RunState.SUCCEEDED, endedMs);
const bad = (run: string, endedMs: bigint) => ran(run, RunState.FAILED, endedMs);
// The node lists a run that ended since history's time, and others that ended long before it.
const lately: Init = { ended: [good("3", at(3, 12, 30)), ...(failedOnNode.ended ?? [])] };

test.each<[string, Init]>([
  ["with no failure since its time among what the node lists", lately],
  ["where the node lists no run that ended", {}],
])("history behind the page %s gives the count", async (_name, listed) => {
  giveRecent(3, [], 8n);
  await show(listed, { seq: 9n });
  const count = await counted("3 failed in the last 24 hours");
  expect(count.closest("[title]")).toHaveAttribute("title", "Ended runs are from history, up to 03:12:29.");
});

test("history behind the page with no failure in the 24 hours or since its time says nothing", async () => {
  giveRecent(0, [], 8n);
  await show(lately, { seq: 9n });
  await historySaid();
  await vi.waitFor(() => expect(failedLink()).toBeNull());
});

test.each([0, 3])("a failure the node lists from history's time on keeps the node's words, at %i", async (failed) => {
  giveRecent(failed, [], 8n);
  await show({ ended: [bad("1", at(3, 12, 29)), bad("2", at(1, 0))] }, { seq: 9n });
  await historySaid();
  // Long enough for the answer to be drawn.
  await pass(50);
  expect(screen.getByRole("link", { name: TODAY })).toHaveAttribute("title", "Among the runs that server-1 lists.");
  expect(screen.queryByText(/24 hours/)).toBeNull();
});

test("where all that the node lists ended since history's time, it may lack a failure: the node's words", async () => {
  giveRecent(3, [], 8n);
  await show({ ended: [good("1", at(3, 12, 30)), good("2", at(3, 12, 29))] }, { seq: 9n });
  await historySaid();
  await pass(50);
  // The node's words at no failure among what it lists: nothing.
  expect(failedLink()).toBeNull();
});

test("history that has caught up with the page gives the count, whatever ended at its time", async () => {
  giveRecent(3, [], 9n);
  await show({ ended: [bad("1", at(3, 12, 29))] }, { seq: 9n });
  expect(await counted("3 failed in the last 24 hours")).toBeVisible();
});

test("when history stops answering the first line goes back to the node's words", async () => {
  giveRecent(3);
  await show(failedOnNode);
  await counted("3 failed in the last 24 hours");
  node.fails = { getRecentRuns: Code.Unavailable };
  await act(() => queryClient.refetchQueries({ queryKey: recentRunsQuery("", 0).queryKey }));
  expect(await screen.findByRole("link", { name: TODAY })).toBeVisible();
  expect(screen.queryByText(/24 hours/)).toBeNull();
});

const NOT_KNOWN = "Failures of the last 24 hours are not known: history does not answer.";
const LOST = "The call for ended runs got no answer, so recent failures are not known.";
const askHistory = () => act(() => queryClient.refetchQueries({ queryKey: recentRunsQuery("", 0).queryKey }));
function silence() {
  node.says = "history did not answer";
  node.fails = { getRecentRuns: Code.Unavailable };
}

test("where history that answered no longer does, the first line says that the failures are not known", async () => {
  giveRecent(3);
  await show(failedOnNode);
  await counted("3 failed in the last 24 hours");
  silence();
  await askHistory();
  const words = await screen.findByText(NOT_KNOWN);
  // Beside what the node itself lists, and in place of the count, which is old now.
  expect(screen.getByRole("link", { name: TODAY })).toBeVisible();
  expect(screen.queryByText("3 failed in the last 24 hours.")).toBeNull();
  expect(screen.queryByRole("link", { name: FAILED_RUNS })).toBeNull();
  expect(words.closest("[aria-live]")).toHaveAttribute("aria-live", "polite");
  // The region was there before the words, which are then read out.
  node.fails = {};
  await askHistory();
  await counted("3 failed in the last 24 hours");
  expect(words).toBeInTheDocument();
  expect(words).toBeEmptyDOMElement();
});

test("history that says it does not answer is said so also where the node lists no failure", async () => {
  silence();
  await show({});
  expect(await screen.findByText(NOT_KNOWN)).toBeVisible();
  // While it is asked again it has not answered either.
  node.delay = 60_000;
  act(() => void queryClient.refetchQueries({ queryKey: recentRunsQuery("", 0).queryKey }));
  await pass(50);
  expect(screen.getByText(NOT_KNOWN)).toBeVisible();
});

test("a lost call is told of where history was heard before", async () => {
  giveRecent(3);
  await show(failedOnNode);
  await counted("3 failed in the last 24 hours");
  node.fails = { getRecentRuns: Code.Unavailable };
  await askHistory();
  expect(await screen.findByText(LOST)).toBeVisible();
});

test.each<[string, () => void]>([
  ["is not kept", () => {}],
  // Nothing has ever said that there is a history.
  [
    "was never reached",
    () => {
      node.says = undefined;
      node.fails = { getRecentRuns: Code.Unavailable };
    },
  ],
  [
    "has not answered",
    () => {
      node.delay = 60_000;
    },
  ],
])("where history %s nothing is said of what is not known", async (name, set) => {
  set();
  await show(failedOnNode);
  if (name !== "has not answered") await historySaid();
  await pass(50);
  expect(screen.getByRole("main")).not.toHaveTextContent(/not known/);
});

test("a run that was cancelled before it started reads so among the latest ended", async () => {
  const ended = { state: RunState.CANCELLED, endedMs: at(3, 4, 51) };
  await show({ ended: [{ ...ended, run: "8", flow: "orders", key: "a" }] });
  expect(screen.getByRole("row", { name: "orders a Cancelled 03:04:51 never started" })).toBeVisible();
});

test("the link after the count carries the count's time and why it says at least", async () => {
  giveRecent(3, [{ fromMs: SINCE - 1000n, toMs: SINCE + 1000n }]);
  await show(failedOnNode);
  const count = await counted("At least 3 failed in the last 24 hours");
  const words = count.closest("[title]")?.getAttribute("title") ?? "";
  expect(words).toMatch(/^Ended runs are from history, .* may be missing: the journal no longer had them\.$/);
  expect(screen.getByRole("link", { name: FAILED_RUNS })).toHaveAccessibleDescription(words);
});

test("while history answers, the count's time does not step back when the node moves on", async () => {
  const history = { seq: 5n, node: "server-1", timeMs: at(3, 1), nowMs: BigInt(NOW), gaps: [] };
  node.answers.getRecentRuns = { history, failed: 3, failedSinceMs: SINCE };
  await show({}, { seq: 5n });
  const titled = async () => (await counted("3 failed in the last 24 hours")).closest("[title]");
  expect(await titled()).toHaveAttribute("title", "Ended runs are from history, as of 03:12:30.");
  const moved = create(OverviewSchema, {});
  moved.head = create(HeadSchema, { ...head, seq: 6n });
  act(() => void queryClient.setQueryData(overviewQuery().queryKey, moved));
  await vi.waitFor(async () =>
    expect(await titled()).toHaveAttribute("title", "Ended runs are from history, up to 03:12:30."),
  );
  // History's next answer has read a little more and is still behind. It counts one run more, by which it is seen to
  // be drawn.
  node.answers.getRecentRuns = { history: { ...history, timeMs: at(3, 2) }, failed: 4, failedSinceMs: SINCE };
  await askHistory();
  const next = (await counted("4 failed in the last 24 hours")).closest("[title]");
  expect(next).toHaveAttribute("title", "Ended runs are from history, up to 03:12:30.");
});
