import "@testing-library/jest-dom/vitest";
import { create, type MessageInitShape } from "@bufbuild/protobuf";
import { Code } from "@connectrpc/connect";
import { QueryClientProvider } from "@tanstack/react-query";
import { RouterProvider } from "@tanstack/react-router";
import { act, cleanup, render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { overviewQuery, queryClient } from "../api/client";
import { noteAnswer } from "../api/clock";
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
  router.history.push("/");
  render(
    <QueryClientProvider client={queryClient}>
      <RouterProvider router={router} />
    </QueryClientProvider>,
  );
  await screen.findByRole("heading", { level: 1, name: "Overview" });
}

const board = () => screen.getByRole("region", { name: /^Unfinished runs/ });
const clock = () => screen.getByRole("region", { name: "Against the clock" });
const rows = () => within(within(board()).getByRole("table")).getAllByRole("row").slice(1);
const lane = (name: RegExp) => within(clock()).getByRole("img", { name });
const nowLabel = () => clock().querySelector(".now b")?.textContent;
const pass = (milliseconds: number) => act(() => vi.advanceTimersByTimeAsync(milliseconds));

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
  queryClient.setDefaultOptions({ queries: { ...queryClient.getDefaultOptions().queries, staleTime: Infinity } });
  changeSettings({ updates: 0, times: "utc", motion: "full" });
});
afterEach(() => {
  cleanup();
  queryClient.clear();
  vi.useRealTimers();
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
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

test("the first line counts the failed runs among those that the server remembers, and leads to them", async () => {
  const row = { flow: "f", endedMs: at(1, 0) };
  await show({
    ended: [
      { ...row, run: "1", key: "a", state: RunState.FAILED },
      { ...row, run: "2", key: "b", state: RunState.SUCCEEDED },
      { ...row, run: "3", key: "c", state: RunState.FAILED },
    ],
  });
  const link = screen.getByRole("link", { name: "2 failed among the ended runs server-1 remembers" });
  expect(link).toHaveAttribute("href", "/runs?state=Failed");
  cleanup();
  await show({ runs });
  expect(screen.queryByText(/failed among/)).toBeNull();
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
  expect(legend).toHaveLength(3);
  expect(legend).toContain("Failed");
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
  const region = screen.getByRole("region", { name: "Latest ended runs that server-1 remembers 2" });
  expect(within(region).getByRole("row", { name: "orders a Succeeded 03:04:51 2 min 31 s" })).toBeVisible();
  expect(within(region).getByRole("row", { name: "orders b Succeeded 03:04:51 not recorded" })).toBeVisible();
  expect(region).toHaveTextContent("Older runs are not kept yet.");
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
  const ended = screen.getByRole("region", { name: /^Latest ended runs/ });
  expect(ended).toHaveTextContent("server-1 remembers no run that ended.");
  expect(within(ended).queryByRole("table")).toBeNull();
});
