import { Code } from "@connectrpc/connect";
import {
  focusManager,
  InfiniteQueryObserver,
  onlineManager,
  type QueryKey,
  QueryObserver,
  type QueryObserverOptions,
} from "@tanstack/react-query";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { type RunPage, RunState, TaskState } from "../gen/console_pb";
import { node, resetNode } from "../test/transport";
import {
  cancel,
  endedRunsQuery,
  flowQuery,
  historyHeard,
  overviewQuery,
  pastRunQuery,
  queryClient,
  recentRunsQuery,
  runQuery,
  setPaused,
  sourceQuery,
  taskDataQuery,
  trigger,
} from "./client";
import { age, heard, isStale, pace, serverNow } from "./clock";
import { changeSettings } from "./settings";

vi.mock("@connectrpc/connect-web", () => import("../test/transport"));

const asked = () => node.calls.length;
const pass = (milliseconds: number) => vi.advanceTimersByTimeAsync(milliseconds);
let stop = () => {};

function watch() {
  const observer = new QueryObserver(queryClient, overviewQuery() as unknown as QueryObserverOptions<unknown, Error>);
  stop = observer.subscribe(() => {});
  return observer;
}

beforeEach(() => {
  localStorage.clear();
  window.dispatchEvent(new StorageEvent("storage"));
  vi.useFakeTimers();
  resetNode();
  queryClient.mount();
});
afterEach(() => {
  stop();
  queryClient.unmount();
  queryClient.clear();
  focusManager.setFocused(undefined);
  changeSettings({ updates: 1000 });
  vi.useRealTimers();
});

test("an answer's head is what the clock reads", async () => {
  vi.setSystemTime(5000);
  await queryClient.fetchQuery(overviewQuery());
  expect(serverNow()).toBe(5000);
  expect(age()).toBe(0);
});

test("each page asks for its own", async () => {
  await queryClient.fetchQuery(overviewQuery());
  await queryClient.fetchQuery(flowQuery("chain"));
  await queryClient.fetchQuery(runQuery("4294967297"));
  expect(node.calls).toStrictEqual(["getOverview", "getFlow chain", "getRun 4294967297"]);
  const keys: QueryKey[] = [overviewQuery().queryKey, flowQuery("chain").queryKey, runQuery("7").queryKey];
  expect(keys).toStrictEqual([["overview"], ["flow", "chain"], ["run", "7"]]);
});

test("asks as often as the settings say, not while paused, and again after", async () => {
  watch();
  await pass(3000);
  expect(asked()).toBe(4);

  changeSettings({ updates: 0 });
  await pass(0);
  const paused = asked();
  await pass(10_000);
  expect(asked()).toBe(paused);

  changeSettings({ updates: 5000 });
  await pass(0);
  const resumed = asked();
  await pass(4999);
  expect(asked()).toBe(resumed);
  await pass(1);
  expect(asked()).toBe(resumed + 1);
});

test("a hidden tab keeps asking, slowly, and is not old by the chosen interval", async () => {
  watch();
  await pass(0);
  focusManager.setFocused(false);
  // The timer that was running brings one more answer, and from then on the slow pace holds.
  await pass(1000);
  expect(asked()).toBe(2);
  await pass(14_999);
  expect(asked()).toBe(2);
  expect(isStale(age() ?? 0, 1000)).toBe(false);
  await pass(1);
  expect(asked()).toBe(3);
});

test("a hidden tab is old after three slow intervals, and a shown one after three chosen ones", () => {
  focusManager.setFocused(false);
  expect(isStale(45_000, 1000)).toBe(false);
  expect(isStale(45_001, 5000)).toBe(true);
  expect(isStale(0, 0)).toBe(true);
  focusManager.setFocused(true);
  expect(isStale(3001, 1000)).toBe(true);
});

test("an interval longer than the hidden pace holds while the tab is hidden", () => {
  focusManager.setFocused(false);
  expect(pace(20_000)).toBe(20_000);
  expect(isStale(60_000, 20_000)).toBe(false);
  expect(isStale(60_001, 20_000)).toBe(true);
});

test("on its return a tab asks at once, and then at the chosen interval", async () => {
  watch();
  await pass(0);
  focusManager.setFocused(false);
  await pass(6000);
  const hidden = asked();
  focusManager.setFocused(true);
  await pass(0);
  expect(asked()).toBe(hidden + 1);
  await pass(1000);
  expect(asked()).toBe(hidden + 2);
});

test("while updates are paused nothing is asked, hidden or shown", async () => {
  watch();
  await pass(0);
  changeSettings({ updates: 0 });
  await pass(0);
  const paused = asked();
  focusManager.setFocused(false);
  await pass(60_000);
  focusManager.setFocused(true);
  await pass(60_000);
  expect(asked()).toBe(paused);
});

test("keeps the last good answer when a request fails, and goes on asking", async () => {
  const observer = watch();
  await pass(0);
  const good = observer.getCurrentResult().data;
  expect(good).toBeDefined();

  node.down = true;
  await pass(4000);
  expect(observer.getCurrentResult().isError).toBe(true);
  expect(observer.getCurrentResult().data).toBe(good);
  expect(age()).toBe(4000);
  expect(asked()).toBe(5);

  node.down = false;
  await pass(1000);
  expect(observer.getCurrentResult().isError).toBe(false);
  expect(age()).toBe(0);
});

test("trigger and cancel pass on what they are given", async () => {
  await expect(trigger({ flow: "chain", key: "k" })).resolves.toMatchObject({ run: "4294967297", existed: false });
  await trigger({ flow: "chain", key: "k2", paramsJson: '{"n":1}' });
  await cancel("4294967297");
  expect(node.calls).toStrictEqual(["trigger chain k ", 'trigger chain k2 {"n":1}', "cancel 4294967297"]);
});

test("a call that fails is remembered until one is answered, whichever call that is", async () => {
  await queryClient.fetchQuery(overviewQuery());
  node.fails = { getOverview: Code.Unavailable };
  await expect(queryClient.fetchQuery(overviewQuery())).rejects.toThrow();
  expect(heard().failed).toBe(true);
  expect(heard().head?.node).toBe("server-1");
  await queryClient.fetchQuery(flowQuery("chain"));
  expect(heard().failed).toBe(false);
});

test.each([
  ["a run it does not know", Code.NotFound],
  ["parameters it will not take", Code.InvalidArgument],
  ["a state that does not allow it", Code.FailedPrecondition],
])("a server that refuses (%s) has answered", async (_name, code) => {
  node.down = true;
  await expect(queryClient.fetchQuery(overviewQuery())).rejects.toThrow();
  node.down = false;
  node.fails = { getRun: code };
  await expect(queryClient.fetchQuery(runQuery("7"))).rejects.toThrow();
  expect(heard().failed).toBe(false);
});

test("an accepted trigger is an answer, though it has no head", async () => {
  await queryClient.fetchQuery(overviewQuery());
  const before = heard().head;
  node.down = true;
  await expect(cancel("7")).rejects.toThrow();
  node.down = false;
  await trigger({ flow: "chain", key: "k" });
  expect(heard().failed).toBe(false);
  expect(heard().head).toBe(before);
});

test.each([
  ["in its own words", Code.Unavailable, "no leader is known now, and nothing was changed"],
  ["with no words, as an older leader does", Code.Unimplemented, ""],
])("a server that cannot pause and says so %s has answered", async (_name, code, words) => {
  await queryClient.fetchQuery(overviewQuery());
  node.fails = { setPaused: code };
  node.says = words;
  await expect(setPaused("tick", true)).rejects.toThrow();
  expect(node.calls.at(-1)).toBe("setPaused tick true");
  expect(heard().failed).toBe(false);
});

test("a call that gets no answer in time is a failure", async () => {
  await queryClient.fetchQuery(overviewQuery());
  node.delay = 60_000;
  const call = cancel("7");
  const settled = expect(call).rejects.toThrow();
  await pass(10_000);
  await settled;
  expect(heard().failed).toBe(true);
});

test("a call the console itself gave up says nothing of the server", async () => {
  await queryClient.fetchQuery(overviewQuery());
  node.delay = 60_000;
  const observer = watch();
  await pass(100);
  await queryClient.cancelQueries();
  await pass(0);
  expect(node.calls).toHaveLength(2);
  expect(observer.getCurrentResult().isError).toBe(false);
  expect(heard().failed).toBe(false);
});

const EVERY = { flow: "", states: [RunState.SUCCEEDED, RunState.FAILED, RunState.CANCELLED], keyStart: "" };

function watchHistory() {
  const observer = new InfiniteQueryObserver(queryClient, endedRunsQuery(EVERY));
  stop = observer.subscribe(() => {});
  return observer;
}

test("history is asked every 5 s, not in a hidden tab, at once on its return, and not while paused", async () => {
  node.answers.listEndedRuns = { runs: [] };
  watchHistory();
  await pass(0);
  await pass(4999);
  expect(asked()).toBe(1);
  await pass(1);
  expect(asked()).toBe(2);

  focusManager.setFocused(false);
  const hidden = asked();
  await pass(60_000);
  expect(asked()).toBe(hidden);
  focusManager.setFocused(true);
  await pass(0);
  expect(asked()).toBe(hidden + 1);

  changeSettings({ updates: 0 });
  await pass(0);
  const paused = asked();
  await pass(60_000);
  expect(asked()).toBe(paused);
});

test("the next page is asked before the last row, and from then on nothing asks history again", async () => {
  node.answers.listEndedRuns = {
    runs: [
      { run: "12", endedMs: 7n },
      { run: "9", endedMs: 5n },
    ],
    more: true,
  };
  const observer = watchHistory();
  await pass(0);
  await observer.fetchNextPage();
  expect(node.calls).toStrictEqual(["listEndedRuns  [4,5,6]  ", "listEndedRuns  [4,5,6]  5/9"]);

  // Every way in which a query is asked again: rows would move under the reader.
  await pass(20_000);
  focusManager.setFocused(false);
  await pass(20_000);
  focusManager.setFocused(true);
  await pass(0);
  onlineManager.setOnline(false);
  onlineManager.setOnline(true);
  await pass(0);
  changeSettings({ updates: 5000 });
  await pass(20_000);
  expect(asked()).toBe(2);
});

test("there is no next page after the last one", async () => {
  node.answers.listEndedRuns = { runs: [{ run: "9", endedMs: 5n }], more: false };
  const observer = watchHistory();
  await pass(0);
  expect(observer.getCurrentResult().hasNextPage).toBe(false);
});

test("a call of history says nothing of the node, whether it is answered, refused or not", async () => {
  const history = () => queryClient.fetchInfiniteQuery(endedRunsQuery(EVERY));
  await queryClient.fetchQuery(overviewQuery());
  node.fails = { listEndedRuns: Code.Unavailable };
  await expect(history()).rejects.toThrow();
  expect(heard().failed).toBe(false);

  node.fails = { getOverview: Code.Unavailable };
  await expect(queryClient.fetchQuery(overviewQuery())).rejects.toThrow();
  // History refused: this node keeps none.
  await expect(history()).rejects.toThrow();
  expect(heard().failed).toBe(true);
  node.answers.listEndedRuns = { runs: [] };
  await history();
  expect(heard().failed).toBe(true);
});

test("what the call for a task's source meets says nothing of the node, nor of history", async () => {
  const hash = "a".repeat(64);
  const source = () => queryClient.fetchQuery({ ...sourceQuery(hash), staleTime: 0 });
  await queryClient.fetchQuery(overviewQuery());
  node.answers.listEndedRuns = { history: { node: "server-1" }, runs: [] };
  await queryClient.fetchInfiniteQuery(endedRunsQuery(EVERY));
  // UNAVAILABLE would be the node's silence, and FAILED_PRECONDITION that it keeps no history.
  for (const code of [Code.Unavailable, Code.FailedPrecondition]) {
    node.fails = { getSource: code };
    await expect(source()).rejects.toThrow();
  }
  expect(heard().failed).toBe(false);
  expect(historyHeard()?.node).toBe("server-1");
  // Nor does its answer make up for a page that the node could not read.
  node.fails = { getOverview: Code.Unavailable };
  await expect(queryClient.fetchQuery(overviewQuery())).rejects.toThrow();
  node.fails = {};
  node.answers.getSource = { text: "def double(n):\n    return n * 2\n" };
  await source();
  expect(heard().failed).toBe(true);
});

function watchRecent() {
  node.answers.getRecentRuns = { history: {} };
  const query = recentRunsQuery("chain", 50) as unknown as QueryObserverOptions<unknown, Error>;
  stop = new QueryObserver(queryClient, query).subscribe(() => {});
}

test("the latest runs are asked for no more often than every 5 s, though the pages are every second", async () => {
  watchRecent();
  await pass(4999);
  expect(asked()).toBe(1);
  await pass(1);
  expect(asked()).toBe(2);
});

test("while updates are paused the latest runs are not asked for again", async () => {
  watchRecent();
  changeSettings({ updates: 0 });
  await pass(0);
  const paused = asked();
  await pass(30_000);
  expect(asked()).toBe(paused);
});

test("what the call for the latest runs meets says nothing of the node", async () => {
  const recent = () => queryClient.fetchQuery({ ...recentRunsQuery("chain", 50), staleTime: 0 });
  await queryClient.fetchQuery(overviewQuery());
  node.fails = { getRecentRuns: Code.Unavailable };
  await expect(recent()).rejects.toThrow();
  expect(heard().failed).toBe(false);
  // Nor does its answer make up for a page that the node could not read.
  node.fails = { getOverview: Code.Unavailable };
  await expect(queryClient.fetchQuery(overviewQuery())).rejects.toThrow();
  node.answers.getRecentRuns = { history: {} };
  await recent();
  expect(heard().failed).toBe(true);
});

function watchThe(query: unknown) {
  stop = new QueryObserver(queryClient, query as QueryObserverOptions<unknown, Error>).subscribe(() => {});
}

test.each<[string, () => void]>([
  ["the list of ended runs", () => void watchHistory()],
  ["the latest runs", () => watchThe(recentRunsQuery("chain", 50))],
])("once a server has said that it keeps no history, %s is not asked on an interval again", async (_name, watched) => {
  watched();
  await pass(60_000);
  expect(asked()).toBe(1);
});

test("a history that does not answer is asked on an interval as before", async () => {
  node.fails = { getRecentRuns: Code.Unavailable };
  watchThe(recentRunsQuery("chain", 50));
  await pass(10_000);
  expect(asked()).toBe(3);
});

test.each<[string, () => void]>([
  ["the latest runs", () => watchRecent()],
  ["a past run that is not answered yet", () => watchThe(pastRunQuery("7"))],
])("%s are not asked in a hidden tab, and are on its return", async (_name, watched) => {
  node.fails = { getPastRun: Code.NotFound };
  watched();
  await pass(0);
  focusManager.setFocused(false);
  const hidden = asked();
  await pass(60_000);
  expect(asked()).toBe(hidden);
  focusManager.setFocused(true);
  await pass(0);
  expect(asked()).toBe(hidden + 1);
});

test("a past run that is not answered is asked for every 5 s at most", async () => {
  node.fails = { getPastRun: Code.NotFound };
  watchThe(pastRunQuery("7"));
  await pass(4999);
  expect(asked()).toBe(1);
  await pass(1);
  expect(asked()).toBe(2);
});

const SPECS = { specs: [{ id: "double" }], params: [{ name: "n" }] };
const heldRun = () => queryClient.getQueryData<RunPage>(runQuery("7").queryKey);
const declared = () => [heldRun()?.specs.map(({ id }) => id), heldRun()?.params.map(({ name }) => name)];

test("what a run's version declares is asked for once, and every later answer has it", async () => {
  node.answers.getRun = { version: "v1", trigger: "manual", ...SPECS };
  watchThe(runQuery("7"));
  await pass(0);
  node.answers.getRun = { version: "v1", trigger: "schedule", ...SPECS };
  await pass(2000);
  expect(node.specsOf).toStrictEqual(["", "v1", "v1"]);
  expect(heldRun()?.trigger).toBe("schedule");
  expect(declared()).toStrictEqual([["double"], ["n"]]);
  // A page that is opened anew holds nothing yet.
  stop();
  await pass(0);
  watchThe(runQuery("7"));
  await pass(0);
  expect(node.specsOf.at(-1)).toBe("");
});

test("without declarations, or with another version's, none are made up", async () => {
  node.answers.getRun = { version: "v1" };
  watchThe(runQuery("7"));
  await pass(1000);
  expect(node.specsOf).toStrictEqual(["", ""]);
  node.answers.getRun = { version: "v1", ...SPECS };
  await pass(1000);
  // The tasks of the run are gone, and with them its version.
  node.answers.getRun = { version: "" };
  await pass(1000);
  expect(node.specsOf).toStrictEqual(["", "", "", "v1"]);
  expect(declared()).toStrictEqual([[], []]);
});

const RUNS = { states: String(TaskState.RUNNING), over: false, returned: false };
const DONE = { states: String(TaskState.SUCCEEDED), over: true, returned: true };

test("a task's values are asked for until they were answered for the task as it ended", async () => {
  const observer = new QueryObserver(queryClient, taskDataQuery("7", "double", RUNS) as never);
  stop = observer.subscribe(() => {});
  await pass(2000);
  expect(asked()).toBe(3);
  // The answer that is held was given before the end, and the next is of a server that has not read of it.
  observer.setOptions(taskDataQuery("7", "double", DONE) as never);
  await pass(1000);
  expect(asked()).toBe(4);
  node.answers.getTaskData = { outputsRecorded: true };
  await pass(1000);
  expect(asked()).toBe(5);
  await pass(60_000);
  expect(asked()).toBe(5);
});

test("while a task's values cannot be told they are asked for again, and nothing is said of the node", async () => {
  await queryClient.fetchQuery(overviewQuery());
  node.fails = { getTaskData: Code.Unavailable };
  node.says = "history has not read the end of this run yet";
  watchThe(taskDataQuery("7", "double", DONE));
  await pass(2000);
  expect(node.calls.filter((call) => call.startsWith("getTaskData"))).toHaveLength(3);
  expect(heard()).toMatchObject({ failed: false });
  // Not for a moment only: from here on at history's pace.
  await pass(4999);
  expect(node.calls.filter((call) => call.startsWith("getTaskData"))).toHaveLength(3);
  node.fails = {};
  // A run that ended before results were kept.
  node.answers.getTaskData = { fromHistory: true };
  await pass(1);
  await pass(60_000);
  expect(node.calls.filter((call) => call.startsWith("getTaskData"))).toHaveLength(4);
});

test("only failures in a row make the page ask for a task's values less often", async () => {
  const calls = () => node.calls.filter((call) => call.startsWith("getTaskData")).length;
  watchThe(taskDataQuery("7", "double", RUNS));
  await pass(0);
  for (let round = 0; round < 3; round++) {
    node.fails = { getTaskData: Code.Unavailable };
    await pass(2000);
    node.fails = {};
    await pass(1000);
  }
  expect(calls()).toBe(10);
  await pass(5000);
  expect(calls()).toBe(15);
  node.fails = { getTaskData: Code.Unavailable };
  await pass(3000);
  expect(calls()).toBe(18);
  await pass(4999);
  expect(calls()).toBe(18);
});

test("where no history is kept a task's values are not asked for again", async () => {
  node.fails = { getTaskData: Code.FailedPrecondition };
  watchThe(taskDataQuery("7", "double", DONE));
  await pass(60_000);
  expect(asked()).toBe(1);
});
