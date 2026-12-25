import { create, type MessageInitShape } from "@bufbuild/protobuf";
import { Code, ConnectError } from "@connectrpc/connect";
import { beforeEach, expect, test } from "vitest";
import { GapSchema, HeadSchema, HistoryHeadSchema, RunRowSchema, RunState } from "../gen/console_pb";
import { noteAnswer } from "./clock";
import { gapWords, kept, median, merged, noPast, pastFilter, stripWords, upToWords } from "./history";
import type { RunFilter } from "./run";
import { changeSettings } from "./settings";

const at = (hour: number, minute: number, second = 0) => BigInt(Date.UTC(2026, 11, 24, hour, minute, second));
const NOW = at(3, 12, 30);
const row = (init: MessageInitShape<typeof RunRowSchema>) => create(RunRowSchema, init);
const head = (seq: bigint) => create(HeadSchema, { seq, nowMs: NOW, asOfMs: NOW });

beforeEach(() => {
  changeSettings({ times: "utc" });
  noteAnswer(head(9n));
});

const ALL = [RunState.SUCCEEDED, RunState.FAILED, RunState.CANCELLED];

test.each<[string | undefined, RunState[] | undefined]>([
  [undefined, ALL],
  ["ended", ALL],
  ["Succeeded", [RunState.SUCCEEDED]],
  ["Failed", [RunState.FAILED]],
  ["Cancelled", [RunState.CANCELLED]],
  ["unfinished", undefined],
  ["Running", undefined],
  ["Queued", undefined],
  ["Waiting", undefined],
  ["Waiting to retry", undefined],
  ["Cancelling", undefined],
  // Any text may stand in the address, a name that every object has too.
  ["toString", undefined],
])("history is asked for the state %s as %j", (state, states) => {
  expect(pastFilter({ state })).toStrictEqual(states && { flow: "", states, keyStart: "" });
});

test("history is asked for the flow and the start of the key", () => {
  expect(pastFilter({ flow: "chain", key: "2026" })).toStrictEqual({ flow: "chain", states: ALL, keyStart: "2026" });
});

const unfinished = [
  row({ run: "10", flow: "chain", key: "night-a", state: RunState.RUNNING }),
  row({ run: "11", flow: "orders", key: "b-night", state: RunState.QUEUED }),
  // The overview is the older answer: history has its end already.
  row({ run: "8", flow: "chain", key: "night-b", state: RunState.RUNNING }),
];
const ended = [
  // Ended after history's time: it is not in history's rows yet.
  row({ run: "9", flow: "chain", key: "night-c", state: RunState.FAILED, endedMs: at(3, 12, 10) }),
  row({ run: "8", flow: "chain", key: "night-b", state: RunState.SUCCEEDED, endedMs: at(3, 12, 5) }),
  // Ended before history's time and not among its rows: a filtered page, or a gap. Not added.
  row({ run: "6", flow: "chain", key: "night-e", state: RunState.SUCCEEDED, endedMs: at(3, 10) }),
  row({ run: "5", flow: "orders", key: "b-night", state: RunState.SUCCEEDED, endedMs: at(3, 9) }),
];
const past = {
  upTo: Number(at(3, 12)),
  rows: [
    row({ run: "8", flow: "chain", key: "night-b", state: RunState.SUCCEEDED, endedMs: at(3, 12, 0) }),
    row({ run: "5", flow: "orders", key: "b-night", state: RunState.SUCCEEDED, endedMs: at(3, 9) }),
    row({ run: "4", flow: "chain", key: "Night-d", state: RunState.CANCELLED, endedMs: at(3, 8) }),
  ],
};
const listed = (filter: RunFilter) => merged({ runs: unfinished, ended }, past, filter).map(({ run }) => run);

test("unfinished runs come first, then ends that history lacks yet, then history's, and no run twice", () => {
  expect(listed({})).toStrictEqual(["10", "11", "9", "8", "5", "4"]);
  // As history has it: ended, though the overview still says that it runs.
  expect(merged({ runs: unfinished, ended }, past, {}).find(({ run }) => run === "8")?.state).toBe(RunState.SUCCEEDED);
});

test.each<[RunFilter, string[]]>([
  [{ flow: "chain" }, ["10", "9", "8", "4"]],
  [{ flow: "orders" }, ["11", "5"]],
  [{ state: "ended" }, ["9", "8", "5", "4"]],
  [{ state: "Failed" }, ["9"]],
  [{ state: "Succeeded" }, ["8", "5"]],
  [{ state: "Cancelled" }, ["4"]],
  [{ state: "unfinished" }, ["10", "11"]],
  [{ state: "Running" }, ["10"]],
  // Unfinished runs by any part of the key whatever its case; ended ones as history finds them, by its start.
  [{ key: "night" }, ["10", "11", "9", "8"]],
  [{ key: "Night" }, ["10", "11", "4"]],
])("the filter %j holds for all three parts", (filter, runs) => {
  expect(listed(filter)).toStrictEqual(runs);
});

test("what history said of the calls", () => {
  expect(kept({ error: null })).toBe("waiting");
  expect(kept({ data: {}, error: null })).toBe("kept");
  expect(kept({ error: new ConnectError("x", Code.FailedPrecondition) })).toBe("not kept");
  // History is kept and was there when this filter was last answered: what it says now is that it does not answer.
  expect(kept({ data: {}, error: new ConnectError("x", Code.Unavailable) })).toBe("silent");
  expect(kept({ error: new ConnectError("x", Code.DeadlineExceeded) })).toBe("silent");
  expect(kept({ error: new Error("the network") })).toBe("silent");
  // A flow or a key that no run can have: a node that keeps history says so.
  expect(kept({ error: new ConnectError("x", Code.InvalidArgument) })).toBe("kept");
});

const history = (init: MessageInitShape<typeof HistoryHeadSchema>) => create(HistoryHeadSchema, init);

test("the note names history's clock once it has the overview's facts, and its latest fact's time before", () => {
  const reached = history({ seq: 9n, timeMs: at(3, 1), nowMs: at(3, 12, 29) });
  expect(upToWords(reached, head(9n))).toBe("Ended runs are from history, as of 03:12:29.");
  expect(upToWords(reached, head(10n))).toBe("Ended runs are from history, up to 03:01:00.");
  expect(upToWords(reached)).toBe("Ended runs are from history, up to 03:01:00.");
  // It holds no fact yet, so there is no time to give.
  // It is said without a claim about the ended runs on the page, which are then the node's.
  expect(upToWords(history({ nowMs: NOW }), head(1n))).toBe("History has not caught up yet.");
});

test("a gap is told with its times, and without a start where history held nothing before", () => {
  const gap = (init: MessageInitShape<typeof GapSchema>) => create(GapSchema, init);
  const old = BigInt(Date.UTC(2026, 10, 2, 3, 10));
  expect(gapWords([])).toBeUndefined();
  expect(gapWords([gap({ fromMs: old, toMs: at(0, 0, 2) })])).toBe(
    "Runs that ended or were under way between 2026-11-02 03:10:00 and 00:00:02 may be missing: the journal no longer had them.",
  );
  expect(gapWords([gap({ toMs: at(0, 0, 2) })])).toBe(
    "Runs that ended or were under way before 00:00:02 may be missing: the journal no longer had them.",
  );
  expect(gapWords([gap({ toMs: old }), gap({ fromMs: at(1, 0), toMs: at(2, 0) })])).toBe(
    "Runs that ended or were under way before 2026-11-02 03:10:00, and between 01:00:00 and 02:00:00, may be missing: the journal no longer had them.",
  );
});

// The status and the message together: the message is the server's own, and nothing else of it says which this is.
const UNREADABLE = "this server cannot read what history holds of this run";
test.each<[Code, string, ReturnType<typeof noPast>]>([
  [Code.FailedPrecondition, "this server keeps no history", "not kept"],
  [Code.NotFound, "history has no such run that ended", "unknown"],
  [Code.Unavailable, UNREADABLE, "unreadable"],
  [Code.Unavailable, "history did not answer", "silent"],
  [Code.Internal, UNREADABLE, "silent"],
  [Code.Internal, "the page could not be built", "unbuilt"],
])("a page of a run that history did not give, with code %s and %j, is %s", (code, message, expected) => {
  expect(noPast(new ConnectError(message, code))).toBe(expected);
});

test("the median of none, of an odd and of an even number", () => {
  expect(median([])).toBeUndefined();
  expect(median([30, 10, 20])).toBe(20);
  expect(median([40, 10, 30, 20])).toBe(25);
});

test("a strip says how its runs ended, and how long half of those that ran took", () => {
  const ran = (state: RunState, seconds: number) => row({ state, startedMs: 0n, endedMs: BigInt(seconds * 1000) });
  const never = row({ state: RunState.CANCELLED, endedMs: 5000n });
  const succeeded = [ran(RunState.SUCCEEDED, 60), ran(RunState.SUCCEEDED, 151)];
  expect(stripWords([...succeeded, ran(RunState.FAILED, 200), never])).toBe(
    "Of the last 4: 2 succeeded, 1 failed, 1 cancelled. Half took 2 min 31 s or less.",
  );
  // What did not happen is not counted, and a run that never started is not one that took no time.
  expect(stripWords([ran(RunState.SUCCEEDED, 3), never])).toBe(
    "Of the last 2: 1 succeeded, 1 cancelled. Half took 3.0 s or less.",
  );
});

test.each<[RunState, number | undefined, string]>([
  [RunState.SUCCEEDED, 151, "The last run succeeded and took 2 min 31 s."],
  [RunState.FAILED, 4, "The last run failed and took 4.0 s."],
  [RunState.CANCELLED, 90, "The last run was cancelled and took 1 min 30 s."],
  [RunState.CANCELLED, undefined, "The last run was cancelled and never started."],
  [RunState.SUCCEEDED, undefined, "The last run succeeded and its start is not recorded."],
  [99 as RunState, 90, "The last run ended in another state and took 1 min 30 s."],
])("one run is said in a sentence of its own (%s, %s)", (state, seconds, words) => {
  const startedMs = seconds === undefined ? undefined : 0n;
  expect(stripWords([row({ state, startedMs, endedMs: BigInt((seconds ?? 5) * 1000) })])).toBe(words);
});

test("runs in a state the page does not know are counted as such", () => {
  const unknown = row({ state: 99 as RunState, endedMs: 1n });
  expect(stripWords([unknown, unknown])).toBe("Of the last 2: 2 in another state.");
  expect(stripWords([row({ state: RunState.FAILED, endedMs: 1n }), unknown])).toBe(
    "Of the last 2: 1 failed, 1 in another state.",
  );
});
