import { create, type MessageInitShape } from "@bufbuild/protobuf";
import { beforeEach, expect, test, vi } from "vitest";
import { FailedBy, OverviewSchema, Rank, RunRowSchema, RunState, SpanKind, SpanSchema } from "../gen/console_pb";
import {
  emptyBoard,
  filtered,
  ordered,
  paramWords,
  type RunFilter,
  reasonLine,
  runState,
  spanText,
  summary,
} from "./run";
import { changeSettings } from "./settings";

const at = (hour: number, minute: number, second: number) => BigInt(Date.UTC(2026, 11, 24, hour, minute, second));

beforeEach(() => {
  vi.useFakeTimers({ now: Date.UTC(2026, 11, 24, 3, 12, 30) });
  changeSettings({ times: "utc" });
  return () => vi.useRealTimers();
});

type Row = MessageInitShape<typeof RunRowSchema>;
type Why = NonNullable<Row["remark"]>["why"];

const running = (why?: Why): Row => ({ state: RunState.RUNNING, remark: { why } });
const silent = running({ case: "agentSilent", value: { agent: "a" } });
const ready = running({ case: "poolWait", value: { pool: "p" } });
const retry = running({ case: "retryWait", value: { attempt: 1 } });
const queued: Row = { state: RunState.QUEUED, remark: { why: { case: "flowFull", value: {} } } };
const cancelling: Row = { state: RunState.CANCELLING, remark: { why: { case: "stopping", value: {} } } };

test.each<[string, Row, string, string, string]>([
  ["queued", queued, "Queued", "wait", "wait"],
  ["running", running(), "Running", "run", "run"],
  ["silent", silent, "Running, agent not connected", "run", "wait"],
  ["ready", ready, "Waiting", "wait", "wait"],
  ["sent", running({ case: "sent", value: { agent: "a" } }), "Waiting", "wait", "wait"],
  ["missing limit", running({ case: "limitMissing", value: { limit: "l" } }), "Waiting", "wait", "wait"],
  ["missing feature", running({ case: "featureMissing", value: { feature: "code" } }), "Waiting", "wait", "wait"],
  ["retry", retry, "Waiting to retry", "wait", "wait"],
  ["cancelling", cancelling, "Cancelling", "run", "off"],
  ["succeeded", { state: RunState.SUCCEEDED }, "Succeeded", "done", "done"],
  ["failed", { state: RunState.FAILED }, "Failed", "fail", "fail"],
  ["cancelled", { state: RunState.CANCELLED }, "Cancelled", "end", "off"],
  ["a state from a newer server", { state: 99 as RunState }, "State not known", "end", "off"],
])("the state of a run: %s", (_name, row, word, mark, tone) => {
  expect(runState(create(RunRowSchema, row))).toMatchObject({ word, mark, tone });
});

test.each<[string, Row[], number, [string, string]]>([
  ["none", [], 0, ["No run is unfinished.", ""]],
  ["one", [running()], 0, ["1 run is unfinished:", "1 running."]],
  ["two kinds", [running(), ready, queued], 0, ["3 runs are unfinished:", "1 running and 2 waiting."]],
  [
    "every kind",
    [silent, ready, ready, retry, ready, queued, cancelling, running()],
    0,
    ["8 runs are unfinished:", "1 running, 5 waiting, 1 cancelling, and 1 on an agent that is not connected."],
  ],
  [
    "some left out",
    [running(), silent],
    40,
    ["42 runs are unfinished.", "Of the 2 listed: 1 running and 1 on an agent that is not connected."],
  ],
])("the summary: %s", (_name, runs, runsLeftOut, parts) => {
  expect(summary(create(OverviewSchema, { runs, runsLeftOut }))).toStrictEqual(parts);
});

test("the two orders of the board", () => {
  const rows = [
    { run: "1", rank: 6, createdMs: 30n },
    { run: "2", rank: 0, createdMs: 10n },
    { run: "3", rank: 3, createdMs: 20n },
    { run: "4", rank: 3, createdMs: 40n },
  ].map((row) => create(RunRowSchema, row));
  const ids = (order: "attention" | "newest") => ordered(rows, order).map(({ run }) => run);
  // Within a rank the servers' order stays: the longest in its state first.
  expect(ids("attention")).toStrictEqual(["2", "3", "4", "1"]);
  expect(ids("newest")).toStrictEqual(["4", "1", "3", "2"]);
  expect(rows.map(({ run }) => run)).toStrictEqual(["1", "2", "3", "4"]);
});

test("a run is found by any part of its key, whatever its case, among what the other filters leave", () => {
  const rows = [
    { run: "1", flow: "a", key: "nightly-2026-12-23", state: RunState.RUNNING },
    { run: "2", flow: "a", key: "Manual-Night", state: RunState.SUCCEEDED },
    { run: "3", flow: "b", key: "night", state: RunState.SUCCEEDED },
    { run: "4", flow: "b", key: "day", state: RunState.SUCCEEDED },
  ].map((row) => create(RunRowSchema, row));
  const found = (filter: RunFilter) => filtered(rows, filter).map(({ run }) => run);
  expect(found({ key: "night" })).toStrictEqual(["1", "2", "3"]);
  expect(found({ key: "NIGHT-2026" })).toStrictEqual([]);
  expect(found({ key: "12-23" })).toStrictEqual(["1"]);
  expect(found({ key: "night", flow: "a", state: "ended" })).toStrictEqual(["2"]);
  expect(found({})).toStrictEqual(["1", "2", "3", "4"]);
});

const cron = { kind: { case: "everyMs" as const, value: 60_000n } };

test.each<[string, MessageInitShape<typeof OverviewSchema>, string]>([
  ["no flows", {}, "No flow has a schedule."],
  ["no schedule", { flows: [{ id: "a" }] }, "No flow has a schedule."],
  [
    "the earliest",
    {
      flows: [
        { id: "a", nextDueMs: at(4, 0, 0), schedule: cron },
        { id: "b", nextDueMs: at(3, 25, 0), schedule: cron },
      ],
    },
    "Next by schedule: b at 03:25:00.",
  ],
  ["a schedule with nothing due", { flows: [{ id: "a", schedule: cron }] }, "No flow is due by schedule."],
  [
    "one paused schedule",
    { flows: [{ id: "a", schedule: cron, paused: true }] },
    "No flow is due by schedule: a is paused.",
  ],
  [
    "several paused schedules, of the flows listed",
    { flows: ["a", "b", "c"].map((id) => ({ id, schedule: cron, paused: true })), flowsLeftOut: 1 },
    "Of the flows listed, none is due by schedule: a and 2 more are paused.",
  ],
  [
    "a paused flow without a schedule is not named",
    {
      flows: [
        { id: "a", paused: true },
        { id: "b", schedule: cron },
      ],
    },
    "No flow is due by schedule.",
  ],
  ["flows left out", { flows: [{ id: "a" }], flowsLeftOut: 3 }, "Of the flows listed, none is due by schedule."],
  [
    "a due time, flows left out",
    { flows: [{ id: "b", nextDueMs: at(3, 25, 0) }], flowsLeftOut: 3 },
    "Next by schedule, of the flows listed: b at 03:25:00.",
  ],
])("the empty board: %s", (_name, overview, text) => {
  expect(emptyBoard(create(OverviewSchema, overview))).toBe(text);
});

test.each<[MessageInitShape<typeof SpanSchema>, string]>([
  [{ kind: SpanKind.WAITING, fromMs: at(3, 0, 0) }, "queued since 03:00:00"],
  [
    { task: "t", attempt: 2, agent: "a", kind: SpanKind.RUNNING, fromMs: at(3, 0, 0) },
    "t, attempt 2 on a: running since 03:00:00",
  ],
  [{ task: "t", kind: SpanKind.RUNNING }, "t: running, start not recorded"],
  [
    { task: "t", attempt: 1, kind: SpanKind.FAILED, fromMs: at(3, 0, 10), toMs: at(3, 0, 28) },
    "t, attempt 1: failed at 03:00:28, after 18 s",
  ],
  [
    { task: "t", attempt: 1, kind: SpanKind.SUCCEEDED, toMs: at(3, 0, 28) },
    "t, attempt 1: succeeded at 03:00:28, start not recorded",
  ],
  [
    { task: "t", kind: SpanKind.WAITING, fromMs: at(3, 0, 0), toMs: at(3, 0, 30) },
    "t: waiting until 03:00:30, for 30 s",
  ],
  [
    { task: "t", kind: SpanKind.WAITING, fromMs: at(3, 11, 10), dueMs: at(3, 13, 40) },
    "t: waiting since 03:11:10, retries 03:13:40",
  ],
  // The servers send a due time for a retry and for an agent that is silent, and for nothing else.
  [
    { task: "t", attempt: 1, agent: "a", kind: SpanKind.CANCELLING, fromMs: at(3, 9, 12), dueMs: at(3, 14, 12) },
    "t, attempt 1 on a: cancelling since 03:09:12",
  ],
  [
    { task: "t", agent: "a", kind: SpanKind.AGENT_SILENT, fromMs: at(3, 9, 12), dueMs: at(3, 14, 12) },
    "t on a: running, agent not connected since 03:09:12, presumed gone 03:14:12",
  ],
  // Between two recorded times a short one has its tenth.
  [
    { task: "t", attempt: 1, kind: SpanKind.SUCCEEDED, fromMs: at(3, 0, 10), toMs: at(3, 0, 10) + 400n },
    "t, attempt 1: succeeded at 03:00:10, after 0.4 s",
  ],
])("a span in words: %#", (span, text) => {
  expect(spanText(create(SpanSchema, span))).toBe(text);
});

test.each([
  ["", ""],
  ["{}", ""],
  ['{"n":3,"mode":"fast","regions":["north"],"since":null}', 'n = 3, mode = fast, regions = ["north"], since = null'],
  // More digits than a number of the browser holds: as it was sent.
  ['{"n":9007199254740993}', '{"n":9007199254740993}'],
])("the parameters of a run: %s", (json, words) => {
  expect(paramWords(json)).toBe(words);
});

// The line under a run's heading: the task it is about, what that does or did, and in the quieter ink the time and
// what follows it.
const reason = "ValueError: sleep length must be non-negative";
type Times = { sinceMs?: bigint; startedMs?: bigint; endedMs?: bigint };
const failedRow = (why?: Why, more: Times & { task?: string; agent?: string } = {}): Row => ({
  state: RunState.FAILED,
  task: "slow",
  agent: "agent-2",
  sinceMs: at(3, 5, 0),
  remark: { why: why ?? { case: "failed", value: { reason, attempts: 2 } } },
  ...more,
});
const lost: Why = { case: "failed", value: { attempts: 2, latest: FailedBy.LOST } };
const took = { startedMs: at(3, 0, 0), endedMs: at(3, 1, 31) };
const retrying: Why = { case: "retryWait", value: { attempt: 1, reason: "RuntimeError: no", retryMs: at(3, 13, 40) } };

test.each<[string, Row, number, object]>([
  ["failed", failedRow(), 0, { task: "slow", after: " failed on agent-2 at ", rest: `03:05:00. ${reason}` }],
  [
    "failed, and two more",
    failedRow(),
    2,
    { task: "slow", after: " failed on agent-2 at ", rest: `03:05:00. ${reason}. 2 more tasks failed.` },
  ],
  [
    "failed, lost, and one more",
    failedRow(lost),
    1,
    {
      task: "slow",
      after: " failed on agent-2 at ",
      rest: "03:05:00. Attempt 2 was lost: its agent stopped answering. 1 more task failed.",
    },
  ],
  [
    "failed, with no agent and no time",
    failedRow(undefined, { agent: "", sinceMs: undefined }),
    0,
    { task: "slow", after: " failed at ", rest: `a time that was not recorded. ${reason}` },
  ],
  ["failed, and no task named", failedRow(undefined, { task: "", ...took }), 0, { rest: "Took 1 min 31 s." }],
  [
    "waiting to retry",
    { state: RunState.RUNNING, task: "flaky", remark: { why: retrying } },
    0,
    { task: "flaky", after: " waits.", rest: " Attempt 1 failed: RuntimeError: no. Retries at 03:13:40." },
  ],
  [
    "running",
    { state: RunState.RUNNING, task: "slow", rank: Rank.RUNNING, agent: "agent-1", sinceMs: at(3, 11, 58) },
    0,
    { task: "slow", after: " runs on agent-1, ", rest: "for 32 s." },
  ],
  [
    "running, since when not recorded",
    { state: RunState.RUNNING, task: "slow", rank: Rank.RUNNING, agent: "agent-1" },
    0,
    { task: "slow", after: " runs on agent-1." },
  ],
  [
    // It became ready after the servers last worked out why things wait: they send no reason of it yet.
    "ready, with no reason yet",
    { state: RunState.RUNNING, task: "b", rank: Rank.READY, sinceMs: at(3, 12, 30) },
    0,
    { task: "b", after: " waits." },
  ],
  [
    "on an agent that is not connected",
    {
      state: RunState.RUNNING,
      task: "post",
      agent: "agent-1",
      remark: { why: { case: "agentSilent", value: { agent: "agent-1", sinceMs: at(3, 9, 12) } } },
    },
    0,
    { task: "post", after: ":", rest: " agent-1 has not been connected since 03:09:12." },
  ],
  ["running, with no task to name", { state: RunState.RUNNING }, 0, {}],
  [
    "cancelling",
    {
      state: RunState.CANCELLING,
      task: "slow",
      remark: { why: { case: "stopping", value: { agent: "agent-1", task: "slow" } } },
    },
    0,
    { before: "Waiting for agent-1 to stop ", task: "slow", after: "." },
  ],
  [
    "queued",
    { state: RunState.QUEUED, remark: { why: { case: "flowFull", value: { running: 1, most: 1 } } } },
    0,
    { after: "The flow runs 1 at a time and 1 is running." },
  ],
  ["succeeded", { state: RunState.SUCCEEDED, ...took }, 0, { rest: "Took 1 min 31 s." }],
  [
    "cancelled after less than a second",
    { state: RunState.CANCELLED, startedMs: at(3, 0, 0), endedMs: at(3, 0, 0) + 400n },
    0,
    { rest: "Took 0.4 s." },
  ],
  ["cancelled before it started", { state: RunState.CANCELLED, endedMs: at(3, 1, 0) }, 0, {}],
])("the line under a run's heading: %s", (_name, row, more, line) => {
  expect(reasonLine(create(RunRowSchema, row), Number(at(3, 12, 30)), more)).toStrictEqual(line);
});

const failed = { task: "flaky", attempt: 1, agent: "a", kind: SpanKind.FAILED, fromMs: at(3, 0, 0), toMs: at(3, 0, 4) };
const FAILED_AT = "flaky, attempt 1 on a: failed at 03:00:04, after 4.0 s";

test.each<[string, MessageInitShape<typeof SpanSchema>, boolean, string]>([
  [
    "the task's own code",
    { failedBy: FailedBy.TASK, reason: "ValueError: no price" },
    true,
    ", in the task's own code, ValueError: no price",
  ],
  [
    "the platform, no reason",
    { failedBy: FailedBy.PLATFORM },
    true,
    ", outside the task's own code, reason not recorded",
  ],
  ["a lost attempt", { failedBy: FailedBy.LOST }, true, ", lost: its agent stopped answering"],
  ["a cause that was not told", {}, true, ", reason not recorded"],
  // A node's own span carries neither, and says nothing of what it was not given.
  ["a node's span", {}, false, ""],
])("a failed attempt in words says who failed it and why: %s", (_name, more, past, words) => {
  expect(spanText(create(SpanSchema, { ...failed, ...more }), past)).toBe(`${FAILED_AT}${words}`);
});

test("of an attempt that did not fail nothing is said to be missing", () => {
  const span = create(SpanSchema, { ...failed, kind: SpanKind.SUCCEEDED });
  expect(spanText(span, true)).toBe("flaky, attempt 1 on a: succeeded at 03:00:04, after 4.0 s");
});
