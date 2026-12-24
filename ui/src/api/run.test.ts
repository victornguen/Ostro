import { create, type MessageInitShape } from "@bufbuild/protobuf";
import { beforeEach, expect, test, vi } from "vitest";
import { OverviewSchema, RunRowSchema, RunState, SpanKind, SpanSchema } from "../gen/console_pb";
import { emptyBoard, ordered, paramWords, runState, spanText, summary } from "./run";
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
