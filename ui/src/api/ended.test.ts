import { create } from "@bufbuild/protobuf";
import { expect, test } from "vitest";
import { RunRowSchema, RunState } from "../gen/console_pb";
import { endedByFlow, endedSince } from "./ended";

const row = (run: string, flow: string, endedMs?: bigint) =>
  create(RunRowSchema, { run, flow, key: `k${run}`, state: RunState.SUCCEEDED, endedMs });
const runs = (rows: { run: string }[]) => rows.map(({ run }) => run);

// The latest end first, as a server lists them. The last has no time of its end: a server sends no such ended run, but
// the field may be absent.
const ended = [row("2", "b", 400n), row("3", "a", 300n), row("5", "a", 200n), row("1", "a", 100n), row("4", "a")];

test("the runs that ended from a moment on are the first of them", () => {
  expect(endedSince(ended, 200)).toBe(3);
  expect(endedSince(ended, 401)).toBe(0);
  // Nothing is said of when a run without a time of its end ended.
  expect(endedSince(ended, 0)).toBe(4);
});

test("each flow has its own latest ended runs, at most so many, the latest first", () => {
  const byFlow = endedByFlow(ended, 3);
  expect(runs(byFlow.get("a") ?? [])).toStrictEqual(["3", "5", "1"]);
  expect(runs(byFlow.get("b") ?? [])).toStrictEqual(["2"]);
  expect(byFlow.has("c")).toBe(false);
});
