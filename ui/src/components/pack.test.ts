import { create } from "@bufbuild/protobuf";
import { expect, test } from "vitest";
import { type Span, SpanKind, SpanSchema } from "../gen/console_pb";
import { pack } from "./pack";

const { SUCCEEDED, RUNNING, WAITING, FAILED, AGENT_SILENT, CANCELLING, CANCELLED } = SpanKind;

const span = (task: string, kind: SpanKind, from?: number, to?: number) =>
  create(SpanSchema, {
    task,
    kind,
    fromMs: from === undefined ? undefined : BigInt(from),
    toMs: to === undefined ? undefined : BigInt(to),
  });

// The sub-row of each span, in the order the spans were given.
function rows(spans: Span[]) {
  const { bars, count } = pack(spans);
  return { count, rows: spans.map((each) => bars.find((bar) => bar.span === each)?.row) };
}

test("tasks one after the other share the one row, also when they touch", () => {
  expect(rows([])).toStrictEqual({ count: 1, rows: [] });
  expect(rows([span("a", SUCCEEDED, undefined, 5), span("b", SUCCEEDED, 5, 9), span("c", RUNNING, 9)])).toStrictEqual({
    count: 1,
    rows: [0, 0, 0],
  });
});

test("two tasks at the same time have a row each, whichever is given first", () => {
  expect(rows([span("a", SUCCEEDED, 0, 4), span("b", RUNNING, 4), span("c", FAILED, 5, 8)])).toStrictEqual({
    count: 2,
    rows: [0, 0, 1],
  });
  expect(rows([span("late", RUNNING, 5), span("early", RUNNING, 4)])).toStrictEqual({ count: 2, rows: [1, 0] });
  // Without a start it began before all others.
  expect(rows([span("a", RUNNING, 1), span("b", RUNNING)])).toStrictEqual({ count: 2, rows: [1, 0] });
});

test("attempts of one task stay in one row beside a parallel task", () => {
  const chain = [span("a", FAILED, 0, 2), span("a", WAITING, 2, 6), span("a", RUNNING, 6)];
  expect(rows([chain[0], span("b", SUCCEEDED, 1, 3), chain[1], span("c", RUNNING, 4), chain[2]])).toStrictEqual({
    count: 2,
    rows: [0, 1, 0, 1, 0],
  });
});

test("an attempt that runs and is then told to stop stays in one row beside a parallel task", () => {
  const pair = [span("a", RUNNING, 0, 5), span("a", CANCELLING, 5)];
  expect(rows([pair[0], span("b", RUNNING, 1), pair[1]])).toStrictEqual({ count: 2, rows: [0, 1, 0] });
  expect(rows(pair)).toStrictEqual({ count: 1, rows: [0, 0] });
});

test("of five at once the last three share a row, and trouble is painted last", () => {
  const spans = [
    span("a", RUNNING, 0),
    span("b", RUNNING, 1),
    span("c", AGENT_SILENT, 2),
    span("d", SUCCEEDED, 3, 9),
    span("e", FAILED, 4, 8),
  ];
  expect(rows(spans)).toStrictEqual({ count: 3, rows: [0, 1, 2, 2, 2] });
  const last = pack(spans).bars.filter(({ row }) => row === 2);
  expect(last.map((bar) => bar.span.task)).toStrictEqual(["d", "e", "c"]);
});

test("the whole order of painting", () => {
  const kinds = [AGENT_SILENT, FAILED, CANCELLING, RUNNING, WAITING, SUCCEEDED, CANCELLED, 99 as SpanKind];
  const painted = pack(kinds.map((kind) => span("t", kind, 0))).bars.map((bar) => bar.span.kind);
  expect(painted).toStrictEqual([...kinds].reverse());
});
