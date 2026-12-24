// Tasks of one run that work at the same time, drawn in rows of their own inside the run's lane.
import { ms } from "../api/clock";
import { type Span, SpanKind } from "../gen/console_pb";

// More rows than this would leave bars too thin to tell their kinds apart.
const MOST = 3;

// From the bottom to the top: where bars must share a place, trouble stays in sight. A kind not listed lies below all.
const PAINT = [
  SpanKind.CANCELLED,
  SpanKind.SUCCEEDED,
  SpanKind.WAITING,
  SpanKind.RUNNING,
  SpanKind.CANCELLING,
  SpanKind.FAILED,
  SpanKind.AGENT_SILENT,
];

const from = (span: Span) => ms(span.fromMs) ?? Number.NEGATIVE_INFINITY;
const to = (span: Span) => ms(span.toMs) ?? Number.POSITIVE_INFINITY;
const overlap = (a: Span, b: Span) => from(a) < to(b) && from(b) < to(a);

// Bars in the order to paint them, each with its row, and how many rows there are. A task keeps one row for all its
// attempts, and takes the first where it overlaps nothing; the last row takes whoever finds none.
export function pack(spans: Span[]): { bars: { span: Span; row: number }[]; count: number } {
  const tasks = new Map<string, Span[]>();
  // Not a difference, which is no number for two spans without a start.
  for (const span of [...spans].sort((a, b) => (from(a) < from(b) ? -1 : from(a) > from(b) ? 1 : 0))) {
    tasks.set(span.task, [...(tasks.get(span.task) ?? []), span]);
  }
  const rows: Span[][] = [];
  for (const own of tasks.values()) {
    const free = rows.findIndex((row) => !row.some((other) => own.some((span) => overlap(span, other))));
    const row = free >= 0 ? free : Math.min(rows.length, MOST - 1);
    rows[row] = [...(rows[row] ?? []), ...own];
  }
  const bars = rows
    .flatMap((row, index) => row.map((span) => ({ span, row: index })))
    .sort((a, b) => PAINT.indexOf(a.span.kind) - PAINT.indexOf(b.span.kind));
  return { bars, count: Math.max(1, rows.length) };
}
