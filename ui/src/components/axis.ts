// Where a time lies on the clock's axis. Positions are fractions of its width, so nothing is laid out again on resize.
import { ms } from "../api/clock";
import type { FlowRow } from "../gen/console_pb";

export const MINUTE = 60_000;

// Minutes shown, and minutes between two ticks.
const STEPS = { 10: 1, 40: 5, 120: 15 } as const;
export type Minutes = keyof typeof STEPS;

export type Range = { start: number; end: number };
export type Axis = Range & { step: number };

// Now lies in the middle or up to a step right of it, so that what is due next has room. The start is a tick: the axis
// stands still between two ticks and only now moves.
const BEHIND = 0.5;

// `over`: nothing comes after `now`, so it lies near the right edge, with room for its label.
export function axisAt(now: number, minutes: Minutes, over = false): Axis {
  const step = STEPS[minutes] * MINUTE;
  const behind = over ? 1 - (2 * STEPS[minutes]) / minutes : BEHIND;
  const start = Math.floor((now - behind * minutes * MINUTE) / step) * step;
  return { start, end: start + minutes * MINUTE, step };
}

export const at = ({ start, end }: Range, time: number) => (time - start) / (end - start);

const clamp = (value: number) => Math.min(1, Math.max(0, value));

// Undefined: outside the axis. A bar without `to` ends at now.
export function place(axis: Range, from: number | undefined, to: number | undefined) {
  if ((to !== undefined && to < axis.start) || (from !== undefined && from > axis.end)) return undefined;
  return {
    from: from === undefined ? 0 : clamp(at(axis, from)),
    to: to === undefined ? undefined : clamp(at(axis, to)),
  };
}

// On a lane narrower than this the label of now leaves out its seconds, so that times fit beside it.
export const NARROW = 215;
// From the middle of now's label to the middle of a tick's, and between two ticks' labels, in pixels.
const CLEAR = 52;
const CLEAR_NARROW = 36;
const APART = 36;
// With less than this between two ticks, every other one has a label.
const ROOMY = 72;

// `width` in pixels; 0 while it is not measured.
export function ticks(axis: Axis, now: number, width: number) {
  const marks: { time: number; left: number; hidden: boolean }[] = [];
  for (let time = axis.start + axis.step; time < axis.end; time += axis.step) {
    marks.push({ time, left: at(axis, time), hidden: false });
  }
  if (width === 0) return marks;
  const clear = width < NARROW ? CLEAR_NARROW : CLEAR;
  const free = marks.filter(({ left }) => Math.abs(left - at(axis, now)) * width >= clear);
  const apart = at(axis, axis.start + axis.step) * width;
  // By the time and not by the place in the row: a tick keeps its label when the axis moves on.
  const shown = free.filter(({ time }) => apart >= ROOMY || (2 * apart >= APART && (time / axis.step) % 2 === 0));
  // One time alone does not say how long the axis is.
  for (const mark of free) {
    if (shown.length >= 2) break;
    if (shown.every(({ left }) => Math.abs(left - mark.left) * width >= APART)) shown.push(mark);
  }
  return marks.map((mark) => ({ ...mark, hidden: !shown.includes(mark) }));
}

// Whether a label has room to the right of its mark, up to `end`; without room it is left out, and the mark's title
// says it. An estimate from the face's usual advance: measuring each would cost layout work.
export const fits = (text: string, left: number, end: number, width: number) =>
  width === 0 || (end - left) * width >= text.length * 6.4 + 14;

export type DueMark = { time: number; left: number; flows: string[]; label?: string };

export function dueMarks(axis: Range, flows: Pick<FlowRow, "id" | "nextDueMs">[], width: number): DueMark[] {
  const byTime = new Map<number, string[]>();
  for (const { id, nextDueMs } of flows) {
    const time = ms(nextDueMs);
    if (time === undefined || time < axis.start || time >= axis.end) continue;
    byTime.set(time, [...(byTime.get(time) ?? []), id]);
  }
  const marks = [...byTime]
    .sort(([a], [b]) => a - b)
    .map(([time, ids]) => ({ time, left: at(axis, time), flows: ids }));
  return marks.map((mark, index) => {
    const label = mark.flows.length === 1 ? mark.flows[0] : `${mark.flows[0]} and ${mark.flows.length - 1} more`;
    // With the time, which the label is shown with.
    return fits(`${label} 00:00`, mark.left, marks[index + 1]?.left ?? 1, width) ? { ...mark, label } : mark;
  });
}
