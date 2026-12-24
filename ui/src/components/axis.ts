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

// `ofRun`: little comes after `now`, so it lies near the right edge, with room for its label. It lies there while the run
// goes on too, so that nothing jumps when it ends.
export function axisAt(now: number, minutes: Minutes, ofRun = false): Axis {
  const step = STEPS[minutes] * MINUTE;
  const behind = ofRun ? 1 - (2 * STEPS[minutes]) / minutes : BEHIND;
  const start = Math.floor((now - behind * minutes * MINUTE) / step) * step;
  return { start, end: start + minutes * MINUTE, step };
}

// Seconds between two ticks on an axis as long as a run. Past the last, whole days.
const RUN_STEPS = [15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 21_600, 43_200, 86_400];
const DAY = 1440 * MINUTE;
const LEAST = 2 * MINUTE;

// From the start of a run to now, with a step or two after it.
export function wholeAxis(from: number, now: number): Axis {
  const eighth = Math.max(LEAST, now - from) / 8;
  const seconds = RUN_STEPS.find((each) => each * 1000 >= eighth);
  const step = seconds ? seconds * 1000 : Math.ceil(eighth / DAY) * DAY;
  const start = Math.floor(from / step) * step;
  return { start, end: Math.max((Math.floor(now / step) + 2) * step, start + LEAST), step };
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
// The same with seconds, on an axis whose ticks are closer than a minute.
const CLEAR_SECONDS = 60;
const APART_SECONDS = 58;
// With less than this between two ticks, every other one has a label.
const ROOMY = 72;

// `width` in pixels; 0 while it is not measured. `hidden`: without a label. `bare`: the label of now stands in its
// place, so its line is not drawn either.
export function ticks(axis: Axis, now: number, width: number) {
  const marks: { time: number; left: number; hidden: boolean; bare: boolean }[] = [];
  for (let time = axis.start + axis.step; time < axis.end; time += axis.step) {
    marks.push({ time, left: at(axis, time), hidden: false, bare: false });
  }
  if (width === 0) return marks;
  const seconds = axis.step < MINUTE;
  const clear = seconds ? CLEAR_SECONDS : width < NARROW ? CLEAR_NARROW : CLEAR;
  const between = seconds ? APART_SECONDS : APART;
  const away = ({ left }: { left: number }) => Math.abs(left - at(axis, now)) * width;
  const free = marks.filter((mark) => away(mark) >= clear);
  const nearest = marks.reduce((near, mark) => (away(mark) < away(near) ? mark : near), marks[0]);
  const apart = at(axis, axis.start + axis.step) * width;
  // By the time and not by the place in the row: a tick keeps its label when the axis moves on.
  const shown = free.filter(({ time }) => apart >= ROOMY || (2 * apart >= between && (time / axis.step) % 2 === 0));
  // One time alone does not say how long the axis is.
  for (const mark of free) {
    if (shown.length >= 2) break;
    if (shown.every(({ left }) => Math.abs(left - mark.left) * width >= between)) shown.push(mark);
  }
  return marks.map((mark) => ({
    ...mark,
    hidden: !shown.includes(mark),
    // Where all the others have labels, a line without one would look like a gap: then both beside now go.
    bare: away(mark) < clear && (mark === nearest || apart >= ROOMY),
  }));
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
