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
const RUN_STEPS = [1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 21_600, 43_200, 86_400];
const DAY = 1440 * MINUTE;
const LEAST = 2 * MINUTE;
const LEAST_ENDED = 5000;

// The first step of at least an eighth of what is shown, so that the ticks do not crowd.
function stepFor(eighth: number): number {
  const seconds = RUN_STEPS.find((each) => each * 1000 >= eighth);
  return seconds ? seconds * 1000 : Math.ceil(eighth / DAY) * DAY;
}

// From the start of a run to now, with a step or two after it.
export function wholeAxis(from: number, now: number): Axis {
  const step = stepFor(Math.max(LEAST, now - from) / 8);
  const start = Math.floor(from / step) * step;
  return { start, end: Math.max((Math.floor(now / step) + 2) * step, start + LEAST), step };
}

// Of a run that is over nothing more comes: from its start to a little past its end, so that a short one fills the
// lane. It starts between two ticks, and they stay at round times.
export function endedAxis(from: number, to: number): Axis {
  const length = Math.max((to - from) * 1.04, LEAST_ENDED);
  return { start: from, end: from + length, step: stepFor(length / 8) };
}

// Where the first line of the ticks is drawn, as CSS's `background-position` counts it; the others follow a step apart.
export const gridFrom = ({ start, end, step }: Axis) => (Math.ceil(start / step) * step - start) / (end - start - step);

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
  for (let time = (Math.floor(axis.start / axis.step) + 1) * axis.step; time < axis.end; time += axis.step) {
    marks.push({ time, left: at(axis, time), hidden: false, bare: false });
  }
  if (width === 0) return marks;
  const seconds = axis.step < MINUTE;
  const clear = seconds ? CLEAR_SECONDS : width < NARROW ? CLEAR_NARROW : CLEAR;
  const between = seconds ? APART_SECONDS : APART;
  const away = ({ left }: { left: number }) => Math.abs(left - at(axis, now)) * width;
  // An axis that does not begin and end on ticks may have one so near an edge that its label would run over it.
  const cut = axis.start % axis.step !== 0 || axis.end % axis.step !== 0;
  const inside = ({ left }: { left: number }) => !cut || Math.min(left, 1 - left) * width >= (seconds ? 28 : 16);
  const free = marks.filter((mark) => away(mark) >= clear && inside(mark));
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
  width === 0 || (end - left) * width >= labelWidth(text);
const labelWidth = (text: string) => text.length * 6.4 + 14;

// Which pins of one lane have room for their label, from the left: each label begins past the one before it.
export function spaced(pins: { left: number; label: string }[], width: number): boolean[] {
  const shown = pins.map(() => width === 0);
  let taken = 0;
  for (const [index, { left, label }] of [...pins.entries()].sort(([, a], [, b]) => a.left - b.left)) {
    if (left * width < taken || !fits(label, left, 1, width)) continue;
    shown[index] = true;
    taken = left * width + labelWidth(label);
  }
  return shown;
}

// Where a lane with nothing to draw says why: past the line of now, before it where there is no room past it, and at
// the lane's start when all is over. Undefined: nowhere, for lack of room.
export type Side = "left" | "right" | "before" | undefined;
// Less than this is too little for a lane's words, in pixels, past the 10 between them and the line.
const LEAST_ROOM = 160;

export function noteSide(position: number, width: number, over: boolean): Side {
  // Not measured yet.
  if (width === 0) return over ? "left" : "right";
  const before = position * width - 10 >= LEAST_ROOM;
  const after = (1 - position) * width - 10 >= LEAST_ROOM;
  if (over) return before ? "left" : after ? "right" : undefined;
  return after ? "right" : before ? "before" : undefined;
}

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
