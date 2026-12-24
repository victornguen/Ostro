import { expect, test } from "vitest";
import { axisAt, dueMarks, MINUTE, place, ticks } from "./axis";

const NOW = Date.UTC(2026, 11, 24, 3, 12, 30);
const at = (hour: number, minute: number, second = 0) => Date.UTC(2026, 11, 24, hour, minute, second);
const clock = (time: number) => new Date(time).toISOString().slice(11, 16);

test("the axis starts on a tick and stands still until now passes the next one", () => {
  const axis = axisAt(NOW, 40);
  expect(axis).toStrictEqual({ start: at(2, 50), end: at(3, 30), step: 5 * MINUTE });
  expect(axisAt(NOW + 2 * MINUTE, 40)).toStrictEqual(axis);
  expect(axisAt(NOW + 5 * MINUTE, 40).start).toBe(at(2, 55));
});

test("the end of what is over lies near the right edge, with a step or two after it", () => {
  for (const minutes of [10, 40, 120] as const) {
    for (let now = NOW; now < NOW + 30 * MINUTE; now += 35_000) {
      const { end, step } = axisAt(now, minutes, true);
      expect(end - now).toBeGreaterThan(step);
      expect(end - now).toBeLessThanOrEqual(2 * step);
    }
  }
});

test("a span on the axis", () => {
  const axis = axisAt(NOW, 40);
  expect(place(axis, at(3, 0), at(3, 10))).toStrictEqual({ from: 0.25, to: 0.5 });
  // Not ended: it ends where now is, which moves.
  expect(place(axis, at(3, 0), undefined)).toStrictEqual({ from: 0.25, to: undefined });
  // Without a start, and with one before the axis, it begins at the edge.
  expect(place(axis, undefined, at(3, 0))).toStrictEqual({ from: 0, to: 0.25 });
  expect(place(axis, at(1, 0), at(3, 0))).toStrictEqual({ from: 0, to: 0.25 });
  // Over before the axis begins: nothing to draw.
  expect(place(axis, at(1, 0), at(2, 0))).toBeUndefined();
  expect(place(axis, undefined, at(2, 0))).toBeUndefined();
});

test("ticks that would touch the label of now are hidden", () => {
  const axis = axisAt(NOW, 40);
  const shown = (width: number) =>
    ticks(axis, NOW, width)
      .filter(({ hidden }) => !hidden)
      .map(({ time }) => clock(time));
  expect(ticks(axis, NOW, 786)).toHaveLength(7);
  expect(shown(786)).toStrictEqual(["02:55", "03:00", "03:05", "03:20", "03:25"]);
  expect(shown(230)).toStrictEqual(["03:00", "03:25"]);
  // Not measured yet.
  expect(shown(0)).toHaveLength(7);
});

test("where ticks are close together every other one has a label, the same ones when the axis moves on", () => {
  const shown = (now: number) =>
    ticks(axisAt(now, 40), now, 540)
      .filter(({ hidden }) => !hidden)
      .map(({ time }) => clock(time));
  expect(shown(NOW)).toStrictEqual(["03:00", "03:20"]);
  expect(shown(NOW + 10 * MINUTE)).toStrictEqual(["03:10", "03:30"]);
});

test("at every width and time two ticks have a label, and no two labels touch", () => {
  for (const minutes of [10, 40, 120] as const) {
    for (let width = 146; width <= 700; width += 3) {
      for (let now = NOW; now < NOW + 30 * MINUTE; now += 35_000) {
        const axis = axisAt(now, minutes);
        const places = ticks(axis, now, width)
          .filter(({ hidden }) => !hidden)
          .map(({ left }) => left * width);
        const said = `${minutes} min, ${width} px, ${clock(now)}`;
        expect(places.length, said).toBeGreaterThanOrEqual(2);
        for (const [index, place] of places.entries()) {
          if (index > 0) expect(place - places[index - 1], said).toBeGreaterThanOrEqual(36);
        }
      }
    }
  }
});

test("due times: one mark for one time, and a label only where it has room", () => {
  const axis = axisAt(NOW, 40);
  const due = (id: string, time?: number) => ({ id, nextDueMs: time === undefined ? undefined : BigInt(time) });
  const flows = [
    due("late", at(3, 25)),
    due("a", at(3, 15)),
    due("b", at(3, 15)),
    due("c", at(3, 16)),
    due("none"),
    due("far", at(5, 0)),
  ];
  const marks = dueMarks(axis, flows, 786);
  expect(marks.map(({ time, flows }) => [clock(time), flows])).toStrictEqual([
    ["03:15", ["a", "b"]],
    ["03:16", ["c"]],
    ["03:25", ["late"]],
  ]);
  expect(marks.map(({ label }) => label)).toStrictEqual([undefined, "c", "late"]);
  expect(dueMarks(axis, flows.slice(1, 3), 786)[0].label).toBe("a and 1 more");
});
