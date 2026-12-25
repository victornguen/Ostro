import { expect, test } from "vitest";
import { axisAt, dueMarks, endedAxis, gridFrom, MINUTE, noteSide, place, spaced, ticks, wholeAxis } from "./axis";

const NOW = Date.UTC(2026, 11, 24, 3, 12, 30);
const at = (hour: number, minute: number, second = 0) => Date.UTC(2026, 11, 24, hour, minute, second);
const clock = (time: number) => new Date(time).toISOString().slice(11, 16);

test("the axis starts on a tick and stands still until now passes the next one", () => {
  const axis = axisAt(NOW, 40);
  expect(axis).toStrictEqual({ start: at(2, 50), end: at(3, 30), step: 5 * MINUTE });
  expect(axisAt(NOW + 2 * MINUTE, 40)).toStrictEqual(axis);
  expect(axisAt(NOW + 5 * MINUTE, 40).start).toBe(at(2, 55));
});

test("now lies near the right edge on the axis of a run, with a step or two after it", () => {
  for (const minutes of [10, 40, 120] as const) {
    for (let now = NOW; now < NOW + 30 * MINUTE; now += 35_000) {
      const { end, step } = axisAt(now, minutes, true);
      expect(end - now).toBeGreaterThan(step);
      expect(end - now).toBeLessThanOrEqual(2 * step);
    }
  }
});

test("the whole of a run: from its start to a step or two after now, and never less than two minutes", () => {
  const started = at(3, 12, 31);
  for (const lasted of [0, 6_000, 90_000, 4 * MINUTE, 40 * MINUTE, 500 * MINUTE, 9000 * MINUTE]) {
    const now = started + lasted;
    const { start, end, step } = wholeAxis(started, now);
    const said = `${lasted} ms`;
    expect(start, said).toBeLessThanOrEqual(started);
    expect(started - start, said).toBeLessThan(step);
    expect(end - now, said).toBeGreaterThan(step);
    expect(end - start, said).toBeGreaterThanOrEqual(2 * MINUTE);
    // Whole ticks, and not so many that they crowd.
    expect((end - start) % step, said).toBe(0);
    expect((end - start) / step, said).toBeLessThanOrEqual(11);
  }
  expect(wholeAxis(started, started + 6000)).toStrictEqual({ start: at(3, 12, 30), end: at(3, 14, 30), step: 15_000 });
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
  // The lines of the ticks under the label of now go too, and no others.
  const bare = (width: number) => ticks(axis, NOW, width).filter((tick) => tick.bare);
  expect(
    ticks(axis, at(3, 11), 786)
      .filter((tick) => tick.bare)
      .map(({ time }) => clock(time)),
  ).toStrictEqual(["03:10"]);
  for (const { time, hidden } of bare(786)) {
    expect(hidden).toBe(true);
    expect(Math.abs(time - NOW)).toBeLessThanOrEqual(axis.step);
  }
  expect(bare(786).length).toBeGreaterThan(0);
  expect(bare(4000)).toHaveLength(0);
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

test("the whole of a run that ended: from its start to a little past its end, never less than five seconds", () => {
  const started = at(3, 12, 31) + 400;
  expect(endedAxis(started, started + 400)).toStrictEqual({ start: started, end: started + 5000, step: 1000 });
  expect(endedAxis(started, started + 8000)).toStrictEqual({ start: started, end: started + 8320, step: 2000 });
  expect(endedAxis(started, started + 25_000)).toStrictEqual({ start: started, end: started + 26_000, step: 5000 });
  expect(endedAxis(started, started + 60_000)).toStrictEqual({ start: started, end: started + 62_400, step: 10_000 });
  for (const lasted of [0, 4000, 90_000, 40 * MINUTE, 500 * MINUTE, 9000 * MINUTE]) {
    const { start, end, step } = endedAxis(started, started + lasted);
    const said = `${lasted} ms`;
    expect(start, said).toBe(started);
    expect(end - start, said).toBeCloseTo(Math.max(lasted * 1.04, 5000));
    expect((end - start) / step, said).toBeLessThanOrEqual(8);
  }
});

test("ticks stand at round times where the axis starts between two, and their lines with them", () => {
  const started = at(3, 12, 31) + 400;
  const axis = endedAxis(started, started + 4000);
  const marks = ticks(axis, started + 4000, 1000);
  expect(marks.map(({ time }) => time - at(3, 12, 30))).toStrictEqual([2000, 3000, 4000, 5000, 6000]);
  // The first line is 600 ms in, the next ones a step apart.
  expect(gridFrom(axis)).toBeCloseTo(600 / (5000 - 1000));
  // An axis that starts on a tick keeps its lines where they were.
  expect(gridFrom(axisAt(NOW, 40))).toBe(0);
  // No label runs over an edge of such an axis, or over the label of the end.
  const shown = ticks(axis, started + 4000, 200).filter(({ hidden }) => !hidden);
  for (const { left } of shown) expect(Math.min(left, 1 - left) * 200).toBeGreaterThanOrEqual(28);
});

test("two pins of one lane: the second has no label where the first's is", () => {
  const pin = (left: number) => ({ left, label: "retries 03:13:40" });
  expect(spaced([pin(0.5), pin(0.52)], 600)).toStrictEqual([true, false]);
  expect(spaced([pin(0.52), pin(0.5)], 600)).toStrictEqual([false, true]);
  expect(spaced([pin(0.2), pin(0.6)], 600)).toStrictEqual([true, true]);
  // No room up to the end of the lane, and a lane not measured yet.
  expect(spaced([pin(0.95)], 600)).toStrictEqual([false]);
  expect(spaced([pin(0.95), pin(0.96)], 0)).toStrictEqual([true, true]);
});

// The line of now, the lanes' width, whether all is over, and where the words of a lane without spans then stand.
test.each([
  ["room after the line, and before it too", 0.5, 1000, false, "right"],
  ["just 160px after it", 0.83, 1000, false, "right"],
  ["too little after it", 0.84, 1000, false, "before"],
  ["too little on either side, as on a narrow screen", 0.6, 220, false, undefined],
  ["over, with the line far enough along", 0.9, 1000, true, "left"],
  ["over, with the line near the start", 0.1, 1000, true, "right"],
  ["over, with too little on either side", 0.5, 300, true, undefined],
  ["not measured yet", 0.9, 0, false, "right"],
  ["not measured yet, over", 0.9, 0, true, "left"],
] as const)("a lane's words: %s", (_name, position, width, over, side) => {
  expect(noteSide(position, width, over)).toBe(side);
});
