import { create } from "@bufbuild/protobuf";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { HeadSchema } from "../gen/console_pb";
import { age, formatDuration, formatLasted, formatTime, isStale, ms, noteAnswer, serverNow } from "./clock";
import { changeSettings } from "./settings";

beforeEach(() => {
  localStorage.clear();
  window.dispatchEvent(new StorageEvent("storage"));
  // A zone with a half hour, so that local and UTC never read alike, also where the tests run in UTC.
  vi.stubEnv("TZ", "Asia/Kolkata");
  vi.useFakeTimers();
  vi.setSystemTime(Date.UTC(2026, 11, 24, 3, 12, 30));
});
afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllEnvs();
});

// The module keeps the latest answer for as long as the page lives, so this asks one that has heard of none.
test("nothing is known before an answer", async () => {
  vi.resetModules();
  const fresh = await import("./clock");
  expect(fresh.serverNow()).toBeUndefined();
  expect(fresh.age()).toBeUndefined();
  fresh.noteAnswer(undefined);
  expect(fresh.age()).toBeUndefined();
});

test("ms is the one conversion, and keeps an absent time absent", () => {
  expect(ms(undefined)).toBeUndefined();
  expect(ms(0n)).toBe(0);
  expect(ms(1_766_545_950_000n)).toBe(1_766_545_950_000);
});

test("the server's now and the data's age move on from the last answer", () => {
  noteAnswer(create(HeadSchema, { nowMs: 1000n, asOfMs: 400n }));
  expect(serverNow()).toBe(1000);
  expect(age()).toBe(600);
  vi.advanceTimersByTime(2000);
  expect(serverNow()).toBe(3000);
  expect(age()).toBe(2600);
});

test("the time a laptop slept counts, and a clock set back does not make data young", () => {
  noteAnswer(create(HeadSchema, { nowMs: 1000n, asOfMs: 1000n }));
  // The wall clock moves on while the monotonic one stands still.
  vi.setSystemTime(Date.now() + 3_600_000);
  expect(age()).toBe(3_600_000);
  noteAnswer(create(HeadSchema, { nowMs: 1000n, asOfMs: 1000n }));
  vi.advanceTimersByTime(5000);
  vi.setSystemTime(Date.now() - 3_600_000);
  expect(age()).toBe(5000);
});

test("data is stale when older than three intervals, and always while updates are paused", () => {
  expect(isStale(3000, 1000)).toBe(false);
  expect(isStale(3001, 1000)).toBe(true);
  expect(isStale(6000, 2000)).toBe(false);
  expect(isStale(15_001, 5000)).toBe(true);
  expect(isStale(0, 0)).toBe(true);
});

// "Today" is the servers', so here the browser's own clock is a week ahead of theirs.
function hearFromServers() {
  vi.setSystemTime(Date.UTC(2026, 11, 31));
  noteAnswer(create(HeadSchema, { nowMs: BigInt(Date.UTC(2026, 11, 24, 3, 12, 30)) }));
}

test("times in UTC", () => {
  changeSettings({ times: "utc" });
  hearFromServers();
  expect(formatTime(Date.UTC(2026, 11, 24, 3, 9, 2))).toBe("03:09:02");
  expect(formatTime(Date.UTC(2026, 11, 23, 20, 0, 0))).toBe("2026-12-23 20:00:00");
  expect(formatTime(undefined)).toBe("not recorded");
});

test("times in local time, where today is another day than in UTC", () => {
  changeSettings({ times: "local" });
  hearFromServers();
  expect(formatTime(Date.UTC(2026, 11, 24, 3, 9, 2))).toBe("08:39:02");
  expect(formatTime(Date.UTC(2026, 11, 23, 20, 0, 0))).toBe("01:30:00");
  expect(formatTime(Date.UTC(2026, 11, 23, 18, 0, 0))).toBe("2026-12-23 23:30:00");
  expect(formatTime(undefined)).toBe("not recorded");
});

test.each([
  [0, "0 s"],
  [999, "0 s"],
  [-5000, "0 s"],
  [31_000, "31 s"],
  [151_000, "2 min 31 s"],
  [662_500, "11 min 2 s"],
  [120_000, "2 min 0 s"],
  [3_900_000, "1 h 5 min"],
  [undefined, "not recorded"],
])("a duration of %s ms", (duration, text) => {
  expect(formatDuration(duration)).toBe(text);
});

// Between two recorded times the milliseconds are known, so a short one has its tenth.
test.each([
  [0, "under 0.1 s"],
  [99, "under 0.1 s"],
  [-5000, "under 0.1 s"],
  [100, "0.1 s"],
  [499, "0.4 s"],
  [1000, "1.0 s"],
  [9999, "9.9 s"],
  [10_000, "10 s"],
  [151_000, "2 min 31 s"],
  [undefined, "not recorded"],
])("how long something of %s ms lasted", (duration, text) => {
  expect(formatLasted(duration)).toBe(text);
});
