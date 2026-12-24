import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { applySettings, changeSettings, settings, subscribe } from "./settings";

const KEY = "ostro.console.settings";
let reduced = false;

beforeEach(() => {
  localStorage.clear();
  reduced = false;
  vi.stubGlobal("matchMedia", (query: string) => ({
    matches: reduced && query === "(prefers-reduced-motion: reduce)",
  }));
});
afterEach(() => vi.unstubAllGlobals());

test("defaults", () => {
  expect(settings()).toStrictEqual({ theme: "system", motion: "full", updates: 1000, times: "local" });
});

test("animation is simple by default where the system asks for reduced motion, until the person chooses", () => {
  reduced = true;
  expect(settings().motion).toBe("simple");
  changeSettings({ motion: "full" });
  expect(settings().motion).toBe("full");
});

test("what is chosen is kept, and only that", () => {
  changeSettings({ theme: "dark" });
  changeSettings({ updates: 0 });
  expect(JSON.parse(localStorage.getItem(KEY) ?? "")).toStrictEqual({ theme: "dark", updates: 0 });
  expect(settings()).toStrictEqual({ theme: "dark", motion: "full", updates: 0, times: "local" });
  // The system's wish still counts, since no animation was chosen.
  reduced = true;
  expect(settings().motion).toBe("simple");
});

test("what was stored is read back", () => {
  localStorage.setItem(KEY, JSON.stringify({ updates: 5000, times: "utc" }));
  expect(settings()).toMatchObject({ updates: 5000, times: "utc" });
});

test.each(["{", "null", "7", '["dark"]', '{"theme":"purple","updates":3,"times":1,"motion":""}'])(
  "a stored value that cannot be used (%s) gives the defaults",
  (stored) => {
    localStorage.setItem(KEY, stored);
    expect(settings()).toStrictEqual({ theme: "system", motion: "full", updates: 1000, times: "local" });
  },
);

test("they are on the root element from the start and after each change", () => {
  const { dataset } = document.documentElement;
  applySettings();
  expect([dataset.theme, dataset.motion]).toStrictEqual(["system", "full"]);
  changeSettings({ theme: "light", motion: "simple" });
  expect([dataset.theme, dataset.motion]).toStrictEqual(["light", "simple"]);
});

test("listeners are told, and the value stays the same object until something changes", () => {
  const heard = vi.fn();
  const stop = subscribe(heard);
  const before = settings();
  expect(settings()).toBe(before);
  changeSettings({ times: "utc" });
  expect(heard).toHaveBeenCalledTimes(1);
  expect(settings()).not.toBe(before);
  stop();
  changeSettings({ times: "local" });
  expect(heard).toHaveBeenCalledTimes(1);
});
