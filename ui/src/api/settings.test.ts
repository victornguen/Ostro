import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { PROJECT } from "./project";

const KEY = `${PROJECT.toLowerCase()}.console.settings`;
const DEFAULTS = { theme: "system", motion: "full", updates: 1000, times: "local", shortcuts: "on" };
let reduced = false;
let motionChanged = () => {};

// The store as at the start of a page: it reads storage once, when it loads.
function load() {
  vi.resetModules();
  return import("./settings");
}

// What a change in another tab does here.
const changedElsewhere = (key: string | null) => window.dispatchEvent(new StorageEvent("storage", { key }));

beforeEach(() => {
  localStorage.clear();
  reduced = false;
  vi.stubGlobal("matchMedia", (query: string) => ({
    get matches() {
      return reduced && query === "(prefers-reduced-motion: reduce)";
    },
    addEventListener: (_event: string, listener: () => void) => {
      motionChanged = listener;
    },
  }));
});
afterEach(() => vi.unstubAllGlobals());

test("defaults", async () => {
  const { settings } = await load();
  expect(settings()).toStrictEqual(DEFAULTS);
});

test("animation is simple by default where the system asks for reduced motion, until the person chooses", async () => {
  reduced = true;
  const { settings, changeSettings } = await load();
  expect(settings().motion).toBe("simple");
  changeSettings({ motion: "full" });
  expect(settings().motion).toBe("full");
});

test("what is chosen is kept, and only that", async () => {
  const first = await load();
  first.changeSettings({ theme: "dark" });
  first.changeSettings({ updates: 0 });
  expect(JSON.parse(localStorage.getItem(KEY) ?? "")).toStrictEqual({ theme: "dark", updates: 0 });
  expect((await load()).settings()).toStrictEqual({ ...DEFAULTS, theme: "dark", updates: 0 });
});

test("storage is read when the page starts and when another tab changes it, not at each use", async () => {
  localStorage.setItem(KEY, JSON.stringify({ updates: 5000, times: "utc" }));
  const { settings, subscribe } = await load();
  expect(settings()).toMatchObject({ updates: 5000, times: "utc" });
  const heard = vi.fn();
  subscribe(heard);

  localStorage.setItem(KEY, JSON.stringify({ theme: "dark" }));
  expect(settings().updates).toBe(5000);
  changedElsewhere("something else");
  expect(settings().updates).toBe(5000);

  changedElsewhere(KEY);
  expect(settings()).toStrictEqual({ ...DEFAULTS, theme: "dark" });
  expect(document.documentElement.dataset.theme).toBe("dark");
  expect(heard).toHaveBeenCalledTimes(1);

  localStorage.clear();
  changedElsewhere(null);
  expect(settings()).toStrictEqual(DEFAULTS);
});

test.each(["{", "null", "7", '["dark"]', '{"theme":"purple","updates":3,"times":1,"motion":""}'])(
  "a stored value that cannot be used (%s) gives the defaults",
  async (stored) => {
    localStorage.setItem(KEY, stored);
    expect((await load()).settings()).toStrictEqual(DEFAULTS);
  },
);

test.each([
  ["denied", ["getItem", "setItem"]],
  ["full", ["setItem"]],
])("where storage is %s a change still applies while the page is open", async (_how, refused) => {
  const fail = () => {
    throw new DOMException("refused");
  };
  vi.stubGlobal("localStorage", {
    getItem: refused.includes("getItem") ? fail : () => null,
    setItem: fail,
  });
  const { settings, changeSettings } = await load();
  changeSettings({ theme: "dark" });
  changeSettings({ times: "utc" });
  expect(settings()).toStrictEqual({ ...DEFAULTS, theme: "dark", times: "utc" });
  expect(document.documentElement.dataset.theme).toBe("dark");
});

test("they are on the root element from the start and after each change", async () => {
  const { applySettings, changeSettings } = await load();
  const { dataset } = document.documentElement;
  applySettings();
  expect([dataset.theme, dataset.motion]).toStrictEqual(["system", "full"]);
  changeSettings({ theme: "light", motion: "simple" });
  expect([dataset.theme, dataset.motion]).toStrictEqual(["light", "simple"]);
});

test("a change of the system's wish for less motion applies at once, unless the person chose", async () => {
  const { settings, changeSettings, applySettings, subscribe } = await load();
  applySettings();
  const heard = vi.fn();
  subscribe(heard);
  reduced = true;
  motionChanged();
  expect(settings().motion).toBe("simple");
  expect(document.documentElement.dataset.motion).toBe("simple");
  expect(heard).toHaveBeenCalledTimes(1);

  changeSettings({ motion: "full" });
  reduced = false;
  motionChanged();
  reduced = true;
  motionChanged();
  expect(settings().motion).toBe("full");
  expect(document.documentElement.dataset.motion).toBe("full");
});

test("listeners are told, and the value stays the same object until something changes", async () => {
  const { settings, changeSettings, subscribe } = await load();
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
