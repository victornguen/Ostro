// What a person chose for this browser. Readable outside React, since polling and time formats depend on it.
import { useSyncExternalStore } from "react";

export type Settings = {
  theme: "system" | "light" | "dark";
  motion: "full" | "simple";
  // Milliseconds between requests; 0 is paused.
  updates: 1000 | 2000 | 5000 | 0;
  times: "local" | "utc";
};

export const CHOICES: { [K in keyof Settings]: readonly Settings[K][] } = {
  theme: ["system", "light", "dark"],
  motion: ["full", "simple"],
  updates: [1000, 2000, 5000, 0],
  times: ["local", "utc"],
};

const KEY = "ostro.console.settings";
const listeners = new Set<() => void>();
let current: Settings | undefined;

// Only what was chosen is stored, so that a default that follows the system keeps following it.
function chosen(): Partial<Settings> {
  let stored: Record<string, unknown> = {};
  try {
    stored = JSON.parse(localStorage.getItem(KEY) ?? "{}") ?? {};
  } catch {
    // Not JSON, or the browser denies storage: nothing was chosen.
  }
  return Object.fromEntries(
    Object.entries(CHOICES)
      .filter(([name, values]) => (values as readonly unknown[]).includes(stored[name]))
      .map(([name]) => [name, stored[name]]),
  );
}

export function settings(): Settings {
  const reduced = globalThis.matchMedia?.("(prefers-reduced-motion: reduce)").matches;
  const next: Settings = {
    theme: "system",
    motion: reduced ? "simple" : "full",
    updates: 1000,
    times: "local",
    ...chosen(),
  };
  // The same object while nothing changes: React compares it.
  if (JSON.stringify(next) !== JSON.stringify(current)) current = next;
  return current ?? next;
}

export function applySettings(): void {
  const { theme, motion } = settings();
  Object.assign(document.documentElement.dataset, { theme, motion });
}

export function changeSettings(patch: Partial<Settings>): void {
  try {
    localStorage.setItem(KEY, JSON.stringify({ ...chosen(), ...patch }));
  } catch {
    // Storage denied or full: there is nowhere to keep the choice.
  }
  applySettings();
  for (const listener of listeners) listener();
}

export function subscribe(listener: () => void): () => void {
  listeners.add(listener);
  return () => listeners.delete(listener);
}

export const useSettings = (): Settings => useSyncExternalStore(subscribe, settings);
