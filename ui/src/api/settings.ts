// What a person chose for this browser. Readable outside React, since polling and time formats depend on it.
import { useSyncExternalStore } from "react";
import { PROJECT } from "./project";

export type Settings = {
  theme: "system" | "light" | "dark";
  motion: "full" | "simple";
  // Milliseconds between requests; 0 is paused.
  updates: 1000 | 2000 | 5000 | 0;
  times: "local" | "utc";
  // The keys that act without a modifier: a person may need them off (WCAG 2.2, 2.1.4).
  shortcuts: "on" | "off";
};

export const CHOICES: { [K in keyof Settings]: readonly Settings[K][] } = {
  theme: ["system", "light", "dark"],
  motion: ["full", "simple"],
  updates: [1000, 2000, 5000, 0],
  times: ["local", "utc"],
  shortcuts: ["on", "off"],
};

const KEY = `${PROJECT.toLowerCase()}.console.settings`;
const REDUCED_MOTION = "(prefers-reduced-motion: reduce)";
const listeners = new Set<() => void>();

// Only what was chosen is stored, so that a default that follows the system keeps following it.
function stored(): Partial<Settings> {
  let value: Record<string, unknown> = {};
  try {
    value = JSON.parse(localStorage.getItem(KEY) ?? "{}") ?? {};
  } catch {
    // Not JSON, or the browser denies storage: nothing was chosen.
  }
  return Object.fromEntries(
    Object.entries(CHOICES)
      .filter(([name, values]) => (values as readonly unknown[]).includes(value[name]))
      .map(([name]) => [name, value[name]]),
  );
}

function resolve(): Settings {
  const reduced = globalThis.matchMedia?.(REDUCED_MOTION).matches;
  const motion = reduced ? "simple" : "full";
  return { theme: "system", motion, updates: 1000, times: "local", shortcuts: "on", ...chosen };
}

// The choices are held here, so that they apply while the page is open also where storage is denied or full; storage
// is how they survive a reload. It is read now and when another tab writes it.
let chosen = stored();
let current = resolve();

// The same object until something changes: React compares it.
export const settings = (): Settings => current;

export function applySettings(): void {
  const { theme, motion } = current;
  Object.assign(document.documentElement.dataset, { theme, motion });
}

function renew(): void {
  const next = resolve();
  if (JSON.stringify(next) === JSON.stringify(current)) return;
  current = next;
  applySettings();
  for (const listener of listeners) listener();
}

export function changeSettings(patch: Partial<Settings>): void {
  chosen = { ...chosen, ...patch };
  try {
    localStorage.setItem(KEY, JSON.stringify(chosen));
  } catch {
    // Denied or full: the choice holds until the page is left.
  }
  renew();
}

export function subscribe(listener: () => void): () => void {
  listeners.add(listener);
  return () => listeners.delete(listener);
}

export const useSettings = (): Settings => useSyncExternalStore(subscribe, settings);

// The system theme needs no listener: `color-scheme` follows it in CSS. The wish for less motion is read here.
globalThis.matchMedia?.(REDUCED_MOTION).addEventListener("change", renew);
globalThis.addEventListener("storage", ({ key }) => {
  // No key: storage was cleared.
  if (key !== null && key !== KEY) return;
  chosen = stored();
  renew();
});
