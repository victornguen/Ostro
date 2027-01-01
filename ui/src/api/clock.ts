// What the calls have told of the servers: the top bar, the servers' clock and the age of the data all read it.
import { focusManager } from "@tanstack/react-query";
import { useSyncExternalStore } from "react";
import type { Head } from "../gen/console_pb";
import { settings } from "./settings";

const NOT_RECORDED = "not recorded";

// The one conversion of a server's 64-bit number: nothing else does arithmetic on a `bigint`.
export function ms(value: bigint): number;
export function ms(value?: bigint): number | undefined;
export function ms(value?: bigint): number | undefined {
  return value === undefined ? undefined : Number(value);
}

type Heard = {
  // The latest head, and when it arrived by both clocks.
  head?: Head;
  wall: number;
  monotonic: number;
  // Some call was answered, be it by a refusal, which has no head.
  answered: boolean;
  // The latest call failed, and none has been answered since.
  failed: boolean;
  // Why, when it was a server that said so: it is there, and cannot answer, or will not for who calls (`denied`).
  words?: string;
  denied?: boolean;
};

let record: Heard = { wall: 0, monotonic: 0, answered: false, failed: false };
const listeners = new Set<() => void>();

function keep(next: Heard) {
  record = next;
  for (const listener of listeners) listener();
}

function subscribe(listener: () => void) {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

export const heard = (): Heard => record;

export const useHeard = () => useSyncExternalStore(subscribe, heard);

// A page comes with its head; an accepted change and a refusal are answers without one.
export function noteAnswer(head?: Head): void {
  const arrived = head && { head, wall: Date.now(), monotonic: performance.now() };
  keep({ ...record, ...arrived, answered: true, failed: false, words: undefined, denied: false });
}

export function noteFailure(words?: string, denied = false): void {
  keep({ ...record, failed: true, words, denied });
}

// What `who`, a server, said instead of an answer. Undefined: nothing.
export const faultWords = (who: string, { words, denied }: { words?: string; denied?: boolean }) =>
  words && `${who} ${denied ? "refuses this" : "cannot answer"}: ${words}`;

// The larger of the two clocks: the monotonic one may stand still while a laptop sleeps, and the wall clock may be
// set back. Either way, data must not look younger than it is.
function since({ wall, monotonic }: Heard): number {
  return Math.max(Date.now() - wall, performance.now() - monotonic);
}

export function serverNow(): number | undefined {
  return record.head && ms(record.head.nowMs) + since(record);
}

// The age of the answer with this head, or of the latest one. A node may hand out one answer for a while: its age when
// it left the node counts too. Every answer comes from the page's one server, so its clock compares them.
export function age(head = record.head): number | undefined {
  const now = serverNow();
  return head && now !== undefined ? now - ms(head.asOfMs) : undefined;
}

// A hidden tab is asked for only so that its title can go on telling, so seldom.
const HIDDEN_MS = 15_000;

// How often the page in view asks now, by the chosen interval: 0 while updates are paused.
export function pace(updates: number): number {
  return updates === 0 || focusManager.isFocused() ? updates : Math.max(updates, HIDDEN_MS);
}

export function isStale(ageMs: number, updates: number): boolean {
  return updates === 0 || ageMs > 3 * pace(updates);
}

// A server's address as a person needs it.
export const nodeName = (address: string) => address.replace(/^[a-z][a-z\d+.-]*:\/\//i, "");

const two = (value: number) => String(value).padStart(2, "0");

function parts(time: number, utc: boolean): [string, string] {
  const at = new Date(time);
  const [year, month, day, hour, minute, second] = utc
    ? [at.getUTCFullYear(), at.getUTCMonth(), at.getUTCDate(), at.getUTCHours(), at.getUTCMinutes(), at.getUTCSeconds()]
    : [at.getFullYear(), at.getMonth(), at.getDate(), at.getHours(), at.getMinutes(), at.getSeconds()];
  return [`${year}-${two(month + 1)}-${two(day)}`, `${two(hour)}:${two(minute)}:${two(second)}`];
}

// `HH:MM:SS`, with the date when it is not today.
export function formatTime(time: number | undefined): string {
  if (time === undefined) return NOT_RECORDED;
  const utc = settings().times === "utc";
  const [date, clock] = parts(time, utc);
  return date === parts(serverNow() ?? Date.now(), utc)[0] ? clock : `${date} ${clock}`;
}

export function formatDuration(duration: number | undefined): string {
  if (duration === undefined) return NOT_RECORDED;
  const seconds = Math.max(0, Math.floor(duration / 1000));
  const minutes = Math.floor(seconds / 60);
  if (minutes === 0) return `${seconds} s`;
  if (minutes < 60) return `${minutes} min ${seconds % 60} s`;
  return `${Math.floor(minutes / 60)} h ${minutes % 60} min`;
}

// Between two recorded times the milliseconds are known, so under ten seconds the tenth is written. Not for a time
// counted up to now, which the page does not know so well.
export function formatLasted(duration: number | undefined): string {
  if (duration === undefined || duration >= 10_000) return formatDuration(duration);
  if (duration < 100) return "under 0.1 s";
  return `${(Math.floor(duration / 100) / 10).toFixed(1)} s`;
}
