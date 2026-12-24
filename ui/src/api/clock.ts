// The console's time: the servers' clock as far as the last answer told it, and how old that answer is.
import type { Head } from "../gen/console_pb";
import { settings } from "./settings";

const NOT_RECORDED = "not recorded";

// The one conversion of a server's 64-bit number: nothing else does arithmetic on a `bigint`.
export function ms(value: bigint): number;
export function ms(value?: bigint): number | undefined;
export function ms(value?: bigint): number | undefined {
  return value === undefined ? undefined : Number(value);
}

let last: { now: number; behind: number; wall: number; monotonic: number } | undefined;

export function noteHead(head: Head | undefined): void {
  if (!head) return;
  const now = ms(head.nowMs);
  last = { now, behind: now - ms(head.asOfMs), wall: Date.now(), monotonic: performance.now() };
}

// The larger of the two clocks: the monotonic one may stand still while a laptop sleeps, and the wall clock may be
// set back. Either way, data must not look younger than it is.
function since(answer: NonNullable<typeof last>): number {
  return Math.max(Date.now() - answer.wall, performance.now() - answer.monotonic);
}

export function serverNow(): number | undefined {
  return last && last.now + since(last);
}

// A node may hand out one answer for a while: its age when it left the node counts too.
export function age(): number | undefined {
  return last && since(last) + last.behind;
}

export function isStale(ageMs: number, updates: number): boolean {
  return updates === 0 || ageMs > 3 * updates;
}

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
