// What a page makes of history: the runs that ended, from a database that follows the journal and so may be behind the
// node that answers the rest of the page.
import { Code, ConnectError } from "@connectrpc/connect";
import { useRef } from "react";
import { type Gap, type Head, type HistoryHead, type RunRow, RunState } from "../gen/console_pb";
import { formatLasted, formatTime, ms } from "./clock";
import { filtered, type RunFilter } from "./run";

export type PastFilter = { flow: string; states: RunState[]; keyStart: string };

const ENDED = [RunState.SUCCEEDED, RunState.FAILED, RunState.CANCELLED];
// The words of the State filter that only runs that ended can have. A Map: any text may stand in the address.
const STATES = new Map([
  ["ended", ENDED],
  ["Succeeded", [RunState.SUCCEEDED]],
  ["Failed", [RunState.FAILED]],
  ["Cancelled", [RunState.CANCELLED]],
]);

// What of the page's filter history can answer. Undefined: only unfinished runs are asked for, so it is not asked.
export function pastFilter({ flow = "", state, key = "" }: RunFilter): PastFilter | undefined {
  const states = state === undefined ? ENDED : STATES.get(state);
  return states && { flow, states, keyStart: key };
}

// `waiting`: it has said nothing yet. `not kept`: the node keeps no history. `silent`: history does not answer.
export type Kept = "waiting" | "kept" | "not kept" | "silent";

export function kept({ data, error }: { data?: unknown; error: Error | null }): Kept {
  if (!error) return data ? "kept" : "waiting";
  const { code } = ConnectError.from(error);
  if (code === Code.FailedPrecondition) return "not kept";
  // It refuses a flow or a key that no run can have, which only a node that keeps history does.
  return code === Code.InvalidArgument ? "kept" : "silent";
}

// Whether a run that the node lists ended at or after `upTo`, the time history has got to: it may not have it yet.
export const endedSince = ({ endedMs }: RunRow, upTo: number) => (ms(endedMs) ?? 0) >= upTo;

// Whether all that the node lists as ended did so at or after `upTo`: then nothing says how far back history lacks
// runs.
export const beyond = (ended: RunRow[], upTo: number) =>
  ended.length > 0 && ended.every((row) => endedSince(row, upTo));

// Unfinished runs, then those that ended, and no run twice. The node's answer and history's are of different ages, so
// each corrects the other: an end that history has takes a run off the unfinished ones, and an end that the node lists
// from `upTo` on, the time history has got to, is added until history has it.
export function merged(
  live: { runs: RunRow[]; ended: RunRow[] },
  past: { rows: RunRow[]; upTo: number },
  filter: RunFilter,
): RunRow[] {
  const over = new Set(past.rows.map(({ run }) => run));
  const unfinished = filtered(live.runs, filter).filter(({ run }) => !over.has(run));
  const wanted = pastFilter(filter);
  if (!wanted) return unfinished;
  // As history matches: it finds a key by its start and with regard to case. Its rows are held to the filter too,
  // since they may be those of the filter before this one.
  const matches = ({ flow, state, key }: RunRow) =>
    (!wanted.flow || flow === wanted.flow) && wanted.states.includes(state) && key.startsWith(wanted.keyStart);
  return [
    ...unfinished,
    ...live.ended.filter((row) => matches(row) && !over.has(row.run) && endedSince(row, past.upTo)),
    ...past.rows.filter(matches),
  ];
}

// A newer server wrote the run: this one cannot read it, however often it is asked. Its words are all that tells it from
// a history that does not answer, so the status and the words are matched together.
const UNREADABLE = "this server cannot read what history holds of this run";

// History gave the run, and the server could not make a page of it.
const UNBUILT = "the page could not be built";

// Why history gave no page of a run. `unknown`: it has no such run that ended, which it may have later.
export type NoPast = "not kept" | "unknown" | "unreadable" | "unbuilt" | "silent";

export function noPast(error: unknown): NoPast {
  const { code, rawMessage } = ConnectError.from(error);
  if (code === Code.FailedPrecondition) return "not kept";
  if (code === Code.NotFound) return "unknown";
  if (code === Code.Internal && rawMessage === UNBUILT) return "unbuilt";
  return code === Code.Unavailable && rawMessage === UNREADABLE ? "unreadable" : "silent";
}

// Whether history holds all that the node's answer does: it has got as far as that answer's `head`.
export const caughtUp = ({ seq }: HistoryHead, head?: Head) => head !== undefined && seq >= head.seq;

// The time a page last gave for each answer of history. Once history is silent the answer is judged no more: the node
// goes on, and by its new head the same rows would be dated earlier than the page has just said.
const given = new WeakMap<HistoryHead, bigint>();
export const lastGiven = (history: HistoryHead) => given.get(history) ?? history.timeMs;

// What a page last gave as the time of a list, and how far history had got then: from one answer to the next. Each list
// that the page has shown has its own, for as long as the page is drawn.
export type Last = { ms?: bigint; seq?: bigint };
export function useLast(list = ""): Last {
  const lists = useRef(new Map<string, Last>());
  const last = lists.current.get(list) ?? {};
  lists.current.set(list, last);
  return last;
}

// The list that a time is for, and the ended runs that the node lists beside it.
type Listed = { last: Last; ended: RunRow[] };

// The time up to which history has had everything: its latest fact's, or a later one that the page gave before, for
// this answer or for the one before it. Not the later one where history was set back since, or where something is
// missing after its latest fact: a gap, or an end that the node lists.
function reached(history: HistoryHead, { last, ended }: Listed): bigint {
  const { timeMs, seq, gaps } = history;
  const lacks = (upTo: bigint) =>
    gaps.some(({ fromMs = 0n, toMs }) => toMs > timeMs && fromMs < upTo) ||
    ended.some(({ endedMs = 0n }) => endedMs > timeMs && endedMs <= upTo);
  let upTo = timeMs;
  for (const at of [given.get(history), (last.seq ?? 0n) <= seq ? last.ms : undefined]) {
    if (at !== undefined && at > upTo && !lacks(at)) upTo = at;
  }
  return upTo;
}

// How far history had got when it answered. `head` is the overview's: once history has its facts, what it holds is as
// new as the clock of the node that answered. Without it the time is that of history's latest fact, or with `list` the
// one that `reached` gives: while history answers, a time on screen does not step back.
export function upToWords(history: HistoryHead, head?: Head, list?: Listed): string {
  const all = caughtUp(history, head);
  const upTo = all ? history.nowMs : list ? reached(history, list) : history.timeMs;
  // 0: it holds no fact yet, and that is no time. The ended runs on the page are then the node's: nothing is said of them.
  if (!all && !upTo) return "History has not caught up yet.";
  given.set(history, upTo);
  if (list) Object.assign(list.last, { ms: upTo, seq: history.seq });
  return `Ended runs are from history, ${all ? "as of" : "up to"} ${formatTime(ms(upTo))}.`;
}

// What a page says when history stops answering. `gone`: the call got no answer at all, so it may not be history that
// is silent. `timeMs` is the time last given for what stays on screen (`lastGiven`); without one there is nothing to
// date, and `without` says what that leaves out.
export function silentWords(gone: boolean, timeMs: bigint | undefined, without: string): string {
  const who = gone ? "The call for ended runs got no answer" : "History does not answer";
  if (!timeMs) return `${who}, so ${without}.`;
  return `${who}. ${gone ? "The ended runs are" : "Its runs are"} as of ${formatTime(ms(timeMs))}.`;
}

// What became of history, for the one region that reads it out: without its times, which would be read again with
// each. "From history" only where the page says so too: history holds something of what is on it.
export function heardWords(status: Kept, gone: boolean, history?: HistoryHead, head?: Head): string {
  if (status === "silent") return gone ? "The call for ended runs got no answer." : "History does not answer.";
  const held = status === "kept" && history !== undefined && (history.timeMs > 0n || caughtUp(history, head));
  return held ? "Ended runs are from history." : "";
}

export function gapWords(gaps: Gap[]): string | undefined {
  if (gaps.length === 0) return undefined;
  const spans = gaps.map(({ fromMs, toMs }) => {
    const to = formatTime(ms(toMs));
    return fromMs === undefined ? `before ${to}` : `between ${formatTime(ms(fromMs))} and ${to}`;
  });
  const which = spans.length > 1 ? `${spans.join(", and ")},` : spans[0];
  // Not only those that ended in a gap: history lets go of a run that was under way at one, and passes over its end.
  return `Runs that ended or were under way ${which} may be missing: the journal no longer had them.`;
}

export function median(values: number[]): number | undefined {
  const sorted = [...values].sort((a, b) => a - b);
  const middle = sorted.length / 2;
  // Of an even number, halfway between the two in the middle: half of them are still no more than it.
  return sorted.length === 0 ? undefined : (sorted[Math.ceil(middle) - 1] + sorted[Math.floor(middle)]) / 2;
}

// How long it ran, between its two recorded times. Undefined for one that never started.
export const lasted = ({ startedMs, endedMs }: RunRow) =>
  startedMs === undefined || endedMs === undefined ? undefined : ms(endedMs) - ms(startedMs);

const ENDINGS = new Map([
  [RunState.SUCCEEDED, "succeeded"],
  [RunState.FAILED, "failed"],
  [RunState.CANCELLED, "cancelled"],
]);

// A cancelled run without a start never started. Of any other only this is certain: that no start is recorded.
export const neverStarted = ({ state, startedMs }: RunRow) => startedMs === undefined && state === RunState.CANCELLED;

// What the marks of a strip add up to. A newer server may give a state that this page has no word for.
export function stripWords(rows: RunRow[]): string {
  if (rows.length === 1) {
    const [{ state }] = rows;
    const how = state === RunState.CANCELLED ? "was cancelled" : (ENDINGS.get(state) ?? "ended in another state");
    const took = lasted(rows[0]);
    const unstarted = neverStarted(rows[0]) ? "never started" : "its start is not recorded";
    return `The last run ${how} and ${took === undefined ? unstarted : `took ${formatLasted(took)}`}.`;
  }
  const ended = [...ENDINGS]
    .map(([state, word]) => [rows.filter((row) => row.state === state).length, word] as const)
    .concat([[rows.filter((row) => !ENDINGS.has(row.state)).length, "in another state"]])
    .filter(([count]) => count > 0)
    .map(([count, word]) => `${count} ${word}`);
  const half = median(rows.map(lasted).filter((took) => took !== undefined));
  const took = half === undefined ? "" : ` Half took ${formatLasted(half)} or less.`;
  return `Of the last ${rows.length}: ${ended.join(", ")}.${took}`;
}
