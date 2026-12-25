// What a page makes of history: the runs that ended, from a database that follows the journal and so may be behind the
// node that answers the rest of the page.
import { Code, ConnectError } from "@connectrpc/connect";
import { type Gap, type Head, type HistoryHead, type RunRow, RunState } from "../gen/console_pb";
import { formatTime, ms } from "./clock";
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
    ...live.ended.filter((row) => matches(row) && !over.has(row.run) && (ms(row.endedMs) ?? 0) >= past.upTo),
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

// How far history had got when it answered. `head` is the overview's: once history has its facts, what it holds is as
// new as the clock of the node that answered. Without it the time is that of history's latest fact.
export function upToWords({ seq, timeMs, nowMs }: HistoryHead, head?: Head): string {
  const caughtUp = head !== undefined && seq >= head.seq;
  // 0: it holds no fact yet, and that is no time. The ended runs on the page are then the node's: nothing is said of them.
  if (!caughtUp && !timeMs) return "History has not caught up yet.";
  const when = caughtUp ? `as of ${formatTime(ms(nowMs))}` : `up to ${formatTime(ms(timeMs))}`;
  return `Ended runs are from history, ${when}.`;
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
