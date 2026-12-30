// What a run's row and the overview say in words, and the board's orders. Why something waits is in `remark.ts`.
import type { Mark, Tone } from "../components/StateMark";
import { FailedBy, type Overview, Rank, type RunRow, RunState, type Span, SpanKind } from "../gen/console_pb";
import { formatDuration, formatLasted, formatTime, ms } from "./clock";
import { isPaused } from "./flow";
import { list, remarkText, sentence } from "./remark";

type Group = "running" | "waiting" | "cancelling" | "silent";
type StateView = { word: string; mark: Mark; tone: Tone; group?: Group };

export function runState({ state, remark }: RunRow): StateView {
  switch (state) {
    case RunState.QUEUED:
      return { word: "Queued", mark: "wait", tone: "wait", group: "waiting" };
    case RunState.CANCELLING:
      return { word: "Cancelling", mark: "run", tone: "off", group: "cancelling" };
    case RunState.SUCCEEDED:
      return { word: "Succeeded", mark: "done", tone: "done" };
    case RunState.FAILED:
      return { word: "Failed", mark: "fail", tone: "fail" };
    case RunState.CANCELLED:
      return { word: "Cancelled", mark: "end", tone: "off" };
    case RunState.RUNNING:
      break;
    default:
      return { word: "State not known", mark: "end", tone: "off" };
  }
  // To the servers the run is running; what its named task does is what a person wants to know.
  switch (remark?.why.case) {
    case "agentSilent":
      return { word: "Running, agent not connected", mark: "run", tone: "wait", group: "silent" };
    case "retryWait":
      return { word: "Waiting to retry", mark: "wait", tone: "wait", group: "waiting" };
    case "upstream":
    case "runFull":
    case "limitMissing":
    case "limitFull":
    case "limitKept":
    case "limitTooSmall":
    case "poolWait":
    case "featureMissing":
    case "sent":
      return { word: "Waiting", mark: "wait", tone: "wait", group: "waiting" };
    default:
      return { word: "Running", mark: "run", tone: "run", group: "running" };
  }
}

export const isUnfinished = ({ state }: RunRow) =>
  state === RunState.QUEUED || state === RunState.RUNNING || state === RunState.CANCELLING;

// Any other text in the address names no run, and cannot even be put into a request.
export const isRunId = (id: string) => /^\d{1,19}$/.test(id) && BigInt(id) < 2n ** 63n;

// `state` is `unfinished`, `ended`, or a state's word as the list shows it; `key` is any part of a run's key.
export type RunFilter = { flow?: string; state?: string; key?: string };

export function filtered(runs: RunRow[], { flow, state, key }: RunFilter): RunRow[] {
  const part = key?.toLowerCase();
  return runs.filter((row) => {
    if (flow !== undefined && row.flow !== flow) return false;
    if (part !== undefined && !row.key.toLowerCase().includes(part)) return false;
    if (state === undefined) return true;
    if (state === "unfinished" || state === "ended") return isUnfinished(row) === (state === "unfinished");
    return runState(row).word === state;
  });
}

// Empty: none were given.
export function paramWords(json: string): string {
  // A number read by JavaScript would lose digits past 2^53, so then the text is shown as it was sent.
  if (/\d{16}/.test(json)) return json;
  let params: unknown;
  try {
    params = JSON.parse(json || "{}");
  } catch {
    return json;
  }
  return Object.entries(params ?? {})
    .map(([name, value]) => `${name} = ${typeof value === "string" ? value : JSON.stringify(value)}`)
    .join(", ");
}

const GROUPS: [Group, string][] = [
  ["running", "running"],
  ["waiting", "waiting"],
  ["cancelling", "cancelling"],
  ["silent", "on an agent that is not connected"],
];

// How many runs are unfinished, and how many of the listed ones are in each state.
export function summary({ runs, runsLeftOut }: Overview): [string, string] {
  const total = runs.length + runsLeftOut;
  if (total === 0) return ["No run is unfinished.", ""];
  const groups = runs.map((row) => runState(row).group);
  const counts = GROUPS.map(([group, words]) => [groups.filter((each) => each === group).length, words] as const)
    .filter(([count]) => count > 0)
    .map(([count, words]) => `${count} ${words}`);
  const unfinished = total === 1 ? "1 run is unfinished" : `${total} runs are unfinished`;
  const detail = counts.length > 0 ? `${list(counts)}.` : "";
  if (runsLeftOut > 0) return [`${unfinished}.`, detail && `Of the ${runs.length} listed: ${detail}`];
  return detail ? [`${unfinished}:`, detail] : [`${unfinished}.`, ""];
}

// The overview's tab: how many runs are unfinished, and how many of them wait. Of those left out nothing says whether
// they do, so a count of the listed ones alone is only the least there are.
export function tabWords({ runs, runsLeftOut }: Overview): string {
  const total = runs.length + runsLeftOut;
  if (total === 0) return "No run is unfinished";
  const waiting = runs.filter((row) => runState(row).group === "waiting").length;
  if (waiting === 0) return `${total} unfinished`;
  const least = runsLeftOut > 0 ? "at least " : "";
  return `${total} unfinished, ${least}${waiting} ${waiting === 1 ? "waits" : "wait"}`;
}

// How many of the ended runs that the server lists have failed. It lists only the latest, so this is no count of a
// period.
export const failedListed = ({ ended }: Overview) => ended.filter(({ state }) => state === RunState.FAILED).length;

export type Order = "attention" | "newest";

export function ordered(runs: RunRow[], order: Order): RunRow[] {
  return [...runs].sort((a, b) => (order === "newest" ? ms(b.createdMs) - ms(a.createdMs) : a.rank - b.rank));
}

// Several names in the room of one: the first, and how many more.
export const andMore = ([first = "", ...rest]: string[]) => (rest.length ? `${first} and ${rest.length} more` : first);

export function emptyBoard({ flows, flowsLeftOut }: Overview): string {
  let next: { id: string; due: number } | undefined;
  for (const { id, nextDueMs } of flows) {
    const due = ms(nextDueMs);
    if (due !== undefined && (!next || due < next.due)) next = { id, due };
  }
  if (next) {
    return `Next by schedule${flowsLeftOut > 0 ? ", of the flows listed" : ""}: ${next.id} at ${formatTime(next.due)}.`;
  }
  const paused = flows.filter(isPaused).map(({ id }) => id);
  const why = paused.length > 0 ? `: ${andMore(paused)} ${paused.length === 1 ? "is" : "are"} paused.` : ".";
  if (flowsLeftOut > 0) return `Of the flows listed, none is due by schedule${why}`;
  return flows.some(({ schedule }) => schedule?.kind.case)
    ? `No flow is due by schedule${why}`
    : "No flow has a schedule.";
}

const SPAN_WORDS: Record<SpanKind, string> = {
  [SpanKind.UNSPECIFIED]: "state not known",
  [SpanKind.WAITING]: "waiting",
  [SpanKind.RUNNING]: "running",
  [SpanKind.SUCCEEDED]: "succeeded",
  [SpanKind.FAILED]: "failed",
  [SpanKind.CANCELLING]: "cancelling",
  [SpanKind.AGENT_SILENT]: "running, agent not connected",
  [SpanKind.CANCELLED]: "cancelled",
};
const ENDINGS = new Set([SpanKind.SUCCEEDED, SpanKind.FAILED, SpanKind.CANCELLED]);

// What a span's `due_ms` is the time of. The servers send it for these two kinds only.
export function dueText({ kind, dueMs }: Span): string | undefined {
  if (dueMs === undefined) return undefined;
  if (kind === SpanKind.AGENT_SILENT) return `presumed gone ${formatTime(ms(dueMs))}`;
  return kind === SpanKind.WAITING ? `retries ${formatTime(ms(dueMs))}` : undefined;
}

// Who failed an attempt, where the journal told it.
const FAILED_BY: Partial<Record<FailedBy, string>> = {
  [FailedBy.TASK]: "in the task's own code",
  [FailedBy.PLATFORM]: "outside the task's own code",
  [FailedBy.LOST]: "lost: its agent stopped answering",
};

// `past`: the span is history's, which has every reason that was recorded. A node sends none with a span.
export function spanText(span: Span, past = false): string {
  const { task, attempt, agent, kind, failedBy, reason } = span;
  const from = ms(span.fromMs);
  const to = ms(span.toMs);
  const what = `${task}${attempt ? `, attempt ${attempt}` : ""}${agent && ` on ${agent}`}`;
  const word = !task && kind === SpanKind.WAITING ? "queued" : (SPAN_WORDS[kind] ?? SPAN_WORDS[SpanKind.UNSPECIFIED]);
  let text = what ? `${what}: ${word}` : word;
  if (to !== undefined) {
    const ended = ENDINGS.has(kind);
    text += ` ${ended ? "at" : "until"} ${formatTime(to)}`;
    if (from !== undefined) text += `, ${ended ? "after" : "for"} ${formatLasted(to - from)}`;
  } else if (from !== undefined) text += ` since ${formatTime(from)}`;
  if (from === undefined) text += ", start not recorded";
  // A lost attempt has no reason but that.
  const unsaid = past && kind === SpanKind.FAILED && failedBy !== FailedBy.LOST;
  const why = reason || (unsaid ? "reason not recorded" : "");
  return [text, dueText(span), FAILED_BY[failedBy], why].filter(Boolean).join(", ");
}

// The line under a run's heading, in parts: `task` is a link to its row, and `rest` is the time and what follows it.
export type Reason = { before?: string; task?: string; after?: string; rest?: string };

// `now` is the time of the answer on screen; `others` is how many more of the run's tasks failed.
export function reasonLine(row: RunRow, now: number, others: number): Reason {
  const { state, task, agent, remark } = row;
  const why = remark?.why ?? { case: undefined };
  const { text, when } = remarkText(remark);
  const said = when ? `${text} ${when}` : text;
  const since = ms(row.sinceMs);
  const started = ms(row.startedMs);
  const ended = ms(row.endedMs);
  const took = started === undefined || ended === undefined ? {} : { rest: `Took ${formatLasted(ended - started)}.` };
  switch (state) {
    case RunState.FAILED: {
      if (!task) return took;
      const at = since === undefined ? "a time that was not recorded" : formatTime(since);
      const more = others > 0 && `${others} more ${others === 1 ? "task" : "tasks"} failed.`;
      // A recorded reason may end no sentence, and another one follows it.
      const reason = text && more ? sentence(text) : text;
      return {
        task,
        after: ` failed${agent && ` on ${agent}`} at `,
        rest: [`${at}.`, reason, more].filter(Boolean).join(" "),
      };
    }
    case RunState.SUCCEEDED:
    case RunState.CANCELLED:
      return took;
    case RunState.CANCELLING:
      if (why.case !== "stopping") return {};
      return { before: `Waiting for ${why.value.agent} to stop `, task: why.value.task, after: "." };
  }
  // Queued or running.
  if (!task) return said ? { after: said } : {};
  if (why.case === "agentSilent") return { task, after: ":", rest: ` ${said}` };
  if (why.case !== undefined) return { task, after: " waits.", rest: ` ${said}` };
  // The servers send no reason of a task that became ready after they last worked the reasons out.
  if (row.rank !== Rank.RUNNING) return { task, after: " waits." };
  const runs = `runs${agent && ` on ${agent}`}`;
  if (since === undefined || now < since) return { task, after: ` ${runs}.` };
  return { task, after: ` ${runs}, `, rest: `for ${formatDuration(now - since)}.` };
}
