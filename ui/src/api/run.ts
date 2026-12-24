// What a run's row and the overview say in words, and the board's orders. Why something waits is in `remark.ts`.
import type { Mark, Tone } from "../components/StateMark";
import { type Overview, type RunRow, RunState, type Span, SpanKind } from "../gen/console_pb";
import { formatDuration, formatTime, ms } from "./clock";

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

// `state` is `unfinished`, `ended`, or a state's word as the list shows it.
export type RunFilter = { flow?: string; state?: string };

export function filtered(runs: RunRow[], { flow, state }: RunFilter): RunRow[] {
  return runs.filter((row) => {
    if (flow !== undefined && row.flow !== flow) return false;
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

function list(parts: string[]): string {
  if (parts.length < 3) return parts.join(" and ");
  return `${parts.slice(0, -1).join(", ")}, and ${parts.at(-1)}`;
}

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

// How many of the ended runs that the server lists have failed. The list is what it remembers, so this is no count of a
// period.
export const failedListed = ({ ended }: Overview) => ended.filter(({ state }) => state === RunState.FAILED).length;

export type Order = "attention" | "newest";

export function ordered(runs: RunRow[], order: Order): RunRow[] {
  return [...runs].sort((a, b) => (order === "newest" ? ms(b.createdMs) - ms(a.createdMs) : a.rank - b.rank));
}

export function emptyBoard({ flows, flowsLeftOut }: Overview): string {
  let next: { id: string; due: number } | undefined;
  for (const { id, nextDueMs } of flows) {
    const due = ms(nextDueMs);
    if (due !== undefined && (!next || due < next.due)) next = { id, due };
  }
  if (next) {
    return `Next by schedule${flowsLeftOut > 0 ? ", of the flows listed" : ""}: ${next.id} at ${formatTime(next.due)}.`;
  }
  if (flowsLeftOut > 0) return "Of the flows listed, none is due by schedule.";
  return flows.some(({ schedule }) => schedule?.kind.case) ? "No flow is due by schedule." : "No flow has a schedule.";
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

export function spanText(span: Span): string {
  const { task, attempt, agent, kind } = span;
  const from = ms(span.fromMs);
  const to = ms(span.toMs);
  const what = `${task}${attempt ? `, attempt ${attempt}` : ""}${agent && ` on ${agent}`}`;
  const word = !task && kind === SpanKind.WAITING ? "queued" : (SPAN_WORDS[kind] ?? SPAN_WORDS[SpanKind.UNSPECIFIED]);
  let text = what ? `${what}: ${word}` : word;
  if (to !== undefined) {
    const ended = ENDINGS.has(kind);
    text += ` ${ended ? "at" : "until"} ${formatTime(to)}`;
    if (from !== undefined) text += `, ${ended ? "after" : "for"} ${formatDuration(to - from)}`;
  } else if (from !== undefined) text += ` since ${formatTime(from)}`;
  if (from === undefined) text += ", start not recorded";
  const due = dueText(span);
  return due ? `${text}, ${due}` : text;
}
