// What a flow's schedule and a task's state say in words.
import type { Mark, Tone } from "../components/StateMark";
import { type FlowRow, type Schedule, type TaskRow, TaskState } from "../gen/console_pb";
import { ms } from "./clock";

const UNITS = [
  [86_400_000, "days"],
  [3_600_000, "h"],
  [60_000, "min"],
  [1000, "s"],
  [1, "ms"],
] as const;

// A length of time in the largest unit that says it exactly.
export function exactWords(length: number): string {
  const [unit, name] = UNITS.find(([unit]) => length % unit === 0) ?? UNITS[4];
  return `${length / unit} ${length === UNITS[0][0] ? "day" : name}`;
}

export function scheduleWords(schedule: Schedule | undefined): string {
  const kind = schedule?.kind ?? { case: undefined };
  switch (kind.case) {
    case undefined:
      return "";
    case "everyMs": {
      const every = ms(kind.value);
      return every === UNITS[0][0] ? "every day" : `every ${exactWords(every)}`;
    }
    case "cron":
      return `${kind.value.expression}, ${kind.value.tz}`;
    case "dates":
      return kind.value === 1 ? "1 planned time" : `${kind.value} planned times`;
  }
}

// A version is a long hash; its beginning tells two of one flow apart.
export const shortVersion = (version: string) => version.slice(0, 12);

// The shapes are those of the bars on the clock: only `run` is work known to be under way.
export type Look = "wait" | "run" | "silent" | "stopping" | "done" | "fail" | "end";
// The looks of a task that has ended.
export const OVER: ReadonlySet<Look> = new Set<Look>(["done", "fail", "end"]);
const LOOKS: Record<Look, { mark: Mark; tone: Tone }> = {
  wait: { mark: "wait", tone: "wait" },
  run: { mark: "run", tone: "run" },
  silent: { mark: "run", tone: "wait" },
  stopping: { mark: "run", tone: "off" },
  done: { mark: "done", tone: "done" },
  fail: { mark: "fail", tone: "fail" },
  end: { mark: "end", tone: "off" },
};
const STATES: Record<TaskState, [string, Look]> = {
  [TaskState.UNSPECIFIED]: ["State not known", "end"],
  [TaskState.PENDING]: ["Waiting", "wait"],
  [TaskState.READY]: ["Ready", "wait"],
  [TaskState.ASSIGNED]: ["Assigned", "wait"],
  [TaskState.RUNNING]: ["Running", "run"],
  [TaskState.RETRY_WAIT]: ["Waiting to retry", "wait"],
  [TaskState.SUCCEEDED]: ["Succeeded", "done"],
  [TaskState.FAILED]: ["Failed", "fail"],
  [TaskState.NOT_TAKEN]: ["Not taken", "end"],
  [TaskState.UPSTREAM_FAILED]: ["Upstream failed", "end"],
  [TaskState.CANCELLING]: ["Cancelling", "stopping"],
  [TaskState.CANCELLED]: ["Cancelled", "end"],
};

export function taskState({ state, remark }: Pick<TaskRow, "state" | "remark">) {
  const silent = state === TaskState.RUNNING && remark?.why.case === "agentSilent";
  const [word, look]: [string, Look] = silent
    ? ["Agent not connected", "silent"]
    : (STATES[state] ?? STATES[TaskState.UNSPECIFIED]);
  return { word, look, ...LOOKS[look] };
}

// Whether a flow's schedule is paused. It takes the schedule to say so: the servers say `paused` of a flow without one
// too, and leave out the time of the next run for other reasons than a pause.
export const isPaused = ({ paused, schedule }: FlowRow) => paused && schedule?.kind.case !== undefined;
