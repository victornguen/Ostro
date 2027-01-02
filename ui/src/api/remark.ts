// The only place a `Remark` becomes words. The servers decide why something waits; this only says it.
import { FailedBy, type Remark, type TaskRow, TaskState } from "../gen/console_pb";
import { formatTime, ms } from "./clock";

// `full`: the sentence with every name, where `text` leaves some out.
export type RemarkText = { text: string; when?: string; full?: string };

// A recorded reason is shown as it was recorded; it gets a full stop only if it ends no sentence itself
// and was not cut short.
export const sentence = (text: string) => (/[.!?…]$/.test(text) ? text : `${text}.`);

const is = (count: number) => (count === 1 ? "is" : "are");

export function list(parts: string[]): string {
  if (parts.length < 3) return parts.join(" and ");
  return `${parts.slice(0, -1).join(", ")}, and ${parts.at(-1)}`;
}

// A sentence over tasks. Of more than three it names two, so that a wide fan-in stays short.
function over(tasks: string[], say: (names: string) => string): RemarkText {
  if (tasks.length <= 3) return { text: say(list(tasks)) };
  return { text: say(list([...tasks.slice(0, 2), `${tasks.length - 2} more`])), full: say(list(tasks)) };
}

// What is said of a failure with no recorded reason where the servers know who caused it. Undefined: they do not, or it
// was the task's own code, and then the usual words stand.
function caused(attempt: number, latest: FailedBy): string | undefined {
  if (latest === FailedBy.LOST) return `Attempt ${attempt} was lost: its agent stopped answering.`;
  if (latest === FailedBy.PLATFORM)
    return `Attempt ${attempt} failed outside the task's own code; the reason was not recorded.`;
  return undefined;
}

export function remarkText(remark: Remark | undefined): RemarkText {
  const why = remark?.why ?? { case: undefined };
  switch (why.case) {
    case undefined:
      return { text: "" };
    case "flowFull": {
      const { most, running } = why.value;
      return { text: `The flow runs ${most} at a time and ${running} ${is(running)} running.` };
    }
    case "upstream":
      return over(why.value.tasks, (names) => `Waiting for ${names}.`);
    case "runFull": {
      const { most, active } = why.value;
      const tasks = most === 1 ? "task" : "tasks";
      return { text: `The run works on ${most} ${tasks} at a time and ${active} ${is(active)} active.` };
    }
    case "limitMissing":
      return {
        text: `Limit ${why.value.limit} does not exist.`,
        when: "Nothing takes this task until the limit is created.",
      };
    case "limitFull":
      return { text: `Limit ${why.value.limit} is full: ${why.value.held} of ${why.value.capacity} held.` };
    case "limitKept":
      return { text: `Limit ${why.value.limit} is kept for a task ahead of this one that needs more than is free.` };
    case "limitTooSmall":
      return {
        text: `Needs ${why.value.weight} of limit ${why.value.limit}, which holds only ${why.value.capacity}.`,
        when: "It never fits.",
      };
    case "poolWait": {
      const { pool, known, connected, withRoom, feature } = why.value;
      const agent = `agent of pool ${pool}${feature && ` with the feature ${feature}`}`;
      if (!known) return { text: `Waiting for an ${agent}.` };
      // None at all: with others connected the servers say that the feature is missing.
      if (connected === 0) return { text: `No agent of pool ${pool} is connected.` };
      if (withRoom === 0) return { text: `No ${agent} has room.` };
      return { text: `An ${agent} has room.`, when: "Waiting for the next pass." };
    }
    case "featureMissing": {
      const { pool, feature, connected } = why.value;
      // Two that no agent has together come as one name.
      const setting = feature.split(" and ").includes("secrets")
        ? " An agent has it once OSTRO_SECRETS is set there."
        : "";
      return {
        text: `Needs the feature ${feature}, which no agent of pool ${pool} has, of ${connected} connected.${setting}`,
        when: "Nothing takes this task until an agent that has it connects.",
      };
    }
    case "sent":
      return { text: `Sent to ${why.value.agent}, which has not accepted it yet.` };
    case "retryWait": {
      const { attempt, reason, retryMs, latest } = why.value;
      return {
        text: reason
          ? sentence(`Attempt ${attempt} failed: ${reason}`)
          : (caused(attempt, latest) ?? `Attempt ${attempt} failed; the reason was not recorded.`),
        when: `Retries at ${formatTime(ms(retryMs))}.`,
      };
    }
    case "agentSilent": {
      const { agent, sinceMs, presumedGoneMs } = why.value;
      const since = ms(sinceMs);
      const gone = ms(presumedGoneMs);
      return {
        text:
          since === undefined
            ? `${agent} is not connected to the leader.`
            : `${agent} has not been connected since ${formatTime(since)}.`,
        ...(gone !== undefined && { when: `Presumed gone at ${formatTime(gone)} unless it reports.` }),
      };
    }
    case "stopping":
      return { text: `Waiting for ${why.value.agent} to stop ${why.value.task}.` };
    case "failed": {
      const { reason, attempts, latest } = why.value;
      return { text: reason || (caused(attempts, latest) ?? "Failed; the reason was not recorded.") };
    }
    case "upstreamFailed":
      return over(why.value.tasks, (names) => `${names} failed, so this was not run.`);
    case "notTaken":
      return { text: "On a branch that was not taken." };
  }
}

// What a task's lane and its row say. The servers send no remark of a cancelled task, and one that never had an
// attempt was cancelled before it started.
export function taskRemark({ state, attempt, remark }: TaskRow): RemarkText {
  if (state === TaskState.CANCELLED && attempt === 0) return { text: "Cancelled before it started." };
  return remarkText(remark);
}

// A task that failed before and went on. The servers count its failures and do not say which attempt each was, so
// neither does this. Where the task still stands failed, its remark says so.
export function retriedText({ state, attempt, userFailures, platformFailures }: TaskRow): string {
  const count = userFailures + platformFailures;
  if (count === 0 || state === TaskState.RETRY_WAIT || state === TaskState.FAILED) return "";
  const later = attempt > count;
  const failed = (failures: number, how: string) =>
    failures > 0 && `${failures} ${later ? "earlier " : ""}${failures === 1 ? "attempt" : "attempts"} failed ${how}.`;
  return [failed(userFailures, "in the task's own code"), failed(platformFailures, "outside the task's own code")]
    .filter(Boolean)
    .join(" ");
}
