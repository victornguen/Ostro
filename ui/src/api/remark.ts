// The only place a `Remark` becomes words. The servers decide why something waits; this only says it.
import type { Remark, RunRow, TaskRow } from "../gen/console_pb";
import { formatTime, ms } from "./clock";

export type RemarkText = { text: string; when?: string };

// A recorded reason is shown as it was recorded; it gets a full stop only if it ends no sentence itself.
const sentence = (text: string) => (/[.!?]$/.test(text) ? text : `${text}.`);

// `_row` is the row the remark belongs to. Every wording so far is said from the remark alone.
export function remarkText(remark: Remark | undefined, _row: RunRow | TaskRow): RemarkText {
  const why = remark?.why ?? { case: undefined };
  switch (why.case) {
    case undefined:
      return { text: "" };
    case "flowFull":
      return { text: `The flow runs ${why.value.most} at a time and ${why.value.running} are running.` };
    case "upstream":
      return { text: `Waiting for ${why.value.tasks.join(", ")}.` };
    case "runFull":
      return { text: `The run works on ${why.value.most} tasks at a time and ${why.value.active} are active.` };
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
      const { pool, known, connected, withRoom } = why.value;
      if (!known) return { text: `Waiting for an agent of pool ${pool}.` };
      if (connected === 0) return { text: `No agent of pool ${pool} is connected.` };
      if (withRoom === 0) return { text: `No agent of pool ${pool} has room.` };
      return { text: `An agent of pool ${pool} has room.`, when: "Waiting for the next pass." };
    }
    case "sent":
      return { text: `Sent to ${why.value.agent}, which has not accepted it yet.` };
    case "retryWait": {
      const { attempt, reason, retryMs } = why.value;
      return {
        text: reason
          ? sentence(`Attempt ${attempt} failed: ${reason}`)
          : `Attempt ${attempt} failed; the reason was not recorded.`,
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
            ? `${agent} is not connected.`
            : `${agent} has not been connected since ${formatTime(since)}.`,
        ...(gone !== undefined && { when: `Presumed gone at ${formatTime(gone)} unless it reports.` }),
      };
    }
    case "stopping":
      return { text: `Waiting for ${why.value.agent} to stop ${why.value.task}.` };
    case "failed":
      return { text: why.value.reason || "Failed; the reason was not recorded." };
    case "upstreamFailed":
      return { text: `${why.value.tasks.join(", ")} failed, so this was not run.` };
    case "notTaken":
      return { text: "On a branch that was not taken." };
  }
}
