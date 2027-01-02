import { create, type MessageInitShape } from "@bufbuild/protobuf";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { FailedBy, RemarkSchema, TaskRowSchema, TaskState } from "../gen/console_pb";
import { remarkText, retriedText, taskRemark } from "./remark";
import { changeSettings } from "./settings";

const at = (hour: number, minute: number, second: number) => BigInt(Date.UTC(2026, 11, 24, hour, minute, second));

beforeEach(() => {
  localStorage.clear();
  window.dispatchEvent(new StorageEvent("storage"));
  vi.useFakeTimers();
  vi.setSystemTime(Date.UTC(2026, 11, 24, 3, 12, 30));
  changeSettings({ times: "utc" });
});
afterEach(() => vi.useRealTimers());

type Why = MessageInitShape<typeof RemarkSchema>["why"];

const rows: [string, Why, string, string?][] = [
  ["flow_full", { case: "flowFull", value: { running: 2, most: 2 } }, "The flow runs 2 at a time and 2 are running."],
  [
    "flow_full, one",
    { case: "flowFull", value: { running: 1, most: 1 } },
    "The flow runs 1 at a time and 1 is running.",
  ],
  [
    "run_full, one",
    { case: "runFull", value: { active: 1, most: 1 } },
    "The run works on 1 task at a time and 1 is active.",
  ],
  [
    "run_full, the noun follows most and the verb active",
    { case: "runFull", value: { active: 2, most: 1 } },
    "The run works on 1 task at a time and 2 are active.",
  ],
  [
    "run_full, one active of several",
    { case: "runFull", value: { active: 1, most: 3 } },
    "The run works on 3 tasks at a time and 1 is active.",
  ],
  ["upstream", { case: "upstream", value: { tasks: ["a", "b"] } }, "Waiting for a and b."],
  [
    "run_full",
    { case: "runFull", value: { active: 3, most: 3 } },
    "The run works on 3 tasks at a time and 3 are active.",
  ],
  [
    "limit_missing",
    { case: "limitMissing", value: { limit: "crm" } },
    "Limit crm does not exist.",
    "Nothing takes this task until the limit is created.",
  ],
  ["limit_full", { case: "limitFull", value: { limit: "w", held: 4, capacity: 4 } }, "Limit w is full: 4 of 4 held."],
  [
    "limit_kept",
    { case: "limitKept", value: { limit: "w" } },
    "Limit w is kept for a task ahead of this one that needs more than is free.",
  ],
  [
    "limit_too_small",
    { case: "limitTooSmall", value: { limit: "w", weight: 8, capacity: 4 } },
    "Needs 8 of limit w, which holds only 4.",
    "It never fits.",
  ],
  ["pool_wait, not known", { case: "poolWait", value: { pool: "p" } }, "Waiting for an agent of pool p."],
  [
    "pool_wait, none connected",
    { case: "poolWait", value: { pool: "p", known: true } },
    "No agent of pool p is connected.",
  ],
  [
    "pool_wait, none with room",
    { case: "poolWait", value: { pool: "p", known: true, connected: 2 } },
    "No agent of pool p has room.",
  ],
  [
    "pool_wait, otherwise",
    { case: "poolWait", value: { pool: "p", known: true, connected: 2, withRoom: 1 } },
    "An agent of pool p has room.",
    "Waiting for the next pass.",
  ],
  [
    "pool_wait, none of those that have the feature with room",
    { case: "poolWait", value: { pool: "p", known: true, connected: 2, feature: "code" } },
    "No agent of pool p with the feature code has room.",
  ],
  [
    "pool_wait, one that has the feature with room",
    { case: "poolWait", value: { pool: "p", known: true, connected: 2, withRoom: 1, feature: "code" } },
    "An agent of pool p with the feature code has room.",
    "Waiting for the next pass.",
  ],
  [
    "pool_wait, not known, with a feature",
    { case: "poolWait", value: { pool: "p", feature: "code" } },
    "Waiting for an agent of pool p with the feature code.",
  ],
  [
    "pool_wait, none connected, whatever the feature",
    { case: "poolWait", value: { pool: "p", known: true, feature: "code" } },
    "No agent of pool p is connected.",
  ],
  [
    "feature_missing",
    { case: "featureMissing", value: { pool: "p", feature: "code", connected: 2 } },
    "Needs the feature code, which no agent of pool p has, of 2 connected.",
    "Nothing takes this task until an agent that has it connects.",
  ],
  [
    "feature_missing, that of secrets",
    { case: "featureMissing", value: { pool: "p", feature: "secrets", connected: 2 } },
    "Needs the feature secrets, which no agent of pool p has, of 2 connected. An agent has it once OSTRO_SECRETS is set there.",
    "Nothing takes this task until an agent that has it connects.",
  ],
  [
    "feature_missing, that of secrets beside another",
    { case: "featureMissing", value: { pool: "p", feature: "code and secrets", connected: 1 } },
    "Needs the feature code and secrets, which no agent of pool p has, of 1 connected. An agent has it once OSTRO_SECRETS is set there.",
    "Nothing takes this task until an agent that has it connects.",
  ],
  ["sent", { case: "sent", value: { agent: "agent-1" } }, "Sent to agent-1, which has not accepted it yet."],
  [
    "retry_wait",
    { case: "retryWait", value: { attempt: 1, reason: "RuntimeError: no", retryMs: at(3, 13, 40) } },
    "Attempt 1 failed: RuntimeError: no.",
    "Retries at 03:13:40.",
  ],
  [
    "retry_wait, a reason that ends its own sentence",
    { case: "retryWait", value: { attempt: 2, reason: "It timed out.", retryMs: at(3, 13, 40) } },
    "Attempt 2 failed: It timed out.",
    "Retries at 03:13:40.",
  ],
  [
    "retry_wait, a reason the servers cut short",
    { case: "retryWait", value: { attempt: 2, reason: "RuntimeError: the ta…", retryMs: at(3, 13, 40) } },
    "Attempt 2 failed: RuntimeError: the ta…",
    "Retries at 03:13:40.",
  ],
  [
    "retry_wait, reason not recorded",
    { case: "retryWait", value: { attempt: 1, retryMs: at(3, 13, 40) } },
    "Attempt 1 failed; the reason was not recorded.",
    "Retries at 03:13:40.",
  ],
  [
    "agent_silent",
    { case: "agentSilent", value: { agent: "agent-1", sinceMs: at(3, 9, 12), presumedGoneMs: at(3, 14, 12) } },
    "agent-1 has not been connected since 03:09:12.",
    "Presumed gone at 03:14:12 unless it reports.",
  ],
  [
    "agent_silent, no times",
    { case: "agentSilent", value: { agent: "agent-1" } },
    "agent-1 is not connected to the leader.",
  ],
  [
    "agent_silent, never seen by the leader, with a deadline",
    { case: "agentSilent", value: { agent: "agent-2", presumedGoneMs: at(3, 14, 12) } },
    "agent-2 is not connected to the leader.",
    "Presumed gone at 03:14:12 unless it reports.",
  ],
  ["stopping", { case: "stopping", value: { agent: "agent-2", task: "slow" } }, "Waiting for agent-2 to stop slow."],
  ["failed", { case: "failed", value: { reason: "exit code 1" } }, "exit code 1"],
  ["failed, reason not recorded", { case: "failed", value: {} }, "Failed; the reason was not recorded."],
  ["upstream_failed", { case: "upstreamFailed", value: { tasks: ["a", "b"] } }, "a and b failed, so this was not run."],
  ["not_taken", { case: "notTaken", value: {} }, "On a branch that was not taken."],
];

test.each(rows)("%s", (_name, why, text, when) => {
  expect(remarkText(create(RemarkSchema, { why }))).toStrictEqual(when ? { text, when } : { text });
});

test("no remark says nothing", () => {
  expect(remarkText(undefined)).toStrictEqual({ text: "" });
  expect(remarkText(create(RemarkSchema, {}))).toStrictEqual({ text: "" });
});

test("a time of another day carries its date", () => {
  const why: Why = { case: "agentSilent", value: { agent: "a", sinceMs: BigInt(Date.UTC(2026, 11, 23, 23, 59, 1)) } };
  expect(remarkText(create(RemarkSchema, { why })).text).toBe("a has not been connected since 2026-12-23 23:59:01.");
});

test.each<[string, MessageInitShape<typeof TaskRowSchema>, string]>([
  ["never failed", { state: TaskState.SUCCEEDED, attempt: 1 }, ""],
  [
    "failed once and went on",
    { state: TaskState.SUCCEEDED, attempt: 2, userFailures: 1 },
    "1 earlier attempt failed in the task's own code.",
  ],
  [
    "failed in both ways",
    { state: TaskState.RUNNING, attempt: 4, userFailures: 1, platformFailures: 2 },
    "1 earlier attempt failed in the task's own code. 2 earlier attempts failed outside the task's own code.",
  ],
  // The latest attempt is the one that failed: another has not begun.
  ["ready again", { state: TaskState.READY, attempt: 1, userFailures: 1 }, "1 attempt failed in the task's own code."],
  // Their remark says why already.
  ["waiting to retry", { state: TaskState.RETRY_WAIT, attempt: 1, userFailures: 1 }, ""],
  ["failed for good", { state: TaskState.FAILED, attempt: 3, userFailures: 3 }, ""],
])("a task that was tried again says what the counts say: %s", (_name, task, text) => {
  expect(retriedText(create(TaskRowSchema, task))).toBe(text);
});

// Where no reason was recorded, what the servers know of who failed the attempt is said instead.
test.each<[FailedBy, string, string]>([
  [
    FailedBy.LOST,
    "Attempt 2 was lost: its agent stopped answering.",
    "Attempt 2 was lost: its agent stopped answering.",
  ],
  [
    FailedBy.PLATFORM,
    "Attempt 2 failed outside the task's own code; the reason was not recorded.",
    "Attempt 2 failed outside the task's own code; the reason was not recorded.",
  ],
  [FailedBy.TASK, "Attempt 2 failed; the reason was not recorded.", "Failed; the reason was not recorded."],
  [FailedBy.UNKNOWN, "Attempt 2 failed; the reason was not recorded.", "Failed; the reason was not recorded."],
])("a failure without a reason, by cause %s", (latest, waits, failed) => {
  const text = (why: Why) => remarkText(create(RemarkSchema, { why }));
  const retry = { case: "retryWait" as const, value: { attempt: 2, latest, retryMs: at(3, 13, 40) } };
  expect(text(retry)).toStrictEqual({ text: waits, when: "Retries at 03:13:40." });
  expect(text({ case: "failed", value: { attempts: 2, latest } })).toStrictEqual({ text: failed });
  // A recorded reason is shown as it was, whoever failed the attempt.
  expect(text({ case: "failed", value: { reason: "exit code 1", attempts: 2, latest } })).toStrictEqual({
    text: "exit code 1",
  });
});

// A sentence names at most three tasks; where it leaves some out, `full` says it with every name.
const many = Array.from({ length: 18 }, (_, index) => `t${index + 1}`);

test.each<[string[], string, string?]>([
  [["a"], "a"],
  [["a", "b", "c"], "a, b, and c"],
  [["a", "b", "c", "d"], "a, b, and 2 more", "a, b, c, and d"],
  [many, "t1, t2, and 16 more", `${many.slice(0, -1).join(", ")}, and t18`],
])("the tasks of a sentence: %s", (tasks, names, every) => {
  const text = (why: Why) => remarkText(create(RemarkSchema, { why }));
  const both = (sentence: (of: string) => string) =>
    every ? { text: sentence(names), full: sentence(every) } : { text: sentence(names) };
  expect(text({ case: "upstream", value: { tasks } })).toStrictEqual(both((of) => `Waiting for ${of}.`));
  expect(text({ case: "upstreamFailed", value: { tasks } })).toStrictEqual(
    both((of) => `${of} failed, so this was not run.`),
  );
});

test("a task cancelled before it started says so; one that had an attempt says what was sent", () => {
  const said = (task: MessageInitShape<typeof TaskRowSchema>) => taskRemark(create(TaskRowSchema, task));
  expect(said({ state: TaskState.CANCELLED })).toStrictEqual({ text: "Cancelled before it started." });
  expect(said({ state: TaskState.CANCELLED, attempt: 1 })).toStrictEqual({ text: "" });
  expect(
    said({ state: TaskState.PENDING, remark: { why: { case: "upstream", value: { tasks: ["a"] } } } }),
  ).toStrictEqual({ text: "Waiting for a." });
});
