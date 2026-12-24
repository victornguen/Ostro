import { create, type MessageInitShape } from "@bufbuild/protobuf";
import { expect, test } from "vitest";
import { ScheduleSchema, TaskState } from "../gen/console_pb";
import { scheduleWords, taskState } from "./flow";

const schedule = (kind: MessageInitShape<typeof ScheduleSchema>["kind"]) =>
  scheduleWords(create(ScheduleSchema, { kind }));

test("a schedule reads in words", () => {
  expect(scheduleWords(undefined)).toBe("");
  expect(schedule({ case: "everyMs", value: 900_000n })).toBe("every 15 min");
  expect(schedule({ case: "everyMs", value: 5_400_000n })).toBe("every 90 min");
  expect(schedule({ case: "everyMs", value: 7_200_000n })).toBe("every 2 h");
  expect(schedule({ case: "everyMs", value: 172_800_000n })).toBe("every 2 days");
  expect(schedule({ case: "everyMs", value: 86_400_000n })).toBe("every day");
  expect(schedule({ case: "everyMs", value: 30_000n })).toBe("every 30 s");
  expect(schedule({ case: "everyMs", value: 1500n })).toBe("every 1500 ms");
  expect(schedule({ case: "cron", value: { expression: "0 3 * * *", tz: "Europe/Moscow" } })).toBe(
    "0 3 * * *, Europe/Moscow",
  );
  expect(schedule({ case: "dates", value: 1 })).toBe("1 planned time");
  expect(schedule({ case: "dates", value: 12 })).toBe("12 planned times");
});

test("a task's state has a word and a look, and a silent agent is not shown as work under way", () => {
  expect(taskState({ state: TaskState.RUNNING })).toMatchObject({ word: "Running", look: "run", tone: "run" });
  expect(
    taskState({ state: TaskState.RUNNING, remark: { why: { case: "agentSilent", value: {} } } as never }),
  ).toMatchObject({ word: "Agent not connected", look: "silent", tone: "wait" });
  expect(taskState({ state: TaskState.CANCELLING })).toMatchObject({ look: "stopping", tone: "off" });
  expect(taskState({ state: 99 as TaskState }).word).toBe("State not known");
});
