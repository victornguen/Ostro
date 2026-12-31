// node --test website/.vitepress/theme/diagrams/journal.test.ts
import assert from "node:assert/strict";
import { test } from "node:test";
import { CHAIN, CHAIN_RUN, fold, written } from "./journal.ts";

test("the example run folds to what the example prints", () => {
  const { run, tasks } = fold(written(CHAIN_RUN));
  assert.equal(run, "succeeded");
  assert.deepEqual(CHAIN.map((name) => [tasks[name].state, tasks[name].attempt, tasks[name].value]), [
    ["succeeded", 1, "6"],
    ["succeeded", 2, "7"],
    ["succeeded", 1, "7"],
    ["succeeded", 1, "13"],
  ]);
});

test("a task is ready, assigned and running in that order, and a new run starts from nothing", () => {
  const first = written(CHAIN_RUN);
  const before = { TaskAssigned: "ready", TaskRunning: "assigned", TaskSucceeded: "running", TaskFailed: "running" };
  first.forEach((fact, index) => {
    const wanted = before[fact.kind as keyof typeof before];
    if (wanted) assert.equal(fold(first.slice(0, index)).tasks[fact.task!].state, wanted, `before ${fact.seq}`);
  });
  const second = [...first, ...written(CHAIN_RUN.slice(0, 1), first)];
  assert.deepEqual(Object.keys(fold(second).tasks), ["double"]);
  assert.deepEqual(second.map(({ seq }) => seq), second.map((_, index) => index + 1));
});
