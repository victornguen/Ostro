// The diagrams do what the system does: a list of facts, and a fold that says what they come to. No diagram sets the
// state of a task by hand, so none can show a change before its fact.

export type Kind =
  | "FlowRegistered"
  | "FlowActivated"
  | "RunCreated"
  | "RunStarted"
  | "TaskReady"
  | "TaskAssigned"
  | "TaskRunning"
  | "TaskSucceeded"
  | "TaskFailed"
  | "AttemptSuspected"
  | "AssignmentAbandoned"
  | "TaskSkipped"
  | "TaskCancelling"
  | "TaskCancelled"
  | "RunFinished";

// The mark of the state that a fact leads to.
export const MARKS: Partial<Record<Kind, "wait" | "run" | "done" | "fail" | "off">> = {
  RunStarted: "run",
  TaskReady: "wait",
  TaskAssigned: "wait",
  TaskRunning: "run",
  TaskSucceeded: "done",
  TaskFailed: "fail",
  AttemptSuspected: "fail",
  AssignmentAbandoned: "wait",
  TaskSkipped: "off",
  TaskCancelling: "off",
  TaskCancelled: "off",
  RunFinished: "done",
};

// `attempt` stands where the real fact carries it: in the token of `TaskAssigned` and `TaskSucceeded`.
export type Said = { kind: Kind; task?: string; attempt?: number; value?: string };
export type Fact = Said & { seq: number; batch: number };
export type State = "pending" | "ready" | "assigned" | "running" | "retryWait" | "succeeded";
export type Task = { state: State; attempt: number; failed: number; value?: string };
export type View = { run: "none" | "running" | "succeeded"; tasks: Record<string, Task> };

export const nothing = (): Task => ({ state: "pending", attempt: 0, failed: 0 });

export function fold(facts: Fact[]): View {
  let view: View = { run: "none", tasks: {} };
  for (const { kind, task: name, attempt, value } of facts) {
    if (kind === "RunCreated") view = { run: "none", tasks: {} };
    if (kind === "RunStarted") view.run = "running";
    if (kind === "RunFinished") view.run = "succeeded";
    if (!name) continue;
    const task = (view.tasks[name] ??= nothing());
    if (kind === "TaskReady") task.state = "ready";
    if (kind === "TaskAssigned") Object.assign(task, { state: "assigned", attempt });
    if (kind === "TaskRunning") task.state = "running";
    if (kind === "TaskFailed") Object.assign(task, { state: "retryWait", failed: task.failed + 1 });
    if (kind === "TaskSucceeded") Object.assign(task, { state: "succeeded", value });
  }
  return view;
}

// Numbers the batches of a story on from what the journal already holds.
export function written(batches: Said[][], after: Fact[] = []): Fact[] {
  let seq = after.at(-1)?.seq ?? 0;
  let batch = after.at(-1)?.batch ?? 0;
  return batches.flatMap((facts) => {
    batch++;
    return facts.map((said) => ({ ...said, seq: ++seq, batch }));
  });
}

// `examples/demo.py`, flow `chain` with n=3: total waits for double and slow, and flaky fails its first attempt.
export const CHAIN = ["double", "flaky", "slow", "total"];
export const CHAIN_RUN: Said[][] = [
  [
    { kind: "RunCreated" },
    { kind: "RunStarted" },
    { kind: "TaskReady", task: "double" },
    { kind: "TaskAssigned", task: "double", attempt: 1 },
  ],
  [{ kind: "TaskRunning", task: "double" }],
  [
    { kind: "TaskSucceeded", task: "double", attempt: 1, value: "6" },
    { kind: "TaskReady", task: "flaky" },
    { kind: "TaskAssigned", task: "flaky", attempt: 1 },
  ],
  [{ kind: "TaskRunning", task: "flaky" }],
  [{ kind: "TaskFailed", task: "flaky" }],
  [
    { kind: "TaskReady", task: "flaky" },
    { kind: "TaskAssigned", task: "flaky", attempt: 2 },
  ],
  [{ kind: "TaskRunning", task: "flaky" }],
  [
    { kind: "TaskSucceeded", task: "flaky", attempt: 2, value: "7" },
    { kind: "TaskReady", task: "slow" },
    { kind: "TaskAssigned", task: "slow", attempt: 1 },
  ],
  [{ kind: "TaskRunning", task: "slow" }],
  [
    { kind: "TaskSucceeded", task: "slow", attempt: 1, value: "7" },
    { kind: "TaskReady", task: "total" },
    { kind: "TaskAssigned", task: "total", attempt: 1 },
  ],
  [{ kind: "TaskRunning", task: "total" }],
  [{ kind: "TaskSucceeded", task: "total", attempt: 1, value: "13" }, { kind: "RunFinished" }],
];
