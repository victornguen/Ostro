// Development only: the pages of the fixture's runs, and a cancel that one run refuses and one gets no answer to.
import type { MessageInitShape } from "@bufbuild/protobuf";
import { Code, ConnectError } from "@connectrpc/connect";
import {
  FailedBy,
  type HeadSchema,
  Rank,
  type RunPageSchema,
  type RunRowSchema,
  RunState,
  SpanKind,
  type TaskRowSchema,
  TaskState,
} from "../gen/console_pb";
import { SAYS } from "../test/says";
import { runPage, specsOf } from "./flows";

type RunInit = MessageInitShape<typeof RunRowSchema>;
type TaskInit = MessageInitShape<typeof TaskRowSchema>;

export const NOT_KEPT = "4294967290";
export const NOT_KEPT_ENDED = BigInt(Date.now() - 3_600_000);
const REFUSING = "4294967303";
const SILENT = "4294967305";
// With `?moving` in the first address the tasks of these advance by themselves, for the graph, and the heading and the
// clock do not follow. Without it every run's tasks are as its bars say.
const MOVING = new Set(["4294967304", "4294967307", "4294967308", "4294967309"]);
const MOVES = new URLSearchParams(location.search).has("moving");

const STATES: Partial<Record<SpanKind, TaskState>> = {
  [SpanKind.RUNNING]: TaskState.RUNNING,
  [SpanKind.AGENT_SILENT]: TaskState.RUNNING,
  [SpanKind.SUCCEEDED]: TaskState.SUCCEEDED,
  [SpanKind.FAILED]: TaskState.FAILED,
  [SpanKind.CANCELLING]: TaskState.CANCELLING,
  [SpanKind.CANCELLED]: TaskState.CANCELLED,
  [SpanKind.WAITING]: TaskState.READY,
};
const UNTRIED: Partial<Record<RunState, TaskInit>> = {
  [RunState.SUCCEEDED]: { state: TaskState.SUCCEEDED, attempt: 1 },
  // A cancel settles at once what nothing works on.
  [RunState.CANCELLING]: { state: TaskState.CANCELLED },
  [RunState.CANCELLED]: { state: TaskState.CANCELLED },
};

function resting(run: RunInit, id: string, upstream: string[]): TaskInit {
  const spansOf = (task: string) => (run.spans ?? []).filter((span) => span.task === task);
  const spans = spansOf(id);
  const last = spans.at(-1);
  if (!last) {
    // As the servers send it: what a task waits for has not ended, and what kept it from running did not succeed.
    const ends = [SpanKind.SUCCEEDED, SpanKind.FAILED, SpanKind.CANCELLED];
    const going = upstream.filter((task) => !ends.includes(spansOf(task).at(-1)?.kind ?? 0));
    const remark: TaskInit["remark"] =
      going.length > 0 ? { why: { case: "upstream", value: { tasks: going } } } : undefined;
    if (run.state === RunState.FAILED) {
      const tasks = upstream.filter((task) => spansOf(task).at(-1)?.kind !== SpanKind.SUCCEEDED);
      const why: TaskInit["remark"] = { why: { case: "upstreamFailed", value: { tasks } } };
      return { id, most: 3, state: TaskState.UPSTREAM_FAILED, remark: why };
    }
    // One that waits for no task is ready as soon as its run runs: it is held back as the task the run names is.
    if (run.state === RunState.RUNNING && upstream.length === 0)
      return { id, most: 3, state: TaskState.READY, remark: run.remark };
    return { id, most: 3, ...(UNTRIED[run.state ?? 0] ?? { state: TaskState.PENDING, remark }) };
  }
  const failures = spans.filter(({ kind }) => kind === SpanKind.FAILED);
  const platformFailures = failures.filter(({ agent }) => agent === "agent-1").length;
  // A wait with a time to end is a retry's; a cancel settles any wait.
  const waits = last.kind === SpanKind.WAITING;
  const cancelled = run.state === RunState.CANCELLING || run.state === RunState.CANCELLED;
  const retries = waits && last.dueMs !== undefined;
  return {
    id,
    most: 3,
    state: waits && cancelled ? TaskState.CANCELLED : retries ? TaskState.RETRY_WAIT : STATES[last.kind ?? 0],
    attempt: Math.max(...spans.map(({ attempt = 0 }) => attempt)),
    agent: last.agent,
    sinceMs: last.toMs ?? last.fromMs,
    remark: run.task === id ? run.remark : undefined,
    userFailures: failures.length - platformFailures,
    platformFailures,
    spans,
  };
}

export function onePage(
  id: string,
  runs: RunInit[],
  ended: RunInit[],
  head: MessageInitShape<typeof HeadSchema>,
): MessageInitShape<typeof RunPageSchema> {
  if (id === NOT_KEPT) {
    const at = NOT_KEPT_ENDED;
    return { head, run: { run: id, state: RunState.FAILED, endedMs: at, sinceMs: at, rank: Rank.ENDED } };
  }
  const page = runPage(id, [...runs, ...ended], head);
  const run = page.run as RunInit;
  const { edges = [] } = page;
  const tasks = (page.tasks ?? []) as TaskInit[];
  const upstream = (task?: string) => edges.filter(({ to }) => to === task).map(({ from = "" }) => from);
  return {
    ...page,
    // One value that is the flow's default, one that is not, and a name that the flow declares no more.
    paramsJson:
      run.flow === "chain"
        ? '{"n":3,"region":"north","seconds":20}'
        : run.flow === "orders"
          ? '{"day":"2026-12-23","mode":"exact","n":1000,"dry_run":true}'
          : "{}",
    trigger: run.key?.startsWith("2026") ? "schedule" : "manual",
    tasks:
      MOVES && MOVING.has(id) && run.state === RunState.RUNNING
        ? tasks.map((task) => ({
            ...task,
            most: 3,
            agent: task.state === TaskState.RUNNING ? "agent-2" : "",
            sinceMs: run.startedMs,
            spans: (run.spans ?? []).filter((span) => span.task === task.id),
          }))
        : tasks.map(({ id = "" }) => resting(run, id, upstream(id))),
  } as MessageInitShape<typeof RunPageSchema>;
}

// History's page of a run that ended, whatever its flow: `load` took three attempts, of which the first was lost and the
// second failed outside its own code with no reason.
export function pastPage(run: RunInit): MessageInitShape<typeof RunPageSchema> {
  const from = run.startedMs ?? 0n;
  const part = (hundredths: number) => from + (((run.endedMs ?? 0n) - from) * BigInt(hundredths)) / 100n;
  const failed = run.state === RunState.FAILED;
  const span = (task: string, attempt: number, kind: SpanKind, start: number, end: number, more = {}) => ({
    ...{ task, attempt, kind, agent: "agent-2", fromMs: part(start), toMs: part(end) },
    ...more,
  });
  const extract = [span("extract", 1, SpanKind.SUCCEEDED, 0, 20)];
  const reason = "ValueError: 14 products of the stock file have no price";
  const load = [
    span("load", 1, SpanKind.FAILED, 21, 38, { agent: "agent-1", failedBy: FailedBy.LOST }),
    span("load", 2, SpanKind.FAILED, 46, 62, { failedBy: FailedBy.PLATFORM }),
    failed
      ? span("load", 3, SpanKind.FAILED, 70, 100, { failedBy: FailedBy.TASK, reason })
      : span("load", 3, SpanKind.SUCCEEDED, 70, 100),
  ];
  const why = { why: { case: "failed" as const, value: { reason, attempts: 3 } } };
  const task = (id: string, spans: typeof load, state: TaskState, more = {}) => ({
    ...{ id, spans, state, attempt: spans.length, most: 3, agent: "agent-2", sinceMs: spans.at(-1)?.toMs },
    ...more,
  });
  return {
    run: { ...run, spans: [], ...(failed && { task: "load", agent: "agent-2", sinceMs: run.endedMs, remark: why }) },
    version: "f4017147ad3d5c0b",
    trigger: "schedule",
    paramsJson: '{"day":"2026-12-23"}',
    tasksKept: true,
    tasks: [
      task("extract", extract, TaskState.SUCCEEDED),
      task("load", load, failed ? TaskState.FAILED : TaskState.SUCCEEDED, {
        userFailures: failed ? 1 : 0,
        platformFailures: 2,
        remark: failed ? why : undefined,
      }),
    ],
    edges: [{ from: "extract", to: "load" }],
    specs: specsOf(run.flow ?? "", { extract: [], load: ["extract"] }),
  } as MessageInitShape<typeof RunPageSchema>;
}

export const canceller =
  (runs: RunInit[], ended: RunInit[]) =>
  async ({ run: id }: { run: string }) => {
    // Long enough to see that the request is under way.
    await new Promise((resolve) => setTimeout(resolve, 700));
    const run = runs.find((each) => each.run === id);
    if (!run || id === REFUSING) throw new ConnectError("no unfinished run with this id", Code.NotFound);
    if (id === SILENT) {
      const words = "the leader stepped down; the change may or may not have been made";
      throw new ConnectError(words, Code.Unavailable, SAYS);
    }
    const now = BigInt(Date.now());
    const before = run.spans ?? [];
    const works = (span: (typeof before)[number]) => span.toMs === undefined && span.kind !== SpanKind.WAITING;
    // As the servers send it: what ran until now, and the same attempt from now on.
    const spans = before.flatMap((span) =>
      works(span)
        ? [
            { ...span, toMs: now },
            { ...span, kind: SpanKind.CANCELLING, fromMs: now },
          ]
        : [span],
    );
    Object.assign(run, { state: RunState.CANCELLING, rank: Rank.CANCELLING, sinceMs: now, remark: undefined, spans });
    setTimeout(() => {
      const endedMs = BigInt(Date.now());
      runs.splice(runs.indexOf(run), 1);
      const spans = before.map((span) =>
        works(span)
          ? { ...span, kind: SpanKind.CANCELLED, toMs: endedMs, dueMs: undefined }
          : { ...span, toMs: span.toMs ?? now, dueMs: undefined },
      );
      ended.unshift({ ...run, state: RunState.CANCELLED, rank: Rank.ENDED, endedMs, spans } as RunInit);
    }, 4000);
    return {};
  };
