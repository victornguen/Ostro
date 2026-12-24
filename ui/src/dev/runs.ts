// Development only: the pages of the fixture's runs, and a cancel that one run refuses and one gets no answer to.
import type { MessageInitShape } from "@bufbuild/protobuf";
import { Code, ConnectError } from "@connectrpc/connect";
import {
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
import { runPage } from "./flows";

type RunInit = MessageInitShape<typeof RunRowSchema>;
type TaskInit = MessageInitShape<typeof TaskRowSchema>;

const NOT_KEPT = "4294967290";
const REFUSING = "4294967303";
const SILENT = "4294967305";
// Their tasks advance by themselves, for the graph; every other run stays as its bars say.
const MOVING = new Set(["4294967304", "4294967307", "4294967308", "4294967309"]);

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
  [RunState.FAILED]: { state: TaskState.UPSTREAM_FAILED },
  [RunState.CANCELLED]: { state: TaskState.CANCELLED },
};

function resting(run: RunInit, id: string, upstream: string[]): TaskInit {
  const spans = (run.spans ?? []).filter(({ task }) => task === id);
  const last = spans.at(-1);
  if (!last) {
    const remark: TaskInit["remark"] =
      upstream.length > 0 ? { why: { case: "upstream", value: { tasks: upstream } } } : undefined;
    return { id, most: 3, ...(UNTRIED[run.state ?? 0] ?? { state: TaskState.PENDING, remark }) };
  }
  const failures = spans.filter(({ kind }) => kind === SpanKind.FAILED);
  const platformFailures = failures.filter(({ agent }) => agent === "agent-1").length;
  return {
    id,
    most: 3,
    state: STATES[last.kind ?? 0],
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
    const at = BigInt(Date.now() - 3_600_000);
    return { head, run: { run: id, state: RunState.SUCCEEDED, endedMs: at, sinceMs: at, rank: Rank.ENDED } };
  }
  const page = runPage(id, [...runs, ...ended], head);
  const run = page.run as RunInit;
  const { edges = [] } = page;
  const tasks = (page.tasks ?? []) as TaskInit[];
  const upstream = (task?: string) => edges.filter(({ to }) => to === task).map(({ from = "" }) => from);
  return {
    ...page,
    paramsJson: run.flow === "chain" ? '{"n":3,"seconds":20}' : "{}",
    trigger: run.key?.startsWith("2026") ? "schedule" : "manual",
    tasks:
      MOVING.has(id) && run.state === RunState.RUNNING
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
