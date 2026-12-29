// Development only: the flows behind the fixture's overview, tasks that advance so that the graph can be seen moving,
// and a trigger that one flow refuses.
import type { MessageInitShape } from "@bufbuild/protobuf";
import { Code, ConnectError } from "@connectrpc/connect";
import {
  type FlowPageSchema,
  type FlowRowSchema,
  type HeadSchema,
  type ParamSchema,
  type RunPageSchema,
  type RunRowSchema,
  RunState,
  type TaskDataSchema,
  type TaskRowSchema,
  type TaskSpecSchema,
  TaskState,
} from "../gen/console_pb";

type RunInit = MessageInitShape<typeof RunRowSchema>;
type FlowInit = MessageInitShape<typeof FlowRowSchema>;
type Graph = Record<string, string[]>;

// Too large to be seen whole: a long chain, then a wide fan-out.
function wide(): Graph {
  const two = (index: number) => String(index + 1).padStart(2, "0");
  const chain = Array.from({ length: 14 }, (_, index) => `step_${two(index)}`);
  const fan = Array.from({ length: 18 }, (_, index) => `check_region_${two(index)}`);
  return Object.fromEntries([
    ...chain.map((id, index) => [id, index ? [chain[index - 1]] : []]),
    ...fan.map((id) => [id, [chain[chain.length - 1]]]),
    ["report", fan],
  ]);
}

// Every task of it reads the same parameter, the last as its fourth input.
const DAILY = ["extract", "clean", "check", "enrich", "convert", "price", "sum_up", "compare", "store", "announce"];

// Each task with what it takes values from; a name that begins with `~` is order only.
const GRAPHS: Record<string, Graph> = {
  chain: { double: [], flaky: ["double"], slow: ["flaky"], total: ["double", "slow"] },
  inventory_sync: {
    load_stock: [],
    load_prices: [],
    match_products: ["load_stock", "load_prices"],
    find_differences_against_the_warehouse_ledger: ["match_products"],
    write_stock: ["find_differences_against_the_warehouse_ledger"],
    notify: ["~write_stock"],
  },
  daily_rollup: {
    ...Object.fromEntries(DAILY.map((id, index) => [id, index ? [DAILY[index - 1]] : []])),
    announce: ["store", "check", "price"],
  },
  ledger_close: { open_period: [], post_entries: ["open_period"], close_period: ["post_entries"] },
  orders: { extract_orders: [], order_total: ["extract_orders"] },
  price_feed: { fetch_prices: [], load_prices: ["fetch_prices"], report_failure: ["load_prices"] },
  wide_checks: wide(),
  refresh_marts: {
    load_dims: [],
    load_rates: ["~load_dims"],
    build_facts: ["load_dims", "load_rates"],
    build_summary: ["build_facts"],
    publish: ["build_summary", "~build_facts"],
  },
  region_reports: {
    collect: [],
    north: ["collect"],
    south: ["collect"],
    east: ["collect"],
    west: ["collect"],
    centre: ["collect"],
    islands: ["collect"],
    combine: ["north", "south", "east", "west", "centre", "islands"],
  },
};
// A run of an earlier version, which had other tasks: choosing it changes the layout.
const OLD_RUN = "4294967307";
const OLD_GRAPH: Graph = {
  double: [],
  flaky: ["double"],
  slow: ["double"],
  check: ["flaky"],
  total: ["slow", "check"],
};

const VERSION = "f4017147ad3d5c0be2917d1c";
const OLD_VERSION = "09be33c1a7742f80d5e6aa10";

const param = (name: string, type: object, value?: unknown): MessageInitShape<typeof ParamSchema> => ({
  name,
  typeJson: JSON.stringify(type),
  defaultJson: value === undefined ? undefined : JSON.stringify(value),
});
const PARAMS: Record<string, MessageInitShape<typeof ParamSchema>[]> = {
  chain: [param("n", { kind: "int" }), param("seconds", { kind: "int" }, 20)],
  daily_rollup: [param("day", { kind: "date" })],
  orders: [
    param("day", { kind: "date" }),
    param("n", { kind: "int" }, 1000),
    param("since", { kind: "optional", of: { kind: "datetime" } }),
    param("least_amount", { kind: "decimal" }, "0.50"),
    param("mode", { kind: "enum", values: ["fast", "exact"] }, "fast"),
    param("dry_run", { kind: "bool" }, false),
    param("regions", { kind: "list", item: { kind: "str" } }, ["north"]),
  ],
};
const REFUSING = "ledger_close";

// What a few tasks declare beyond the usual.
const DECLARED: Record<string, MessageInitShape<typeof TaskSpecSchema>> = {
  post_entries: { limits: [{ name: "warehouse", weight: 2 }], timeoutMs: 3_600_000n },
  order_total: { limits: [{ name: "warehouse", weight: 1 }], timeoutMs: 90_000n },
  match_products: {
    limits: [
      { name: "warehouse", weight: 1 },
      { name: "reports", weight: 1 },
    ],
  },
  report_failure: { rule: "any_failed" },
  load_prices: { attempts: 3 },
  combine: { rule: "all_done", timeoutMs: 600_000n },
};

// Made-up source for the Python tasks: a few written out, to be read and to be scrolled, the others from one mould.
const WRITTEN: Record<string, string> = {
  double: `@task
def double(n: int) -> int:
    return n * 2
`,
  slow: `@task
def slow(value: int, seconds: int = 20) -> int:
    """Waits, so that a run can be watched while it is under way."""
    for passed in range(seconds):
        time.sleep(1)
        print(f"slept {passed + 1} of {seconds} s")
    return value
`,
  extract_orders: `@task(limits={"warehouse": 1}, retries=2)
def extract_orders(day: date, since: datetime | None, least_amount: Decimal, mode: str) -> Table:
    """One day of orders from the warehouse, the smallest left out."""
    since = since or datetime.combine(day, time.min, tzinfo=UTC)
    query = "SELECT id, region, amount, placed_at FROM orders WHERE placed_at >= %(since)s AND placed_at < %(until)s ORDER BY placed_at, id"
    rows = []
    with warehouse.connect() as connection, connection.cursor() as cursor:
        cursor.execute(query, {"since": since, "until": since + timedelta(days=1)})
        for record in cursor:
            order = Order(*record)
            if order.amount < least_amount:
                continue
            rows.append(order)

    if not rows:
        # Nothing to add up: the task after this one is given an empty table and says so.
        print(f"no orders on {day}")
        return Table.empty(Order)

    regions = sorted({row.region for row in rows})
    print(f"{len(rows)} orders in {len(regions)} regions")
    if mode == "exact":
        rows = reconcile(rows, ledger.entries(day))
    note = "<p>Orders of <b>" + str(day) + "</b></p>"
    reports.attach("orders.html", note)
    return Table.from_rows(rows, schema=Order)
`,
};
const written = (task: string) =>
  WRITTEN[task] ??
  `@task
def ${task}(value: int) -> int:
    """Made up for this page."""
    result = value + ${task.length}
    print(f"${task}: {result}")
    return result
`;

// The hash of a made-up text is made up too: 64 hex digits that are this flow's and task's own.
const TEXTS = new Map<string, string>();
function madeHash(flow: string, task: string): string {
  let seed = 0x811c9dc5;
  const hash = Array.from({ length: 8 }, (_, round) => {
    for (const each of `${flow}.${task}.${round}`) seed = Math.imul(seed ^ each.charCodeAt(0), 0x01000193) >>> 0;
    return seed.toString(16).padStart(8, "0");
  }).join("");
  TEXTS.set(hash, written(task));
  return hash;
}
export const sourceText = (hash: string) => TEXTS.get(hash);

const EVERY = 60_000n;
export function flowRows(at: (clock: string) => bigint, runs: RunInit[]): FlowInit[] {
  const count = (id: string, queued: boolean) =>
    runs.filter(({ flow, state }) => flow === id && (state === RunState.QUEUED) === queued).length;
  const row = (id: string, more: FlowInit = {}): FlowInit => ({
    id,
    active: true,
    version: VERSION,
    pool: "default",
    queued: count(id, true),
    running: count(id, false),
    maxActiveRuns: 2,
    ...more,
  });
  return [
    row("chain", {
      schedule: { kind: { case: "cron", value: { expression: "25 * * * *", tz: "Europe/Moscow" } } },
      nextDueMs: at("03:25:00"),
    }),
    row("daily_rollup"),
    row("inventory_sync", {
      schedule: { kind: { case: "everyMs", value: 15n * EVERY } },
      nextDueMs: at("03:15:00"),
      pool: "heavy",
    }),
    row(REFUSING, { maxActiveRuns: 1 }),
    row("orders"),
    row("price_feed", { schedule: { kind: { case: "everyMs", value: 60n * EVERY } }, nextDueMs: at("04:00:00") }),
    row("refresh_marts", { schedule: { kind: { case: "dates", value: 12 } }, nextDueMs: at("04:00:00") }),
    row("region_reports"),
    row("wide_checks"),
    row("yearly_archive", { active: false, version: "" }),
  ];
}

const edgesOf = (graph: Graph) =>
  Object.entries(graph).flatMap(([to, before]) =>
    before.map((from) => ({ from: from.replace("~", ""), to, orderOnly: from.startsWith("~") })),
  );

const TABLE = {
  kind: "table",
  columns: { product: { kind: "str" }, price: { kind: "decimal" }, day: { kind: "date" } },
};
// The fixture's one task that is a command: long enough to wrap, with a word that a shell needs quoted.
const PUBLISH = JSON.stringify({
  command: [
    "publish-report",
    "--title",
    "daily summary",
    "--to",
    "s3://flows/reports/daily-rollup/published/summary.html",
  ],
});

// What tasks return, by their names: a table that is stored, a value that needs a box of its own, or a number.
const returned = (task: string) =>
  /^(extract|load|collect)/.test(task) ? "table" : /^(match|total)/.test(task) ? "long" : "short";
const TYPES = { table: TABLE, long: { kind: "json" }, short: { kind: "int" } };

// A task that waits for no other takes the flow's parameters; any other the values before it and a constant, or the day.
export const specsOf = (flow: string, graph: Graph): MessageInitShape<typeof TaskSpecSchema>[] =>
  Object.entries(graph).map(([task, before]) => {
    const values = before.filter((from) => !from.startsWith("~"));
    const ofParams = () =>
      (PARAMS[flow] ?? []).map(({ name = "" }) => ({ name, from: { case: "param" as const, value: name } }));
    const inputs = [
      ...values.map((from) => ({
        name: from.slice(0, 12),
        from: { case: "output" as const, value: { task: from, name: "return" } },
      })),
      ...(before.length > 0 && flow !== "daily_rollup"
        ? [{ name: "mode", from: { case: "constantJson" as const, value: '"exact"' } }]
        : ofParams()),
    ];
    const output = {
      name: "return",
      typeJson: JSON.stringify(TYPES[returned(task)]),
      inline: returned(task) !== "table",
    };
    return {
      id: task,
      kind: task === "publish" ? "container" : "python",
      codeHash: task === "publish" ? "" : madeHash(flow, task),
      entrypoint: task === "publish" ? PUBLISH : `${flow}.tasks:${task}`,
      attempts: task === "flaky" ? 3 : 1,
      inputs,
      outputs: /^(notify|publish)/.test(task) ? [] : [output],
      ...DECLARED[task],
    };
  });

// The values of a run's task: what its parameters and the tasks before it say.
export function taskData(
  { specs = [], tasks = [], paramsJson }: MessageInitShape<typeof RunPageSchema>,
  id: string,
): MessageInitShape<typeof TaskDataSchema> {
  const done = (task?: string) => tasks.find((each) => each.id === task)?.state === TaskState.SUCCEEDED;
  const json = (value: unknown) => ({ case: "json" as const, value: JSON.stringify(value) });
  const params = JSON.parse(paramsJson || "{}");
  const made = (task = "") => {
    if (!done(task)) return undefined;
    if (returned(task) === "short") return json(task.length * 7);
    if (returned(task) === "long")
      return json({
        matched: Array.from({ length: 9 }, (_, index) => ({ product: `P-${1000 + index}`, price: "12.50" })),
        left_over: [],
      });
    const schemaJson = JSON.stringify({ codec: "jsonl", type: TABLE });
    const uri = `s3://flows/${task}/2026-12-23/part-0.jsonl`;
    return {
      case: "stored" as const,
      value: {
        uri,
        versionId: "3HL4kqtJlcpXroDTDmJ",
        checksum: `sha256:${"9f".repeat(32)}`,
        size: 5_245_120n,
        schemaJson,
      },
    };
  };
  const spec = specs.find((each) => each.id === id);
  return {
    inputs: spec?.inputs?.map(({ name, from }) => {
      if (from?.case === "output") return { name, value: made(from.value.task) };
      if (from?.case === "constantJson") return { name, value: { case: "json" as const, value: from.value } };
      return { name, value: from?.case === "param" && from.value in params ? json(params[from.value]) : undefined };
    }),
    outputsRecorded: done(id),
    outputs: done(id) ? spec?.outputs?.map(({ name }) => ({ name, value: made(id) })) : [],
  };
}

export function flowPage(
  id: string,
  flows: FlowInit[],
  runs: RunInit[],
  ended: RunInit[],
  head: MessageInitShape<typeof HeadSchema>,
): MessageInitShape<typeof FlowPageSchema> {
  const flow = flows.find((each) => each.id === id);
  if (!flow) throw new ConnectError("no such flow", Code.NotFound);
  const graph = GRAPHS[id] ?? {};
  return {
    head,
    flow,
    paused: flow.paused,
    tasks: specsOf(id, graph),
    edges: edgesOf(graph),
    params: PARAMS[id] ?? [],
    paramsJson: "{}",
    maxActiveTasks: 16,
    versions: flow.version ? [VERSION, OLD_VERSION] : [],
    runs: { runs: runs.filter((run) => run.flow === id), ended: ended.filter((run) => run.flow === id) },
  };
}

// Which tasks a run has done depends on the time alone. A task takes two steps; `flaky` fails first and runs again, and
// `centre` fails for good. At the end the run rests for a while and then begins again.
const STEP = 1500;
function taskRows(graph: Graph): MessageInitShape<typeof TaskRowSchema>[] {
  const starts = new Map<string, number>();
  const failed = new Set<string>();
  const length = (id: string) => (id === "flaky" ? 6 : id === "slow" || id === "south" ? 5 : 2);
  let last = 0;
  for (const [id, before] of Object.entries(graph)) {
    const names = before.map((from) => from.replace("~", ""));
    const start = Math.max(1, ...names.map((from) => (starts.get(from) ?? 0) + length(from)));
    starts.set(id, start);
    if (id === "centre" || names.some((from) => failed.has(from))) failed.add(id);
    last = Math.max(last, start + length(id));
  }
  const now = Math.floor(Date.now() / STEP) % (last + 4);
  return Object.keys(graph).map((id) => {
    const step = now - (starts.get(id) ?? 0);
    const base = { id, most: 3, attempt: step < 0 ? 0 : 1 };
    if (step < 0) return { ...base, state: step === -1 ? TaskState.READY : TaskState.PENDING };
    if (id === "combine" && failed.has(id)) return { ...base, attempt: 0, state: TaskState.UPSTREAM_FAILED };
    if (id === "flaky" && step >= 2) {
      if (step < 4) return { ...base, state: TaskState.RETRY_WAIT };
      return { ...base, attempt: 2, state: step < length(id) ? TaskState.RUNNING : TaskState.SUCCEEDED };
    }
    if (step < length(id)) return { ...base, state: TaskState.RUNNING };
    return { ...base, state: failed.has(id) ? TaskState.FAILED : TaskState.SUCCEEDED };
  });
}

export function runPage(
  id: string,
  runs: RunInit[],
  head: MessageInitShape<typeof HeadSchema>,
): MessageInitShape<typeof RunPageSchema> {
  const run = runs.find((each) => each.run === id);
  if (!run) throw new ConnectError("no such run", Code.NotFound);
  const old = id === OLD_RUN;
  const graph = old ? OLD_GRAPH : (GRAPHS[run.flow ?? ""] ?? {});
  let tasks = run.state === RunState.QUEUED ? Object.keys(graph).map((id) => ({ id })) : taskRows(graph);
  // One run whose agent went silent: nothing in it moves.
  if (run.remark?.why?.case === "agentSilent") {
    const states = [TaskState.SUCCEEDED, TaskState.RUNNING, TaskState.PENDING];
    tasks = Object.keys(graph).map((id, place) => ({
      id,
      state: states[place],
      attempt: place < 2 ? 1 : 0,
      remark: place === 1 ? run.remark : undefined,
    }));
  }
  return {
    head,
    run,
    version: old ? OLD_VERSION : VERSION,
    trigger: "manual",
    paramsJson: "{}",
    tasksKept: true,
    tasks: tasks.map((task) => ({ state: TaskState.PENDING, ...task })),
    edges: edgesOf(graph),
    specs: specsOf(run.flow ?? "", graph),
    params: PARAMS[run.flow ?? ""] ?? [],
  };
}

export async function trigger({ flow, key }: { flow: string; key: string }, runs: RunInit[]) {
  // Long enough to see that the request is under way.
  await new Promise((resolve) => setTimeout(resolve, 700));
  if (flow === REFUSING) throw new ConnectError("key: this form is reserved for scheduled runs", Code.InvalidArgument);
  const existing = runs.find((run) => run.flow === flow && run.key === key);
  // A new one is stood in for by one that runs.
  return { run: existing?.run ?? "4294967304", existed: existing !== undefined };
}
