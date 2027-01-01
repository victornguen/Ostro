// Development only: a node with a made-up overview, so the pages can be looked at without servers. `vite.config.ts`
// puts this in place of the gRPC-web transport when the dev server is started with `VITE_FIXTURE=1`.
//
// `?runs=500` in the first address repeats the unfinished runs up to that many, and `?moving` there lets the tasks of
// some runs advance, for the graph. `?ended=none` leaves no run that ended, and `?quiet` no run that is unfinished or
// ended lately. `localStorage.down = "words"` makes every read fail as a server that says these words;
// `localStorage.down = ""` as one that is silent. `localStorage.history = "none"` makes this a node that keeps no history,
// `"silent"` one whose history does not answer, `"slow"` one whose history takes 8 s, and `"behind"` one whose history
// has read the journal no further than 01:00:00. `localStorage.source = "none"` is a store with no source in it, `"off"`
// a node without object storage, `"silent"` one whose store does not answer, `"damaged"` one whose stored bytes are not
// the source, `"slow"` one whose store takes 8 s, and `"long"` gives every task a source of 20,000 lines.
// `localStorage.log` picks what attempts printed: see `logs.ts`.
import type { MessageInitShape } from "@bufbuild/protobuf";
import { Code, ConnectError, createRouterTransport, type Interceptor } from "@connectrpc/connect";
import {
  type AgentRowSchema,
  Console,
  FailedBy,
  type GetRecentRunsRequest,
  type ListEndedRunsRequest,
  type OverviewSchema,
  Rank,
  type RunRowSchema,
  RunState,
  SpanKind,
  type SpanSchema,
} from "../gen/console_pb";
import { SAYS, says } from "../test/says";
import { flowPage, flowRows, sourceText, taskData, trigger } from "./flows";
import { taskLog } from "./logs";
import { canceller, NOT_KEPT, NOT_KEPT_ENDED, onePage, pastPage } from "./runs";

// The times below are those of an imagined 03:12:30 and are moved to when the page was loaded.
const LOADED = Date.now();
const NOW = 3 * 3600 + 12 * 60 + 30;

function at(clock: string): bigint {
  const [hours, minutes, seconds] = clock.split(":").map(Number);
  return BigInt(LOADED + Math.round((hours * 3600 + minutes * 60 + seconds - NOW) * 1000));
}

type SpanInit = MessageInitShape<typeof SpanSchema>;

function span(task: string, kind: SpanKind, from?: string, to?: string, more: SpanInit = {}): SpanInit {
  return { task, kind, fromMs: from ? at(from) : undefined, toMs: to ? at(to) : undefined, ...more };
}

const { WAITING, RUNNING, SUCCEEDED, FAILED, CANCELLING, CANCELLED, AGENT_SILENT } = SpanKind;
const agent = "agent-2";
const first = { attempt: 1, agent };

const lost1 = { attempt: 1, agent: "agent-1" };

const runs: MessageInitShape<typeof RunRowSchema>[] = [
  {
    run: "4294967301",
    flow: "ledger_close",
    key: "2026-12-23",
    state: RunState.RUNNING,
    createdMs: at("02:50:00"),
    startedMs: at("02:50:01"),
    tasks: 3,
    tasksDone: 1,
    task: "post_entries",
    agent: "agent-1",
    sinceMs: at("02:58:12"),
    rank: Rank.AGENT_SILENT,
    remark: {
      why: {
        case: "agentSilent",
        value: { agent: "agent-1", sinceMs: at("03:09:12"), presumedGoneMs: at("03:14:12") },
      },
    },
    spans: [
      span("open_period", SUCCEEDED, undefined, "02:58:10", { attempt: 1, agent: "agent-1" }),
      span("post_entries", RUNNING, "02:58:12", "03:09:12", { attempt: 1, agent: "agent-1" }),
      span("post_entries", AGENT_SILENT, "03:09:12", undefined, {
        attempt: 1,
        agent: "agent-1",
        dueMs: at("03:14:12"),
      }),
    ],
  },
  {
    run: "4294967302",
    flow: "refresh_marts",
    key: "2026-12-24",
    state: RunState.RUNNING,
    createdMs: at("03:04:00"),
    startedMs: at("03:04:01"),
    tasks: 5,
    tasksDone: 2,
    task: "build_facts",
    sinceMs: at("03:05:10"),
    rank: Rank.NEVER_FITS,
    remark: { why: { case: "limitMissing", value: { limit: "crm" } } },
    spans: [
      span("load_dims", SUCCEEDED, "03:04:02", "03:04:40", first),
      span("load_rates", SUCCEEDED, "03:04:41", "03:05:09", first),
      span("build_facts", WAITING, "03:05:10"),
    ],
  },
  {
    run: "4294967304",
    flow: "chain",
    key: "my-first-run",
    state: RunState.RUNNING,
    createdMs: at("03:10:42"),
    startedMs: at("03:10:43"),
    tasks: 4,
    tasksDone: 1,
    task: "flaky",
    sinceMs: at("03:11:10"),
    rank: Rank.RETRY_WAIT,
    remark: {
      why: {
        case: "retryWait",
        value: { attempt: 1, most: 3, reason: "RuntimeError: flaky fails the first time", retryMs: at("03:13:40") },
      },
    },
    spans: [
      span("double", SUCCEEDED, "03:10:44", "03:10:50", first),
      span("flaky", FAILED, "03:10:52", "03:11:10", first),
      span("flaky", WAITING, "03:11:10", undefined, { dueMs: at("03:13:40") }),
    ],
  },
  // A fan-out: more tasks at the same time than a lane has rows.
  {
    run: "4294967309",
    flow: "region_reports",
    key: "2026-12-24",
    state: RunState.RUNNING,
    createdMs: at("02:58:00"),
    startedMs: at("02:58:01"),
    tasks: 8,
    tasksDone: 5,
    task: "north",
    sinceMs: at("03:10:20"),
    rank: Rank.RETRY_WAIT,
    remark: {
      why: { case: "retryWait", value: { attempt: 2, most: 3, reason: "exit code 1", retryMs: at("03:16:20") } },
    },
    spans: [
      span("collect", SUCCEEDED, "02:58:02", "03:01:00", first),
      span("north", FAILED, "03:01:01", "03:03:30", first),
      span("north", WAITING, "03:03:30", "03:05:30"),
      span("north", FAILED, "03:05:30", "03:10:20", { attempt: 2, agent }),
      span("north", WAITING, "03:10:20", undefined, { dueMs: at("03:16:20") }),
      span("south", RUNNING, "03:01:01", undefined, first),
      span("east", SUCCEEDED, "03:01:02", "03:04:00", first),
      span("west", SUCCEEDED, "03:01:02", "03:06:40", first),
      span("centre", FAILED, "03:01:03", "03:05:10", first),
      span("islands", CANCELLED, "03:07:00", "03:08:30", first),
    ],
  },
  {
    run: "4294967303",
    flow: "inventory_sync",
    key: "2026-12-24T03:00",
    state: RunState.RUNNING,
    createdMs: at("03:00:00"),
    startedMs: at("03:00:01"),
    tasks: 6,
    task: "load_stock",
    sinceMs: at("03:00:02"),
    rank: Rank.READY,
    remark: { why: { case: "limitFull", value: { limit: "warehouse", held: 4, capacity: 4, weight: 1 } } },
    spans: [span("load_stock", WAITING, "03:00:02")],
  },
  {
    run: "4294967305",
    flow: "orders",
    key: "2026-12-24T03",
    state: RunState.RUNNING,
    createdMs: at("03:11:00"),
    startedMs: at("03:11:01"),
    tasks: 2,
    task: "extract_orders",
    sinceMs: at("03:11:02"),
    rank: Rank.READY,
    remark: { why: { case: "poolWait", value: { pool: "default", known: true, connected: 1 } } },
    spans: [span("extract_orders", WAITING, "03:11:02")],
  },
  {
    run: "4294967306",
    flow: "ledger_close",
    key: "2026-12-24",
    state: RunState.QUEUED,
    createdMs: at("03:00:00"),
    tasks: 3,
    sinceMs: at("03:00:00"),
    rank: Rank.QUEUED,
    remark: { why: { case: "flowFull", value: { running: 1, most: 1 } } },
    spans: [span("", WAITING, "03:00:00")],
  },
  {
    run: "4294967307",
    flow: "chain",
    key: "nightly-0300",
    state: RunState.CANCELLING,
    createdMs: at("03:00:01"),
    startedMs: at("03:00:02"),
    tasks: 4,
    tasksDone: 2,
    task: "slow",
    agent,
    sinceMs: at("03:12:10"),
    rank: Rank.CANCELLING,
    remark: { why: { case: "stopping", value: { agent, task: "slow" } } },
    spans: [
      span("double", SUCCEEDED, "03:00:03", "03:00:09", first),
      span("flaky", FAILED, "03:00:10", "03:00:28", first),
      span("flaky", WAITING, "03:00:28", "03:00:58"),
      span("flaky", SUCCEEDED, "03:00:58", "03:01:20", { attempt: 2, agent }),
      span("slow", RUNNING, "03:01:21", "03:12:10", first),
      span("slow", CANCELLING, "03:12:10", undefined, first),
    ],
  },
  {
    run: "4294967308",
    flow: "orders",
    key: "2026-12-24",
    state: RunState.RUNNING,
    createdMs: at("03:09:18"),
    startedMs: at("03:09:19"),
    tasks: 2,
    tasksDone: 1,
    task: "order_total",
    agent,
    sinceMs: at("03:10:41"),
    rank: Rank.RUNNING,
    spans: [
      span("extract_orders", SUCCEEDED, "03:09:20", "03:10:40", first),
      span("order_total", RUNNING, "03:10:41", undefined, first),
    ],
  },
];

// A retry after an agent stopped answering, and a flow too large for its graph to be seen whole.
runs.push(
  {
    run: "4294967310",
    flow: "chain",
    key: "lost-and-waiting",
    state: RunState.RUNNING,
    createdMs: at("03:10:00"),
    startedMs: at("03:10:00"),
    tasks: 4,
    tasksDone: 1,
    task: "flaky",
    sinceMs: at("03:11:40"),
    rank: Rank.RETRY_WAIT,
    remark: {
      why: { case: "retryWait", value: { attempt: 1, most: 3, latest: FailedBy.LOST, retryMs: at("03:13:10") } },
    },
    spans: [
      span("double", SUCCEEDED, "03:10:01", "03:10:07", first),
      span("flaky", FAILED, "03:10:08", "03:11:40", lost1),
      span("flaky", WAITING, "03:11:40", undefined, { dueMs: at("03:13:10") }),
    ],
  },
  {
    run: "4294967311",
    flow: "wide_checks",
    key: "2026-12-24",
    state: RunState.RUNNING,
    createdMs: at("03:08:00"),
    startedMs: at("03:08:00"),
    tasks: 33,
    tasksDone: 8,
    task: "step_09",
    agent,
    sinceMs: at("03:11:58"),
    rank: Rank.RUNNING,
    spans: [
      ...Array.from({ length: 8 }, (_, index) =>
        span(`step_0${index + 1}`, SUCCEEDED, `03:08:${10 + index * 4}`, `03:08:${13 + index * 4}`, first),
      ),
      span("step_09", RUNNING, "03:11:58", undefined, first),
    ],
  },
);

const own = runs.length;
for (let index = own; index < Number(new URLSearchParams(location.search).get("runs")); index += 1) {
  const row = runs[index % own];
  runs.push({ ...row, run: `${BigInt(row.run ?? 0) + BigInt(1000 * index)}`, key: `${row.key}-${index}` });
}

const lost = lost1;
const failure = "ValueError: 14 products of the stock file have no price; see match_products for the list";
// What some of the runs that ended left behind; of the others the attempts are not kept.
const ENDINGS: Record<string, MessageInitShape<typeof RunRowSchema>> = {
  "4294967300": {
    tasksDone: 2,
    spans: [
      span("extract_orders", SUCCEEDED, "03:02:21", "03:03:50", first),
      span("order_total", SUCCEEDED, "03:03:51", "03:04:50", first),
    ],
  },
  // Over in about a second.
  "4294967295": {
    tasksDone: 2,
    spans: [
      span("extract_orders", SUCCEEDED, "03:12:00.100", "03:12:00.500", first),
      span("order_total", SUCCEEDED, "03:12:00.600", "03:12:01.050", first),
    ],
  },
  // An idle flow whose latest run failed.
  "4294967289": {
    tasksDone: 1,
    task: "load_prices",
    agent,
    remark: { why: { case: "failed", value: { reason: "HTTPError: the price service answered 503", attempts: 3 } } },
    spans: [
      span("fetch_prices", SUCCEEDED, "03:08:01", "03:08:20", first),
      span("load_prices", FAILED, "03:08:21", "03:09:40", { attempt: 3, agent }),
    ],
  },
  // Failed for good because an agent stopped answering, twice.
  "4294967294": {
    task: "double",
    agent: "agent-1",
    remark: { why: { case: "failed", value: { attempts: 2, latest: FailedBy.LOST } } },
    spans: [
      span("double", FAILED, "03:05:01", "03:05:40", lost1),
      span("double", WAITING, "03:05:40", "03:06:10"),
      span("double", FAILED, "03:06:10", "03:07:00", { attempt: 2, agent: "agent-1" }),
    ],
  },
  "4294967298": {
    tasksDone: 6,
    task: "match_products",
    agent,
    remark: { why: { case: "failed", value: { reason: failure, attempts: 2 } } },
    spans: [
      span("load_stock", SUCCEEDED, "02:45:01", "02:46:30", first),
      span("load_prices", FAILED, "02:45:01", "02:46:00", lost),
      span("load_prices", WAITING, "02:46:00", "02:46:30"),
      span("load_prices", SUCCEEDED, "02:46:30", "02:47:40", { attempt: 2, agent }),
      span("match_products", FAILED, "02:47:41", "02:49:00", first),
      span("match_products", WAITING, "02:49:00", "02:50:00"),
      span("match_products", FAILED, "02:50:00", "02:51:39", { attempt: 2, agent }),
    ],
  },
};

const ended: MessageInitShape<typeof RunRowSchema>[] = (
  [
    ["4294967295", "orders", "a-second", RunState.SUCCEEDED, "03:12:00", "03:12:01.100"],
    ["4294967289", "price_feed", "2026-12-24T03", RunState.FAILED, "03:08:00", "03:09:40"],
    [
      "4294967288",
      "orders",
      "scheduled__2026-12-24T02:00:00+00:00_backfill",
      RunState.SUCCEEDED,
      "03:06:00",
      "03:08:05",
    ],
    ["4294967294", "chain", "lost-twice", RunState.FAILED, "03:05:00", "03:07:00"],
    ["4294967300", "orders", "2026-12-23", RunState.SUCCEEDED, "03:02:20", "03:04:51"],
    ["4294967299", "chain", "nightly-0245", RunState.SUCCEEDED, "02:45:00", "02:56:02"],
    ["4294967298", "inventory_sync", "2026-12-24T02:45", RunState.FAILED, "02:45:00", "02:51:40"],
    ["4294967297", "inventory_sync", "2026-12-24T02:30", RunState.CANCELLED, "02:30:00", "02:44:09"],
    ["4294967287", "price_feed", "2026-12-24T02", RunState.SUCCEEDED, "02:30:00", "02:33:10"],
    ["4294967286", "chain", "nightly-0230", RunState.SUCCEEDED, "02:30:00", "02:31:40"],
    ["4294967285", "chain", "nightly-0215", RunState.FAILED, "02:15:00", "02:19:02"],
    ["4294967284", "orders", "2026-12-22", RunState.SUCCEEDED, "02:02:00", "02:03:30"],
    ["4294967283", "chain", "nightly-0200", RunState.SUCCEEDED, "02:00:00", "02:01:12"],
    ["4294967281", "chain", "nightly-0145", RunState.SUCCEEDED, "01:45:00", "01:46:12"],
    ["4294967282", "price_feed", "2026-12-24T01", RunState.SUCCEEDED, "01:30:00", "01:33:00"],
  ] as const
).map(([run, flow, key, state, from, to]) => ({
  run,
  flow,
  key,
  state,
  createdMs: at(from),
  startedMs: at(from),
  endedMs: at(to),
  rank: Rank.ENDED,
  tasks: flow === "orders" ? 2 : flow === "chain" ? 4 : flow === "price_feed" ? 3 : 6,
  tasksDone: flow === "orders" ? 2 : flow === "chain" ? 4 : flow === "price_feed" ? 3 : 6,
  ...(state === RunState.FAILED ? { sinceMs: at(to) } : {}),
  ...ENDINGS[run],
}));

const query = new URLSearchParams(location.search);
if (query.get("ended") === "none") ended.length = 0;
if (query.has("quiet")) {
  runs.length = 0;
  ended.splice(0, ended.length, ...ended.filter(({ endedMs }) => (endedMs ?? 0n) < at("02:50:00")));
}

const connected = (name: string, held: number, capacity: number): MessageInitShape<typeof AgentRowSchema> => ({
  name,
  known: true,
  connected: true,
  sinceMs: at("02:40:00"),
  held,
  capacity,
});

const overview = {
  flows: flowRows(at, runs),
  limits: [
    {
      name: "warehouse",
      exists: true,
      capacity: 4,
      held: 4,
      waiting: 1,
      waitingSinceMs: at("03:00:02"),
      holders: [
        { run: "4294967301", flow: "ledger_close", key: "2026-12-23", task: "post_entries", weight: 2 },
        { run: "4294967308", flow: "orders", key: "2026-12-24", task: "order_total", weight: 1 },
      ],
      holdersLeftOut: 1,
    },
    {
      name: "reports",
      exists: true,
      capacity: 2,
      held: 1,
      holders: [{ run: "4294967309", flow: "region_reports", key: "2026-12-24", task: "south", weight: 1 }],
    },
    { name: "crm", waiting: 1, waitingSinceMs: at("03:05:10") },
  ],
  pools: [
    {
      name: "default",
      ready: 1,
      readySinceMs: at("03:11:02"),
      agents: [
        {
          name: "agent-1",
          known: true,
          sinceMs: at("03:09:12"),
          held: 2,
          capacity: 8,
          presumedGoneMs: at("03:14:12"),
        },
        connected("agent-2", 8, 8),
      ],
    },
    { name: "heavy", agents: [connected("agent-3", 1, 2)] },
  ],
  runs,
  ended,
} satisfies MessageInitShape<typeof OverviewSchema>;

// History: the runs above that had ended when it last read the journal, and older ones made up here, 50 a page. A run
// that ended since then is listed by the node alone.
const REACHED = at("03:11:00");
const older = Array.from({ length: 130 }, (_, index): MessageInitShape<typeof RunRowSchema> => {
  const endedMs = at("01:00:00") - BigInt(index * 17 * 60_000);
  const failed = index % 11 === 3;
  // Some were cancelled, one of them before it started; the others took various times.
  const cancelled = index % 17 === 5;
  const tookMs = BigInt((40 + ((index * 53) % 260)) * 1000);
  return {
    run: String(4294967200 - index),
    flow: index % 3 === 0 ? "orders" : "chain",
    key: `nightly-${String(800 - index).padStart(4, "0")}`,
    state: failed ? RunState.FAILED : cancelled ? RunState.CANCELLED : RunState.SUCCEEDED,
    createdMs: endedMs - tookMs,
    startedMs: index === 22 ? undefined : endedMs - tookMs,
    endedMs,
    rank: Rank.ENDED,
    tasks: 4,
    tasksDone: 4,
    ...(failed
      ? { task: "flaky", sinceMs: endedMs, remark: { why: { case: "failed" as const, value: { attempts: 3 } } } }
      : {}),
  };
});

// One flow of which history holds a single run.
older.push({
  ...{ run: "4294966000", flow: "ledger_close", key: "2026-12-21", state: RunState.SUCCEEDED, rank: Rank.ENDED },
  ...{ createdMs: at("00:10:00"), startedMs: at("00:10:00"), endedMs: at("00:12:31"), tasks: 3, tasksDone: 3 },
});

async function listEndedRuns({ flow, states, keyStart, beforeMs, beforeRun }: ListEndedRunsRequest) {
  const { nowMs, node } = head();
  const history = localStorage.getItem("history");
  if (history === "none") throw new ConnectError("this server keeps no history", Code.FailedPrecondition, SAYS);
  if (history === "silent") throw new ConnectError("history did not answer", Code.Unavailable, SAYS);
  if (history === "slow") await new Promise((resolve) => setTimeout(resolve, 8000));
  const reached = history === "behind" ? at("01:00:00") : REACHED;
  const found = [...ended, ...older]
    .map((row) => ({ ...row, spans: [], end: row.endedMs ?? 0n }))
    .filter(
      (row) =>
        row.end <= reached &&
        (!flow || row.flow === flow) &&
        (states.length === 0 || states.includes(row.state ?? RunState.UNSPECIFIED)) &&
        (row.key ?? "").startsWith(keyStart) &&
        (beforeMs === undefined ||
          row.end < beforeMs ||
          (row.end === beforeMs && BigInt(row.run ?? 0) < BigInt(beforeRun))),
    )
    .sort((a, b) => Number(b.end - a.end));
  const gap = BigInt(LOADED - 2 * 86_400_000);
  return {
    history: { seq: 1n, timeMs: reached, nowMs, node, gaps: [{ fromMs: gap, toMs: gap + 3_600_000n }] },
    runs: found.slice(0, 50).map(({ end, ...row }) => row),
    more: found.length > 50,
  };
}

// The latest of them, and how many failed in the 24 hours before now.
async function getRecentRuns({ flow, most }: GetRecentRunsRequest) {
  const asked = { flow, keyStart: "", beforeRun: "" } as ListEndedRunsRequest;
  const { history, runs: found } = await listEndedRuns({ ...asked, states: [] });
  const failed = (await listEndedRuns({ ...asked, states: [RunState.FAILED] })).runs;
  const failedSinceMs = history.nowMs - 86_400_000n;
  return {
    history,
    runs: found.slice(0, most),
    failed: failed.filter(({ endedMs = 0n }) => endedMs >= failedSinceMs).length,
    failedSinceMs,
  };
}

// Of the runs that history holds, and of the one whose tasks the node does not keep.
async function getPastRun({ run }: { run: string }) {
  const { history } = await listEndedRuns({ flow: "", states: [], keyStart: "", beforeMs: 0n } as never);
  const ran = NOT_KEPT_ENDED - 120_000n;
  const lost = { run: NOT_KEPT, flow: "orders", key: "2026-12-22T22", state: RunState.FAILED, rank: Rank.ENDED };
  const row =
    run === NOT_KEPT
      ? { ...lost, createdMs: ran, startedMs: ran, endedMs: NOT_KEPT_ENDED }
      : [...ended, ...older].find((each) => each.run === run && (each.endedMs ?? 0n) <= REACHED);
  if (!row) throw new ConnectError("history has no such run that ended", Code.NotFound, SAYS);
  return { history, page: pastPage(row) };
}

async function getSource({ codeHash }: { codeHash: string }) {
  const source = localStorage.getItem("source");
  if (source === "off") {
    throw new ConnectError("this server has no object storage, so it has no source", Code.FailedPrecondition, SAYS);
  }
  if (source === "silent") throw new ConnectError("the store did not answer", Code.Unavailable, SAYS);
  if (source === "damaged") {
    throw new ConnectError("what is stored under this hash is not its source", Code.DataLoss, SAYS);
  }
  if (source === "slow") await new Promise((resolve) => setTimeout(resolve, 8000));
  if (source === "long") {
    return { text: Array.from({ length: 20_000 }, (_, index) => `    value_${index} = step(${index})\n`).join("") };
  }
  const text = source === "none" ? undefined : sourceText(codeHash);
  if (text === undefined) throw new ConnectError("no source is stored under this hash", Code.NotFound, SAYS);
  return { text };
}

function head() {
  const down = localStorage.getItem("down");
  if (down !== null) throw new ConnectError(down, Code.Unavailable, down ? SAYS : {});
  const now = BigInt(Date.now());
  return {
    seq: 2n,
    node: "http://server-1:7401",
    leader: "http://server-3:7403",
    epoch: 2n,
    nowMs: now,
    asOfMs: now,
    followingSinceMs: at("02:53:10"),
    agentsKnown: true,
    features: ["attempt-times"],
  };
}

// The next times as they were made up, for a schedule that is resumed.
const due = new Map(overview.flows.map(({ id, nextDueMs }) => [id, nextDueMs]));

export function createGrpcWebTransport({ interceptors = [] }: { interceptors?: Interceptor[] }) {
  return createRouterTransport(
    ({ service }) => {
      service(Console, {
        // It asks nobody who calls.
        whoAmI: () => ({ permissions: ["read", "read-data", "run", "operate", "publish", "admin"] }),
        getOverview: () => ({ ...overview, head: head() }),
        getSource,
        listEndedRuns,
        getRecentRuns,
        getPastRun,
        getFlow: ({ flow }) => flowPage(flow, overview.flows, runs, ended, head()),
        getRun: ({ run }) => onePage(run, runs, ended, head()),
        getTaskLog: (asked) =>
          taskLog(
            asked,
            onePage(asked.run, runs, ended, head()).tasks?.find(({ id }) => id === asked.task),
          ),
        // Of a run that only history has nothing was kept.
        getTaskData: ({ run, task }) =>
          [...runs, ...ended].some((each) => each.run === run)
            ? taskData(onePage(run, runs, ended, head()), task)
            : { fromHistory: true },
        trigger: (request) => trigger(request, runs),
        cancel: canceller(runs, ended),
        setPaused: ({ flow, paused }) => {
          // As a server does: a paused schedule has no next time.
          const nextDueMs = paused ? undefined : due.get(flow);
          Object.assign(overview.flows.find((each) => each.id === flow) ?? {}, { paused, nextDueMs });
          return {};
        },
      });
    },
    { transport: { interceptors: [...interceptors, says] } },
  );
}
