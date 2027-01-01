// Stands in for the gRPC-web transport: a node that answers the generated service from memory.
import { Code, ConnectError, createRouterTransport, type Interceptor } from "@connectrpc/connect";
import { Console } from "../gen/console_pb";
import { SAYS, says } from "./says";

type Method = keyof typeof Console.method;
type LogAsked = { run: string; task: string; attempt: number; where: { case?: "from" | "before"; value?: number } };

export const node = {
  down: false,
  // Milliseconds before an answer, so that a call can be seen while it is out.
  delay: 0,
  // Calls of one kind that fail with this code.
  fails: {} as Partial<Record<Method, Code>>,
  // What a call that fails says, as a server's own words, which may be none. Absent: nobody that could speak was
  // reached.
  says: undefined as string | undefined,
  epoch: 2n as bigint | undefined,
  // What a read of this kind answers beside the head. Absent: the head alone.
  answers: {} as Partial<Record<Method, object>>,
  // What the store holds of an attempt's log, for each part that is asked for.
  log: (_asked: LogAsked): object | undefined => undefined,
  // Every call, as "method argument".
  calls: [] as string[],
  // How often it was asked who is there. Not among `calls`, which are the pages' own.
  asks: 0,
  // Milliseconds before the answer to that.
  slow: 0,
  // Of each call for a run, the version whose declarations the page said that it has.
  specsOf: [] as string[],
};

const START = { ...node };

export function resetNode() {
  Object.assign(node, START, { fails: {}, answers: {}, calls: [], specsOf: [] });
}

function head() {
  const now = BigInt(Date.now());
  return { node: "server-1", leader: "server-3", epoch: node.epoch, nowMs: now, asOfMs: now };
}

async function hear(method: Method, call: string) {
  node.calls.push(call);
  if (node.delay) await new Promise((resolve) => setTimeout(resolve, node.delay));
  refuse(method);
}

function refuse(method: Method) {
  const code = node.down ? Code.Unavailable : node.fails[method];
  if (code) throw new ConnectError(node.says ?? "refused", code, node.says === undefined ? undefined : SAYS);
}

// The console's own options are passed on, so that its interceptors and its time limit apply here too.
export function createGrpcWebTransport(options: { interceptors?: Interceptor[]; defaultTimeoutMs?: number }) {
  return createRouterTransport(
    ({ service }) => {
      service(Console, {
        // A node asks nobody who calls unless a test says who is there.
        async whoAmI() {
          node.asks += 1;
          if (node.slow) await new Promise((resolve) => setTimeout(resolve, node.slow));
          refuse("whoAmI");
          return { permissions: ["read", "read-data", "run", "operate", "publish", "admin"], ...node.answers.whoAmI };
        },
        async getOverview() {
          await hear("getOverview", "getOverview");
          return { head: head(), ...node.answers.getOverview };
        },
        async getFlow({ flow }) {
          await hear("getFlow", `getFlow ${flow}`);
          return { head: head(), ...node.answers.getFlow };
        },
        async getRun({ run, specsOf }) {
          node.specsOf.push(specsOf);
          await hear("getRun", `getRun ${run}`);
          const page = node.answers.getRun as { version?: string } | undefined;
          // As a server does: what the page has it is not sent again.
          const without = specsOf !== "" && page?.version === specsOf ? { specs: [], params: [] } : {};
          return { head: head(), ...page, ...without };
        },
        async getTaskData({ run, task }) {
          await hear("getTaskData", `getTaskData ${run} ${task}`);
          return { ...node.answers.getTaskData };
        },
        async getSource({ codeHash }) {
          await hear("getSource", `getSource ${codeHash}`);
          // A store has no source unless a test gives it one.
          if (!node.answers.getSource) {
            throw new ConnectError("no source is stored under this hash", Code.NotFound, SAYS);
          }
          return node.answers.getSource;
        },
        async getTaskLog({ run, task, attempt, where }) {
          await hear(
            "getTaskLog",
            `getTaskLog ${run} ${task} ${attempt} ${where.case ?? "newest"} ${where.value ?? ""}`,
          );
          // Nothing is stored unless a test says what.
          return { ...(await node.log({ run, task, attempt, where })) };
        },
        async listEndedRuns({ flow, states, keyStart, beforeMs, beforeRun }) {
          const before = beforeMs === undefined ? "" : `${beforeMs}/${beforeRun}`;
          await hear("listEndedRuns", `listEndedRuns ${flow} [${states}] ${keyStart} ${before}`);
          // A node keeps no history unless a test gives it one.
          if (!node.answers.listEndedRuns) {
            throw new ConnectError("this server keeps no history", Code.FailedPrecondition, SAYS);
          }
          return node.answers.listEndedRuns;
        },
        async getPastRun({ run }) {
          await hear("getPastRun", `getPastRun ${run}`);
          if (!node.answers.getPastRun) {
            throw new ConnectError("this server keeps no history", Code.FailedPrecondition, SAYS);
          }
          return node.answers.getPastRun;
        },
        async getRecentRuns({ flow, most }) {
          await hear("getRecentRuns", `getRecentRuns ${flow} ${most}`);
          if (!node.answers.getRecentRuns) {
            throw new ConnectError("this server keeps no history", Code.FailedPrecondition, SAYS);
          }
          return node.answers.getRecentRuns;
        },
        async trigger({ flow, key, paramsJson }) {
          await hear("trigger", `trigger ${flow} ${key} ${paramsJson}`);
          return { run: "4294967297" };
        },
        async cancel({ run }) {
          await hear("cancel", `cancel ${run}`);
          return {};
        },
        async setPaused({ flow, paused }) {
          await hear("setPaused", `setPaused ${flow} ${paused}`);
          return {};
        },
      });
    },
    {
      transport: { interceptors: [...(options.interceptors ?? []), says], defaultTimeoutMs: options.defaultTimeoutMs },
    },
  );
}
