// The console's calls, and how often its pages ask again.
import { create, type MessageInitShape } from "@bufbuild/protobuf";
import { Code, ConnectError, createClient, type Interceptor } from "@connectrpc/connect";
import { createGrpcWebTransport } from "@connectrpc/connect-web";
import { infiniteQueryOptions, QueryClient, queryOptions } from "@tanstack/react-query";
import {
  Console,
  type Head,
  type HistoryHead,
  type RunPage,
  type TaskData,
  type TaskLog,
  TaskLogSchema,
  type TriggerRequestSchema,
  type WhoAmIReply,
} from "../gen/console_pb";
import { noteAnswer, noteFailure, pace, serverNow } from "./clock";
import { kept, noPast, type PastFilter } from "./history";
import { type Asked, GIVE_UP_MS, isLive, type Log, logFault, taken } from "./log";
import { settings, subscribe } from "./settings";
import type { Standing } from "./task";

// With these a server says no: it is there, and has answered.
const REFUSALS = new Set([Code.NotFound, Code.InvalidArgument, Code.FailedPrecondition, Code.AlreadyExists]);
export const isRefusal = (error: unknown) => REFUSALS.has(ConnectError.from(error).code);

// What a server itself said was wrong. An error of the browser's own, or of something between, has no `grpc-status`.
export function serverWords(error: unknown): string | undefined {
  const { metadata, rawMessage } = ConnectError.from(error);
  return metadata.has("grpc-status") ? rawMessage || undefined : undefined;
}

// A server's answer that it has no such call, in no words: that of a build from before the call.
export function isOlder(error: unknown) {
  const { code, metadata, rawMessage } = ConnectError.from(error);
  return code === Code.Unimplemented && metadata.has("grpc-status") && !rawMessage;
}

// A server that knows who calls, or does not, and says no for that.
export function isDenied(error: unknown) {
  const { code, metadata } = ConnectError.from(error);
  return metadata.has("grpc-status") && (code === Code.Unauthenticated || code === Code.PermissionDenied);
}

// Those that change something. Whether they succeed says nothing of the pages.
const CHANGES: readonly unknown[] = [Console.method.trigger, Console.method.cancel, Console.method.setPaused];

// History's own calls. They say nothing of the node: history that does not answer is no node that does not, and its
// answer does not make up for a page that the node could not read. The pages' live calls tell. A task's values are
// among them: once the run is over they are history's, and right after its end nobody has them for a moment.
const OF_HISTORY: readonly unknown[] = [
  Console.method.listEndedRuns,
  Console.method.getRecentRuns,
  Console.method.getPastRun,
  Console.method.getTaskData,
];

// A refusal for who calls means that the page no longer knows who that is, or what they may do.
const renewOnRefusal: Interceptor = (next) => async (request) => {
  try {
    return await next(request);
  } catch (error) {
    if (request.method !== Console.method.whoAmI && isDenied(error)) onDenied(ConnectError.from(error));
    throw error;
  }
};

// Every call passes here, so what the console says of the servers has one source.
const observe: Interceptor = (next) => async (request) => {
  // A task's source and its log are the object store's to give. What these calls meet says nothing of the node or of
  // history.
  if (request.method === Console.method.getSource || request.method === Console.method.getTaskLog) {
    return next(request);
  }
  // Nor does who is there, which a server may not know how to tell while it answers the pages.
  if (request.method === Console.method.whoAmI) return next(request);
  if (OF_HISTORY.includes(request.method)) {
    try {
      const response = await next(request);
      queryClient.setQueryData(HEARD, (response.message as { history?: HistoryHead }).history);
      return response;
    } catch (error) {
      // A server that keeps none takes back what was heard of one.
      if (ConnectError.from(error).code === Code.FailedPrecondition) queryClient.removeQueries({ queryKey: HEARD });
      throw error;
    }
  }
  try {
    const response = await next(request);
    noteAnswer((response.message as { head?: Head }).head);
    return response;
  } catch (error) {
    // Neither does a change that a server could not make and said why: the dialog, or what stands by the button, has
    // its words. An older leader says of a pause only that it has no such call.
    const older = request.method === Console.method.setPaused && isOlder(error);
    const spoken = CHANGES.includes(request.method) && (serverWords(error) !== undefined || older);
    if (isRefusal(error) || spoken) noteAnswer();
    // A call the console gave up itself says nothing of the server. The signal tells it from a deadline that passed.
    else if (request.signal.reason?.name !== "AbortError") noteFailure(serverWords(error), isDenied(error));
    throw error;
  }
};

const client = createClient(
  Console,
  createGrpcWebTransport({
    baseUrl: location.origin,
    interceptors: [renewOnRefusal, observe],
    // A request that never answers would hold back every later one of its kind.
    defaultTimeoutMs: 10_000,
  }),
);

export const queryClient = new QueryClient({
  defaultOptions: {
    // `always`: the server may be on this machine, so a laptop without a network must still ask. No retries: the next
    // interval asks again, and a silent server must show at once.
    queries: { networkMode: "always", retry: false },
    mutations: { networkMode: "always" },
  },
});

export type Me = {
  // Absent: the server is of a build from before the call.
  reply?: WhoAmIReply;
  // Whether the server asks who calls.
  asks: boolean;
  // Somebody was signed in before, and did not sign out: what a server said of it, which may be nothing.
  ended?: string;
  // How often whoever was signed in gave way to somebody else, or to nobody.
  turn: number;
};
// Nobody is signed in where somebody has to be.
export const isOut = ({ asks, reply }: Pick<Me, "asks" | "reply">) => asks && !reply?.name;

const ME = ["me"];
// A server where a service decides asks it about each permission, one after the other, which may take 18 s.
const WHO_MS = 20_000;
// What the latest call that was refused for want of a caller was told.
let unknownCaller = "";

// An older server's refusal is an answer too: it says whether that server asks who calls.
async function whoIsThere(signal: AbortSignal): Promise<Omit<Me, "turn">> {
  try {
    const reply = await client.whoAmI({}, { signal, timeoutMs: WHO_MS });
    return { reply, asks: reply.asked };
  } catch (error) {
    const { code, metadata } = ConnectError.from(error);
    if (!metadata.has("grpc-status")) throw error;
    if (code === Code.Unimplemented) return { asks: false };
    if (code === Code.Unauthenticated) return { asks: true };
    throw error;
  }
}

// The same name proven another way is another person.
const person = ({ reply }: Pick<Me, "reply">) => reply?.name && `${reply.proven}:${reply.name}`;

// Who is there, for the whole app. Asked once, when the window gets the focus or is shown again, and by `renewMe`; on
// an interval only for as long as the latest question had no answer.
export const meQuery = () =>
  queryOptions({
    queryKey: ME,
    queryFn: async ({ signal }): Promise<Me> => {
      const me = await whoIsThere(signal);
      const before = queryClient.getQueryData<Me>(ME);
      const said = unknownCaller;
      unknownCaller = "";
      const gone = before !== undefined && Boolean(person(before)) && person(before) !== person(me);
      if (gone) forgetPages();
      const turn = (before?.turn ?? 0) + Number(gone);
      if (!isOut(me)) return { ...me, turn };
      return { ...me, turn, ended: gone ? said : before?.ended };
    },
    gcTime: Number.POSITIVE_INFINITY,
    staleTime: Number.POSITIVE_INFINITY,
    // Each control that needs a permission looks here, and none of them asks.
    retryOnMount: false,
    refetchOnWindowFocus: "always",
    refetchInterval: ({ state }) => state.status === "error" && RENEW_MS,
  });

const RENEW_MS = 5000;

// A window beside another one is in view all the time, and the query library looks only at that. For this one question:
// the pages ask by themselves.
window.addEventListener("focus", () => void queryClient.refetchQueries({ queryKey: ME }, { cancelRefetch: false }));

// A question that is out was asked before what this is called for, so it is asked anew.
export async function renewMe(): Promise<Me | undefined> {
  await queryClient.refetchQueries({ queryKey: ME });
  const state = queryClient.getQueryState<Me>(ME);
  return state?.status === "success" ? state.data : undefined;
}

// As if the page had just been opened: nobody is known, and nobody's session has ended.
export const forgetMe = () => queryClient.resetQueries({ queryKey: ME });

// What the pages were told is for whoever asked, and not for the next person who signs in.
export const forgetPages = () => queryClient.removeQueries({ predicate: ({ queryKey }) => queryKey[0] !== ME[0] });

// A page goes on asking while it is refused, and a service may decide about each question of who is there. A session
// that has ended is asked about at once: no page asks again while updates are paused.
const DENIED = ["denied"];
function onDenied({ code, rawMessage }: ConnectError) {
  const unknown = code === Code.Unauthenticated;
  if (unknown) unknownCaller = rawMessage;
  const ended = unknown && Boolean(queryClient.getQueryData<Me>(ME)?.reply?.name);
  if (!ended && Date.now() - (queryClient.getQueryData<number>(DENIED) ?? 0) < RENEW_MS) return;
  queryClient.setQueryData(DENIED, Date.now());
  void queryClient.refetchQueries({ queryKey: ME }, { cancelRefetch: false });
}

// What history last said of itself, whichever call it answered; kept while the session lasts, unlike its runs. By it
// a page that still waits for history knows that history is kept, and how much room its words will take.
const HEARD = ["history-heard"];
queryClient.setQueryDefaults(HEARD, { gcTime: Number.POSITIVE_INFINITY });
export const historyHeard = () => queryClient.getQueryData<HistoryHead>(HEARD);

// More than one page of ended runs is held: nothing asks for them again, or history's rows would move under the reader.
const moreThanOne = (data: unknown) => ((data as { pages?: unknown[] } | undefined)?.pages?.length ?? 0) > 1;
const paged = ({ state }: { state: { data?: unknown } }) => moreThanOne(state.data);

// A query reads the interval again only after it has asked, so a changed interval makes the shown pages ask.
let updates = settings().updates;
subscribe(() => {
  if (updates === settings().updates) return;
  updates = settings().updates;
  void queryClient.refetchQueries({ type: "active" });
});

// The interval slows while the tab is hidden and does not stop, so that the title still tells a state. A failed request
// leaves the last answer in place.
const polled = {
  // A page left behind is asked for anew and not shown again as it was. Pages that share an answer still do: the next
  // one takes it over before the last one lets go.
  gcTime: 0,
  refetchInterval: () => pace(settings().updates) || (false as const),
  refetchIntervalInBackground: true,
  refetchOnWindowFocus: () => settings().updates !== 0,
  refetchOnReconnect: () => settings().updates !== 0,
};

export const overviewQuery = () =>
  queryOptions({
    ...polled,
    queryKey: ["overview"],
    queryFn: ({ signal }) => client.getOverview({}, { signal }),
  });

export const flowQuery = (flow: string) =>
  queryOptions({
    ...polled,
    queryKey: ["flow", flow],
    queryFn: ({ signal }) => client.getFlow({ flow }, { signal }),
  });

// What the run's version declares never changes and is most of a large page, so it is asked for once: a later answer
// comes without it, and gets it from the page that is held.
export const runQuery = (run: string) =>
  queryOptions({
    ...polled,
    queryKey: ["run", run],
    queryFn: async ({ signal }) => {
      const held = queryClient.getQueryData<RunPage>(["run", run]);
      const specsOf = held && held.specs.length > 0 ? held.version : "";
      const page = await client.getRun({ run, specsOf }, { signal });
      if (held && specsOf && page.version === specsOf && page.specs.length === 0) {
        page.specs = held.specs;
        page.params = held.params;
      }
      return page;
    },
  });

// History follows the journal and is asked more seldom than the node, and not while the tab is hidden: the only title
// it gives is that of a run that has ended, which does not change. A tab that is shown again asks at once.
const HISTORY_MS = 5000;
const ofHistory = { ...polled, refetchIntervalInBackground: false };

export function historyPace() {
  const every = pace(settings().updates);
  return every !== 0 && Math.max(every, HISTORY_MS);
}

// Once a server has said that it keeps no history, a list of it is not asked for on the interval.
const notKept = ({ state }: { state: { data?: unknown; error: Error | null } }) => kept(state) === "not kept";

type Before = { beforeMs?: bigint; beforeRun?: string };

// How long the pages that "Older" added are kept once Runs is left, for a way back or forth to them.
const KEPT_MS = 30 * 60_000;

// Whether the list of this filter has pages that "Older" added.
export const addedTo = (filter: PastFilter) => moreThanOne(queryClient.getQueryData(["history", "ended", filter]));

// The runs that ended, from history, a page at a time: each next one ended before the last row of the one before it.
export const endedRunsQuery = (filter: PastFilter) =>
  infiniteQueryOptions({
    ...ofHistory,
    // One page is dropped as soon as it is left, and asked anew.
    gcTime: addedTo(filter) ? KEPT_MS : 0,
    queryKey: ["history", "ended", filter],
    queryFn: ({ signal, pageParam }) => client.listEndedRuns({ ...filter, ...pageParam }, { signal }),
    initialPageParam: {} as Before,
    getNextPageParam: ({ runs, more }): Before | undefined => {
      const last = runs.at(-1);
      return more && last ? { beforeMs: last.endedMs, beforeRun: last.run } : undefined;
    },
    // After the functions above, so that the data's type is known to these. Pages that "Older" added are asked by
    // nothing but "Older": never stale, so that no way to them, the focus, the network or a changed setting reads them
    // again. That does not stop an interval.
    staleTime: (query) => (paged(query) ? "static" : 0),
    refetchInterval: (query) => !paged(query) && !notKept(query) && historyPace(),
  });

// The latest runs that ended, of one flow or of all (""), and how many failed in the last 24 hours, from history.
export const recentRunsQuery = (flow: string, most: number) =>
  queryOptions({
    ...ofHistory,
    queryKey: ["history", "recent", flow, most],
    queryFn: ({ signal }) => client.getRecentRuns({ flow, most }, { signal }),
    refetchInterval: (query) => !notKept(query) && historyPace(),
  });

// One run that ended, with every attempt, from history. It does not change, so it is asked at history's pace only
// until it is answered, or until no later answer would differ. A query that is not enabled is asked by nothing: not by
// the interval, the tab coming back, the network, or a changed setting.
export const pastRunQuery = (run: string) =>
  queryOptions({
    ...ofHistory,
    queryKey: ["history", "run", run],
    queryFn: ({ signal }) => client.getPastRun({ run }, { signal }),
    refetchInterval: historyPace,
    enabled: ({ state: { data, error } }) => !data && !(error && ["not kept", "unreadable"].includes(noPast(error))),
  });

// So many calls for a task's values may fail in a row before the page says so: right after a run ends one or two do.
const PATIENCE = 3;

// What a task of a run was given and returned. `states`: what it was answered for. `failed`: how many calls had failed
// before it.
export type TaskAnswer = { states: string; failed: number; data: TaskData };

// Whether the answer that is held was given for the tasks as they stand now. A server that has not read yet that the
// task succeeded has not given it.
const isAnswered = ({ states, returned }: Standing, answer?: TaskAnswer) =>
  answer?.states === states && (!returned || answer.data.outputsRecorded || answer.data.fromHistory);

type Failures = { data?: TaskAnswer; errorUpdateCount: number };
export const isPatient = ({ data, errorUpdateCount }: Failures) => errorUpdateCount - (data?.failed ?? 0) < PATIENCE;

// Asked with the page's own pace until an answer was given for the tasks as they stand at the end (see `standing`): none
// after it would differ. Not by a hidden tab, whose title does not depend on it.
export const taskDataQuery = (run: string, task: string, standing: Standing) =>
  queryOptions({
    ...polled,
    refetchIntervalInBackground: false,
    queryKey: ["history", "task", run, task],
    queryFn: async ({ signal, queryKey }): Promise<TaskAnswer> => ({
      states: standing.states,
      data: await client.getTaskData({ run, task }, { signal }),
      failed: queryClient.getQueryState(queryKey)?.errorUpdateCount ?? 0,
    }),
    refetchInterval: ({ state }) => (isPatient(state) ? pace(settings().updates) || (false as const) : historyPace()),
    enabled: ({ state: { data, error } }) => {
      if (error && ConnectError.from(error).code === Code.FailedPrecondition) return false;
      return !(standing.over && isAnswered(standing, data));
    },
  });

// The text of a task's function, by its hash. A text once given does not change under its hash, so it is kept while the
// session lasts. A failure is kept nowhere: the next opening of a sheet asks again, and so does its button.
export const sourceQuery = (codeHash: string) =>
  queryOptions({
    queryKey: ["source", codeHash],
    queryFn: ({ signal }) => client.getSource({ codeHash }, { signal }),
    staleTime: "static",
    gcTime: Number.POSITIVE_INFINITY,
    refetchOnWindowFocus: false,
    refetchOnReconnect: false,
  });

// How the sheet that shows a log stands: whether its reader is at the newest lines, and since when the attempt has
// been over, by the servers' clock.
export type LogView = { follows: () => boolean; overSince: () => number | undefined };

// All that the page has of one attempt's log: the window of it, which calls change in place, how many of them have,
// whether one that the reader asked for is on its way, and since when a log that was given up is asked about again.
export type HeldLog = { log?: Log; reads: number; byHand: boolean; again?: number };

// Right after an answer that brought text: more may be there already.
const AT_ONCE = 10;
const logKey = (run: string, task: string, attempt: number) => ["log", run, task, attempt];
const now = () => serverNow() ?? Date.now();

// What one attempt of a task printed. Each answer is taken into the window that the page holds, and the query keeps
// none of it: it counts them. The next is asked from where the window ends, with the page's pace and not in a hidden
// tab, while the window is at the newest lines and until the end is stored or is not going to be.
export const logQuery = (
  run: string,
  task: string,
  attempt: number,
  held: HeldLog,
  { follows, overSince }: LogView,
) => {
  const asks = () => !held.byHand && isLive(held.log);
  return queryOptions({
    ...polled,
    refetchIntervalInBackground: false,
    queryKey: logKey(run, task, attempt),
    queryFn: async ({ signal }): Promise<number> => {
      // A window looked at again, a network that is back or a changed pace ask also where nothing is to be asked.
      if (!asks()) return held.reads;
      const next = held.log?.next;
      const where: Asked = next === undefined ? { case: undefined } : { case: "from", value: next };
      const since = overSince();
      // Judged as the question goes: an answer to one asked sooner says nothing of what comes after.
      const over = since !== undefined && now() >= Math.max(since, held.again ?? 0) + GIVE_UP_MS;
      const answer = await client.getTaskLog({ run, task, attempt, where }, { signal }).catch((error) => {
        // The run's page says that the attempt exists: a server that does not find it has not heard of it yet.
        if (ConnectError.from(error).code === Code.NotFound) return create(TaskLogSchema);
        throw error;
      });
      held.log = taken(held.log, answer, where, { drops: follows(), over, at: now() });
      return ++held.reads;
    },
    refetchInterval: ({ state: { error } }) => {
      const every = pace(settings().updates);
      if (!every || !asks()) return false;
      // A store that does not answer is asked more seldom.
      if (error) return Math.max(every, HISTORY_MS);
      return held.log?.moved ? AT_ONCE : every;
    },
    enabled: ({ state: { error } }) => !(error && logFault(error).final),
  });
};

// A log that was given up can still arrive: a worker waits before it tries the store again. Taken up, it is asked about
// for as long as at first where the page asks by itself, and once where it does not.
export function takeUp(held: HeldLog) {
  if (!held.log?.lost) return;
  held.log = { ...held.log, lost: false };
  held.again = pace(settings().updates) ? now() : undefined;
}

export type ByHand = "earlier" | "later" | "newest";

// What the reader asks for by hand: the chunks before the window, those after it, or the newest ones. It is asked at
// once, also while updates are paused, and is then the only call for this log on its way. Nothing is asked once
// `signal` is aborted: the log has left the screen.
export async function readByHand(
  run: string,
  task: string,
  attempt: number,
  held: HeldLog,
  what: ByHand,
  signal?: AbortSignal,
) {
  held.byHand = true;
  try {
    await queryClient.cancelQueries({ queryKey: logKey(run, task, attempt), exact: true });
    const ask = (where: Asked) => {
      signal?.throwIfAborted();
      return client.getTaskLog({ run, task, attempt, where }, { signal });
    };
    const how = () => ({ drops: true, over: false, at: now() });
    const take = (answer: TaskLog, where: Asked) => {
      held.log = taken(held.log, answer, where, how());
    };
    if (what === "newest") {
      const answer = await ask({ case: undefined });
      // The window gives way to a new one, and only to lines that are there.
      if (answer.text.length) held.log = taken(undefined, answer, { case: undefined }, how());
      return;
    }
    const value = what === "earlier" ? held.log?.parts[0]?.from : held.log?.next;
    if (value === undefined) return;
    const where: Asked = { case: what === "earlier" ? "before" : "from", value };
    take(await ask(where), where);
    // Whether those were the last lines only an answer that brings nothing says.
    const next = held.log?.next;
    if (what === "later" && held.log?.behind && next !== undefined) {
      const rest: Asked = { case: "from", value: next };
      const after = await ask(rest).catch(() => undefined);
      if (after?.text.length === 0) take(after, rest);
    }
  } finally {
    held.byHand = false;
  }
}

// Where history has gaps, for a run that it does not know: a refused call brings no head, so the runs that ended before
// all time are asked for, which are none.
export const gapsQuery = () =>
  queryOptions({
    gcTime: 0,
    queryKey: ["history", "gaps"],
    queryFn: ({ signal }) => client.listEndedRuns({ beforeMs: 0n }, { signal }),
    // Once, answered or not: the page says what it has to say without them.
    enabled: ({ state }) => state.dataUpdateCount + state.errorUpdateCount === 0,
  });

export const trigger = (request: MessageInitShape<typeof TriggerRequestSchema>) => client.trigger(request);

export const cancel = (run: string) => client.cancel({ run });

export const setPaused = (flow: string, paused: boolean) => client.setPaused({ flow, paused });
