// The console's calls, and how often its pages ask again.
import type { MessageInitShape } from "@bufbuild/protobuf";
import { Code, ConnectError, createClient, type Interceptor } from "@connectrpc/connect";
import { createGrpcWebTransport } from "@connectrpc/connect-web";
import { QueryClient, queryOptions } from "@tanstack/react-query";
import { Console, type Head, type TriggerRequestSchema } from "../gen/console_pb";
import { noteAnswer, noteFailure, pace } from "./clock";
import { settings, subscribe } from "./settings";

// With these a server says no: it is there, and has answered.
const REFUSALS = new Set([Code.NotFound, Code.InvalidArgument, Code.FailedPrecondition, Code.AlreadyExists]);
export const isRefusal = (error: unknown) => REFUSALS.has(ConnectError.from(error).code);

// What a server itself said was wrong. An error of the browser's own, or of something between, has no `grpc-status`.
export function serverWords(error: unknown): string | undefined {
  const { metadata, rawMessage } = ConnectError.from(error);
  return metadata.has("grpc-status") ? rawMessage || undefined : undefined;
}

// Those that change something. Whether they succeed says nothing of the pages.
const CHANGES: readonly unknown[] = [Console.method.trigger, Console.method.cancel];

// Every call passes here, so what the console says of the servers has one source.
const observe: Interceptor = (next) => async (request) => {
  try {
    const response = await next(request);
    noteAnswer((response.message as { head?: Head }).head);
    return response;
  } catch (error) {
    // Neither does a change that a server could not make and said why: the dialog has its words.
    const spoken = CHANGES.includes(request.method) && serverWords(error) !== undefined;
    if (isRefusal(error) || spoken) noteAnswer();
    // A call the console gave up itself says nothing of the server. The signal tells it from a deadline that passed.
    else if (request.signal.reason?.name !== "AbortError") noteFailure(serverWords(error));
    throw error;
  }
};

const client = createClient(
  Console,
  createGrpcWebTransport({
    baseUrl: location.origin,
    interceptors: [observe],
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

export const runQuery = (run: string) =>
  queryOptions({
    ...polled,
    queryKey: ["run", run],
    queryFn: ({ signal }) => client.getRun({ run }, { signal }),
  });

export const trigger = (request: MessageInitShape<typeof TriggerRequestSchema>) => client.trigger(request);

export const cancel = (run: string) => client.cancel({ run });
