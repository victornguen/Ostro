// The console's calls, and how often its pages ask again.
import type { MessageInitShape } from "@bufbuild/protobuf";
import { createClient } from "@connectrpc/connect";
import { createGrpcWebTransport } from "@connectrpc/connect-web";
import { QueryClient, queryOptions } from "@tanstack/react-query";
import { Console, type Head, type TriggerRequestSchema } from "../gen/console_pb";
import { noteHead } from "./clock";
import { settings, subscribe } from "./settings";

// A request that never answers would hold back every later one of its kind.
const client = createClient(Console, createGrpcWebTransport({ baseUrl: location.origin, defaultTimeoutMs: 10_000 }));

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

// The interval stops by itself while the tab is hidden, and a failed request leaves the last answer in place.
const polled = {
  refetchInterval: () => settings().updates || (false as const),
  refetchOnWindowFocus: () => settings().updates !== 0,
  refetchOnReconnect: () => settings().updates !== 0,
};

async function heard<T extends { head?: Head }>(answer: Promise<T>): Promise<T> {
  const page = await answer;
  noteHead(page.head);
  return page;
}

export const overviewQuery = () =>
  queryOptions({
    ...polled,
    queryKey: ["overview"],
    queryFn: ({ signal }) => heard(client.getOverview({}, { signal })),
  });

export const flowQuery = (flow: string) =>
  queryOptions({
    ...polled,
    queryKey: ["flow", flow],
    queryFn: ({ signal }) => heard(client.getFlow({ flow }, { signal })),
  });

export const runQuery = (run: string) =>
  queryOptions({
    ...polled,
    queryKey: ["run", run],
    queryFn: ({ signal }) => heard(client.getRun({ run }, { signal })),
  });

export const trigger = (request: MessageInitShape<typeof TriggerRequestSchema>) => client.trigger(request);

export const cancel = (run: string) => client.cancel({ run });
