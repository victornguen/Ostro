// Stands in for the gRPC-web transport: a node that answers the generated service from memory.
import { Code, ConnectError, createRouterTransport } from "@connectrpc/connect";
import { Console } from "../gen/console_pb";

export const node = {
  down: false,
  epoch: 2n as bigint | undefined,
  // Every call, as "method argument".
  calls: [] as string[],
};

function head() {
  const now = BigInt(Date.now());
  return { node: "server-1", leader: "server-3", epoch: node.epoch, nowMs: now, asOfMs: now };
}

function hear(call: string) {
  node.calls.push(call);
  if (node.down) throw new ConnectError("connection refused", Code.Unavailable);
}

export function createGrpcWebTransport() {
  return createRouterTransport(({ service }) => {
    service(Console, {
      getOverview() {
        hear("getOverview");
        return { head: head() };
      },
      getFlow({ flow }) {
        hear(`getFlow ${flow}`);
        return { head: head() };
      },
      getRun({ run }) {
        hear(`getRun ${run}`);
        return { head: head() };
      },
      trigger({ flow, key, paramsJson }) {
        hear(`trigger ${flow} ${key} ${paramsJson}`);
        return { run: "4294967297" };
      },
      cancel({ run }) {
        hear(`cancel ${run}`);
        return {};
      },
    });
  });
}
