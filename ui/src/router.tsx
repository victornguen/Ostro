import { createRootRoute, createRoute, createRouter } from "@tanstack/react-router";
import type { RunFilter } from "./api/run";
import { PageHead } from "./components/PageHead";
import { Shell } from "./components/Shell";
import { Flow } from "./routes/flow";
import { Flows } from "./routes/flows";
import { Limits } from "./routes/limits";
import { Overview } from "./routes/overview";
import { Pools } from "./routes/pools";
import { Run } from "./routes/run";
import { Runs } from "./routes/runs";

const root = createRootRoute({ component: Shell, notFoundComponent: () => <PageHead title="Not found" /> });
const getParentRoute = () => root;

// The router reads `flow=7` as a number; a filter is text.
function runFilter(search: Record<string, unknown>): RunFilter {
  const text = (value: unknown) => (value === undefined || value === "" ? undefined : String(value));
  return { flow: text(search.flow), state: text(search.state) };
}

export const router = createRouter({
  routeTree: root.addChildren([
    createRoute({ getParentRoute, path: "/", component: Overview }),
    createRoute({ getParentRoute, path: "/flows", component: Flows }),
    createRoute({ getParentRoute, path: "/flows/$flow", component: Flow }),
    createRoute({ getParentRoute, path: "/runs", component: Runs, validateSearch: runFilter }),
    createRoute({ getParentRoute, path: "/runs/$run", component: Run }),
    createRoute({ getParentRoute, path: "/pools", component: Pools }),
    createRoute({ getParentRoute, path: "/limits", component: Limits }),
  ]),
});

declare module "@tanstack/react-router" {
  interface Register {
    router: typeof router;
  }
  interface HistoryState {
    // What the page before has to say on this one, once: it is not part of the address.
    note?: string;
  }
}
