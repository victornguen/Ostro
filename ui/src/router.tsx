import { createRootRoute, createRoute, createRouter, parseSearchWith, redirect } from "@tanstack/react-router";
import { SIGN_IN } from "./api/me";
import { isRunId, type RunFilter } from "./api/run";
import { PageHead } from "./components/PageHead";
import { Shell } from "./components/Shell";
import { Unknown } from "./components/Unanswered";
import { Flow } from "./routes/flow";
import { Flows } from "./routes/flows";
import { Limits } from "./routes/limits";
import { Overview } from "./routes/overview";
import { Pools } from "./routes/pools";
import { Run } from "./routes/run";
import { Runs } from "./routes/runs";
import { SignIn } from "./routes/signin";

const NotFound = () => (
  <>
    <PageHead title="Not found" />
    <Unknown>There is no page at this address.</Unknown>
  </>
);
const root = createRootRoute({ component: Shell, notFoundComponent: NotFound });
const getParentRoute = () => root;

// The router reads `flow=7` as a number; a filter is text.
const text = (value: unknown) => (value === undefined || value === "" ? undefined : String(value));
function runFilter(search: Record<string, unknown>): RunFilter {
  return { flow: text(search.flow), state: text(search.state), key: text(search.key) };
}

// The task whose sheet is open.
const openTask = ({ task }: Record<string, unknown>): { task?: string } => ({ task: text(task) });

export const router = createRouter({
  // Sixteen digits and more would be read as a number and lose some: a key of them stays text.
  parseSearch: parseSearchWith((text) => (/^\d{16,}$/.test(text) ? text : JSON.parse(text))),
  routeTree: root.addChildren([
    createRoute({ getParentRoute, path: "/", component: Overview }),
    createRoute({ getParentRoute, path: "/flows", component: Flows }),
    createRoute({ getParentRoute, path: "/flows/$flow", component: Flow, validateSearch: openTask }),
    createRoute({ getParentRoute, path: "/runs", component: Runs, validateSearch: runFilter }),
    createRoute({
      getParentRoute,
      path: "/runs/$run",
      component: Run,
      validateSearch: openTask,
      // One run has one address: `/runs/007` is that of run 7.
      beforeLoad: ({ params, location }) => {
        const run = isRunId(params.run) ? String(BigInt(params.run)) : params.run;
        if (run !== params.run)
          throw redirect({ to: "/runs/$run", params: { run }, search: true, hash: location.hash, replace: true });
      },
    }),
    createRoute({ getParentRoute, path: "/pools", component: Pools }),
    createRoute({ getParentRoute, path: "/limits", component: Limits }),
    createRoute({
      getParentRoute,
      path: SIGN_IN,
      component: SignIn,
      // The page to come back to.
      validateSearch: ({ next }: Record<string, unknown>): { next?: string } => ({ next: text(next) }),
    }),
  ]),
});

declare module "@tanstack/react-router" {
  interface Register {
    router: typeof router;
  }
  interface HistoryState {
    // The page before triggered this run, or its key had it already. Not part of the address, and gone once read.
    triggered?: "new" | "existed";
    // A task's sheet is open, and so many steps back the page is without one.
    sheet?: number;
  }
}
