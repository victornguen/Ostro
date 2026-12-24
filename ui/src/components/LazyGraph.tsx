// The graph on its sheet, for the pages: only those that draw one pay for its library.
import { CatchBoundary } from "@tanstack/react-router";
import { type ComponentProps, lazy, Suspense } from "react";
import type { FlowGraph as Graph } from "./FlowGraph";

const FlowGraph = lazy(() => import("./FlowGraph").then((module) => ({ default: module.FlowGraph })));

// `failed` is said when the library does not load.
export const LazyGraph = ({ failed, ...graph }: { failed: string } & ComponentProps<typeof Graph>) => (
  <div className="sheet">
    <CatchBoundary getResetKey={() => "graph"} errorComponent={() => <p className="empty">{failed}</p>}>
      <Suspense fallback={<p className="empty graph-wait">Drawing the graph.</p>}>
        <FlowGraph {...graph} />
      </Suspense>
    </CatchBoundary>
  </div>
);
