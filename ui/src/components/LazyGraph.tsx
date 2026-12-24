// The graph on its sheet, for the pages: only those that draw one pay for its library.
import { CatchBoundary } from "@tanstack/react-router";
import { type ComponentProps, lazy, Suspense } from "react";
import type { FlowGraph as Graph } from "./FlowGraph";
import { Button } from "./ui/button";

const FlowGraph = lazy(() => import("./FlowGraph").then((module) => ({ default: module.FlowGraph })));

// After an upgrade of the servers the library's file has another name, which only a new page knows.
const NotLoaded = () => (
  <div className="empty">
    <p>The graph could not be loaded. Reload the page.</p>
    <Button className="mt-3" onClick={() => location.reload()}>
      Reload the page
    </Button>
  </div>
);

export const LazyGraph = (graph: ComponentProps<typeof Graph>) => (
  <div className="sheet">
    <CatchBoundary getResetKey={() => "graph"} errorComponent={NotLoaded}>
      <Suspense fallback={<p className="empty graph-wait">Drawing the graph.</p>}>
        <FlowGraph {...graph} />
      </Suspense>
    </CatchBoundary>
  </div>
);
