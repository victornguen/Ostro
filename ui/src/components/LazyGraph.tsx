// The graph on its sheet, for the pages: only those that draw one pay for its library.
import { CatchBoundary } from "@tanstack/react-router";
import { type ComponentProps, lazy, Suspense } from "react";
import type { FlowGraph as Graph } from "./FlowGraph";
import { GraphFoot, lineClass, viewOf } from "./GraphFoot";
import { HIGHEST, lines, sheetHeight, toDraw } from "./shape";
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

// Until the library is here: the sheet at the height the graph will have, as far as that is known without its layout, so
// that what is below mostly stays where it is. The foot is there unseen, only for its height: its lines have their looks
// in the graph's styles, which come with it.
function Waiting({ tasks, edges, params, most = HIGHEST }: ComponentProps<typeof Graph>) {
  const drawn = toDraw(tasks, edges, params);
  const looks = new Map(tasks.map((task) => [task.id, viewOf(task)?.look]));
  const classes = lines(drawn.ids, drawn.links).map((line) =>
    lineClass(line, looks.get(line.from), looks.get(line.to)),
  );
  return (
    <div>
      <p className="empty" style={{ height: sheetHeight(drawn, most) }}>
        Drawing the graph.
      </p>
      <div className="invisible">
        <GraphFoot classes={classes} />
      </div>
    </div>
  );
}

export const LazyGraph = (graph: ComponentProps<typeof Graph>) => (
  <div className="sheet">
    <CatchBoundary getResetKey={() => "graph"} errorComponent={NotLoaded}>
      <Suspense fallback={<Waiting {...graph} />}>
        <FlowGraph {...graph} />
      </Suspense>
    </CatchBoundary>
  </div>
);
