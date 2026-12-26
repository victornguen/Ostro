// The foot of a graph: what its lines mean, how it is moved, and its buttons. It is in the first chunk, so that the
// placeholder can take its height and nothing moves when the graph's code arrives.
import { type Look, taskState } from "../api/flow";
import type { GraphTask } from "./FlowGraph";
import { type Link, PARAMETERS } from "./shape";
import { Button } from "./ui/button";
import { cn } from "./ui/cn";

// How a task stands, as it is drawn; none where the graph is of no run.
export const viewOf = ({ state, remark }: GraphTask) =>
  state === undefined ? undefined : taskState({ state, remark });

// How a line looks by the task it leaves: that one has handed over, or never will. Otherwise it is plain.
const WAY_FROM: Partial<Record<Look, string>> = { done: "is-passed", fail: "is-quiet", end: "is-quiet" };

// A line from the parameters says so, whatever the task that reads them does: no work flows along it.
export const lineClass = ({ from: source, orderOnly }: Link, from?: Look, to?: Look) =>
  source === PARAMETERS
    ? "is-param"
    : cn(orderOnly && "is-order", to === "run" ? "is-flowing" : from && WAY_FROM[from]);

type Tools = { onZoomOut: () => void; onZoomIn: () => void; onFit: () => void };

// `classes` are those of the drawn lines: the legend says no others. Without `tools` the buttons wait for the graph.
export function GraphFoot({ classes, tools }: { classes: string[]; tools?: Tools }) {
  const lines = classes.map((each) => each.split(" "));
  const drawn = (kind: string) => lines.some((each) => each.includes(kind));
  return (
    <div className="graph-foot">
      <div className="graph-legend">
        {drawn("is-param") && <Key words="Gives a parameter" className="is-param" />}
        {lines.some((each) => !each.includes("is-order") && !each.includes("is-param")) && (
          <Key words="Passes a value" />
        )}
        {drawn("is-order") && <Key words="Order only" className="is-order" />}
        {drawn("is-flowing") && <Key words="Work flows into a running task" className="is-flowing" />}
        {drawn("is-passed") && <Key words="From a task that succeeded" className="is-passed" />}
        {drawn("is-quiet") && <Key words="From a task that ended without success" className="is-quiet" />}
      </div>
      {/* A finger has no keys: which of the two is shown is the pointer's to say. */}
      <p id="graph-keys">
        <span className="by-keys">Arrows move, + and - zoom, 0 fits.</span>
        <span className="by-touch">Drag to move.</span>
      </p>
      <div className="graph-tools">
        <Tool name="Zoom out" path="M3 7h8" onClick={tools?.onZoomOut} />
        <Tool name="Zoom in" path="M3 7h8M7 3v8" onClick={tools?.onZoomIn} />
        <Tool name="Fit the graph" path="M2 5V2h3M9 2h3v3M12 9v3H9M5 12H2V9" onClick={tools?.onFit} />
      </div>
    </div>
  );
}

const Key = ({ words, className }: { words: string; className?: string }) => (
  <span>
    <svg viewBox="0 0 34 10" aria-hidden="true" className={className}>
      <path className="way" d="M0 5h26" />
      <path className="way-head" d="M26 1l7 4-7 4" />
      {className === "is-flowing" && <path className="way-flow" d="M0 5h26" />}
    </svg>
    {words}
  </span>
);

const Tool = ({ name, path, onClick }: { name: string; path: string; onClick?: () => void }) => (
  <Button className="size-8 px-0" aria-label={name} title={name} disabled={!onClick} onClick={onClick}>
    <svg viewBox="0 0 14 14" aria-hidden="true" fill="none" stroke="currentColor" strokeWidth="1.5">
      <path d={path} strokeLinecap="round" strokeLinejoin="round" />
    </svg>
  </Button>
);
