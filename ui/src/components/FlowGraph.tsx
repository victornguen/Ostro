// The flow as a picture: tasks on plates, work moving along the lines between them. Loaded only where it is shown.
//
// What moves, and why: dashes run into a task that runs, the hatch of a running task drifts, a task that has succeeded
// hands over with one pulse along each line out of it, and a task that changes state has its mark drawn again. The
// motion itself is in `graph.css`; this file only says what has changed since the answer before.
import { Link } from "@tanstack/react-router";
import {
  type Edge as FlowEdge,
  type Node as FlowNode,
  getViewportForBounds,
  Handle,
  type NodeProps,
  Position,
  ReactFlow,
  ReactFlowProvider,
  useReactFlow,
  useStore,
  useStoreApi,
} from "@xyflow/react";
import { type KeyboardEvent, type ReactNode, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import type { Look } from "../api/flow";
import { useSettings } from "../api/settings";
import type { Remark, TaskState } from "../gen/console_pb";
import "../styles/graph.css";
import { GraphFoot, lineClass, viewOf } from "./GraphFoot";
import { type Link as Line, layout, middle, opening, outOfSight, PLATE, type Placed, turned } from "./layout";
import { StateMark } from "./StateMark";
import { HIGHEST, sheetOf } from "./shape";
import { cn } from "./ui/cn";

// A task of a flow, or of a run: then it has a state.
export type GraphTask = { id: string; kind?: string; state?: TaskState; attempt?: number; remark?: Remark };

type Plate = FlowNode<{ task: GraphTask; run?: string; changed: boolean }, "task">;
type Way = FlowEdge<{ path: string; arrow: string; flowing: boolean; pulse: boolean }, "task">;

const GLIDE = 240;
// Longer than any motion that a change starts, shorter than the time between two answers.
const SETTLED = 900;
const ZOOM = { least: 0.1, most: 2, fitted: 1 };
const PADDING = 0.08;
const EASE_OUT = { interpolate: "linear", ease: (t: number) => 1 - (1 - t) ** 3 } as const;

// The looks of a task that has ended; one without a state has not begun, and none of a plain graph has.
const OVER = new Set<Look>(["done", "fail", "end"]);

type Fresh = { changed: string[]; moved: boolean };
const SETTLED_ALREADY: Fresh = { changed: [], moved: false };

// What is new between two answers. Another run is another story and not a change: nothing moves then but the layout.
export function whatChanged(
  before: { run?: string; states: Record<string, string>; shape: string },
  now: { run?: string; states: Record<string, string>; shape: string },
): Fresh {
  const same = before.run === now.run;
  return {
    changed: same
      ? Object.keys(now.states).filter((id) => Object.hasOwn(before.states, id) && before.states[id] !== now.states[id])
      : [],
    moved: before.shape !== now.shape,
  };
}

// Since when an answer counts as seen when it arrived: since the graph appeared, or the tab was last shown again.
function useSeenSince(): number {
  const [since, setSince] = useState(() => (document.hidden ? Infinity : Date.now()));
  useEffect(() => {
    const listener = () => setSince(document.hidden ? Infinity : Date.now());
    document.addEventListener("visibilitychange", listener);
    return () => document.removeEventListener("visibilitychange", listener);
  }, []);
  return since;
}

function useFresh(
  run: string | undefined,
  states: string,
  shape: string,
  answeredAt: number,
  since: number,
  frozen: boolean,
): Fresh {
  const before = useRef({ run, states, shape, answeredAt, seen: false });
  const [fresh, setFresh] = useState(SETTLED_ALREADY);
  // Before the browser paints, so that a mark is never seen drawn and then drawn again.
  useLayoutEffect(() => {
    const was = before.current;
    // An answer kept from before says what was, and one that arrived unseen has nothing to show for it: the next one
    // that is seen to arrive is only what later changes are told from. A run chosen again starts with a kept answer,
    // older than the last one drawn.
    const seen = !frozen && answeredAt > since && (run === was.run || answeredAt >= was.answeredAt);
    before.current = { run, states, shape, answeredAt, seen };
    const read = (it: typeof was) => ({ ...it, states: it.seen && seen ? JSON.parse(it.states) : {} });
    const next = whatChanged(read(was), { ...before.current, states: JSON.parse(states) });
    if (next.changed.length > 0 || next.moved) setFresh(next);
    else if (run !== was.run) setFresh(SETTLED_ALREADY);
  }, [run, states, shape, answeredAt, since, frozen]);
  useEffect(() => {
    if (fresh === SETTLED_ALREADY) return;
    const timer = setTimeout(() => setFresh(SETTLED_ALREADY), SETTLED);
    return () => clearTimeout(timer);
  }, [fresh]);
  return fresh;
}

function TaskPlate({ id, data: { task, run, changed }, positionAbsoluteX, positionAbsoluteY }: NodeProps<Plate>) {
  const store = useStoreApi();
  const { setCenter } = useReactFlow();
  const view = viewOf(task);
  const short = middle(id);
  const shared = {
    className: cn("plate", changed && "is-changed"),
    "data-look": view?.look,
    title: id,
    // The keyboard may reach a plate that was moved out of sight.
    onFocus: () => {
      const { transform, width, height } = store.getState();
      const [x, y, zoom] = transform;
      const left = positionAbsoluteX * zoom + x;
      const top = positionAbsoluteY * zoom + y;
      if (left < 0 || top < 0 || left + PLATE.width * zoom > width || top + PLATE.height * zoom > height)
        void setCenter(positionAbsoluteX + PLATE.width / 2, positionAbsoluteY + PLATE.height / 2, { zoom });
    },
  };
  const inside: ReactNode = (
    <>
      <span className="plate-id">
        {short === id ? (
          id
        ) : (
          <>
            <span aria-hidden="true">{short}</span>
            <span className="sr-only">{id}</span>
          </>
        )}
      </span>{" "}
      <span className="plate-line">
        {view ? <StateMark {...view} /> : task.kind}{" "}
        {task.attempt ? <span className="plate-attempt">attempt {task.attempt}</span> : null}
      </span>
      {view && <i className="plate-band" aria-hidden="true" />}
      <Handle type="target" position={Position.Left} isConnectable={false} />
      <Handle type="source" position={Position.Right} isConnectable={false} />
    </>
  );
  if (run) {
    return (
      <Link to="/runs/$run" params={{ run }} hash={`task-${id}`} draggable={false} {...shared}>
        {inside}
      </Link>
    );
  }
  return (
    // biome-ignore lint/a11y/useSemanticElements: a fieldset would be a form's
    // biome-ignore lint/a11y/noNoninteractiveTabindex: focus brings a plate out of sight into view
    <div role="group" tabIndex={0} aria-label={task.kind ? `${id}, ${task.kind}` : id} {...shared}>
      {inside}
    </div>
  );
}

function TaskEdge({ data }: { data?: Way["data"] }) {
  if (!data) return null;
  return (
    <>
      <path className="way" d={data.path} />
      <path className="way-head" d={data.arrow} />
      {data.flowing && <path className="way-flow" d={data.path} />}
      {data.pulse && <path className="way-pulse" d={data.path} pathLength={100} />}
    </>
  );
}

const nodeTypes = { task: TaskPlate };
const edgeTypes = { task: TaskEdge };
// The same two places as the handles on a plate, for the time before the library has measured those.
const handles: Plate["handles"] = [
  { type: "target", position: Position.Left, x: 0, y: PLATE.height / 2 },
  { type: "source", position: Position.Right, x: PLATE.width, y: PLATE.height / 2 },
];

const PAN: Record<string, [number, number]> = {
  ArrowLeft: [80, 0],
  ArrowRight: [-80, 0],
  ArrowUp: [0, 60],
  ArrowDown: [0, -60],
};

type Props = {
  tasks: GraphTask[];
  edges: Line[];
  // The run whose states the tasks have: each plate then leads to its task on the run's page.
  run?: string;
  // When the answer with these states arrived (`dataUpdatedAt` of its query): only a change between two answers that
  // were seen to arrive is played. Without it every new state is.
  answeredAt?: number;
  // These states are old, or updates are paused: they stand still, as without motion, and the frame says so. What
  // changed until the next answer is not played.
  frozen?: boolean;
  // The sheet is never higher than this.
  most?: number;
  // The task that the page is about: a graph too large to read whole opens on it.
  named?: string;
};

export const FlowGraph = (props: Props) => (
  <ReactFlowProvider>
    <Drawing {...props} />
  </ReactFlowProvider>
);

function Drawing({ tasks, edges, run, answeredAt = Infinity, frozen = false, most = HIGHEST, named }: Props) {
  // Every answer brings new objects; the texts tell whether anything in them is new, so that a page that only asks
  // again neither lays the graph out nor draws it again.
  const shape = JSON.stringify([
    tasks.map(({ id }) => id),
    edges.map(({ from, to, orderOnly }) => ({ from, to, orderOnly })),
  ]);
  const placed = useMemo(() => layout(...(JSON.parse(shape) as [string[], Line[]])), [shape]);
  const states = JSON.stringify(Object.fromEntries(tasks.map((task) => [task.id, viewOf(task)?.word ?? ""])));
  const plates = JSON.stringify(tasks.map(({ id, kind, attempt }) => [id, kind, attempt]));
  const since = useSeenSince();
  const { changed, moved } = useFresh(run, states, shape, answeredAt, since, frozen);

  // biome-ignore lint/correctness/useExhaustiveDependencies: `states` and `plates` stand for `tasks`
  const [nodes, ways] = useMemo(() => {
    const byId = new Map(tasks.map((task) => [task.id, task]));
    const lookAt = (id: string) => viewOf(byId.get(id) ?? { id })?.look;
    const isNew = new Set(changed);
    return [
      placed.nodes.map(
        ({ id, x, y }): Plate => ({
          id,
          type: "task",
          position: { x, y },
          ...PLATE,
          handles,
          // Without this the library takes the pointer from a node that can be neither dragged nor selected.
          style: { pointerEvents: "all" },
          domAttributes: { "aria-roledescription": undefined },
          data: { task: byId.get(id) ?? { id }, run, changed: isNew.has(id) },
        }),
      ),
      placed.edges.map(({ from, to, orderOnly, path, arrow }): Way => {
        const source = lookAt(from);
        const target = lookAt(to);
        const flowing = target === "run";
        return {
          id: JSON.stringify([from, to]),
          type: "task",
          source: from,
          target: to,
          // The table under the graph says the same in words.
          domAttributes: { "aria-hidden": true },
          className: lineClass(orderOnly, source, target),
          data: { path, arrow, flowing, pulse: source === "done" && isNew.has(from) },
        };
      }),
    ];
  }, [placed, states, plates, changed, run]);

  const { setViewport, getViewport, zoomIn, zoomOut } = useReactFlow();
  const { motion } = useSettings();
  const duration = motion === "full" ? GLIDE : 0;
  const width = useStore((store) => store.width);
  const height = useStore((store) => store.height);
  // Reckoned from the layout: the library's own `fitView` goes by the plates it has measured, and leaves out new ones.
  const whole = () => {
    const bounds = { x: 0, y: 0, width: placed.width, height: placed.height };
    return getViewportForBounds(bounds, width, height, ZOOM.least, ZOOM.fitted, PADDING);
  };
  const fitAll = () => void setViewport(whole(), { ...EASE_OUT, duration });

  // Placed when it appears, for another run, when the layout changes and when the sheet's size does; only a new layout
  // is seen to move.
  const fitted = useRef({ placed, until: 0 });
  // biome-ignore lint/correctness/useExhaustiveDependencies: only what needs a new fit, and not the setting for motion
  useEffect(() => {
    if (width === 0 || height === 0) return;
    const now = performance.now();
    if (fitted.current.placed !== placed) fitted.current = { placed, until: now + GLIDE };
    // The sheet takes its new height a moment after the layout changed, still during the glide.
    const over = new Set(tasks.filter((task) => OVER.has(viewOf(task)?.look ?? "end")).map(({ id }) => id));
    const viewport = opening(placed, { width, height }, whole(), (id) => !over.has(id), named);
    void setViewport(viewport, { ...EASE_OUT, duration: now < fitted.current.until ? duration : 0 });
  }, [placed, run, width, height]);

  // ponytail: only what is past the left and right edges is told; "Fit the graph" shows what is past the others.
  const graph = useRef<HTMLDivElement>(null);
  const turn = (side: -1 | 1, tag: Element) => {
    const next = turned(placed, getViewport(), width, side);
    // The last press takes the tag away: a focus that was on it goes to the graph, not back to the page's start.
    if (tag === document.activeElement && outOfSight(placed.nodes, next, width)[side < 0 ? 0 : 1] === 0)
      graph.current?.focus({ preventScroll: true });
    void setViewport(next, { ...EASE_OUT, duration });
  };

  const onKeyDown = (event: KeyboardEvent) => {
    if (event.ctrlKey || event.metaKey || event.altKey) return;
    const step = PAN[event.key];
    if (step) {
      const { x, y, zoom } = getViewport();
      void setViewport({ x: x + step[0], y: y + step[1], zoom });
    } else if (event.key === "+" || event.key === "=") void zoomIn({ duration });
    else if (event.key === "-") void zoomOut({ duration });
    else if (event.key === "0") fitAll();
    else return;
    event.preventDefault();
  };

  return (
    <div className={frozen ? "is-frozen" : "is-live"}>
      {frozen && <p className="graph-old is-warned">Not live</p>}
      <div className="graph-view" style={{ height: sheetOf(placed.height, most) }}>
        <ReactFlow
          ref={graph}
          className={cn("graph", moved && "is-moved", since === Infinity && "is-hidden")}
          aria-label="Graph of the tasks"
          aria-describedby="graph-keys"
          tabIndex={0}
          onKeyDown={onKeyDown}
          nodes={nodes}
          edges={ways}
          nodeTypes={nodeTypes}
          edgeTypes={edgeTypes}
          minZoom={ZOOM.least}
          maxZoom={ZOOM.most}
          nodesDraggable={false}
          nodesConnectable={false}
          nodesFocusable={false}
          edgesFocusable={false}
          elementsSelectable={false}
          disableKeyboardA11y
          deleteKeyCode={null}
          // The wheel goes on scrolling the page.
          zoomOnScroll={false}
          zoomOnDoubleClick={false}
          preventScrolling={false}
          proOptions={{ hideAttribution: true }}
        />
        <Beyond placed={placed} onTurn={turn} />
      </div>
      <GraphFoot
        classes={ways.map((way) => way.className ?? "")}
        tools={{
          onZoomOut: () => void zoomOut({ duration }),
          onZoomIn: () => void zoomIn({ duration }),
          onFit: fitAll,
        }}
      />
    </div>
  );
}

// A tag on each side that has plates out of sight: the graph goes on there.
function Beyond({ placed, onTurn }: { placed: Placed; onTurn: (side: -1 | 1, tag: Element) => void }) {
  // As one text, so that moving the view draws this again only when a number changes.
  const counts = useStore(({ transform: [x, y, zoom], width }) =>
    width === 0 ? "0 0" : outOfSight(placed.nodes, { x, y, zoom }, width).join(" "),
  );
  return counts.split(" ").map((count, index) => {
    const side = index === 0 ? -1 : 1;
    const where = side < 0 ? "left" : "right";
    if (count === "0") return null;
    return (
      <button
        key={where}
        type="button"
        className={`graph-more is-${where}`}
        onClick={(event) => onTurn(side, event.currentTarget)}
      >
        <svg viewBox="0 0 8 10" aria-hidden="true" fill="none" stroke="currentColor" strokeWidth="1.5">
          <path d={side < 0 ? "M6 1L2 5l4 4" : "M2 1l4 4-4 4"} strokeLinecap="round" strokeLinejoin="round" />
        </svg>
        {count} more <span className="sr-only">to the {where}</span>
      </button>
    );
  });
}
