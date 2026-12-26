// The flow as a picture: tasks on plates, work moving along the lines between them. Loaded only where it is shown.
//
// What moves, and why: dashes run into a task that runs, a task that has succeeded hands over with one pulse along each
// line out of it, and a task that changes state has its mark drawn again. The motion itself is in `graph.css`; this
// file only says what has changed since the answer before.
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
import { type KeyboardEvent, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import { OVER } from "../api/flow";
import { useSettings } from "../api/settings";
import type { Logic } from "../api/task";
import type { Remark, TaskState } from "../gen/console_pb";
import "../styles/graph.css";
import { GraphFoot, lineClass, viewOf } from "./GraphFoot";
import { type Link as Line, layout, middle, opening, outOfSight, PLATE, type Placed, turned } from "./layout";
import { StateMark } from "./StateMark";
import { type Drawn, HIGHEST, listed, PARAMETERS, type PlateParam, sheetDrawn, toDraw } from "./shape";
import { TaskLink } from "./TaskLink";
import { cn } from "./ui/cn";

// A task of a flow, or of a run: then it has a state. `logic`: the plate also says what goes in and comes out.
export type GraphTask = {
  id: string;
  kind?: string;
  state?: TaskState;
  attempt?: number;
  remark?: Remark;
  logic?: Logic;
};

type Plate = FlowNode<{ task: GraphTask; leadsTo?: string; changed: boolean }, "task">;
type ParamsPlate = FlowNode<{ params: PlateParam[] }, "params">;
type Way = FlowEdge<{ path: string; arrow: string; flowing: boolean; pulse: boolean }, "task">;

const GLIDE = 240;
// Longer than any motion that a change starts, shorter than the time between two answers.
const SETTLED = 900;
const ZOOM = { least: 0.1, most: 2, fitted: 1 };
const PADDING = 0.08;
const EASE_OUT = { interpolate: "linear", ease: (t: number) => 1 - (1 - t) ** 3 } as const;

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

// The keyboard may reach a plate that was moved out of sight.
function useBroughtIntoView({ positionAbsoluteX: left, positionAbsoluteY: top, height = PLATE.height }: NodeProps) {
  const store = useStoreApi();
  const { setCenter } = useReactFlow();
  return () => {
    const { transform, width, height: sheet } = store.getState();
    const [x, y, zoom] = transform;
    const at = { left: left * zoom + x, top: top * zoom + y };
    if (at.left < 0 || at.top < 0 || at.left + PLATE.width * zoom > width || at.top + height * zoom > sheet)
      void setCenter(left + PLATE.width / 2, top + height / 2, { zoom });
  };
}

// A row of a plate: a name at its left and what is said of it at its right, both cut where they do not fit.
const PlateRow = ({ name, words }: { name: string; words: string }) => (
  <span className="plate-row" title={`${name} ${words}`}>
    <span>{name}</span> <span>{words}</span>
  </span>
);

const Handles = () => (
  <>
    <Handle type="target" position={Position.Left} isConnectable={false} />
    <Handle type="source" position={Position.Right} isConnectable={false} />
  </>
);

function TaskPlate(node: NodeProps<Plate>) {
  const {
    id,
    data: { task, leadsTo, changed },
  } = node;
  const { logic } = task;
  const view = viewOf(task);
  const short = middle(id);
  return (
    <TaskLink
      task={id}
      run={leadsTo}
      draggable={false}
      className={cn("plate", logic && "has-logic", changed && "is-changed")}
      data-look={view?.look}
      title={id}
      onFocus={useBroughtIntoView(node)}
    >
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
      {logic && (
        <>
          {logic.inputs.length > 0 && (
            <span className="plate-part">
              {logic.inputs.map(({ name, source }) => (
                <PlateRow key={name} name={name} words={source} />
              ))}
              {logic.more > 0 && (
                <span className="plate-row is-more" title={`${logic.more} more ${logic.moreFrom}`.trim()}>
                  <span>{logic.more} more</span>
                  {logic.moreFrom && <span> {logic.moreFrom}</span>}
                </span>
              )}
            </span>
          )}{" "}
          <span className="plate-part is-returned">
            <PlateRow name="returns" words={logic.returns} />
          </span>
        </>
      )}
      <Handles />
    </TaskLink>
  );
}

// The flow's parameters, before the tasks. It leads nowhere: the page lists them with their defaults.
function ParametersPlate(node: NodeProps<ParamsPlate>) {
  const { shown, more } = listed(node.data.params);
  return (
    // biome-ignore lint/a11y/useSemanticElements: a fieldset would be a form's
    <div
      className="plate is-params"
      role="group"
      aria-label="Parameters"
      // biome-ignore lint/a11y/noNoninteractiveTabindex: focus brings a plate out of sight into view
      tabIndex={0}
      onFocus={useBroughtIntoView(node)}
    >
      <span className="plate-id">Parameters</span>
      <span className="plate-part">
        {shown.map(({ name, words }) => (
          <PlateRow key={name} name={name} words={words} />
        ))}
        {more > 0 && <span className="plate-row">{more} more</span>}
      </span>
      <Handles />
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

const nodeTypes = { task: TaskPlate, params: ParametersPlate };
const edgeTypes = { task: TaskEdge };
// The same two places as the handles on a plate, for the time before the library has measured those.
const handles = (height: number): Plate["handles"] => [
  { type: "target", position: Position.Left, x: 0, y: height / 2 },
  { type: "source", position: Position.Right, x: PLATE.width, y: height / 2 },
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
  // The flow's parameters, on a plate of their own.
  params?: PlateParam[];
  // The run whose states the tasks have.
  run?: string;
  // A plate opens its task's sheet on the page that the graph is on, or on this run's page.
  leadsTo?: string;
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

function Drawing({
  tasks,
  edges,
  params,
  run,
  leadsTo,
  answeredAt = Infinity,
  frozen = false,
  most = HIGHEST,
  named,
}: Props) {
  // Every answer brings new objects; the texts tell whether anything in them is new, so that a page that only asks
  // again neither lays the graph out nor draws it again.
  const shape = JSON.stringify(
    toDraw(
      tasks,
      edges.map(({ from, to, orderOnly }) => ({ from, to, orderOnly })),
      params,
    ),
  );
  const [placed, sheet] = useMemo(() => {
    const drawn = JSON.parse(shape) as Drawn;
    const placed = layout(drawn);
    return [placed, sheetDrawn(drawn, placed.height, most)] as const;
  }, [shape, most]);
  const states = JSON.stringify(Object.fromEntries(tasks.map((task) => [task.id, viewOf(task)?.word ?? ""])));
  const plates = JSON.stringify([params, tasks.map(({ id, kind, attempt, logic }) => [id, kind, attempt, logic])]);
  const since = useSeenSince();
  const { changed, moved } = useFresh(run, states, shape, answeredAt, since, frozen);

  // biome-ignore lint/correctness/useExhaustiveDependencies: `states` and `plates` stand for `tasks` and `params`
  const [nodes, ways] = useMemo(() => {
    const byId = new Map(tasks.map((task) => [task.id, task]));
    const lookAt = (id: string) => viewOf(byId.get(id) ?? { id })?.look;
    const isNew = new Set(changed);
    return [
      placed.nodes.map(({ id, x, y, height }): Plate | ParamsPlate => {
        const node = {
          id,
          position: { x, y },
          width: PLATE.width,
          height,
          handles: handles(height),
          // Without this the library takes the pointer from a node that can be neither dragged nor selected.
          style: { pointerEvents: "all" as const },
          domAttributes: { "aria-roledescription": undefined },
        };
        if (id === PARAMETERS) return { ...node, type: "params", data: { params: params ?? [] } };
        return { ...node, type: "task", data: { task: byId.get(id) ?? { id }, leadsTo, changed: isNew.has(id) } };
      }),
      placed.edges.map(({ from, to, orderOnly, path, arrow }): Way => {
        const source = lookAt(from);
        const target = lookAt(to);
        const flowing = target === "run" && from !== PARAMETERS;
        return {
          id: JSON.stringify([from, to]),
          type: "task",
          source: from,
          target: to,
          // The table under the graph says the same in words.
          domAttributes: { "aria-hidden": true },
          className: lineClass({ from, to, orderOnly }, source, target),
          data: { path, arrow, flowing, pulse: source === "done" && isNew.has(from) },
        };
      }),
    ];
  }, [placed, states, plates, changed, leadsTo]);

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
    // A task without a state has not begun, and none of a plain graph has.
    const open = new Set(tasks.filter((task) => !OVER.has(viewOf(task)?.look ?? "end")).map(({ id }) => id));
    const viewport = opening(placed, { width, height }, whole(), (id) => open.has(id), named);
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
      <div className="graph-view" style={{ height: sheet }}>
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
