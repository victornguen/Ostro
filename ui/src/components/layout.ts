// Where a flow's tasks and edges are drawn. Only the graph imports this, so that dagre stays out of the first chunk.
import dagre from "@dagrejs/dagre";
import { type Drawn, EDGESEP, LINE_ROOM, type Link, lines, middle, NODESEP, PARAMETERS, PLATE } from "./shape";

const GAP = 64;
const ARROW = 7;

export { type Link, middle, PLATE };

type Point = { x: number; y: number };
type Viewport = Point & { zoom: number };
export type Placed = {
  // In reading order: from left to right, then from top to bottom. `x` and `y` are a plate's top left corner.
  nodes: ({ id: string; height: number } & Point)[];
  edges: (Link & { path: string; arrow: string })[];
  width: number;
  height: number;
};

export function layout({ ids: plates, heights, links }: Drawn): Placed {
  // The parameters are kept from dagre: each column that a line passes would cost it time, and the drawing height.
  const params = plates[0] === PARAMETERS ? heights[0] : 0;
  const ids = plates.filter((id) => id !== PARAMETERS);
  const graph = new dagre.graphlib.Graph();
  graph.setGraph({ rankdir: "LR", nodesep: NODESEP, edgesep: EDGESEP, ranksep: GAP });
  for (const [index, id] of plates.entries())
    if (id !== PARAMETERS) graph.setNode(id, { width: PLATE.width, height: heights[index] });
  const single = lines(ids, links);
  for (const { from, to } of single) graph.setEdge(from, to, {});
  dagre.layout(graph);

  const centre = (id: string): Point => {
    const { x, y } = graph.node(id);
    return { x: Math.round(x), y: Math.round(y) };
  };
  const columns = new Set(ids.map((id) => centre(id).x));
  const nodes = ids.map((id) => {
    const { x, y } = centre(id);
    const { height } = graph.node(id);
    return { id, height, x: x - PLATE.width / 2, y: y - height / 2 };
  });
  nodes.sort((a, b) => a.x - b.x || a.y - b.y);
  // dagre bends an edge in every column it passes, between the plates there. Level across the column, it changes
  // height only in the gaps, so it never runs under a plate.
  const bent = single.map((line) => {
    const points = graph.edge(line.from, line.to).points.map(({ x, y }) => ({ x: Math.round(x), y: Math.round(y) }));
    return { line, bends: points.slice(1, -1).filter(({ x }) => columns.has(x)) };
  });
  // dagre's size counts the plates alone: a line that passes them can go lower than the last, or higher than the first.
  const levels = bent.flatMap(({ bends }) => bends.map(({ y }) => y));
  const { width = 0, height = 0 } = graph.graph();
  const top = Math.min(0, ...levels.map((y) => y - LINE_ROOM));
  const bottom = Math.max(0, height, ...levels.map((y) => y + LINE_ROOM));
  const tasks = bottom - top;
  const total = Math.max(tasks, params);
  // Where the parameters have their plate, the tasks begin one column later, and in the middle if it is the higher.
  const moved = ({ x, y }: Point) => ({ x: params ? x + PLATE.width + GAP : x, y: y - top + (total - tasks) / 2 });
  const set = nodes.map((node) => ({ ...node, ...moved(node) }));
  const edges = bent.map(({ line, bends }) => ({
    ...line,
    ...drawn(moved(centre(line.from)), bends.map(moved), moved(centre(line.to))),
  }));
  const size = { width: params ? width + PLATE.width + GAP : Math.max(width, 0), height: total };
  if (!params) return { nodes: set, edges, ...size };

  // Before the middle of the first column, as far as the drawing has room there. A task that waits for nothing can stand
  // later, just before the one that waits for it: a line to it would lie under other plates.
  const first = set.filter(({ x }) => x === set[0].x);
  const end = first[first.length - 1];
  const middle = (first[0].y + end.y + end.height) / 2;
  const at = { x: PLATE.width / 2, y: Math.min(total - params / 2, Math.max(params / 2, middle)) };
  const readers = new Set(links.filter(({ from }) => from === PARAMETERS).map(({ to }) => to));
  for (const { id, x, y, height } of first)
    if (readers.has(id))
      edges.push({
        ...{ from: PARAMETERS, to: id, orderOnly: false },
        ...drawn(at, [], { x: x + PLATE.width / 2, y: y + height / 2 }),
      });
  return { nodes: [{ id: PARAMETERS, height: params, x: 0, y: at.y - params / 2 }, ...set], edges, ...size };
}

function drawn(from: Point, bends: Point[], to: Point) {
  const half = PLATE.width / 2;
  let at = { x: from.x + half, y: from.y };
  let path = `M${at.x} ${at.y}`;
  const go = (next: Point) => {
    const middle = (at.x + next.x) / 2;
    path += ` C${middle} ${at.y} ${middle} ${next.y} ${next.x} ${next.y}`;
    at = next;
  };
  for (const { x, y } of bends) {
    go({ x: x - half, y });
    at = { x: x + half, y };
    path += ` L${at.x} ${at.y}`;
  }
  const end = to.x - half;
  // The line stops at the arrow, so that its head is not drawn over.
  go({ x: end - ARROW, y: to.y });
  return { path, arrow: `M${end - ARROW} ${to.y - 4} L${end} ${to.y} L${end - ARROW} ${to.y + 4}` };
}

// The least zoom at which a plate is read without effort: its name is then 13.5 px, 90% of the page's text.
const READABLE = 0.9;
const MARGIN = 14;
// Before the plate that the view opens on: its lines in, and the tag on the sheet's edge that counts what is past it.
const LEAD = 92;

// Where the drawing opens: whole if it can be read whole, else at the `named` task, else at the first one that `isOpen`
// picks, or at the roots.
export function opening(
  { nodes, width, height }: Placed,
  sheet: { width: number; height: number },
  whole: Viewport,
  isOpen: (id: string) => boolean,
  named?: string,
): Viewport {
  if (whole.zoom >= READABLE) return whole;
  const target = nodes.find(({ id }) => id === named) ?? nodes.find(({ id }) => isOpen(id));
  const roots = nodes.filter(({ x }) => x === nodes[0].x);
  const last = roots[roots.length - 1];
  const first = target ?? { x: 0, y: (roots[0].y + last.y + last.height) / 2, height: 0 };
  // As near to the wanted place as leaves no empty strip beside the drawing; in the middle if there is room for all.
  const along = (size: number, room: number, wanted: number) => {
    const spare = room - size * READABLE;
    return spare >= 2 * MARGIN ? spare / 2 : Math.min(MARGIN, Math.max(spare - MARGIN, wanted));
  };
  return {
    x: along(width, sheet.width, LEAD - first.x * READABLE),
    y: along(height, sheet.height, sheet.height / 2 - (first.y + first.height / 2) * READABLE),
    zoom: READABLE,
  };
}

// How many plates are out of sight at the left and at the right: those of which more is past the sheet's edge than not.
export function outOfSight(nodes: { x: number }[], { x, zoom }: Viewport, width: number): [number, number] {
  const middles = nodes.map((node) => (node.x + PLATE.width / 2) * zoom + x);
  return [middles.filter((middle) => middle < 0).length, middles.filter((middle) => middle > width).length];
}

// The view moved one screen to the left (-1) or the right (1), and no further than the drawing's edge.
export function turned(drawing: { width: number }, view: Viewport, width: number, side: -1 | 1): Viewport {
  const x =
    side < 0 ? Math.min(MARGIN, view.x + width) : Math.max(width - drawing.width * view.zoom - MARGIN, view.x - width);
  return { ...view, x };
}
