// Where a flow's tasks and edges are drawn. Only the graph imports this, so that dagre stays out of the first chunk.
import dagre from "@dagrejs/dagre";

// Every plate has one size, so a layout depends on the tasks and edges alone and not on fonts.
export const PLATE = { width: 212, height: 60 };
const GAP = 64;
const ARROW = 7;

export type Link = { from: string; to: string; orderOnly: boolean };
type Point = { x: number; y: number };
type Viewport = Point & { zoom: number };
export type Placed = {
  // In reading order: from left to right, then from top to bottom. `x` and `y` are a plate's top left corner.
  nodes: ({ id: string } & Point)[];
  edges: (Link & { path: string; arrow: string })[];
  width: number;
  height: number;
};

export function layout(ids: string[], links: Link[]): Placed {
  const graph = new dagre.graphlib.Graph();
  graph.setGraph({ rankdir: "LR", nodesep: 26, edgesep: 18, ranksep: GAP });
  for (const id of ids) graph.setNode(id, { ...PLATE });
  // One line between two tasks: where a value passes, that there is an order says nothing more.
  const lines = new Map<string, Link>();
  for (const { from, to, orderOnly } of links) {
    if (!graph.hasNode(from) || !graph.hasNode(to)) continue;
    const key = JSON.stringify([from, to]);
    lines.set(key, { from, to, orderOnly: orderOnly && (lines.get(key)?.orderOnly ?? true) });
  }
  for (const { from, to } of lines.values()) graph.setEdge(from, to, {});
  dagre.layout(graph);

  const centre = (id: string): Point => {
    const { x, y } = graph.node(id);
    return { x: Math.round(x), y: Math.round(y) };
  };
  const columns = new Set(ids.map((id) => centre(id).x));
  const nodes = ids.map((id) => {
    const { x, y } = centre(id);
    return { id, x: x - PLATE.width / 2, y: y - PLATE.height / 2 };
  });
  nodes.sort((a, b) => a.x - b.x || a.y - b.y);
  const edges = [...lines.values()].map((line) => {
    // dagre bends an edge in every column it passes, between the plates there. Level across the column, it changes
    // height only in the gaps, so it never runs under a plate.
    const bends = graph
      .edge(line.from, line.to)
      .points.map(({ x, y }) => ({ x: Math.round(x), y: Math.round(y) }))
      .slice(1, -1)
      .filter(({ x }) => columns.has(x));
    return { ...line, ...drawn(centre(line.from), bends, centre(line.to)) };
  });
  const { width = 0, height = 0 } = graph.graph();
  return { nodes, edges, width: Math.max(width, 0), height: Math.max(height, 0) };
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

// Where the drawing opens: whole if it can be read whole, else at the first task that `isOpen` picks, or at the roots.
export function opening(
  { nodes, width, height }: Placed,
  sheet: { width: number; height: number },
  whole: Viewport,
  isOpen: (id: string) => boolean,
): Viewport {
  if (whole.zoom >= READABLE) return whole;
  const target = nodes.find(({ id }) => isOpen(id));
  const roots = nodes.filter(({ x }) => x === nodes[0].x);
  const first = target ?? { x: 0, y: (roots[0].y + roots[roots.length - 1].y) / 2 };
  // As near to the wanted place as leaves no empty strip beside the drawing; in the middle if there is room for all.
  const along = (size: number, room: number, wanted: number) => {
    const spare = room - size * READABLE;
    return spare >= 2 * MARGIN ? spare / 2 : Math.min(MARGIN, Math.max(spare - MARGIN, wanted));
  };
  return {
    // With the gap before the plate, where the lines into it are seen.
    x: along(width, sheet.width, (GAP / 2 - first.x) * READABLE),
    y: along(height, sheet.height, sheet.height / 2 - (first.y + PLATE.height / 2) * READABLE),
    zoom: READABLE,
  };
}

const MOST = 26;

// A long id cut in the middle: ids of one flow often begin alike and end alike.
export function middle(id: string): string {
  if (id.length <= MOST) return id;
  const half = (MOST - 1) / 2;
  return `${id.slice(0, Math.ceil(half))}…${id.slice(-Math.floor(half))}`;
}
