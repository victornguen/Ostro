// What of a graph's shape is known without the library that lays it out. It is in the first chunk, so that the sheet has
// its height, and its foot the right words, before the graph's code arrives.
import type { Logic } from "../api/task";

// A plate's size follows from what is on it, so a layout depends on the tasks and edges alone and not on fonts. `height`
// is that of a task's name and the line under it.
export const PLATE = { width: 212, height: 60 };
// A part of a plate under that: its rows, and a line and room around them. As the graph's styles have it.
const ROW = 18;
const part = (rows: number) => (rows > 0 ? 13 + ROW * rows : 0);
// The heading of the plate of parameters, and the most that it lists: with these it is no higher than a task's plate can
// be. The page has them all.
const PARAMS_HEAD = 36;
const LISTED = 6;

// The parameters have a plate of their own before those of the tasks. No task can have this for its id.
export const PARAMETERS = "\0parameters";
export type PlateParam = { name: string; words: string };
export const listed = (params: PlateParam[]) => ({
  shown: params.slice(0, LISTED),
  more: Math.max(0, params.length - LISTED),
});

// What is drawn: each plate with its height, and the lines, those from the parameters among them. Only to tasks of
// the first column: any other line would pass tasks on its way, and each task says itself which parameters it reads.
export type Drawn = { ids: string[]; heights: number[]; links: Link[] };
export function toDraw(tasks: { id: string; logic?: Logic }[], links: Link[], params: PlateParam[] = []): Drawn {
  const height = (logic?: Logic) =>
    PLATE.height + (logic ? part(logic.inputs.length + (logic.more > 0 ? 1 : 0)) + part(1) : 0);
  const of = { ids: tasks.map(({ id }) => id), heights: tasks.map(({ logic }) => height(logic)), links };
  if (params.length === 0) return of;
  const at = columnsOf(of.ids, links);
  const readers = tasks.filter(({ id, logic }) => logic?.readsParams && at(id) === 0);
  return {
    ids: [PARAMETERS, ...of.ids],
    heights: [PARAMS_HEAD + part(Math.min(params.length, LISTED + 1)), ...of.heights],
    links: [...readers.map(({ id }) => ({ from: PARAMETERS, to: id, orderOnly: false })), ...links],
  };
}

// Between two plates of one column.
export const NODESEP = 26;
// Between two lines that pass a column.
export const EDGESEP = 18;
// Past the outermost line, so that none lies on the drawing's edge.
export const LINE_ROOM = 4;
// The sheet of a graph is never higher than this, unless a page says less.
export const HIGHEST = 560;

export type Link = { from: string; to: string; orderOnly: boolean };

// One line between two tasks: where a value passes, that there is an order says nothing more.
export function lines(ids: string[], links: Link[]): Link[] {
  const known = new Set(ids);
  const found = new Map<string, Link>();
  for (const { from, to, orderOnly } of links) {
    if (!known.has(from) || !known.has(to)) continue;
    const key = JSON.stringify([from, to]);
    found.set(key, { from, to, orderOnly: orderOnly && (found.get(key)?.orderOnly ?? true) });
  }
  return [...found.values()];
}

// The sheet around a drawing of this height, never higher than the page allows.
const sheetOf = (drawing: number, most: number) => Math.min(most, Math.max(180, drawing + 72));

// The column that each task will stand in: one past the last that it waits for, and one that waits for nothing just before
// the first that waits for it.
function columnsOf(tasks: string[], links: Link[]): (id: string) => number {
  const before = new Map(tasks.map((id) => [id, [] as string[]]));
  for (const { from, to } of links) if (before.has(from)) before.get(to)?.push(from);
  const columns = new Map<string, number>();
  const column = (id: string): number => {
    const known = columns.get(id);
    if (known !== undefined) return known;
    // Marked before its upstream is walked, so that a cycle ends.
    columns.set(id, 0);
    const found = Math.max(0, ...(before.get(id) ?? []).map((up) => column(up) + 1));
    columns.set(id, found);
    return found;
  };
  const late = new Map<string, number>();
  for (const { from, to } of links)
    if (before.get(from)?.length === 0 && before.has(to))
      late.set(from, Math.min(late.get(from) ?? Infinity, column(to) - 1));
  return (id) => late.get(id) ?? column(id);
}

// What the placeholder takes for that height before the layout is known: room for the tallest column. The plate of the
// parameters has a column of its own before those of the tasks. A line that passes a column is counted with the room
// that the layout gives it at the least: the drawing can still be higher.
export function sheetHeight({ ids, heights, links }: Drawn, most: number): number {
  const height = new Map(ids.map((id, index) => [id, heights[index]]));
  const column = columnsOf(
    ids.filter((id) => id !== PARAMETERS),
    links,
  );
  const at = (id: string) => (id === PARAMETERS ? -1 : column(id));
  const plates = new Map<number, number[]>();
  for (const id of ids) plates.set(at(id), [...(plates.get(at(id)) ?? []), height.get(id) ?? 0]);
  const passing = new Map<number, number>();
  for (const { from, to } of lines(ids, links))
    for (let between = at(from) + 1; between < at(to); between++) passing.set(between, (passing.get(between) ?? 0) + 1);
  const tall = [...plates].map(([place, stack]) => {
    const past = passing.get(place) ?? 0;
    const room = past > 0 ? (NODESEP + EDGESEP) / 2 + (past - 1) * EDGESEP + LINE_ROOM : 0;
    return stack.reduce((sum, each) => sum + each, 0) + (stack.length - 1) * NODESEP + room;
  });
  return sheetOf(Math.max(PLATE.height, ...tall), most);
}

// The drawn sheet keeps the height that was held for it as long as the drawing has some room at its edges there, so that
// what is below stays where it is. A drawing that needs more moves it, once.
const LEAST_ROOM = 16;
export function sheetDrawn(drawn: Drawn, drawing: number, most: number): number {
  const held = sheetHeight(drawn, most);
  return drawing + 2 * LEAST_ROOM <= held ? held : sheetOf(drawing, most);
}

// A long id cut in the middle: ids of one flow often begin alike and end alike.
export function middle(id: string, most = 26): string {
  if (id.length <= most) return id;
  const half = (most - 1) / 2;
  return `${id.slice(0, Math.ceil(half))}…${id.slice(-Math.floor(half))}`;
}
