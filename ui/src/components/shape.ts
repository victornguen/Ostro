// What of a graph's shape is known without the library that lays it out. It is in the first chunk, so that the sheet has
// its height, and its foot the right words, before the graph's code arrives.

// Every plate has one size, so a layout depends on the tasks and edges alone and not on fonts.
export const PLATE = { width: 212, height: 60 };
// Between two plates of one column.
export const NODESEP = 26;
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
export const sheetOf = (drawing: number, most: number) => Math.min(most, Math.max(180, drawing + 72));

// What the placeholder takes for that height before the layout is known: room for the most tasks of one column. A task
// stands one column past the last that it waits for, and one that waits for nothing just before the first that waits
// for it. A line that passes a column takes room in the layout that is not counted here: the drawn sheet, which goes by
// the layout, can then be higher, and what is below it moves once.
export function sheetHeight(ids: string[], links: Pick<Link, "from" | "to">[], most: number): number {
  const before = new Map(ids.map((id) => [id, [] as string[]]));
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
  const rows: number[] = [];
  for (const id of ids) {
    const at = late.get(id) ?? column(id);
    rows[at] = (rows[at] ?? 0) + 1;
  }
  const tallest = Math.max(1, ...rows.filter(Boolean));
  return sheetOf(tallest * PLATE.height + (tallest - 1) * NODESEP, most);
}

// A long id cut in the middle: ids of one flow often begin alike and end alike.
export function middle(id: string, most = 26): string {
  if (id.length <= most) return id;
  const half = (most - 1) / 2;
  return `${id.slice(0, Math.ceil(half))}…${id.slice(-Math.floor(half))}`;
}
