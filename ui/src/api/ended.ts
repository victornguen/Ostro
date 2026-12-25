// The ended runs that a page holds, as the pages show them. A server lists only so many, of all flows together, with
// the latest end first: that order is kept here.
import type { RunRow } from "../gen/console_pb";
import { ms } from "./clock";

// How many of them ended from `since` on: they are the first ones.
export const endedSince = (ended: RunRow[], since: number) =>
  ended.filter(({ endedMs }) => endedMs !== undefined && ms(endedMs) >= since).length;

// Of each flow its latest ended runs, at most `most`, the latest first.
export function endedByFlow(ended: RunRow[], most: number): Map<string, RunRow[]> {
  const byFlow = new Map<string, RunRow[]>();
  for (const row of ended) {
    const found = byFlow.get(row.flow);
    if (!found) byFlow.set(row.flow, [row]);
    else if (found.length < most) found.push(row);
  }
  return byFlow;
}
