import type { FlowRow } from "../gen/console_pb";
import { Time } from "./Time";

// Only an active flow with a schedule is ever due; for that one, an absent time was not recorded.
export function NextDue({ flow: { active, schedule, nextDueMs } }: { flow: FlowRow }) {
  if (nextDueMs === undefined && !(active && schedule?.kind.case)) return <span className="muted">none</span>;
  return <Time at={nextDueMs} />;
}
