import type { FlowRow } from "../gen/console_pb";
import { Time } from "./Time";

// Only an active flow with a schedule is ever due, and one of planned times only while any are left. For the other
// schedules, which never run out, an absent time was not recorded.
export function NextDue({ flow: { active, schedule, nextDueMs } }: { flow: FlowRow }) {
  const kind = schedule?.kind.case;
  if (nextDueMs === undefined && (!active || !kind || kind === "dates")) return <span className="muted">none</span>;
  return <Time at={nextDueMs} />;
}
