import { isPaused } from "../api/flow";
import type { FlowRow } from "../gen/console_pb";
import { Time } from "./Time";

// A paused schedule is not due at all, which is said in place of a time. Else only an active flow with a schedule is ever due, and one of planned times only while any are left. For the other
// schedules, which never run out, an absent time was not recorded.
export function NextDue({ flow }: { flow: FlowRow }) {
  if (isPaused(flow)) return <span className="muted">paused</span>;
  const { active, schedule, nextDueMs } = flow;
  const kind = schedule?.kind.case;
  if (nextDueMs === undefined && (!active || !kind || kind === "dates")) return <span className="muted">none</span>;
  return <Time at={nextDueMs} />;
}
