import { formatTime, ms } from "../api/clock";
import type { LimitRow } from "../gen/console_pb";
import { Measure } from "./Measure";
import { StateMark } from "./StateMark";

function why({ exists, held, capacity, waiting, waitingSinceMs }: LimitRow): string {
  const one = waiting === 1;
  if (!exists) {
    if (waiting === 0) return "Tasks name this limit and will wait until it is created.";
    return one
      ? "1 task names this limit and waits until it is created."
      : `${waiting} tasks name this limit and wait until it is created.`;
  }
  const full = held >= capacity ? "Full." : "";
  if (waiting === 0) return full;
  const since =
    waitingSinceMs === undefined
      ? "since when is not recorded"
      : `${one ? "" : "the longest "}since ${formatTime(ms(waitingSinceMs))}`;
  return `${full} ${one ? "1 task waits" : `${waiting} tasks wait`} for it, ${since}.`;
}

export function LimitList({ limits }: { limits: LimitRow[] }) {
  if (limits.length === 0) return <p className="sheet empty">There are no limits.</p>;
  return (
    <ul className="sheet list">
      {limits.map((limit) => {
        const { name, exists, held, capacity } = limit;
        const text = why(limit);
        return (
          <li key={name}>
            <div className="line">
              <span className="name">{name}</span>
              {exists ? (
                <span className="figure">
                  <b>{held}</b> of {capacity} held
                </span>
              ) : (
                <StateMark mark="fail" word="Does not exist" />
              )}
            </div>
            {exists && <Measure held={held} capacity={capacity} />}
            {text && <p className="why">{text}</p>}
          </li>
        );
      })}
    </ul>
  );
}
