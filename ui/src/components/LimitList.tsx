import { formatTime, ms } from "../api/clock";
import type { LimitRow } from "../gen/console_pb";
import { Measure } from "./Measure";
import { RunLink } from "./RunLink";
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

const Holders = ({ limit: { holders, holdersLeftOut } }: { limit: LimitRow }) => (
  <>
    {holders.length > 0 && (
      <ul className="holders">
        {holders.map((holder) => (
          <li key={`${holder.run} ${holder.task}`} className="line">
            <RunLink row={holder} />
            <span className="of-task">{holder.task}</span>
            <span className="figure">
              holds <b>{holder.weight}</b>
            </span>
          </li>
        ))}
      </ul>
    )}
    {holdersLeftOut > 0 && (
      <p className="why">
        {holdersLeftOut} more {holdersLeftOut === 1 ? "holder is" : "holders are"} not listed.
      </p>
    )}
  </>
);

// `detailed`: with who holds each limit, and a sheet to each.
export function LimitList({ limits, detailed = false }: { limits: LimitRow[]; detailed?: boolean }) {
  if (limits.length === 0) {
    return (
      <p className="sheet empty">
        <strong>There are no limits.</strong> A limit has a capacity, and the tasks that name it, of any flow, run at
        the same time only as far as that goes.
      </p>
    );
  }
  return (
    <ul className={detailed ? "list cards" : "sheet list"}>
      {limits.map((limit) => {
        const { name, exists, held, capacity } = limit;
        const text = why(limit);
        return (
          <li key={name} className={detailed ? "sheet" : undefined}>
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
            {detailed && <Holders limit={limit} />}
          </li>
        );
      })}
    </ul>
  );
}
