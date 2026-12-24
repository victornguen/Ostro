import { formatDuration, formatTime, ms } from "../api/clock";

// An absent value is quieter than a recorded one.
export const Time = ({ at }: { at?: bigint }) => (
  <span className={at === undefined ? "muted" : undefined}>{formatTime(ms(at))}</span>
);

// Since when, and for how long by the answer's own time. That is the clock of the node that answered, and `at` is the
// journal's: where the two disagree so much that it would not have begun yet, nothing is said of how long.
export function Since({ at, now }: { at?: bigint; now?: bigint }) {
  const known = at !== undefined && now !== undefined && now >= at;
  return (
    <>
      <Time at={at} />
      {known && `, for ${formatDuration(ms(now) - ms(at))}`}
    </>
  );
}

export function Took({ from, to }: { from?: bigint; to?: bigint }) {
  const known = from !== undefined && to !== undefined;
  return <span className={known ? undefined : "muted"}>{formatDuration(known ? ms(to) - ms(from) : undefined)}</span>;
}
