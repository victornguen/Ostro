import { formatDuration, formatLasted, formatTime, ms } from "../api/clock";

// An absent value is quieter than a recorded one, and so is the date that a time of another day has before it.
export function Time({ at }: { at?: bigint }) {
  const text = formatTime(ms(at));
  if (at === undefined) return <span className="muted">{text}</span>;
  const [clock, day] = text.split(" ").reverse();
  return (
    <span className="time">
      {day && <span className="day">{day} </span>}
      {clock}
    </span>
  );
}

// Since when, and for how long by the answer's own time. That is the clock of the node that answered, and `at` is the
// journal's: where the two disagree so much that it would not have begun yet, nothing is said of how long.
export function Since({ at, now }: { at?: bigint; now?: bigint }) {
  const known = at !== undefined && now !== undefined && now >= at;
  return (
    <>
      <Time at={at} />
      {/* Where the column is narrow the line breaks before "for", and not within how long it has been. */}
      {known && (
        <>
          , <span className="whitespace-nowrap">for {formatDuration(ms(now) - ms(at))}</span>
        </>
      )}
    </>
  );
}

export function Took({ from, to }: { from?: bigint; to?: bigint }) {
  const known = from !== undefined && to !== undefined;
  return <span className={known ? undefined : "muted"}>{formatLasted(known ? ms(to) - ms(from) : undefined)}</span>;
}
