import { formatDuration, formatTime, ms } from "../api/clock";

// An absent value is quieter than a recorded one.
export const Time = ({ at }: { at?: bigint }) => (
  <span className={at === undefined ? "muted" : undefined}>{formatTime(ms(at))}</span>
);

export function Took({ from, to }: { from?: bigint; to?: bigint }) {
  const known = from !== undefined && to !== undefined;
  return <span className={known ? undefined : "muted"}>{formatDuration(known ? ms(to) - ms(from) : undefined)}</span>;
}
