// How much of a capacity is held, as a picture: the figures always stand next to it.

// More cells than this are too narrow to count, so one bar shows the share.
const COUNTABLE = 24;

export function Measure({ held, capacity }: { held: number; capacity: number }) {
  const full = held >= capacity;
  return (
    <div className={full ? "measure is-full" : "measure"} aria-hidden="true">
      {capacity > COUNTABLE ? (
        <i>
          <i className="held" style={{ width: `${Math.min(1, held / capacity) * 100}%` }} />
        </i>
      ) : (
        Array.from({ length: capacity }, (_, cell) => (
          // biome-ignore lint/suspicious/noArrayIndexKey: a cell is its place in the row and nothing else
          <i key={cell} className={cell < held ? "held" : undefined} />
        ))
      )}
    </div>
  );
}
