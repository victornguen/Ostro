import { runState } from "../api/run";
import type { Head, RunRow } from "../gen/console_pb";
import { RunLink } from "./RunLink";
import { StateMark } from "./StateMark";
import { Time, Took } from "./Time";

export function EndedTable({ rows, head }: { rows: RunRow[]; head: Head }) {
  return (
    <>
      {rows.length === 0 ? (
        <p className="sheet empty">No run has ended since {head.node} began to follow the journal.</p>
      ) : (
        <div className="sheet">
          <table className="board narrow">
            <thead>
              <tr>
                <th scope="col">Run</th>
                <th scope="col">Ended</th>
                <th scope="col">At</th>
                <th scope="col" className="num">
                  Took
                </th>
              </tr>
            </thead>
            <tbody>
              {rows.map((row) => (
                <tr key={row.run}>
                  <td>
                    <RunLink row={row} />
                  </td>
                  <td>
                    <StateMark {...runState(row)} />
                  </td>
                  <td data-label="At">
                    <Time at={row.endedMs} />
                  </td>
                  <td className="num">
                    <Took from={row.startedMs} to={row.endedMs} />
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      <p className="note">
        {rows.length > 0 && `Runs that ended since ${head.node} began to follow the journal. `}Older runs are not kept
        yet.
      </p>
    </>
  );
}
