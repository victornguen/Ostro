// The board: every unfinished run with the reason it is where it is.
import { remarkText } from "../api/remark";
import { emptyBoard, runState } from "../api/run";
import type { Overview, RunRow } from "../gen/console_pb";
import type { Linked } from "./linked";
import { RunLink } from "./RunLink";
import { StateMark } from "./StateMark";
import { Time } from "./Time";

const None = () => <span className="muted">none</span>;

function Remark({ row }: { row: RunRow }) {
  const { text, when } = remarkText(row.remark, row);
  if (!text) return null;
  return (
    <>
      {text} {when && <span className="when">{when}</span>}
    </>
  );
}

// `rows` are the overview's runs in the order to show.
export function Board({ overview, rows, linked }: { overview: Overview; rows: RunRow[]; linked: Linked }) {
  const { runsLeftOut } = overview;
  if (rows.length === 0 && runsLeftOut === 0) {
    return (
      <p className="sheet empty">
        <strong>Nothing is running.</strong> {emptyBoard(overview)}
      </p>
    );
  }
  return (
    <>
      <div className="sheet">
        <table className="board">
          <thead>
            <tr>
              <th scope="col">Run</th>
              <th scope="col">State</th>
              <th scope="col">Since</th>
              <th scope="col" className="num">
                Tasks done
              </th>
              <th scope="col" className="optional">
                On task
              </th>
              <th scope="col" className="optional">
                Agent
              </th>
              <th scope="col">Remark</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((row) => (
              <tr key={row.run} className={linked.lit === row.run ? "is-linked" : undefined} {...linked.link(row.run)}>
                <td>
                  <RunLink row={row} />
                </td>
                <td>
                  <StateMark {...runState(row)} />
                </td>
                <td data-label="Since">
                  <Time at={row.sinceMs} />
                </td>
                <td className="num">
                  {row.tasksDone} of {row.tasks}
                </td>
                <td className="optional">{row.task || <None />}</td>
                <td className="optional">{row.agent || <None />}</td>
                <td className="remark">
                  <Remark row={row} />
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {runsLeftOut > 0 && (
        <p className="note">
          {runsLeftOut} more unfinished {runsLeftOut === 1 ? "run is" : "runs are"} not listed here or on the clock.
        </p>
      )}
    </>
  );
}
