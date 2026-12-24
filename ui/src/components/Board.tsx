// The board: every unfinished run with the reason it is where it is.
import { remarkText } from "../api/remark";
import { emptyBoard, runState } from "../api/run";
import type { Overview, RunRow, TaskRow } from "../gen/console_pb";
import { type Linked, useLinkedRow } from "./linked";
import { RunLink } from "./RunLink";
import { StateMark } from "./StateMark";
import { Time } from "./Time";
import { Body, Cell, ColumnHead, Head, Row, Table } from "./ui/table";

const None = () => <span className="muted">none</span>;

export function Remark({ row }: { row: RunRow | TaskRow }) {
  const { text, when } = remarkText(row.remark, row);
  if (!text) return null;
  return (
    <>
      {text} {when && <span className="when">{when}</span>}
    </>
  );
}

function BoardRow({ row, linked }: { row: RunRow; linked: Linked }) {
  const { lit, handlers } = useLinkedRow(linked, row.run);
  return (
    <Row className={lit ? "is-linked" : undefined} {...handlers}>
      <Cell>
        <RunLink row={row} />
      </Cell>
      <Cell>
        <StateMark {...runState(row)} />
      </Cell>
      <Cell data-label="Since">
        {/* `since_ms` of a run that ended may be that of the task that failed. */}
        <Time at={row.endedMs ?? row.sinceMs} />
      </Cell>
      <Cell className="num">
        {row.tasksDone} of {row.tasks}
      </Cell>
      <Cell className="optional">{row.task || <None />}</Cell>
      <Cell className="optional">{row.agent || <None />}</Cell>
      <Cell className="remark">
        <Remark row={row} />
      </Cell>
    </Row>
  );
}

export const RunTable = ({ rows, linked }: { rows: RunRow[]; linked: Linked }) => (
  <div className="sheet">
    <Table className="board">
      <Head>
        <Row>
          <ColumnHead>Run</ColumnHead>
          <ColumnHead>State</ColumnHead>
          <ColumnHead>Since</ColumnHead>
          <ColumnHead className="num">Tasks done</ColumnHead>
          <ColumnHead className="optional">On task</ColumnHead>
          <ColumnHead className="optional">Agent</ColumnHead>
          <ColumnHead>Remark</ColumnHead>
        </Row>
      </Head>
      <Body>
        {rows.map((row) => (
          <BoardRow key={row.run} row={row} linked={linked} />
        ))}
      </Body>
    </Table>
  </div>
);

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
      <RunTable rows={rows} linked={linked} />
      {runsLeftOut > 0 && (
        <p className="note">
          {runsLeftOut} more unfinished {runsLeftOut === 1 ? "run is" : "runs are"} not listed here or on the clock.
        </p>
      )}
    </>
  );
}
