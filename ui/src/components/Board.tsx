// The board: every unfinished run with the reason it is where it is.
import { remarkText } from "../api/remark";
import { emptyBoard, isUnfinished, runState } from "../api/run";
import type { Overview, RunRow, TaskRow } from "../gen/console_pb";
import { type Linked, useLinkedRow } from "./linked";
import { RunLink } from "./RunLink";
import { StateMark } from "./StateMark";
import { Since, Time } from "./Time";
import { Body, Cell, ColumnHead, Head, Row, Table } from "./ui/table";

const None = () => <span className="muted">none</span>;

export function Remark({ row }: { row: RunRow | TaskRow }) {
  const { text, when } = remarkText(row.remark);
  if (!text) return null;
  return (
    <>
      {text} {when && <span className="when">{when}</span>}
    </>
  );
}

// `now` is the time of the answer.
function BoardRow({ row, now, linked }: { row: RunRow; now: bigint; linked: Linked }) {
  const { lit, handlers } = useLinkedRow(linked, row.run);
  const state = runState(row);
  const over = !isUnfinished(row);
  const none = over ? null : <None />;
  return (
    <Row className={lit ? "is-linked" : undefined} {...handlers}>
      <Cell>
        <RunLink row={row} />
      </Cell>
      <Cell>
        <StateMark {...state} />
      </Cell>
      {/* `since_ms` of a run that ended may be that of the task that failed. */}
      {over ? (
        <Cell>
          Ended <Time at={row.endedMs} />
        </Cell>
      ) : (
        <Cell data-label="Since">
          {state.mark === "run" ? <Since at={row.sinceMs} now={now} /> : <Time at={row.sinceMs} />}
        </Cell>
      )}
      {/* On a narrow page this cell stands for the two after it as well. */}
      <Cell className="num ended" data-on={row.task && `${row.task}${row.agent && ` on ${row.agent}`}, `}>
        {row.tasksDone} of {row.tasks}
      </Cell>
      <Cell className="optional">{row.task || none}</Cell>
      <Cell className="optional">{row.agent || none}</Cell>
      <Cell className="remark">
        <Remark row={row} />
      </Cell>
    </Row>
  );
}

export const RunTable = ({ rows, now, linked }: { rows: RunRow[]; now: bigint; linked: Linked }) => (
  <div className="sheet">
    <Table className="board steady">
      <Head>
        <Row>
          <ColumnHead>Run</ColumnHead>
          <ColumnHead className="of-state">State</ColumnHead>
          <ColumnHead className="of-since">Since</ColumnHead>
          <ColumnHead className="of-count num">Tasks ended</ColumnHead>
          <ColumnHead className="of-task optional">On task</ColumnHead>
          <ColumnHead className="of-agent optional">Agent</ColumnHead>
          <ColumnHead>Remark</ColumnHead>
        </Row>
      </Head>
      <Body>
        {rows.map((row) => (
          <BoardRow key={row.run} row={row} now={now} linked={linked} />
        ))}
      </Body>
    </Table>
  </div>
);

type BoardProps = {
  overview: Overview;
  now: bigint;
  // The overview's runs in the order to show.
  rows: RunRow[];
  linked: Linked;
  // Where the page would show a run that the servers left out.
  where?: string;
};

export function Board({ overview, now, rows, linked, where = "here or on the clock" }: BoardProps) {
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
      <RunTable rows={rows} now={now} linked={linked} />
      {runsLeftOut > 0 && (
        <p className="note">
          {runsLeftOut} more unfinished {runsLeftOut === 1 ? "run is" : "runs are"} not listed {where}.
        </p>
      )}
    </>
  );
}
