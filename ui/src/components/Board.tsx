// The board: every unfinished run with the reason it is where it is.
import { remarkText, taskRemark } from "../api/remark";
import { emptyBoard, isUnfinished, runState } from "../api/run";
import type { Overview, RunRow, TaskRow } from "../gen/console_pb";
import { type Linked, useLinkedRow } from "./linked";
import { RunLink } from "./RunLink";
import { rowLink } from "./rowLink";
import { StateMark } from "./StateMark";
import { Since, Time, Took } from "./Time";
import { cn } from "./ui/cn";
import { Body, Cell, ColumnHead, Head, Row, Table } from "./ui/table";

const None = () => <span className="muted">none</span>;

export function Remark({ row }: { row: RunRow | TaskRow }) {
  // A task's row; a run has no attempts of its own.
  const { text, when, full } = "attempt" in row ? taskRemark(row) : remarkText(row.remark);
  if (!text) return null;
  return (
    <>
      {full ? <span title={full}>{text}</span> : text} {when && <span className="when">{when}</span>}
    </>
  );
}

// `now` is the time of the answer. `ofFlow`: the page is one flow's, so a run is named by its key alone.
type BoardRowProps = { row: RunRow; now: bigint; linked: Linked; ofFlow?: boolean };
function BoardRow({ row, now, linked, ofFlow }: BoardRowProps) {
  const { lit, handlers } = useLinkedRow(linked, row.run);
  const state = runState(row);
  const over = !isUnfinished(row);
  const none = over ? null : <None />;
  return (
    <Row className={lit ? "is-linked" : undefined} {...handlers} {...rowLink}>
      <Cell>
        <RunLink row={row} ofFlow={ofFlow} />
      </Cell>
      <Cell>
        <StateMark {...state} />
      </Cell>
      {/* `since_ms` of a run that ended may be that of the task that failed. */}
      {over ? (
        <Cell>
          Ended <Time at={row.endedMs} />
          {row.startedMs !== undefined && row.endedMs !== undefined && (
            <>
              ,{" "}
              <span className="lasted">
                took <Took from={row.startedMs} to={row.endedMs} />
              </span>
            </>
          )}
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

// `mixed`: with runs that ended among them, whose times are longer. Its columns are as wide as what stands in them.
type RunTableProps = { rows: RunRow[]; now: bigint; linked: Linked; ofFlow?: boolean; mixed?: boolean };
export const RunTable = ({ rows, now, linked, ofFlow, mixed }: RunTableProps) => (
  <div className="sheet">
    <Table className={cn("board", mixed ? "of-runs" : "steady")}>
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
          <BoardRow key={row.run} row={row} now={now} linked={linked} ofFlow={ofFlow} />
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
  ofFlow?: boolean;
};

export function Board({ overview, now, rows, linked, where = "here or on the clock", ofFlow }: BoardProps) {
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
      <RunTable rows={rows} now={now} linked={linked} ofFlow={ofFlow} />
      {runsLeftOut > 0 && (
        <p className="note">
          {runsLeftOut} more unfinished {runsLeftOut === 1 ? "run is" : "runs are"} not listed {where}.
        </p>
      )}
    </>
  );
}
