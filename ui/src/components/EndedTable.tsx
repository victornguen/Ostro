import { runState } from "../api/run";
import type { Head as Answer, RunRow } from "../gen/console_pb";
import { RunLink } from "./RunLink";
import { StateMark } from "./StateMark";
import { Time, Took } from "./Time";
import { Body, Cell, ColumnHead, Head, Row, Table } from "./ui/table";

export function EndedTable({ rows, head }: { rows: RunRow[]; head: Answer }) {
  return (
    <>
      {rows.length === 0 ? (
        <p className="sheet empty">No run has ended since {head.node} began to follow the journal.</p>
      ) : (
        <div className="sheet">
          <Table className="board narrow">
            <Head>
              <Row>
                <ColumnHead>Run</ColumnHead>
                <ColumnHead>Ended</ColumnHead>
                <ColumnHead>At</ColumnHead>
                <ColumnHead className="num">Took</ColumnHead>
              </Row>
            </Head>
            <Body>
              {rows.map((row) => (
                <Row key={row.run}>
                  <Cell>
                    <RunLink row={row} />
                  </Cell>
                  <Cell>
                    <StateMark {...runState(row)} />
                  </Cell>
                  <Cell data-label="At">
                    <Time at={row.endedMs} />
                  </Cell>
                  <Cell className="num">
                    <Took from={row.startedMs} to={row.endedMs} />
                  </Cell>
                </Row>
              ))}
            </Body>
          </Table>
        </div>
      )}
      <p className="note">
        {rows.length > 0 && `Runs that ended since ${head.node} began to follow the journal. `}Older runs are not kept
        yet.
      </p>
    </>
  );
}
