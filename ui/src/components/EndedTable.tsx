import { nodeName } from "../api/clock";
import { runState } from "../api/run";
import type { RunRow } from "../gen/console_pb";
import { RunLink } from "./RunLink";
import { StateMark } from "./StateMark";
import { Time, Took } from "./Time";
import { Body, Cell, ColumnHead, Head, Row, Table } from "./ui/table";

// A server remembers only so many ended runs, of all flows together: nothing here says that no other run ended.
export function EndedTable({ rows, node, none }: { rows: RunRow[]; node: string; none: string }) {
  return (
    <section aria-labelledby="ended">
      <div className="section-head">
        <h2 id="ended">
          Latest ended runs that {nodeName(node)} remembers <span className="count">{rows.length}</span>
        </h2>
      </div>
      {rows.length === 0 ? (
        <p className="sheet empty">{none}</p>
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
      <p className="note">Older runs are not kept yet.</p>
    </section>
  );
}
