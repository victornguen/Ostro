import { Link } from "@tanstack/react-router";
import { nodeName } from "../api/clock";
import { neverStarted } from "../api/history";
import { runState } from "../api/run";
import type { RunRow } from "../gen/console_pb";
import { Remark } from "./Board";
import { type Linked, useLinkedRow } from "./linked";
import { RunLink } from "./RunLink";
import { rowLink } from "./rowLink";
import { StateMark } from "./StateMark";
import { Time, Took } from "./Time";
import { Body, Cell, ColumnHead, Head, Row, Table } from "./ui/table";

function EndedRow({ row, linked, ofFlow }: { row: RunRow; linked: Linked; ofFlow?: boolean }) {
  const { lit, handlers } = useLinkedRow(linked, row.run);
  return (
    <Row className={lit ? "is-linked" : undefined} {...handlers} {...rowLink}>
      <Cell>
        <RunLink row={row} ofFlow={ofFlow} />
      </Cell>
      <Cell>
        <StateMark {...runState(row)} />
      </Cell>
      <Cell data-label="At">
        <Time at={row.endedMs} />
      </Cell>
      <Cell className="took" data-label="Took">
        {neverStarted(row) ? (
          <span className="muted">never started</span>
        ) : (
          <Took from={row.startedMs} to={row.endedMs} />
        )}
      </Cell>
      <Cell className="remark">
        <Remark row={row} />
      </Cell>
    </Row>
  );
}

type Props = {
  // The latest end first, as a server lists them.
  rows: RunRow[];
  node: string;
  none: string;
  linked: Linked;
  // So many rows, then one that leads to all of them.
  most?: number;
  ofFlow?: boolean;
  // Older runs are known to be on the page Runs: history is kept.
  older?: boolean;
};

// A server lists only so many ended runs, of all flows together: nothing here says that no other run ended.
export function EndedTable({ rows, node, none, linked, most = rows.length, ofFlow, older }: Props) {
  return (
    <section aria-labelledby="ended">
      <div className="section-head">
        <h2 id="ended">
          Latest ended <span className="count">{rows.length}</span>
        </h2>
      </div>
      {rows.length === 0 ? (
        <p className="sheet empty">{none}</p>
      ) : (
        <div className="sheet">
          <Table className="board of-ended">
            <Head>
              <Row>
                <ColumnHead>Run</ColumnHead>
                <ColumnHead className="of-state">Ended</ColumnHead>
                <ColumnHead className="of-at">At</ColumnHead>
                <ColumnHead className="took">Took</ColumnHead>
                <ColumnHead>Remark</ColumnHead>
              </Row>
            </Head>
            <Body>
              {rows.slice(0, most).map((row) => (
                <EndedRow key={row.run} row={row} linked={linked} ofFlow={ofFlow} />
              ))}
              {rows.length > most && (
                <Row {...rowLink}>
                  <Cell className="all" colSpan={5}>
                    <Link className="text-accent underline" to="/runs" search={{ state: "ended" }}>
                      All {rows.length} that {nodeName(node)} lists
                    </Link>
                  </Cell>
                </Row>
              )}
            </Body>
          </Table>
        </div>
      )}
      <p className="note">
        Among the runs that {nodeName(node)} lists.{" "}
        {older ? "Older ones are on the page Runs." : "The page Runs says whether older ones are kept."}
      </p>
    </section>
  );
}
