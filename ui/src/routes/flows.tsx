// Every flow the servers know: when it runs next, where, and how much of it is unfinished.
import { useQuery } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import { overviewQuery } from "../api/client";
import { scheduleWords, shortVersion } from "../api/flow";
import { useLive } from "../api/live";
import { useSettings } from "../api/settings";
import { NextDue } from "../components/NextDue";
import { PageHead } from "../components/PageHead";
import { StateMark } from "../components/StateMark";
import { Unanswered } from "../components/Unanswered";
import { Body, Cell, ColumnHead, Head, Row, Table } from "../components/ui/table";
import type { FlowRow, Overview } from "../gen/console_pb";

const None = ({ children }: { children: string }) => <span className="muted">{children}</span>;

export const Active = ({ flow }: { flow: FlowRow }) =>
  flow.active ? <StateMark mark="done" word="Active" /> : <StateMark mark="end" word="Not active" />;

export function Flows() {
  const answer = useQuery(overviewQuery());
  const { data } = answer;
  useSettings(); // How times are written.
  return (
    <>
      <PageHead title="Flows" live={useLive(answer)} />
      {data?.head ? <FlowTable overview={data} /> : <Unanswered />}
    </>
  );
}

function FlowTable({ overview: { flows, flowsLeftOut } }: { overview: Overview }) {
  if (flows.length === 0 && flowsLeftOut === 0) return <p className="sheet empty">No flow has been published.</p>;
  return (
    <>
      <div className="sheet">
        <Table className="board flows">
          <Head>
            <Row>
              <ColumnHead>Flow</ColumnHead>
              <ColumnHead>State</ColumnHead>
              <ColumnHead>Schedule</ColumnHead>
              <ColumnHead>Next due</ColumnHead>
              <ColumnHead>Pool</ColumnHead>
              <ColumnHead>Version</ColumnHead>
              <ColumnHead className="count">Queued</ColumnHead>
              <ColumnHead className="count">Running</ColumnHead>
            </Row>
          </Head>
          <Body>
            {flows.map((flow) => (
              <Row key={flow.id}>
                <Cell className="flow-name">
                  <Link to="/flows/$flow" params={{ flow: flow.id }}>
                    {flow.id}
                  </Link>
                </Cell>
                <Cell>
                  <Active flow={flow} />
                </Cell>
                <Cell data-label="Schedule">{scheduleWords(flow.schedule) || <None>none</None>}</Cell>
                <Cell data-label="Next due">
                  <NextDue flow={flow} />
                </Cell>
                <Cell data-label="Pool">{flow.pool || <None>none</None>}</Cell>
                <Cell data-label="Version" title={flow.version || undefined}>
                  {shortVersion(flow.version) || <None>none activated</None>}
                </Cell>
                <Cell data-label="Queued" className="count">
                  {flow.queued}
                </Cell>
                <Cell data-label="Running" className="count">
                  {flow.running} of {flow.maxActiveRuns}
                </Cell>
              </Row>
            ))}
          </Body>
        </Table>
      </div>
      {flowsLeftOut > 0 && (
        <p className="note">
          {flowsLeftOut} more {flowsLeftOut === 1 ? "flow is" : "flows are"} not listed here.
        </p>
      )}
    </>
  );
}
