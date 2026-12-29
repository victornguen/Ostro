// Every flow the servers know: how its latest runs ended, when it runs next, where, and how much of it is unfinished.
import { useQuery } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import { overviewQuery } from "../api/client";
import { nodeName } from "../api/clock";
import { endedByFlow } from "../api/ended";
import { isPaused, scheduleWords, shortVersion } from "../api/flow";
import { useLive } from "../api/live";
import { runState } from "../api/run";
import { useSettings } from "../api/settings";
import { NextDue } from "../components/NextDue";
import { PageHead } from "../components/PageHead";
import { rowLink } from "../components/rowLink";
import { StateMark } from "../components/StateMark";
import { Time } from "../components/Time";
import { Unanswered } from "../components/Unanswered";
import { Body, Cell, ColumnHead, Head, Row, Table } from "../components/ui/table";
import type { FlowRow, Overview, RunRow } from "../gen/console_pb";

const None = ({ children }: { children: string }) => <span className="muted">{children}</span>;

const Paused = () => <StateMark mark="pause" word="Paused" />;

// That a flow is active is a setting and no success, so it is a plain word. That it is not, or that its schedule is
// paused, is marked: the mark of a pause stands where the plain word would.
export function Active({ flow }: { flow: FlowRow }) {
  if (flow.active) return isPaused(flow) ? <Paused /> : "Active";
  return (
    <>
      <StateMark mark="end" word="Not active" />
      {isPaused(flow) && <Paused />}
    </>
  );
}

const MARKS = 5;

// How a flow's latest runs ended: a mark for each, the latest at the right, then the word and time of the latest.
// `ended` has the latest first, and is absent where the flow has none.
function Latest({ flow, ended }: { flow: string; ended?: RunRow[] }) {
  if (!ended) return <None>none listed</None>;
  const [latest] = ended;
  return (
    <Link className="latest" to="/runs" search={{ flow, state: "ended" }}>
      <span className="marks">
        {[...ended].reverse().map((row) => {
          const state = runState(row);
          const each = `${row.key} ${state.word}`;
          // The mark alone says nothing to who does not see it, and its colour is not enough for who does.
          return (
            <span key={row.run}>
              <StateMark {...state} word={each} bare />
              <span className="sr-only">{each}, </span>
            </span>
          );
        })}
      </span>
      <StateMark {...runState(latest)} /> <Time at={latest.endedMs} />
    </Link>
  );
}

export function Flows() {
  const answer = useQuery(overviewQuery());
  const { data } = answer;
  useSettings(); // How times are written.
  return (
    <>
      <PageHead title="Flows" live={useLive(answer)} />
      {data?.head ? <FlowTable overview={data} node={data.head.node} /> : <Unanswered />}
    </>
  );
}

function FlowTable({ overview: { flows, flowsLeftOut, ended }, node }: { overview: Overview; node: string }) {
  if (flows.length === 0 && flowsLeftOut === 0) return <p className="sheet empty">No flow has been published.</p>;
  const latest = endedByFlow(ended, MARKS);
  return (
    <>
      <div className="sheet">
        <Table className="board flows">
          <Head>
            <Row>
              <ColumnHead>Flow</ColumnHead>
              <ColumnHead>Latest ended</ColumnHead>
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
              <Row key={flow.id} {...rowLink}>
                <Cell className="flow-name">
                  <Link to="/flows/$flow" params={{ flow: flow.id }}>
                    {flow.id}
                  </Link>
                </Cell>
                <Cell className="latest-ended" data-label="Latest ended">
                  <Latest flow={flow.id} ended={latest.get(flow.id)} />
                </Cell>
                <Cell>
                  <span className="flow-state">
                    <Active flow={flow} />
                  </span>
                </Cell>
                <Cell data-label="Schedule">{scheduleWords(flow.schedule) || <None>none</None>}</Cell>
                <Cell data-label="Next due">
                  <span className="next-due">
                    <NextDue flow={flow} />
                  </span>
                </Cell>
                <Cell data-label="Pool">{flow.pool || <None>none</None>}</Cell>
                <Cell data-label="Version" title={flow.version || undefined}>
                  {flow.version ? (
                    <span className="mono">{shortVersion(flow.version)}</span>
                  ) : (
                    <None>none activated</None>
                  )}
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
      <p className="note">Latest ended: among the runs that {nodeName(node)} lists.</p>
      {flowsLeftOut > 0 && (
        <p className="note">
          {flowsLeftOut} more {flowsLeftOut === 1 ? "flow is" : "flows are"} not listed here.
        </p>
      )}
    </>
  );
}
