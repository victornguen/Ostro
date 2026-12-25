// The operator's page: what is unfinished and why, the same against the clock, and what the runs wait for.
import { useQuery } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import { useMemo, useState } from "react";
import { overviewQuery } from "../api/client";
import { nodeName } from "../api/clock";
import { useLive } from "../api/live";
import { failedListed, type Order, ordered, summary, tabWords } from "../api/run";
import { useSettings } from "../api/settings";
import { Board } from "../components/Board";
import { Clock } from "../components/Clock";
import { EndedTable } from "../components/EndedTable";
import { LimitList } from "../components/LimitList";
import { useLinked } from "../components/linked";
import { PageHead } from "../components/PageHead";
import { PoolList } from "../components/PoolList";
import { StateMark } from "../components/StateMark";
import { Unanswered } from "../components/Unanswered";
import { Segmented } from "../components/ui/segmented";
import type { Head, Overview as OverviewMessage } from "../gen/console_pb";

// The ended runs listed here; the rest are on Runs.
const ENDED = 10;

const ORDERS = [
  ["attention", "Needs attention first"],
  ["newest", "Newest first"],
] as const;

export function Overview() {
  const answer = useQuery(overviewQuery());
  const live = useLive(answer);
  const { data } = answer;
  const [total, detail] = data?.head ? summary(data) : [];
  const failed = data ? failedListed(data) : 0;
  return (
    <>
      <PageHead title="Overview" live={live} tab={data?.head && { words: tabWords(data), about: "Overview" }}>
        {total && (
          <p className="summary">
            <strong>{total}</strong> {detail}
          </p>
        )}
        {data?.head && failed > 0 && (
          <Link
            to="/runs"
            search={{ state: "Failed" }}
            title={`Among the runs that ${nodeName(data.head.node)} lists.`}
          >
            <StateMark
              mark="fail"
              word={`${failed} of ${data.ended.length} ended ${data.ended.length === 1 ? "run" : "runs"} failed`}
            />
          </Link>
        )}
      </PageHead>
      {data?.head ? <Answered overview={data} head={data.head} still={live.still} /> : <Unanswered />}
    </>
  );
}

function Answered({ overview, head, still }: { overview: OverviewMessage; head: Head; still: boolean }) {
  useSettings(); // How times are written.
  const [order, setOrder] = useState<Order>("attention");
  const linked = useLinked();
  // The same list as before while no run in it has changed, and the clock then draws no lane again.
  const { runs } = overview;
  const rows = useMemo(() => ordered(runs, order), [runs, order]);
  return (
    <>
      <section aria-labelledby="board">
        <div className="section-head">
          <h2 id="board">
            Unfinished runs <span className="count">{runs.length + overview.runsLeftOut}</span>
          </h2>
          <div className="right">
            <Segmented label="Order" choices={ORDERS} value={order} onChange={setOrder} />
          </div>
        </div>
        <Board overview={overview} now={head.nowMs} rows={rows} linked={linked} />
      </section>
      {/* One column has them in this order. Where there are two, the styles set the limits and pools beside. */}
      <div className="columns overview">
        <Clock overview={overview} head={head} rows={rows} linked={linked} frozen={still} />
        <div className="stack">
          <section aria-labelledby="limits">
            <div className="section-head">
              <h2 id="limits">Limits</h2>
            </div>
            <LimitList limits={overview.limits} />
          </section>
          <section aria-labelledby="pools">
            <div className="section-head">
              <h2 id="pools">Pools and agents</h2>
            </div>
            <PoolList pools={overview.pools} head={head} />
          </section>
        </div>
        <EndedTable
          rows={overview.ended}
          node={head.node}
          linked={linked}
          most={ENDED}
          none={`${nodeName(head.node)} lists no run that ended.`}
        />
      </div>
    </>
  );
}
