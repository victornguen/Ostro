// The operator's page: what is unfinished and why, the same against the clock, and what the runs wait for.
import { useQuery } from "@tanstack/react-query";
import { useMemo, useState } from "react";
import { overviewQuery } from "../api/client";
import { useHeard } from "../api/clock";
import { type Order, ordered, summary } from "../api/run";
import { useSettings } from "../api/settings";
import { Board } from "../components/Board";
import { Clock } from "../components/Clock";
import { EndedTable } from "../components/EndedTable";
import { LimitList } from "../components/LimitList";
import { useLinked } from "../components/linked";
import { PageHead } from "../components/PageHead";
import { PoolList } from "../components/PoolList";
import { Segmented } from "../components/ui/segmented";
import type { Head, Overview as OverviewMessage } from "../gen/console_pb";

const ORDERS = [
  ["attention", "Needs attention first"],
  ["newest", "Newest first"],
] as const;

export function Overview() {
  const { data } = useQuery(overviewQuery());
  const [total, detail] = data?.head ? summary(data) : [];
  return (
    <>
      <PageHead title="Overview">
        {total && (
          <p className="summary">
            <strong>{total}</strong> {detail}
          </p>
        )}
      </PageHead>
      {data?.head ? <Answered overview={data} head={data.head} /> : <Unanswered />}
    </>
  );
}

function Unanswered() {
  // Heard and not the query's own error, which goes away each time the page asks again.
  const { failed } = useHeard();
  const { updates } = useSettings();
  if (!failed) return <p className="note">Waiting for the first answer.</p>;
  return (
    <p className="note">
      No server has answered yet.{" "}
      {updates ? "The page keeps asking." : "Updates are paused, so the page does not ask again."}
    </p>
  );
}

function Answered({ overview, head }: { overview: OverviewMessage; head: Head }) {
  useSettings(); // How times are written.
  const [order, setOrder] = useState<Order>("attention");
  const linked = useLinked();
  const rows = useMemo(() => ordered(overview.runs, order), [overview, order]);
  return (
    <>
      <section aria-labelledby="board">
        <div className="section-head">
          <h2 id="board">
            Unfinished runs <span className="count">{overview.runs.length + overview.runsLeftOut}</span>
          </h2>
          <div className="right">
            <Segmented label="Order" choices={ORDERS} value={order} onChange={setOrder} />
          </div>
        </div>
        <Board overview={overview} rows={rows} linked={linked} />
      </section>
      <div className="columns">
        <div className="stack">
          <Clock overview={overview} head={head} rows={rows} linked={linked} />
          <section aria-labelledby="ended">
            <div className="section-head">
              <h2 id="ended">
                Ended recently <span className="count">{overview.ended.length}</span>
              </h2>
            </div>
            <EndedTable rows={overview.ended} head={head} />
          </section>
        </div>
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
      </div>
    </>
  );
}
