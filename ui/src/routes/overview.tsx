// The operator's page: what is unfinished and why, the same against the clock, and what the runs wait for.
import { useQuery } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import { useMemo, useState } from "react";
import { overviewQuery, recentRunsQuery } from "../api/client";
import { ms, nodeName } from "../api/clock";
import { caughtUp, endedSince, gapWords, kept, upToWords } from "../api/history";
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
import { type Head, type HistoryHead, type Overview as OverviewMessage, RunState } from "../gen/console_pb";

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
  return (
    <>
      <PageHead title="Overview" live={live} tab={data?.head && { words: tabWords(data), about: "Overview" }}>
        {total && (
          <p className="summary">
            <strong>{total}</strong> {detail}
          </p>
        )}
        {data?.head && <Failures overview={data} head={data.head} />}
      </PageHead>
      {data?.head ? <Answered overview={data} head={data.head} still={live.still} /> : <Unanswered />}
    </>
  );
}

// Whether history's count may miss a failure that the node knows of: one it lists ended since history's time, or all
// that it lists did, so that it cannot tell how far back history lacks. Its place in the journal alone says neither: a
// busy node is nearly always a step ahead.
function mayMiss(history: HistoryHead, { ended }: OverviewMessage, head: Head) {
  if (caughtUp(history, head)) return false;
  const since = ended.filter((row) => endedSince(row, ms(history.timeMs) ?? 0));
  return since.some(({ state }) => state === RunState.FAILED) || (since.length > 0 && since.length === ended.length);
}

// How many runs failed: from history those of the last 24 hours, by the servers' count and clock; without it, or where
// its count may miss one, those among the ended runs that the node lists, which are of no period.
function Failures({ overview, head }: { overview: OverviewMessage; head: Head }) {
  const recent = useQuery(recentRunsQuery("", 0));
  const answered = kept(recent) === "kept" ? recent.data : undefined;
  const history = answered?.history && !mayMiss(answered.history, overview, head) ? answered.history : undefined;
  let words: string;
  let title: string | undefined;
  let name: string | undefined;
  if (answered && history) {
    const { failed, failedSinceMs } = answered;
    // What history lost at a gap inside the 24 hours may have failed too.
    const gaps = history.gaps.filter(({ toMs }) => toMs > failedSinceMs);
    if (failed === 0) return null;
    words = `${gaps.length > 0 ? "At least " : ""}${failed} failed in the last 24 hours`;
    // The link opens every run that failed, not only those counted.
    name = `${words}: the failed runs, latest first`;
    title = ["The failed runs, latest first.", upToWords(history, head), gapWords(gaps)].filter(Boolean).join(" ");
  } else {
    const listed = failedListed(overview);
    if (listed === 0) return null;
    words = `${listed} of ${overview.ended.length} ended ${overview.ended.length === 1 ? "run" : "runs"} failed`;
    title = `Among the runs that ${nodeName(head.node)} lists.`;
  }
  return (
    <Link to="/runs" search={{ state: "Failed" }} aria-label={name} title={title}>
      <StateMark mark="fail" word={words} />
    </Link>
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
