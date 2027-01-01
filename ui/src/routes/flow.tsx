// One flow: its graph with the states of a run, its runs, what it declares, and "Trigger run".
import { create } from "@bufbuild/protobuf";
import { Code } from "@connectrpc/connect";
import { useQuery } from "@tanstack/react-query";
import { Link, useParams, useSearch } from "@tanstack/react-router";
import { useEffect, useId, useRef, useState } from "react";
import { flowQuery, historyHeard, isDenied, recentRunsQuery, runQuery, serverWords } from "../api/client";
import { formatTime, ms, nodeName } from "../api/clock";
import { declaredAs } from "../api/command";
import { useFailure } from "../api/failure";
import { scheduleWords, shortVersion } from "../api/flow";
import { gapWords, heardWords, kept, lastGiven, silentWords, stripWords, upToWords, useLast } from "../api/history";
import { type Live, useLive } from "../api/live";
import { useMay } from "../api/me";
import { onlySchema, paramField, typeWords } from "../api/params";
import { isUnfinished, ordered, runState } from "../api/run";
import { useSettings } from "../api/settings";
import { logicOf } from "../api/task";
import { Board } from "../components/Board";
import { EndedTable } from "../components/EndedTable";
import { Fact, Facts } from "../components/Facts";
import type { GraphTask } from "../components/FlowGraph";
import { LazyGraph } from "../components/LazyGraph";
import { useLinked } from "../components/linked";
import { Needs } from "../components/Needs";
import { NextDue } from "../components/NextDue";
import { PageHead } from "../components/PageHead";
import { PauseButton, PauseNote, usePausing } from "../components/PauseSchedule";
import { RunStrip } from "../components/RunStrip";
import { Heard, Said } from "../components/Said";
import { DeclaredSheet } from "../components/TaskSheet";
import { TaskTable, Waits } from "../components/TaskTable";
import { TriggerDialog } from "../components/TriggerDialog";
import { Unanswered } from "../components/Unanswered";
import { Button } from "../components/ui/button";
import { type FlowPage, type FlowRow, type Head, OverviewSchema, type RunPage, type RunRow } from "../gen/console_pb";
import { Active } from "./flows";

export function Flow() {
  const { flow } = useParams({ from: "/flows/$flow" });
  const [heard, setHeard] = useState("");
  return (
    <>
      <Heard words={heard} />
      {/* What was chosen on one flow's page says nothing on another's. */}
      <OneFlow key={flow} id={flow} onHeard={setHeard} />
    </>
  );
}

function OneFlow({ id, onHeard }: { id: string; onHeard: (words: string) => void }) {
  const answer = useQuery(flowQuery(id));
  const live = useLive(answer);
  const { data } = answer;
  const unknown = useFailure(answer, id) === Code.NotFound;
  useSettings(); // How times are written.
  const pausing = usePausing(id);
  const mayRun = useMay("run");
  const mayOperate = useMay("operate");
  const needs = useId();
  const [triggering, setTriggering] = useState(false);
  const opener = useRef<HTMLButtonElement>(null);
  function onClose() {
    setTriggering(false);
    // The browser gives the focus back by itself only if the button had it: in Safari a click does not focus one.
    opener.current?.focus();
  }
  const crumbs = (
    <nav className="crumbs" aria-label="Breadcrumb">
      <Link to="/flows">Flows</Link>
    </nav>
  );
  // Once a server knows no such flow, its last answer is not shown any more.
  if (unknown || !data?.head || !data.flow) {
    return (
      <>
        {crumbs}
        <PageHead title={id} />
        <Unanswered
          unknown={
            unknown && (
              <>
                <strong>No flow is named {id}.</strong> None was published under this name.
              </>
            )
          }
        />
      </>
    );
  }
  const { flow, head } = data;
  const scheduled = flow.schedule?.kind.case !== undefined;
  // The servers have just said it, at the button.
  const denied = pausing.error !== null && isDenied(pausing.error);
  const offTrigger = live.stale || !mayRun;
  return (
    <>
      {crumbs}
      <PageHead
        title={id}
        live={live}
        under={
          <>
            {scheduled && !mayOperate && !denied && (
              <Needs id={`${needs}operate`} permission="operate">
                Pausing or resuming the schedule needs
              </Needs>
            )}
            {!mayRun && (
              <Needs id={`${needs}run`} permission="run">
                Triggering a run needs
              </Needs>
            )}
            <PauseNote flow={flow} pausing={pausing} id={denied ? `${needs}operate` : undefined} />
          </>
        }
      >
        <Active flow={flow} />
        <div className={scheduled ? "actions has-schedule" : "actions"}>
          <PauseButton
            flow={flow}
            pausing={pausing}
            stale={live.stale}
            needs={mayOperate ? undefined : `${needs}operate`}
          />
          {/* As on a run's page: nothing is started from data that is old. */}
          <Button
            ref={opener}
            variant="primary"
            aria-disabled={offTrigger}
            aria-describedby={mayRun ? undefined : `${needs}run`}
            className="aria-disabled:opacity-60"
            onClick={() => offTrigger || setTriggering(true)}
          >
            Trigger run
          </Button>
        </div>
      </PageHead>
      {triggering && <TriggerDialog flow={flow} page={data} onClose={onClose} />}
      <FlowFacts page={data} flow={flow} />
      <LastRuns flow={flow.id} head={head} ended={data.runs?.ended ?? []} stale={live.stale} onHeard={onHeard} />
      <Graph page={data} flow={flow} own={live} />
      <div className="columns">
        <Runs page={data} flow={flow} head={head} />
        <div className="stack">
          <Params page={data} />
          <Versions page={data} current={flow.version} />
        </div>
      </div>
      <Declared page={data} />
    </>
  );
}

const FlowFacts = ({ page, flow }: { page: FlowPage; flow: FlowRow }) => (
  <Facts label="Flow">
    <Fact name="Schedule">{scheduleWords(flow.schedule) || "none"}</Fact>
    <Fact name="Next due">
      <NextDue flow={flow} />
    </Fact>
    <Fact name="Pool">{flow.pool || "none"}</Fact>
    <Fact name="Runs at a time">{flow.maxActiveRuns}</Fact>
    <Fact name="Tasks at a time in a run">{page.maxActiveTasks}</Fact>
    <Fact name="Version" title={flow.version || undefined} mono={flow.version !== ""}>
      {shortVersion(flow.version) || "none activated"}
    </Fact>
  </Facts>
);

// The strip shows so many; the servers give no more.
const LAST = 50;

type LastRunsProps = {
  flow: string;
  head: Head;
  // The ended runs that the node lists for this flow.
  ended: RunRow[];
  // The node's answer is old.
  stale: boolean;
  onHeard: (words: string) => void;
};

// The flow's latest ended runs, from history. Where none is kept nothing is said, nor before any call of history has
// answered in this session; after that the place is held, and says that history is waited for.
function LastRuns({ flow, head, ended, stale, onHeard }: LastRunsProps) {
  const query = useQuery(recentRunsQuery(flow, LAST));
  const last = useLast();
  // A call that failed with no answer to show forgets why as soon as it is asked again.
  const [held, setHeld] = useState<Error>();
  if (query.error && query.error !== held) setHeld(query.error);
  const error = query.data ? query.error : (query.error ?? held ?? null);
  const status = kept({ data: query.data, error });
  // Before this page's own answer, what another call of history said.
  const heard = query.data ? undefined : historyHeard();
  const history = query.data?.history ?? heard;
  const rows = query.data?.runs ?? [];
  const gone = status === "silent" && serverWords(error) === undefined;
  const news = heardWords(status, gone, query.data?.history, stale ? undefined : head);
  useEffect(() => onHeard(news), [news, onHeard]);
  // The place is kept once history is known to be kept, so that the graph below does not move when the answer comes.
  if (status === "not kept" || (!query.data && (status === "kept" || (status === "waiting" && !heard)))) return null;
  const silent =
    status === "silent"
      ? silentWords(
          serverWords(error) === undefined,
          query.data?.history && lastGiven(query.data.history),
          "the last runs are not shown",
        )
      : undefined;
  let words = silent ?? "Waiting for history.";
  // Rows that history gave before it went silent stay, under what it is silent about. Their time is then not judged
  // again.
  // Only this page's own answer is a time that it gives.
  const listed = query.data && { last, ended };
  const time = (query.data && silent) || (history && upToWords(history, stale ? undefined : head, listed));
  if (query.data) {
    words =
      rows.length > 0
        ? `${stripWords(rows)} The latest ended ${formatTime(ms(rows[0].endedMs))}.`
        : "No run of this flow has ended, as far as history goes.";
  }
  return (
    <section aria-labelledby="last-runs">
      <div className="section-head">
        <h2 id="last-runs">Last runs</h2>
      </div>
      <RunStrip
        labelledby="last-runs"
        rows={rows}
        words={words}
        time={time}
        gaps={history && gapWords(history.gaps)}
        unseen={!query.data}
      />
    </section>
  );
}

// A run that has ended does not change.
const isOver = (page: RunPage | undefined) => page?.run !== undefined && !isUnfinished(page.run);

// `own`: how old the flow's page is, which says so itself.
function Graph({ page, flow, own }: { page: FlowPage; flow: FlowRow; own: Live }) {
  const { runs = [], ended: over = [] } = page.runs ?? {};
  const unfinished = ordered(runs, "newest");
  // The newest unfinished when the page opens, or the first to start after that. From then on only the person changes
  // it: not a newer run, nor the end of this one. Until there is one, the latest that ended. `null`: no run was chosen.
  const [chosen, setShown] = useState<RunRow | null>();
  const shown = chosen === null ? undefined : (chosen ?? unfinished.at(0) ?? over.at(0));
  if (chosen === undefined && unfinished.length > 0) setShown(unfinished[0]);
  // An answer that says the run is over is the last one: it is not asked for again, and so never counts as old, here or
  // in the top bar. Until the run's own answer says so it is asked for, whatever the flow's page lists.
  const answer = useQuery({
    ...runQuery(shown?.run ?? ""),
    enabled: ({ state }) => shown !== undefined && !isOver(state.data),
  });
  const failure = useFailure(answer, shown?.run ?? "");
  const asked = useLive(answer);
  const live = isOver(answer.data) ? own : asked;
  // The query keeps its last data when a later answer is an error. A run that the server does not know is not drawn from
  // it; after any other failure it is, standing still and with the time it is from.
  const run = failure === Code.NotFound ? undefined : answer.data;
  const listed = [...unfinished, ...over].some((each) => each.run === shown?.run);
  const going = shown && !listed ? [shown, ...unfinished] : unfinished;
  const words = (each: RunRow) => {
    const isShown = each.run === shown?.run;
    if (isShown && failure === Code.NotFound) return `${each.key}, no longer known`;
    const last = isShown ? run?.run : undefined;
    const kept = over.find((other) => other.run === each.run);
    if (kept) return `${each.key}, ${runState(kept).word.toLowerCase()}`;
    // It ended, and the flow's page does not list it so yet.
    if (last?.endedMs !== undefined) return `${each.key}, ended`;
    // Neither the flow's page nor the run's own answer says how it is now.
    if (isShown && !listed && (failure !== undefined || !run)) return `${each.key}, state not known`;
    return `${each.key}, ${runState(failure === undefined && last ? last : each).word.toLowerCase()}`;
  };
  const select = useId();
  const option = (each: RunRow) => (
    <option key={each.run} value={each.run}>
      {words(each)}
    </option>
  );
  const waiting = shown && !run && failure === undefined;
  let line: string | undefined;
  if (failure === Code.NotFound)
    line =
      "This server no longer knows this run: it ended before this server started, or this server no longer remembers it.";
  else if (waiting) line = "Waiting for this run's tasks.";
  else if (shown && !run) line = "This run's tasks could not be read.";
  else if (live.stale && !own.stale && run?.tasksKept)
    line = `These states have not been refreshed since ${formatTime(live.since)}.`;
  return (
    <section aria-labelledby="graph">
      <div className="section-head mb-0">
        <h2 id="graph">Graph</h2>
        {(going.length > 0 || over.length > 0) && (
          <div className="right pick">
            <label htmlFor={select}>As in run</label>
            <select
              id={select}
              value={shown?.run ?? ""}
              onChange={(event) =>
                setShown([...going, ...over].find((each) => each.run === event.target.value) ?? null)
              }
            >
              <option value="">No run</option>
              {going.map(option)}
              {over.length > 0 && <optgroup label="Ended">{over.map(option)}</optgroup>}
            </select>
          </div>
        )}
      </div>
      <Said reserved warn={!waiting}>
        {line}
      </Said>
      <Picture page={page} flow={flow} run={run} answeredAt={answer.dataUpdatedAt} frozen={live.still || own.stale} />
    </section>
  );
}

// A run is drawn from its own answer: it may be of an older version, with other tasks.
type PictureProps = {
  page: FlowPage;
  flow: FlowRow;
  run?: RunPage;
  answeredAt: number;
  frozen: boolean;
};
function Picture({ page, flow, run, answeredAt, frozen }: PictureProps) {
  const ofRun = run?.tasksKept ? run : undefined;
  const id = ofRun?.run?.run;
  const other = ofRun !== undefined && ofRun.version !== flow.version;
  // What the drawn version declares.
  const specs = new Map((other ? ofRun.specs : page.tasks).map((spec) => [spec.id, spec]));
  const declared = (id: string) => {
    const spec = specs.get(id);
    return spec && { kind: declaredAs(spec).kind, logic: logicOf(spec) };
  };
  const tasks: GraphTask[] = (ofRun?.tasks ?? page.tasks).map((task) => ({
    id: task.id,
    ...("state" in task && { state: task.state, attempt: task.attempt, remark: task.remark }),
    ...declared(task.id),
  }));
  const { edges, params } = ofRun ?? page;
  // The page's sheet is of the current version: a plate of another leads to the page of the run that is drawn.
  const { task: open } = useSearch({ from: "/flows/$flow" });
  if (tasks.length === 0) return <p className="sheet empty">This version has no tasks.</p>;
  return (
    <>
      <LazyGraph
        tasks={tasks}
        edges={edges}
        params={(other ? params : page.params).map(({ name, typeJson }) => ({ name, words: typeWords(typeJson) }))}
        run={id}
        leadsTo={other ? id : undefined}
        answeredAt={answeredAt}
        // Without a run there are no states that could be old.
        frozen={frozen && ofRun !== undefined}
      />
      {run && !run.tasksKept && (
        <p className="note">This run ended. This server no longer has its tasks, so no states are shown.</p>
      )}
      {other && (
        <>
          <p className="note">
            This run is of version {shortVersion(ofRun.version)} and not of the flow's current one. Its tasks are drawn
            as that version declares them, and open on the run's page.
          </p>
          {/* The table of declared tasks is the current version's: the lines of this run's picture, in words. */}
          <Waits label="What each task of this run waits for" tasks={tasks} edges={edges} />
        </>
      )}
      {open !== undefined && (
        <DeclaredSheet
          task={open}
          flow={flow.id}
          version={flow.version}
          declared={{ specs: page.tasks, params: page.params, edges: page.edges }}
          run={ofRun && !other && ofRun.tasks.some((task) => task.id === open) ? ofRun.run : undefined}
        />
      )}
    </>
  );
}

const Declared = ({ page: { tasks, edges } }: { page: FlowPage }) =>
  tasks.length > 0 && (
    <section aria-labelledby="declared">
      <div className="section-head">
        <h2 id="declared">
          Tasks as declared <span className="count">{tasks.length}</span>
        </h2>
      </div>
      <TaskTable tasks={tasks} edges={edges} />
    </section>
  );

function Runs({ page, flow, head }: { page: FlowPage; flow: FlowRow; head: Head }) {
  const { runs = [], ended = [] } = page.runs ?? {};
  // The strip's own answer: no further call is made.
  const recent = useQuery(recentRunsQuery(flow.id, LAST));
  // The page lists only so many; its flow's row counts them all.
  const total = Math.max(runs.length, flow.queued + flow.running);
  const runsLeftOut = total - runs.length;
  const linked = useLinked();
  return (
    <div className="stack">
      <section aria-labelledby="unfinished">
        <div className="section-head">
          <h2 id="unfinished">
            Unfinished runs <span className="count">{total}</span>
          </h2>
        </div>
        {total > 0 ? (
          <Board
            overview={create(OverviewSchema, { runs, runsLeftOut })}
            now={head.nowMs}
            rows={ordered(runs, "attention")}
            linked={linked}
            where="here"
            ofFlow
          />
        ) : (
          <p className="sheet empty">No run of this flow is unfinished.</p>
        )}
      </section>
      <EndedTable
        rows={ended}
        node={head.node}
        linked={linked}
        ofFlow
        older={recent.data !== undefined && kept(recent) !== "not kept"}
        none={`None of the ended runs that ${nodeName(head.node)} lists is of this flow.`}
      />
    </div>
  );
}

const Params = ({ page: { params, paramsJson } }: { page: FlowPage }) => (
  <section aria-labelledby="params">
    <div className="section-head">
      <h2 id="params">
        Parameters <span className="count">{params.length}</span>
      </h2>
    </div>
    {params.length > 0 ? (
      <ul className="sheet list">
        {params.map((param) => {
          const { fallback, required } = paramField(param);
          return (
            <li key={param.name}>
              <div className="line">
                <span className="name">{param.name}</span>
                <span className="figure">
                  {required ? "required" : fallback === undefined ? "optional" : `default ${fallback || "empty text"}`}
                </span>
              </div>
              <p className="why">{typeWords(param.typeJson)}</p>
            </li>
          );
        })}
      </ul>
    ) : (
      <p className="sheet empty break-words">
        {onlySchema(params, paramsJson)
          ? `The parameters cannot be listed one by one. As published: ${paramsJson}`
          : "This flow takes no parameters."}
      </p>
    )}
  </section>
);

const Versions = ({ page: { versions }, current }: { page: FlowPage; current: string }) => (
  <section aria-labelledby="versions">
    <div className="section-head">
      <h2 id="versions">
        Versions <span className="count">{versions.length}</span>
      </h2>
    </div>
    <ul className="sheet versions">
      {versions.map((version) => (
        <li key={version} title={version}>
          {shortVersion(version)} {version === current && <b>current</b>}
        </li>
      ))}
    </ul>
  </section>
);
