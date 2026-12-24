// One flow: its graph with the states of a run, what it declares, its runs, and "Trigger run".
import { create } from "@bufbuild/protobuf";
import { Code, ConnectError } from "@connectrpc/connect";
import { useQuery } from "@tanstack/react-query";
import { CatchBoundary, useParams } from "@tanstack/react-router";
import { lazy, type ReactNode, Suspense, useId, useRef, useState } from "react";
import { flowQuery, runQuery } from "../api/client";
import { scheduleWords, shortVersion } from "../api/flow";
import { onlySchema, paramField, typeWords } from "../api/params";
import { ordered, runState } from "../api/run";
import { useSettings } from "../api/settings";
import { Board } from "../components/Board";
import { EndedTable } from "../components/EndedTable";
import type { GraphTask } from "../components/FlowGraph";
import { useLinked } from "../components/linked";
import { NextDue } from "../components/NextDue";
import { PageHead } from "../components/PageHead";
import { TaskTable } from "../components/TaskTable";
import { TriggerDialog } from "../components/TriggerDialog";
import { Unanswered } from "../components/Unanswered";
import { Button } from "../components/ui/button";
import { type FlowPage, type FlowRow, type Head, OverviewSchema, type RunPage, type RunRow } from "../gen/console_pb";
import { Active } from "./flows";

// Only pages that draw a graph pay for its library.
const FlowGraph = lazy(() => import("../components/FlowGraph").then((module) => ({ default: module.FlowGraph })));

export function Flow() {
  const { flow } = useParams({ from: "/flows/$flow" });
  // What was chosen on one flow's page says nothing on another's.
  return <OneFlow key={flow} id={flow} />;
}

// The code of a query's latest answer, if that was an error. Kept, since a query without data forgets its error each
// time it asks again.
function useFailure({ error, isSuccess }: { error: Error | null; isSuccess: boolean }, of: string): Code | undefined {
  const [kept, setKept] = useState<{ of: string; code?: Code }>({ of });
  let code = kept.of === of && !isSuccess ? kept.code : undefined;
  if (error) code = ConnectError.from(error).code;
  if (kept.of !== of || kept.code !== code) setKept({ of, code });
  return code;
}

function OneFlow({ id }: { id: string }) {
  const answer = useQuery(flowQuery(id));
  const { data } = answer;
  const unknown = useFailure(answer, id) === Code.NotFound;
  useSettings(); // How times are written.
  const [triggering, setTriggering] = useState(false);
  const opener = useRef<HTMLButtonElement>(null);
  function onClose() {
    setTriggering(false);
    // The browser gives the focus back by itself only if the button had it: in Safari a click does not focus one.
    opener.current?.focus();
  }
  if (!data?.head || !data.flow) {
    return (
      <>
        <PageHead title={id} />
        {unknown ? (
          <p className="sheet empty">
            <strong>No flow is named {id}.</strong> None was published under this name.
          </p>
        ) : (
          <Unanswered />
        )}
      </>
    );
  }
  const { flow, head } = data;
  return (
    <>
      <PageHead title={id}>
        <Active flow={flow} />
        <div className="actions">
          <Button ref={opener} variant="primary" onClick={() => setTriggering(true)}>
            Trigger run
          </Button>
        </div>
      </PageHead>
      {triggering && <TriggerDialog flow={flow} page={data} onClose={onClose} />}
      <Facts page={data} flow={flow} />
      <Tasks page={data} flow={flow} />
      <div className="columns">
        <Runs page={data} head={head} />
        <div className="stack">
          <Params page={data} />
          <Versions page={data} current={flow.version} />
        </div>
      </div>
    </>
  );
}

const Fact = ({ name, children, title }: { name: string; children: ReactNode; title?: string }) => (
  <div>
    <dt>{name}</dt>
    <dd title={title}>{children}</dd>
  </div>
);

const Facts = ({ page, flow }: { page: FlowPage; flow: FlowRow }) => (
  <section aria-label="Flow">
    <dl className="sheet facts">
      <Fact name="Schedule">{scheduleWords(flow.schedule) || "none"}</Fact>
      <Fact name="Next due">
        <NextDue flow={flow} />
      </Fact>
      <Fact name="Pool">{flow.pool || "none"}</Fact>
      <Fact name="Runs at a time">{flow.maxActiveRuns}</Fact>
      <Fact name="Tasks at a time in a run">{page.maxActiveTasks}</Fact>
      <Fact name="Version" title={flow.version || undefined}>
        {shortVersion(flow.version) || "none activated"}
      </Fact>
    </dl>
  </section>
);

function Tasks({ page, flow }: { page: FlowPage; flow: FlowRow }) {
  const { runs = [], ended = [] } = page.runs ?? {};
  const unfinished = ordered(runs, "newest");
  // The newest when the page opens, or the first to start after that. From then on only the person changes it: not a
  // newer run, nor the end of this one.
  const [chosen, setShown] = useState<RunRow>();
  const shown = chosen ?? unfinished.at(0);
  if (shown && !chosen) setShown(shown);
  const answer = useQuery({ ...runQuery(shown?.run ?? ""), enabled: shown !== undefined });
  const failure = useFailure(answer, shown?.run ?? "");
  // The query keeps its last data when a later answer is an error. Drawn, that would be old states that look live.
  const run = failure === undefined ? answer.data : undefined;
  const listed = unfinished.some((each) => each.run === shown?.run);
  const choices = shown && !listed ? [shown, ...unfinished] : unfinished;
  const words = (each: RunRow) => {
    const isShown = each.run === shown?.run;
    if (isShown && failure === Code.NotFound) return `${each.key}, no longer known`;
    const last = isShown ? answer.data?.run : undefined;
    const over = last?.endedMs !== undefined || ended.some((other) => other.run === each.run);
    if (over) return `${each.key}, ended`;
    // Neither the flow's page nor the run's own answer says how it is now.
    if (isShown && !listed && !run) return `${each.key}, state not known`;
    return `${each.key}, ${runState(run && last ? last : each).word.toLowerCase()}`;
  };
  const select = useId();
  let note: string | undefined;
  if (failure === Code.NotFound) note = "This server no longer knows this run: it ended before this server started.";
  else if (failure !== undefined) note = "This run's tasks could not be read.";
  else if (shown && !run) note = "Waiting for this run's tasks.";
  return (
    <section aria-labelledby="tasks">
      <div className="section-head">
        <h2 id="tasks">
          Tasks <span className="count">{(run?.tasksKept ? run : page).tasks.length}</span>
        </h2>
        {choices.length > 0 && (
          <div className="right pick">
            <label htmlFor={select}>As in run</label>
            <select
              id={select}
              value={shown?.run}
              onChange={(event) => setShown(choices.find((each) => each.run === event.target.value))}
            >
              {choices.map((each) => (
                <option key={each.run} value={each.run}>
                  {words(each)}
                </option>
              ))}
            </select>
          </div>
        )}
      </div>
      <Picture page={page} flow={flow} run={run} answeredAt={answer.dataUpdatedAt} note={note} />
    </section>
  );
}

// A run is drawn from its own answer: it may be of an older version, with other tasks.
type PictureProps = { page: FlowPage; flow: FlowRow; run?: RunPage; answeredAt: number; note?: string };
function Picture({ page, flow, run, answeredAt, note }: PictureProps) {
  const ofRun = run?.tasksKept ? run : undefined;
  const id = ofRun?.run?.run;
  const other = ofRun !== undefined && ofRun.version !== flow.version;
  const kinds = new Map(other ? [] : page.tasks.map((task) => [task.id, task.kind]));
  const tasks: GraphTask[] = ofRun
    ? ofRun.tasks.map(({ id, state, attempt, remark }) => ({ id, state, attempt, remark, kind: kinds.get(id) }))
    : page.tasks.map(({ id, kind }) => ({ id, kind }));
  const { edges } = ofRun ?? page;
  if (tasks.length === 0) return <p className="sheet empty">This version has no tasks.</p>;
  return (
    <>
      <div className="sheet">
        <CatchBoundary
          getResetKey={() => "graph"}
          errorComponent={() => <p className="empty">The graph could not be loaded. The table below says the same.</p>}
        >
          <Suspense fallback={<p className="empty graph-wait">Drawing the graph.</p>}>
            <FlowGraph tasks={tasks} edges={edges} run={id} answeredAt={answeredAt} />
          </Suspense>
        </CatchBoundary>
      </div>
      {note && (
        <p className="note" role="status">
          {note}
        </p>
      )}
      {run && !run.tasksKept && (
        <p className="note">This run ended. Its tasks are not kept yet, so no states are shown.</p>
      )}
      {other && (
        <p className="note">
          This run is of version {shortVersion(ofRun.version)} and not of the flow's current one, so the kinds of its
          tasks are not known here.
        </p>
      )}
      <div className="task-table">
        <TaskTable tasks={tasks} edges={edges} run={id} />
      </div>
    </>
  );
}

function Runs({ page, head }: { page: FlowPage; head: Head }) {
  const { runs = [], ended = [] } = page.runs ?? {};
  const linked = useLinked();
  return (
    <div className="stack">
      <section aria-labelledby="unfinished">
        <div className="section-head">
          <h2 id="unfinished">
            Unfinished runs <span className="count">{runs.length}</span>
          </h2>
        </div>
        {runs.length > 0 ? (
          <Board overview={create(OverviewSchema, { runs })} rows={ordered(runs, "attention")} linked={linked} />
        ) : (
          <p className="sheet empty">No run of this flow is unfinished.</p>
        )}
      </section>
      <section aria-labelledby="ended">
        <div className="section-head">
          <h2 id="ended">
            Ended recently <span className="count">{ended.length}</span>
          </h2>
        </div>
        {ended.length > 0 ? (
          <EndedTable rows={ended} head={head} />
        ) : (
          <>
            <p className="sheet empty">No run of this flow has ended since {head.node} began to follow the journal.</p>
            <p className="note">Older runs are not kept yet.</p>
          </>
        )}
      </section>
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
