// One flow: its graph with the states of a run, what it declares, its runs, and "Trigger run".
import { create } from "@bufbuild/protobuf";
import { Code, ConnectError } from "@connectrpc/connect";
import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { CatchBoundary, useParams } from "@tanstack/react-router";
import { lazy, type ReactNode, Suspense, useId, useState } from "react";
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

function OneFlow({ id }: { id: string }) {
  const { data, error } = useQuery(flowQuery(id));
  useSettings(); // How times are written.
  // Kept: the query forgets its error each time it asks again.
  const [unknown, setUnknown] = useState(false);
  const refused = !data && error && ConnectError.from(error).code === Code.NotFound;
  if (refused && !unknown) setUnknown(true);
  if (data && unknown) setUnknown(false);
  const [triggering, setTriggering] = useState(false);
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
          <Button variant="primary" onClick={() => setTriggering(true)}>
            Trigger run
          </Button>
        </div>
      </PageHead>
      {triggering && <TriggerDialog flow={flow} page={data} onClose={() => setTriggering(false)} />}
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
  const unfinished = ordered(page.runs?.runs ?? [], "newest");
  const [picked, setPicked] = useState<string>();
  // The run last shown stays when it ends, so that its last states are seen and not taken away.
  const [latest, setLatest] = useState<RunRow>();
  const newest = unfinished.at(0);
  if (newest && newest.run !== latest?.run) setLatest(newest);
  const shown = picked ?? (newest ?? latest)?.run;
  const answer = useQuery({
    ...runQuery(shown ?? ""),
    enabled: shown !== undefined,
    placeholderData: keepPreviousData,
  });
  const run = shown === undefined ? undefined : answer.data;
  const row = run?.run;
  const choices = row && !unfinished.some((each) => each.run === row.run) ? [row, ...unfinished] : unfinished;
  const select = useId();
  // Drawn once the states are known: a plain graph that then takes on its states would look like a change. The count,
  // since the error itself goes away each time the page asks again.
  const missing = shown !== undefined && !run;
  const waiting = missing && answer.errorUpdateCount === 0;
  return (
    <section aria-labelledby="tasks">
      <div className="section-head">
        <h2 id="tasks">
          Tasks <span className="count">{(run?.tasksKept ? run : page).tasks.length}</span>
        </h2>
        {choices.length > 0 && (
          <div className="right pick">
            <label htmlFor={select}>As in run</label>
            <select id={select} value={shown} onChange={(event) => setPicked(event.target.value)}>
              {choices.map((each) => (
                <option key={each.run} value={each.run}>
                  {each.key}, {runState(each).word.toLowerCase()}
                </option>
              ))}
            </select>
          </div>
        )}
      </div>
      {waiting ? (
        <p className="sheet empty">Waiting for the run's tasks.</p>
      ) : (
        <Picture page={page} flow={flow} run={run} />
      )}
      {missing && !waiting && <p className="note">The states of this run could not be asked for.</p>}
    </section>
  );
}

// A run is drawn from its own answer: it may be of an older version, with other tasks.
function Picture({ page, flow, run }: { page: FlowPage; flow: FlowRow; run?: RunPage }) {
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
            <FlowGraph tasks={tasks} edges={edges} run={id} />
          </Suspense>
        </CatchBoundary>
      </div>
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
