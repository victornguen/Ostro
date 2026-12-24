// One run: what it is, its tasks against the clock, in a table and as a graph, and "Cancel run".
import { Code, ConnectError } from "@connectrpc/connect";
import { useQuery } from "@tanstack/react-query";
import { CatchBoundary, Link, useLocation, useNavigate, useParams } from "@tanstack/react-router";
import { lazy, type ReactNode, Suspense, useEffect, useMemo, useRef, useState } from "react";
import { flowQuery, runQuery } from "../api/client";
import { ms } from "../api/clock";
import { shortVersion, taskState } from "../api/flow";
import { isUnfinished, paramWords, runState } from "../api/run";
import { useSettings } from "../api/settings";
import { Remark } from "../components/Board";
import { CancelRun } from "../components/CancelRun";
import { LaneClock } from "../components/Clock";
import { type Linked, useLinked, useLinkedRow } from "../components/linked";
import { PageHead } from "../components/PageHead";
import { StateMark } from "../components/StateMark";
import { upstreamWords } from "../components/TaskTable";
import { Time } from "../components/Time";
import { TriggerDialog } from "../components/TriggerDialog";
import { Unanswered } from "../components/Unanswered";
import { Button } from "../components/ui/button";
import { Body, Cell, ColumnHead, Head, Row, Table } from "../components/ui/table";
import { type RunPage, type RunRow, RunState, type TaskRow, TaskState } from "../gen/console_pb";

// Only pages that draw a graph pay for its library.
const FlowGraph = lazy(() => import("../components/FlowGraph").then((module) => ({ default: module.FlowGraph })));

export function Run() {
  const { run } = useParams({ from: "/runs/$run" });
  // What was asked or said on one run's page says nothing on another's.
  return <OneRun key={run} id={run} />;
}

function OneRun({ id }: { id: string }) {
  const { data, error, dataUpdatedAt } = useQuery(runQuery(id));
  useSettings(); // How times are written.
  // Kept: the query forgets its error each time it asks again.
  const [unknown, setUnknown] = useState(false);
  const refused = !data && error && ConnectError.from(error).code === Code.NotFound;
  if (refused && !unknown) setUnknown(true);
  if (data && unknown) setUnknown(false);
  if (!data?.head || !data.run) {
    return (
      <>
        <PageHead title={`Run ${id}`} />
        {unknown ? (
          <p className="sheet empty">
            This server knows no run {id}: it never existed, or it ended before this server started.
          </p>
        ) : (
          <Unanswered />
        )}
      </>
    );
  }
  const { run: row } = data;
  // Of a run whose tasks are gone the servers keep its id, how it ended and when, and nothing else.
  if (!data.tasksKept) {
    return (
      <>
        <PageHead title={`Run ${id}`}>
          <StateMark {...runState(row)} />
        </PageHead>
        <Facts label="Run">
          <Fact name="Run">{id}</Fact>
          <Fact name="Ended">
            <Time at={row.endedMs} />
          </Fact>
        </Facts>
        <p className="sheet empty mt-9">
          <strong>This run ended.</strong> Its tasks are not kept yet.
        </p>
      </>
    );
  }
  return (
    <>
      <nav className="crumbs" aria-label="Breadcrumb">
        <Link to="/flows">Flows</Link> /{" "}
        <Link to="/flows/$flow" params={{ flow: row.flow }}>
          {row.flow}
        </Link>{" "}
        /{" "}
        <Link to="/runs" search={{ flow: row.flow }}>
          runs
        </Link>
      </nav>
      <PageHead title={`${row.flow}, run ${row.key}`}>
        <StateMark {...runState(row)} />
        <div className="actions">
          <TriggerAnother flow={row.flow} />
          <CancelRun row={row} />
        </div>
      </PageHead>
      <Note run={id} />
      {/* A remark about a task stands in the task's row. */}
      {!row.task && row.remark && (
        <p className="summary mb-4">
          <Remark row={row} />
        </p>
      )}
      <RunFacts page={data} row={row} />
      <Tasks page={data} row={row} answeredAt={dataUpdatedAt} />
    </>
  );
}

// What the page before had to say, such as that the key already had a run. Taken out of the history, so that a reload
// or a way back does not say it again.
function Note({ run }: { run: string }) {
  const { state, hash } = useLocation();
  const navigate = useNavigate();
  const [note, setNote] = useState("");
  useEffect(() => {
    if (!state.note) return;
    setNote(state.note);
    void navigate({ to: "/runs/$run", params: { run }, hash, state: {}, replace: true, resetScroll: false });
  }, [state.note, run, hash, navigate]);
  // There before it has something to say: only then is it read out.
  return (
    <p role="status" className={note ? "summary mb-4" : "sr-only"}>
      {note}
    </p>
  );
}

function TriggerAnother({ flow }: { flow: string }) {
  const [open, setOpen] = useState(false);
  const opener = useRef<HTMLButtonElement>(null);
  function onClose() {
    setOpen(false);
    opener.current?.focus();
  }
  const { data, errorUpdateCount, refetch } = useQuery({ ...flowQuery(flow), enabled: open });
  return (
    <>
      {open && !data && errorUpdateCount > 0 && (
        <span role="status" className="self-center text-ink-2 text-sm">
          The parameters of {flow} could not be asked for.
        </span>
      )}
      <Button ref={opener} onClick={() => (open ? void refetch() : setOpen(true))}>
        <svg viewBox="0 0 14 14" aria-hidden="true">
          <path d="M4 2.6v8.8L11.2 7z" fill="none" stroke="currentColor" strokeWidth="1.5" strokeLinejoin="round" />
        </svg>
        Trigger another run
      </Button>
      {open && data?.flow && <TriggerDialog flow={data.flow} page={data} onClose={onClose} />}
    </>
  );
}

const Facts = ({ label, children }: { label: string; children: ReactNode }) => (
  <section aria-label={label}>
    <dl className="sheet facts">{children}</dl>
  </section>
);

const Fact = ({ name, children, title }: { name: string; children: ReactNode; title?: string }) => (
  <div>
    <dt>{name}</dt>
    <dd title={title}>{children}</dd>
  </div>
);

const TRIGGERS: Record<string, string> = { manual: "by hand", schedule: "by schedule" };

const RunFacts = ({ page, row }: { page: RunPage; row: RunRow }) => (
  <Facts label="Run">
    <Fact name="Run">{row.run}</Fact>
    <Fact name="Version" title={page.version}>
      {shortVersion(page.version)}
    </Fact>
    <Fact name="Triggered">{TRIGGERS[page.trigger] ?? page.trigger}</Fact>
    {page.partition !== undefined && <Fact name="Partition">{page.partition}</Fact>}
    <Fact name="Created">
      <Time at={row.createdMs} />
    </Fact>
    <Fact name="Started">
      {row.state === RunState.QUEUED ? <span className="muted">not yet</span> : <Time at={row.startedMs} />}
    </Fact>
    {!isUnfinished(row) && (
      <Fact name="Ended">
        <Time at={row.endedMs} />
      </Fact>
    )}
    <Fact name="Parameters">{paramWords(page.paramsJson) || <span className="muted">none</span>}</Fact>
  </Facts>
);

// A task that was tried has spans, unless the servers dropped them: they keep only so many of a run.
function lost({ state, attempt, spans }: TaskRow): boolean {
  if (spans.length > 0) return false;
  return state === TaskState.SUCCEEDED || state === TaskState.FAILED || (state === TaskState.CANCELLED && attempt > 0);
}

function Tasks({ page, row, answeredAt }: { page: RunPage; row: RunRow; answeredAt: number }) {
  const { head, tasks, edges } = page;
  const linked = useLinked();
  const { run } = row;
  const lanes = useMemo(
    () =>
      tasks.map((task) => ({
        id: task.id,
        name: task.id,
        word: taskState(task).word,
        task: task.id,
        label: (
          <Link className="run-link" to="/runs/$run" params={{ run }} hash={`task-${task.id}`} title={task.id}>
            <span className="flow">{task.id}</span>
          </Link>
        ),
        row: task,
        empty: lost(task) ? "Attempts not kept" : undefined,
      })),
    [tasks, run],
  );
  if (!head) return null;
  if (tasks.length === 0) return <p className="sheet empty mt-9">This run ended before it started any task.</p>;
  const upstream = upstreamWords(edges);
  return (
    <>
      <LaneClock
        title="Tasks against the clock"
        about="A picture of the run over time, one row per task. The table below says in text where each task is and why."
        column="Task"
        head={head}
        rows={lanes}
        linked={linked}
        endedAt={isUnfinished(row) ? undefined : ms(row.endedMs)}
      />
      <section aria-labelledby="tasks">
        <div className="section-head">
          <h2 id="tasks">
            Tasks <span className="count">{tasks.length}</span>
          </h2>
        </div>
        <TaskRows tasks={tasks} linked={linked} />
      </section>
      <section aria-labelledby="graph">
        <div className="section-head">
          <h2 id="graph">Graph</h2>
        </div>
        <div className="sheet">
          <CatchBoundary
            getResetKey={() => "graph"}
            errorComponent={() => <p className="empty">The graph could not be loaded.</p>}
          >
            <Suspense fallback={<p className="empty graph-wait">Drawing the graph.</p>}>
              <FlowGraph tasks={tasks} edges={edges} run={run} answeredAt={answeredAt} />
            </Suspense>
          </CatchBoundary>
        </div>
        {/* The lines of the picture, for who does not see it. */}
        <ul className="sr-only" aria-label="What each task waits for">
          {tasks.map(({ id }) => (
            <li key={id}>
              {id}: {upstream.get(id) ? `after ${upstream.get(id)}` : "waits for no task"}
            </li>
          ))}
        </ul>
        <p className="note">Task output is not shown yet: it stays on the agent that ran the task.</p>
      </section>
    </>
  );
}

function TaskRows({ tasks, linked }: { tasks: TaskRow[]; linked: Linked }) {
  const { hash } = useLocation();
  // The router looks for the row when the address changes, and on load the row comes later, with the first answer.
  useEffect(() => {
    if (!hash.startsWith("task-")) return;
    const row = document.getElementById(hash);
    row?.scrollIntoView({ block: "center" });
    row?.focus({ preventScroll: true });
  }, [hash]);
  return (
    <div className="sheet">
      <Table className="board">
        <Head>
          <Row>
            <ColumnHead>Task</ColumnHead>
            <ColumnHead>State</ColumnHead>
            <ColumnHead>Attempt</ColumnHead>
            <ColumnHead>Agent</ColumnHead>
            <ColumnHead>Since</ColumnHead>
            <ColumnHead>Remark</ColumnHead>
          </Row>
        </Head>
        <Body>
          {tasks.map((task) => (
            <OneTask key={task.id} task={task} linked={linked} marked={hash === `task-${task.id}`} />
          ))}
        </Body>
      </Table>
    </div>
  );
}

const times = (count: number) => (count === 1 ? "1 time" : `${count} times`);

function failures({ userFailures, platformFailures }: TaskRow): string {
  const parts = [
    userFailures > 0 && `${times(userFailures)} in its own code`,
    platformFailures > 0 && `${times(platformFailures)} through the platform`,
  ].filter(Boolean);
  return parts.length > 0 ? `Failed ${parts.join(" and ")}.` : "";
}

function OneTask({ task, linked, marked }: { task: TaskRow; linked: Linked; marked: boolean }) {
  const { id, attempt, most, agent, sinceMs } = task;
  const { lit, handlers } = useLinkedRow(linked, id);
  const failed = failures(task);
  const none = <span className="muted">none</span>;
  return (
    <Row
      id={`task-${id}`}
      // The address may lead here, and the keyboard then goes on from here.
      tabIndex={-1}
      aria-current={marked || undefined}
      className={lit ? "is-linked" : undefined}
      {...handlers}
    >
      <Cell className="task-name">{id}</Cell>
      <Cell>
        <StateMark {...taskState(task)} />
      </Cell>
      <Cell data-label="Attempt">
        {/* Failures of the platform do not count towards `most`, so there may be more attempts than that. */}
        {attempt === 0 ? none : attempt > most ? attempt : `${attempt} of ${most}`}
      </Cell>
      <Cell data-label="Agent">{agent || none}</Cell>
      <Cell data-label="Since">
        <Time at={sinceMs} />
      </Cell>
      <Cell className="remark">
        <Remark row={task} />
        {failed && <span className="when failures"> {failed}</span>}
      </Cell>
    </Row>
  );
}
