// One run: what it is, its tasks against the clock, in a table and as a graph, and "Cancel run".
import { Code } from "@connectrpc/connect";
import { useMutation, useQuery } from "@tanstack/react-query";
import { Link, useLocation, useNavigate, useParams, useRouter } from "@tanstack/react-router";
import { useEffect, useMemo, useState } from "react";
import { flowQuery, queryClient, runQuery } from "../api/client";
import { formatTime, ms } from "../api/clock";
import { useFailure } from "../api/failure";
import { shortVersion, taskState } from "../api/flow";
import { isRunId, isUnfinished, paramWords, runState } from "../api/run";
import { useSettings } from "../api/settings";
import { Remark } from "../components/Board";
import { CancelRun } from "../components/CancelRun";
import { LaneClock } from "../components/Clock";
import { Fact, Facts } from "../components/Facts";
import { LazyGraph } from "../components/LazyGraph";
import { type Linked, useLinked, useLinkedRow } from "../components/linked";
import { PageHead, useOpener } from "../components/PageHead";
import { Said } from "../components/Said";
import { StateMark } from "../components/StateMark";
import { upstreamWords } from "../components/TaskTable";
import { Time } from "../components/Time";
import { TriggerDialog } from "../components/TriggerDialog";
import { Unanswered } from "../components/Unanswered";
import { Button } from "../components/ui/button";
import { Body, Cell, ColumnHead, Head, Row, Table } from "../components/ui/table";
import { type FlowPage, type RunPage, type RunRow, RunState, type TaskRow, TaskState } from "../gen/console_pb";

export function Run() {
  const { run } = useParams({ from: "/runs/$run" });
  // What was asked or said on one run's page says nothing on another's.
  return <OneRun key={run} id={run} />;
}

function OneRun({ id }: { id: string }) {
  const named = isRunId(id);
  const answer = useQuery({ ...runQuery(id), enabled: named });
  const failure = useFailure(answer, id);
  useSettings(); // How times are written.
  const { data } = answer;
  const row = data?.head && data.run;
  const unknown = !named || failure === Code.NotFound;
  // The query keeps its last data when a later answer is an error. That is shown as old, or not at all.
  const shown = row && !unknown;
  const stale = failure !== undefined;
  // Of a run whose tasks are gone the servers keep its id, how it ended and when, and nothing else.
  const whole = shown && data.tasksKept;
  return (
    <>
      {whole && (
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
      )}
      <PageHead title={whole ? `${row.flow}, run ${row.key}` : `Run ${id}`}>
        {shown && <StateMark {...runState(row)} />}
        {/* Also there when the run no longer is: a dialog that is open stays until the person closes it. */}
        {row && (
          <div className="actions">
            <TriggerAnother flow={row.flow} gone={!whole} stale={stale} />
            <CancelRun row={row} gone={unknown} stale={stale} />
          </div>
        )}
      </PageHead>
      <Note run={id} />
      <Said>{shown && stale && `This run could not be refreshed since ${formatTime(ms(data.head?.nowMs))}.`}</Said>
      {whole ? (
        <>
          {/* A remark about a task stands in the task's row. */}
          {!row.task && row.remark && (
            <p className="summary mb-4">
              <Remark row={row} />
            </p>
          )}
          <RunFacts page={data} row={row} />
          <Tasks page={data} row={row} answeredAt={answer.dataUpdatedAt} stale={stale} />
        </>
      ) : shown ? (
        <>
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
      ) : (
        <Unanswered
          unknown={
            unknown && `This server knows no run ${id}: it never existed, or it ended before this server started.`
          }
        />
      )}
    </>
  );
}

// Long enough for a screen reader to have seen the empty line, which comes with the page.
const HEARD = 100;

// What the page before had to say, such as that the key already had a run. Taken out of the history, so that a reload
// or a way back does not say it again.
function Note({ run }: { run: string }) {
  const { state, hash } = useLocation();
  const navigate = useNavigate();
  const [note, setNote] = useState("");
  useEffect(() => {
    const said = state.note;
    if (!said) return;
    const timer = setTimeout(() => {
      setNote(said);
      void navigate({ to: "/runs/$run", params: { run }, hash, state: {}, replace: true, resetScroll: false });
    }, HEARD);
    return () => clearTimeout(timer);
  }, [state.note, run, hash, navigate]);
  return <Said>{note}</Said>;
}

function TriggerAnother({ flow, gone, stale }: { flow: string; gone: boolean; stale: boolean }) {
  // What the dialog was opened with. Asked for once per click, so that no later answer opens it.
  const [page, setPage] = useState<FlowPage>();
  const [opener, giveBack] = useOpener();
  const { mutate, isPending, isError } = useMutation({
    mutationFn: () => queryClient.fetchQuery(flowQuery(flow)),
    onSuccess: setPage,
  });
  function onClose() {
    setPage(undefined);
    giveBack();
  }
  const off = isPending || stale;
  return (
    <>
      <span role="status" className={isError ? "self-center text-ink-2 text-sm" : "sr-only"}>
        {isError && `The parameters of ${flow} could not be asked for.`}
      </span>
      {!gone && (
        <Button ref={opener} aria-disabled={off} className="aria-disabled:opacity-60" onClick={() => off || mutate()}>
          <svg viewBox="0 0 14 14" aria-hidden="true">
            <path d="M4 2.6v8.8L11.2 7z" fill="none" stroke="currentColor" strokeWidth="1.5" strokeLinejoin="round" />
          </svg>
          {isPending ? "Opening" : "Trigger another run"}
        </Button>
      )}
      {page?.flow && <TriggerDialog flow={page.flow} page={page} onClose={onClose} />}
    </>
  );
}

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

// A task that succeeded or failed has spans, unless the servers dropped them: they keep only so many of a run. One that
// was cancelled may never have started, and the answer does not say which.
const lost = ({ state, spans }: TaskRow) =>
  spans.length === 0 && (state === TaskState.SUCCEEDED || state === TaskState.FAILED);

type TasksProps = { page: RunPage; row: RunRow; answeredAt: number; stale: boolean };
function Tasks({ page, row, answeredAt, stale }: TasksProps) {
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
  if (tasks.length === 0) {
    const why = isUnfinished(row) ? "This run has no tasks yet." : "This run ended before it started any task.";
    return <p className="sheet empty mt-9">{why}</p>;
  }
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
        frozen={stale}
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
        <LazyGraph
          failed="The graph could not be loaded."
          tasks={tasks}
          edges={edges}
          run={run}
          answeredAt={answeredAt}
          frozen={stale}
        />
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
  const router = useRouter();
  useEffect(() => {
    if (!hash.startsWith("task-")) return;
    const goTo = () => {
      const row = document.getElementById(hash);
      row?.scrollIntoView({ block: "center" });
      row?.focus({ preventScroll: true });
    };
    // On load the row comes later than the router looks for it, with the first answer.
    goTo();
    // A link to where the address already is changes nothing here, but the router resolves it again.
    return router.subscribe("onResolved", goTo);
  }, [hash, router]);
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
