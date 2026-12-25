// One run: what it is, its tasks against the clock, in a table and as a graph, and "Cancel run".
import { Code, ConnectError } from "@connectrpc/connect";
import { useMutation, useQuery } from "@tanstack/react-query";
import { Link, useLocation, useNavigate, useParams, useRouter } from "@tanstack/react-router";
import { useEffect, useMemo, useState } from "react";
import { flowQuery, queryClient, runQuery } from "../api/client";
import { formatTime, ms } from "../api/clock";
import { useFailure } from "../api/failure";
import { shortVersion, taskState } from "../api/flow";
import { useLive } from "../api/live";
import { retriedText, taskRemark } from "../api/remark";
import { isRunId, isUnfinished, paramWords, reasonLine, runState } from "../api/run";
import { useSettings } from "../api/settings";
import { Remark } from "../components/Board";
import { CancelRun } from "../components/CancelRun";
import { LaneClock } from "../components/Clock";
import { Copy } from "../components/Copy";
import { Fact, Facts } from "../components/Facts";
import { LazyGraph } from "../components/LazyGraph";
import { type Linked, useLinked, useLinkedRow } from "../components/linked";
import { PageHead, useOpener } from "../components/PageHead";
import { Said } from "../components/Said";
import { StateMark } from "../components/StateMark";
import { Waits } from "../components/TaskTable";
import { Since, Time, Took } from "../components/Time";
import { TriggerDialog } from "../components/TriggerDialog";
import { Unanswered } from "../components/Unanswered";
import { Button } from "../components/ui/button";
import { Body, Cell, ColumnHead, Head, Row, Table } from "../components/ui/table";
import {
  type FlowPage,
  type RunPage,
  type RunRow,
  RunState,
  SpanKind,
  type TaskRow,
  TaskState,
} from "../gen/console_pb";

export function Run() {
  const { run } = useParams({ from: "/runs/$run" });
  // What was asked or said on one run's page says nothing on another's.
  return <OneRun key={run} id={run} />;
}

// A standby may not yet have read the fact that made the run, so a run just triggered is asked for again before it is
// called unknown. Only in the first round: from then on at the ordinary interval.
const TRIES = 5;
const AGAIN = 200;

function OneRun({ id }: { id: string }) {
  const named = isRunId(id);
  // As the page was reached; the history forgets it soon after.
  const { state } = useLocation();
  const [triggered] = useState(state.triggered !== undefined);
  const query = runQuery(id);
  const answer = useQuery({
    ...query,
    enabled: named,
    retry: (count, error) => {
      const before = queryClient.getQueryState(query.queryKey);
      const first = before?.data === undefined && before?.errorUpdateCount === 0;
      return triggered && first && count < TRIES && ConnectError.from(error).code === Code.NotFound;
    },
    retryDelay: AGAIN,
  });
  const live = useLive(answer);
  const failure = useFailure(answer, id);
  useSettings(); // How times are written.
  const { data } = answer;
  const row = data?.head && data.run;
  const unknown = !named || failure === Code.NotFound;
  // The query keeps its last data when a later answer is an error. That is shown as old, or not at all.
  const shown = row && !unknown;
  const { stale } = live;
  // Of a run whose tasks are gone the servers keep its id, how it ended and when, and nothing else.
  const whole = shown && data.tasksKept;
  // What the heading and the browser's tab call the run.
  const about = whole ? `${row.flow} ${row.key}` : `Run ${id}`;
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
      <PageHead
        title={about}
        heading={
          whole ? (
            <>
              <span className="flow">{row.flow}</span> <span className="key">{row.key}</span>
            </>
          ) : undefined
        }
        under={whole && <WhyLine row={row} tasks={data.tasks} now={ms(data.head?.nowMs ?? 0n)} still={live.still} />}
        live={shown ? live : undefined}
        tab={shown ? { words: `${runState(row).word}: ${about}`, about } : undefined}
      >
        {shown && <StateMark {...runState(row)} />}
        {/* Also there when the run no longer is: a dialog that is open stays until the person closes it. */}
        {row && (
          <div className="actions">
            <TriggerAnother
              flow={row.flow}
              from={{ key: row.key, params: data.paramsJson }}
              gone={!whole}
              stale={stale}
            />
            <CancelRun row={row} gone={unknown} stale={stale} />
          </div>
        )}
      </PageHead>
      <Note run={id} whole={whole === true} />
      {whole ? (
        <>
          <RunFacts page={data} row={row} />
          <Tasks page={data} row={row} answeredAt={answer.dataUpdatedAt} frozen={live.still} />
        </>
      ) : shown ? (
        <>
          <Facts label="Run">
            <Fact name="Run">
              {id}
              <Copy text={id} what="the run's number" />
            </Fact>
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
            unknown &&
            `This server knows no run ${id}: it never existed, it ended before this server started, or this server no longer remembers it.`
          }
        />
      )}
    </>
  );
}

type WhyProps = {
  row: RunRow;
  tasks: TaskRow[];
  now: number;
  // The page is old or paused.
  still: boolean;
};

// What failed, or what the run waits for, right under the heading. It keeps a line's height whatever it says.
function WhyLine({ row, tasks, now, still }: WhyProps) {
  const others = tasks.filter(({ id, state }) => state === TaskState.FAILED && id !== row.task).length;
  const { before, task, after, rest } = reasonLine(row, now, others);
  return (
    <p className="why-line">
      {before}
      {task && (
        <Link to="/runs/$run" params={{ run: row.run }} hash={`task-${task}`}>
          {task}
        </Link>
      )}
      {after}
      {rest && <span className="rest">{rest}</span>}
      {/* A page that stands still says when its present was. */}
      {still && isUnfinished(row) && (task || after) && (
        <>
          {" "}
          <span className="rest whitespace-nowrap">As of {formatTime(now)}.</span>
        </>
      )}
    </p>
  );
}

// Long enough for a screen reader to have seen the empty line, which comes with the page.
const HEARD = 100;

// That the key already had this run. Taken out of the history, so that a reload or a way back does not say it again.
// `whole`: the page shows the run's parameters.
function Note({ run, whole }: { run: string; whole: boolean }) {
  const { state, hash } = useLocation();
  const { triggered } = state;
  const navigate = useNavigate();
  const [existed, setExisted] = useState(false);
  useEffect(() => {
    if (!triggered) return;
    const timer = setTimeout(() => {
      if (triggered === "existed") setExisted(true);
      void navigate({ to: "/runs/$run", params: { run }, hash, state: {}, replace: true, resetScroll: false });
    }, HEARD);
    return () => clearTimeout(timer);
  }, [triggered, run, hash, navigate]);
  return (
    <Said warn>
      {existed && `This key already had a run. Nothing was started${whole ? "; these are its parameters" : ""}.`}
    </Said>
  );
}

type AnotherProps = { flow: string; from: { key: string; params: string }; gone: boolean; stale: boolean };
function TriggerAnother({ flow, from, gone, stale }: AnotherProps) {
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
      {page?.flow && <TriggerDialog flow={page.flow} page={page} from={from} onClose={onClose} />}
    </>
  );
}

const TRIGGERS: Record<string, string> = { manual: "by hand", schedule: "by schedule" };

function RunFacts({ page, row }: { page: RunPage; row: RunRow }) {
  const queued = row.state === RunState.QUEUED;
  // Two facts that say the same time are one.
  const together = !queued && formatTime(ms(row.createdMs)) === formatTime(ms(row.startedMs));
  return (
    <Facts label="Run">
      {/* They tell two runs of a flow apart, so they come first. */}
      <Fact name="Parameters">{paramWords(page.paramsJson) || <span className="muted">none</span>}</Fact>
      <Fact name="Run">
        {row.run}
        <Copy text={row.run} what="the run's number" />
      </Fact>
      <Fact name="Key">
        {row.key}
        <Copy text={row.key} what="the key" />
      </Fact>
      <Fact name="Version" title={page.version}>
        {shortVersion(page.version)}
      </Fact>
      <Fact name="Triggered">{TRIGGERS[page.trigger] ?? page.trigger}</Fact>
      {page.partition !== undefined && <Fact name="Partition">{page.partition}</Fact>}
      <Fact name={together ? "Created and started" : "Created"}>
        <Time at={row.createdMs} />
      </Fact>
      {!together && (
        <Fact name="Started">{queued ? <span className="muted">not yet</span> : <Time at={row.startedMs} />}</Fact>
      )}
      {!isUnfinished(row) && (
        <Fact name="Ended">
          <Time at={row.endedMs} />
        </Fact>
      )}
    </Facts>
  );
}

// A task that succeeded or failed has spans, unless the servers dropped them: they keep only so many of a run. One that
// was cancelled may never have started, and the answer does not say which.
const lost = ({ state, spans }: TaskRow) =>
  spans.length === 0 && (state === TaskState.SUCCEEDED || state === TaskState.FAILED);

// A big flow's graph would push the clock away.
const GRAPH_HEIGHT = 320;

type TasksProps = { page: RunPage; row: RunRow; answeredAt: number; frozen: boolean };
function Tasks({ page, row, answeredAt, frozen }: TasksProps) {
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
          <>
            <StateMark {...taskState(task)} bare />
            <Link className="run-link" to="/runs/$run" params={{ run }} hash={`task-${task.id}`} title={task.id}>
              <span className="flow">{task.id}</span>
            </Link>
          </>
        ),
        row: task,
        empty: lost(task) ? { text: "Attempts not kept" } : taskRemark(task),
      })),
    [tasks, run],
  );
  if (!head) return null;
  if (tasks.length === 0) {
    const why = isUnfinished(row) ? "This run has no tasks yet." : "This run ended before it started any task.";
    return <p className="sheet empty mt-9">{why}</p>;
  }
  return (
    <>
      <section aria-labelledby="graph">
        <div className="section-head">
          <h2 id="graph">Graph</h2>
        </div>
        <LazyGraph
          tasks={tasks}
          edges={edges}
          run={run}
          answeredAt={answeredAt}
          frozen={frozen}
          most={GRAPH_HEIGHT}
          named={row.task || undefined}
        />
        <Waits label="What each task waits for" tasks={tasks} edges={edges} />
      </section>
      <LaneClock
        title="Tasks against the clock"
        about="A picture of the run over time, one row per task. The table below says in text where each task is and why."
        column="Task"
        head={head}
        rows={lanes}
        linked={linked}
        startedAt={ms(row.startedMs ?? row.createdMs)}
        endedAt={isUnfinished(row) ? undefined : ms(row.endedMs)}
        frozen={frozen}
      />
      <section aria-labelledby="tasks">
        <div className="section-head">
          <h2 id="tasks">
            Tasks <span className="count">{tasks.length}</span>
          </h2>
        </div>
        <TaskRows tasks={tasks} now={head.nowMs} linked={linked} />
        <p className="note">Task output is not shown yet: it stays on the agent that ran the task.</p>
      </section>
    </>
  );
}

function TaskRows({ tasks, now, linked }: { tasks: TaskRow[]; now: bigint; linked: Linked }) {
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
      <Table className="board steady of-run">
        <Head>
          <Row>
            <ColumnHead>Task</ColumnHead>
            <ColumnHead className="of-state">State</ColumnHead>
            <ColumnHead className="of-count">Attempt</ColumnHead>
            <ColumnHead className="of-agent">Agent</ColumnHead>
            <ColumnHead className="of-since">Since</ColumnHead>
            <ColumnHead className="of-took">Took</ColumnHead>
            <ColumnHead>Remark</ColumnHead>
          </Row>
        </Head>
        <Body>
          {tasks.map((task) => (
            <OneTask key={task.id} task={task} now={now} linked={linked} marked={hash === `task-${task.id}`} />
          ))}
        </Body>
      </Table>
    </div>
  );
}

const ENDINGS: Partial<Record<TaskState, SpanKind>> = {
  [TaskState.SUCCEEDED]: SpanKind.SUCCEEDED,
  [TaskState.FAILED]: SpanKind.FAILED,
  [TaskState.CANCELLED]: SpanKind.CANCELLED,
};

// The last attempt of a finished task, whose two recorded times say how long it took; without its span they are not
// known. Undefined: it has not finished, or it was cancelled and may never have started.
function lastAttempt({ state, attempt, spans }: TaskRow): { fromMs?: bigint; toMs?: bigint } | undefined {
  if (ENDINGS[state] === undefined) return undefined;
  const last = spans.find((span) => span.attempt === attempt && span.kind === ENDINGS[state]);
  return last ?? (state === TaskState.CANCELLED ? undefined : {});
}

type OneTaskProps = { task: TaskRow; now: bigint; linked: Linked; marked: boolean };
function OneTask({ task, now, linked, marked }: OneTaskProps) {
  const { id, attempt, most, agent, sinceMs } = task;
  const { lit, handlers } = useLinkedRow(linked, id);
  const state = taskState(task);
  const more = retriedText(task);
  const last = lastAttempt(task);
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
        <StateMark {...state} />
      </Cell>
      <Cell data-label="Attempt">
        {/* Failures of the platform do not count towards `most`, so there may be more attempts than that. */}
        {attempt === 0 ? none : attempt > most ? attempt : `${attempt} of ${most}`}
      </Cell>
      <Cell data-label="Agent">{agent || none}</Cell>
      <Cell data-label="Since">{state.mark === "run" ? <Since at={sinceMs} now={now} /> : <Time at={sinceMs} />}</Cell>
      <Cell className="of-took" data-label={last ? "Took" : undefined}>
        {last && <Took from={last.fromMs} to={last.toMs} />}
      </Cell>
      <Cell className="remark">
        <Remark row={task} />
        {more && <span className="when more"> {more}</span>}
      </Cell>
    </Row>
  );
}
