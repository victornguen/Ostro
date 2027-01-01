// One run: what it is, its tasks against the clock, in a table and as a graph, "Run again" and "Cancel run". Of a run
// that ended and whose tasks the node no longer has, the page is history's.
import { create } from "@bufbuild/protobuf";
import { Code, ConnectError } from "@connectrpc/connect";
import { useMutation, useQuery } from "@tanstack/react-query";
import { Link, useLocation, useNavigate, useParams, useRouter, useSearch } from "@tanstack/react-router";
import { useEffect, useId, useMemo, useState } from "react";
import { flowQuery, gapsQuery, historyPace, pastRunQuery, queryClient, runQuery, serverWords } from "../api/client";
import { formatTime, ms } from "../api/clock";
import { useFailure } from "../api/failure";
import { shortVersion, taskState } from "../api/flow";
import { gapWords, type NoPast, noPast } from "../api/history";
import { useLive } from "../api/live";
import { useMay } from "../api/me";
import { retriedText, taskRemark } from "../api/remark";
import { isRunId, isUnfinished, paramWords, reasonLine, runState, spanText } from "../api/run";
import { useSettings } from "../api/settings";
import { Remark } from "../components/Board";
import { CancelRun } from "../components/CancelRun";
import { LaneClock } from "../components/Clock";
import { Copy } from "../components/Copy";
import { Fact, Facts } from "../components/Facts";
import { LazyGraph } from "../components/LazyGraph";
import { type Linked, useLinked, useLinkedRow } from "../components/linked";
import { Needs } from "../components/Needs";
import { PageHead, useOpener } from "../components/PageHead";
import { Said } from "../components/Said";
import { StateMark } from "../components/StateMark";
import { TaskLink } from "../components/TaskLink";
import { RunSheet } from "../components/TaskSheet";
import { Waits } from "../components/TaskTable";
import { Since, Time, Took } from "../components/Time";
import { type From, TriggerDialog } from "../components/TriggerDialog";
import { Unanswered } from "../components/Unanswered";
import { Button } from "../components/ui/button";
import { Body, Cell, ColumnHead, Head, Row, Table } from "../components/ui/table";
import {
  type FlowPage,
  HeadSchema,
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

// History's page of a run, and why there is none where history has said why not. `wanted`: the node has no tasks of the
// run to show.
function usePast(id: string, wanted: boolean) {
  const query = pastRunQuery(id);
  const { data, error, dataUpdatedAt } = useQuery({ ...query, enabled: wanted && query.enabled });
  // A query without data forgets its error each time it asks again. A call that no server answered is not history's word.
  const [said, setSaid] = useState<Error>();
  if (error && error !== said && serverWords(error) !== undefined) setSaid(error);
  // Nor the words of a call that got none, until one does.
  const [unanswered, setUnanswered] = useState(false);
  const lost = error ? serverWords(error) === undefined : !data && unanswered;
  if (lost !== unanswered) setUnanswered(lost);
  const history = data?.history;
  // The head of history's answer. It is never put in `useLive`: an ended run is not asked again, and does not age.
  const head = history && create(HeadSchema, { node: history.node, nowMs: history.nowMs, asOfMs: history.nowMs });
  return {
    page: head && data?.page && { ...data.page, head },
    leftOut: data?.attemptsLeftOut ?? 0,
    answeredAt: dataUpdatedAt,
    none: data || !said ? undefined : noPast(said),
    lost,
  };
}

const UNREADABLE = "This server cannot read what history holds of this run. A newer server can.";
const UNBUILT = "This server could not build this run's page from what history holds.";

const WAITING = "Waiting for history.";
const UNANSWERED = `The call for this run's history got no answer. ${WAITING}`;

// Of a run that the node does not know.
function unknownWords(id: string, none: NoPast | undefined, gaps: string | undefined): string {
  if (none === "silent") return `This server knows no run ${id}, and history does not answer.`;
  if (none === "unreadable") return UNREADABLE;
  if (none === "unbuilt") return UNBUILT;
  if (none === "unknown") {
    return [`Neither this server nor history knows a run ${id}.`, gaps].filter(Boolean).join(" ");
  }
  return `This server knows no run ${id}: it never existed, it ended before this server started, or this server no longer remembers it.`;
}

function OneRun({ id }: { id: string }) {
  const named = isRunId(id);
  // As the page was reached; the history forgets it soon after.
  const { state } = useLocation();
  const { task: open } = useSearch({ from: "/runs/$run" });
  const [triggered] = useState(state.triggered !== undefined);
  const query = runQuery(id);
  // Set once neither the node nor history has the run: asking every second would not bring it sooner.
  const [nobody, setNobody] = useState(false);
  const answer = useQuery({
    ...query,
    ...(nobody && { refetchInterval: historyPace }),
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
  const unknown = !named || failure === Code.NotFound;
  // The node has no tasks of the run to show, so history is asked.
  const wanted = named && (unknown || data?.tasksKept === false);
  const past = usePast(id, wanted);
  // A run just triggered is on its way: it is asked for as any other page.
  const sought = !triggered && unknown && (past.none === "unknown" || past.none === "not kept");
  if (sought !== nobody) setNobody(sought);
  // It has said nothing yet, so nothing is said of what it holds.
  const waiting = wanted && !past.page && past.none === undefined;
  const waits = past.lost ? UNANSWERED : WAITING;
  // History's page stands where the node has no tasks of the run.
  const recorded = unknown || !data?.tasksKept ? past.page : undefined;
  const page = recorded ?? data;
  const row = page?.head && page.run;
  // The query keeps its last data when a later answer is an error. That is shown as old, or not at all.
  const shown = row && (recorded !== undefined || !unknown);
  // What the node does not know it has no old answer of.
  const stale = !unknown && live.stale;
  // Of a run whose tasks are gone a node keeps its id, how it ended and when, and nothing else.
  const whole = shown && page?.tasksKept;
  const asked = gapsQuery();
  const neither = unknown && past.none === "unknown";
  const gaps = useQuery({ ...asked, enabled: neither && asked.enabled }).data?.history?.gaps;
  const mayRun = useMay("run");
  const needsId = useId();
  const needs = mayRun ? undefined : needsId;
  const cancels = !unknown && row !== undefined && isUnfinished(row);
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
        under={
          <>
            {whole && (
              <WhyLine row={row} tasks={page.tasks} now={ms(page.head?.nowMs ?? 0n)} still={!recorded && live.still} />
            )}
            {whole && recorded && <p className="mt-1 text-ink-2 text-sm">From history.</p>}
            {/* With the buttons: a run of which only its state is left can still be cancelled. */}
            {!mayRun && (whole || cancels) && (
              <Needs id={needsId} permission="run">
                {!cancels ? "Run again needs" : whole ? "Run again and Cancel run need" : "Cancel run needs"}
              </Needs>
            )}
          </>
        }
        // Nothing on history's page changes, so it is not said to be old, unless the node's answer beside it is, which
        // holds back "Run again".
        live={shown && (!recorded || stale) ? live : undefined}
        tab={shown ? { words: `${runState(row).word}: ${about}`, about } : undefined}
      >
        {shown && <StateMark {...runState(row)} />}
        {/* Also there when the run no longer is: a dialog that is open stays until the person closes it. */}
        {row && (
          <div className="actions">
            <RunAgain
              flow={row.flow}
              from={{
                run: row.run,
                key: row.key,
                params: page?.paramsJson ?? "",
                scheduled: page?.trigger === "schedule",
                partition: page?.partition,
              }}
              gone={!whole}
              stale={stale}
              needs={needs}
            />
            <CancelRun row={row} gone={unknown} stale={stale} needs={needs} />
          </div>
        )}
      </PageHead>
      <Note run={id} whole={whole === true} />
      {whole ? (
        <>
          <RunFacts page={page} row={row} />
          <Tasks
            page={page}
            row={row}
            answeredAt={recorded ? past.answeredAt : answer.dataUpdatedAt}
            frozen={!recorded && live.still}
            past={recorded && { leftOut: past.leftOut }}
          />
          {open !== undefined && (
            <RunSheet
              task={open}
              page={page}
              row={row}
              live={recorded ? undefined : live}
              facts={<TaskFacts task={page.tasks.find(({ id }) => id === open)} page={page} past={!!recorded} />}
            />
          )}
        </>
      ) : shown ? (
        <>
          <Facts label="Run">
            <Fact name="Run" mono>
              {id}
              <Copy text={id} what="the run's number" />
            </Fact>
            <Fact name="Ended">
              <Time at={row.endedMs} />
            </Fact>
          </Facts>
          <p className="sheet empty mt-9">
            {waiting ? (
              waits
            ) : past.none === "silent" ? (
              "This run ended, and history does not answer, so its tasks cannot be shown."
            ) : past.none === "unreadable" ? (
              UNREADABLE
            ) : past.none === "unbuilt" ? (
              UNBUILT
            ) : (
              // Also where history has no such run yet.
              <>
                <strong>This run ended.</strong> Its tasks are not kept yet.
              </>
            )}
          </p>
        </>
      ) : (
        <Unanswered unknown={unknown && (waiting ? waits : unknownWords(id, past.none, gaps && gapWords(gaps)))} />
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
      void navigate({
        to: "/runs/$run",
        params: { run },
        search: true,
        hash,
        // How a sheet that was opened meanwhile is closed stays known.
        state: ({ sheet }) => ({ sheet }),
        replace: true,
        resetScroll: false,
      });
    }, HEARD);
    return () => clearTimeout(timer);
  }, [triggered, run, hash, navigate]);
  return (
    <Said warn>
      {existed && `This key already had a run. Nothing was started${whole ? "; these are its parameters" : ""}.`}
    </Said>
  );
}

type AgainProps = { flow: string; from: From; gone: boolean; stale: boolean; needs?: string };
function RunAgain({ flow, from, gone, stale, needs }: AgainProps) {
  // What the dialog was opened with: the flow's page, asked for once per click so that no later answer opens it, and the
  // run as it was at that click, since the node may drop its tasks before the flow's page has come.
  const [opened, setOpened] = useState<{ page: FlowPage; from: From }>();
  const [opener, giveBack] = useOpener();
  const { mutate, isPending, isError } = useMutation({
    mutationFn: (_: From) => queryClient.fetchQuery(flowQuery(flow)),
    onSuccess: (page, from) => setOpened({ page, from }),
  });
  function onClose() {
    setOpened(undefined);
    giveBack();
  }
  const off = isPending || stale || needs !== undefined;
  return (
    <>
      <span role="status" className={isError ? "self-center text-ink-2 text-sm" : "sr-only"}>
        {isError && `The parameters of ${flow} could not be asked for.`}
      </span>
      {!gone && (
        <Button
          ref={opener}
          aria-disabled={off}
          aria-describedby={needs}
          className="aria-disabled:opacity-60"
          onClick={() => off || mutate(from)}
        >
          <svg viewBox="0 0 14 14" aria-hidden="true">
            <path d="M4 2.6v8.8L11.2 7z" fill="none" stroke="currentColor" strokeWidth="1.5" strokeLinejoin="round" />
          </svg>
          {isPending ? "Opening" : "Run again"}
        </Button>
      )}
      {opened?.page.flow && (
        <TriggerDialog flow={opened.page.flow} page={opened.page} from={opened.from} onClose={onClose} />
      )}
    </>
  );
}

const TRIGGERS: Record<string, string> = { manual: "by hand", schedule: "by schedule" };

function RunFacts({ page, row }: { page: RunPage; row: RunRow }) {
  const queued = row.state === RunState.QUEUED;
  // Two facts that say the same time are one.
  const together = !queued && formatTime(ms(row.createdMs)) === formatTime(ms(row.startedMs));
  // Cancelled while queued: there was no start, so none is missing from the record.
  const never = !isUnfinished(row) && row.startedMs === undefined;
  return (
    <Facts label="Run">
      {/* They tell two runs of a flow apart, so they come first. */}
      <Fact name="Parameters">{paramWords(page.paramsJson) || <span className="muted">none</span>}</Fact>
      <Fact name="Run" mono>
        {row.run}
        <Copy text={row.run} what="the run's number" />
      </Fact>
      <Fact name="Key" mono>
        {row.key}
        <Copy text={row.key} what="the key" />
      </Fact>
      <Fact name="Version" title={page.version} mono>
        {shortVersion(page.version)}
      </Fact>
      <Fact name="Triggered">{TRIGGERS[page.trigger] ?? page.trigger}</Fact>
      {page.partition !== undefined && <Fact name="Partition">{page.partition}</Fact>}
      <Fact name={together ? "Created and started" : "Created"}>
        <Time at={row.createdMs} />
      </Fact>
      {!together && !never && (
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

// Of a page that is history's: how many attempts it has no room for.
type Past = { leftOut: number };

const clockNote = ({ leftOut }: Past) =>
  `The line stands where the run ended. ${
    leftOut > 0
      ? `The latest attempts are drawn; ${leftOut} more ${leftOut === 1 ? "is" : "are"} not.`
      : "Every attempt that ran is drawn, from history."
  }`;

type TasksProps = { page: RunPage; row: RunRow; answeredAt: number; frozen: boolean; past?: Past };
function Tasks({ page, row, answeredAt, frozen, past }: TasksProps) {
  const { head, tasks, edges } = page;
  const linked = useLinked();
  const { run } = row;
  const recorded = past !== undefined;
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
            <TaskLink className="run-link" task={task.id} title={task.id}>
              <span className="flow">{task.id}</span>
            </TaskLink>
          </>
        ),
        row: task,
        // History kept every attempt: a task without a span there never ran, or its spans did not fit.
        empty: !recorded && lost(task) ? { text: "Attempts not kept" } : taskRemark(task),
        past: recorded,
      })),
    [tasks, recorded],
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
        note={past && clockNote(past)}
      />
      <section aria-labelledby="tasks">
        <div className="section-head">
          <h2 id="tasks">
            Tasks <span className="count">{tasks.length}</span>
          </h2>
        </div>
        <TaskRows tasks={tasks} now={head.nowMs} linked={linked} past={recorded} />
        <p className="note">
          Select a task to see what it was given and what it returned. Its logs are not shown yet: they stay on the
          agent that ran it.
        </p>
      </section>
    </>
  );
}

// Not what the address says, `#task-…`: the router and the browser would go to a row of that name on every way back,
// also from a task's sheet, whose page is to stay where it is. Only `TaskRows` goes to a row.
const rowId = (task: string) => `row-of-${task}`;

type TaskRowsProps = { tasks: TaskRow[]; now: bigint; linked: Linked; past: boolean };
function TaskRows({ tasks, now, linked, past }: TaskRowsProps) {
  const { hash } = useLocation();
  const router = useRouter();
  useEffect(() => {
    if (!hash.startsWith("task-")) return;
    const goTo = () => {
      const row = document.getElementById(rowId(hash.slice("task-".length)));
      row?.scrollIntoView({ block: "center" });
      row?.focus({ preventScroll: true });
    };
    goTo();
    // A link to where the address already is changes nothing here, but the router resolves it again.
    // A task's sheet that opens or closes leaves the page where it is.
    return router.subscribe("onResolved", ({ fromLocation, toLocation }) => {
      const task = (search: { task?: string } | undefined) => search?.task;
      if (!fromLocation || task(fromLocation.search) === task(toLocation.search)) goTo();
    });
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
            <OneTask
              key={task.id}
              task={task}
              now={now}
              linked={linked}
              marked={hash === `task-${task.id}`}
              past={past}
            />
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
// known. Undefined: it has not finished, or it was cancelled and may never have started. On history's page a span that is
// not there tells nothing: the times may well be recorded.
function lastAttempt(
  { state, attempt, spans }: TaskRow,
  past: boolean,
): { fromMs?: bigint; toMs?: bigint } | undefined {
  if (ENDINGS[state] === undefined) return undefined;
  const last = spans.find((span) => span.attempt === attempt && span.kind === ENDINGS[state]);
  return last ?? (past || state === TaskState.CANCELLED ? undefined : {});
}

// Each attempt that has a span, in words. One that was running and then told to stop has two.
function attemptWords({ spans }: TaskRow, past: boolean): [number, string][] {
  const attempts = new Map<number, string[]>();
  for (const span of spans) {
    if (span.attempt === 0) continue;
    attempts.set(span.attempt, [...(attempts.get(span.attempt) ?? []), spanText(span, past)]);
  }
  return [...attempts].sort(([a], [b]) => a - b).map(([number, words]) => [number, words.join("; ")]);
}

const None = () => <span className="muted">none</span>;

// Failures of the platform do not count towards `most`, so there may be more attempts than that.
const attemptCount = ({ attempt, most }: TaskRow) =>
  attempt === 0 ? <None /> : attempt > most ? attempt : `${attempt} of ${most}`;

const SinceWhen = ({ task, now }: { task: TaskRow; now: bigint }) =>
  taskState(task).mark === "run" ? <Since at={task.sinceMs} now={now} /> : <Time at={task.sinceMs} />;

// Why a task stands as it does, and how its earlier attempts went.
function Reasons({ task, past }: { task: TaskRow; past: boolean }) {
  const { id, attempt } = task;
  const more = retriedText(task);
  // The clock is a picture: what it shows of earlier attempts is said here.
  const attempts = attempt > 1 ? attemptWords(task, past) : [];
  // A node keeps only the latest, and history may leave some out: the lines are what is counted.
  const count = attempts.length === attempt ? `${attempt}` : `${attempts.length} of ${attempt}`;
  return (
    <>
      <Remark row={task} />
      {more && <span className="when more"> {more}</span>}
      {attempts.length > 0 && (
        <details className="attempts">
          <summary>
            {count} attempts<span className="sr-only"> of {id}</span>
          </summary>
          <ul>
            {attempts.map(([number, words]) => (
              <li key={number}>{words}</li>
            ))}
          </ul>
        </details>
      )}
    </>
  );
}

// The same in a task's sheet. A run that ended before its tasks were made has none.
function TaskFacts({ task, page, past }: { task?: TaskRow; page: RunPage; past: boolean }) {
  if (!task) return null;
  const last = lastAttempt(task, past);
  return (
    <div className="standing">
      <dl>
        <Fact name="Attempt">{attemptCount(task)}</Fact>
        <Fact name="Agent">{task.agent || <None />}</Fact>
        <Fact name="Since">
          <SinceWhen task={task} now={page.head?.nowMs ?? 0n} />
        </Fact>
        {last && (
          <Fact name="Took">
            <Took from={last.fromMs} to={last.toMs} />
          </Fact>
        )}
      </dl>
      <div className="reasons">
        <Reasons task={task} past={past} />
      </div>
    </div>
  );
}

type OneTaskProps = { task: TaskRow; now: bigint; linked: Linked; marked: boolean; past: boolean };
function OneTask({ task, now, linked, marked, past }: OneTaskProps) {
  const { id, agent } = task;
  const { lit, handlers } = useLinkedRow(linked, id);
  const last = lastAttempt(task, past);
  return (
    <Row
      id={rowId(id)}
      // The address may lead here, and the keyboard then goes on from here.
      tabIndex={-1}
      aria-current={marked || undefined}
      className={lit ? "is-linked" : undefined}
      {...handlers}
    >
      <Cell className="task-name">
        <TaskLink task={id}>{id}</TaskLink>
      </Cell>
      <Cell>
        <StateMark {...taskState(task)} />
      </Cell>
      <Cell data-label="Attempt">{attemptCount(task)}</Cell>
      <Cell data-label="Agent">{agent || <None />}</Cell>
      <Cell data-label="Since">
        <SinceWhen task={task} now={now} />
      </Cell>
      <Cell className="of-took" data-label={last ? "Took" : undefined}>
        {last && <Took from={last.fromMs} to={last.toMs} />}
      </Cell>
      <Cell className="remark">
        <Reasons task={task} past={past} />
      </Cell>
    </Row>
  );
}
