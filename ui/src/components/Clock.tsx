// Runs, or the tasks of one, drawn against the clock. A picture of what the table beside it says in text, so a screen reader gets one
// sentence per lane and not the bars.
import { type CSSProperties, memo, type ReactNode, useEffect, useMemo, useRef, useState } from "react";
import { formatTime, ms, nodeName, serverNow } from "../api/clock";
import { endedSince } from "../api/ended";
import { isPaused } from "../api/flow";
import { list, type RemarkText, remarkText } from "../api/remark";
import { andMore, dueText, runState, spanText } from "../api/run";
import { useSettings } from "../api/settings";
import {
  type FlowRow,
  type Head,
  type Overview,
  type RunRow,
  type Span,
  SpanKind,
  type TaskRow,
} from "../gen/console_pb";
import {
  at,
  axisAt,
  dueMarks,
  endedAxis,
  gridFrom,
  MINUTE,
  type Minutes,
  NARROW,
  noteSide,
  place,
  type Range,
  type Side,
  spaced,
  ticks,
  wholeAxis,
} from "./axis";
import { type Linked, useLinkedRow } from "./linked";
import { pack } from "./pack";
import { RunLink } from "./RunLink";
import { rowLink } from "./rowLink";
import { StateMark } from "./StateMark";
import { Button } from "./ui/button";
import { cn } from "./ui/cn";
import { Segmented } from "./ui/segmented";

const SPANS = [
  [10, "10 min"],
  [40, "40 min"],
  [120, "2 h"],
] as const;
const WHOLE = ["whole", "Whole run"] as const;
// Of the runs that ended within the time shown, so many are drawn.
const ENDED_LANES = 8;
// A key of more characters than this takes a third line of a narrow page's lane.
const KEY_ON_LANE = 34;

// A kind, its word, and the classes of its swatch.
const LEGEND = [
  ["run", "Running", "bar-run"],
  ["wait", "Waiting", "bar-wait"],
  ["done", "Succeeded", "bar-done"],
  ["retried", "Failed, then tried again", "bar-fail"],
  ["fail", "Failed", "bar-fail is-last-word"],
  ["risk", "Agent not connected", "bar-risk"],
  ["off", "Cancelling", "bar-off"],
  ["end", "Cancelled", "bar-end"],
] as const;

const BARS: Record<SpanKind, string> = {
  [SpanKind.UNSPECIFIED]: "unknown",
  [SpanKind.WAITING]: "wait",
  [SpanKind.RUNNING]: "run",
  [SpanKind.SUCCEEDED]: "done",
  [SpanKind.FAILED]: "fail",
  [SpanKind.CANCELLING]: "off",
  [SpanKind.AGENT_SILENT]: "risk",
  [SpanKind.CANCELLED]: "end",
};

// What one lane shows. `task` is the one that the row's remark is about.
export type LaneRow = {
  id: string;
  name: string;
  word: string;
  task: string;
  label: ReactNode;
  row: RunRow | TaskRow;
  // Said in a lane that has no spans; where there is none, the lane says `word`.
  empty?: RemarkText;
  // Its spans are history's.
  past?: boolean;
  // A run that ended, among runs that have not.
  over?: boolean;
};

const runLane = (row: RunRow): LaneRow => ({
  id: row.run,
  name: `${row.flow} ${row.key}`,
  word: runState(row).word,
  task: row.task,
  label: <RunLink row={row} most={KEY_ON_LANE} />,
  row,
});

const endedLane = (row: RunRow): LaneRow => ({ ...runLane(row), over: true });

const percent = (fraction: number) => `${fraction * 100}%`;
const seconds = (time: number) => formatTime(time).slice(-8);
const hourAndMinute = (time: number) => formatTime(time).slice(-8, -3);

// The servers' now, once a second while the tab is visible. With simple animation, or when
// `frozen`, the time of the answer on screen.
function useNow(head: Head, frozen: boolean): number {
  const simple = useSettings().motion === "simple" || frozen;
  const answered = ms(head.nowMs);
  const [now, setNow] = useState(() => serverNow() ?? answered);
  useEffect(() => {
    if (simple) return;
    const advance = () => {
      if (!document.hidden) setNow((last) => serverNow() ?? last);
    };
    advance();
    const timer = setInterval(advance, 1000);
    document.addEventListener("visibilitychange", advance);
    return () => {
      clearInterval(timer);
      document.removeEventListener("visibilitychange", advance);
    };
  }, [simple]);
  return simple ? answered : now;
}

// Read only when it changes. 0 until then.
function useWidth() {
  const ref = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(0);
  useEffect(() => {
    if (!ref.current) return;
    const observer = new ResizeObserver(([entry]) => setWidth(entry.contentRect.width));
    observer.observe(ref.current);
    return () => observer.disconnect();
  }, []);
  return [ref, width] as const;
}

const isShown = (axis: Range, { fromMs, toMs }: Span) => place(axis, ms(fromMs), ms(toMs)) !== undefined;

// A failure that still stands: no later attempt of the task followed.
const stands = ({ task, attempt }: Span, spans: Span[]) =>
  !spans.some((other) => other.task === task && other.attempt > attempt);

function barClass(span: Span, spans: Span[]): string {
  const sameTask = spans.filter(({ task }) => task === span.task);
  // One attempt in two pieces, such as running and then told to stop: drawn as one bar whose texture changes.
  const meets = (one: Span, next: Span) =>
    one.attempt === next.attempt && one.toMs === next.fromMs && one.toMs !== undefined;
  return cn(
    `bar bar-${BARS[span.kind] ?? "unknown"}`,
    span.fromMs === undefined && "open-left",
    span.kind === SpanKind.FAILED && stands(span, sameTask) && "is-last-word",
    sameTask.some((other) => meets(other, span)) && "goes-on-from",
    sameTask.some((other) => meets(span, other)) && "goes-on",
  );
}

function Bar({ span, subrow, axis, row }: { span: Span; subrow: number; axis: Range; row: LaneRow }) {
  const where = place(axis, ms(span.fromMs), ms(span.toMs));
  if (!where) return null;
  const why = span.kind === SpanKind.WAITING && span.toMs === undefined && span.task === row.task;
  const said = why ? remarkText(row.row.remark) : undefined;
  const reason = said && (said.full ?? said.text);
  const open = where.to === undefined;
  return (
    <span
      className={barClass(span, row.row.spans)}
      // Placed by its end: one drawn at the least width then reaches back and never past now. An open bar's end is
      // written in terms of now, so it grows without being drawn anew.
      style={
        {
          right: open ? "calc((1 - var(--now)) * 100%)" : percent(1 - (where.to ?? 0)),
          width: open ? `calc((var(--now) - ${where.from}) * 100%)` : percent((where.to ?? 0) - where.from),
          "--subrow": subrow,
        } as CSSProperties
      }
      title={reason ? `${spanText(span, row.past)}. ${reason}` : spanText(span, row.past)}
    />
  );
}

// A lane's marks of what falls due. Of two labels that would run into each other, the second is left out.
function Pins({ spans, axis, width, passed }: { spans: Span[]; axis: Range; width: number; passed: number }) {
  const pins = spans.flatMap((span) => {
    const due = ms(span.dueMs);
    const label = dueText(span);
    if (due === undefined || !label || span.toMs !== undefined || due < axis.start || due >= axis.end) return [];
    return [{ due, left: at(axis, due), label }];
  });
  // Once its time has passed, the bar that still grows would run under the label.
  const ahead = pins.filter(({ due }) => due > passed);
  const roomy = spaced(ahead, width);
  const labelled = new Set(ahead.filter((_, index) => roomy[index]));
  return pins.map((pin, index) => (
    <span
      // biome-ignore lint/suspicious/noArrayIndexKey: a span has no id, and nothing is kept per pin
      key={index}
      className="pin"
      style={{ left: percent(pin.left) }}
      data-label={labelled.has(pin) ? pin.label : undefined}
      title={pin.label}
    />
  ));
}

function laneText({ name, word, task: named, row: { spans }, empty, past }: LaneRow): string {
  const open = spans.filter(({ toMs }) => toMs === undefined);
  // The state is that of the run's named task, so its span goes with it, also where another task ran after it.
  const current =
    open.find(({ task }) => task === named) ??
    open.at(-1) ??
    spans.filter(({ task }) => task === named).at(-1) ??
    spans.at(-1);
  const detail = current ? spanText(current, past) : empty?.text;
  return `${name}: ${word}${detail ? `. ${detail}` : ""}`;
}

// `first`: of the lanes of runs that ended, which a line separates from the others.
type LaneProps = {
  row: LaneRow;
  linked: Linked;
  axis: Range;
  width: number;
  passed: number;
  side: Side;
  first?: boolean;
};

function Lane({ row, linked, axis, width, passed, side, first }: LaneProps) {
  const { lit, handlers } = useLinkedRow(linked, row.id);
  // Only what is shown: a bar off the axis takes no row from the others.
  const { bars, count } = pack(row.row.spans.filter((span) => isShown(axis, span)));
  // No lane is silent: with nothing to draw and no reason to give, it says the state.
  const reason = row.row.spans.length === 0 && row.empty?.text ? row.empty : { text: row.word };
  const why = bars.length > 0 ? undefined : reason;
  return (
    <div
      className={cn("lane-row", row.over && "is-over", first && "is-first-over", lit && "is-linked")}
      {...handlers}
      {...rowLink}
    >
      <div className="label">{row.label}</div>
      <div
        className={`lane of-${count}`}
        role="img"
        aria-label={laneText(row)}
        title={why && (why.full ?? why.text)}
        style={{ "--subrows": count } as CSSProperties}
      >
        {bars.map(({ span, row: subrow }, index) => (
          // biome-ignore lint/suspicious/noArrayIndexKey: a span has no id, and nothing is kept per bar
          <Bar key={index} span={span} subrow={subrow} axis={axis} row={row} />
        ))}
        <Pins spans={row.row.spans} axis={axis} width={width} passed={passed} />
        {why && side && (
          <span className={`lane-note is-${side}`}>
            <span>{why.text}</span>
          </span>
        )}
      </div>
    </div>
  );
}

// The latest due time that has passed. It changes only when a pin's time comes, unlike now.
function lastPassed(rows: LaneRow[], now: number): number {
  let last = 0;
  for (const { row } of rows) {
    for (const { dueMs } of row.spans) {
      const due = ms(dueMs);
      if (due !== undefined && due <= now && due > last) last = due;
    }
  }
  return last;
}

type LanesProps = {
  rows: LaneRow[];
  // Absent: nothing is said of what is due by schedule.
  flows?: FlowRow[];
  linked: Linked;
  start: number;
  end: number;
  width: number;
  passed: number;
  side: Side;
  // Where the lane of a run that ended says what it has to say: as when all is over.
  overSide: Side;
};

// A paused schedule has no time: it is named where nothing falls due, left of the line of now.
function DueLane({ flows, axis, width }: { flows: FlowRow[]; axis: Range; width: number }) {
  const due = dueMarks(axis, flows, width);
  const dueNames = due.map(({ time, flows }) => `${list(flows)} ${formatTime(time)}`);
  const paused = flows.filter(isPaused).map(({ id }) => id);
  return (
    <div className="lane-row">
      <div className="label">
        <span className="aside">Due by schedule</span>
      </div>
      <div
        className="lane"
        role="img"
        aria-label={`Due by schedule: ${dueNames.join("; ") || "nothing in the time shown"}${
          paused.length > 0 ? `. Paused: ${list(paused)}.` : ""
        }`}
      >
        {paused.length > 0 && (
          <span className="due-paused" title={`Paused: ${list(paused)}`}>
            <StateMark mark="pause" word="Paused" />
            <span className="names">{andMore(paused)}</span>
          </span>
        )}
        {due.map(({ time, left, label }, index) => (
          <span key={time} className="due" style={{ left: percent(left) }} title={dueNames[index]}>
            {label && (
              <span className="due-label">
                {label} {hourAndMinute(time)}
              </span>
            )}
          </span>
        ))}
      </div>
    </div>
  );
}

// Apart from the clock and remembered, so that a second that passes moves the line of now and draws no lane.
const Lanes = memo(function Lanes(props: LanesProps) {
  const { rows, flows, linked, start, end, width, passed, side, overSide } = props;
  useSettings(); // How times are written.
  const axis = { start, end };
  return (
    <>
      {flows && <DueLane flows={flows} axis={axis} width={width} />}
      {rows.map((row, index) => (
        <Lane
          key={row.id}
          row={row}
          linked={linked}
          axis={axis}
          width={width}
          passed={passed}
          side={row.over ? overSide : side}
          first={row.over && !rows[index - 1]?.over}
        />
      ))}
    </>
  );
});

// In the place of all lanes where nothing ran in the time shown. It says no more than the node knows: `from` is where
// the time shown begins, or since when the node has followed the journal.
type Longer = { words: string; show: (pressed: HTMLElement) => void };
// `until`: the time of the answer, where it is old or no newer one is asked for. Without it the lane speaks of now.
function QuietLane({ from, until, longer }: { from: number; until?: number; longer?: Longer }) {
  return (
    <div className="lane-row is-quiet">
      <div className="label" />
      <div className="lane">
        <span className="quiet">
          <span>
            Nothing ran between {hourAndMinute(from)} and {until === undefined ? "now" : hourAndMinute(until)}.
          </span>
          {longer && <Button onClick={(event) => longer.show(event.currentTarget)}>Show {longer.words}</Button>}
        </span>
      </div>
    </div>
  );
}

// `cut`: every listed run that ended did so within the time shown, so the servers may have cut the list short of others.
type NotesProps = { head: Head; axis: Range; flowsLeftOut: number; ended: boolean; notDrawn: number; cut: boolean };
function Notes({ head, axis, flowsLeftOut, ended, notDrawn, cut }: NotesProps) {
  const node = nodeName(head.node);
  const following = ms(head.followingSinceMs);
  return (
    <p className="note">
      {notDrawn > 0 &&
        `${cut ? "At least " : ""}${notDrawn} more ${notDrawn === 1 ? "run that ended in this time is" : "runs that ended in this time are"} not drawn. `}
      {ended && "The line stands where the run ended. "}
      Only the latest attempts of a run are drawn.{" "}
      {following > axis.start &&
        following < axis.end &&
        `${node} has followed the journal since ${formatTime(following)}: attempts that ended before that may be missing, and a bar with a faded start began earlier than ${node} can say. `}
      {!head.features.includes("attempt-times") && (
        <>
          Attempt times are not recorded: the feature <code>attempt-times</code> is not enabled.{" "}
        </>
      )}
      {flowsLeftOut > 0 &&
        `${flowsLeftOut} ${flowsLeftOut === 1 ? "flow is" : "flows are"} left out, so what is due by schedule may be incomplete.`}
    </p>
  );
}

// The kinds that are drawn, in the order of the legend. A failure that was followed has a kind of its own here.
function drawnKinds(rows: LaneRow[], axis: Range) {
  const drawn = new Set(
    rows.flatMap(({ row }) =>
      row.spans
        .filter((span) => isShown(axis, span))
        .map((span) => (span.kind === SpanKind.FAILED && !stands(span, row.spans) ? "retried" : BARS[span.kind])),
    ),
  );
  return LEGEND.filter(([kind]) => drawn.has(kind));
}

// `rows` are the overview's runs in the board's order.
export function Clock(props: { overview: Overview; head: Head; rows: RunRow[]; linked: Linked; frozen: boolean }) {
  const { overview, head, rows, linked, frozen } = props;
  const lanes = useMemo(() => rows.map(runLane), [rows]);
  return (
    <LaneClock
      title="Against the clock"
      about="A picture of the runs over time: the unfinished ones in the order of the board, then those that ended in the time shown, the latest end first. The board above and the list of ended runs say the same in text."
      column="Run"
      head={head}
      rows={lanes}
      linked={linked}
      flows={overview.flows}
      flowsLeftOut={overview.flowsLeftOut}
      ended={overview.ended}
      unlisted={overview.runsLeftOut}
      frozen={frozen}
    />
  );
}

type LaneClockProps = {
  title: string;
  // For who does not see the picture.
  about: string;
  column: string;
  head: Head;
  // The same array until something in it changes: the lanes are drawn again only then.
  rows: LaneRow[];
  linked: Linked;
  flows?: FlowRow[];
  flowsLeftOut?: number;
  // Of one run: when it started. The clock then opens on the whole of it.
  startedAt?: number;
  // When all of it was over: the line stands there instead of at now.
  endedAt?: number;
  // Runs that ended, the latest end first: those that ended within the time shown are drawn after `rows`.
  ended?: RunRow[];
  // Unfinished runs that are not among `rows`.
  unlisted?: number;
  // Nothing grows past the answer on screen: later ones have failed, or none is asked for.
  frozen: boolean;
  // In the place of what is said below the clock of a node's answer.
  note?: ReactNode;
};

export function LaneClock(props: LaneClockProps) {
  const { title, about, column, head, rows, linked, flows, flowsLeftOut = 0, startedAt, endedAt, frozen } = props;
  const { ended, unlisted = 0, note } = props;
  const ofRun = startedAt !== undefined;
  const [shown, setShown] = useState<Minutes | "whole">(ofRun ? "whole" : 40);
  // The whole of a run that is over fits it. One that ends while it is watched keeps its axis, so that nothing jumps,
  // until the whole run is asked for again.
  const [fit, setFit] = useState(endedAt !== undefined);
  const [ref, width] = useWidth();
  const running = useNow(head, frozen);
  const now = endedAt ?? running;
  const fitted = shown === "whole" && fit && startedAt !== undefined && endedAt !== undefined;
  const axis = fitted
    ? endedAxis(startedAt, endedAt)
    : shown === "whole"
      ? wholeAxis(startedAt ?? now, now)
      : axisAt(now, shown, ofRun);
  const position = at(axis, now);
  // So near the right edge that the end's label would run over it: the label then stands left of its line.
  const atEdge = fitted && width > 0 && (1 - position) * width < 32;
  const marks = ticks(axis, atEdge ? now - (30 / width) * (axis.end - axis.start) : now, width);
  const bare = marks.filter((mark) => mark.bare).map(({ left }) => percent(left));
  const { start, end } = axis;
  const inTime = ended ? endedSince(ended, start) : 0;
  const drawn = Math.min(inTime, ENDED_LANES);
  const lanes = useMemo(
    () => (ended ? [...rows, ...ended.slice(0, drawn).map(endedLane)] : rows),
    [rows, ended, drawn],
  );
  const kinds = useMemo(() => drawnKinds(lanes, { start, end }), [lanes, start, end]);
  const quiet = ended !== undefined && lanes.length === 0 && unlisted === 0;
  // The next longer of the times to choose from, where a run ended within it.
  const next = quiet ? SPANS[SPANS.findIndex(([minutes]) => minutes === shown) + 1] : undefined;
  const longer =
    next && ended && endedSince(ended, axisAt(now, next[0]).start) > 0
      ? {
          words: next[1],
          show: (pressed: HTMLElement) => {
            // The button that was pressed goes: the focus goes to the one that now says what is shown.
            const choices = pressed.closest("section")?.querySelectorAll<HTMLElement>(".seg button");
            choices?.[SPANS.indexOf(next)]?.focus();
            setShown(next[0]);
          },
        }
      : undefined;
  const scheduled = flows?.some(({ schedule, nextDueMs }) => schedule?.kind.case || nextDueMs !== undefined);
  return (
    <section aria-labelledby="clock">
      <div className="section-head">
        <h2 id="clock">{title}</h2>
        <div className="right">
          <Segmented
            label="Time shown"
            choices={ofRun ? [...SPANS, WHOLE] : SPANS}
            value={shown}
            onChange={(choice) => {
              setShown(choice);
              if (choice === "whole") setFit(endedAt !== undefined);
            }}
          />
        </div>
      </div>
      <p className="sr-only">{about}</p>
      <div
        // Still: nothing in it is at work now, so nothing in it moves by itself.
        className={cn(
          "sheet diagram",
          !flows && "of-tasks",
          fitted && "is-ended",
          (frozen || endedAt !== undefined) && "is-still",
        )}
        style={
          {
            "--grid": percent(axis.step / (end - start)),
            "--grid-from": percent(gridFrom(axis)),
            ...(bare.length > 0 && { "--bare-from": bare[0], "--bare-to": bare.at(-1) }),
          } as CSSProperties
        }
      >
        <div className="axis">
          <div className="label">{column}</div>
          <div className="ticks" ref={ref} aria-hidden="true">
            {marks.map(
              ({ time, left, hidden }) =>
                !hidden && (
                  <span key={time} style={{ left: percent(left) }}>
                    {axis.step < MINUTE ? seconds(time) : hourAndMinute(time)}
                  </span>
                ),
            )}
          </div>
        </div>
        <div className="lanes" style={{ "--now": position } as CSSProperties}>
          <Lanes
            rows={lanes}
            flows={scheduled ? flows : undefined}
            linked={linked}
            start={start}
            end={end}
            width={width}
            passed={lastPassed(lanes, now)}
            side={noteSide(position, width, endedAt !== undefined)}
            overSide={noteSide(position, width, true)}
          />
          {quiet && (
            <QuietLane
              from={Math.max(start, ms(head.followingSinceMs))}
              until={frozen ? now : undefined}
              longer={longer}
            />
          )}
          <div className="overlay" aria-hidden="true">
            <div className={atEdge ? "now at-edge" : "now"}>
              <b>{width > 0 && width < NARROW ? hourAndMinute(now) : seconds(now)}</b>
            </div>
          </div>
        </div>
        {kinds.length > 0 && (
          <div className="legend">
            {kinds.map(([kind, word, swatch]) => (
              <span key={kind}>
                <i className={`swatch bar ${swatch}`} />
                {word}
              </span>
            ))}
          </div>
        )}
      </div>
      {note ? (
        <p className="note">{note}</p>
      ) : (
        <Notes
          head={head}
          axis={axis}
          flowsLeftOut={flowsLeftOut}
          ended={endedAt !== undefined}
          notDrawn={inTime - drawn}
          cut={inTime === ended?.length}
        />
      )}
    </section>
  );
}
