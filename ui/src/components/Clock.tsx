// Runs, or the tasks of one, drawn against the clock. A picture of what the table beside it says in text, so a screen reader gets one
// sentence per lane and not the bars.
import { type CSSProperties, memo, type ReactNode, useEffect, useMemo, useRef, useState } from "react";
import { formatTime, ms, nodeName, serverNow } from "../api/clock";
import { remarkText } from "../api/remark";
import { dueText, runState, spanText } from "../api/run";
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
import { at, axisAt, dueMarks, fits, MINUTE, type Minutes, NARROW, place, type Range, ticks, wholeAxis } from "./axis";
import { type Linked, useLinkedRow } from "./linked";
import { pack } from "./pack";
import { RunLink } from "./RunLink";
import { cn } from "./ui/cn";
import { Segmented } from "./ui/segmented";

const SPANS = [
  [10, "10 min"],
  [40, "40 min"],
  [120, "2 h"],
] as const;
const WHOLE = ["whole", "Whole run"] as const;

const LEGEND = [
  ["run", "Running"],
  ["wait", "Waiting"],
  ["done", "Succeeded"],
  ["fail", "Failed"],
  ["risk", "Agent not connected"],
  ["off", "Cancelling"],
  ["end", "Cancelled"],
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
  // Said in a lane that has no spans.
  empty?: string;
};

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

function barClass(span: Span, spans: Span[]): string {
  const sameTask = spans.filter(({ task }) => task === span.task);
  // One attempt in two pieces, such as running and then told to stop: drawn as one bar whose hatch changes.
  const meets = (one: Span, next: Span) =>
    one.attempt === next.attempt && one.toMs === next.fromMs && one.toMs !== undefined;
  return cn(
    `bar bar-${BARS[span.kind] ?? "unknown"}`,
    span.fromMs === undefined && "open-left",
    // The failure still stands: no later attempt followed.
    span.kind === SpanKind.FAILED && !sameTask.some(({ attempt }) => attempt > span.attempt) && "is-last-word",
    sameTask.some((other) => meets(other, span)) && "goes-on-from",
    sameTask.some((other) => meets(span, other)) && "goes-on",
  );
}

function Bar({ span, subrow, axis, row }: { span: Span; subrow: number; axis: Range; row: LaneRow }) {
  const where = place(axis, ms(span.fromMs), ms(span.toMs));
  if (!where) return null;
  const why = span.kind === SpanKind.WAITING && span.toMs === undefined && span.task === row.task;
  const reason = why ? remarkText(row.row.remark).text : "";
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
      title={reason ? `${spanText(span)}. ${reason}` : spanText(span)}
    />
  );
}

type PinProps = { span: Span; axis: Range; width: number; passed: number };

function Pin({ span, axis, width, passed }: PinProps) {
  const due = ms(span.dueMs);
  const label = dueText(span);
  if (due === undefined || !label || span.toMs !== undefined || due < axis.start || due >= axis.end) return null;
  const left = at(axis, due);
  return (
    <span
      className="pin"
      style={{ left: percent(left) }}
      // Once its time has passed, the bar that still grows would run under the label.
      data-label={due > passed && fits(label, left, 1, width) ? label : undefined}
      title={label}
    />
  );
}

function laneText({ name, word, task: named, row: { spans }, empty }: LaneRow): string {
  const open = spans.filter(({ toMs }) => toMs === undefined);
  // The state is that of the run's named task, so its span goes with it.
  const current = open.find(({ task }) => task === named) ?? open.at(-1) ?? spans.at(-1);
  const detail = current ? spanText(current) : empty;
  return `${name}: ${word}${detail ? `. ${detail}` : ""}`;
}

type LaneProps = { row: LaneRow; linked: Linked; axis: Range; width: number; passed: number };

function Lane({ row, linked, axis, width, passed }: LaneProps) {
  const { lit, handlers } = useLinkedRow(linked, row.id);
  // Only what is shown: a bar off the axis takes no row from the others.
  const { bars, count } = pack(row.row.spans.filter((span) => isShown(axis, span)));
  return (
    <div className={lit ? "lane-row is-linked" : "lane-row"} {...handlers}>
      <div className="label">{row.label}</div>
      <div
        className={`lane of-${count}`}
        role="img"
        aria-label={laneText(row)}
        style={{ "--subrows": count } as CSSProperties}
      >
        {bars.map(({ span, row: subrow }, index) => (
          // biome-ignore lint/suspicious/noArrayIndexKey: a span has no id, and nothing is kept per bar
          <Bar key={index} span={span} subrow={subrow} axis={axis} row={row} />
        ))}
        {row.row.spans.map((span, index) => (
          // biome-ignore lint/suspicious/noArrayIndexKey: as above
          <Pin key={index} span={span} axis={axis} width={width} passed={passed} />
        ))}
        {bars.length === 0 && row.empty && <span className="lane-note">{row.empty}</span>}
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
};

function DueLane({ flows, axis, width }: { flows: FlowRow[]; axis: Range; width: number }) {
  const due = dueMarks(axis, flows, width);
  const dueNames = due.map(({ time, flows }) => `${flows.join(", ")} ${formatTime(time)}`);
  return (
    <div className="lane-row">
      <div className="label">
        <span className="aside">Due by schedule</span>
      </div>
      <div
        className="lane"
        role="img"
        aria-label={`Due by schedule: ${dueNames.join("; ") || "nothing in the time shown"}`}
      >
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
const Lanes = memo(function Lanes({ rows, flows, linked, start, end, width, passed }: LanesProps) {
  useSettings(); // How times are written.
  const axis = { start, end };
  return (
    <>
      {flows && <DueLane flows={flows} axis={axis} width={width} />}
      {rows.map((row) => (
        <Lane key={row.id} row={row} linked={linked} axis={axis} width={width} passed={passed} />
      ))}
    </>
  );
});

type NotesProps = { head: Head; axis: Range; flowsLeftOut: number; ended: boolean };
function Notes({ head, axis, flowsLeftOut, ended }: NotesProps) {
  const node = nodeName(head.node);
  const following = ms(head.followingSinceMs);
  return (
    <p className="note">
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

// The kinds that are drawn, in the order of the legend.
function drawnKinds(rows: LaneRow[], axis: Range) {
  const drawn = new Set(
    rows.flatMap(({ row }) => row.spans.filter((span) => isShown(axis, span))).map(({ kind }) => BARS[kind]),
  );
  return LEGEND.filter(([kind]) => drawn.has(kind));
}

// `rows` are the overview's runs in the board's order.
export function Clock(props: { overview: Overview; head: Head; rows: RunRow[]; linked: Linked; frozen: boolean }) {
  const { overview, head, rows, linked, frozen } = props;
  const lanes = useMemo(
    () =>
      rows.map((row) => ({
        id: row.run,
        name: `${row.flow} ${row.key}`,
        word: runState(row).word,
        task: row.task,
        label: <RunLink row={row} />,
        row,
      })),
    [rows],
  );
  return (
    <LaneClock
      title="Against the clock"
      about="A picture of the unfinished runs over time, one row per run in the order of the board. The board above says in text where each run is and why."
      column="Run"
      head={head}
      rows={lanes}
      linked={linked}
      flows={overview.flows}
      flowsLeftOut={overview.flowsLeftOut}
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
  // Nothing grows past the answer on screen: later ones have failed, or none is asked for.
  frozen: boolean;
};

export function LaneClock(props: LaneClockProps) {
  const { title, about, column, head, rows, linked, flows, flowsLeftOut = 0, startedAt, endedAt, frozen } = props;
  const ofRun = startedAt !== undefined;
  const [shown, setShown] = useState<Minutes | "whole">(ofRun ? "whole" : 40);
  const [ref, width] = useWidth();
  const running = useNow(head, frozen);
  const now = endedAt ?? running;
  const axis = shown === "whole" ? wholeAxis(startedAt ?? now, now) : axisAt(now, shown, ofRun);
  const position = at(axis, now);
  const marks = ticks(axis, now, width);
  const bare = marks.filter((mark) => mark.bare).map(({ left }) => percent(left));
  const { start, end } = axis;
  const kinds = useMemo(() => drawnKinds(rows, { start, end }), [rows, start, end]);
  const scheduled = flows?.some(({ schedule, nextDueMs }) => schedule?.kind.case || nextDueMs !== undefined);
  return (
    <section aria-labelledby="clock">
      <div className="section-head">
        <h2 id="clock">{title}</h2>
        <div className="right">
          <Segmented label="Time shown" choices={ofRun ? [...SPANS, WHOLE] : SPANS} value={shown} onChange={setShown} />
        </div>
      </div>
      <p className="sr-only">{about}</p>
      <div
        className={flows ? "sheet diagram" : "sheet diagram of-tasks"}
        style={
          {
            "--grid": percent(axis.step / (end - start)),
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
            rows={rows}
            flows={scheduled ? flows : undefined}
            linked={linked}
            start={start}
            end={end}
            width={width}
            passed={lastPassed(rows, now)}
          />
          <div className="overlay" aria-hidden="true">
            <div className="now">
              <b>{width > 0 && width < NARROW ? hourAndMinute(now) : seconds(now)}</b>
            </div>
          </div>
        </div>
        {kinds.length > 0 && (
          <div className="legend">
            {kinds.map(([kind, word]) => (
              <span key={kind}>
                <i className={`swatch bar bar-${kind}${kind === "fail" ? " is-last-word" : ""}`} />
                {word}
              </span>
            ))}
          </div>
        )}
      </div>
      <Notes head={head} axis={axis} flowsLeftOut={flowsLeftOut} ended={endedAt !== undefined} />
    </section>
  );
}
