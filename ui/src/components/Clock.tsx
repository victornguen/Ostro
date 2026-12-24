// Runs, or the tasks of one, drawn against the clock. A picture of what the table beside it says in text, so a screen reader gets one
// sentence per lane and not the bars.
import { type CSSProperties, memo, type ReactNode, useEffect, useMemo, useRef, useState } from "react";
import { formatTime, ms, serverNow } from "../api/clock";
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
import { at, axisAt, dueMarks, fits, type Minutes, NARROW, place, type Range, ticks } from "./axis";
import { type Linked, useLinkedRow } from "./linked";
import { pack } from "./pack";
import { RunLink } from "./RunLink";
import { Segmented } from "./ui/segmented";

const SPANS = [
  [10, "10 min"],
  [40, "40 min"],
  [120, "2 h"],
] as const;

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
const hourAndMinute = (time: number) => formatTime(time).slice(-8, -3);

// The servers' now, once a second while the tab is visible. With simple animation, or when
// `frozen`, the time of the last answer.
function useNow(head: Head, frozen = false): number {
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

function Bar({ span, subrow, axis, row }: { span: Span; subrow: number; axis: Range; row: LaneRow }) {
  const where = place(axis, ms(span.fromMs), ms(span.toMs));
  if (!where) return null;
  const why = span.kind === SpanKind.WAITING && span.toMs === undefined && span.task === row.task;
  const reason = why ? remarkText(row.row.remark, row.row).text : "";
  return (
    <span
      className={`bar bar-${BARS[span.kind] ?? "unknown"}${span.fromMs === undefined ? " open-left" : ""}`}
      // An open bar's end is written in terms of now, so it grows without being drawn anew.
      style={
        {
          left: percent(where.from),
          right: where.to === undefined ? "calc((1 - var(--now)) * 100%)" : percent(1 - where.to),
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
  const { bars, count } = pack(row.row.spans);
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

function Notes({ head, flowsLeftOut }: { head: Head; flowsLeftOut: number }) {
  return (
    <>
      <p className="note">
        {head.node} has followed the journal since {formatTime(ms(head.followingSinceMs))}. Attempts that ended before
        that may be missing, and a bar with a faded start began earlier than {head.node} can say.
      </p>
      {!head.features.includes("attempt-times") && (
        <p className="note">
          Attempt times are not recorded: the feature <code>attempt-times</code> is not enabled.
        </p>
      )}
      {flowsLeftOut > 0 && (
        <p className="note">
          {flowsLeftOut} {flowsLeftOut === 1 ? "flow is" : "flows are"} left out, so what is due by schedule may be
          incomplete.
        </p>
      )}
    </>
  );
}

// `rows` are the overview's runs in the board's order.
export function Clock(props: { overview: Overview; head: Head; rows: RunRow[]; linked: Linked }) {
  const { overview, head, rows, linked } = props;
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
  // When all of it was over: the line stands there instead of at now.
  endedAt?: number;
  // Later answers have failed: nothing grows past the last one.
  frozen?: boolean;
};

export function LaneClock(props: LaneClockProps) {
  const { title, about, column, head, rows, linked, flows, flowsLeftOut = 0, endedAt, frozen } = props;
  const [minutes, setMinutes] = useState<Minutes>(40);
  const [ref, width] = useWidth();
  const running = useNow(head, frozen);
  const now = endedAt ?? running;
  const axis = axisAt(now, minutes, endedAt !== undefined);
  const position = at(axis, now);
  return (
    <section aria-labelledby="clock">
      <div className="section-head">
        <h2 id="clock">{title}</h2>
        <div className="right">
          <Segmented label="Time shown" choices={SPANS} value={minutes} onChange={setMinutes} />
        </div>
      </div>
      <p className="sr-only">{about}</p>
      <div
        className={flows ? "sheet diagram" : "sheet diagram of-tasks"}
        style={{ "--grid": percent(axis.step / (axis.end - axis.start)) } as CSSProperties}
      >
        <div className="axis">
          <div className="label">{column}</div>
          <div className="ticks" ref={ref} aria-hidden="true">
            {ticks(axis, now, width).map(
              ({ time, left, hidden }) =>
                !hidden && (
                  <span key={time} style={{ left: percent(left) }}>
                    {hourAndMinute(time)}
                  </span>
                ),
            )}
          </div>
        </div>
        <div className="lanes" style={{ "--now": position } as CSSProperties}>
          <Lanes
            rows={rows}
            flows={flows}
            linked={linked}
            start={axis.start}
            end={axis.end}
            width={width}
            passed={lastPassed(rows, now)}
          />
          <div className="overlay" aria-hidden="true">
            <div className="now">
              <b>{width > 0 && width < NARROW ? hourAndMinute(now) : formatTime(now).slice(-8)}</b>
            </div>
          </div>
        </div>
        <div className="legend">
          {LEGEND.map(([kind, word]) => (
            <span key={kind}>
              <i className={`swatch bar bar-${kind}`} />
              {word}
            </span>
          ))}
        </div>
      </div>
      {endedAt !== undefined && <p className="note">The line stands where the run ended.</p>}
      <Notes head={head} flowsLeftOut={flowsLeftOut} />
    </section>
  );
}
