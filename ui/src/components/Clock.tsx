// The runs of the board drawn against the clock. A picture of what the board says in text, so a screen reader gets one
// sentence per lane and not the bars.
import { type CSSProperties, memo, useEffect, useRef, useState } from "react";
import { formatTime, ms, serverNow } from "../api/clock";
import { remarkText } from "../api/remark";
import { dueText, runState, spanText } from "../api/run";
import { useSettings } from "../api/settings";
import { type FlowRow, type Head, type Overview, type RunRow, type Span, SpanKind } from "../gen/console_pb";
import { at, axisAt, dueMarks, fits, type Minutes, place, type Range, ticks } from "./axis";
import type { Linked } from "./linked";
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
  [SpanKind.UNSPECIFIED]: "end",
  [SpanKind.WAITING]: "wait",
  [SpanKind.RUNNING]: "run",
  [SpanKind.SUCCEEDED]: "done",
  [SpanKind.FAILED]: "fail",
  [SpanKind.CANCELLING]: "off",
  [SpanKind.AGENT_SILENT]: "risk",
  [SpanKind.CANCELLED]: "end",
};

const percent = (fraction: number) => `${fraction * 100}%`;
const hourAndMinute = (time: number) => formatTime(time).slice(-8, -3);

// The servers' now, once a second while the tab is visible. With simple animation, the time of the last answer.
function useNow(head: Head): number {
  const { motion } = useSettings();
  const answered = ms(head.nowMs);
  const [now, setNow] = useState(() => serverNow() ?? answered);
  useEffect(() => {
    if (motion === "simple") return;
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
  }, [motion]);
  return motion === "simple" ? answered : now;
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

function Bar({ span, axis, row }: { span: Span; axis: Range; row: RunRow }) {
  const where = place(axis, ms(span.fromMs), ms(span.toMs));
  if (!where) return null;
  const why = span.kind === SpanKind.WAITING && span.toMs === undefined && span.task === row.task;
  const reason = why ? remarkText(row.remark, row).text : "";
  return (
    <span
      className={`bar bar-${BARS[span.kind] ?? "end"}${span.fromMs === undefined ? " open-left" : ""}`}
      // An open bar's end is written in terms of now, so it grows without being drawn anew.
      style={{
        left: percent(where.from),
        right: where.to === undefined ? "calc((1 - var(--now)) * 100%)" : percent(1 - where.to),
      }}
      title={reason ? `${spanText(span)}. ${reason}` : spanText(span)}
    />
  );
}

function Pin({ span, axis, width }: { span: Span; axis: Range; width: number }) {
  const due = ms(span.dueMs);
  if (due === undefined || span.toMs !== undefined || due < axis.start || due >= axis.end) return null;
  const label = dueText(span);
  const left = at(axis, due);
  return (
    <span
      className="pin"
      style={{ left: percent(left) }}
      data-label={fits(label, left, 1, width) ? label : undefined}
      title={label}
    />
  );
}

function laneText(row: RunRow): string {
  const current = row.spans.filter(({ toMs }) => toMs === undefined).at(-1) ?? row.spans.at(-1);
  return `${row.flow} ${row.key}: ${runState(row).word}${current ? `. ${spanText(current)}` : ""}`;
}

type LanesProps = { rows: RunRow[]; flows: FlowRow[]; linked: Linked; start: number; end: number; width: number };

// Apart from the clock and remembered, so that a second that passes moves the line of now and draws no lane.
const Lanes = memo(function Lanes({ rows, flows, linked, start, end, width }: LanesProps) {
  useSettings(); // How times are written.
  const axis = { start, end };
  const due = dueMarks(axis, flows, width);
  const dueNames = due.map(({ time, flows }) => `${flows.join(", ")} ${formatTime(time)}`);
  return (
    <>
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
      {rows.map((row) => (
        <div
          key={row.run}
          className={linked.lit === row.run ? "lane-row is-linked" : "lane-row"}
          {...linked.link(row.run)}
        >
          <div className="label">
            <RunLink row={row} />
          </div>
          <div className="lane" role="img" aria-label={laneText(row)}>
            {row.spans.map((span, index) => (
              // biome-ignore lint/suspicious/noArrayIndexKey: a span has no id, and nothing is kept per bar
              <Bar key={index} span={span} axis={axis} row={row} />
            ))}
            {row.spans.map((span, index) => (
              // biome-ignore lint/suspicious/noArrayIndexKey: as above
              <Pin key={index} span={span} axis={axis} width={width} />
            ))}
          </div>
        </div>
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
  const [minutes, setMinutes] = useState<Minutes>(40);
  const [ref, width] = useWidth();
  const now = useNow(head);
  const axis = axisAt(now, minutes);
  const position = at(axis, now);
  return (
    <section aria-labelledby="clock">
      <div className="section-head">
        <h2 id="clock">Against the clock</h2>
        <div className="right">
          <Segmented label="Time shown" choices={SPANS} value={minutes} onChange={setMinutes} />
        </div>
      </div>
      <p className="sr-only">
        A picture of the unfinished runs over time, one row per run in the order of the board. The board above says in
        text where each run is and why.
      </p>
      <div
        className="sheet diagram"
        style={{ "--grid": percent(axis.step / (axis.end - axis.start)) } as CSSProperties}
      >
        <div className="axis">
          <div className="label">Run</div>
          <div className="ticks" ref={ref} aria-hidden="true">
            {ticks(axis, now, width).map(
              ({ time, left, hidden, minor }) =>
                !hidden && (
                  <span key={time} className={minor ? "minor" : undefined} style={{ left: percent(left) }}>
                    {hourAndMinute(time)}
                  </span>
                ),
            )}
          </div>
        </div>
        <div className="lanes" style={{ "--now": position } as CSSProperties}>
          <Lanes rows={rows} flows={overview.flows} linked={linked} start={axis.start} end={axis.end} width={width} />
          <div className="overlay" aria-hidden="true">
            <div className="now">
              <b>{formatTime(now).slice(-8)}</b>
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
      <Notes head={head} flowsLeftOut={overview.flowsLeftOut} />
    </section>
  );
}
