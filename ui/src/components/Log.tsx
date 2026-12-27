// What an attempt of a task printed, in its run's sheet: a choice of the attempt where there were several, the text in a
// box that stays at the newest lines until its reader goes elsewhere in it, and in words why there is none, or no more.
import { Code } from "@connectrpc/connect";
import { useMutation, useQuery } from "@tanstack/react-query";
import { type MouseEvent, type ReactNode, type RefObject, useEffect, useLayoutEffect, useRef, useState } from "react";
import { type ByHand, type HeldLog, logQuery, readByHand, serverWords, takeUp } from "../api/client";
import { formatTime, ms, serverNow } from "../api/clock";
import { taskState } from "../api/flow";
import { hasEarlier, type Log, logFault, logText, type Part } from "../api/log";
import { sentence } from "../api/remark";
import { useSettings } from "../api/settings";
import { SpanKind, type TaskRow, TaskState } from "../gen/console_pb";
import { Copy } from "./Copy";
import { Button } from "./ui/button";

const LOST = "Nothing more has arrived from the worker for this attempt.";
const LATER = "Later lines are not shown here.";
// The states in which a worker may still be running the latest attempt.
const LIVE: ReadonlySet<TaskState> = new Set([TaskState.ASSIGNED, TaskState.RUNNING, TaskState.CANCELLING]);
const ENDED: Partial<Record<SpanKind, string>> = {
  [SpanKind.SUCCEEDED]: "succeeded",
  [SpanKind.FAILED]: "failed",
  [SpanKind.CANCELLED]: "cancelled",
};
// What of the newest lines a screen reader is told at a time.
const SAID = 500;

const endingOf = ({ spans }: TaskRow, attempt: number) =>
  spans.find((span) => span.attempt === attempt && ENDED[span.kind] !== undefined);

// How an attempt came out, or how the latest one stands; empty where the page cannot tell.
function outcome(task: TaskRow, attempt: number): string {
  if (attempt === task.attempt) {
    if (task.state === TaskState.RETRY_WAIT) return "failed";
    // An assignment that no agent took leaves the task ready again.
    if (task.state !== TaskState.READY && task.state !== TaskState.PENDING) return taskState(task).word.toLowerCase();
  }
  const ending = endingOf(task, attempt);
  return ending ? (ENDED[ending.kind] ?? "") : "";
}

// In words why the log, or more of it, cannot be had. `since`: of a log that is partly shown, when it was last read.
function faultWords(error: Error, updates: number, since?: number): string {
  const said = serverWords(error);
  const { code, final } = logFault(error);
  // Which of the things it lacks: the server alone says.
  if (code === Code.FailedPrecondition && said) return sentence(said[0].toUpperCase() + said.slice(1));
  if (code === Code.DataLoss) {
    return `What the store holds as this log is damaged, so ${since ? "no more of it is shown" : "it is not shown"}.`;
  }
  const words = said ?? "the call got no answer";
  if (since !== undefined) return sentence(`Not refreshed since ${formatTime(since)}: ${words}`);
  const what = said ? sentence(`The log cannot be shown: ${said}`) : "The call for the log got no answer.";
  if (final) return what;
  return `${what} ${updates ? "The page keeps asking." : "Updates are paused, so the page does not ask again."}`;
}

const notRead = (what: string, error: Error) =>
  sentence(`${what} could not be read: ${serverWords(error) ?? "the call got no answer"}`);

const atBottom = ({ scrollHeight, scrollTop, clientHeight }: HTMLElement) =>
  scrollHeight - scrollTop - clientHeight < 4;

// Whether text in the box is selected: it is then being read, wherever the box stands.
function selects(box: HTMLElement | null): boolean {
  const selection = document.getSelection();
  return !!selection && !selection.isCollapsed && !!box?.contains(selection.anchorNode);
}

const RELEASES = ["pointerup", "pointercancel", "pointermove"] as const;

type TextProps = {
  name: string;
  log: Log;
  box: RefObject<HTMLDivElement | null>;
  following: RefObject<boolean>;
  follow: (at: boolean) => void;
  // Set for the next change of the text, which the box then shows from its end.
  jump: RefObject<boolean>;
  // Whether the box holds more than it shows.
  tall: boolean;
  setTall: (tall: boolean) => void;
  // What stands over the text.
  children: ReactNode;
};
function Text({ name, log, box, following, follow, jump, tall, setTall, children }: TextProps) {
  const pressed = useRef(false);
  const own = useRef<HTMLDivElement>(null);
  // Where the box was left, to tell a reader who has moved it from a box that was made smaller.
  const left = useRef(0);
  // Whether the window that is drawn stands off the newest lines.
  const stood = useRef(log.behind);
  // Read before React changes the text: where the reader is, and two parts that will tell how far the text moved.
  const element = own.current;
  const before = element && {
    top: element.scrollTop,
    // A window that stands off the newest lines follows nothing, also as it reaches them: what is added comes below.
    bottom:
      !(stood.current || log.behind) && following.current && (element.scrollTop === left.current || atBottom(element)),
    marks: ["pre > span:first-child", "pre > span:last-child"].map((selector) => {
      const part = element.querySelector<HTMLElement>(selector);
      return { part, top: part?.offsetTop ?? 0 };
    }),
  };
  const offered = hasEarlier(log);
  // biome-ignore lint/correctness/useExhaustiveDependencies: the box moves only when its text does
  useLayoutEffect(() => {
    const now = own.current;
    if (!now) return;
    if (!before || jump.current || (before.bottom && !pressed.current && !selects(now))) {
      now.scrollTop = now.scrollHeight;
    } else {
      // What is read stays where it is, whatever came or went above it. Only then is the box told where to stand:
      // otherwise that would cut off a scroll that the reader has under way.
      const mark = before.marks.find(({ part }) => part?.isConnected);
      const moved = mark?.part ? mark.part.offsetTop - mark.top : 0;
      if (moved !== 0) now.scrollTop = before.top + moved;
    }
    jump.current = false;
    stood.current = log.behind;
    left.current = now.scrollTop;
    follow(atBottom(now));
    setTall(now.scrollHeight > now.clientHeight);
  }, [log.parts, offered, log.behind]);
  // The window can be made larger or smaller without a change of the text.
  useEffect(() => {
    const now = own.current;
    if (!now) return;
    const observer = new ResizeObserver(() => setTall(now.scrollHeight > now.clientHeight));
    observer.observe(now);
    return () => observer.disconnect();
  }, [setTall]);
  const press = () => {
    pressed.current = true;
    const release = (event: PointerEvent) => {
      // Some browsers tell of no release of a scrollbar: a pointer that moves with no button down says it too.
      if (event.type === "pointermove" && event.buttons !== 0) return;
      pressed.current = false;
      for (const each of RELEASES) removeEventListener(each, release);
    };
    for (const each of RELEASES) addEventListener(each, release);
  };
  return (
    // biome-ignore lint/a11y/useSemanticElements: a section would lose the line breaks
    <div
      ref={(node) => {
        own.current = node;
        box.current = node;
      }}
      // Only where it scrolls does it keep the wheel to itself.
      className={tall ? "code-text log-text is-tall" : "code-text log-text"}
      role="region"
      aria-label={name}
      // biome-ignore lint/a11y/noNoninteractiveTabindex: the keyboard scrolls what has the focus
      tabIndex={0}
      onPointerDown={press}
      onScroll={({ currentTarget }) => {
        left.current = currentTarget.scrollTop;
        follow(atBottom(currentTarget));
      }}
    >
      {children}
      <pre>
        {log.parts.map(({ from, text, open }) => (
          <span key={from}>
            {text}
            {open}
          </span>
        ))}
      </pre>
    </div>
  );
}

// The newest lines, told to a screen reader as they come, for one who asks for that: not on every answer.
type AnnounceProps = { on: boolean; turn: (on: boolean) => void; parts: Part[]; next: number };
function Announce({ on, turn, parts, next }: AnnounceProps) {
  const [said, setSaid] = useState("");
  const heard = useRef(next);
  useEffect(() => {
    const newer = parts.filter(({ from }) => from >= heard.current);
    if (on && newer.length > 0) {
      setSaid(
        newer
          .map(({ text, open }) => text + open)
          .join("")
          .slice(-SAID),
      );
    }
    heard.current = next;
  }, [on, parts, next]);
  return (
    <>
      <label className="log-announce sr-only focus-within:not-sr-only">
        <input type="checkbox" checked={on} onChange={({ target }) => turn(target.checked)} />
        Announce new lines
      </label>
      <p data-testid="said" role="status" className="sr-only">
        {on ? said : ""}
      </p>
    </>
  );
}

type AttemptProps = Props & {
  attempt: number;
  // Says whether the reader of this log follows its newest lines.
  reading: RefObject<() => boolean>;
  // What the head of the box begins with.
  children: ReactNode;
};
// The box of one attempt's log: all that is kept of an attempt goes with it.
function AttemptLog({ run, task, endedMs, attempt, reading, children }: AttemptProps) {
  const { updates } = useSettings();
  const [held] = useState<HeldLog>(() => ({ reads: 0, byHand: false }));
  const over = attempt < task.attempt || !LIVE.has(task.state);
  // When it was over: as recorded, or else when this sheet first saw it so.
  const seen = useRef<number>(undefined);
  if (over) seen.current ??= serverNow() ?? Date.now();
  const since = over ? (ms(endingOf(task, attempt)?.toMs) ?? ms(endedMs) ?? seen.current) : undefined;

  const box = useRef<HTMLDivElement>(null);
  const following = useRef(true);
  const [atEnd, setAtEnd] = useState(true);
  const [tall, setTall] = useState(false);
  const follow = (at: boolean) => {
    following.current = at;
    setAtEnd(at);
  };
  const follows = () => following.current && !selects(box.current);
  reading.current = () => follows() && !held.log?.behind;

  const answer = useQuery(logQuery(run, task.id, attempt, held, { follows, overSince: () => since }));
  const log = answer.data === undefined ? undefined : held.log;
  // A query without an answer forgets why each time it asks again.
  const [kept, setKept] = useState<Error>();
  if (answer.error && answer.error !== kept) setKept(answer.error);
  const error = answer.error ?? (log ? undefined : kept);
  const fault = error && logFault(error);
  // Whether the page waits for its reader to ask again.
  const stopped = log?.lost || (fault && (fault.code === Code.FailedPrecondition || (!fault.final && !updates)));

  const jump = useRef(false);
  const paged = useRef(false);
  // Aborted as this log leaves the screen.
  const left = useRef<AbortController>(undefined);
  useEffect(() => {
    const controller = new AbortController();
    left.current = controller;
    return () => controller.abort();
  }, []);
  const act = useMutation({
    // What was asked would else be kept for minutes, and with it the window.
    gcTime: 0,
    mutationFn: async (what: ByHand) => {
      const was = held.log;
      await readByHand(run, task.id, attempt, held, what, left.current?.signal);
      // A new window of the newest lines is read from its end.
      if (what === "newest" && held.log !== was) jump.current = true;
    },
  });
  // The button that had the focus may be gone with what it was for: the focus goes to the text, or else to the words
  // that stand in its place.
  const button = useRef<Element>(null);
  const note = useRef<HTMLDivElement>(null);
  useLayoutEffect(() => {
    if (!button.current || button.current.isConnected) return;
    button.current = null;
    if (document.activeElement === document.body) (box.current ?? note.current)?.focus({ preventScroll: true });
  });
  const ask = (what: ByHand, event: MouseEvent) => {
    // Marked here and at once: a second click can come before anything is drawn anew.
    if (held.byHand) return;
    held.byHand = true;
    button.current = event.currentTarget;
    paged.current ||= what === "earlier";
    act.mutate(what);
  };
  const newest = (event: MouseEvent) => {
    document.getSelection()?.removeAllRanges();
    // A window that stands off the newest lines is read anew; else the box only goes down.
    if (log?.behind) return ask("newest", event);
    button.current = event.currentTarget;
    follow(true);
    if (box.current) box.current.scrollTop = box.current.scrollHeight;
  };

  const shown = log && log.parts.length > 0 ? log : undefined;
  const behind = shown?.behind === true;
  const running = !over && !log?.ended;
  const words = () => {
    if (error) return faultWords(error, updates);
    if (!log) return "Waiting for the log.";
    if (log.ended) return "This attempt printed nothing.";
    return log.lost ? LOST : "No output yet.";
  };
  const notes = shown && [
    shown.cut && "The log is longer than 16 MiB: only its first 16 MiB were kept.",
    behind && LATER,
    shown.lost && LOST,
    !behind && error && faultWords(error, updates, shown.at),
    act.error && act.variables !== "earlier" && notRead("The lines", act.error),
  ];
  const tryAgain = (
    <Button
      onClick={(event) => {
        button.current = event.currentTarget;
        takeUp(held);
        void answer.refetch();
      }}
    >
      {answer.isFetching ? "Trying again" : "Try again"}
    </Button>
  );
  const busy = { "aria-disabled": act.isPending, className: "aria-disabled:opacity-60" };

  return (
    <div className="code log">
      <div className="code-head">
        {children}
        {running && !behind && !answer.error && log && <span className="log-live">{updates ? "Live" : "Paused"}</span>}
        {shown?.parts.some(({ text, open }) => text || open) && (
          <Copy text={() => logText(shown)} what={`the log of ${task.id}, attempt ${attempt}`} />
        )}
      </div>
      {shown ? (
        <Text
          name={`Log of ${task.id}, attempt ${attempt}`}
          log={shown}
          {...{ box, following, follow, jump, tall, setTall }}
        >
          {hasEarlier(shown) ? (
            <div className="log-top">
              <Button {...busy} onClick={(event) => ask("earlier", event)}>
                {act.isPending && act.variables === "earlier" ? "Reading earlier" : "Show earlier"}
              </Button>
              {act.error && act.variables === "earlier" && <p role="status">{notRead("Earlier lines", act.error)}</p>}
            </div>
          ) : (
            paged.current && <p className="log-top">The beginning of the log.</p>
          )}
        </Text>
      ) : (
        <div className="code-note" ref={note} tabIndex={-1}>
          <p role="status">{words()}</p>
          {stopped && tryAgain}
        </div>
      )}
      {shown && (
        // Where the box scrolls, this keeps the height of a button, so that nothing below moves as one comes and goes.
        <div className={tall || behind ? "log-foot is-kept" : "log-foot"}>
          <p role="status" className="log-notes">
            {notes?.filter(Boolean).join(" ")}
          </p>
          <span className="log-actions">
            {behind && (
              <Button {...busy} onClick={(event) => ask("later", event)}>
                Show later
              </Button>
            )}
            {(behind || !atEnd) && (
              <Button {...busy} onClick={newest}>
                Newest
              </Button>
            )}
            {stopped && !behind && tryAgain}
          </span>
          <Lines running={running} parts={shown.parts} next={shown.next} />
        </div>
      )}
    </div>
  );
}

// Also after the log has ended, for one who asked: the last lines may arrive with the end.
function Lines({ running, ...log }: { running: boolean; parts: Part[]; next: number }) {
  const [on, turn] = useState(false);
  return running || on ? <Announce on={on} turn={turn} {...log} /> : null;
}

// `endedMs`: when the run ended, if it has.
type Props = { run: string; task: TaskRow; endedMs?: bigint };
export function TaskLog({ run, task, endedMs }: Props) {
  const reading = useRef(() => true);
  // The box and its head are made anew for another attempt: the choice takes the focus.
  const refocus = useRef(false);
  // The latest attempt, unless one was chosen by hand, or a new one would take the text from a reader of this one. That
  // is judged once, as the new one starts.
  const [view, setView] = useState({ attempt: task.attempt, latest: task.attempt, chosen: false });
  if (view.latest !== task.attempt) {
    const goes = !view.chosen && reading.current();
    // All of the box is made anew for another attempt: the focus, where it was in it, goes to the choice.
    if (goes && document.activeElement?.closest(".log")) refocus.current = true;
    setView({ ...view, latest: task.attempt, attempt: goes ? task.attempt : view.attempt });
  }
  const { attempt } = view;

  return (
    <AttemptLog key={attempt} {...{ run, task, endedMs, attempt, reading }}>
      {task.attempt > 1 ? (
        <div className="entry pick">
          <select
            ref={(select) => {
              if (!select || !refocus.current) return;
              refocus.current = false;
              select.focus({ preventScroll: true });
            }}
            aria-label="Attempt"
            value={attempt}
            onChange={({ target }) => {
              refocus.current = true;
              setView({ ...view, attempt: Number(target.value), chosen: true });
            }}
          >
            {Array.from({ length: task.attempt }, (_, before) => before + 1).map((number) => {
              const word = outcome(task, number);
              return (
                <option key={number} value={number}>
                  Attempt {number}
                  {word && ` · ${word}`}
                </option>
              );
            })}
          </select>
        </div>
      ) : (
        <span className="entry">Attempt 1{outcome(task, 1) && ` · ${outcome(task, 1)}`}</span>
      )}
      {attempt < task.attempt && <span className="log-newer">Attempt {task.attempt} is newer</span>}
    </AttemptLog>
  );
}
