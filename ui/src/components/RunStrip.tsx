// The latest runs of a flow that ended: a mark each, the oldest at the left, with a bar as high as the run took. It is
// one stop for the keyboard, in which the arrows, Home and End move.
import { Link } from "@tanstack/react-router";
import { type KeyboardEvent, useCallback, useLayoutEffect, useRef, useState } from "react";
import { formatLasted, formatTime, ms } from "../api/clock";
import { lasted, neverStarted } from "../api/history";
import { runState } from "../api/run";
import type { RunRow } from "../gen/console_pb";
import { StateMark } from "./StateMark";
import { cn } from "./ui/cn";

// The bar of the longest run shown, and the least a bar is: it keeps the shortest run, and one that never started, seen.
const FULL = 40;
const LEAST = 4;

function move(event: KeyboardEvent<HTMLElement>) {
  // With a modifier the key is the browser's: Alt and left is the way back.
  if (event.altKey || event.ctrlKey || event.metaKey || event.shiftKey) return;
  const links = [...event.currentTarget.querySelectorAll("a")];
  const at = links.indexOf(event.target as HTMLAnchorElement);
  const to = { ArrowLeft: at - 1, ArrowRight: at + 1, Home: 0, End: links.length - 1 }[event.key];
  if (to === undefined) return;
  event.preventDefault();
  links[to]?.focus();
}

type Props = {
  // The heading's id: it names the marks.
  labelledby: string;
  // As history gives them, the latest end first.
  rows: RunRow[];
  words: string;
  // Under the strip: how far history had got, or that it no longer answers; and where it has gaps.
  time?: string;
  gaps?: string;
  // Nothing has answered yet: the two hold their room, unseen.
  unseen: boolean;
};

export function RunStrip({ labelledby, rows, words, time, gaps, unseen }: Props) {
  const [focused, setFocused] = useState<string>();
  // The latest, until another has had the focus; and again once that one has left the strip.
  const stop = rows.some(({ run }) => run === focused) ? focused : rows[0]?.run;
  const list = useRef<HTMLOListElement>(null);
  // A mark that had the focus is leaving the strip: the focus goes to the strip's stop, and not to nowhere.
  const dropped = useRef(false);
  // React calls the cleanup while the link is still on the page.
  const watch = useCallback(
    (link: HTMLAnchorElement) => () => {
      dropped.current ||= document.activeElement === link;
    },
    [],
  );
  useLayoutEffect(() => {
    if (!dropped.current) return;
    dropped.current = false;
    list.current?.querySelector<HTMLElement>('a[tabindex="0"]')?.focus();
  });
  const longest = Math.max(0, ...rows.map((row) => lasted(row) ?? 0));
  const note = cn("note", unseen && "invisible");
  return (
    <>
      <div className="sheet strip">
        <div className="strip-scroll">
          {rows.length > 0 && (
            <ol ref={list} aria-labelledby={labelledby} onKeyDown={move}>
              {[...rows].reverse().map((row) => {
                const { word, mark, tone } = runState(row);
                const took = lasted(row);
                const unstarted = neverStarted(row) ? "never started" : "start not recorded";
                const time = row.startedMs === undefined ? unstarted : `took ${formatLasted(took)}`;
                const name = `${row.key}, ${word}, ${time}, ended ${formatTime(ms(row.endedMs))}`;
                const height = longest > 0 ? Math.max(LEAST, (FULL * (took ?? 0)) / longest) : LEAST;
                return (
                  <li key={row.run}>
                    <Link
                      ref={watch}
                      to="/runs/$run"
                      params={{ run: row.run }}
                      aria-label={name}
                      title={name}
                      tabIndex={row.run === stop ? 0 : -1}
                      onFocus={() => setFocused(row.run)}
                    >
                      <span className={`strip-bar bar-${mark}`} style={{ height }} />
                      <StateMark mark={mark} tone={tone} word={word} bare />
                    </Link>
                  </li>
                );
              })}
            </ol>
          )}
        </div>
        <p className="strip-words">{words}</p>
      </div>
      {time && <p className={note}>{time}</p>}
      {gaps && <p className={note}>{gaps}</p>}
    </>
  );
}
