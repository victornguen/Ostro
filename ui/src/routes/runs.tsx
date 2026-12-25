// Every run the servers still know: the unfinished ones, then those that ended. The filters are part of the address.
import { useQuery } from "@tanstack/react-query";
import { Link, useLocation, useNavigate, useRouterState, useSearch } from "@tanstack/react-router";
import { useEffect, useId, useRef, useState } from "react";
import { overviewQuery } from "../api/client";
import { nodeName } from "../api/clock";
import { useLive } from "../api/live";
import { filtered, isRunId, type RunFilter, runState } from "../api/run";
import { useSettings } from "../api/settings";
import { RunTable } from "../components/Board";
import { useLinked } from "../components/linked";
import { PageHead } from "../components/PageHead";
import { FIND } from "../components/Shell";
import { Unanswered } from "../components/Unanswered";
import { Button } from "../components/ui/button";
import type { Head, Overview } from "../gen/console_pb";

const GROUPS = [
  ["unfinished", "Unfinished"],
  ["ended", "Ended"],
] as const;

export function Runs() {
  const answer = useQuery(overviewQuery());
  const { data } = answer;
  useSettings(); // How times are written.
  return (
    <>
      <PageHead title="Runs" live={useLive(answer)} />
      {data?.head ? <List overview={data} head={data.head} /> : <Unanswered />}
    </>
  );
}

// What was chosen stays a choice when no run has it any more.
const choices = (present: string[], chosen?: string) => [
  ...new Set(chosen === undefined ? present : [...present, chosen]),
];

function Pick(props: {
  label: string;
  value?: string;
  options: (readonly [string, string])[];
  onChange: (value?: string) => void;
}) {
  const { label, value, options, onChange } = props;
  const id = useId();
  return (
    <div className="pick">
      <label htmlFor={id}>{label}</label>
      <select id={id} value={value ?? ""} onChange={(event) => onChange(event.target.value || undefined)}>
        <option value="">All</option>
        {options.map(([value, words]) => (
          <option key={value} value={value}>
            {words}
          </option>
        ))}
      </select>
    </div>
  );
}

// The key as it is typed narrows the rows on the page; it is kept in the address, like the other two filters.
function Find({ value, onChange }: { value: string; onChange: (value?: string) => void }) {
  const field = useRef<HTMLInputElement>(null);
  const { shortcuts } = useSettings();
  const hash = useLocation({ select: (location) => location.hash });
  // "/" led here from another page, and the field may have come only with the first answer.
  useEffect(() => {
    if (hash === FIND) field.current?.focus();
  }, [hash]);
  return (
    <div className="pick find">
      <label htmlFor={FIND}>Key or run number</label>
      <input
        ref={field}
        id={FIND}
        type="search"
        autoComplete="off"
        spellCheck={false}
        aria-keyshortcuts={shortcuts === "on" ? "/" : undefined}
        value={value}
        onChange={(event) => onChange(event.target.value || undefined)}
        onKeyDown={(event) => {
          if (event.key !== "Escape" || !value) return;
          event.preventDefault();
          onChange(undefined);
        }}
      />
    </div>
  );
}

function emptied({ flow, state, key }: RunFilter): string {
  if (key !== undefined) {
    const others = flow !== undefined || state !== undefined;
    return `${others ? "With these filters no" : "No"} listed run has a key with "${key}".`;
  }
  if (state === undefined) return `No run${flow === undefined ? "" : ` of flow ${flow}`} is listed.`;
  const run = flow === undefined ? "No listed run" : `No listed run of flow ${flow}`;
  if (state === "unfinished") return `${run} is unfinished.`;
  return state === "ended" ? `${run} has ended.` : `${run} is in the state "${state}".`;
}

// Longer than the pause between two letters.
const SETTLED_MS = 500;
// Long enough to be read out.
const SAID_MS = 5000;

// What a screen reader is told: `words` as they stand once a choice has been left alone for a moment. `asked` counts
// the choices made here; an answer that changes the words by itself is not told.
function useSettled(words: string, asked: number): string {
  const [said, setSaid] = useState("");
  const latest = useRef(words);
  latest.current = words;
  useEffect(() => {
    if (asked === 0) return;
    // Emptied first: words that are those of the last result would change nothing, and would not be read.
    setSaid("");
    const timer = setTimeout(() => setSaid(latest.current), SETTLED_MS);
    return () => clearTimeout(timer);
  }, [asked]);
  // Then taken away: an answer may change the rows, and the words would stand beside them.
  useEffect(() => {
    if (!said) return;
    const timer = setTimeout(() => setSaid(""), SAID_MS);
    return () => clearTimeout(timer);
  }, [said]);
  return said;
}

function List({ overview: { runs, runsLeftOut, ended }, head }: { overview: Overview; head: Head }) {
  const filter = useSearch({ from: "/runs" });
  const navigate = useNavigate();
  const linked = useLinked();
  const all = [...runs, ...ended];
  // What the field holds. The address follows it, a moment later: a field bound to the address would put the caret at
  // its end after every letter.
  const [typed, setTyped] = useState(filter.key ?? "");
  // Which entry of the history is on screen. Choosing replaces the entry, so only a link and the way back and forth
  // change it. It is taken of the resolved address, which changes no earlier than the search does.
  const entry = useRouterState({ select: ({ resolvedLocation }) => resolvedLocation?.state.__TSR_index });
  const last = useRef(entry);
  useEffect(() => {
    const moved = last.current !== entry;
    last.current = entry;
    // The address leads then, and whenever the field has no focus to disturb.
    if (moved || document.activeElement?.id !== FIND) setTyped(filter.key ?? "");
  }, [entry, filter.key]);
  // A pasted key or number often brings a space along. The field keeps what was typed.
  const key = typed.trim() || undefined;
  const chosen: RunFilter = { ...filter, key };
  const rows = filtered(all, chosen);
  const [asked, setAsked] = useState(0);
  const choose = (search: RunFilter, text = search.key ?? "") => {
    setTyped(text);
    setAsked((times) => times + 1);
    void navigate({ to: "/runs", search, replace: true });
  };
  const flows = choices(all.map(({ flow }) => flow).sort(), filter.flow);
  const single = GROUPS.some(([group]) => group === filter.state) ? undefined : filter.state;
  const states = choices(
    all.map((row) => runState(row).word),
    single,
  );
  // Of digits that no listed key has, a server may still know the run: the latest to end are far more than it lists.
  const number = key !== undefined && isRunId(key) ? String(BigInt(key)) : undefined;
  const open = number !== undefined && (
    <Link className="underline" to="/runs/$run" params={{ run: number }}>
      Open run {number}
    </Link>
  );
  const found = `${rows.length} ${rows.length === 1 ? "run" : "runs"} shown.`;
  const offered = rows.length === 0 && number !== undefined ? ` Open run ${number} is offered below.` : "";
  const why = rows.length === 0 && all.length > 0 ? ` ${emptied(chosen)}` : "";
  const said = useSettled(`${found}${why}${offered}`, asked);
  return (
    <section aria-labelledby="runs">
      <span role="status" className="sr-only">
        {said}
      </span>
      <div className="section-head">
        <h2 id="runs">
          Unfinished and latest ended <span className="count">{rows.length}</span>
        </h2>
        {key !== undefined && <span className="scope">among the runs listed</span>}
        <div className="right filters">
          <Find value={typed} onChange={(text) => choose({ ...chosen, key: text?.trim() || undefined }, text ?? "")} />
          <Pick
            label="Flow"
            value={filter.flow}
            options={flows.map((flow) => [flow, flow])}
            onChange={(flow) => choose({ ...chosen, flow })}
          />
          <Pick
            label="State"
            value={filter.state}
            options={[...GROUPS, ...states.map((state) => [state, state] as const)]}
            onChange={(state) => choose({ ...chosen, state })}
          />
        </div>
      </div>
      {rows.length > 0 ? (
        <RunTable rows={rows} now={head.nowMs} linked={linked} />
      ) : all.length > 0 || runsLeftOut > 0 ? (
        <div className="sheet empty">
          <p>
            <strong>{emptied(chosen)}</strong>
          </p>
          <div className="mt-3 flex flex-wrap items-center gap-x-4 gap-y-2">
            <Button
              onClick={() => {
                choose({});
                // The button goes with this sheet. The field is where the next search begins.
                document.getElementById(FIND)?.focus();
              }}
            >
              Show all runs
            </Button>
            {open}
          </div>
        </div>
      ) : (
        <p className="sheet empty">
          No run is unfinished, and {nodeName(head.node)} lists none that ended. {open}
        </p>
      )}
      <p className="note">
        {/* Only of unfinished runs do the servers say how many there are. */}
        {runsLeftOut > 0 &&
          filter.state !== "ended" &&
          `${runsLeftOut} more unfinished ${runsLeftOut === 1 ? "run is" : "runs are"} not listed: the servers list only so many. `}
        Older runs are not kept yet.
      </p>
    </section>
  );
}
