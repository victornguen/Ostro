// The unfinished runs, then those that ended: every one that history holds where the node keeps history, and the latest
// that the node remembers where it keeps none. The filters are part of the address.
import { type InfiniteData, useInfiniteQuery, useQuery } from "@tanstack/react-query";
import { Link, useLocation, useNavigate, useRouterState, useSearch } from "@tanstack/react-router";
import { useEffect, useId, useRef, useState } from "react";
import { endedRunsQuery, overviewQuery, serverWords } from "../api/client";
import { formatTime, ms, nodeName } from "../api/clock";
import { gapWords, kept, merged, type PastFilter, pastFilter, upToWords } from "../api/history";
import { useLive } from "../api/live";
import { filtered, isRunId, type RunFilter, runState } from "../api/run";
import { useSettings } from "../api/settings";
import { RunTable } from "../components/Board";
import { useLinked } from "../components/linked";
import { PageHead } from "../components/PageHead";
import { FIND } from "../components/Shell";
import { Unanswered } from "../components/Unanswered";
import { Button } from "../components/ui/button";
import type { EndedRuns, Head, Overview } from "../gen/console_pb";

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

// What an empty list says was looked for. With history's rows on it, the node's unfinished runs and history are not
// searched alike: a key typed from the middle finds the one and not the other.
function emptied({ flow, state, key }: RunFilter, withHistory: boolean): string {
  if (key !== undefined) {
    const others = flow !== undefined || state !== undefined;
    const none = `${others ? "With these filters no" : "No"} listed`;
    if (!withHistory) return `${none} run has a key with "${key}".`;
    // A state chosen beside history's rows is one that only a run that ended can have.
    const ended = "finds no ended run whose key starts with";
    if (state !== undefined) return `With these filters history ${ended} "${key}", capitals counted.`;
    return `${none} unfinished run has a key with "${key}", and history ${ended} it, capitals counted.`;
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
// the choices made here; an answer that changes the words by itself is not told. While `awaited`, the choice has not been
// answered and the words are not yet what it gave.
function useSettled(words: string, asked: number, awaited: boolean): string {
  const [said, setSaid] = useState("");
  const latest = useRef(words);
  latest.current = words;
  useEffect(() => {
    if (asked === 0 || awaited) return;
    // Emptied first: words that are those of the last result would change nothing, and would not be read.
    setSaid("");
    const timer = setTimeout(() => setSaid(latest.current), SETTLED_MS);
    return () => clearTimeout(timer);
  }, [asked, awaited]);
  // Then taken away: an answer may change the rows, and the words would stand beside them.
  useEffect(() => {
    if (!said) return;
    const timer = setTimeout(() => setSaid(""), SAID_MS);
    return () => clearTimeout(timer);
  }, [said]);
  return said;
}

// `value` once it has been left alone for so long.
function useLater<T>(value: T, delay: number): T {
  const [later, setLater] = useState(value);
  useEffect(() => {
    const timer = setTimeout(() => setLater(value), delay);
    return () => clearTimeout(timer);
  }, [value, delay]);
  return later;
}

// Longer than the pause between two letters: history is asked for a key once it has been typed.
const TYPED_MS = 300;

// The key of the query that is not made, of a filter that history is not asked.
const NOTHING: PastFilter = { flow: "", states: [], keyStart: "" };

// History's side of the list. What it last said is held, whatever it was asked for: a query forgets its error each time
// it asks again, and a new filter starts with nothing.
function usePast(filter: RunFilter) {
  const key = useLater(filter.key, TYPED_MS);
  const wanted = pastFilter({ ...filter, key });
  const of = JSON.stringify(wanted);
  const query = useInfiniteQuery({ ...endedRunsQuery(wanted ?? NOTHING), enabled: wanted !== undefined });
  const [held, setHeld] = useState<{ data?: InfiniteData<EndedRuns>; error: Error | null; of?: string }>({
    error: null,
  });
  // Once a filter has an answer, be it an error, the rows held are its own: those of the filter before are borrowed only
  // until then. A failed filter would otherwise list another's rows as all that history holds of it.
  if (wanted && (query.data || query.error) && (query.data !== held.data || query.error !== held.error)) {
    setHeld({ data: query.data, error: query.error, of });
  }
  // What the last "Older" failed with. While that is history's last word it tells of the press alone: history is called
  // silent only of a first page asked again, and with a second page shown nothing asks for that.
  const [failure, setFailure] = useState<Error>();
  const ofOlder = wanted !== undefined && held.error === failure && failure !== undefined && kept(held) === "silent";
  // A choice since then ends what is said of the press. It may ask history the same, and then the error stays held.
  const [dismissed, setDismissed] = useState<Error>();
  // Absent: it was never asked, so nothing is known of it.
  const status =
    held.data || held.error ? kept(ofOlder ? { data: held.data, error: null } : held) : wanted && "waiting";
  // The filter on screen has had no answer yet. Asking a silent history again is not that, but coming back to a filter
  // is: its rows are still held, and its query is a new one.
  const unasked = held.data !== undefined && !query.data && !query.error;
  const pending = wanted !== undefined && (key !== filter.key || held.of !== of || unasked);
  return {
    asked: wanted !== undefined,
    status,
    error: held.error,
    failed: ofOlder && failure !== dismissed,
    dismiss: () => setDismissed(failure),
    // Those of the last filter that was answered, until this one is: the list holds them to the filter on screen.
    pages: (status !== "not kept" && held.data?.pages) || [],
    pending,
    more: !pending && query.hasNextPage,
    fetching: query.isFetchingNextPage,
    older: async () => {
      const result = await query.fetchNextPage();
      if (result.error) setFailure(result.error);
      return result;
    },
  };
}

const OLDER_FAILED = "Older runs could not be fetched. Press Older to try again.";

// The sentences about ended runs at the foot of the list. `key` is what the list is narrowed by.
function pastNotes(past: ReturnType<typeof usePast>, head: Head, key?: string) {
  const { asked, status, pages, pending, error, failed } = past;
  // Only unfinished runs are asked for: nothing is claimed of those that ended.
  if (!asked) return [];
  if (status === "not kept") return ["Older runs are not kept yet."];
  // Nor of what history holds before it has answered the filter on screen.
  if (pending) return ["Waiting for history."];
  const history = pages[0]?.history;
  if (status === "silent") {
    // Without a server's words nobody that could answer was reached, so it is not history that is silent. Nor is it
    // told of the node, whose other calls may well be answered: the top bar says of it what they tell.
    const gone = serverWords(error) === undefined;
    const who = gone ? "The call for ended runs got no answer" : "History does not answer";
    // The time of its latest fact: its runs are as new as that for certain.
    const as = gone ? "The ended runs are" : "Its runs are";
    return [
      history?.timeMs ? `${who}. ${as} as of ${formatTime(ms(history.timeMs))}.` : `${who}, so older runs are missing.`,
    ];
  }
  if (!history) return [];
  return [
    upToWords(history, head),
    key !== undefined &&
      "History finds a key by its start, capitals counted; an unfinished run is found by any part of its key.",
    gapWords(history.gaps),
    failed && OLDER_FAILED,
  ];
}

// What history can tell of a run that ended, offered whether or not such a run is on the page.
const ENDED_STATES = ["Succeeded", "Failed", "Cancelled"];

function List({ overview, head }: { overview: Overview; head: Head }) {
  const { runs, runsLeftOut, ended } = overview;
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
  const past = usePast(chosen);
  // History has answered: what it can tell of fills the two choices, whatever is chosen now.
  const known = past.pages.length > 0;
  // Ended runs are then history's. Before that, where none is kept and where only unfinished runs are asked for, the
  // page is as without it.
  const withHistory = known && past.asked;
  const rows = withHistory
    ? merged(
        overview,
        // The first page's time: a run that ended since that page was read is in none of them.
        { rows: past.pages.flatMap((page) => page.runs), upTo: ms(past.pages[0].history?.timeMs) ?? 0 },
        chosen,
      )
    : filtered(all, chosen);
  const [asked, setAsked] = useState(0);
  // The first run that "Older" brought, until its link has had the focus.
  const [first, setFirst] = useState<string>();
  const choose = (search: RunFilter, text = search.key ?? "") => {
    setTyped(text);
    setFirst(undefined);
    past.dismiss();
    setAsked((times) => times + 1);
    void navigate({ to: "/runs", search, replace: true });
  };
  const section = useRef<HTMLElement>(null);
  const button = useRef<HTMLButtonElement>(null);
  const older = async () => {
    if (past.fetching) return;
    const shown = new Set(rows.map(({ run }) => run));
    const { data, isError } = await past.older();
    // The rows are as they were: only words tell what the press gave.
    if (isError) return setAsked((times) => times + 1);
    setFirst(data?.pages.at(-1)?.runs.find(({ run }) => !shown.has(run))?.run);
  };
  // Once its row is drawn.
  useEffect(() => {
    if (first === undefined) return;
    const link = section.current?.querySelector<HTMLElement>(`tbody a[href="/runs/${first}"]`);
    if (!link) return;
    setFirst(undefined);
    // The focus is where the press left it, or nowhere since the button is gone. One who has gone on keeps it.
    if (document.activeElement === button.current || document.activeElement === document.body) link.focus();
    setAsked((times) => times + 1);
  });
  const flowsThere = known ? overview.flows.map(({ id }) => id) : all.map(({ flow }) => flow);
  const flows = choices(flowsThere.sort(), filter.flow);
  const single = GROUPS.some(([group]) => group === filter.state) ? undefined : filter.state;
  const states = choices([...all.map((row) => runState(row).word), ...(known ? ENDED_STATES : [])], single);
  // Of digits that no listed key has, a server may still know the run: the latest to end are far more than it lists.
  const number = key !== undefined && isRunId(key) ? String(BigInt(key)) : undefined;
  const open = number !== undefined && (
    <Link className="underline" to="/runs/$run" params={{ run: number }}>
      Open run {number}
    </Link>
  );
  // With history a run that the node lists may be in no part of the list, so then only a filter can be blamed.
  const narrowed = filter.flow !== undefined || filter.state !== undefined || key !== undefined;
  const blamed = runsLeftOut > 0 || (withHistory ? narrowed : all.length > 0);
  // Of a filter that history has not answered yet nothing is said to be missing.
  const awaited = withHistory && past.pending;
  const found = `${rows.length} ${rows.length === 1 ? "run" : "runs"} shown.`;
  const offered = rows.length === 0 && number !== undefined ? ` Open run ${number} is offered below.` : "";
  const why = rows.length === 0 && blamed ? ` ${emptied(chosen, withHistory)}` : "";
  // Before history first answers, the count is not yet what a choice gave.
  const words = past.failed ? OLDER_FAILED : `${found}${why}${offered}`;
  const said = useSettled(words, asked, awaited || past.status === "waiting");
  const note = [
    // Only of unfinished runs do the servers say how many there are.
    runsLeftOut > 0 &&
      filter.state !== "ended" &&
      `${runsLeftOut} more unfinished ${runsLeftOut === 1 ? "run is" : "runs are"} not listed: the servers list only so many.`,
    // Where the sheet itself says that history is waited for, it is not said twice.
    ...(awaited && rows.length === 0 ? [] : pastNotes(past, head, key)),
  ]
    .filter(Boolean)
    .join(" ");
  return (
    <section ref={section} aria-labelledby="runs">
      <span role="status" className="sr-only">
        {said}
      </span>
      <div className="section-head">
        <h2 id="runs">
          {withHistory ? "Unfinished and ended" : "Unfinished and latest ended"}{" "}
          <span className="count">
            {rows.length}
            {withHistory && past.more && " and older"}
          </span>
        </h2>
        {key !== undefined && !withHistory && <span className="scope">among the runs listed</span>}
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
      ) : awaited ? (
        <p className="sheet empty">Waiting for history. {open}</p>
      ) : blamed ? (
        <div className="sheet empty">
          <p>
            <strong>{emptied(chosen, withHistory)}</strong>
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
          No run is unfinished, and{" "}
          {withHistory ? "history holds none that ended" : `${nodeName(head.node)} lists none that ended`}. {open}
        </p>
      )}
      {withHistory && past.more && (
        <div className="mt-3">
          <Button ref={button} aria-disabled={past.fetching} className="aria-disabled:opacity-60" onClick={older}>
            {past.fetching ? "Asking for older" : "Older"}
          </Button>
        </div>
      )}
      {note && <p className="note">{note}</p>}
    </section>
  );
}
