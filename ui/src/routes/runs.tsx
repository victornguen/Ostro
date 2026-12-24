// Every run the servers still know: the unfinished ones, then those that ended. The filters are part of the address.
import { useQuery } from "@tanstack/react-query";
import { useNavigate, useSearch } from "@tanstack/react-router";
import { useId } from "react";
import { overviewQuery } from "../api/client";
import { nodeName } from "../api/clock";
import { useLive } from "../api/live";
import { filtered, type RunFilter, runState } from "../api/run";
import { useSettings } from "../api/settings";
import { RunTable } from "../components/Board";
import { useLinked } from "../components/linked";
import { PageHead } from "../components/PageHead";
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

function emptied({ flow, state }: RunFilter): string {
  if (state === undefined) return `No run${flow === undefined ? "" : ` of flow ${flow}`} is listed.`;
  const run = flow === undefined ? "No listed run" : `No listed run of flow ${flow}`;
  if (state === "unfinished") return `${run} is unfinished.`;
  return state === "ended" ? `${run} has ended.` : `${run} is in the state "${state}".`;
}

function List({ overview: { runs, runsLeftOut, ended }, head }: { overview: Overview; head: Head }) {
  const filter = useSearch({ from: "/runs" });
  const navigate = useNavigate();
  const linked = useLinked();
  const all = [...runs, ...ended];
  const rows = filtered(all, filter);
  const choose = (search: RunFilter) => void navigate({ to: "/runs", search, replace: true });
  const flows = choices(all.map(({ flow }) => flow).sort(), filter.flow);
  const single = GROUPS.some(([group]) => group === filter.state) ? undefined : filter.state;
  const states = choices(
    all.map((row) => runState(row).word),
    single,
  );
  return (
    <section aria-labelledby="runs">
      <div className="section-head">
        <h2 id="runs">
          Unfinished and latest ended <span className="count">{rows.length}</span>
        </h2>
        <div className="right filters">
          <Pick
            label="Flow"
            value={filter.flow}
            options={flows.map((flow) => [flow, flow])}
            onChange={(flow) => choose({ ...filter, flow })}
          />
          <Pick
            label="State"
            value={filter.state}
            options={[...GROUPS, ...states.map((state) => [state, state] as const)]}
            onChange={(state) => choose({ ...filter, state })}
          />
        </div>
      </div>
      {rows.length > 0 ? (
        <RunTable rows={rows} now={head.nowMs} linked={linked} />
      ) : all.length > 0 || runsLeftOut > 0 ? (
        <div className="sheet empty">
          <p>
            <strong>{emptied(filter)}</strong>
          </p>
          <Button className="mt-3" onClick={() => choose({})}>
            Show all runs
          </Button>
        </div>
      ) : (
        <p className="sheet empty">No run is unfinished, and {nodeName(head.node)} remembers none that ended.</p>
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
