// One task in a sheet over the page: what it takes and returns as its flow declares it, and of a run also what it was
// given and what it returned. Which task is part of the page's address.
import { Code, ConnectError } from "@connectrpc/connect";
import { type UseQueryResult, useQuery } from "@tanstack/react-query";
import { useNavigate, useRouter } from "@tanstack/react-router";
import { type ReactNode, useEffect, useId, useRef, useState } from "react";
import { isPatient, serverWords, type TaskAnswer, taskDataQuery } from "../api/client";
import { formatTime, ms } from "../api/clock";
import { declaredAs, readCommand } from "../api/command";
import { exactWords, shortVersion, taskState } from "../api/flow";
import type { Live } from "../api/live";
import { useMay } from "../api/me";
import { tableColumns, typeWords } from "../api/params";
import { sentence } from "../api/remark";
import { useSettings } from "../api/settings";
import {
  blockText,
  givenValue,
  inputType,
  limitWords,
  NOT_YET,
  RETURN,
  returnedValue,
  shortValue,
  sizeWords,
  sourceOf,
  standing,
  startWords,
  typeBrief,
  type Value,
} from "../api/task";
import type { Edge, InputSpec, Param, RunPage, RunRow, Stored, TaskSpec, TaskState } from "../gen/console_pb";
import { TaskCode, TaskCommand } from "./Code";
import { Copy } from "./Copy";
import { TaskLog } from "./Log";
import { Needs } from "./Needs";
import { focusHeading } from "./PageHead";
import { StateMark } from "./StateMark";
import { middle } from "./shape";
import { TaskLink } from "./TaskLink";
import { upstreamWords } from "./TaskTable";
import { Button } from "./ui/button";

// Back to the page as it was before the sheet. Where the address itself opened the sheet there is no such page behind.
function useCloseSheet() {
  const router = useRouter();
  const navigate = useNavigate();
  return () => {
    const { sheet } = router.state.location.state;
    if (sheet) router.history.go(-sheet);
    else void navigate({ to: ".", search: {}, hash: true, state: {}, replace: true, resetScroll: false });
  };
}

type FrameProps = { task: string; about: ReactNode; mark?: ReactNode; children: ReactNode };
function Frame({ task, about, mark, children }: FrameProps) {
  const id = useId();
  const dialog = useRef<HTMLDialogElement>(null);
  const heading = useRef<HTMLHeadingElement>(null);
  const opener = useRef<HTMLAnchorElement | null>(null);
  const onClose = useCloseSheet();
  useEffect(() => {
    // A link opened it, or the address did: then what has the focus is a row that the address names, or nothing.
    if (document.activeElement instanceof HTMLAnchorElement) opener.current ??= document.activeElement;
    dialog.current?.showModal();
    // The way back takes the sheet off the page without closing it, and the browser then gives the focus to nothing.
    return () => {
      const from = opener.current;
      if (from?.isConnected) from.focus({ preventScroll: true });
      else focusHeading({ preventScroll: true });
    };
  }, []);
  // Also when a name in the sheet led to another task's: it is read from its top. The heading scrolls with the keys.
  // biome-ignore lint/correctness/useExhaustiveDependencies: for each task anew
  useEffect(() => {
    dialog.current?.scrollTo?.(0, 0);
    heading.current?.focus({ preventScroll: true });
  }, [task]);
  return (
    <dialog ref={dialog} className="dialog task-sheet" aria-labelledby={id} closedby="any" onClose={onClose}>
      <div className="sheet-head">
        <div className="title">
          <p className="about">{about}</p>
          <h2 id={id} ref={heading} tabIndex={-1}>
            {task}
          </h2>
          {mark}
        </div>
        <Button className="size-8 px-0" aria-label="Close" title="Close" onClick={() => dialog.current?.close()}>
          <svg viewBox="0 0 14 14" aria-hidden="true" fill="none" stroke="currentColor" strokeWidth="1.5">
            <path d="M3 3l8 8M11 3l-8 8" strokeLinecap="round" />
          </svg>
        </Button>
      </div>
      {children}
    </dialog>
  );
}

const Part = ({ title, children }: { title: string; children: ReactNode }) => {
  const id = useId();
  return (
    <section aria-labelledby={id}>
      <h3 id={id}>{title}</h3>
      {children}
    </section>
  );
};

const Setting = ({ name, mono, children }: { name: string; mono?: boolean; children: ReactNode }) => (
  <div>
    <dt>{name}</dt>
    <dd className={mono ? "mono" : undefined}>{children}</dd>
  </div>
);

// A value that needs room: it scrolls by itself past sixteen lines.
function Box({ json, name }: { json: string; name: string }) {
  const text = blockText(json);
  return (
    <div className="value-box">
      {/* biome-ignore lint/a11y/useSemanticElements: a section would lose the line breaks */}
      {/* biome-ignore lint/a11y/noNoninteractiveTabindex: the keyboard scrolls what has the focus */}
      <pre role="region" aria-label={`Value of ${name}`} tabIndex={0}>
        {text}
      </pre>
      <Copy text={text} what={`the value of ${name}`} />
    </div>
  );
}

// What is kept elsewhere: where, and what is known of it here.
function StoredValue({ stored, name }: { stored: Stored; name: string }) {
  const { uri, versionId, checksum, size, schemaJson } = stored;
  const columns = tableColumns(schemaJson);
  const cut = (value: string, what: string) =>
    value ? (
      <span title={value}>
        {middle(value)} <Copy text={value} what={`the ${what} of ${name}`} />
      </span>
    ) : (
      <span className="muted">not recorded</span>
    );
  return (
    <div className="stored">
      <dl className="settings">
        <Setting name="Address" mono>
          {uri} <Copy text={uri} what={`the address of ${name}`} />
        </Setting>
        <Setting name="Size">{sizeWords(size)}</Setting>
        <Setting name="Version" mono={versionId !== ""}>
          {cut(versionId, "version")}
        </Setting>
        <Setting name="Checksum" mono={checksum !== ""}>
          {cut(checksum, "checksum")}
        </Setting>
      </dl>
      {columns && (
        <table>
          <thead>
            <tr>
              <th scope="col">Column</th>
              <th scope="col">Type</th>
            </tr>
          </thead>
          <tbody>
            {columns.map((column) => (
              <tr key={column.name}>
                <td>{column.name}</td>
                <td>{column.words}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  );
}

// One input or output. `value`: of a run; without it the declaration alone. Without a `name` it is the task's only
// result.
type DatumProps = {
  name?: string;
  typeJson?: string;
  // The type in words, where they are more than those of a table's size.
  type?: string;
  under?: ReactNode;
  value?: Value;
  aside?: string;
};
function OneDatum({ name, typeJson, type = typeJson && typeBrief(typeJson), under, value, aside }: DatumProps) {
  const short = value && "json" in value ? shortValue(value.json, typeJson) : undefined;
  const what = name ?? "the result";
  return (
    <li>
      <div className="datum">
        <div className="what">
          {name && <span className="name">{name}</span>}
          {type && <span className="type">{type}</span>}
          {under && <p>{under}</p>}
        </div>
        {short !== undefined && (
          <p className="told">
            {short === "" ? <span className="muted">empty text</span> : <span className="mono">{short}</span>}
          </p>
        )}
        {value && "none" in value && <p className="told in-words">{value.none}</p>}
        {!value && aside && <p className="told in-words">{aside}</p>}
      </div>
      {value && "json" in value && short === undefined && <Box json={value.json} name={what} />}
      {value && "stored" in value && <StoredValue stored={value.stored} name={what} />}
    </li>
  );
}

const source = (input: InputSpec) => {
  const { words, task } = sourceOf(input);
  return (
    <>
      {words}
      {task !== undefined && (
        <TaskLink task={task} inside>
          {task}
        </TaskLink>
      )}
    </>
  );
};

// What a version declares, as a flow's page and a run's page both have it.
type Declared = { specs: TaskSpec[]; params: Param[]; edges: Edge[] };

// `given`: what a run has of each. Without a run what is declared stands alone.
type InputsProps = { spec: TaskSpec; declared: Declared; given?: (input: InputSpec) => Value };
function Inputs({ spec, declared: { specs, params }, given }: InputsProps) {
  if (spec.inputs.length === 0) return <p className="nothing">This task takes no values.</p>;
  return (
    <ul>
      {spec.inputs.map((input) => {
        const { from } = input;
        // A constant is as well known without a run.
        const value = given?.(input) ?? (from.case === "constantJson" ? { json: from.value } : undefined);
        return (
          <OneDatum
            key={input.name}
            name={input.name}
            typeJson={inputType(input, params, specs)}
            under={source(input)}
            value={value}
          />
        );
      })}
    </ul>
  );
}

type OutputsProps = { spec: TaskSpec; returned?: (name: string) => Value };
function Outputs({ spec, returned }: OutputsProps) {
  if (spec.outputs.length === 0) return <p className="nothing">This task returns nothing.</p>;
  return (
    <ul>
      {spec.outputs.map(({ name, typeJson, inline }) => {
        const value = returned?.(name);
        const columns = value ? undefined : tableColumns(typeJson);
        return (
          <OneDatum
            key={name}
            name={name === RETURN && spec.outputs.length === 1 ? undefined : name}
            typeJson={typeJson}
            type={columns || value ? undefined : typeWords(typeJson)}
            value={value}
            aside={inline ? "kept with the run" : "stored, and passed by its address"}
            under={columns?.map((column) => `${column.name}: ${column.words}`).join(", ")}
          />
        );
      })}
    </ul>
  );
}

function Settings({ spec, edges }: { spec: TaskSpec; edges: Edge[] }) {
  const { id, rule, attempts, timeoutMs, limits, entrypoint } = spec;
  const { kind, line } = declaredAs(spec);
  const before = upstreamWords(edges).get(id);
  const none = <span className="muted">none</span>;
  return (
    <dl className="settings">
      {/* A command has a part of its own above, which holds it. */}
      {line === undefined && (
        <Setting name="Entrypoint" mono={entrypoint !== ""}>
          {entrypoint ? (
            <>
              {entrypoint} <Copy text={entrypoint} what="the entrypoint" />
            </>
          ) : (
            none
          )}
        </Setting>
      )}
      <Setting name="Kind">{kind}</Setting>
      <Setting name="Waits for">{before ?? none}</Setting>
      <Setting name="Starts">{startWords(rule, before !== undefined)}</Setting>
      <Setting name="Attempts">{attempts === 1 ? "1" : `up to ${attempts}`}</Setting>
      <Setting name="Timeout">{timeoutMs === undefined ? none : exactWords(ms(timeoutMs))}</Setting>
      <Setting name="Limits">{limitWords(limits) || none}</Setting>
    </dl>
  );
}

type PartsProps = {
  spec: TaskSpec;
  declared: Declared;
  given?: InputsProps["given"];
  returned?: OutputsProps["returned"];
};
const Parts = ({ spec, declared, given, returned }: PartsProps) => {
  const command = readCommand(spec);
  const mayRead = useMay("read-data");
  return (
    <>
      <Part title={given ? "Given" : "Takes"}>
        <Inputs spec={spec} declared={declared} given={given} />
      </Part>
      <Part title={returned ? "Returned" : "Returns"}>
        <Outputs spec={spec} returned={returned} />
      </Part>
      {/* Only a Python task has a hash of its source. */}
      {spec.codeHash && (
        <Part title="Code">
          {/* Anew for each task, and for each text of one: nothing of another's failure or focus stays. */}
          {mayRead ? (
            <TaskCode key={`${spec.id} ${spec.codeHash}`} spec={spec} />
          ) : (
            <Needs permission="read-data">The source needs</Needs>
          )}
        </Part>
      )}
      {command && (
        <Part title="Command">
          <TaskCommand spec={spec} read={command} />
        </Part>
      )}
      <Part title="Declared settings">
        <Settings spec={spec} edges={declared.edges} />
      </Part>
    </>
  );
};

const Missing = ({ children }: { children: ReactNode }) => <p className="nothing is-alone">{children}</p>;

type DeclaredSheetProps = {
  task: string;
  flow: string;
  version: string;
  declared: Declared;
  // A run of this version that has the task.
  run?: RunRow;
};
export function DeclaredSheet({ task, flow, version, declared, run }: DeclaredSheetProps) {
  const spec = declared.specs.find(({ id }) => id === task);
  return (
    <Frame
      task={task}
      about={spec ? `Task of ${flow}, as version ${shortVersion(version)} declares it` : `Task of ${flow}`}
    >
      {spec ? (
        <>
          {run && (
            <p className="lead">
              <TaskLink task={task} run={run.run}>
                What it was given and returned in run {run.key}
              </TaskLink>
            </p>
          )}
          <Parts spec={spec} declared={declared} />
        </>
      ) : (
        <Missing>
          The current version of {flow} has no task {task}.
        </Missing>
      )}
    </Frame>
  );
}

// Why values are missing, once it is no matter of a moment, and whether they are for good. Right after a run ends nobody
// has them for one.
function useWhyNot(
  missing: boolean,
  { data, error, errorUpdateCount }: Pick<UseQueryResult<TaskAnswer>, "data" | "error" | "errorUpdateCount">,
): { why?: string; forGood?: boolean } {
  const { updates } = useSettings();
  // A query without data forgets its error each time it asks again. One with an answer keeps it until the next.
  const [held, setHeld] = useState<Error>();
  if (error && error !== held) setHeld(error);
  const failed = data ? error : held;
  if (!failed || !missing) return {};
  if (ConnectError.from(failed).code === Code.FailedPrecondition) {
    const what = data ? "is missing here" : "the task was given and returned";
    return { why: `This run ended and this server keeps no history, so what ${what} is not known.`, forGood: true };
  }
  if (isPatient({ data, errorUpdateCount }) && updates) return {};
  const words = serverWords(failed);
  const values = data ? "the missing values" : "these values";
  const what = words
    ? sentence(`The server cannot tell ${values} yet: ${words}`)
    : `The call for ${values} got no answer.`;
  return {
    why: `${what} ${updates ? "The page keeps asking." : "Updates are paused, so the page does not ask again."}`,
  };
}

type RunSheetProps = {
  task: string;
  page: RunPage;
  row: RunRow;
  // Of a page that asks for the run again.
  live?: Live;
  // How the task stands in the run: its attempts, times and failure.
  facts?: ReactNode;
};
export function RunSheet({ task, page, row, live, facts }: RunSheetProps) {
  const spec = page.specs.find(({ id }) => id === task);
  const inRun = page.tasks.find(({ id }) => id === task);
  const mayRead = useMay("read-data");
  return (
    <Frame
      task={task}
      about={`Task of ${row.flow}, run ${row.key}`}
      mark={
        inRun && (
          <span role="status">
            <StateMark {...taskState(inRun)} />
          </span>
        )
      }
    >
      {live?.stale && <p className="lead is-warned">Not refreshed since {formatTime(live.since)}.</p>}
      {facts}
      {/* A task that no worker was given has printed nothing. */}
      {inRun && inRun.attempt > 0 && (
        <Part title="Log">
          {/* Also of the run: which attempt is chosen, and when one was seen over, are that run's. */}
          {mayRead ? (
            <TaskLog key={`${row.run}/${task}`} run={row.run} task={inRun} endedMs={row.endedMs} />
          ) : (
            <Needs permission="read-data">The log needs</Needs>
          )}
        </Part>
      )}
      {spec && inRun && mayRead ? (
        <Values key={task} spec={spec} page={page} run={row.run} state={inRun.state} />
      ) : spec ? (
        <>
          {inRun ? (
            <div className="lead">
              <Needs permission="read-data">What this task was given and returned needs</Needs>
            </div>
          ) : (
            <Missing>This run ended before it started any task.</Missing>
          )}
          <Parts spec={spec} declared={page} />
        </>
      ) : (
        <Missing>
          {inRun
            ? "What the version of this run declares is not known here, so neither is what the task takes and returns."
            : `This run has no task ${task}.`}
        </Missing>
      )}
    </Frame>
  );
}

type ValuesProps = { spec: TaskSpec; page: RunPage; run: string; state: TaskState };
function Values({ spec, page, run, state }: ValuesProps) {
  const stateOf = (id: string) => page.tasks.find((each) => each.id === id)?.state;
  const answer = useQuery(taskDataQuery(run, spec.id, standing(spec, state, stateOf)));
  const data = answer.data?.data;
  const given = (input: InputSpec) => givenValue(input, data, stateOf);
  const returned = (name: string) => returnedValue(name, state, data);
  const values = [...spec.inputs.map(given), ...spec.outputs.map(({ name }) => returned(name))];
  const { why, forGood } = useWhyNot(values.includes(NOT_YET), answer);
  // What no answer will tell any more is not awaited either.
  const told = (value: Value) => (forGood && value === NOT_YET ? { none: "not known" } : value);
  return (
    <>
      <p role="status" className={why ? "lead is-warned" : "sr-only"}>
        {why}
      </p>
      <Parts
        spec={spec}
        declared={page}
        given={(input) => told(given(input))}
        returned={(name) => told(returned(name))}
      />
    </>
  );
}
