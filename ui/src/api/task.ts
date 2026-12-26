// What a task takes and returns, and the values it was given and returned in a run, as the pages say them.
import {
  type Datum,
  type InputSpec,
  type LimitUse,
  type Param,
  type Stored,
  type TaskData,
  type TaskSpec,
  TaskState,
} from "../gen/console_pb";
import { OVER, taskState } from "./flow";
import { isText, plain, tableColumns, typeWords } from "./params";

// The compiler's name for what a function returns: the only output that needs none said.
export const RETURN = "return";

// Where an input comes from, in words. `task`: its name follows them.
type Source = { words: string; task?: string };

export function sourceOf({ from }: InputSpec): Source {
  switch (from.case) {
    case "param":
      return { words: `from parameter ${from.value}` };
    case "output": {
      const { task, name } = from.value;
      return { words: name === RETURN ? "from " : `from output ${name} of `, task };
    }
    case "constantJson":
      return { words: "a constant" };
    default:
      return { words: "source not known" };
  }
}

// The type that an input's source declares. Of a constant none is.
export function inputType({ from }: InputSpec, params: Param[], specs: TaskSpec[]): string | undefined {
  if (from.case === "param") return params.find(({ name }) => name === from.value)?.typeJson;
  if (from.case !== "output") return undefined;
  const { task, name } = from.value;
  return specs.find(({ id }) => id === task)?.outputs.find((output) => output.name === name)?.typeJson;
}

// A table's columns stand under its type, so the type itself only counts them.
export function typeBrief(typeJson: string): string {
  const count = tableColumns(typeJson)?.length;
  return count === undefined ? typeWords(typeJson) : `table of ${count} ${count === 1 ? "column" : "columns"}`;
}

export const returnWords = ({ outputs }: TaskSpec): string =>
  outputs
    .map(({ name, typeJson }) => (name === RETURN ? typeBrief(typeJson) : `${name}: ${typeBrief(typeJson)}`))
    .join(", ");

// What a plate of a flow's graph says of its task: `more` inputs are not among those listed, and `moreFrom` says
// which of them parameters give: a line from the parameters goes to the first tasks only.
export type Logic = {
  inputs: { name: string; source: string }[];
  more: number;
  moreFrom: string;
  returns: string;
  readsParams: boolean;
};
const LISTED = 3;
// More than a plate has room for.
const CONSTANT = 48;

export function logicOf(spec: TaskSpec): Logic {
  const source = (input: InputSpec) => {
    if (input.from.case === "constantJson") {
      const text = plain(input.from.value);
      return `= ${text.length > CONSTANT ? `${text.slice(0, CONSTANT)}…` : text}`;
    }
    const { words, task = "" } = sourceOf(input);
    return words + task;
  };
  const hidden = spec.inputs.slice(LISTED);
  const given = hidden.filter(({ from }) => from.case === "param");
  const moreFrom = () => {
    if (given.length === 0) return "";
    if (given.length < hidden.length)
      return given.length === 1 ? "1 from a parameter" : `${given.length} from parameters`;
    return given.length === 1 ? source(given[0]) : "from parameters";
  };
  return {
    inputs: spec.inputs.slice(0, LISTED).map((input) => ({ name: input.name, source: source(input) })),
    more: hidden.length,
    moreFrom: moreFrom(),
    returns: returnWords(spec) || "nothing",
    readsParams: spec.inputs.some(({ from }) => from.case === "param"),
  };
}

export const limitWords = (limits: LimitUse[]) =>
  limits.map(({ name, weight }) => `${name} (weight ${weight})`).join(", ");

const RULES: Record<string, string> = {
  "": "when all of these have succeeded",
  all_success: "when all of these have succeeded",
  all_done: "when all of these have ended, however they did",
  any_failed: "when any of these has failed",
};
// `waits`: there are tasks before it, which are named beside this.
export const startWords = (rule: string, waits: boolean) => (waits ? (RULES[rule] ?? rule) : "with the run");

// A value, or why there is none.
export type Value = { json: string } | { stored: Stored } | { none: string };

const LEFT_OUT = { none: "left out: the answer was too large" };
// The next answer tells.
export const NOT_YET = { none: "not known yet" };

function shown(datum: Datum | undefined): Value | undefined {
  if (datum?.value.case === "json") return { json: datum.value.value };
  if (datum?.value.case === "stored") return { stored: datum.value.value };
  return datum?.leftOut ? LEFT_OUT : undefined;
}

// `stateOf`: how a task of the run stands on the page. Without `data` there is no answer yet.
export function givenValue(
  { name, from }: InputSpec,
  data: TaskData | undefined,
  stateOf: (task: string) => TaskState | undefined,
): Value {
  const datum = data?.inputs.find((input) => input.name === name);
  const value = shown(datum);
  if (value) return value;
  if (from.case === "constantJson") return { json: from.value };
  if (from.case === "output") {
    const { task } = from.value;
    if (stateOf(task) !== TaskState.SUCCEEDED) return { none: `${task} has not succeeded` };
    return data?.fromHistory ? { none: `not recorded: ${task} succeeded before results were kept` } : NOT_YET;
  }
  if (!data) return NOT_YET;
  return datum && from.case === "param"
    ? { none: `none: the run has no parameter ${from.value}` }
    : { none: "not recorded" };
}

export function returnedValue(name: string, state: TaskState, data: TaskData | undefined): Value {
  const value = shown(data?.outputs.find((output) => output.name === name));
  if (value) return value;
  if (data?.outputsRecorded) return { none: "not recorded" };
  switch (state) {
    case TaskState.SUCCEEDED:
      return data?.fromHistory ? { none: "not recorded: this task succeeded before results were kept" } : NOT_YET;
    case TaskState.FAILED:
      return { none: "nothing: it failed" };
    case TaskState.CANCELLED:
      return { none: "nothing: it was cancelled" };
    case TaskState.NOT_TAKEN:
    case TaskState.UPSTREAM_FAILED:
      return { none: "nothing: it was not run" };
    default:
      return { none: "nothing yet: it has not succeeded" };
  }
}

// What an answer about a task's values depends on: how the task stands, and those that it takes values from. Once all
// of them are over, no later answer differs.
export function standing(spec: TaskSpec, state: TaskState, stateOf: (task: string) => TaskState | undefined) {
  const before = spec.inputs.flatMap(({ from }) => (from.case === "output" ? [stateOf(from.value.task)] : []));
  const states = [state, ...before];
  return {
    states: states.join(" "),
    over: states.every((each) => each === undefined || OVER.has(taskState({ state: each }).look)),
    returned: state === TaskState.SUCCEEDED,
  };
}
export type Standing = ReturnType<typeof standing>;

// The rest works on the text of a value: read and written again by JavaScript, a number would lose digits past 2^53 and
// 1.0 would be 1.

// biome-ignore lint/suspicious/noControlCharactersInRegex: these are what is looked for
const UNSEEN = /[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f]/;
const SHORT = 60;

function isJson(text: string): boolean {
  try {
    JSON.parse(text);
    return true;
  } catch {
    return false;
  }
}

// A value that stands on its row: a number, true or false, null, or a short text of one line. Undefined: it needs a box.
// A text keeps its quotes where it would be taken for a value of another kind, unless its type tells, and where a space
// at its end would not be seen.
export function shortValue(json: string, typeJson?: string): string | undefined {
  if (/^\s*[[{]/.test(json)) return undefined;
  const text = plain(json);
  if (text.length >= SHORT || /[\n\r\t]/.test(text) || UNSEEN.test(text)) return undefined;
  if (text === json) return text;
  const told = typeJson !== undefined && isText(typeJson);
  return text === "null" || text !== text.trim() || (!told && isJson(text)) ? json : text;
}

// What its box holds: a text as itself, or as JSON where some of it would not be seen; anything else as indented JSON.
export function blockText(json: string): string {
  const text = plain(json);
  if (text !== json) return UNSEEN.test(text) ? json : text;
  let depth = 0;
  const line = () => `\n${"  ".repeat(depth)}`;
  return json.replace(/"(?:[^"\\]|\\.)*"|\{\s*\}|\[\s*\]|[{}[\],:]|\s+/g, (token) => {
    if (token[0] === '"') return token;
    if (token === "{" || token === "[") {
      depth += 1;
      return token + line();
    }
    if (token === "}" || token === "]") {
      depth -= 1;
      return line() + token;
    }
    if (token === ",") return token + line();
    if (token === ":") return ": ";
    return token.replace(/\s/g, "");
  });
}

const UNITS = ["kB", "MB", "GB", "TB"];

export function sizeWords(bytes: bigint): string {
  let size = Number(bytes);
  if (size < 1000) return `${size} ${size === 1 ? "byte" : "bytes"}`;
  let unit = -1;
  // What would be written as 1000.0 of a unit is 1.0 of the next.
  while (size >= 999.95 && unit < UNITS.length - 1) {
    size /= 1000;
    unit += 1;
  }
  return `${size.toFixed(1)} ${UNITS[unit]}`;
}
