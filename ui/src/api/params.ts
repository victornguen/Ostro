// A flow's declared parameters: the field each one gets, and the request built from what was typed.
//
// The types are the compiler's descriptors (`describe` in `python/ostro/types.py`), and a value has the one form that
// the task's side takes back (`_scalar` in `python/ostro/runner.py`). The servers check only that a value is there, so
// a value in another form would fail the task: the form says so before anything is sent.
import type { Param } from "../gen/console_pb";

type Descriptor = {
  kind?: string;
  of?: unknown;
  item?: unknown;
  values?: unknown;
  fields?: object;
  columns?: object;
};
type Input = "str" | "date" | "datetime" | "decimal" | "int" | "float" | "bool" | "choice" | "json";

export type ParamField = {
  name: string;
  input: Input;
  // What the servers use when nothing is sent, as it is shown. Absent: no default.
  fallback?: string;
  required: boolean;
  // The values of a choice, as the JSON they are sent as.
  choices: string[];
};

function parsed(json: string): unknown {
  try {
    return JSON.parse(json);
  } catch {
    return undefined;
  }
}

const descriptor = (value: unknown): Descriptor => (typeof value === "object" && value !== null ? value : {});

export function paramField({ name, typeJson, defaultJson }: Param): ParamField {
  const declared = descriptor(parsed(typeJson));
  const optional = declared.kind === "optional";
  const { kind, values } = optional ? descriptor(declared.of) : declared;
  const base = {
    name,
    fallback: defaultJson === undefined ? undefined : plain(defaultJson),
    required: defaultJson === undefined && !optional,
    choices: [],
  };
  switch (kind) {
    case "bool":
      // A checkbox has no third position, for "no value".
      return optional ? { ...base, input: "choice", choices: ["true", "false"] } : { ...base, input: "bool" };
    case "enum":
      if (!Array.isArray(values)) break;
      return { ...base, input: "choice", choices: values.map((value) => JSON.stringify(value)) };
    case "str":
    case "date":
    case "datetime":
    case "decimal":
    case "int":
    case "float":
      return { ...base, input: kind };
  }
  return { ...base, input: "json" };
}

// A value as a person reads it: text without its quotes, anything else as its JSON.
export function plain(json: string): string {
  const value = parsed(json);
  return typeof value === "string" ? value : json;
}

export function typeWords(typeJson: string): string {
  return words(parsed(typeJson));
}

function words(type: unknown): string {
  const { kind, of, item, values, fields, columns } = descriptor(type);
  switch (kind) {
    case undefined:
      return "type not readable";
    case "optional":
      return `${words(of)}, or none`;
    case "list":
      return `list of ${words(item)}`;
    case "enum":
      return Array.isArray(values) ? `one of ${values.map((value) => JSON.stringify(value)).join(", ")}` : kind;
    case "record":
    case "table": {
      const inside = Object.entries(fields ?? columns ?? {}).map(([name, type]) => `${name}: ${words(type)}`);
      return `${kind} (${inside.join(", ")})`;
    }
    default:
      return String(kind);
  }
}

// The forms Python writes and reads back unchanged; `datetime-local` leaves out seconds that are zero.
const DATETIME = /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{6})?([+-]\d\d:\d\d)?$/;
const DECIMAL = /^-?(0|[1-9]\d*)(\.\d+)?(E[+-]\d+)?$/;
const MOST = 2n ** 63n;

// The JSON of what was typed into a field that is not empty, or what is wrong with it. Numbers and JSON stay the text
// they were typed as: a number read by JavaScript would lose digits past 2^53.
function jsonOf(input: Input, text: string): { json: string } | { error: string } {
  const trimmed = text.trim();
  switch (input) {
    case "int": {
      if (!/^-?\d+$/.test(trimmed)) return { error: "Needs a whole number, such as 20." };
      const value = BigInt(trimmed);
      if (value >= MOST || value < -MOST) return { error: "Does not fit a 64-bit whole number." };
      return { json: String(value) };
    }
    case "float":
      return Number.isFinite(parsed(trimmed)) ? { json: trimmed } : { error: "Needs a number, such as 0.5." };
    case "decimal":
      return DECIMAL.test(trimmed) ? { json: `"${trimmed}"` } : { error: "Needs a decimal number, such as 12.50." };
    case "datetime":
      return DATETIME.test(trimmed)
        ? { json: `"${trimmed}"` }
        : { error: "Needs a date and time such as 2026-12-24T03:00:00 or 2026-12-24T03:00:00+00:00." };
    case "json":
      return parsed(trimmed) === undefined ? { error: "This is not valid JSON." } : { json: trimmed };
    case "choice":
      return { json: text };
    default:
      return { json: JSON.stringify(text) };
  }
}

// `read` gives the text in a parameter's field: null for a checkbox that is not ticked.
export function buildParams(params: Param[], read: (name: string) => string | null) {
  const entries: string[] = [];
  const errors = new Map<string, string>();
  for (const param of params) {
    const { name, input, fallback, required } = paramField(param);
    const add = (json: string) => entries.push(`${JSON.stringify(name)}:${json}`);
    const text = read(name);
    if (input === "bool") {
      const ticked = String(text !== null);
      if (ticked !== fallback) add(ticked);
    } else if (!(input === "str" ? text : text?.trim())) {
      if (required) errors.set(name, "Needs a value: this parameter has no default.");
      // The servers fill in defaults only, and refuse a run that names no value where there is none.
      else if (fallback === undefined) add("null");
    } else {
      const value = jsonOf(input, text ?? "");
      if ("error" in value) errors.set(name, value.error);
      else add(value.json);
    }
  }
  return { json: `{${entries.join(",")}}`, errors };
}

// For a flow whose parameters cannot be listed one by one: the whole object, typed as JSON.
export function wholeParams(text: string): { json: string } | { error: string } {
  if (!text.trim()) return { json: "{}" };
  const value = parsed(text);
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? { json: text.trim() }
    : { error: 'Needs a JSON object, such as {"name": 1}.' };
}

// Whether the published schema says something that the list of parameters does not.
export function onlySchema(params: Param[], paramsJson: string): boolean {
  if (params.length > 0 || !paramsJson.trim()) return false;
  const schema = parsed(paramsJson);
  return typeof schema !== "object" || schema === null || Object.keys(schema).length > 0;
}
