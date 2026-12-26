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

// A type, with its numbers as text behind a mark: an enum's 1.0 read by JavaScript is 1, which is another value there.
const NUMBER = "\\u0000";
const parsedType = (json: string) =>
  parsed(
    json.replace(/"(?:[^"\\]|\\.)*"|-?\d[\d.eE+-]*/g, (token) => (token[0] === '"' ? token : `"${NUMBER}${token}"`)),
  );
const written = (value: unknown) => JSON.stringify(value).replace(/"\\u0000(-?\d[\d.eE+-]*)"/g, "$1");

const descriptor = (value: unknown): Descriptor => (typeof value === "object" && value !== null ? value : {});

export function paramField({ name, typeJson, defaultJson }: Param): ParamField {
  const declared = descriptor(parsedType(typeJson));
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
      return { ...base, input: "choice", choices: values.map(written) };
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

const KINDS: Record<string, string> = {
  str: "text",
  int: "whole number",
  float: "number",
  decimal: "decimal number",
  bool: "yes or no",
  datetime: "date and time",
  json: "any value",
};
// How a date and time is typed; the offset may be left out.
export const DATETIME_FORM = "YYYY-MM-DDThh:mm:ss, with an offset such as +00:00 or without";

export function typeWords(typeJson: string): string {
  return words(parsedType(typeJson));
}

function words(type: unknown): string {
  const { kind, of, item, values, fields, columns } = descriptor(type);
  switch (kind) {
    case undefined:
      return "type not readable";
    case "optional":
      return `${words(of)}, or none`;
    case "list":
      return `list (${words(item)})`;
    case "enum":
      return Array.isArray(values) ? `one of ${values.map(written).join(", ")}` : kind;
    case "record":
    case "table": {
      const inside = Object.entries(fields ?? columns ?? {}).map(([name, type]) => `${name}: ${words(type)}`);
      return `${kind} (${inside.join(", ")})`;
    }
    default:
      return KINDS[String(kind)] ?? String(kind);
  }
}

// Whether a value of this type is a text, if it is there at all.
export function isText(typeJson: string): boolean {
  const { kind, of } = descriptor(parsedType(typeJson));
  return ["str", "decimal"].includes(String(kind === "optional" ? descriptor(of).kind : kind));
}

// The columns of a table, from its type or from what is recorded of a stored one, which has the type inside. Undefined:
// it is no table.
export function tableColumns(json: string): { name: string; words: string }[] | undefined {
  const read = parsedType(json);
  const { kind, columns } = descriptor(descriptor(read).kind === undefined ? (read as { type?: unknown })?.type : read);
  if (kind !== "table") return undefined;
  return Object.entries(columns ?? {}).map(([name, type]) => ({ name, words: words(type) }));
}

// The task's side takes a date or a time only in the form Python's `isoformat` writes: seconds always (`datetime-local`
// leaves them out when they are zero), a fraction of six digits and not of zeros, an offset under a day and never
// -00:00. It would also take an offset with a fraction of a second, which no place has.
const CLOCK = "(?:[01]\\d|2[0-3]):[0-5]\\d";
const DATETIME = new RegExp(
  `^(.{10})T${CLOCK}:[0-5]\\d(?:\\.(?!000000)\\d{6})?(?:(?!-00:00$)[+-]${CLOCK}(?::(?!00$)[0-5]\\d)?)?$`,
);
const MOST = 2n ** 63n;

// A day of the calendar, from the year 1: an impossible one is not read, or is read as another.
function isDate(text: string): boolean {
  if (!/^(?!0000)\d{4}-\d\d-\d\d$/.test(text)) return false;
  const day = new Date(`${text}T00:00:00Z`);
  return !Number.isNaN(day.getTime()) && day.toISOString().startsWith(text);
}

// A decimal number as Python's `str(Decimal(...))` writes it, the one form the task's side takes: `.5` is `0.5`, and
// `0.0000001` is `1E-7`. The number stays the same, and so do its zeros at the end.
function decimal(text: string): string | undefined {
  const [, sign, whole = "", part = "", power = "0"] =
    /^([+-]?)(?=\.?\d)(\d*)(?:\.(\d*))?(?:[eE]([+-]?\d{1,9}))?$/.exec(text) ?? [];
  if (sign === undefined) return undefined;
  const digits = (whole + part).replace(/^0+(?=\d)/, "");
  const exponent = Number(power) - part.length;
  const point = digits.length + exponent;
  const minus = sign === "-" ? "-" : "";
  if (exponent <= 0 && point > -6) {
    const padded = digits.padStart(1 - exponent, "0");
    const at = padded.length + exponent;
    return `${minus}${padded.slice(0, at)}${exponent < 0 ? `.${padded.slice(at)}` : ""}`;
  }
  const rest = digits.length > 1 ? `.${digits.slice(1)}` : "";
  return `${minus}${digits[0]}${rest}E${point > 0 ? "+" : ""}${point - 1}`;
}

// The JSON of what was typed into a field that is not empty, or what is wrong with it. Numbers and JSON stay the text
// they were typed as: a number read by JavaScript would lose digits past 2^53. The one example an error has is the
// field's own default.
function jsonOf(input: Input, text: string, fallback?: string): { json: string } | { error: string } {
  const trimmed = text.trim();
  const needs = (what: string) => ({ error: `Needs ${what}${fallback ? `, such as ${fallback}` : ""}.` });
  switch (input) {
    case "int": {
      if (!/^-?\d+$/.test(trimmed)) return needs("a whole number");
      const value = BigInt(trimmed);
      if (value >= MOST || value < -MOST) return { error: "Does not fit a 64-bit whole number." };
      return { json: String(value) };
    }
    case "float":
      return Number.isFinite(parsed(trimmed)) ? { json: trimmed } : needs("a number");
    case "decimal": {
      const number = decimal(trimmed);
      return number ? { json: `"${number}"` } : needs("a decimal number");
    }
    case "date":
      return isDate(trimmed) ? { json: `"${trimmed}"` } : needs("a date written YYYY-MM-DD");
    case "datetime":
      return isDate(DATETIME.exec(trimmed)?.[1] ?? "")
        ? { json: `"${trimmed}"` }
        : needs(`a date and time written ${DATETIME_FORM}`);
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
      const value = jsonOf(input, text ?? "", fallback);
      if ("error" in value) errors.set(name, value.error);
      else add(value.json);
    }
  }
  return { json: `{${entries.join(",")}}`, errors };
}

// Why a field cannot hold a value and send it as it was. Undefined: it can.
function cannotHold(input: Input, choices: string[], text: string): string | undefined {
  if (input === "json") return undefined;
  if (input === "bool" || input === "choice") {
    const offered = input === "bool" ? ["true", "false"] : choices;
    return offered.includes(text) ? undefined : `was ${plain(text)}, which is not a choice now`;
  }
  const held = "which this field cannot hold";
  if (!(input === "str" ? text : text.trim())) return `was empty text, ${held}`;
  if (/[\r\n]/.test(text)) return `had several lines, ${held}`;
  if (input === "date" && !isDate(text)) return `was ${text}, which is not a date`;
  return undefined;
}

// What the fields start with when a run is triggered like an earlier one, as the fields hold it: numbers are the text
// the server wrote, so that none loses digits, and a value equal to the flow's present default is left out, so that a
// later default is not frozen. `gone`: named by the run and declared no more. `unfit`: what a field cannot hold, and
// what is said of it.
export function prefill(params: Param[], json: string) {
  const values = new Map<string, string>();
  const unfit: { name: string; said: string }[] = [];
  const read = parsedType(json);
  const given = typeof read === "object" && read !== null && !Array.isArray(read) ? Object.entries(read) : [];
  const names = new Set(params.map(({ name }) => name));
  for (const param of params) {
    const found = given.find(([name]) => name === param.name);
    if (!found) continue;
    const [, value] = found;
    const { name, defaultJson } = param;
    if (defaultJson !== undefined && written(value) === written(parsedType(defaultJson))) continue;
    const { input, choices } = paramField(param);
    // "none" is typed only as JSON. An empty field sends it where there is no default, and a tick box never does.
    if (value === null && input !== "json") {
      if (defaultJson !== undefined || input === "bool")
        unfit.push({ name, said: "was none, which this field cannot hold" });
      continue;
    }
    const asIs = input !== "choice" && input !== "json" && typeof value === "string" && !value.startsWith("\0");
    const text = asIs ? value : written(value);
    const said = cannotHold(input, choices, text);
    if (said) unfit.push({ name, said });
    else values.set(name, text);
  }
  return { values, gone: given.map(([name]) => name).filter((name) => !names.has(name)), unfit };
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
