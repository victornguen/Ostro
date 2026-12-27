import { create } from "@bufbuild/protobuf";
import { expect, test } from "vitest";
import { ParamSchema } from "../gen/console_pb";
import { buildParams, paramField, prefill, tableColumns, typeWords } from "./params";

const param = (name: string, type: unknown, value?: unknown) =>
  create(ParamSchema, {
    name,
    typeJson: typeof type === "string" ? type : JSON.stringify(type),
    defaultJson: value === undefined ? undefined : JSON.stringify(value),
  });
const kind = (name: string) => ({ kind: name });
const optional = (of: object) => ({ kind: "optional", of });

test("a parameter's field follows its declared type", () => {
  const field = (type: unknown) => paramField(param("p", type)).input;
  for (const name of ["str", "date", "datetime", "decimal", "int", "float", "bool"])
    expect(field(kind(name))).toBe(name);
  expect(field({ kind: "enum", values: ["a", 1] })).toBe("choice");
  expect(field({ kind: "enum" })).toBe("json");
  expect(field(optional(kind("int")))).toBe("int");
  // A checkbox has no third position for "no value".
  expect(field(optional(kind("bool")))).toBe("choice");
  for (const other of [kind("json"), { kind: "list", item: kind("int") }, kind("table"), kind("new"), "{", "null", ""])
    expect(field(other)).toBe("json");
});

test("a parameter without a default is required, unless it is optional", () => {
  expect(paramField(param("p", kind("int"))).required).toBe(true);
  expect(paramField(param("p", kind("int"), 3)).required).toBe(false);
  expect(paramField(param("p", optional(kind("int")))).required).toBe(false);
  expect(paramField(param("p", kind("str"), "abc")).fallback).toBe("abc");
  expect(paramField(param("p", kind("int"), 20)).fallback).toBe("20");
});

test("a type reads in words", () => {
  expect(typeWords(JSON.stringify(optional({ kind: "list", item: kind("int") })))).toBe("list (whole number), or none");
  expect(typeWords(JSON.stringify({ kind: "enum", values: ["a", 1] }))).toBe('one of "a", 1');
  expect(typeWords(JSON.stringify({ kind: "record", fields: { a: kind("int"), b: kind("date") } }))).toBe(
    "record (a: whole number, b: date)",
  );
  expect(typeWords("{")).toBe("type not readable");
});

// What the form would send for one parameter with this text in its field, or what it says instead.
function sent(type: unknown, text: string | null, value?: unknown) {
  const { json, errors } = buildParams([param("p", type, value)], () => text);
  return errors.get("p") ?? json;
}

test("only the filled fields are sent; the servers fill in the defaults", () => {
  const params = [param("n", kind("int")), param("seconds", kind("int"), 20), param("who", kind("str"), "x")];
  const typed = new Map([["n", "3"]]);
  expect(buildParams(params, (name) => typed.get(name) ?? "").json).toBe('{"n":3}');
  expect(buildParams([], () => "").json).toBe("{}");
});

test("a required parameter left empty is marked", () => {
  const { errors } = buildParams([param("n", kind("int")), param("s", kind("str"), "x")], () => "");
  expect([...errors.keys()]).toStrictEqual(["n"]);
  expect(errors.get("n")).toMatch(/no default/);
});

test("an optional parameter without a default is sent as null: left out, the servers would refuse it", () => {
  expect(sent(optional(kind("int")), "")).toBe('{"p":null}');
  expect(sent(optional(kind("int")), "4")).toBe('{"p":4}');
  expect(sent(optional(kind("int")), "", 7)).toBe("{}");
});

test("a value is sent as its type, a number never as text", () => {
  expect(sent(kind("int"), " 7 ")).toBe('{"p":7}');
  expect(sent(kind("int"), "007")).toBe('{"p":7}');
  // Past what a JavaScript number holds exactly.
  expect(sent(kind("int"), "9007199254740993")).toBe('{"p":9007199254740993}');
  expect(sent(kind("int"), "9223372036854775808")).toMatch(/64-bit/);
  expect(sent(kind("int"), "1.5")).toBe("Needs a whole number.");
  // The only example is the field's own default.
  expect(sent(kind("int"), "1.5", 7)).toBe("Needs a whole number, such as 7.");
  expect(sent(kind("date"), "soon")).toBe("Needs a date written YYYY-MM-DD.");
  expect(sent(kind("float"), "1.5")).toBe('{"p":1.5}');
  expect(sent(kind("float"), "1e999")).toMatch(/number/);
  expect(sent(kind("float"), "true")).toMatch(/number/);
  expect(sent(kind("str"), "12")).toBe('{"p":"12"}');
  expect(sent(kind("str"), ' a "b"')).toBe('{"p":" a \\"b\\""}');
  expect(sent(kind("date"), "2026-12-24")).toBe('{"p":"2026-12-24"}');
  expect(sent(kind("decimal"), "12.50")).toBe('{"p":"12.50"}');
  expect(sent(kind("decimal"), "1,5")).toBe("Needs a decimal number.");
});

test("a date and time has the one form a task accepts", () => {
  expect(sent(kind("datetime"), "2026-12-24T03:00:00")).toBe('{"p":"2026-12-24T03:00:00"}');
  expect(sent(kind("datetime"), "2026-12-24T03:00:00+03:00")).toBe('{"p":"2026-12-24T03:00:00+03:00"}');
  for (const wrong of ["2026-12-24", "2026-12-24T03:00", "2026-12-24 03:00:00", "2026-12-24T03:00:00Z"])
    expect(sent(kind("datetime"), wrong)).toMatch(/YYYY-MM-DDThh:mm:ss/);
});

// Each pair is what the runner's own reader (`_scalar` in `python/ostro/runner.py`) says of the text.
test.each([
  ["date", "2024-02-29", true],
  ["date", "0001-01-01", true],
  ["date", "0000-01-01", false],
  ["date", "2026-02-29", false],
  ["date", "2026-13-01", false],
  ["date", "20261224", false],
  ["datetime", "2026-12-24T03:00:00.500000", true],
  ["datetime", "2026-12-24T23:59:59.000001-11:30", true],
  ["datetime", "2026-12-24T03:00:00+02:30:17", true],
  ["datetime", "2026-13-24T03:00:00", false],
  ["datetime", "2026-02-30T03:00:00", false],
  ["datetime", "2026-12-24T24:00:00", false],
  ["datetime", "2026-12-24T03:60:00", false],
  ["datetime", "2026-12-24T03:00:00.5", false],
  ["datetime", "2026-12-24T03:00:00.", false],
  ["datetime", "2026-12-24T03:00:00.000000", false],
  ["datetime", "2026-12-24T03:00:00-00:00", false],
  ["datetime", "2026-12-24T03:00:00+24:00", false],
])("a %s written %s is taken: %s", (name, text, taken) => {
  expect(sent(kind(name), text) === JSON.stringify({ p: text })).toBe(taken);
});

test("a decimal number is sent in the one form a task accepts", () => {
  const forms = { ".5": "0.5", "5.": "5", "+007.10": "7.10", "-0": "-0", "1e2": "1E+2", "120e1": "1.20E+3" };
  const small = { "0.000001": "0.000001", "0.0000001": "1E-7", "0.00": "0.00", "12.5e-9": "1.25E-8" };
  for (const [text, form] of Object.entries({ ...forms, ...small }))
    expect(sent(kind("decimal"), text)).toBe(`{"p":"${form}"}`);
  for (const wrong of [".", "1_0", "1 0", "e5", "NaN"]) expect(sent(kind("decimal"), wrong)).toMatch(/decimal number/);
});

test("a checkbox is sent when it differs from its default, and always when there is none", () => {
  expect(sent(kind("bool"), null)).toBe('{"p":false}');
  expect(sent(kind("bool"), "on")).toBe('{"p":true}');
  expect(sent(kind("bool"), "on", true)).toBe("{}");
  expect(sent(kind("bool"), null, true)).toBe('{"p":false}');
  expect(sent(kind("bool"), null, false)).toBe("{}");
});

test("a choice keeps the type of its value", () => {
  const type = { kind: "enum", values: ["1", 1] };
  expect(paramField(param("p", type)).choices).toStrictEqual(['"1"', "1"]);
  expect(sent(type, "1")).toBe('{"p":1}');
  expect(sent(type, "")).toMatch(/no default/);
  // Read as JavaScript numbers these would be 1, 100 and 9007199254740992.
  const numbers = '{"kind": "enum", "values": [1.0, 1e2, 9007199254740993, "2.0", "\\"3.0", null, [4.0]]}';
  expect(paramField(param("p", numbers)).choices).toStrictEqual([
    "1.0",
    "1e2",
    "9007199254740993",
    '"2.0"',
    '"\\"3.0"',
    "null",
    "[4.0]",
  ]);
  expect(typeWords('{"kind": "enum", "values": [1.0, "a"]}')).toBe('one of 1.0, "a"');
});

test("a JSON field is parsed before it is sent", () => {
  expect(sent(kind("json"), ' {"a": [1, 9007199254740993]} ')).toBe('{"p":{"a": [1, 9007199254740993]}}');
  expect(sent(kind("json"), "{a: 1}")).toMatch(/not valid JSON/i);
  expect(sent("not a type", "x")).toMatch(/not valid JSON/i);
});

// The fields of "Run again", filled from the run it is on.
const flow = [
  param("day", kind("date")),
  param("n", kind("int"), 1000),
  param("seconds", kind("int"), 20),
  param("since", optional(kind("datetime"))),
  param("least", kind("decimal"), "0.50"),
  param("mode", { kind: "enum", values: ["fast", "exact"] }, "fast"),
  param("dry_run", kind("bool"), false),
  param("regions", { kind: "list", item: kind("str") }, ["north"]),
];
const ran =
  '{"day":"2026-12-24","n":9007199254740993,"seconds":20,"since":null,"least":"0.50","mode":"exact",' +
  '"dry_run":true,"regions":["north","south"],"region":"eu"}';

test("a run's parameters fill the fields, and one that is declared no more fills nothing", () => {
  const { values, unfit } = prefill(flow, ran);
  expect(Object.fromEntries(values)).toStrictEqual({
    day: "2026-12-24",
    // More digits than a number of the browser holds: as the server wrote it.
    n: "9007199254740993",
    seconds: "20",
    least: "0.50",
    mode: '"exact"',
    dry_run: "true",
    regions: '["north","south"]',
  });
  expect(unfit).toStrictEqual([]);
});

test("what is filled in is sent again as it was", () => {
  const { values } = prefill(flow, ran);
  const sentAgain = buildParams(flow, (name) =>
    name === "dry_run" ? (values.get(name) === "true" ? "on" : null) : (values.get(name) ?? ""),
  );
  expect(sentAgain.errors.size).toBe(0);
  // `since` has no default: "none" is sent for it, as it was.
  expect(sentAgain.json).toBe(
    '{"day":"2026-12-24","n":9007199254740993,"seconds":20,"since":null,"least":"0.50","mode":"exact",' +
      '"dry_run":true,"regions":["north","south"]}',
  );
});

test("a choice that is not offered any more is left empty and named", () => {
  const { values, unfit } = prefill(flow, '{"mode":"slow","day":"2026-12-24"}');
  expect(values.has("mode")).toBe(false);
  expect(unfit).toStrictEqual([{ name: "mode", said: "was slow, which is not a choice now" }]);
});

const CANNOT = "which this field cannot hold";

test.each<[string, ReturnType<typeof param>, string, string]>([
  ["none over a default", param("p", kind("int"), 20), "null", `was none, ${CANNOT}`],
  ["none for a tick box", param("p", kind("bool")), "null", `was none, ${CANNOT}`],
  ["empty text over a default", param("p", kind("str"), "x"), '""', `was empty text, ${CANNOT}`],
  ["empty text with no default", param("p", optional(kind("str"))), '""', `was empty text, ${CANNOT}`],
  ["several lines", param("p", kind("str")), '"a\\nb"', `had several lines, ${CANNOT}`],
  ["no date for a date", param("p", kind("date")), '"next Tuesday"', "was next Tuesday, which is not a date"],
])("a value its field cannot hold is left out and named: %s", (_name, one, value, said) => {
  const { values, unfit } = prefill([one], `{"p":${value}}`);
  expect(values.size).toBe(0);
  expect(unfit).toStrictEqual([{ name: "p", said }]);
});

test("none and empty text are sent as they were where the fields can send them", () => {
  const params = [
    param("a", optional(kind("str"))),
    param("b", kind("json"), [1]),
    param("c", optional({ kind: "enum", values: ["x"] })),
    param("d", kind("str"), ""),
    // What a field cannot hold and is the default is left empty without a word: empty sends it.
    param("e", optional(kind("int")), null),
    param("f", kind("str"), "x\ny"),
  ];
  const { values, unfit } = prefill(params, '{"a":null,"b":null,"c":null,"d":"","e":null,"f":"x\\ny"}');
  expect(unfit).toStrictEqual([]);
  expect(buildParams(params, (name) => values.get(name) ?? "").json).toBe('{"a":null,"b":null,"c":null}');
});

test("parameters that are not an object fill nothing", () => {
  for (const json of ["", "{}", "[1]", "null", "{"])
    expect(prefill(flow, json)).toStrictEqual({ values: new Map(), unfit: [] });
});

test("a type that declares nothing of its values says so", () => {
  expect(typeWords(JSON.stringify(kind("json")))).toBe("any value");
});

test("a table's columns are read from its type and from the schema of a stored one", () => {
  const table = { kind: "table", columns: { id: kind("int"), day: optional(kind("date")) } };
  const columns = [
    { name: "id", words: "whole number" },
    { name: "day", words: "date, or none" },
  ];
  expect(tableColumns(JSON.stringify(table))).toStrictEqual(columns);
  expect(tableColumns(JSON.stringify({ codec: "jsonl", type: table }))).toStrictEqual(columns);
  for (const other of [kind("int"), { codec: "json", type: kind("json") }, {}])
    expect(tableColumns(JSON.stringify(other))).toBeUndefined();
  expect(tableColumns("")).toBeUndefined();
});
