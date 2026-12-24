import { create } from "@bufbuild/protobuf";
import { expect, test } from "vitest";
import { ParamSchema } from "../gen/console_pb";
import { buildParams, paramField, typeWords } from "./params";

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
  expect(typeWords(JSON.stringify(optional({ kind: "list", item: kind("int") })))).toBe("list of int, or none");
  expect(typeWords(JSON.stringify({ kind: "enum", values: ["a", 1] }))).toBe('one of "a", 1');
  expect(typeWords(JSON.stringify({ kind: "record", fields: { a: kind("int"), b: kind("date") } }))).toBe(
    "record (a: int, b: date)",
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
  expect(sent(kind("int"), "1.5")).toMatch(/whole number/);
  expect(sent(kind("float"), "1.5")).toBe('{"p":1.5}');
  expect(sent(kind("float"), "1e999")).toMatch(/number/);
  expect(sent(kind("float"), "true")).toMatch(/number/);
  expect(sent(kind("str"), "12")).toBe('{"p":"12"}');
  expect(sent(kind("str"), ' a "b"')).toBe('{"p":" a \\"b\\""}');
  expect(sent(kind("date"), "2026-12-24")).toBe('{"p":"2026-12-24"}');
  expect(sent(kind("decimal"), "12.50")).toBe('{"p":"12.50"}');
  expect(sent(kind("decimal"), "1,5")).toMatch(/12\.50/);
});

test("a date and time has the one form a task accepts", () => {
  expect(sent(kind("datetime"), "2026-12-24T03:00:00")).toBe('{"p":"2026-12-24T03:00:00"}');
  expect(sent(kind("datetime"), "2026-12-24T03:00:00+03:00")).toBe('{"p":"2026-12-24T03:00:00+03:00"}');
  for (const wrong of ["2026-12-24", "2026-12-24T03:00", "2026-12-24 03:00:00", "2026-12-24T03:00:00Z"])
    expect(sent(kind("datetime"), wrong)).toMatch(/2026-12-24T03:00:00/);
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
});

test("a JSON field is parsed before it is sent", () => {
  expect(sent(kind("json"), ' {"a": [1, 9007199254740993]} ')).toBe('{"p":{"a": [1, 9007199254740993]}}');
  expect(sent(kind("json"), "{a: 1}")).toMatch(/not valid JSON/i);
  expect(sent("not a type", "x")).toMatch(/not valid JSON/i);
});
