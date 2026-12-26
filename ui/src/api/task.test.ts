import { create, type MessageInitShape } from "@bufbuild/protobuf";
import { expect, test } from "vitest";
import {
  DatumSchema,
  InputSpecSchema,
  ParamSchema,
  TaskDataSchema,
  TaskSpecSchema,
  TaskState,
} from "../gen/console_pb";
import {
  blockText,
  givenValue,
  inputType,
  logicOf,
  returnedValue,
  shortValue,
  sizeWords,
  sourceOf,
  startWords,
  typeBrief,
} from "./task";

const type = (kind: string, more = {}) => JSON.stringify({ kind, ...more });
const TABLE = type("table", { columns: { amount: { kind: "decimal" }, day: { kind: "date" } } });
const input = (name: string, from: MessageInitShape<typeof InputSpecSchema>["from"]) =>
  create(InputSpecSchema, { name, from });
const ofParam = (name: string, param = name) => input(name, { case: "param", value: param });
const ofTask = (name: string, task: string, output = "return") =>
  input(name, { case: "output", value: { task, name: output } });
const constant = (name: string, json: string) => input(name, { case: "constantJson", value: json });

test("an input's source is a parameter, another task's output or a constant", () => {
  expect(sourceOf(ofParam("n", "count"))).toStrictEqual({ words: "from parameter count" });
  expect(sourceOf(ofTask("n", "double"))).toStrictEqual({ words: "from ", task: "double" });
  // Only an output that is not the one a function returns has a name worth saying.
  expect(sourceOf(ofTask("n", "split", "left"))).toStrictEqual({ words: "from output left of ", task: "split" });
  expect(sourceOf(constant("mode", '"fast"'))).toStrictEqual({ words: "a constant" });
  expect(sourceOf(create(InputSpecSchema, { name: "n" }))).toStrictEqual({ words: "source not known" });
});

test("a plate says each input with its source and what is returned, and cuts after three inputs", () => {
  const spec = (inputs: ReturnType<typeof input>[], outputs: object[] = [{ name: "return", typeJson: type("int") }]) =>
    logicOf(create(TaskSpecSchema, { id: "t", inputs, outputs } as MessageInitShape<typeof TaskSpecSchema>));
  expect(spec([ofParam("n"), ofTask("rows", "extract"), constant("mode", '"fast"')])).toStrictEqual({
    inputs: [
      { name: "n", source: "from parameter n" },
      { name: "rows", source: "from extract" },
      { name: "mode", source: "= fast" },
    ],
    more: 0,
    moreFrom: "",
    returns: "whole number",
    readsParams: true,
  });
  const five = spec(["a", "b", "c", "d", "e"].map((name) => ofTask(name, "up")));
  expect(five.inputs.map(({ name }) => name)).toStrictEqual(["a", "b", "c"]);
  expect(five).toMatchObject({ more: 2, readsParams: false });
  // Also where the one that reads a parameter is among those cut off.
  expect(spec([...["a", "b", "c"].map((name) => ofTask(name, "up")), ofParam("d")]).readsParams).toBe(true);
  expect(spec([], [])).toStrictEqual({ inputs: [], more: 0, moreFrom: "", returns: "nothing", readsParams: false });
  const two = [
    { name: "left", typeJson: type("int") },
    { name: "right", typeJson: type("date") },
  ];
  expect(spec([], two).returns).toBe("left: whole number, right: date");
  // Of a table a plate has no room for the columns.
  expect(spec([], [{ name: "return", typeJson: TABLE }]).returns).toBe("table of 2 columns");
  // A constant may be long: the plate holds its beginning.
  expect(spec([constant("text", JSON.stringify("x".repeat(900)))]).inputs[0].source).toMatch(/^= x{40,60}…$/);
});

test("the inputs that a plate leaves out say how many of them a parameter gives, which no line may say", () => {
  const cut = (...hidden: ReturnType<typeof input>[]) => {
    const inputs = [...["orders", "rates", "fx"].map((name) => ofTask(name, "load")), ...hidden];
    const { more, moreFrom } = logicOf(create(TaskSpecSchema, { id: "report", inputs }));
    return `${more} more ${moreFrom}`.trim();
  };
  expect(cut(ofParam("day"))).toBe("1 more from parameter day");
  expect(cut(ofParam("day"), ofParam("mode"))).toBe("2 more from parameters");
  expect(cut(ofTask("costs", "load"), ofParam("day"))).toBe("2 more 1 from a parameter");
  expect(cut(ofParam("day"), constant("mode", "1"), ofParam("top"))).toBe("3 more 2 from parameters");
  // Their lines say it.
  expect(cut(ofTask("costs", "load"), ofTask("plan", "load"))).toBe("2 more");
});

test("an input has the type that its source declares", () => {
  const params = [create(ParamSchema, { name: "n", typeJson: type("int") })];
  const specs = [create(TaskSpecSchema, { id: "up", outputs: [{ name: "return", typeJson: type("date") }] })];
  expect(inputType(ofParam("x", "n"), params, specs)).toBe(type("int"));
  expect(inputType(ofTask("x", "up"), params, specs)).toBe(type("date"));
  // Not to be told: a parameter or a task that is not declared, and a constant.
  for (const each of [ofParam("x", "gone"), ofTask("x", "gone"), ofTask("x", "up", "other"), constant("x", "1")])
    expect(inputType(each, params, specs)).toBeUndefined();
});

test("a table's type is told by the number of its columns, any other in words", () => {
  expect(typeBrief(TABLE)).toBe("table of 2 columns");
  expect(typeBrief(type("table", { columns: { a: { kind: "int" } } }))).toBe("table of 1 column");
  expect(typeBrief(type("list", { item: { kind: "int" } }))).toBe("list (whole number)");
});

const datum = (value: MessageInitShape<typeof DatumSchema>["value"], leftOut = false) =>
  create(DatumSchema, { name: "x", value, leftOut });
const NONE = { case: undefined };

test("a given value is shown, or why there is none", () => {
  const states: Record<string, TaskState> = { double: TaskState.FAILED, done: TaskState.SUCCEEDED };
  const given = (each: ReturnType<typeof input>, value?: ReturnType<typeof datum>, fromHistory = false) => {
    const inputs = value && [{ name: "other" }, { ...value, name: each.name }];
    return givenValue(each, inputs && create(TaskDataSchema, { inputs, fromHistory }), (task) => states[task]);
  };
  expect(given(ofParam("n"), datum({ case: "json", value: "21" }))).toStrictEqual({ json: "21" });
  // Null is a value.
  expect(given(ofParam("n"), datum({ case: "json", value: "null" }))).toStrictEqual({ json: "null" });
  expect(given(ofParam("n"), datum({ case: "stored", value: { uri: "s3://b/k" } }))).toMatchObject({
    stored: { uri: "s3://b/k" },
  });
  // What the flow itself declares is known before any answer.
  expect(given(constant("mode", '"fast"'))).toStrictEqual({ json: '"fast"' });
  expect(given(ofTask("n", "double"))).toStrictEqual({ none: "double has not succeeded" });

  expect(given(ofTask("n", "double"), datum(NONE))).toStrictEqual({ none: "double has not succeeded" });
  expect(given(ofTask("n", "double"), datum(NONE), true)).toStrictEqual({ none: "double has not succeeded" });
  expect(given(ofTask("n", "done"), datum(NONE), true)).toStrictEqual({
    none: "not recorded: done succeeded before results were kept",
  });
  // It has just succeeded, and the next answer will have the value.
  expect(given(ofTask("n", "done"), datum(NONE))).toStrictEqual({ none: "not known yet" });
  expect(given(ofParam("n"), datum(NONE))).toStrictEqual({ none: "none: the run has no parameter n" });
  expect(given(ofParam("n"))).toStrictEqual({ none: "not known yet" });
  // An answer without this input: nothing is taken from what stands in its place.
  const another = create(TaskDataSchema, { inputs: [datum({ case: "json", value: "21" })] });
  expect(givenValue(ofParam("n"), another, () => undefined)).toStrictEqual({ none: "not recorded" });
  // That there was no room says nothing of the task that makes the value.
  expect(given(ofTask("n", "double"), datum(NONE, true))).toStrictEqual({
    none: "left out: the answer was too large",
  });
});

test("a returned value is shown, or why there is none", () => {
  const answer = (more: MessageInitShape<typeof TaskDataSchema>) => create(TaskDataSchema, more);
  const returned = (state: TaskState, more?: MessageInitShape<typeof TaskDataSchema>) =>
    returnedValue("return", state, more && answer(more));
  const { SUCCEEDED, FAILED, RUNNING, CANCELLED, NOT_TAKEN, UPSTREAM_FAILED } = TaskState;
  const value = { name: "return", value: { case: "json" as const, value: "42" } };
  expect(returned(SUCCEEDED, { outputsRecorded: true, outputs: [value] })).toStrictEqual({ json: "42" });
  expect(returned(SUCCEEDED, { outputsRecorded: true, outputs: [{ name: "return", leftOut: true }] })).toStrictEqual({
    none: "left out: the answer was too large",
  });
  expect(returned(SUCCEEDED, { fromHistory: true })).toStrictEqual({
    none: "not recorded: this task succeeded before results were kept",
  });
  expect(returned(SUCCEEDED, {})).toStrictEqual({ none: "not known yet" });
  expect(returned(SUCCEEDED)).toStrictEqual({ none: "not known yet" });
  expect(returned(RUNNING, {})).toStrictEqual({ none: "nothing yet: it has not succeeded" });
  // An answer that is ahead of the page's own.
  expect(returned(RUNNING, { outputsRecorded: true, outputs: [value] })).toStrictEqual({ json: "42" });
  expect(returned(FAILED, { fromHistory: true })).toStrictEqual({ none: "nothing: it failed" });
  expect(returned(CANCELLED)).toStrictEqual({ none: "nothing: it was cancelled" });
  for (const state of [NOT_TAKEN, UPSTREAM_FAILED])
    expect(returned(state)).toStrictEqual({ none: "nothing: it was not run" });
  expect(returned(SUCCEEDED, { outputsRecorded: true })).toStrictEqual({ none: "not recorded" });
});

test("a short value stands on its row as it was written, any other in a box", () => {
  // Read as numbers by JavaScript these would be others.
  for (const json of ["42", "1.0", "12345678901234567890", "1E-7", "true", "null"]) expect(shortValue(json)).toBe(json);
  expect(shortValue('"124875.00"', type("decimal"))).toBe("124875.00");
  expect(shortValue('""')).toBe("");
  expect(shortValue(JSON.stringify("x".repeat(59)))).toHaveLength(59);
  const boxed = [JSON.stringify("x".repeat(60)), '"two\\nlines"', '"\\u00005"', "[]", '{"a":1}'];
  for (const json of boxed) expect(shortValue(json)).toBeUndefined();
});

test("a text that reads like another value, or like nothing, keeps its quotes", () => {
  const shown = (json: string, kind?: object) => shortValue(json, kind && JSON.stringify(kind));
  // A constant, or any value: nothing else tells the two apart.
  for (const json of ['"42"', '"true"', '"null"', '"{}"']) {
    expect(shown(json)).toBe(json);
    expect(shown(json, { kind: "json" })).toBe(json);
  }
  expect(shown('"fast"')).toBe("fast");
  // The type beside it says that it is text, but not that it is there.
  for (const kind of [{ kind: "str" }, { kind: "decimal" }, { kind: "optional", of: { kind: "str" } }]) {
    expect(shown('"42"', kind)).toBe("42");
    expect(shown('"null"', kind)).toBe('"null"');
    expect(shown("null", kind)).toBe("null");
  }
  for (const json of ['"   "', '" a"', '"a\u00a0"']) expect(shown(json, { kind: "str" })).toBe(json);
});

test("a box has the value indented, with every digit and sign as recorded", () => {
  const json = '{"b":12345678901234567890,"10":[1.0,-2e5,"a, [b]: {\\"c\\"}"],"2":{},"n":null,"z":"\\u00005","e":[]}';
  expect(blockText(json)).toBe(`{
  "b": 12345678901234567890,
  "10": [
    1.0,
    -2e5,
    "a, [b]: {\\"c\\"}"
  ],
  "2": {},
  "n": null,
  "z": "\\u00005",
  "e": []
}`);
  expect(blockText('{ "a" : [ ] }')).toBe('{\n  "a": []\n}');
  // A text reads as itself, unless it has a sign that would not be seen.
  expect(blockText('"one\\ntwo \\"three\\""')).toBe('one\ntwo "three"');
  expect(blockText('"\\u00005"')).toBe('"\\u00005"');
});

test("a size is told in bytes, kB, MB or GB", () => {
  const sizes = [0n, 1n, 999n, 1000n, 52_450n, 999_960n, 2_097_152n, 3_500_000_000n].map(sizeWords);
  expect(sizes).toStrictEqual(["0 bytes", "1 byte", "999 bytes", "1.0 kB", "52.5 kB", "1.0 MB", "2.1 MB", "3.5 GB"]);
});

test("when a task starts is told by its rule", () => {
  expect(startWords("all_success", true)).toBe("when all of these have succeeded");
  expect(startWords("", true)).toBe("when all of these have succeeded");
  expect(startWords("all_done", true)).toBe("when all of these have ended, however they did");
  expect(startWords("any_failed", true)).toBe("when any of these has failed");
  expect(startWords("newer", true)).toBe("newer");
  expect(startWords("all_success", false)).toBe("with the run");
});
