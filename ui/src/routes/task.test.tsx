// A task's sheet, over a flow's page and over a run's.
import "@testing-library/jest-dom/vitest";
import type { MessageInitShape } from "@bufbuild/protobuf";
import { Code } from "@connectrpc/connect";
import { focusManager, onlineManager, QueryClientProvider } from "@tanstack/react-query";
import { RouterProvider } from "@tanstack/react-router";
import { act, cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { queryClient } from "../api/client";
import { HELD } from "../api/log";
import { PROJECT } from "../api/project";
import { changeSettings } from "../api/settings";
import {
  type FlowPageSchema,
  type InputSpecSchema,
  type RunPageSchema,
  RunState,
  SpanKind,
  type TaskDataSchema,
  TaskState,
} from "../gen/console_pb";
import { router } from "../router";
import { node, resetNode } from "../test/transport";

vi.mock("@connectrpc/connect-web", () => import("../test/transport"));
vi.mock("../components/FlowGraph", () => ({ FlowGraph: () => <p>The graph.</p> }));

const type = (kind: string, more = {}) => JSON.stringify({ kind, ...more });
const TABLE = { kind: "table", columns: { id: { kind: "int" }, amount: { kind: "decimal" } } };
const output = (typeJson: string, inline = true) => [{ name: "return", typeJson, inline }];
const input = (name: string, from: MessageInitShape<typeof InputSpecSchema>["from"]) => ({ name, from });
const VERSION = "f4017147ad3d5c0b";
const specs = [
  {
    ...{ id: "double", kind: "python", entrypoint: "chain:double", attempts: 3, timeoutMs: 90_000n },
    limits: [{ name: "db", weight: 2 }],
    inputs: [input("x", { case: "param", value: "n" })],
    outputs: output(type("int")),
  },
  {
    ...{ id: "rows", kind: "python", entrypoint: "chain:rows", attempts: 1, rule: "all_success" },
    inputs: [
      input("times", { case: "output", value: { task: "double", name: "return" } }),
      input("mode", { case: "constantJson", value: '"fast"' }),
    ],
    outputs: output(JSON.stringify(TABLE), false),
  },
  { id: "tell", kind: "python", attempts: 1, rule: "all_done", inputs: [], outputs: [] },
];
const params = [{ name: "n", typeJson: type("int") }];
const edges = [
  { from: "double", to: "rows" },
  { from: "rows", to: "tell", orderOnly: true },
];
const flowPage: MessageInitShape<typeof FlowPageSchema> = {
  ...{ flow: { id: "chain", version: VERSION, active: true }, tasks: specs, params, edges, versions: [VERSION] },
};
const { SUCCEEDED, FAILED, RUNNING, PENDING } = TaskState;
const failure = { why: { case: "failed" as const, value: { reason: "ValueError: no price", attempts: 2 } } };
type RunInit = MessageInitShape<typeof RunPageSchema>;
const runPage = (states: TaskState[], more = {}, row = {}): RunInit => ({
  run: { run: "7", flow: "chain", key: "first", state: RunState.RUNNING, createdMs: 1n, ...row },
  ...{ version: VERSION, paramsJson: '{"n":21}', tasksKept: true, specs, params, edges },
  tasks: states.map((state, index) => ({ id: specs[index].id, state, attempt: 1, most: 3, agent: "agent-2" })),
  ...more,
});
const data = (more: MessageInitShape<typeof TaskDataSchema>) => {
  node.answers.getTaskData = more;
};
const json = (name: string, value: string) => ({ name, value: { case: "json" as const, value } });

// The router's own: the one it gets when it is mounted cannot finish a load after it is gone.
const { startTransition } = router;
async function show(path: string) {
  router.startTransition = startTransition;
  router.history.push(path);
  await router.load();
  render(
    <QueryClientProvider client={queryClient}>
      <RouterProvider router={router} />
    </QueryClientProvider>,
  );
}
const sheet = (name: string) => screen.findByRole("dialog", { name });
const part = (name: string) => within(screen.getByRole("dialog")).getByRole("region", { name });
const settings = () =>
  [...part("Declared settings").querySelectorAll("dl > div")].map((each) =>
    [...each.children].map((cell) => cell.textContent?.trim()).join(": "),
  );

beforeEach(() => {
  localStorage.clear();
  vi.stubGlobal("scrollTo", () => {});
  vi.stubGlobal(
    "ResizeObserver",
    class {
      observe() {}
      disconnect() {}
    },
  );
  Element.prototype.scrollIntoView = vi.fn();
  HTMLDialogElement.prototype.showModal = function () {
    this.open = true;
  };
  HTMLDialogElement.prototype.close = function () {
    this.open = false;
    this.dispatchEvent(new Event("close"));
  };
  resetNode();
  node.answers.getFlow = flowPage;
  changeSettings({ updates: 0, times: "utc" });
});
afterEach(() => {
  cleanup();
  queryClient.clear();
  vi.unstubAllGlobals();
});

test("a name in the table of declared tasks opens what the task takes, returns and is set to", async () => {
  await show("/flows/chain");
  const link = within(await screen.findByRole("region", { name: /^Tasks as declared/ })).getByRole("link", {
    name: "double",
  });
  await userEvent.click(link);
  const open = await sheet("double");
  expect(router.state.location.href).toBe("/flows/chain?task=double");
  expect(open).toHaveTextContent("Task of chain, as version f4017147ad3d declares it");
  expect(within(open).getByRole("heading", { name: "double" })).toHaveFocus();
  expect(part("Takes")).toHaveTextContent("xwhole numberfrom parameter n");
  expect(part("Returns")).toHaveTextContent(/^Returnswhole numberkept with the run$/);
  expect(settings()).toStrictEqual([
    expect.stringMatching(/^Entrypoint: chain:double/),
    "Kind: python",
    "Waits for: none",
    "Starts: with the run",
    "Attempts: up to 3",
    "Timeout: 90 s",
    "Limits: db (weight 2)",
  ]);
  // The declaration is the page's own: nothing more is asked for.
  expect(node.calls.filter((call) => call.startsWith("getTaskData"))).toStrictEqual([]);
  // Closed, the page is as it was, with the focus where it came from.
  await userEvent.click(within(open).getByRole("button", { name: "Close" }));
  await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
  expect(router.state.location.href).toBe("/flows/chain");
  expect(link).toHaveFocus();
});

test("a declared constant has its value, a table its columns, and a name leads to that task's sheet", async () => {
  await show("/flows/chain?task=rows");
  const open = await sheet("rows");
  expect(part("Takes")).toHaveTextContent("timeswhole numberfrom double");
  expect(part("Takes")).toHaveTextContent("modea constantfast");
  expect(part("Returns")).toHaveTextContent(
    "Returnstable of 2 columnsid: whole number, amount: decimal numberstored, and passed by its address",
  );
  expect(settings()).toContain("Starts: when all of these have succeeded");
  await userEvent.click(within(open).getByRole("link", { name: "double" }));
  expect(await sheet("double")).toBe(open);
  expect(within(open).getByRole("heading", { name: "double" })).toHaveFocus();
  // The address itself opened it, so there is no page behind to go back to: the task leaves the address.
  await userEvent.click(within(open).getByRole("button", { name: "Close" }));
  await waitFor(() => expect(router.state.location.href).toBe("/flows/chain"));
  await waitFor(() => expect(screen.getByRole("heading", { level: 1 })).toHaveFocus());
});

test("closing after several tasks goes back to the page without a sheet, and Back closes one", async () => {
  await show("/flows/chain");
  const table = await screen.findByRole("region", { name: /^Tasks as declared/ });
  const link = within(table).getByRole("link", { name: "rows" });
  await userEvent.click(link);
  await userEvent.click(within(await sheet("rows")).getByRole("link", { name: "double" }));
  await userEvent.click(within(await sheet("double")).getByRole("button", { name: "Close" }));
  await waitFor(() => expect(router.state.location.href).toBe("/flows/chain"));
  await userEvent.click(link);
  await sheet("rows");
  router.history.back();
  await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
  expect(link).toHaveFocus();
});

test("a sheet over an address that names a row leaves the page there and gives the focus back", async () => {
  node.answers.getRun = runPage([SUCCEEDED, SUCCEEDED, SUCCEEDED]);
  await show("/runs/7#task-tell");
  const table = await screen.findByRole("region", { name: /^Tasks \d/ });
  await waitFor(() => expect(within(table).getByRole("row", { name: /^tell/ })).toHaveFocus());
  vi.mocked(Element.prototype.scrollIntoView).mockClear();
  const link = within(table).getByRole("link", { name: "double" });
  await userEvent.click(link);
  await userEvent.click(within(await sheet("double")).getByRole("button", { name: "Close" }));
  await waitFor(() => expect(router.state.location.href).toBe("/runs/7#task-tell"));
  await waitFor(() => expect(link).toHaveFocus());
  expect(Element.prototype.scrollIntoView).not.toHaveBeenCalled();
  // Where the address opened the sheet, the row had the focus before it, but opened nothing.
  cleanup();
  await show("/runs/7?task=double#task-tell");
  await userEvent.click(within(await sheet("double")).getByRole("button", { name: "Close" }));
  await waitFor(() => expect(router.state.location.href).toBe("/runs/7#task-tell"));
  await waitFor(() => expect(screen.getByRole("heading", { level: 1 })).toHaveFocus());
});

test("a task that takes and returns nothing says so, and one that there is not too", async () => {
  await show("/flows/chain?task=tell");
  await sheet("tell");
  expect(part("Takes")).toHaveTextContent("This task takes no values.");
  expect(part("Returns")).toHaveTextContent("This task returns nothing.");
  expect(settings().slice(0, 5)).toStrictEqual([
    "Entrypoint: none",
    "Kind: python",
    "Waits for: rows (order only)",
    "Starts: when all of these have ended, however they did",
    "Attempts: 1",
  ]);
  cleanup();
  await show("/flows/chain?task=gone");
  expect(await sheet("gone")).toHaveTextContent("The current version of chain has no task gone.");
});

test("a run's task shows how it stands, what it was given and what it returned", async () => {
  node.answers.getRun = runPage([SUCCEEDED, RUNNING, PENDING]);
  data({ inputs: [json("x", "21")], outputsRecorded: true, outputs: [json("return", "42")] });
  await show("/runs/7");
  const table = await screen.findByRole("region", { name: /^Tasks \d/ });
  await userEvent.click(within(table).getByRole("link", { name: "double" }));
  const open = await sheet("double");
  expect(open).toHaveTextContent("Task of chain, run first");
  expect(within(open).getByText("Succeeded")).toBeVisible();
  expect(open).toHaveTextContent("Attempt1 of 3Agentagent-2");
  await waitFor(() => expect(part("Given")).toHaveTextContent("xwhole numberfrom parameter n21"));
  expect(part("Returned")).toHaveTextContent("Returnedwhole number42");
  expect(settings()).toContain("Timeout: 90 s");
  expect(node.calls).toContain("getTaskData 7 double");
});

test("the failure's reason stands in the sheet, over why nothing was returned", async () => {
  const page = runPage([SUCCEEDED, FAILED, PENDING]);
  const span = { task: "rows", kind: SpanKind.FAILED, fromMs: 1000n, toMs: 3000n };
  Object.assign((page.tasks as object[])[1], {
    ...{ remark: failure, attempt: 2, most: 2 },
    spans: [
      { ...span, attempt: 1 },
      { ...span, attempt: 2 },
    ],
  });
  node.answers.getRun = page;
  data({ inputs: [json("times", "42"), json("mode", '"fast"')] });
  await show("/runs/7?task=rows");
  const open = await sheet("rows");
  expect(open).toHaveTextContent("ValueError: no price");
  expect(open).toHaveTextContent("Took2.0 s");
  expect(within(open).getAllByRole("listitem", { hidden: true })[0]).toHaveTextContent(/^rows, attempt 1/);
  await waitFor(() => expect(part("Given")).toHaveTextContent("timeswhole numberfrom double42"));
  expect(part("Returned")).toHaveTextContent("nothing: it failed");
});

test("a stored table has its address, size, version, checksum and columns", async () => {
  node.answers.getRun = runPage([SUCCEEDED, SUCCEEDED, SUCCEEDED]);
  const checksum = `etag:${"0123456789abcdef".repeat(3)}`;
  const stored = {
    ...{ uri: "s3://bucket/rows/part-0.jsonl", versionId: "v1", checksum, size: 52_450n },
    schemaJson: JSON.stringify({ codec: "jsonl", type: TABLE }),
  };
  data({ outputsRecorded: true, outputs: [{ name: "return", value: { case: "stored", value: stored } }] });
  await show("/runs/7?task=rows");
  await sheet("rows");
  await waitFor(() => expect(part("Returned")).toHaveTextContent("Addresss3://bucket/rows/part-0.jsonl"));
  expect(part("Returned")).toHaveTextContent("Size52.5 kBVersionv1");
  const cut = within(part("Returned")).getByTitle(checksum);
  expect(cut.textContent).toMatch(/^etag:0123.*….*cdef/);
  const rows = within(within(part("Returned")).getByRole("table")).getAllByRole("row");
  expect(rows.map((row) => [...row.children].map((cell) => cell.textContent))).toStrictEqual([
    ["Column", "Type"],
    ["id", "whole number"],
    ["amount", "decimal number"],
  ]);
});

test("a long value has a box of its own that the keyboard can scroll", async () => {
  node.answers.getRun = runPage([SUCCEEDED, SUCCEEDED, SUCCEEDED]);
  data({ inputs: [json("x", '{"a":[1.0,12345678901234567890]}')], outputsRecorded: true, outputs: [] });
  await show("/runs/7?task=double");
  await sheet("double");
  const box = await screen.findByRole("region", { name: "Value of x" });
  expect(box.textContent).toBe('{\n  "a": [\n    1.0,\n    12345678901234567890\n  ]\n}');
  expect(box).toHaveAttribute("tabindex", "0");
  cleanup();
  queryClient.clear();
  // A result that is the only one has no name of its own to be told by.
  data({ outputsRecorded: true, outputs: [json("return", "[1]")] });
  await show("/runs/7?task=double");
  expect(await screen.findByRole("region", { name: "Value of the result" })).toHaveTextContent("[ 1 ]");
});

test("a run that ended before results were kept says so", async () => {
  node.answers.getRun = runPage([SUCCEEDED, SUCCEEDED, SUCCEEDED], {}, { state: RunState.SUCCEEDED, endedMs: 9n });
  data({ inputs: [{ name: "times" }, json("mode", '"fast"')], fromHistory: true });
  await show("/runs/7?task=rows");
  await sheet("rows");
  await waitFor(() =>
    expect(part("Given")).toHaveTextContent("not recorded: double succeeded before results were kept"),
  );
  expect(part("Returned")).toHaveTextContent("not recorded: this task succeeded before results were kept");
});

test("a call for the values that fails for a moment is asked again without a word, and later says why", async () => {
  changeSettings({ updates: 1000 });
  vi.useFakeTimers({ shouldAdvanceTime: true });
  try {
    node.answers.getRun = runPage([SUCCEEDED, SUCCEEDED, SUCCEEDED]);
    node.fails.getTaskData = Code.Unavailable;
    node.says = "history has not read the end of this run yet";
    await show("/runs/7?task=double");
    const open = await sheet("double");
    expect(open).not.toHaveTextContent("The server cannot tell");
    await vi.advanceTimersByTimeAsync(3000);
    expect(open).toHaveTextContent(
      "The server cannot tell these values yet: history has not read the end of this run yet. The page keeps asking.",
    );
    // The page itself is answered, so the top bar says nothing of it.
    expect(screen.getByRole("banner")).not.toHaveTextContent("history has not read");
    node.fails = {};
    data({ outputsRecorded: true, outputs: [json("return", "42")] });
    await vi.advanceTimersByTimeAsync(5000);
    expect(open).not.toHaveTextContent("The server cannot tell");
    expect(part("Returned")).toHaveTextContent("Returnedwhole number42");
  } finally {
    vi.useRealTimers();
  }
});

test("without history the values of a run that is over are said not to be known", async () => {
  node.answers.getRun = runPage([SUCCEEDED, SUCCEEDED, SUCCEEDED]);
  node.fails.getTaskData = Code.FailedPrecondition;
  await show("/runs/7?task=double");
  await waitFor(async () =>
    expect(await sheet("double")).toHaveTextContent("this server keeps no history, so what the task was given"),
  );
});

// The last task of a run ends while its sheet is open: from then on the values are history's to tell.
async function endsWithSheetOpen(code: Code) {
  node.answers.getRun = runPage([SUCCEEDED, PENDING, SUCCEEDED]);
  data({ inputs: [json("times", "42"), json("mode", '"fast"')] });
  await show("/runs/7?task=rows");
  const open = await sheet("rows");
  await vi.advanceTimersByTimeAsync(1000);
  expect(part("Given")).toHaveTextContent("from double42");
  // Until the task has ended, what is held is all there is: that a call fails leaves no value out.
  node.answers.getRun = runPage([SUCCEEDED, RUNNING, SUCCEEDED]);
  node.fails.getTaskData = Code.Unavailable;
  await vi.advanceTimersByTimeAsync(9000);
  expect(open).not.toHaveTextContent(/cannot tell|got no answer/);
  node.fails = {};
  await vi.advanceTimersByTimeAsync(5000);
  node.fails.getTaskData = code;
  node.answers.getRun = runPage([SUCCEEDED, SUCCEEDED, SUCCEEDED], {}, { state: RunState.SUCCEEDED, endedMs: 9n });
  await vi.advanceTimersByTimeAsync(2000);
  return open;
}

describe("a run that ends with a task's sheet open", () => {
  beforeEach(() => {
    changeSettings({ updates: 1000 });
    vi.useFakeTimers({ shouldAdvanceTime: true });
  });
  afterEach(() => vi.useRealTimers());

  test("says at once that without history what is missing is not known", async () => {
    const open = await endsWithSheetOpen(Code.FailedPrecondition);
    expect(open).toHaveTextContent(
      "This run ended and this server keeps no history, so what is missing here is not known.",
    );
    // No answer comes any more, and what was told before stands.
    expect(open).not.toHaveTextContent("not known yet");
    expect(part("Returned")).toHaveTextContent("not known");
    expect(part("Given")).toHaveTextContent("from double42");
  });

  test("says soon that history does not answer, and shows the values once it does", async () => {
    node.says = "history does not answer";
    const open = await endsWithSheetOpen(Code.Unavailable);
    await vi.advanceTimersByTimeAsync(3000);
    expect(open).toHaveTextContent(
      "The server cannot tell the missing values yet: history does not answer. The page keeps asking.",
    );
    node.fails = {};
    data({ inputs: [json("times", "42")], outputsRecorded: true, outputs: [json("return", "7")] });
    await vi.advanceTimersByTimeAsync(5000);
    expect(open).not.toHaveTextContent("The server cannot tell");
    expect(part("Returned")).toHaveTextContent("7");
  });
});

test("a run that ended before any task was made shows what its version declares", async () => {
  node.answers.getRun = runPage([], {}, { state: RunState.CANCELLED, endedMs: 9n });
  await show("/runs/7?task=double");
  expect(await sheet("double")).toHaveTextContent("This run ended before it started any task.");
  expect(part("Takes")).toHaveTextContent("from parameter n");
  expect(node.calls.filter((call) => call.startsWith("getTaskData"))).toStrictEqual([]);
  cleanup();
  await show("/runs/7?task=gone");
  expect(await sheet("gone")).toHaveTextContent("This run has no task gone.");
});

test("a task whose name is a number is found by the address", async () => {
  node.answers.getRun = runPage([SUCCEEDED], { specs: [{ id: "42" }], tasks: [{ id: "42", state: SUCCEEDED }] });
  await show("/runs/007?task=42#task-42");
  await sheet("42");
  expect(router.state.location.pathname).toBe("/runs/7");
  expect(router.state.location.search).toEqual({ task: "42" });
});

describe("a command task", () => {
  const words = ["run-report", "--title", "daily summary"];
  const LINE = "run-report --title 'daily summary'";
  const files = "Its inputs arrive as files and it answers with a manifest.";
  const listed = `A worker runs it only if its operator lists the program in ${PROJECT.toUpperCase()}_COMMANDS.`;
  const own = "It names an image of its own, which this build's workers cannot run: they refuse it.";
  const reorders = "This command has characters that change the order in which text is drawn, so it may not read as it";
  const controls = "This command has control characters, which do not show here and which a terminal may act on.";
  const older =
    "This task was compiled by an older SDK, which did not say where its command runs. Workers refuse it until its " +
    "flow is compiled and published again.";
  const parts = () => [...screen.getByRole("dialog").querySelectorAll("section > h3")].map((each) => each.textContent);
  const taken = [input("n", { case: "param", value: "n" })];
  const returned = output(type("int"));
  const declaredAs = (entrypoint: string, inputs = taken, outputs = returned) => {
    const task = { id: "send", kind: "container", entrypoint, attempts: 1, inputs, outputs };
    node.answers.getFlow = { ...flowPage, tasks: [...specs, task] };
    return show("/flows/chain?task=send").then(() => sheet("send"));
  };
  const head = () => part("Command").querySelector(".code-head");
  const aside = () => part("Command").querySelector(".code-aside")?.textContent;

  test("has its command where a Python task has its source, once, and copies it as a shell reads it", async () => {
    const user = userEvent.setup();
    await declaredAs(JSON.stringify({ command: words }));
    expect(parts()).toStrictEqual(["Takes", "Returns", "Command", "Declared settings"]);
    const command = part("Command");
    expect(head()).toHaveTextContent(/^Runs in the pool's image$/);
    expect(command).not.toHaveTextContent(controls);
    expect(command.querySelector("pre")?.textContent).toBe(LINE);
    expect(command).not.toHaveTextContent(own);
    expect(command).not.toHaveTextContent(reorders);
    expect(command).not.toHaveTextContent("{");
    await user.click(within(command).getByRole("button", { name: "Copy the command of send" }));
    expect(await navigator.clipboard.readText()).toBe(LINE);
    // The part holds the command: the settings do not say it again, neither as it is nor as it was sent.
    expect(settings()[0]).toBe("Kind: command");
    expect(part("Declared settings")).not.toHaveTextContent("run-report");
    expect(node.calls.filter((call) => call.startsWith("getSource"))).toStrictEqual([]);
  });

  test.each([
    ["inputs and an output", taken, returned, `${files} ${listed}`],
    ["inputs alone", taken, [], `Its inputs arrive as files. ${listed}`],
    ["an output alone", [], returned, `It answers with a manifest. ${listed}`],
    ["neither", [], [], listed],
  ])("with %s says of files and manifest what is so", async (_, inputs, outputs, said) => {
    await declaredAs(JSON.stringify({ command: words }), inputs, outputs);
    expect(aside()).toBe(said);
  });

  test("with an image of its own names it, and promises no worker that would run it", async () => {
    await declaredAs(JSON.stringify({ image: "registry.example/report:3", command: words }));
    expect(head()).toHaveTextContent(/^Image registry\.example\/report:3$/);
    // All of it is on the screen.
    expect(head()?.querySelector(".sr-only:not([role])")).toBeNull();
    expect(part("Command")).toHaveTextContent(own);
    expect(aside()).toBe(files);
  });

  test("with an image of its own and neither inputs nor an output has no sentence under the warning", async () => {
    await declaredAs(JSON.stringify({ image: "report:3", command: words }), [], []);
    expect(aside()).toBeUndefined();
  });

  test("with an image whose name is empty says that it has none", async () => {
    await declaredAs(JSON.stringify({ image: "", command: words }));
    expect(head()).toHaveTextContent(/^Image with no name$/);
    expect(part("Command")).toHaveTextContent(own);
  });

  test.each([
    ["U+0015", "\u0015"],
    ["an escape", "\u001b"],
    ["a tab", "\t"],
  ])("with %s in a word says that it has control characters", async (_, control) => {
    await declaredAs(JSON.stringify({ command: ["run-report", `a${control}b`] }));
    expect(part("Command")).toHaveTextContent(controls);
    expect(part("Command")).not.toHaveTextContent(reorders);
  });

  test("with a line feed in a word, which shows, gives no such warning", async () => {
    await declaredAs(JSON.stringify({ command: ["run-report", "a\nb"] }));
    expect(part("Command")).not.toHaveTextContent(controls);
  });

  test("with control characters and characters that reorder says both", async () => {
    await declaredAs(JSON.stringify({ command: ["run-report", "\u0015\u202E"] }));
    expect(part("Command")).toHaveTextContent(reorders);
    expect(part("Command")).toHaveTextContent(controls);
  });

  test("with characters that change the order in which it is drawn says so", async () => {
    await declaredAs(JSON.stringify({ command: ["run-report", "\u202Etxt.sh"] }));
    expect(part("Command")).toHaveTextContent(`${reorders} runs.`);
  });

  test("compiled by an older SDK says so in the place of the block, and keeps its settings as they were", async () => {
    await declaredAs(JSON.stringify(words));
    const command = part("Command");
    expect(command).toHaveTextContent(older);
    expect(command.querySelector("pre")).toBeNull();
    expect(within(command).queryByRole("button")).toBeNull();
    expect(command).not.toHaveTextContent(listed);
    expect(settings().slice(0, 2)).toStrictEqual([`Entrypoint: ${JSON.stringify(words)}`, "Kind: container"]);
  });

  test("whose entrypoint is not known here has no such part, and shows it as it is", async () => {
    await declaredAs('{"run": "report"}');
    expect(parts()).toStrictEqual(["Takes", "Returns", "Declared settings"]);
    expect(settings().slice(0, 2)).toStrictEqual(['Entrypoint: {"run": "report"}', "Kind: container"]);
  });

  test("is in a run's sheet too, and a Python task has no such part", async () => {
    const task = { id: "double", kind: "container", entrypoint: JSON.stringify({ command: words }), attempts: 1 };
    node.answers.getRun = runPage([SUCCEEDED, SUCCEEDED, SUCCEEDED], { specs: [task, specs[1], specs[2]] });
    await show("/runs/7?task=double");
    await sheet("double");
    expect(parts()).toStrictEqual(["Log", "Given", "Returned", "Command", "Declared settings"]);
    cleanup();
    await show("/runs/7?task=rows");
    await sheet("rows");
    expect(parts()).toStrictEqual(["Log", "Given", "Returned", "Declared settings"]);
  });
});

describe("a Python task's source", () => {
  const HASH = "0123456789abcdef".repeat(4);
  const SOURCE = "@task\ndef double(n: int) -> int:\n    return n * 2\n";
  const coded = specs.map((spec) => (spec.id === "double" ? { ...spec, codeHash: HASH } : spec));
  const asked = () => node.calls.filter((call) => call.startsWith("getSource"));
  const box = () => screen.findByRole("region", { name: "Source of double" });
  const parts = () => [...screen.getByRole("dialog").querySelectorAll("section > h3")].map((each) => each.textContent);
  const aside = "The function as published with this version. What it calls is not shown.";

  beforeEach(() => {
    node.answers.getFlow = { ...flowPage, tasks: coded };
    node.answers.getSource = { text: SOURCE };
  });
  afterEach(() => vi.useRealTimers());

  test("stands after what the task returns, and its line numbers are in no copy", async () => {
    const user = userEvent.setup();
    await show("/flows/chain?task=double");
    await sheet("double");
    const source = await box();
    expect(parts()).toStrictEqual(["Takes", "Returns", "Code", "Declared settings"]);
    expect(part("Code")).toHaveTextContent("chain:double");
    expect(part("Code")).toHaveTextContent(HASH.slice(0, 12));
    expect(part("Code")).not.toHaveTextContent(HASH.slice(0, 13));
    expect(part("Code")).toHaveTextContent(aside);
    // All that the box says is the text itself: the numbers are drawn by the stylesheet.
    expect(source.textContent).toBe(SOURCE);
    expect(source.querySelector("[data-lines]")?.getAttribute("data-lines")).toBe("1\n2\n3");
    expect(source).toHaveAttribute("tabindex", "0");
    await user.click(within(part("Code")).getByRole("button", { name: "Copy the source of double" }));
    expect(await navigator.clipboard.readText()).toBe(SOURCE);
    expect(asked()).toStrictEqual([`getSource ${HASH}`]);
  });

  test("is in a run's sheet too, between what was returned and the settings", async () => {
    node.answers.getRun = runPage([SUCCEEDED, SUCCEEDED, SUCCEEDED], { specs: coded });
    await show("/runs/7?task=double");
    await sheet("double");
    await box();
    expect(parts()).toStrictEqual(["Log", "Given", "Returned", "Code", "Declared settings"]);
  });

  test("is not there for a task without a hash, as a container task is", async () => {
    await show("/flows/chain?task=rows");
    await sheet("rows");
    expect(parts()).toStrictEqual(["Takes", "Returns", "Declared settings"]);
    expect(asked()).toStrictEqual([]);
  });

  test("is waited for in words", async () => {
    node.delay = 50;
    await show("/flows/chain?task=double");
    await sheet("double");
    expect(part("Code")).toHaveTextContent("Waiting for the source.");
    expect(within(part("Code")).getByText(aside)).toBeVisible();
    await box();
    expect(part("Code")).not.toHaveTextContent("Waiting");
  });

  test.each([
    [Code.NotFound, "This version was published without its source."],
    // A hash that cannot name a source is none that was ever stored.
    [Code.InvalidArgument, "This version was published without its source."],
    [Code.FailedPrecondition, "This server has no object storage, so it cannot show source."],
    [Code.DataLoss, "What the store holds as this source is damaged, so it is not shown."],
  ])("that cannot be had (code %s) is said in words, with no use in asking again", async (code, words) => {
    node.fails.getSource = code;
    node.says = "the server's own message";
    await show("/flows/chain?task=double");
    await sheet("double");
    await waitFor(() => expect(within(part("Code")).getByRole("status")).toHaveTextContent(words));
    expect(part("Code")).toHaveTextContent("chain:double");
    expect(part("Code")).not.toHaveTextContent("own message");
    // Nothing under the box keeps room for what is not said.
    expect(part("Code")).not.toHaveTextContent(aside);
    expect(within(part("Code")).queryByRole("button")).toBeNull();
  });

  test("that the store does not give is asked for again by a button, which keeps the focus", async () => {
    node.fails.getSource = Code.Unavailable;
    node.says = "the store did not answer";
    await show("/flows/chain?task=double");
    await sheet("double");
    const again = await within(part("Code")).findByRole("button", { name: "Try again" });
    expect(part("Code")).toHaveTextContent("The source cannot be shown: the store did not answer.");
    // Still refused: the same words, and the same button under the focus.
    node.delay = 50;
    await userEvent.click(again);
    expect(again).toHaveAccessibleName("Trying again");
    expect(again).toHaveAttribute("aria-disabled", "true");
    expect(part("Code")).toHaveTextContent("The source cannot be shown: the store did not answer.");
    // A press while the call is out asks nothing more.
    await userEvent.click(again);
    await waitFor(() => expect(again).toHaveAccessibleName("Try again"));
    expect(asked()).toHaveLength(2);
    expect(again).toHaveFocus();
    node.fails = {};
    await userEvent.click(again);
    expect((await box()).textContent).toBe(SOURCE);
    expect(await box()).toHaveFocus();
  });

  test("that no server answered for says so, and not of the store", async () => {
    node.fails.getSource = Code.Unavailable;
    await show("/flows/chain?task=double");
    await sheet("double");
    await within(part("Code")).findByRole("button", { name: "Try again" });
    expect(part("Code")).toHaveTextContent("The call for the source got no answer.");
  });

  test("is asked for once however often the sheet is opened", async () => {
    await show("/flows/chain");
    const table = await screen.findByRole("region", { name: /^Tasks as declared/ });
    const link = within(table).getByRole("link", { name: "double" });
    expect(asked()).toStrictEqual([]);
    for (let times = 0; times < 3; times++) {
      await userEvent.click(link);
      await sheet("double");
      expect((await box()).textContent).toBe(SOURCE);
      await userEvent.click(screen.getByRole("button", { name: "Close" }));
      await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    }
    expect(asked()).toHaveLength(1);
  });

  test("that was not to be had is asked for again when the sheet is opened again", async () => {
    node.answers.getSource = undefined;
    await show("/flows/chain");
    const table = await screen.findByRole("region", { name: /^Tasks as declared/ });
    const link = within(table).getByRole("link", { name: "double" });
    await userEvent.click(link);
    await sheet("double");
    await waitFor(() => expect(part("Code")).toHaveTextContent("published without its source"));
    await userEvent.click(screen.getByRole("button", { name: "Close" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    node.answers.getSource = { text: SOURCE };
    await userEvent.click(link);
    expect((await box()).textContent).toBe(SOURCE);
    expect(asked()).toHaveLength(2);
  });

  test("of one task leaves no words behind on the sheet of the next", async () => {
    const both = coded.map((spec) => (spec.id === "rows" ? { ...spec, codeHash: "f".repeat(64) } : spec));
    node.answers.getFlow = { ...flowPage, tasks: both };
    node.answers.getSource = undefined;
    await show("/flows/chain?task=rows");
    const open = await sheet("rows");
    await waitFor(() => expect(part("Code")).toHaveTextContent("published without its source"));
    node.delay = 50;
    await userEvent.click(within(open).getByRole("link", { name: "double" }));
    await sheet("double");
    expect(part("Code")).toHaveTextContent("Waiting for the source.");
  });

  test("that looks like a page is shown as the text it is", async () => {
    const markup = 'def page():\n    return "<img src=x onerror=alert(1)><b>bold</b> &amp;"\n';
    node.answers.getSource = { text: markup };
    await show("/flows/chain?task=double");
    await sheet("double");
    const source = await box();
    expect(source.textContent).toBe(markup);
    expect(source.querySelector("img, b")).toBeNull();
  });

  test("of 20,000 lines and 1 MiB takes no more elements than one of three", async () => {
    const line = `    value = ${"1".repeat(40)}\n`;
    const long = line.repeat(20_000);
    expect(long.length).toBeGreaterThan(1_000_000);
    node.answers.getSource = { text: long };
    await show("/flows/chain?task=double");
    await sheet("double");
    const source = await box();
    // Not by `toBe`: a failure would print the whole of it.
    expect(source.textContent === long).toBe(true);
    expect(source.querySelectorAll("*")).toHaveLength(3);
    const numbers = source.querySelector("[data-lines]")?.getAttribute("data-lines") ?? "";
    expect(numbers.startsWith("1\n2\n")).toBe(true);
    expect(numbers.endsWith("\n19999\n20000")).toBe(true);
  });

  test.each([
    ["with the store's words", Code.Unavailable, "the store did not answer"],
    ["with damaged bytes", Code.DataLoss, "what is stored under this hash is not its source"],
    ["without an answer", Code.Unavailable, undefined],
  ])("that fails %s leaves the top bar live", async (_how, code, words) => {
    changeSettings({ updates: 1000 });
    node.fails.getSource = code;
    node.says = words;
    await show("/flows/chain?task=double");
    await sheet("double");
    await waitFor(() => expect(within(part("Code")).getByRole("status")).not.toHaveTextContent("Waiting"));
    const bar = screen.getByRole("banner");
    expect(bar).toHaveTextContent("Live from server-1");
    expect(bar).not.toHaveTextContent(/cannot answer|not answering/);
  });

  test("of a new version published under its open sheet says nothing of the old one's", async () => {
    node.answers.getSource = undefined;
    await show("/flows/chain?task=double");
    await sheet("double");
    await waitFor(() => expect(part("Code")).toHaveTextContent("published without its source"));
    const next = "f".repeat(64);
    node.answers.getFlow = {
      ...flowPage,
      tasks: coded.map((spec) => (spec.id === "double" ? { ...spec, codeHash: next } : spec)),
    };
    node.answers.getSource = { text: SOURCE };
    node.delay = 50;
    await queryClient.refetchQueries({ queryKey: ["flow", "chain"] });
    await waitFor(() => expect(part("Code")).toHaveTextContent(next.slice(0, 12)));
    expect(part("Code")).toHaveTextContent("Waiting for the source.");
    expect((await box()).textContent).toBe(SOURCE);
  });

  test("is kept while the page is, also with no sheet open", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    await show("/flows/chain");
    const table = await screen.findByRole("region", { name: /^Tasks as declared/ });
    const link = within(table).getByRole("link", { name: "double" });
    await userEvent.click(link);
    await sheet("double");
    await box();
    await userEvent.click(screen.getByRole("button", { name: "Close" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    // Far past the time for which an answer that nothing shows is kept as a rule.
    await vi.advanceTimersByTimeAsync(60 * 60_000);
    await userEvent.click(link);
    await sheet("double");
    expect((await box()).textContent).toBe(SOURCE);
    expect(asked()).toHaveLength(1);
  });

  test("is asked for once for all that have its hash, over a flow's page and over a run's", async () => {
    const shared = coded.map((spec) => (spec.id === "rows" ? { ...spec, codeHash: HASH } : spec));
    node.answers.getFlow = { ...flowPage, tasks: shared };
    node.answers.getRun = runPage([SUCCEEDED, SUCCEEDED, SUCCEEDED], { specs: shared });
    await show("/flows/chain?task=rows");
    const open = await sheet("rows");
    await screen.findByRole("region", { name: "Source of rows" });
    await userEvent.click(within(open).getByRole("link", { name: "double" }));
    await box();
    cleanup();
    await show("/runs/7?task=double");
    await sheet("double");
    await box();
    expect(asked()).toHaveLength(1);
  });

  test("with characters that turn the drawing of text around says so", async () => {
    const warning = "so it may not read as it runs.";
    node.answers.getSource = { text: 'if role != "admin\u202e \u2066# only admins\u2069 \u2066":\n' };
    await show("/flows/chain?task=double");
    await sheet("double");
    await box();
    expect(part("Code")).toHaveTextContent(warning);
    cleanup();
    queryClient.clear();
    node.answers.getSource = { text: SOURCE };
    await show("/flows/chain?task=double");
    await sheet("double");
    await box();
    expect(part("Code")).not.toHaveTextContent(warning);
  });
});

type Held = { ended?: boolean; most?: number; cut?: boolean };
describe("an attempt's log", () => {
  const encode = (text: string) => new TextEncoder().encode(text);
  // As a server answers: whole chunks, so many at most, and the end if it is stored.
  const holding =
    (chunks: string[], { ended = false, most = 64, ...more }: Held = {}) =>
    ({ where }: { where: { case?: "from" | "before"; value?: number } }) => {
      const { case: asked, value = 0 } = where;
      const next = asked === "from" ? Math.min(chunks.length, value + most) : asked ? value : chunks.length;
      const first = asked === "from" ? value : Math.max(0, next - most);
      const text = encode(chunks.slice(first, next).join(""));
      return {
        ...{ text, first: text.length ? first : value, next: text.length ? next : value },
        ended: ended && next >= chunks.length,
        bytes: ended ? BigInt(chunks.join("").length) : 0n,
        ...more,
      };
    };
  const asked = () => node.calls.filter((call) => call.startsWith("getTaskLog"));
  const region = () => part("Log");
  const box = (attempt = 1) => screen.findByRole("region", { name: `Log of double, attempt ${attempt}` });
  const sentences = () => region().textContent ?? "";
  const wait = (milliseconds: number) => vi.advanceTimersByTimeAsync(milliseconds);
  // The run page with `double` as given, the other tasks having run.
  const running = (more: object = {}, row = {}) => {
    node.answers.getRun = runPage(
      [],
      {
        tasks: [
          { id: "double", state: RUNNING, attempt: 1, most: 3, agent: "agent-2", ...more },
          { id: "rows", state: PENDING, attempt: 0, most: 1 },
        ],
      },
      row,
    );
  };
  const ago = (milliseconds: number) => BigInt(Date.now() - milliseconds);
  const ended = (attempt: number, kind: SpanKind, before: number) => ({
    ...{ task: "double", attempt, kind, fromMs: ago(before + 1000), toMs: ago(before) },
  });
  const open = async () => {
    await show("/runs/7?task=double");
    await sheet("double");
    await screen.findByRole("region", { name: "Log" });
  };

  beforeEach(() => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    changeSettings({ updates: 1000, times: "utc" });
    running();
    node.log = holding(["double(21) returns 42\n"]);
  });
  afterEach(() => vi.useRealTimers());

  test("stands after how the task stands and before its values, with what is shown to be copied", async () => {
    const user = userEvent.setup({ advanceTimers: vi.advanceTimersByTime });
    running({ state: SUCCEEDED, spans: [ended(1, SpanKind.SUCCEEDED, 5000)] });
    node.log = holding(["double(21) returns 42\n"], { ended: true });
    await open();
    const text = await box();
    const parts = [...screen.getByRole("dialog").querySelectorAll("section > h3")].map((each) => each.textContent);
    expect(parts).toStrictEqual(["Log", "Given", "Returned", "Declared settings"]);
    expect(region()).toHaveTextContent("Attempt 1 · succeeded");
    expect(within(region()).queryByRole("combobox")).toBeNull();
    expect(text).toHaveTextContent("double(21) returns 42");
    expect(text).toHaveAttribute("tabindex", "0");
    await user.click(within(region()).getByRole("button", { name: "Copy the log of double, attempt 1" }));
    expect(await navigator.clipboard.readText()).toBe("double(21) returns 42\n");
    expect(asked()).toStrictEqual(["getTaskLog 7 double 1 newest "]);
    // Stored whole: nothing is asked for again.
    await wait(5000);
    expect(asked()).toHaveLength(1);
  });

  test("is not there for a task that has had no attempt", async () => {
    running({ state: PENDING, attempt: 0 });
    await show("/runs/7?task=double");
    await sheet("double");
    await screen.findByRole("region", { name: "Given" });
    expect(screen.queryByRole("region", { name: "Log" })).toBeNull();
    expect(asked()).toStrictEqual([]);
  });

  test("of a running attempt grows with the page's pace, from where it ended, until its end is stored", async () => {
    const chunks = ["one\n"];
    let over = false;
    node.log = (request) => holding(chunks, { ended: over })(request);
    await open();
    const text = await box();
    expect(region()).toHaveTextContent("Attempt 1 · running");
    expect(within(region()).getByText("Live")).toBeVisible();
    const first = text.querySelector("pre span")?.firstChild;
    chunks.push("two\n");
    await wait(1100);
    await waitFor(() => expect(text).toHaveTextContent("one two", { normalizeWhitespace: true }));
    // What was shown is the same node, so that a selection in it stays.
    expect(text.querySelector("pre span")?.firstChild).toBe(first);
    // An answer with text is followed by another question at once, and one without by the pace.
    expect(asked().slice(0, 4)).toStrictEqual([
      "getTaskLog 7 double 1 newest ",
      "getTaskLog 7 double 1 from 1",
      "getTaskLog 7 double 1 from 1",
      "getTaskLog 7 double 1 from 2",
    ]);
    over = true;
    await wait(1100);
    const calls = asked().length;
    await wait(5000);
    expect(asked()).toHaveLength(calls);
    expect(within(region()).queryByText("Live")).toBeNull();
  });

  test("is not asked for on the interval while updates are paused", async () => {
    changeSettings({ updates: 0 });
    await open();
    await box();
    await wait(10_000);
    expect(asked()).toHaveLength(1);
    expect(region()).toHaveTextContent("Paused");
  });

  test.each([
    ["closing the sheet", async () => userEvent.click(screen.getByRole("button", { name: "Close" }))],
    ["leaving the page", async () => router.navigate({ to: "/runs" })],
  ])("is not asked for again after %s", async (_how, leave) => {
    await open();
    await box();
    await wait(1100);
    await leave();
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    const calls = asked().length;
    await wait(10_000);
    expect(asked()).toHaveLength(calls);
  });

  test.each([
    ["running, with nothing stored", {}, "No output yet."],
    ["ended, and printed nothing", { ended: true }, "This attempt printed nothing."],
  ])("of an attempt %s says so", async (_case, more, words) => {
    node.log = holding([], more);
    await open();
    await waitFor(() => expect(sentences()).toContain(words));
  });

  test("that was cut says that only its first 16 MiB were kept", async () => {
    node.log = holding(["a\n"], { cut: true });
    await open();
    await box();
    expect(sentences()).toContain("The log is longer than 16 MiB: only its first 16 MiB were kept.");
  });

  test("of an attempt long over whose end never came is asked for once, and said to have no more", async () => {
    running({ state: FAILED, spans: [ended(1, SpanKind.FAILED, 3_600_000)] });
    node.log = holding([]);
    await open();
    await waitFor(() => expect(sentences()).toContain("Nothing more has arrived from the worker for this attempt."));
    await wait(10_000);
    expect(asked()).toHaveLength(1);
  });

  const LOST = "Nothing more has arrived from the worker for this attempt.";
  // The attempt ended an hour ago and its log did not: given up at the first answer that brings nothing.
  const givenUp = async (chunks: string[] = []) => {
    running({ state: FAILED, spans: [ended(1, SpanKind.FAILED, 3_600_000)] });
    node.log = holding(chunks);
    await open();
    await waitFor(() => expect(sentences()).toContain(LOST));
  };
  const again = () => userEvent.click(within(region()).getByRole("button", { name: "Try again" }));

  test.each([
    ["with nothing shown", [], 1000],
    ["under the lines shown", ["one\n"], 1000],
    ["while updates are paused", [], 0],
  ] as const)(
    "that was given up offers Try again, which shows what has arrived since, %s",
    async (_how, had, updates) => {
      changeSettings({ updates });
      await givenUp([...had]);
      node.log = holding([...had, "two\n"], { ended: true });
      await again();
      expect(await box()).toHaveTextContent("two");
      expect(sentences()).not.toContain(LOST);
      expect(within(region()).queryByRole("button", { name: "Try again" })).toBeNull();
      expect(document.activeElement).toBe(await box());
    },
  );

  test("that was given up and still has nothing when tried again says so after the same wait", async () => {
    await givenUp();
    await again();
    const words = () => within(region()).getByText("No output yet.");
    await waitFor(() => expect(words()).toBeVisible());
    expect(document.activeElement).toBe(words().parentElement);
    await wait(25_000);
    expect(sentences()).not.toContain(LOST);
    // At the page's pace, as at first.
    expect(asked().length).toBeGreaterThan(20);
    await wait(10_000);
    expect(sentences()).toContain(LOST);
    const calls = asked().length;
    await wait(10_000);
    expect(asked()).toHaveLength(calls);
    await again();
    await waitFor(() => expect(asked()).toHaveLength(calls + 1));
  });

  test("that was given up is asked once by Try again while updates are paused, and can be asked again", async () => {
    changeSettings({ updates: 0 });
    await givenUp();
    await again();
    await waitFor(() => expect(asked()).toHaveLength(2));
    await waitFor(() => expect(sentences()).toContain(LOST));
    await wait(60_000);
    expect(asked()).toHaveLength(2);
    await again();
    await waitFor(() => expect(asked()).toHaveLength(3));
  });

  test("that was tried again is not asked for after the sheet closes", async () => {
    await givenUp();
    await again();
    await userEvent.click(screen.getByRole("button", { name: "Close" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    const calls = asked().length;
    await wait(60_000);
    expect(asked()).toHaveLength(calls);
  });

  test("of an attempt just over is asked for until 30 s have passed, and no longer", async () => {
    running({ state: FAILED, spans: [ended(1, SpanKind.FAILED, 0)] });
    node.log = holding(["one\n"]);
    await open();
    await box();
    await wait(25_000);
    expect(sentences()).not.toContain("Nothing more has arrived");
    await wait(10_000);
    expect(sentences()).toContain("Nothing more has arrived from the worker for this attempt.");
    expect(await box()).toHaveTextContent("one");
    const calls = asked().length;
    await wait(10_000);
    expect(asked()).toHaveLength(calls);
  });

  test("of a run from history without times of its attempts goes by the end of the run", async () => {
    node.answers.getRun = { run: { run: "7", state: RunState.SUCCEEDED }, tasksKept: false };
    node.answers.getPastRun = {
      history: { nowMs: BigInt(Date.now()), node: "server-1" },
      page: runPage([SUCCEEDED], {}, { state: RunState.SUCCEEDED, endedMs: ago(3_600_000) }),
    };
    node.log = holding([]);
    await open();
    await waitFor(() => expect(sentences()).toContain("Nothing more has arrived from the worker for this attempt."));
    expect(asked()).toHaveLength(1);
  });

  test("that the store says is damaged is said at once, and not asked for again", async () => {
    node.fails.getTaskLog = Code.DataLoss;
    node.says = "what is stored as this attempt's log is damaged";
    await open();
    await waitFor(() =>
      expect(sentences()).toContain("What the store holds as this log is damaged, so it is not shown."),
    );
    await wait(10_000);
    expect(asked()).toHaveLength(1);
    expect(within(region()).queryByRole("button")).toBeNull();
  });

  test.each([
    ["this server has no object storage, so it has no logs", "This server has no object storage, so it has no logs."],
    ["this server keeps no history", "This server keeps no history."],
  ])("that is refused (%s) says so at once, and is asked for again only by hand", async (said, words) => {
    node.fails.getTaskLog = Code.FailedPrecondition;
    node.says = said;
    await open();
    await waitFor(() => expect(sentences()).toContain(words));
    await wait(10_000);
    expect(asked()).toHaveLength(1);
    const again = () => userEvent.click(within(region()).getByRole("button", { name: "Try again" }));
    await again();
    await waitFor(() => expect(asked()).toHaveLength(2));
    expect(sentences()).toContain(words);
    node.fails = {};
    await again();
    expect(await box()).toHaveTextContent("double(21) returns 42");
    expect(sentences()).not.toContain(words);
  });

  test("that is refused under what is shown keeps it, and offers to try again there", async () => {
    await open();
    const text = await box();
    node.fails.getTaskLog = Code.FailedPrecondition;
    node.says = "this server keeps no history";
    await wait(1100);
    await waitFor(() => expect(sentences()).toContain("This server keeps no history."));
    expect(text).toHaveTextContent("double(21) returns 42");
    const calls = asked().length;
    await wait(10_000);
    expect(asked()).toHaveLength(calls);
    node.fails = {};
    await userEvent.click(within(region()).getByRole("button", { name: "Try again" }));
    await waitFor(() => expect(within(region()).queryByRole("button", { name: "Try again" })).toBeNull());
    await wait(1100);
    expect(asked().length).toBeGreaterThan(calls + 1);
  });

  // The run's page is what says that an attempt exists: a server that is behind the one that drew it may not know yet.
  test("that the server does not find is nothing yet while the attempt runs, and asked for at the page's pace", async () => {
    node.fails.getTaskLog = Code.NotFound;
    node.says = "the task has had no attempt of this number";
    await open();
    await waitFor(() => expect(sentences()).toContain("No output yet."));
    await wait(10_000);
    expect(asked().length).toBeGreaterThan(8);
    node.fails = {};
    await wait(1100);
    expect(await box()).toHaveTextContent("double(21) returns 42");
    node.fails.getTaskLog = Code.NotFound;
    await wait(10_000);
    expect(sentences()).not.toContain("cannot be");
    expect(await box()).toHaveTextContent("double(21) returns 42");
    node.fails = {};
    const calls = asked().length;
    await wait(2000);
    expect(asked().length).toBeGreaterThan(calls);
  });

  test("of an attempt long over that the server does not find is said to have no more", async () => {
    running({ state: FAILED, spans: [ended(1, SpanKind.FAILED, 3_600_000)] });
    node.fails.getTaskLog = Code.NotFound;
    await open();
    await waitFor(() => expect(sentences()).toContain("Nothing more has arrived from the worker for this attempt."));
    await wait(10_000);
    expect(asked()).toHaveLength(1);
  });

  test("that the store does not give is asked for again, and then shown", async () => {
    node.fails.getTaskLog = Code.Unavailable;
    node.says = "the store did not answer";
    await open();
    await waitFor(() => expect(sentences()).toContain("The log cannot be shown: the store did not answer."));
    expect(sentences()).toContain("The page keeps asking.");
    node.fails = {};
    await wait(6000);
    expect(await box()).toHaveTextContent("double(21) returns 42");
  });

  test("keeps what is shown when the store stops answering, and says since when", async () => {
    vi.setSystemTime("2026-12-27T10:00:00Z");
    running();
    await open();
    const text = await box();
    node.fails.getTaskLog = Code.Unavailable;
    node.says = "the store did not answer";
    await wait(2500);
    expect(text).toHaveTextContent("double(21) returns 42");
    expect(sentences()).toMatch(/Not refreshed since 10:00:0\d: the store did not answer\./);
    expect(within(region()).queryByText("Live")).toBeNull();
  });

  test("that gets no answer at all says so, and offers to try again while updates are paused", async () => {
    changeSettings({ updates: 0 });
    node.fails.getTaskLog = Code.Unavailable;
    await open();
    await waitFor(() => expect(sentences()).toContain("The call for the log got no answer."));
    node.fails = {};
    await userEvent.click(within(region()).getByRole("button", { name: "Try again" }));
    expect(await box()).toHaveTextContent("double(21) returns 42");
  });

  test("is of the latest attempt, or of the one chosen, without the other's text", async () => {
    const spans = [ended(1, SpanKind.FAILED, 60_000)];
    running({ attempt: 2, spans });
    node.log = (request) => holding([`of attempt ${request.attempt}\n`], { ended: request.attempt === 1 })(request);
    await open();
    expect(await box(2)).toHaveTextContent("of attempt 2");
    const choice = () => within(region()).getByRole("combobox", { name: "Attempt" });
    expect([...choice().querySelectorAll("option")].map((each) => each.textContent)).toStrictEqual([
      "Attempt 1 · failed",
      "Attempt 2 · running",
    ]);
    await userEvent.selectOptions(choice(), "1");
    expect(await box(1)).toHaveTextContent("of attempt 1");
    expect(region()).not.toHaveTextContent("of attempt 2");
    expect(document.activeElement).toBe(choice());
    // A new attempt does not take the reader from the one chosen.
    running({ attempt: 3, spans: [...spans, ended(2, SpanKind.FAILED, 0)] });
    await wait(2000);
    await waitFor(() => expect(within(choice()).getAllByRole("option")).toHaveLength(3));
    expect(choice()).toHaveValue("1");
    expect(sentences()).toContain("Attempt 3 is newer");
    await userEvent.selectOptions(choice(), "3");
    expect(await box(3)).toHaveTextContent("of attempt 3");
  });

  test("of the latest attempt goes on to the next one that starts", async () => {
    node.log = (request) => holding([`of attempt ${request.attempt}\n`])(request);
    await open();
    await box(1);
    running({ attempt: 2 });
    expect(await box(2)).toHaveTextContent("of attempt 2");
  });

  // jsdom lays nothing out: the box's sizes and place are set by hand.
  const sized = (element: HTMLElement, top: number) =>
    Object.defineProperties(element, {
      scrollHeight: { configurable: true, value: 1000 },
      clientHeight: { configurable: true, value: 100 },
      scrollTop: { configurable: true, writable: true, value: top },
    });
  const scrollTo = (element: HTMLElement, top: number) => {
    element.scrollTop = top;
    fireEvent.scroll(element);
  };
  const button = (name: string) => within(region()).queryByRole("button", { name });
  const press = (name: string) => userEvent.click(button(name) as HTMLElement);

  test("offers Newest once its reader is elsewhere in it, and follows again from there", async () => {
    const chunks = ["one\n"];
    node.log = (request) => holding(chunks)(request);
    await open();
    const text = await box();
    sized(text, 900);
    expect(button("Newest")).toBeNull();
    scrollTo(text, 0);
    chunks.push("two\n");
    await wait(1100);
    await waitFor(() => expect(text).toHaveTextContent("two"));
    expect(text.scrollTop).toBe(0);
    await press("Newest");
    expect(text.scrollTop).toBe(1000);
    expect(button("Newest")).toBeNull();
    expect(document.activeElement).toBe(text);
    chunks.push("three\n");
    text.scrollTop = 900;
    await wait(1100);
    await waitFor(() => expect(text).toHaveTextContent("three"));
    expect(text.scrollTop).toBe(1000);
  });

  test("follows again after a drag of which no release was told", async () => {
    const chunks = ["one\n"];
    node.log = (request) => holding(chunks)(request);
    await open();
    const text = await box();
    sized(text, 900);
    fireEvent.pointerDown(text);
    window.dispatchEvent(new MouseEvent("pointermove", { buttons: 0 }));
    chunks.push("two\n");
    await wait(1100);
    await waitFor(() => expect(text).toHaveTextContent("two"));
    expect(text.scrollTop).toBe(1000);
  });

  test("is not asked for in a hidden tab", async () => {
    await open();
    await box();
    focusManager.setFocused(false);
    const calls = asked().length;
    await wait(5000);
    expect(asked()).toHaveLength(calls);
    focusManager.setFocused(undefined);
  });

  // Chunks of which the page holds two at most.
  const big = (letter: string) => `${letter.repeat(800_000)}\n`;
  const shown = (text: HTMLElement) => [...text.querySelectorAll("pre span")].map((each) => each.textContent?.[0]);
  const LATER = "Later lines are not shown here.";
  // Pages back until what was newest has gone from the window.
  const off = async (chunks: string[]) => {
    node.log = (request) => holding(chunks, { most: 1 })(request);
    await open();
    const text = await box();
    for (const letter of ["b", "a"]) {
      await press("Show earlier");
      await waitFor(() => expect(shown(text)[0]).toBe(letter));
    }
    return text;
  };

  test("that Show earlier moved off its newest lines says so, and asks nothing by itself", async () => {
    const text = await off(["a", "b", "c"].map(big));
    expect(shown(text)).toStrictEqual(["a", "b"]);
    expect(sentences()).toContain(LATER);
    expect(button("Show later")).not.toBeNull();
    expect(button("Newest")).not.toBeNull();
    expect(within(region()).queryByText("Live")).toBeNull();
    const calls = asked().length;
    // Read down to the window's end: nothing moves and nothing is asked.
    sized(text, 0);
    scrollTo(text, 900);
    for (const [away, back] of [
      [() => focusManager.setFocused(false), () => focusManager.setFocused(true)],
      [() => onlineManager.setOnline(false), () => onlineManager.setOnline(true)],
      [() => changeSettings({ updates: 2000 }), () => changeSettings({ updates: 1000 })],
    ]) {
      away();
      back();
      await wait(3000);
    }
    focusManager.setFocused(undefined);
    expect(asked()).toHaveLength(calls);
    expect(text.scrollTop).toBe(900);
    expect(shown(text)).toStrictEqual(["a", "b"]);
    expect(button("Show later")).not.toBeNull();
  });

  test("goes on down by Show later, and can be followed once it is at the newest, also while paused", async () => {
    changeSettings({ updates: 0 });
    const text = await off(["a", "b", "c"].map(big));
    sized(text, 900);
    const calls = asked().length;
    await press("Show later");
    await waitFor(() => expect(button("Show later")).toBeNull());
    expect(shown(text)).toStrictEqual(["b", "c"]);
    // What came is below what is read: the box has not moved to it, though it stood at the window's end.
    expect(text.scrollTop).toBe(900);
    expect(sentences()).not.toContain(LATER);
    // The one that brought the lines, and one that brought nothing and so says that they were the last.
    expect(asked().slice(calls)).toStrictEqual(["getTaskLog 7 double 1 from 2", "getTaskLog 7 double 1 from 3"]);
    expect(document.activeElement).toBe(text);
    expect(within(region()).getByText("Paused")).toBeVisible();
  });

  test("keeps what is shown until Newest has the newest lines, and says why where it has not", async () => {
    changeSettings({ updates: 0 });
    const text = await off(["a", "b", "c"].map(big));
    node.fails.getTaskLog = Code.Unavailable;
    node.says = "the store did not answer";
    await press("Newest");
    await waitFor(() => expect(sentences()).toContain("The lines could not be read: the store did not answer."));
    expect(shown(text)).toStrictEqual(["a", "b"]);
    node.fails = {};
    await press("Newest");
    await waitFor(() => expect(button("Newest")).toBeNull());
    expect(shown(await box())).toStrictEqual(["c"]);
    expect(sentences()).not.toContain("could not be read");
    expect(document.activeElement).toBe(await box());
    expect(asked().at(-1)).toBe("getTaskLog 7 double 1 newest ");
  });

  test("is held once, whatever is made of the Updates setting, and none of it in the query cache", async () => {
    const chunks = [big("a")];
    node.log = (request) => holding(chunks, { most: 1 })(request);
    await open();
    const text = await box();
    sized(text, 900);
    scrollTo(text, 0);
    for (const [index, updates] of ([2000, 0, 5000, 1000, 0, 1000] as const).entries()) {
      chunks.push(big(`${index}`));
      changeSettings({ updates });
      await wait(1100);
    }
    expect(text.querySelector("pre")?.textContent?.length).toBeLessThanOrEqual(HELD);
    await waitFor(() => expect(sentences()).toContain(LATER));
    const cached = queryClient.getQueryCache().findAll({ queryKey: ["log"] });
    expect(cached.map((query) => typeof query.state.data)).toStrictEqual(["number"]);
  });

  test("leaves nothing that holds its text in the query client once the sheet is closed", async () => {
    node.log = holding(["one\n", "two\n"], { most: 1 });
    await open();
    await box();
    await press("Show earlier");
    await waitFor(() => expect(sentences()).toContain("one"));
    await userEvent.click(screen.getByRole("button", { name: "Close" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    await wait(100);
    // Both keep the function that asked, and with it the window.
    expect(queryClient.getQueryCache().findAll({ queryKey: ["log"] })).toHaveLength(0);
    expect(queryClient.getMutationCache().getAll()).toHaveLength(0);
  });

  test("asks nothing more once the sheet is closed, also in the middle of Show later", async () => {
    const chunks = ["a", "b", "c"].map(big);
    await off(chunks);
    let answer = () => {};
    node.log = (request) =>
      new Promise<object>((resolve) => {
        answer = () => resolve(holding(chunks, { most: 1 })(request));
      });
    const calls = asked().length;
    await press("Show later");
    await waitFor(() => expect(asked()).toHaveLength(calls + 1));
    await userEvent.click(screen.getByRole("button", { name: "Close" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    answer();
    await wait(5000);
    expect(asked()).toHaveLength(calls + 1);
  });

  test("asks once for a second click while the first is being answered", async () => {
    node.log = holding(["one\n", "two\n"], { most: 1 });
    await open();
    await box();
    const earlier = button("Show earlier") as HTMLElement;
    // Both before anything is drawn anew.
    act(() => {
      earlier.click();
      earlier.click();
    });
    await waitFor(() => expect(sentences()).toContain("one"));
    await wait(100);
    expect(asked().filter((call) => call.includes(" before "))).toHaveLength(1);
  });

  test("judges again whether its box scrolls when the box changes size", async () => {
    // Told by what is observed: other parts of the page watch sizes too.
    const told = new Map<Element, () => void>();
    vi.stubGlobal(
      "ResizeObserver",
      class {
        tell: () => void;
        constructor(tell: () => void) {
          this.tell = tell;
        }
        observe(element: Element) {
          told.set(element, this.tell);
        }
        disconnect() {}
      },
    );
    await open();
    const text = await box();
    const heights = (scrollHeight: number) => {
      Object.defineProperties(text, {
        scrollHeight: { configurable: true, value: scrollHeight },
        clientHeight: { configurable: true, value: 100 },
      });
      act(() => told.get(text)?.());
    };
    heights(1000);
    expect(text).toHaveClass("is-tall");
    // The window grew: all of the log is in sight.
    heights(100);
    expect(text).not.toHaveClass("is-tall");
  });

  test("does not give way to a new attempt while its reader is elsewhere in it", async () => {
    node.log = (request) => holding([`of attempt ${request.attempt}\n`])(request);
    await open();
    const text = await box();
    sized(text, 900);
    scrollTo(text, 0);
    running({ attempt: 2 });
    await wait(2000);
    await waitFor(() => expect(sentences()).toContain("Attempt 2 is newer"));
    const choice = () => within(region()).getByRole("combobox", { name: "Attempt" });
    expect(choice()).toHaveValue("1");
    expect(await box(1)).toBe(text);
    // Judged once, when it started: reading down to the end of the old one does not swap it either.
    scrollTo(text, 900);
    await wait(2000);
    expect(choice()).toHaveValue("1");
    await userEvent.selectOptions(choice(), "2");
    expect(await box(2)).toHaveTextContent("of attempt 2");
    expect(sentences()).not.toContain("is newer");
  });

  test("does not give way to a new attempt while text in it is selected", async () => {
    node.log = (request) => holding([`of attempt ${request.attempt}\n`])(request);
    await open();
    const text = await box();
    document.getSelection()?.selectAllChildren(text.querySelector("pre") as HTMLElement);
    running({ attempt: 2 });
    await wait(2000);
    await waitFor(() => expect(sentences()).toContain("Attempt 2 is newer"));
    expect(await box(1)).toBe(text);
    document.getSelection()?.removeAllRanges();
  });

  test("gives the focus to the choice of attempt when a new one takes over, if the log had it", async () => {
    node.log = (request) => holding([`of attempt ${request.attempt}\n`])(request);
    await open();
    await box();
    const elsewhere = document.activeElement;
    running({ attempt: 2 });
    await wait(2000);
    const second = await box(2);
    expect(document.activeElement).toBe(elsewhere);
    const choice = () => within(region()).getByRole("combobox", { name: "Attempt" });
    // First from the text, then from the choice itself.
    second.focus();
    for (const attempt of [3, 4]) {
      running({ attempt });
      await wait(2000);
      await box(attempt);
      expect(document.activeElement).toBe(choice());
    }
  });

  test.each([
    ["with lines", ["one\n"]],
    ["without any", []],
  ])("keeps the focus at hand when Try again is answered %s", async (how, chunks) => {
    node.fails.getTaskLog = Code.FailedPrecondition;
    node.says = "this server keeps no history";
    await open();
    await waitFor(() => expect(button("Try again")).not.toBeNull());
    node.fails = {};
    node.log = holding(chunks, { ended: true });
    await press("Try again");
    await waitFor(() => expect(button("Try again")).toBeNull());
    const near =
      how === "with lines" ? await box() : within(region()).getByText("This attempt printed nothing.").parentElement;
    expect(document.activeElement).toBe(near);
  });

  test("keeps to the latest attempt that was chosen by hand", async () => {
    node.log = (request) => holding([`of attempt ${request.attempt}\n`])(request);
    running({ attempt: 2 });
    await open();
    await box(2);
    const choice = () => within(region()).getByRole("combobox", { name: "Attempt" });
    await userEvent.selectOptions(choice(), "1");
    await userEvent.selectOptions(choice(), "2");
    running({ attempt: 3 });
    await wait(2000);
    await waitFor(() => expect(within(choice()).getAllByRole("option")).toHaveLength(3));
    expect(choice()).toHaveValue("2");
    expect(sentences()).toContain("Attempt 3 is newer");
  });

  test("tells a screen reader that asks also the lines that arrive with the end", async () => {
    const chunks = ["one\n"];
    let over = false;
    node.log = (request) => holding(chunks, { ended: over })(request);
    await open();
    await box();
    await userEvent.click(within(region()).getByRole("checkbox", { name: "Announce new lines" }));
    chunks.push("last\n");
    over = true;
    await wait(1100);
    await waitFor(() => expect(within(region()).getByTestId("said").textContent).toBe("last\n"));
  });

  test("that looks like a page is shown as the text it is", async () => {
    node.log = holding(['<img src=x onerror="alert(1)"> <b>no</b>\n']);
    await open();
    const text = await box();
    expect(text).toHaveTextContent('<img src=x onerror="alert(1)"> <b>no</b>');
    expect(text.querySelector("img, b")).toBeNull();
  });

  test.each([
    ["with the store's words", "the store did not answer"],
    ["without an answer", undefined],
  ])("that fails %s leaves the top bar live", async (_how, words) => {
    node.fails.getTaskLog = Code.Unavailable;
    node.says = words;
    await open();
    await waitFor(() => expect(sentences()).not.toContain("Waiting for the log."));
    const bar = screen.getByRole("banner");
    expect(bar).toHaveTextContent("Live from server-1");
    expect(bar).not.toHaveTextContent(/cannot answer|not answering/);
  });

  test("is read back a part at a time, to its beginning", async () => {
    changeSettings({ updates: 0 });
    node.log = holding(["one\n", "two\n", "three\n"], { most: 1, ended: true });
    await open();
    const text = await box();
    expect(text).toHaveTextContent("three");
    expect(text).not.toHaveTextContent("two");
    expect(sentences()).not.toContain("The beginning of the log.");
    await userEvent.click(within(region()).getByRole("button", { name: "Show earlier" }));
    await waitFor(() => expect(text).toHaveTextContent("two three"));
    await userEvent.click(within(region()).getByRole("button", { name: "Show earlier" }));
    await waitFor(() => expect(text).toHaveTextContent("one two three"));
    expect(within(region()).queryByRole("button", { name: "Show earlier" })).toBeNull();
    expect(sentences()).toContain("The beginning of the log.");
    expect(asked().slice(1)).toStrictEqual(["getTaskLog 7 double 1 before 2", "getTaskLog 7 double 1 before 1"]);
  });

  test("that has nothing earlier to give stops offering it, and says why one could not be read", async () => {
    changeSettings({ updates: 0 });
    node.log = holding(["one\n", "two\n"], { most: 1 });
    await open();
    await box();
    const earlier = () => within(region()).queryByRole("button", { name: "Show earlier" });
    node.fails.getTaskLog = Code.Unavailable;
    node.says = "the store did not answer";
    await userEvent.click(earlier() as HTMLElement);
    await waitFor(() => expect(sentences()).toContain("Earlier lines could not be read: the store did not answer."));
    node.fails = {};
    node.log = () => ({ text: new Uint8Array() });
    await userEvent.click(earlier() as HTMLElement);
    await waitFor(() => expect(earlier()).toBeNull());
    expect(sentences()).not.toContain("could not be read");
    expect(asked()).toHaveLength(3);
  });

  test("says nothing of new lines to a screen reader unless asked", async () => {
    const chunks = ["one\n"];
    node.log = (request) => holding(chunks)(request);
    await open();
    const text = await box();
    expect(text.closest("[aria-live], [role=log], [role=status]")).toBeNull();
    chunks.push("two\n");
    await wait(1100);
    await waitFor(() => expect(text).toHaveTextContent("two"));
    const said = () => within(region()).getByTestId("said").textContent;
    expect(said()).toBe("");
    await userEvent.click(within(region()).getByRole("checkbox", { name: "Announce new lines" }));
    expect(said()).toBe("");
    chunks.push("three\n");
    await wait(1100);
    await waitFor(() => expect(said()).toBe("three\n"));
    expect(within(region()).getByTestId("said")).toHaveAttribute("role", "status");
  });
});
