// A task's sheet, over a flow's page and over a run's.
import "@testing-library/jest-dom/vitest";
import type { MessageInitShape } from "@bufbuild/protobuf";
import { Code } from "@connectrpc/connect";
import { QueryClientProvider } from "@tanstack/react-query";
import { RouterProvider } from "@tanstack/react-router";
import { cleanup, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { queryClient } from "../api/client";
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
    expect(parts()).toStrictEqual(["Given", "Returned", "Code", "Declared settings"]);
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
