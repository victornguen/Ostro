import "@testing-library/jest-dom/vitest";
import type { MessageInitShape } from "@bufbuild/protobuf";
import { Code } from "@connectrpc/connect";
import { QueryClientProvider } from "@tanstack/react-query";
import { RouterProvider } from "@tanstack/react-router";
import { cleanup, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { queryClient } from "../api/client";
import { changeSettings } from "../api/settings";
import type { FlowPageSchema, FlowRowSchema } from "../gen/console_pb";
import { router } from "../router";
import { node, resetNode } from "../test/transport";

vi.mock("@connectrpc/connect-web", () => import("../test/transport"));
vi.mock("../components/FlowGraph", () => ({ FlowGraph: () => null }));

const SENTENCE =
  "The schedule creates no runs while paused. Publishing the flow again does not resume it. " +
  "Times missed during the pause get no run.";
const OLDER = "The leader runs an older build, which cannot pause a schedule.";

type Flow = MessageInitShape<typeof FlowRowSchema>;
const every = { kind: { case: "everyMs" as const, value: 300_000n } };
const due = BigInt(Date.UTC(2030, 0, 1, 3, 25));
const tick: Flow = { id: "tick", active: true, schedule: every, nextDueMs: due, maxActiveRuns: 1 };
const paused: Flow = { ...tick, paused: true, nextDueMs: undefined };
const unscheduled: Flow = { id: "chain", active: true, paused: true, maxActiveRuns: 1 };

const flowPage = (flow: Flow): MessageInitShape<typeof FlowPageSchema> => ({ flow, paused: flow.paused });
function answerFlow(flow: Flow) {
  node.answers.getFlow = flowPage(flow);
}

const { startTransition } = router;

async function show(path: string, heading: string) {
  router.startTransition = startTransition;
  router.history.push(path);
  await router.load();
  render(
    <QueryClientProvider client={queryClient}>
      <RouterProvider router={router} />
    </QueryClientProvider>,
  );
  await screen.findByRole("heading", { level: 1, name: heading });
}
async function showFlow(flow: Flow) {
  answerFlow(flow);
  await show(`/flows/${flow.id}`, flow.id ?? "");
  await screen.findByRole("button", { name: "Trigger run" });
}

// The head of the page: the top bar says "Paused" too while updates are paused, as they are here.
const head = () => within(screen.getByRole("heading", { level: 1 }).parentElement as HTMLElement);
const main = () => within(screen.getByRole("main"));
const nextDue = () => screen.getByText("Next due", { selector: "dt" }).parentElement;
const reads = () => node.calls.filter((call) => call.startsWith("getFlow")).length;
const button = (name: string) => head().getByRole("button", { name });
// What is read out of a press and not shown.
const said = () => document.querySelector(".schedule-note [role=status]");
// An answer that nobody pressed for, as a poll brings.
async function polled(flow: Flow) {
  answerFlow(flow);
  await queryClient.refetchQueries();
}

beforeEach(() => {
  localStorage.clear();
  vi.stubGlobal("scrollTo", () => {});
  // The overview's clock measures itself, which jsdom cannot.
  vi.stubGlobal(
    "ResizeObserver",
    class {
      observe() {}
      disconnect() {}
    },
  );
  resetNode();
  queryClient.setDefaultOptions({ queries: { ...queryClient.getDefaultOptions().queries, staleTime: Infinity } });
  // Nothing is asked on an interval: what the page shows after a press is the press's own doing.
  changeSettings({ updates: 0, times: "utc", motion: "full" });
});
afterEach(() => {
  cleanup();
  queryClient.clear();
});

test("a flow with a schedule that runs offers to pause it, and says nothing of a pause", async () => {
  await showFlow(tick);
  expect(button("Pause schedule")).toBeInTheDocument();
  expect(head().queryByRole("button", { name: "Resume schedule" })).not.toBeInTheDocument();
  expect(head().queryByText("Paused")).not.toBeInTheDocument();
  expect(head().getByText("Active")).toBeInTheDocument();
  expect(main().queryByText(SENTENCE)).not.toBeInTheDocument();
  expect(nextDue()).toHaveTextContent("03:25:00");
});

test("a paused flow's page has the mark, the sentence, the way back, and paused for the next time", async () => {
  await showFlow(paused);
  expect(button("Resume schedule")).toBeInTheDocument();
  expect(head().getByText("Paused")).toHaveClass("is-wait");
  expect(head().queryByText("Active")).not.toBeInTheDocument();
  expect(main().getByText(SENTENCE)).toBeInTheDocument();
  expect(nextDue()).toHaveTextContent(/^Next duepaused$/);
});

test("a flow that is not active and paused is marked as both", async () => {
  await showFlow({ ...paused, active: false });
  expect(head().getByText("Not active")).toBeInTheDocument();
  expect(head().getByText("Paused")).toBeInTheDocument();
});

test("a flow without a schedule has neither the button nor the mark, whatever it is told", async () => {
  await showFlow(unscheduled);
  expect(head().queryByRole("button", { name: /schedule/ })).not.toBeInTheDocument();
  expect(head().queryByText("Paused")).not.toBeInTheDocument();
  expect(main().queryByText(SENTENCE)).not.toBeInTheDocument();
  expect(nextDue()).toHaveTextContent(/^Next duenone$/);
});

test.each([
  ["Pause schedule", "Pausing", tick, paused, true, "Resume schedule"],
  ["Resume schedule", "Resuming", paused, tick, false, "Pause schedule"],
] as const)("%s says %s while it is out, takes one press, and shows the answer", async (...row) => {
  const [name, busy, before, after, asked, then] = row;
  await showFlow(before);
  node.delay = 100;
  answerFlow(after);
  await userEvent.click(button(name));
  const out = button(busy);
  expect(out).toHaveAttribute("aria-disabled", "true");
  expect(out).toHaveFocus();
  await userEvent.click(out);
  await waitFor(() => expect(button(then)).not.toHaveAttribute("aria-disabled", "true"));
  // The same button, so the focus is not lost.
  expect(button(then)).toBe(out);
  expect(node.calls.filter((call) => call.startsWith("setPaused"))).toEqual([`setPaused tick ${asked}`]);
  expect(reads()).toBe(2);
  expect(head().queryByText("Paused") !== null).toBe(asked);
});

test("an answer from before the change is asked for once more, and the button waits for it", async () => {
  await showFlow(tick);
  await userEvent.click(button("Pause schedule"));
  await waitFor(() => expect(reads()).toBe(2));
  // The node has not read the change yet: the page neither says it has nor offers it again.
  expect(button("Pausing")).toBeInTheDocument();
  expect(head().queryByText("Paused")).not.toBeInTheDocument();
  answerFlow(paused);
  await waitFor(() => expect(button("Resume schedule")).toBeInTheDocument(), { timeout: 3_000 });
  expect(head().getByText("Paused")).toBeInTheDocument();
  expect(reads()).toBe(3);
});

test("a node that stays behind is asked twice and no more, and the page shows what it says", async () => {
  await showFlow(tick);
  await userEvent.click(button("Pause schedule"));
  await waitFor(() => expect(button("Pause schedule")).toBeInTheDocument(), { timeout: 3_000 });
  expect(button("Pause schedule")).not.toHaveAttribute("aria-disabled", "true");
  expect(head().queryByText("Paused")).not.toBeInTheDocument();
  expect(reads()).toBe(3);
  // Nothing is said to be paused before the page shows it, which a later answer may.
  expect(said()).toHaveTextContent(/^$/);
  await polled(paused);
  await waitFor(() => expect(said()).toHaveTextContent(/^Schedule paused$/));
});

test.each([
  ["Pause schedule", tick, paused, "Pausing", "Schedule paused"],
  ["Resume schedule", paused, tick, "Resuming", "Schedule resumed"],
] as const)("%s is read out while it is out and once the page shows it", async (name, before, after, busy, done) => {
  await showFlow(before);
  // There, and empty, before it has anything to say.
  const region = said();
  expect(region).toHaveTextContent(/^$/);
  node.delay = 100;
  answerFlow(after);
  await userEvent.click(button(name));
  expect(said()).toHaveTextContent(new RegExp(`^${busy}$`));
  await waitFor(() => expect(said()).toHaveTextContent(new RegExp(`^${done}$`)));
  expect(said()).toBe(region);
});

test("a change that nobody here pressed for is not read out, also after a press of one's own", async () => {
  await showFlow(paused);
  expect(said()).toHaveTextContent(/^$/);
  await polled(tick);
  await waitFor(() => expect(button("Pause schedule")).toBeInTheDocument());
  expect(said()).toHaveTextContent(/^$/);
  answerFlow(paused);
  await userEvent.click(button("Pause schedule"));
  await waitFor(() => expect(said()).toHaveTextContent(/^Schedule paused$/));
  await polled(tick);
  await waitFor(() => expect(said()).toHaveTextContent(/^$/));
  await polled(paused);
  await waitFor(() => expect(button("Resume schedule")).toBeInTheDocument());
  expect(said()).toHaveTextContent(/^$/);
});

test("a refusal does not wait for the page to be read again, which it asks for", async () => {
  await showFlow(tick);
  node.fails.setPaused = Code.FailedPrecondition;
  node.says = "the feature schedule-pause is not enabled on this cluster";
  node.delay = 100;
  await userEvent.click(button("Pause schedule"));
  await waitFor(() => expect(node.calls.at(-1)).toBe("setPaused tick true"));
  // The read that follows the refusal does not come back for a long while.
  node.delay = 5_000;
  await waitFor(() => expect(main().getByRole("alert")).toHaveTextContent(node.says ?? ""));
  expect(button("Pause schedule")).not.toHaveAttribute("aria-disabled", "true");
  await waitFor(() => expect(reads()).toBe(2));
});

test("a refusal goes once the page shows that the change was made, and does not come back", async () => {
  await showFlow(tick);
  node.fails.setPaused = Code.Unavailable;
  node.says = "the leader at x did not answer; the change may or may not have been made";
  answerFlow(paused);
  await userEvent.click(button("Pause schedule"));
  await waitFor(() => expect(button("Resume schedule")).toBeInTheDocument());
  await waitFor(() => expect(main().getByRole("alert")).toBeEmptyDOMElement());
  expect(said()).toHaveTextContent(/^Schedule paused$/);
  await polled(tick);
  await waitFor(() => expect(button("Pause schedule")).toBeInTheDocument());
  expect(main().getByRole("alert")).toBeEmptyDOMElement();
  expect(said()).toHaveTextContent(/^$/);
});

// The page draws the flow's row, so that is where the change is looked for.
test("a press is done once the flow's row says so", async () => {
  await showFlow(tick);
  node.answers.getFlow = { flow: paused };
  await userEvent.click(button("Pause schedule"));
  await waitFor(() => expect(button("Resume schedule")).not.toHaveAttribute("aria-disabled", "true"));
  expect(reads()).toBe(2);
});

test("a list opened while a press is out shows the change once it is made", async () => {
  await showFlow(tick);
  node.answers.getOverview = { flows: [tick] };
  node.delay = 300;
  await userEvent.click(button("Pause schedule"));
  await waitFor(() => expect(node.calls.at(-1)).toBe("setPaused tick true"));
  node.delay = 0;
  await userEvent.click(within(screen.getByRole("banner")).getByRole("link", { name: "Flows" }));
  const row = within((await screen.findByRole("link", { name: "tick" })).closest("tr") as HTMLElement);
  expect(row.getByText("Active")).toBeInTheDocument();
  // Nothing asks for the list by itself while updates are paused.
  node.answers.getOverview = { flows: [paused] };
  await waitFor(() => expect(row.getByText("Paused")).toBeInTheDocument(), { timeout: 3_000 });
});

test.each([
  ["the feature off", Code.FailedPrecondition, "the feature schedule-pause is not enabled on this cluster", []],
  ["an unknown flow", Code.NotFound, "no flow of this name was ever published", []],
  ["no leader", Code.Unavailable, "no leader is known now, and nothing was changed", ["Pausing again is safe."]],
])("of %s the page says the server's words in place", async (_case, code, words, more) => {
  await showFlow(tick);
  node.fails.setPaused = code;
  node.says = words;
  await userEvent.click(button("Pause schedule"));
  const alert = await waitFor(() => {
    const found = main().getByRole("alert");
    expect(found).toHaveTextContent(words);
    return found;
  });
  expect(alert.textContent).toBe([words, ...more].join(""));
  expect(button("Pause schedule")).not.toHaveAttribute("aria-disabled", "true");
});

test("of an older leader, which gives no words, the page has its own", async () => {
  await showFlow(tick);
  node.fails.setPaused = Code.Unimplemented;
  node.says = "";
  await userEvent.click(button("Pause schedule"));
  await waitFor(() => expect(main().getByRole("alert")).toHaveTextContent(OLDER));
  expect(main().getByRole("alert").textContent).toBe(OLDER);
});

test("a press whose answer never came says that another is safe", async () => {
  await showFlow(paused);
  node.fails.setPaused = Code.Unavailable;
  await userEvent.click(button("Resume schedule"));
  await waitFor(() =>
    expect(main().getByRole("alert")).toHaveTextContent("No answer from the server. Resuming again is safe."),
  );
});

test("in the list of flows a paused one is marked in its row, with paused for the next time", async () => {
  node.answers.getOverview = { flows: [paused, unscheduled] };
  await show("/flows", "Flows");
  const rowOf = async (name: string) =>
    within((await screen.findByRole("link", { name })).closest("tr") as HTMLElement);
  const marked = await rowOf("tick");
  expect(marked.getByText("Paused")).toHaveClass("is-wait");
  expect(marked.getByText("paused")).toBeInTheDocument();
  const plain = await rowOf("chain");
  expect(plain.queryByText("Paused")).not.toBeInTheDocument();
  expect(plain.queryByText("paused")).not.toBeInTheDocument();
});

test("on the overview the line of what is due by schedule names the paused flows", async () => {
  node.answers.getOverview = { flows: [paused, unscheduled] };
  await show("/", "Overview");
  const lane = await screen.findByRole("img", { name: /^Due by schedule:/ });
  expect(lane).toHaveAccessibleName("Due by schedule: nothing in the time shown. Paused: tick.");
  expect(within(lane).getByText("Paused")).toHaveClass("is-wait");
  expect(within(lane).getByText("tick")).toBeInTheDocument();
  expect(main().getByText(/No flow is due by schedule: tick is paused\./)).toBeInTheDocument();
});

// As Trigger does: nothing is changed from an answer that is old.
test("on a page that could not be refreshed the button waits", async () => {
  await showFlow(tick);
  node.fails.getFlow = Code.Unavailable;
  await queryClient.refetchQueries();
  await waitFor(() => expect(button("Pause schedule")).toHaveAttribute("aria-disabled", "true"));
  await userEvent.click(button("Pause schedule"));
  expect(node.calls.filter((call) => call.startsWith("setPaused"))).toEqual([]);
});
