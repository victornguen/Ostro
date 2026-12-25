import "@testing-library/jest-dom/vitest";
import type { MessageInitShape } from "@bufbuild/protobuf";
import { Code } from "@connectrpc/connect";
import { QueryClientProvider } from "@tanstack/react-query";
import { RouterProvider } from "@tanstack/react-router";
import { act, cleanup, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { queryClient, recentRunsQuery } from "../api/client";
import { changeSettings } from "../api/settings";
import { type RunRowSchema, RunState } from "../gen/console_pb";
import { router } from "../router";
import { node, resetNode } from "../test/transport";

vi.mock("@connectrpc/connect-web", () => import("../test/transport"));

const at = (hour: number, minute: number, second = 0) => BigInt(Date.UTC(2026, 11, 24, hour, minute, second));
const NOW = at(3, 12, 30);
type Row = MessageInitShape<typeof RunRowSchema>;

// Runs that ended a minute apart and took so many seconds; without a number, one that never started.
function ran(run: number, seconds?: number, state = RunState.SUCCEEDED): Row {
  const endedMs = at(1, run);
  const startedMs = seconds === undefined ? undefined : endedMs - BigInt(seconds * 1000);
  return { run: String(run), flow: "chain", key: `k${run}`, state, startedMs, endedMs };
}

// As a server lists them: the latest end first.
function giveRecent(...runs: Row[]) {
  node.answers.getRecentRuns = { history: { node: "server-1", timeMs: NOW, nowMs: NOW }, runs };
}
// The same, of a history that lost what lay before a time.
function giveGapped(...runs: Row[]) {
  const history = { node: "server-1", timeMs: NOW, nowMs: NOW, gaps: [{ toMs: at(1, 0) }] };
  node.answers.getRecentRuns = { history, runs };
}
const GAP = /Runs that ended or were under way before .*01:00:00 may be missing: the journal no longer had them\./;

// The router's own: the one it gets when it is mounted cannot finish a load after it is gone.
const { startTransition } = router;

async function show(path = "/flows/chain") {
  router.startTransition = startTransition;
  router.history.push(path);
  await router.load();
  render(
    <QueryClientProvider client={queryClient}>
      <RouterProvider router={router} />
    </QueryClientProvider>,
  );
  if (path.startsWith("/flows/")) await screen.findByRole("region", { name: "Flow" });
}

const strip = () => screen.getByRole("region", { name: "Last runs" });
const marks = () => within(within(strip()).getByRole("list")).getAllByRole("link");
const shown = () => waitFor(() => expect(marks().length).toBeGreaterThan(0));
const heights = () => marks().map((mark) => mark.querySelector<HTMLElement>(".strip-bar")?.style.height);
const stops = () => marks().map((mark) => mark.tabIndex);
// Once history has had its say, be it an answer or an error.
const historySaid = () =>
  waitFor(() => expect(queryClient.getQueryState(recentRunsQuery("chain", 50).queryKey)?.status).not.toBe("pending"));

beforeEach(() => {
  localStorage.clear();
  vi.stubGlobal("scrollTo", () => {});
  // The Overview, which some begin at, measures its clock.
  vi.stubGlobal(
    "ResizeObserver",
    class {
      observe() {}
      disconnect() {}
    },
  );
  resetNode();
  node.answers.getFlow = { flow: { id: "chain", active: true, version: "f4017147ad3d5c0b" } };
  changeSettings({ updates: 0, times: "utc", motion: "full" });
});
afterEach(() => {
  cleanup();
  queryClient.clear();
  vi.unstubAllGlobals();
});

test("a mark to a run, the oldest at the left, named by its key, state and time, and leading to it", async () => {
  giveRecent(ran(3, undefined, RunState.CANCELLED), ran(2, 151, RunState.FAILED), ran(1, 3));
  await show();
  await shown();
  const names = ["k1, Succeeded, took 3.0 s", "k2, Failed, took 2 min 31 s", "k3, Cancelled, never started"];
  expect(marks().map((mark) => mark.getAttribute("aria-label"))).toStrictEqual(names);
  expect(marks().map((mark) => mark.title)).toStrictEqual(names);
  expect(marks().map((mark) => mark.getAttribute("href"))).toStrictEqual(["/runs/1", "/runs/2", "/runs/3"]);
  // Shape and tone together: the state's mark stands with its bar.
  expect(marks().map((mark) => mark.querySelector(".state")?.className)).toStrictEqual([
    "state is-done",
    "state is-fail",
    "state is-off",
  ]);
  expect(marks().map((mark) => mark.querySelector(".strip-bar")?.className)).toStrictEqual([
    "strip-bar bar-done",
    "strip-bar bar-fail",
    "strip-bar bar-end",
  ]);
  expect(strip()).toHaveTextContent("Of the last 3: 1 succeeded, 1 failed, 1 cancelled. Half took 1 min 17 s or less.");
  expect(strip()).toHaveTextContent(/Ended runs are from history, as of .*03:12:30\./);
  expect(node.calls).toContain("getRecentRuns chain 50");
});

test.each<[string, Row[], string[]]>([
  ["one run is as high as a bar gets", [ran(1, 7)], ["40px"]],
  ["equal runs are equally high", [ran(2, 90), ran(1, 90)], ["40px", "40px"]],
  ["the bar is as long as the run, 4px at the least", [ran(3, 100), ran(2, 50), ran(1, 1)], ["4px", "20px", "40px"]],
  ["a run that never started has the least", [ran(2), ran(1, 5)], ["40px", "4px"]],
  ["runs that took no time have the least", [ran(2, 0), ran(1, 0)], ["4px", "4px"]],
])("%s", async (_name, runs, expected) => {
  giveRecent(...runs);
  await show();
  await shown();
  expect(heights()).toStrictEqual(expected);
});

test("the strip is one stop for the keyboard, the latest at first, and the arrows, Home and End move in it", async () => {
  giveRecent(ran(3, 1), ran(2, 1), ran(1, 1));
  await show();
  await shown();
  expect(stops()).toStrictEqual([-1, -1, 0]);
  act(() => marks()[2].focus());
  const press = async (key: string, expected: number) => {
    await userEvent.keyboard(`{${key}}`);
    expect(marks()[expected]).toHaveFocus();
    expect(stops()).toStrictEqual([0, 1, 2].map((each) => (each === expected ? 0 : -1)));
  };
  await press("ArrowLeft", 1);
  await press("ArrowLeft", 0);
  await press("ArrowLeft", 0);
  await press("End", 2);
  await press("ArrowRight", 2);
  await press("Home", 0);
  await press("ArrowRight", 1);
  await userEvent.tab();
  expect(within(strip()).getByRole("list")).not.toContainElement(document.activeElement as HTMLElement);
  await userEvent.tab({ shift: true });
  expect(marks()[1]).toHaveFocus();
});

test("the stop goes back to the latest when its run has left the strip", async () => {
  giveRecent(ran(2, 1), ran(1, 1));
  await show();
  await shown();
  act(() => marks()[0].focus());
  expect(stops()).toStrictEqual([0, -1]);
  giveRecent(ran(3, 1), ran(2, 1));
  await act(() => queryClient.refetchQueries({ queryKey: ["history"] }));
  await waitFor(() => expect(marks()[0]).toHaveAccessibleName(/^k2,/));
  expect(stops()).toStrictEqual([-1, 0]);
});

test("a node that keeps no history has the page without a strip and without words of it", async () => {
  await show();
  await historySaid();
  expect(screen.queryByRole("region", { name: "Last runs" })).toBeNull();
  expect(screen.getByRole("main")).not.toHaveTextContent(/history|Of the last|last runs/i);
});

test("while history has not answered nothing is said of it", async () => {
  node.delay = 50;
  giveRecent();
  await show();
  expect(screen.queryByRole("region", { name: "Last runs" })).toBeNull();
  expect(screen.getByRole("main")).not.toHaveTextContent("No run of this flow has ended");
  await screen.findByText("No run of this flow has ended, as far as history goes.");
});

test("with history and no run that ended, the strip says so", async () => {
  giveRecent();
  await show();
  expect(await screen.findByText("No run of this flow has ended, as far as history goes.")).toBeVisible();
  expect(within(strip()).queryByRole("list")).toBeNull();
  expect(strip()).not.toHaveTextContent("Of the last");
});

const SILENT = "History does not answer, so the last runs are not shown.";

test("history that does not answer is said to, also while it is asked again", async () => {
  node.fails = { getRecentRuns: Code.Unavailable };
  node.says = "history did not answer";
  await show();
  expect(await screen.findByText(SILENT)).toBeVisible();
  node.delay = 60_000;
  act(() => void queryClient.refetchQueries({ queryKey: ["history"] }));
  await act(() => new Promise((resolve) => setTimeout(resolve, 20)));
  expect(screen.getByText(SILENT)).toBeVisible();
  // The top bar says nothing of history.
  expect(screen.getByRole("banner")).not.toHaveTextContent("answering");
});

test("a call that no server answered is not told as history's silence", async () => {
  node.fails = { getRecentRuns: Code.Unavailable };
  await show();
  const words = "The call for ended runs got no answer, so the last runs are not shown.";
  expect(await screen.findByText(words)).toBeVisible();
});

test("marks that history gave stay when it stops answering, dated, and keep the focus", async () => {
  giveRecent(ran(2, 3), ran(1, 3));
  await show();
  await shown();
  act(() => marks()[0].focus());
  node.fails = { getRecentRuns: Code.Unavailable };
  node.says = "history did not answer";
  await act(() => queryClient.refetchQueries({ queryKey: ["history"] }));
  await waitFor(() => expect(strip()).toHaveTextContent(/History does not answer\. Its runs are as of .*03:12:30\./));
  expect(marks()).toHaveLength(2);
  expect(marks()[0]).toHaveFocus();
  expect(strip()).not.toHaveTextContent("Ended runs are from history");
  expect(strip()).toHaveTextContent("Of the last 2: 2 succeeded.");
  node.says = undefined;
  await act(() => queryClient.refetchQueries({ queryKey: ["history"] }));
  await waitFor(() =>
    expect(strip()).toHaveTextContent(/The call for ended runs got no answer\. The ended runs are as of .*03:12:30\./),
  );
});

test("the strip has a heading, which names it and its marks", async () => {
  giveRecent(ran(1, 3));
  await show();
  await shown();
  const heading = screen.getByRole("heading", { level: 2, name: "Last runs" });
  expect(strip()).toHaveAttribute("aria-labelledby", heading.id);
  expect(within(strip()).getByRole("list", { name: "Last runs" })).toBeVisible();
});

test.each<[string, Row[]]>([
  ["under the strip", [ran(1, 3)]],
  ["under a strip of no runs", []],
])("where history has gaps they are said %s, below history's time", async (_name, runs) => {
  giveGapped(...runs);
  await show();
  await waitFor(() => expect(strip()).toHaveTextContent(GAP));
  const notes = [...strip().querySelectorAll(".note")].map((note) => note.textContent);
  expect(notes).toStrictEqual([expect.stringMatching(/^Ended runs are from history, /), expect.stringMatching(GAP)]);
});

// What holds the section's height, whatever it says: the frame, the marks' room, the words and the lines below.
const room = () =>
  [...strip().querySelectorAll(".sheet.strip, .strip-scroll, .strip-words, .note")].map((part) => part.className);

test("once a page of the session has heard from history, the strip's place is kept until it answers", async () => {
  giveGapped(ran(1, 3));
  node.answers.getOverview = {};
  await show("/");
  await waitFor(() => expect(node.calls).toContain("getRecentRuns  0"));
  await act(() => new Promise((resolve) => setTimeout(resolve, 20)));
  node.delay = 500;
  act(() => void router.navigate({ to: "/flows/$flow", params: { flow: "chain" } }));
  await waitFor(() => expect(strip()).toHaveTextContent("Waiting for history."), { timeout: 3000 });
  expect(screen.getByRole("heading", { level: 2, name: "Last runs" })).toBeVisible();
  expect(within(strip()).queryByRole("list")).toBeNull();
  const waiting = room();
  // What the gaps will take is kept unseen: nothing is said before this page's own answer.
  expect([...strip().querySelectorAll(".note.invisible")].at(-1)?.textContent).toMatch(GAP);
  node.delay = 0;
  await waitFor(() => expect(marks()).toHaveLength(1), { timeout: 3000 });
  expect(room()).toStrictEqual(waiting.map((name) => name.replace(" invisible", "")));
  expect(waiting).toStrictEqual(["sheet strip", "strip-scroll", "strip-words", "note invisible", "note invisible"]);
});

test("a node that keeps no history gets no place for the strip, whatever was heard before", async () => {
  giveRecent(ran(1, 3));
  await show();
  await shown();
  node.answers.getRecentRuns = undefined;
  await act(() => queryClient.refetchQueries({ queryKey: ["history"] }));
  await waitFor(() => expect(screen.queryByRole("region", { name: "Last runs" })).toBeNull());
  expect(screen.queryByRole("heading", { name: "Last runs" })).toBeNull();
});
