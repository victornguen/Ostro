import { Code } from "@connectrpc/connect";
import "@testing-library/jest-dom/vitest";
import { QueryClientProvider, QueryObserver, type QueryObserverOptions } from "@tanstack/react-query";
import { RouterProvider } from "@tanstack/react-router";
import { act, cleanup, render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { PROJECT } from "../api/project";

vi.mock("@connectrpc/connect-web", () => import("../test/transport"));

// What has been heard from the servers lives as long as the page, so each test gets a page of its own.
async function load() {
  vi.resetModules();
  return {
    ...(await import("../api/client")),
    ...(await import("../api/clock")),
    ...(await import("../api/settings")),
    ...(await import("../router")),
    // The fake node the client talks to: a reset does not renew a mocked module, so ask for it as the client does.
    ...((await import("@connectrpc/connect-web")) as unknown as typeof import("../test/transport")),
  };
}

// Each test imports the whole app again, and a starved machine has taken more than the usual 10 s for that.
vi.setConfig({ hookTimeout: 30_000 });

let app: Awaited<ReturnType<typeof load>>;
const stops: (() => void)[] = [];

beforeEach(async () => {
  localStorage.clear();
  // jsdom has no layout, which the menu's positioning asks about, and no scrolling.
  vi.stubGlobal(
    "ResizeObserver",
    class {
      observe() {}
      unobserve() {}
      disconnect() {}
    },
  );
  vi.stubGlobal("scrollTo", () => {});
  app = await load();
  app.resetNode();
});
afterEach(() => {
  cleanup();
  for (const stop of stops.splice(0)) stop();
  app.queryClient.clear();
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

// The shell asks nothing itself: the screens do. This stands in for one that shows the overview.
function showOverview() {
  const query = app.overviewQuery() as unknown as QueryObserverOptions<unknown, Error>;
  stops.push(new QueryObserver(app.queryClient, query).subscribe(() => {}));
}

const banner = () => screen.getByRole("banner");
const status = () => within(banner()).getByRole("status");
const pass = (milliseconds: number) => act(() => vi.advanceTimersByTimeAsync(milliseconds));

async function open(path = "/") {
  // Before the page is mounted, so that a screen on the way does not ask for its data.
  app.router.history.push(path);
  render(
    <QueryClientProvider client={app.queryClient}>
      <RouterProvider router={app.router} />
    </QueryClientProvider>,
  );
  // It has the areas once it is known who is there.
  await screen.findByRole("navigation", { name: "Areas" });
}

const areas = () => within(screen.getByRole("navigation", { name: "Areas" }));
const current = () =>
  areas()
    .getAllByRole("link")
    .filter((link) => link.getAttribute("aria-current") === "page")
    .map((link) => link.textContent);

test.each([
  // The overview's tab tells how many runs are unfinished, once it has an answer.
  ["/", "Overview", "Overview", "No run is unfinished"],
  ["/flows", "Flows", "Flows", "Flows"],
  ["/flows/chain", "chain", "Flows", "chain"],
  ["/runs", "Runs", "Runs", "Runs"],
  ["/runs/4294967297", "Run 4294967297", "Runs", "Run 4294967297"],
  ["/pools", "Pools", "Pools", "Pools"],
  ["/limits", "Limits", "Limits", "Limits"],
])("%s has its heading, its title and its area", async (path, heading, area, title) => {
  await open(path);
  expect(await screen.findByRole("heading", { level: 1, name: heading })).toBeVisible();
  await vi.waitFor(() => expect(document.title).toBe(`${title} - ${PROJECT}`));
  expect(current()).toStrictEqual([area]);
});

test("the leader and the age stand together, so that a narrow bar writes one over the other without the epoch", async () => {
  await open();
  showOverview();
  await vi.waitFor(() => expect(banner()).toHaveTextContent("Live from server-1"));
  const who = banner().querySelector(".who");
  expect(who).toHaveTextContent("Leader server-3, epoch 2Live from server-1");
  expect(who?.querySelector(".leader .epoch")).toHaveTextContent(", epoch 2");
});

test("the areas are in order, and the first thing in the page skips to its content", async () => {
  await open();
  expect(
    areas()
      .getAllByRole("link")
      .map((link) => link.textContent),
  ).toStrictEqual(["Overview", "Flows", "Runs", "Pools", "Limits"]);
  const skip = screen.getByRole("link", { name: "Skip to content" });
  await userEvent.tab();
  expect(skip).toHaveFocus();
  expect(skip).toHaveAttribute("href", "#content");
  expect(screen.getByRole("main")).toHaveAttribute("id", "content");
});

test("an unknown address asks for the overview, so that the bar says what it says everywhere, and leads on", async () => {
  await open("/nowhere");
  await vi.waitFor(() => expect(banner()).toHaveTextContent("Live from server-1"));
  expect(banner()).toHaveTextContent("Leader server-3, epoch 2");
  expect(banner()).toHaveTextContent(PROJECT);
  expect(new Set(app.node.calls)).toStrictEqual(new Set(["getOverview"]));
  const main = within(screen.getByRole("main"));
  expect(main.getByRole("heading", { level: 1, name: "Not found" })).toBeVisible();
  expect(main.getByRole("link", { name: "Overview" })).toHaveAttribute("href", "/");
  expect(main.getByRole("link", { name: "Runs" })).toHaveAttribute("href", "/runs");
});

test("the bar names the leader and the answering node, then how old the data is", async () => {
  vi.useFakeTimers({ shouldAdvanceTime: true });
  await open();
  showOverview();
  await pass(0);
  expect(banner()).toHaveTextContent("Live from server-1");
  expect(banner()).toHaveTextContent("Leader server-3, epoch 2");

  app.node.down = true;
  await pass(5000);
  expect(banner()).toHaveTextContent(/\d s old, server-1 is not answering/);
  expect(banner()).not.toHaveTextContent("Live from");
  expect(status()).toHaveTextContent("server-1 is not answering");
});

test("with no answer yet it says so steadily, also while the next call is out", async () => {
  vi.useFakeTimers({ shouldAdvanceTime: true });
  app.node.down = true;
  app.node.delay = 300;
  await open();
  showOverview();
  await pass(400);
  const asked = app.node.calls.length;
  for (let elapsed = 0; elapsed < 4000; elapsed += 100) {
    await pass(100);
    expect(status().textContent, `after ${elapsed + 100} ms`).toBe("Not answering");
    expect(banner()).not.toHaveTextContent("Connecting");
  }
  expect(app.node.calls.length - asked).toBeGreaterThanOrEqual(3);
  expect(banner()).not.toHaveTextContent("Leader");
  expect(banner()).not.toHaveTextContent("Live");
});

test("a page's answer after the overview failed shows the node as answering", async () => {
  vi.useFakeTimers({ shouldAdvanceTime: true });
  app.node.fails = { getOverview: Code.Unavailable };
  await open();
  showOverview();
  await pass(0);
  expect(status()).toHaveTextContent("Not answering");
  await act(() => app.queryClient.fetchQuery(app.flowQuery("chain")));
  expect(banner()).toHaveTextContent("Live from server-1");
  expect(status()).toBeEmptyDOMElement();
});

test("a refusal before any page shows that the server answers, and claims no leader and no age", async () => {
  // The page of an unknown run asks for the overview too, which here never comes.
  app.node.fails = { getRun: Code.NotFound, getOverview: Code.NotFound };
  await open("/runs/99");
  await vi.waitFor(() => expect(banner()).toHaveTextContent("Answering"));
  expect(banner()).not.toHaveTextContent(/Connecting|Leader|Live|old/);
  app.node.down = true;
  await vi.waitFor(() => expect(status()).toHaveTextContent("Not answering"), { timeout: 3000 });
});

test("paused data is not called live", async () => {
  app.changeSettings({ updates: 0 });
  await open();
  showOverview();
  await vi.waitFor(() => expect(banner()).toHaveTextContent("Paused, 0 s old"));
  expect(banner()).not.toHaveTextContent("Live from");
});

test("a server that says why it cannot answer is quoted, and not called silent", async () => {
  const words = "the journal's database did not answer";
  Object.assign(app.node, { fails: { getOverview: Code.Unavailable }, says: words });
  await open();
  await vi.waitFor(() => expect(status()).toHaveTextContent(`The server cannot answer: ${words}`));
  expect(screen.getByRole("main")).toHaveTextContent(`The server cannot answer: ${words}. The page keeps asking.`);
  Object.assign(app.node, { fails: {} });
  await vi.waitFor(() => expect(banner()).toHaveTextContent("Live from server-1"), { timeout: 3000 });
  Object.assign(app.node, { fails: { getOverview: Code.Unavailable } });
  await vi.waitFor(() => expect(status()).toHaveTextContent(`server-1 cannot answer: ${words}`), { timeout: 3000 });
  expect(banner()).not.toHaveTextContent(/not answering|Live/);
});

test("the bar is not live while a part of the page could not be refreshed, though another call was answered", async () => {
  await open();
  const query = app.runQuery("7") as unknown as QueryObserverOptions<unknown, Error>;
  stops.push(new QueryObserver(app.queryClient, query).subscribe(() => {}));
  await vi.waitFor(() => expect(app.queryClient.getQueryData(app.runQuery("7").queryKey)).toBeDefined());
  expect(banner()).toHaveTextContent("Live from server-1");
  app.node.fails = { getRun: Code.Unavailable };
  await act(() => app.queryClient.refetchQueries({ queryKey: app.runQuery("7").queryKey }));
  await act(() => app.queryClient.refetchQueries({ queryKey: app.overviewQuery().queryKey }));
  expect(banner()).not.toHaveTextContent("Live");
  expect(banner()).toHaveTextContent(/\d s old/);
});

test.each([
  ["was answered before", true],
  ["was never answered", false],
])("the bar gives the reason of the part that fails and says it once, when that part %s", async (_which, before) => {
  const words = "the journal's database did not answer";
  const fail = () => Object.assign(app.node, { fails: { getRun: Code.Unavailable }, says: words });
  if (!before) fail();
  await open();
  const query = app.runQuery("7") as unknown as QueryObserverOptions<unknown, Error>;
  stops.push(new QueryObserver(app.queryClient, query).subscribe(() => {}));
  await vi.waitFor(() => expect(app.node.calls).toContain("getRun 7"));
  await vi.waitFor(() => expect(banner()).toHaveTextContent("server-1"));
  if (before) fail();
  const line = `server-1 cannot answer: ${words}`;
  await vi.waitFor(() => expect(status()).toHaveTextContent(line), { timeout: 3000 });
  const said: string[] = [];
  const observer = new MutationObserver(() => said.push(status().textContent ?? ""));
  observer.observe(status(), { childList: true, characterData: true, subtree: true });
  const asked = app.node.calls.length;
  // Calls of both kinds go out and come back meanwhile.
  await vi.waitFor(() => expect(app.node.calls.length).toBeGreaterThanOrEqual(asked + 4), { timeout: 4000 });
  observer.disconnect();
  expect(said).toStrictEqual([]);
  expect(banner()).toHaveTextContent(line);
});

test("a change that a server could not make, and said why, is no failure of the page", async () => {
  app.changeSettings({ updates: 0 });
  Object.assign(app.node, { fails: { trigger: Code.Unavailable, cancel: Code.Unavailable }, says: "no leader" });
  await open("/nowhere");
  await vi.waitFor(() => expect(app.heard().head).toBeDefined());
  await expect(app.cancel("7")).rejects.toThrow("no leader");
  expect(app.heard().failed).toBe(false);
  await expect(app.trigger({ flow: "chain", key: "k" })).rejects.toThrow("no leader");
  expect(app.heard()).toMatchObject({ failed: false, words: undefined });
  expect(banner()).not.toHaveTextContent("cannot answer");
  // Without a server's words nobody knows that one was reached.
  app.node.says = undefined;
  await expect(app.cancel("7")).rejects.toThrow();
  expect(app.heard().failed).toBe(true);
});

test("a page left behind is not shown again as it was", async () => {
  await open("/runs");
  await screen.findByText(/No run is unfinished/);
  // The next page takes the same answer over, and asks for nothing first.
  app.node.delay = 60_000;
  await userEvent.click(screen.getByRole("link", { name: "Pools" }));
  expect(await screen.findByText("There are no pools.")).toBeVisible();
  await userEvent.click(screen.getByRole("link", { name: "Runs" }));
  await screen.findByText(/No run is unfinished/);
  // A page that shares nothing with it lets it go.
  act(() => app.router.history.push("/runs/7"));
  await screen.findByRole("heading", { level: 1, name: "Run 7" });
  await act(() => new Promise((resolve) => setTimeout(resolve, 20)));
  await userEvent.click(screen.getByRole("link", { name: "Runs" }));
  expect(await screen.findByText("Waiting for the first answer.")).toBeVisible();
  expect(screen.queryByText(/No run is unfinished/)).toBeNull();
});

test("a link to another page gives the focus to its heading; the first page and a filter do not", async () => {
  await open("/runs");
  await screen.findByRole("heading", { level: 1, name: "Runs" });
  expect(document.body).toHaveFocus();
  await userEvent.selectOptions(await screen.findByRole("combobox", { name: "State" }), "Ended");
  expect(screen.getByRole("heading", { level: 1 })).not.toHaveFocus();
  const user = userEvent.setup();
  screen.getByRole("link", { name: "Flows" }).focus();
  await user.keyboard("{Enter}");
  const heading = await screen.findByRole("heading", { level: 1, name: "Flows" });
  await vi.waitFor(() => expect(heading).toHaveFocus());
});

test("says when nobody leads", async () => {
  app.node.epoch = undefined;
  await open();
  showOverview();
  await vi.waitFor(() => expect(banner()).toHaveTextContent("No leader"));
  expect(banner()).not.toHaveTextContent("epoch");
});

test("the settings are chosen from the keyboard", async () => {
  await open();
  const user = userEvent.setup();
  screen.getByRole("button", { name: "Settings" }).focus();
  await user.keyboard("{Enter}");
  for (const name of ["Theme", "Animation", "Updates", "Times", "Shortcut keys"]) {
    expect(screen.getByRole("group", { name })).toBeInTheDocument();
  }
  const keys = screen.getByRole("group", { name: "Shortcut keys" });
  expect(keys).toHaveAccessibleDescription("/ finds a run by its key or number");
  expect(within(keys).getByRole("menuitemradio", { name: "On" })).toBeChecked();
  const dark = screen.getByRole("menuitemradio", { name: "Dark" });
  expect(screen.getByRole("menuitemradio", { name: "System" })).toBeChecked();
  await act(async () => dark.focus());
  await user.keyboard("{Enter}");
  expect(app.settings().theme).toBe("dark");
  expect(document.documentElement.dataset.theme).toBe("dark");

  screen.getByRole("button", { name: "Settings" }).focus();
  await user.keyboard("{Enter}");
  await act(async () => screen.getByRole("menuitemradio", { name: "Paused" }).focus());
  await user.keyboard("{Enter}");
  expect(app.settings().updates).toBe(0);

  screen.getByRole("button", { name: "Settings" }).focus();
  await user.keyboard("{Enter}");
  await act(async () => screen.getByRole("menuitemradio", { name: "Off" }).focus());
  await user.keyboard("{Enter}");
  expect(app.settings().shortcuts).toBe("off");
});
