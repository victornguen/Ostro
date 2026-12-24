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
    ...(await import("../api/settings")),
    ...(await import("../router")),
    // The fake node the client talks to: a reset does not renew a mocked module, so ask for it as the client does.
    ...((await import("@connectrpc/connect-web")) as unknown as typeof import("../test/transport")),
  };
}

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
  await screen.findByRole("banner");
}

const areas = () => within(screen.getByRole("navigation", { name: "Areas" }));
const current = () =>
  areas()
    .getAllByRole("link")
    .filter((link) => link.getAttribute("aria-current") === "page")
    .map((link) => link.textContent);

test.each([
  ["/", "Overview", "Overview"],
  ["/flows", "Flows", "Flows"],
  ["/flows/chain", "chain", "Flows"],
  ["/runs", "Runs", "Runs"],
  ["/runs/4294967297", "Run 4294967297", "Runs"],
  ["/pools", "Pools", "Pools"],
  ["/limits", "Limits", "Limits"],
])("%s has its heading, its title and its area", async (path, heading, area) => {
  await open(path);
  expect(await screen.findByRole("heading", { level: 1, name: heading })).toBeVisible();
  expect(document.title).toBe(`${heading} - ${PROJECT}`);
  expect(current()).toStrictEqual([area]);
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

test("the bar asks nothing of its own: it says what the screens' calls told", async () => {
  vi.useFakeTimers({ shouldAdvanceTime: true });
  // The one page that asks nothing: every other runs a polled query.
  await open("/nowhere");
  await pass(3000);
  expect(app.node.calls).toStrictEqual([]);
  expect(banner()).toHaveTextContent("Connecting");
  expect(banner()).toHaveTextContent(PROJECT);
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
  app.node.fails = { getRun: Code.NotFound };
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
  for (const name of ["Theme", "Animation", "Updates", "Times"]) {
    expect(screen.getByRole("group", { name })).toBeInTheDocument();
  }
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
});
