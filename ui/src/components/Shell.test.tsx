import "@testing-library/jest-dom/vitest";
import { QueryClientProvider } from "@tanstack/react-query";
import { RouterProvider } from "@tanstack/react-router";
import { act, cleanup, render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { queryClient } from "../api/client";
import { changeSettings, settings } from "../api/settings";
import { router } from "../router";
import { node } from "../test/transport";

vi.mock("@connectrpc/connect-web", () => import("../test/transport"));

beforeEach(() => {
  localStorage.clear();
  node.down = false;
  node.epoch = 2n;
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
});
afterEach(() => {
  cleanup();
  queryClient.clear();
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

async function open(path = "/") {
  render(
    <QueryClientProvider client={queryClient}>
      <RouterProvider router={router} />
    </QueryClientProvider>,
  );
  await screen.findByRole("banner");
  // Only now: `navigate` waits for a view to be mounted.
  await act(() => router.navigate({ to: path }));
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
  expect(document.title).toBe(`${heading} - Ostro`);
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

test("the bar names the leader and the answering node, then how old the data is", async () => {
  vi.useFakeTimers({ shouldAdvanceTime: true });
  await open();
  const bar = screen.getByRole("banner");
  await vi.waitFor(() => expect(bar).toHaveTextContent("Live from server-1"));
  expect(bar).toHaveTextContent("Leader server-3, epoch 2");

  node.down = true;
  await act(() => vi.advanceTimersByTimeAsync(5000));
  expect(bar).toHaveTextContent(/\d s old, server-1 is not answering/);
  expect(bar).not.toHaveTextContent("Live from");
  expect(within(bar).getByRole("status")).toHaveTextContent("server-1 is not answering");
});

test("paused data is not called live", async () => {
  changeSettings({ updates: 0 });
  await open();
  const bar = screen.getByRole("banner");
  await vi.waitFor(() => expect(bar).toHaveTextContent("Paused, 0 s old"));
  expect(bar).not.toHaveTextContent("Live from");
});

test("says when nobody leads", async () => {
  node.epoch = undefined;
  await open();
  await vi.waitFor(() => expect(screen.getByRole("banner")).toHaveTextContent("No leader"));
  expect(screen.getByRole("banner")).not.toHaveTextContent("epoch");
});

test("says so when nothing has answered at all", async () => {
  node.down = true;
  await open();
  const bar = screen.getByRole("banner");
  await vi.waitFor(() => expect(bar).toHaveTextContent("Not answering"));
  expect(bar).not.toHaveTextContent("Leader");
  expect(bar).not.toHaveTextContent("Live");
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
  expect(settings().theme).toBe("dark");
  expect(document.documentElement.dataset.theme).toBe("dark");

  screen.getByRole("button", { name: "Settings" }).focus();
  await user.keyboard("{Enter}");
  await act(async () => screen.getByRole("menuitemradio", { name: "Paused" }).focus());
  await user.keyboard("{Enter}");
  expect(settings().updates).toBe(0);
});
