// Who is there, signing in and out, a session that ends, and what a person may not do.
import "@testing-library/jest-dom/vitest";
import { Code } from "@connectrpc/connect";
import { focusManager, QueryClientProvider } from "@tanstack/react-query";
import { RouterProvider } from "@tanstack/react-router";
import { act, cleanup, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { queryClient, trigger } from "../api/client";
import { PROJECT } from "../api/project";
import { changeSettings } from "../api/settings";
import { RunState, TaskState } from "../gen/console_pb";
import { router } from "../router";
import { node, resetNode } from "../test/transport";

vi.mock("@connectrpc/connect-web", () => import("../test/transport"));
vi.mock("../components/FlowGraph", () => ({ FlowGraph: () => null }));

const ALL = ["read", "read-data", "run", "operate", "publish", "admin"];
const PROVIDER = { way: "provider", path: "/auth/login" };
const TOKEN = { way: "token", path: "/auth/token" };
const nobody = (...ways: object[]) => ({ asked: true, permissions: [], decidedBy: "roles", ways });
const alice = (permissions = ALL, more = {}) => ({
  ...{ asked: true, name: "alice", proven: "token", groups: ["data-eng"], roles: ["operator"], permissions },
  ...{ decidedBy: "roles", ways: [TOKEN], expiresMs: BigInt(Date.now() + 3_600_000), ...more },
});
const secret = `SECRET-${Math.random().toString(36).slice(2)}`;

const flow = { id: "tick", active: true, schedule: { kind: { case: "everyMs" as const, value: 300_000n } } };
const specs = [
  { id: "one", kind: "python", entrypoint: "tick:one", codeHash: "abc", attempts: 1, inputs: [], outputs: [] },
];
const run = { run: "7", flow: "tick", key: "first", state: RunState.RUNNING, createdMs: 1n };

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
// Longer than the second in which a page asks again.
const signInHeading = () => screen.findByRole("heading", { level: 1, name: "Sign in" }, { timeout: 4000 });
async function signInPage() {
  await signInHeading();
  await waitFor(() => expect(screen.queryByText("Waiting for the first answer.")).toBeNull());
}
const where = () => router.state.location.href;
const answer = (status: number, text = "") =>
  new Response(status === 204 ? null : text, { status, headers: { "content-type": "text/plain; charset=utf-8" } });
const sent = vi.fn<(path: string, init: RequestInit) => Promise<Response>>();
const field = () => screen.getByLabelText(/^Token/);
async function giveToken() {
  await userEvent.type(field(), secret);
  await userEvent.click(screen.getByRole("button", { name: "Sign in with a token" }));
}
// What a browser tells a page whose window a person comes back to, also where it was in view all the time.
const comeBack = () => act(() => void window.dispatchEvent(new Event("focus")));
const keys = () =>
  queryClient
    .getQueryCache()
    .getAll()
    .map(({ queryKey }) => queryKey);
const account = () => screen.queryByRole("button", { name: /^Account/ });

beforeEach(() => {
  localStorage.clear();
  vi.stubGlobal("scrollTo", () => {});
  vi.stubGlobal(
    "ResizeObserver",
    class {
      observe() {}
      unobserve() {}
      disconnect() {}
    },
  );
  vi.stubGlobal("fetch", sent);
  sent.mockReset();
  HTMLDialogElement.prototype.showModal = function () {
    this.open = true;
  };
  resetNode();
  node.answers.getFlow = { flow };
  node.answers.getRun = {
    ...{ run, version: "v", tasksKept: true, specs, params: [], edges: [] },
    tasks: [{ id: "one", state: TaskState.RUNNING, attempt: 1, most: 1, agent: "agent-1" }],
  };
  changeSettings({ updates: 1000, times: "utc" });
});
afterEach(() => {
  cleanup();
  queryClient.clear();
  focusManager.setFocused(undefined);
  vi.unstubAllGlobals();
});

describe("a server that lets everybody do everything", () => {
  test.each([
    ["asks nobody", () => {}],
    [
      "is of a build from before the call",
      () => Object.assign(node, { fails: { whoAmI: Code.Unimplemented }, says: "" }),
    ],
  ])("one that %s shows its pages without an account", async (_what, set) => {
    set();
    await show("/flows/tick");
    const button = await screen.findByRole("button", { name: "Trigger run" });
    expect(button).toHaveAttribute("aria-disabled", "false");
    expect(account()).toBeNull();
    expect(screen.queryByText(/needs the permission/)).toBeNull();
    expect(screen.getByRole("banner")).toHaveTextContent("Live from server-1");
    expect(node.asks).toBe(1);
  });

  test("its sign-in page leads on", async () => {
    await show("/signin?next=/flows/tick");
    await screen.findByRole("heading", { level: 1, name: "tick" });
    expect(where()).toBe("/flows/tick");
  });
});

test("a server that is silent about who is there shows the pages, and is asked again", async () => {
  vi.useFakeTimers({ shouldAdvanceTime: true });
  node.fails.whoAmI = Code.Unavailable;
  await show("/flows/tick");
  await screen.findByRole("button", { name: "Trigger run" });
  node.fails = {};
  node.answers.whoAmI = alice();
  // What is not known of the person says nothing of the node, which answers the page.
  expect(screen.getByRole("banner")).toHaveTextContent("Live from server-1");
  await act(() => vi.advanceTimersByTimeAsync(5500));
  expect(await screen.findByRole("button", { name: "Account of alice" })).toBeVisible();
  vi.useRealTimers();
});

describe("before the first answer", () => {
  beforeEach(() => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
  });
  afterEach(() => {
    vi.useRealTimers();
  });
  const pass = (milliseconds: number) => act(() => vi.advanceTimersByTimeAsync(milliseconds));

  test.each(["/flows/tick", "/signin"])("%s says that it waits only once that takes a moment", async (path) => {
    node.answers.whoAmI = alice();
    node.slow = 2000;
    await show(path);
    expect(screen.queryByText(/Waiting/)).toBeNull();
    expect(screen.queryByRole("heading", { level: 1 })).toBeNull();
    await pass(400);
    expect(screen.getByText("Waiting for the first answer.")).toBeVisible();
    expect(screen.queryByRole("navigation", { name: "Areas" })).toBeNull();
    expect(screen.queryByText(/No server has answered/)).toBeNull();
    expect(screen.queryByRole("button", { name: /Sign in/ })).toBeNull();
    expect(node.calls).toEqual([]);
    await pass(2000);
    expect(await screen.findByRole("navigation", { name: "Areas" })).toBeVisible();
  });

  test("the sign-in page waits for as long as the question is out", async () => {
    node.answers.whoAmI = nobody(TOKEN);
    node.slow = 15_000;
    await show("/signin");
    await pass(12_000);
    expect(screen.getByText("Waiting for the first answer.")).toBeVisible();
    expect(screen.queryByText(/No server has answered/)).toBeNull();
    await pass(3500);
    expect(field()).toBeVisible();
  });

  // A server where a service decides asks that service six questions, which may take 18 s.
  test("the pages open after 10 s, and an answer after 19 s still counts", async () => {
    node.answers.whoAmI = alice();
    node.slow = 19_000;
    await show("/flows/tick");
    await pass(8000);
    expect(node.calls).toEqual([]);
    await pass(2500);
    expect(await screen.findByRole("button", { name: "Trigger run" })).toBeVisible();
    expect(account()).toBeNull();
    await pass(9000);
    expect(await screen.findByRole("button", { name: "Account of alice" })).toBeVisible();
    expect(node.asks).toBe(1);
  });
});

test("an older server has answered with its refusal, and is not asked again", async () => {
  vi.useFakeTimers({ shouldAdvanceTime: true });
  Object.assign(node, { fails: { whoAmI: Code.Unimplemented }, says: "" });
  await show("/flows/tick");
  await screen.findByRole("button", { name: "Trigger run" });
  await act(() => vi.advanceTimersByTimeAsync(11_000));
  expect(node.asks).toBe(1);
  vi.useRealTimers();
});

describe("signed out", () => {
  test("every page gives way to the sign-in page, which knows the way back, and none of its calls is made", async () => {
    node.answers.whoAmI = nobody(PROVIDER, TOKEN);
    await show("/runs?flow=tick&state=failed");
    await signInPage();
    expect(document.title).toBe(`Sign in - ${PROJECT}`);
    expect(router.state.location.pathname).toBe("/signin");
    expect(router.state.location.search).toEqual({ next: "/runs?flow=tick&state=failed" });
    expect(node.calls).toEqual([]);
    expect(screen.queryByRole("navigation", { name: "Areas" })).toBeNull();
    expect(screen.queryByText(/session/)).toBeNull();
    const provider = screen.getByRole("link", { name: "Sign in with your account" });
    expect(provider).toHaveAttribute("href", "/auth/login?next=%2Fruns%3Fflow%3Dtick%26state%3Dfailed");
    expect(provider.compareDocumentPosition(field())).toBe(Node.DOCUMENT_POSITION_FOLLOWING);
    // The first thing that this person sees: no page of theirs has gone.
    expect(screen.getByRole("heading", { level: 1 })).not.toHaveFocus();
  });

  test("one way is shown alone, and one that the page does not know is left out", async () => {
    node.answers.whoAmI = nobody({ way: "passkey", path: "/auth/passkey" }, TOKEN);
    await show("/signin");
    await signInPage();
    expect(field()).toHaveAttribute("type", "password");
    expect(screen.queryByRole("link", { name: /Sign in/ })).toBeNull();
    expect(screen.queryByText(/passkey/)).toBeNull();
  });

  test("where there is no way it names the settings that bring one", async () => {
    node.answers.whoAmI = nobody();
    await show("/");
    await signInPage();
    const main = screen.getByRole("main");
    expect(main).toHaveTextContent("This console has no sign-in for a browser. The command line works with a token.");
    expect(main).toHaveTextContent(`${PROJECT.toUpperCase()}_SESSION_KEY_FILE`);
    expect(main).toHaveTextContent(`${PROJECT.toUpperCase()}_CONSOLE_URL`);
  });

  test("an older server that asks who calls cannot sign a person in, and the page says so", async () => {
    Object.assign(node, { fails: { whoAmI: Code.Unauthenticated }, says: "no token" });
    await show("/");
    await signInPage();
    expect(screen.getByRole("main")).toHaveTextContent(
      "This server cannot sign a person in from a browser. It asks who calls, and is older than browser sign-in.",
    );
    expect(node.calls).toEqual([]);
  });

  test("while no server answers the sign-in page says so, and it is taken back", async () => {
    node.fails.whoAmI = Code.Unavailable;
    await show("/signin");
    expect(await screen.findByText(/No server has answered yet/)).toBeVisible();
    node.fails = {};
    node.answers.whoAmI = nobody(TOKEN);
    await waitFor(() => expect(field()).toBeVisible(), { timeout: 15_000 });
  }, 20_000);
});

describe("the token", () => {
  beforeEach(() => {
    node.answers.whoAmI = nobody(TOKEN);
  });

  test("is sent once as JSON, and then the page that was wanted opens", async () => {
    sent.mockImplementation(async () => {
      node.answers.whoAmI = alice();
      return answer(204);
    });
    await show("/flows/tick");
    await signInPage();
    await giveToken();
    await screen.findByRole("heading", { level: 1, name: "tick" });
    expect(where()).toBe("/flows/tick");
    expect(sent).toHaveBeenCalledTimes(1);
    expect(sent.mock.calls[0]).toEqual([
      "/auth/token",
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ token: secret }),
        // Never to another origin, nor on to another address, with what is sent.
        mode: "same-origin",
        redirect: "error",
        signal: expect.any(AbortSignal),
      },
    ]);
  });

  test("is sent once, however often the button is pressed while it is out", async () => {
    let arrive = (_: Response) => {};
    sent.mockImplementation(() => new Promise((resolve) => (arrive = resolve)));
    await show("/signin");
    await signInPage();
    await giveToken();
    const button = screen.getByRole("button", { name: "Signing in" });
    await userEvent.type(field(), "another{Enter}");
    await userEvent.click(button);
    expect(sent).toHaveBeenCalledTimes(1);
    act(() => arrive(answer(401, "no")));
    expect(await screen.findByRole("alert")).toHaveTextContent("no");
    expect(sent).toHaveBeenCalledTimes(1);
  });

  test("its field says where to find one, and not that the only field is required", async () => {
    await show("/signin");
    await signInPage();
    expect(field()).toHaveAccessibleDescription("A token from the server's tokens file. This page does not keep it.");
    expect(field()).toBeRequired();
    expect(screen.queryByText("required")).toBeNull();
  });

  test("a next of another place leads to the first page", async () => {
    sent.mockImplementation(async () => {
      node.answers.whoAmI = alice();
      return answer(204);
    });
    await show("/signin?next=//evil.example/");
    await signInPage();
    await giveToken();
    await screen.findByRole("heading", { level: 1, name: "Overview" });
    expect(where()).toBe("/");
  });

  test.each([400, 401, 413])(
    "a refusal with %i is told in the server's words, and the field is empty again",
    async (status) => {
      sent.mockResolvedValue(answer(status, "This token is not in the server's file of tokens."));
      await show("/signin");
      await signInPage();
      await giveToken();
      expect(await screen.findByRole("alert")).toHaveTextContent("This token is not in the server's file of tokens.");
      expect(field()).toHaveValue("");
      expect(field()).toHaveFocus();
    },
  );

  test("at another address than the console's own it links to the same page there", async () => {
    sent.mockResolvedValue(answer(403, "This console is at https://console.example.com: sign in and out there."));
    await show("/signin?next=/flows/tick");
    await signInPage();
    await giveToken();
    const link = await screen.findByRole("link", { name: "https://console.example.com" });
    expect(link).toHaveAttribute("href", "https://console.example.com/signin?next=%2Fflows%2Ftick");
    expect(screen.getByRole("alert")).toHaveTextContent(
      "This console is at https://console.example.com: sign in and out there.",
    );
  });

  test("no answer, an answer of something between, and a cookie that was not kept are each told", async () => {
    await show("/signin");
    await signInPage();
    sent.mockRejectedValueOnce(new TypeError(`failed ${secret}`));
    await giveToken();
    await waitFor(() => expect(screen.getByRole("alert")).toHaveTextContent("The server did not answer."));
    sent.mockResolvedValueOnce(new Response("<html>", { status: 502, headers: { "content-type": "text/html" } }));
    await giveToken();
    await waitFor(() => expect(screen.getByRole("alert")).toHaveTextContent("The server refused with status 502"));
    sent.mockResolvedValueOnce(answer(204));
    await giveToken();
    await waitFor(() => expect(screen.getByRole("alert")).toHaveTextContent("this browser kept no session"));
  });

  test("without one nothing is sent", async () => {
    await show("/signin");
    await signInPage();
    await userEvent.click(screen.getByRole("button", { name: "Sign in with a token" }));
    expect(field()).toBeInvalid();
    expect(screen.getByText("Needs a token.")).toBeVisible();
    expect(sent).not.toHaveBeenCalled();
  });

  test("is in no address, storage, console output or cache", async () => {
    const said = (["log", "info", "warn", "error", "debug"] as const).map((each) => vi.spyOn(console, each));
    sent.mockResolvedValue(answer(401, "no"));
    await show("/signin?next=/flows/tick");
    await signInPage();
    await giveToken();
    await screen.findByRole("alert");
    const kept = [
      location.href,
      JSON.stringify(history.state),
      JSON.stringify({ ...localStorage }),
      JSON.stringify({ ...sessionStorage }),
      document.cookie,
      JSON.stringify(said.map(({ mock }) => mock.calls)),
      JSON.stringify(
        queryClient
          .getMutationCache()
          .getAll()
          .map(({ state }) => state),
      ),
      JSON.stringify(
        queryClient
          .getQueryCache()
          .getAll()
          .map(({ queryKey, state }) => [queryKey, state]),
        (_, value) => (typeof value === "bigint" ? `${value}` : value),
      ),
    ];
    for (const each of kept) expect(each).not.toContain(secret);
    // A form that the browser sent by itself would put a named field into the address.
    expect(field()).not.toHaveAttribute("name");
    for (const spy of said) spy.mockRestore();
  });
});

describe("signed in", () => {
  async function openAccount() {
    await userEvent.click(await screen.findByRole("button", { name: "Account of alice" }));
    return within(await screen.findByRole("dialog", { name: "Account" }));
  }

  test("the bar names the person, and on demand what the server knows of them", async () => {
    const expiresMs = BigInt(Date.UTC(2030, 0, 1, 3, 25));
    node.answers.whoAmI = alice(["read", "run"], { expiresMs });
    await show("/flows");
    const account = await openAccount();
    const facts = [...document.querySelectorAll(".account dl > div")].map((each) =>
      [...each.children].map((cell) => cell.textContent).join(": "),
    );
    expect(facts).toEqual([
      "Signed in by: token",
      "Groups: data-eng",
      "Roles: operator",
      "Permissions: read, run",
      "Rights from: roles",
      "Session ends: 2030-01-01 03:25:00",
    ]);
    expect(account.getByRole("button", { name: "Sign out" })).toBeVisible();
  });

  test.each([
    ["oidc", "roles", "account", "roles"],
    ["webhook", "webhook", "a sign-in service", "a service"],
    ["a-later-way", "a-later-one", "a-later-way", "a-later-one"],
  ])("who %s proves and %s decides about reads it in words", async (proven, decidedBy, by, from) => {
    node.answers.whoAmI = alice(ALL, { proven, decidedBy });
    await show("/flows");
    await openAccount();
    const fact = (name: string) => screen.getByText(name).nextElementSibling;
    expect(fact("Signed in by")).toHaveTextContent(new RegExp(`^${by}$`));
    expect(fact("Rights from")).toHaveTextContent(new RegExp(`^${from}$`));
  });

  test("signing out tells the server, asks who is there and ends at the sign-in page, which speaks of no end", async () => {
    node.answers.whoAmI = alice();
    await show("/flows/tick");
    const account = await openAccount();
    // A source is held for as long as the page is open.
    queryClient.setQueryData(["source", "abc"], { text: "def one(): ..." });
    sent.mockImplementation(async () => {
      node.answers.whoAmI = nobody(TOKEN);
      return answer(204);
    });
    await userEvent.click(account.getByRole("button", { name: "Sign out" }));
    await signInPage();
    expect(sent.mock.calls[0]).toEqual(["/auth/logout", expect.objectContaining({ method: "POST" })]);
    expect(node.asks).toBe(2);
    expect(screen.queryByText(/session/)).toBeNull();
    // Nothing of what the last person saw is held for the next.
    expect(keys()).toEqual([["me"]]);
    // The page that had the focus is gone.
    await waitFor(() => expect(screen.getByRole("heading", { level: 1 })).toHaveFocus());
  });

  test("what was loaded is forgotten once the server took the sign-out, also if it then says nothing", async () => {
    node.answers.whoAmI = alice();
    await show("/flows/tick");
    const account = await openAccount();
    queryClient.setQueryData(["source", "abc"], { text: "def one(): ..." });
    sent.mockImplementation(async () => {
      node.fails.whoAmI = Code.Unavailable;
      return answer(204);
    });
    await userEvent.click(account.getByRole("button", { name: "Sign out" }));
    // Nobody says who is there, so the pages are.
    await waitFor(() => expect(screen.queryByRole("button", { name: /^Account/ })).toBeNull());
    await screen.findByRole("button", { name: "Trigger run" });
    expect(keys()).not.toContainEqual(["source", "abc"]);
  });

  test.each([
    ["somebody else", { name: "bob" }],
    ["the same name with another proof", { proven: "oidc" }],
  ])("when %s has signed in beside this page, it begins anew", async (_who, more) => {
    node.answers.whoAmI = alice();
    changeSettings({ updates: 0 });
    await show("/flows/tick");
    await userEvent.click(await screen.findByRole("button", { name: "Trigger run" }));
    expect(screen.getByRole("dialog")).toBeVisible();
    queryClient.setQueryData(["source", "abc"], { text: "def one(): ..." });
    const asked = node.calls.filter((call) => call === "getFlow tick").length;
    node.answers.whoAmI = alice(ALL, more);
    comeBack();
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    await screen.findByRole("button", { name: "Trigger run" });
    expect(keys()).not.toContainEqual(["source", "abc"]);
    expect(node.calls.filter((call) => call === "getFlow tick").length).toBe(asked + 1);
  });

  test("the same person keeps the page, and what was typed there", async () => {
    node.answers.whoAmI = alice();
    await show("/flows/tick");
    await userEvent.click(await screen.findByRole("button", { name: "Trigger run" }));
    await userEvent.type(screen.getByLabelText(/^Key/), "mine");
    comeBack();
    await waitFor(() => expect(node.asks).toBe(2));
    expect(screen.getByLabelText(/^Key/)).toHaveValue("mine");
  });

  test("a sign-out that failed is told where it was asked for", async () => {
    node.answers.whoAmI = alice();
    await show("/flows/tick");
    const account = await openAccount();
    sent.mockRejectedValue(new TypeError("failed"));
    await userEvent.click(account.getByRole("button", { name: "Sign out" }));
    expect(await account.findByRole("alert")).toHaveTextContent("You are still signed in. The server did not answer.");
  });

  test("who is there is asked again when the window gets the focus, and nothing else is", async () => {
    node.answers.whoAmI = alice();
    changeSettings({ updates: 0 });
    await show("/flows/tick");
    await screen.findByRole("button", { name: "Trigger run" });
    const calls = [...node.calls];
    comeBack();
    await waitFor(() => expect(node.asks).toBe(2));
    expect(node.calls).toEqual(calls);
  });

  test("it is asked again when the tab is shown again", async () => {
    node.answers.whoAmI = alice();
    await show("/flows/tick");
    await screen.findByRole("button", { name: "Account of alice" });
    expect(node.asks).toBe(1);
    act(() => focusManager.setFocused(false));
    act(() => focusManager.setFocused(true));
    await waitFor(() => expect(node.asks).toBe(2));
  });
});

describe("a session that ends", () => {
  test.each([
    ["the session no longer counts: sign in again", "The session no longer counts: sign in again."],
    ["no token: this server takes `authorization: Bearer TOKEN`", "Your session has ended."],
  ])("on a call refused with %j the sign-in page opens and says so", async (says, told) => {
    node.answers.whoAmI = alice();
    await show("/flows/tick");
    await screen.findByRole("button", { name: "Trigger run" });
    node.answers.whoAmI = nobody(TOKEN);
    Object.assign(node, { fails: { getFlow: Code.Unauthenticated }, says });
    await signInPage();
    expect(screen.getByText(told)).toBeVisible();
    await waitFor(() => expect(screen.getByRole("heading", { level: 1 })).toHaveFocus());
    expect(router.state.location.search).toEqual({ next: "/flows/tick" });
  });

  test("a refused change does it too", async () => {
    node.answers.whoAmI = alice();
    changeSettings({ updates: 0 });
    await show("/flows/tick");
    await screen.findByRole("button", { name: "Trigger run" });
    node.answers.whoAmI = nobody(TOKEN);
    Object.assign(node, { fails: { trigger: Code.Unauthenticated }, says: "the session has ended: sign in again" });
    await act(() => trigger({ flow: "tick", key: "k" }).catch(() => {}));
    await signInPage();
    expect(screen.getByText("The session has ended: sign in again.")).toBeVisible();
  });

  test("a change refused for a right just before does not hide it", async () => {
    node.answers.whoAmI = alice();
    changeSettings({ updates: 0 });
    await show("/flows/tick");
    await screen.findByRole("button", { name: "Trigger run" });
    Object.assign(node, { fails: { trigger: Code.PermissionDenied }, says: "no" });
    await act(() => trigger({ flow: "tick", key: "k" }).catch(() => {}));
    await waitFor(() => expect(node.asks).toBe(2));
    await act(() => new Promise((resolve) => setTimeout(resolve, 20)));
    node.answers.whoAmI = nobody(TOKEN);
    Object.assign(node, { fails: { trigger: Code.Unauthenticated }, says: "the session has ended: sign in again" });
    await act(() => trigger({ flow: "tick", key: "k" }).catch(() => {}));
    await signInPage();
  });
});

describe("what a person may not do", () => {
  const without = (...missing: string[]) => alice(ALL.filter((each) => !missing.includes(each)));
  const calls = (what: string) => node.calls.filter((call) => call.startsWith(what));

  test.each([
    ["/flows/tick", "Trigger run", "run", "Triggering a run needs the permission run."],
    ["/flows/tick", "Pause schedule", "operate", "Pausing or resuming the schedule needs the permission operate."],
    ["/runs/7", "Run again", "run", "Run again and Cancel run need the permission run."],
    ["/runs/7", "Cancel run", "run", "Run again and Cancel run need the permission run."],
  ])("on %s %s is there, does nothing and says that it needs %s", async (path, name, permission, why) => {
    node.answers.whoAmI = without(permission);
    await show(path);
    const button = await screen.findByRole("button", { name });
    expect(button).toHaveAttribute("aria-disabled", "true");
    expect(button).toBeEnabled();
    expect(button).toHaveAccessibleDescription(new RegExp(`^${why.slice(0, -1)} ?\\.$`));
    expect(
      screen.getByText((_, element) => element?.className === "needs" && element.textContent === why),
    ).toBeVisible();
    await userEvent.click(button);
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(calls("setPaused")).toEqual([]);
  });

  test("a run of which only its state is left says at Cancel run what that needs", async () => {
    node.answers.whoAmI = without("run");
    node.answers.getRun = { run, version: "v", tasksKept: false, specs: [], params: [], edges: [], tasks: [] };
    await show("/runs/7");
    const button = await screen.findByRole("button", { name: "Cancel run" });
    expect(button).toHaveAttribute("aria-disabled", "true");
    expect(button).toHaveAccessibleDescription(/^Cancel run needs the permission run ?\.$/);
  });

  test.each([
    ["/flows/tick", "Trigger run"],
    ["/flows/tick", "Pause schedule"],
    ["/runs/7", "Run again"],
    ["/runs/7", "Cancel run"],
  ])("with every other permission missing %s keeps %s", async (path, name) => {
    node.answers.whoAmI = alice(["read", name === "Pause schedule" ? "operate" : "run"]);
    await show(path);
    expect(await screen.findByRole("button", { name })).toHaveAttribute("aria-disabled", "false");
  });

  test("a task's data, source and log need read-data, and are not asked for without it", async () => {
    node.answers.whoAmI = without("read-data");
    await show("/runs/7?task=one");
    const sheet = await screen.findByRole("dialog", { name: "one" });
    expect(sheet).toHaveTextContent("The log needs the permission read-data.");
    expect(sheet).toHaveTextContent("What this task was given and returned needs the permission read-data.");
    expect(sheet).toHaveTextContent("The source needs the permission read-data.");
    expect([...calls("getTaskData"), ...calls("getSource"), ...calls("getTaskLog")]).toEqual([]);
  });

  test("with read-data they are asked for", async () => {
    node.answers.whoAmI = alice(["read", "read-data"]);
    await show("/runs/7?task=one");
    await screen.findByRole("dialog", { name: "one" });
    await waitFor(() => {
      for (const call of ["getTaskData", "getSource", "getTaskLog"]) expect(calls(call), call).not.toEqual([]);
    });
  });

  test("without read one message says who the person is and what to ask for, and no page asks", async () => {
    node.answers.whoAmI = { ...without("read"), permissions: [], roles: [] };
    await show("/flows/tick");
    await screen.findByRole("heading", { level: 1, name: "Nothing to show" });
    const main = screen.getByRole("main");
    expect(main).toHaveTextContent("You are signed in as alice, without the permission read");
    expect(main).toHaveTextContent("user:token:alice");
    expect(screen.getByRole("button", { name: "Account of alice" })).toBeVisible();
    expect(node.calls).toEqual([]);
  });

  test("without read a button asks again, and what it brought is said", async () => {
    node.answers.whoAmI = without("read");
    await show("/flows/tick");
    const button = await screen.findByRole("button", { name: "Look again" });
    await userEvent.click(button);
    expect(await screen.findByText("You still do not have it.")).toBeVisible();
    expect(node.asks).toBe(2);
    node.fails.whoAmI = Code.Unavailable;
    await userEvent.click(button);
    expect(await screen.findByText("No server has answered.")).toBeVisible();
    node.fails = {};
    node.answers.whoAmI = alice();
    await userEvent.click(button);
    expect(await screen.findByRole("button", { name: "Trigger run" })).toBeVisible();
  });

  test("a read that is refused is no outage, on the page or the bar", async () => {
    node.answers.whoAmI = alice();
    const says = '"alice", proven by token, may not call GetFlow: no';
    Object.assign(node, { fails: { getFlow: Code.PermissionDenied }, says });
    await show("/flows/tick");
    const main = screen.getByRole("main");
    await waitFor(() => expect(main).toHaveTextContent(`The server refuses this: ${says}. The page keeps asking.`));
    const banner = screen.getByRole("banner");
    expect(banner).toHaveTextContent(/refuses this: "alice"/);
    node.fails = {};
    await waitFor(() => expect(banner).toHaveTextContent("Live from server-1"), { timeout: 4000 });
    node.fails = { getFlow: Code.PermissionDenied };
    await waitFor(() => expect(banner).toHaveTextContent(`server-1 refuses this: ${says}`), { timeout: 4000 });
    expect(document.body).not.toHaveTextContent(/cannot answer|not answering/);
  });

  test.each([
    ["/flows/tick", "Trigger run", "trigger", "Triggering a run needs the permission run."],
    ["/runs/7", "Cancel run", "cancel", "Cancel run needs the permission run."],
  ] as const)("on %s the open dialog of %s follows the rights", async (path, name, call, why) => {
    node.answers.whoAmI = alice();
    changeSettings({ updates: 0 });
    await show(path);
    await userEvent.click(await screen.findByRole("button", { name }));
    const dialog = within(screen.getByRole("dialog"));
    const button = dialog.getByRole("button", { name });
    if (call === "trigger") await userEvent.type(dialog.getByLabelText(/^Key/), "k");
    // Taken away while the dialog is open, before and after a press.
    node.answers.whoAmI = without("run");
    comeBack();
    await waitFor(() => expect(button).toHaveAttribute("aria-disabled", "true"));
    expect(button).toHaveAccessibleDescription(new RegExp(`^${why.slice(0, -1)} ?\\.$`));
    await userEvent.click(button);
    expect(calls(call)).toEqual([]);
    node.answers.whoAmI = alice();
    comeBack();
    await waitFor(() => expect(button).toHaveAttribute("aria-disabled", "false"));
    node.answers.whoAmI = without("run");
    Object.assign(node, { fails: { [call]: Code.PermissionDenied }, says: "it needs the permission `run`" });
    await userEvent.click(button);
    expect(await dialog.findByText("it needs the permission `run`")).toBeVisible();
    await waitFor(() => expect(button).toHaveAttribute("aria-disabled", "true"));
    // Once, in the server's words.
    expect(document.querySelector("dialog .needs")).toBeNull();
    expect(button).toHaveAccessibleDescription("it needs the permission `run`");
    await userEvent.click(button);
    expect(calls(call)).toHaveLength(1);
  });

  test("a call refused all the same is told in the server's words, and who is there is asked again", async () => {
    node.answers.whoAmI = alice();
    changeSettings({ updates: 0 });
    await show("/flows/tick");
    const button = await screen.findByRole("button", { name: "Pause schedule" });
    const says = '"alice", proven by token, may not call SetPaused: it needs the permission `operate`';
    Object.assign(node, { fails: { setPaused: Code.PermissionDenied }, says });
    node.answers.whoAmI = without("operate");
    await userEvent.click(button);
    await waitFor(() => expect(button).toHaveAttribute("aria-disabled", "true"));
    expect(screen.getByText(says)).toBeVisible();
    expect(screen.queryByText(/again is safe/)).toBeNull();
    // Said once: the server's words are also the button's.
    expect(document.querySelector(".needs")).toBeNull();
    expect(button).toHaveAccessibleDescription(says);
    expect(node.asks).toBe(2);
  });

  test("a page whose every call is refused does not ask who is there as often", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    node.answers.whoAmI = alice();
    Object.assign(node, { fails: { getFlow: Code.PermissionDenied }, says: "no" });
    await show("/flows/tick");
    await waitFor(() => expect(node.asks).toBe(2));
    await act(() => vi.advanceTimersByTimeAsync(2000));
    // Far from the 5 s after which it may: the clock also counts what this machine takes.
    expect(calls("getFlow").length).toBeGreaterThan(1);
    expect(node.asks).toBe(2);
    vi.useRealTimers();
  });
});
