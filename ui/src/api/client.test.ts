import { Code } from "@connectrpc/connect";
import { focusManager, type QueryKey, QueryObserver, type QueryObserverOptions } from "@tanstack/react-query";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { node, resetNode } from "../test/transport";
import { cancel, flowQuery, overviewQuery, queryClient, runQuery, trigger } from "./client";
import { age, heard, serverNow } from "./clock";
import { changeSettings } from "./settings";

vi.mock("@connectrpc/connect-web", () => import("../test/transport"));

const asked = () => node.calls.length;
const pass = (milliseconds: number) => vi.advanceTimersByTimeAsync(milliseconds);
let stop = () => {};

function watch() {
  const observer = new QueryObserver(queryClient, overviewQuery() as unknown as QueryObserverOptions<unknown, Error>);
  stop = observer.subscribe(() => {});
  return observer;
}

beforeEach(() => {
  localStorage.clear();
  window.dispatchEvent(new StorageEvent("storage"));
  vi.useFakeTimers();
  resetNode();
  queryClient.mount();
});
afterEach(() => {
  stop();
  queryClient.unmount();
  queryClient.clear();
  focusManager.setFocused(undefined);
  changeSettings({ updates: 1000 });
  vi.useRealTimers();
});

test("an answer's head is what the clock reads", async () => {
  vi.setSystemTime(5000);
  await queryClient.fetchQuery(overviewQuery());
  expect(serverNow()).toBe(5000);
  expect(age()).toBe(0);
});

test("each page asks for its own", async () => {
  await queryClient.fetchQuery(overviewQuery());
  await queryClient.fetchQuery(flowQuery("chain"));
  await queryClient.fetchQuery(runQuery("4294967297"));
  expect(node.calls).toStrictEqual(["getOverview", "getFlow chain", "getRun 4294967297"]);
  const keys: QueryKey[] = [overviewQuery().queryKey, flowQuery("chain").queryKey, runQuery("7").queryKey];
  expect(keys).toStrictEqual([["overview"], ["flow", "chain"], ["run", "7"]]);
});

test("asks as often as the settings say, not while paused, and again after", async () => {
  watch();
  await pass(3000);
  expect(asked()).toBe(4);

  changeSettings({ updates: 0 });
  await pass(0);
  const paused = asked();
  await pass(10_000);
  expect(asked()).toBe(paused);

  changeSettings({ updates: 5000 });
  await pass(0);
  const resumed = asked();
  await pass(4999);
  expect(asked()).toBe(resumed);
  await pass(1);
  expect(asked()).toBe(resumed + 1);
});

test("does not ask while the tab is hidden, and asks on its return unless paused", async () => {
  watch();
  await pass(0);
  focusManager.setFocused(false);
  await pass(10_000);
  expect(asked()).toBe(1);
  focusManager.setFocused(true);
  await pass(0);
  expect(asked()).toBe(2);

  changeSettings({ updates: 0 });
  await pass(0);
  const paused = asked();
  focusManager.setFocused(false);
  focusManager.setFocused(true);
  await pass(0);
  expect(asked()).toBe(paused);
});

test("keeps the last good answer when a request fails, and goes on asking", async () => {
  const observer = watch();
  await pass(0);
  const good = observer.getCurrentResult().data;
  expect(good).toBeDefined();

  node.down = true;
  await pass(4000);
  expect(observer.getCurrentResult().isError).toBe(true);
  expect(observer.getCurrentResult().data).toBe(good);
  expect(age()).toBe(4000);
  expect(asked()).toBe(5);

  node.down = false;
  await pass(1000);
  expect(observer.getCurrentResult().isError).toBe(false);
  expect(age()).toBe(0);
});

test("trigger and cancel pass on what they are given", async () => {
  await expect(trigger({ flow: "chain", key: "k" })).resolves.toMatchObject({ run: "4294967297", existed: false });
  await trigger({ flow: "chain", key: "k2", paramsJson: '{"n":1}' });
  await cancel("4294967297");
  expect(node.calls).toStrictEqual(["trigger chain k ", 'trigger chain k2 {"n":1}', "cancel 4294967297"]);
});

test("a call that fails is remembered until one is answered, whichever call that is", async () => {
  await queryClient.fetchQuery(overviewQuery());
  node.fails = { getOverview: Code.Unavailable };
  await expect(queryClient.fetchQuery(overviewQuery())).rejects.toThrow();
  expect(heard().failed).toBe(true);
  expect(heard().head?.node).toBe("server-1");
  await queryClient.fetchQuery(flowQuery("chain"));
  expect(heard().failed).toBe(false);
});

test.each([
  ["a run it does not know", Code.NotFound],
  ["parameters it will not take", Code.InvalidArgument],
  ["a state that does not allow it", Code.FailedPrecondition],
])("a server that refuses (%s) has answered", async (_name, code) => {
  node.down = true;
  await expect(queryClient.fetchQuery(overviewQuery())).rejects.toThrow();
  node.down = false;
  node.fails = { getRun: code };
  await expect(queryClient.fetchQuery(runQuery("7"))).rejects.toThrow();
  expect(heard().failed).toBe(false);
});

test("an accepted trigger is an answer, though it has no head", async () => {
  await queryClient.fetchQuery(overviewQuery());
  const before = heard().head;
  node.down = true;
  await expect(cancel("7")).rejects.toThrow();
  node.down = false;
  await trigger({ flow: "chain", key: "k" });
  expect(heard().failed).toBe(false);
  expect(heard().head).toBe(before);
});

test("a call that gets no answer in time is a failure", async () => {
  await queryClient.fetchQuery(overviewQuery());
  node.delay = 60_000;
  const call = cancel("7");
  const settled = expect(call).rejects.toThrow();
  await pass(10_000);
  await settled;
  expect(heard().failed).toBe(true);
});

test("a call the console itself gave up says nothing of the server", async () => {
  await queryClient.fetchQuery(overviewQuery());
  node.delay = 60_000;
  const observer = watch();
  await pass(100);
  await queryClient.cancelQueries();
  await pass(0);
  expect(node.calls).toHaveLength(2);
  expect(observer.getCurrentResult().isError).toBe(false);
  expect(heard().failed).toBe(false);
});
