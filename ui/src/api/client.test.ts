import { focusManager, type QueryKey, QueryObserver, type QueryObserverOptions } from "@tanstack/react-query";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { node } from "../test/transport";
import { cancel, flowQuery, overviewQuery, queryClient, runQuery, trigger } from "./client";
import { age, serverNow } from "./clock";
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
  vi.useFakeTimers();
  node.down = false;
  node.calls = [];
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
