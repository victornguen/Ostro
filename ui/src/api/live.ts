// Whether what a page shows is live: the one rule, for the pages and for the top bar.
import { focusManager, type QueryState, useQueryClient } from "@tanstack/react-query";
import { useCallback, useSyncExternalStore } from "react";
import type { Head } from "../gen/console_pb";
import { isRefusal } from "./client";
import { age, isStale, ms } from "./clock";
import { useSettings } from "./settings";

type Answer = { data?: { head?: Head }; error: Error | null };

export type Live = {
  // The latest answer failed, or the one on screen is too old. While updates are paused only the first counts: nobody
  // expects a newer one.
  stale: boolean;
  // Stale or paused: nothing moves and nothing grows.
  still: boolean;
  // The servers' time in the answer on screen.
  since?: number;
};

// When the age of what is shown is judged anew: each second, and as soon as the tab is shown again, when an answer that
// the hidden tab's slow pace allowed may be old.
export function everySecond(listener: () => void) {
  const timer = setInterval(listener, 1000);
  const unsubscribe = focusManager.subscribe(listener);
  return () => {
    clearInterval(timer);
    unsubscribe();
  };
}

export function useLive({ data, error }: Answer): Live {
  const { updates } = useSettings();
  const head = data?.head;
  // Drawn again only when it turns old, and not each second.
  const old = useSyncExternalStore(everySecond, () => updates !== 0 && isStale(age(head) ?? 0, updates));
  const stale = head !== undefined && (old || (error !== null && !isRefusal(error)));
  return { stale, still: stale || updates === 0, since: ms(head?.nowMs) };
}

// The latest error of a query that was never answered: it forgets its own each time it asks again.
const lastErrors = new WeakMap<object, Error>();

// The kinds of query that say nothing of the node: history and the object store answer them, or they ask who is there.
const NOT_OF_NODE: ReadonlySet<string> = new Set(["history", "source", "log", "me"]);

// Of all that the page on screen shows: when its oldest answer was built, and why a part of it could not be refreshed or
// read. A page may ask for several things, and one call may fail while the others are answered. Both are absent while
// nothing of the node's is shown. `recorded`: what is shown then is history's page of a run.
export function useOnScreen(): { asOf?: number; error?: Error; recorded?: boolean } {
  const cache = useQueryClient().getQueryCache();
  const subscribe = useCallback((listener: () => void) => cache.subscribe(listener), [cache]);
  const parts = () =>
    cache
      // History's calls and the object store's say nothing of the node, and what they could not get the page says itself.
      .findAll({ type: "active", predicate: ({ queryKey: [kind] }) => !NOT_OF_NODE.has(kind as string) })
      .map((query) => {
        const { data, error } = query.state as QueryState<Answer["data"]>;
        if (error) lastErrors.set(query, error);
        return { head: data?.head, error: error ?? (data ? undefined : lastErrors.get(query)) };
      })
      // What a server refused, such as a run it no longer knows, is not on the screen.
      .filter(({ error }) => !(error && isRefusal(error)));
  const asOf = useSyncExternalStore(subscribe, () =>
    parts().reduce((first, { head }) => Math.min(first, ms(head?.asOfMs) ?? first), Infinity),
  );
  const error = useSyncExternalStore(subscribe, () => parts().find((part) => part.error)?.error);
  // By its observers and not as `active`: once answered it is disabled, and is still on the page.
  const recorded = useSyncExternalStore(subscribe, () =>
    cache
      .findAll({ queryKey: ["history", "run"] })
      .some((query) => query.getObserversCount() > 0 && !!query.state.data),
  );
  return asOf === Infinity ? { recorded } : { asOf, error };
}
