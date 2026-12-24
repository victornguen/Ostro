import { useEffect, useMemo, useState, useSyncExternalStore } from "react";

// Which run is pointed at or focused. Kept beside React's state, so that only the rows of the runs concerned are drawn
// again and not the page.
function createLinked() {
  let pointed: string | undefined;
  let focused: string | undefined;
  const listeners = new Set<() => void>();
  function keep(nextPointed: string | undefined, nextFocused: string | undefined) {
    pointed = nextPointed;
    focused = nextFocused;
    for (const listener of listeners) listener();
  }
  return {
    lit: () => pointed ?? focused,
    subscribe(listener: () => void) {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
    point: (run?: string) => keep(run, focused),
    focus: (run?: string) => keep(pointed, run),
    // A row that is gone sends no event of leaving.
    forget: (run: string) => keep(pointed === run ? undefined : pointed, focused === run ? undefined : focused),
  };
}

export type Linked = ReturnType<typeof createLinked>;

// Pointing at a run, or moving the focus to it, lights it wherever the page shows it.
export const useLinked = (): Linked => useState(createLinked)[0];

// For each row that shows a run: whether it is lit, and what it listens to.
export function useLinkedRow(linked: Linked, run: string) {
  const lit = useSyncExternalStore(linked.subscribe, () => linked.lit() === run);
  useEffect(() => () => linked.forget(run), [linked, run]);
  const handlers = useMemo(
    () => ({
      onPointerEnter: () => linked.point(run),
      onPointerLeave: () => linked.point(),
      onFocus: () => linked.focus(run),
      onBlur: () => linked.focus(),
    }),
    [linked, run],
  );
  return { lit, handlers };
}
