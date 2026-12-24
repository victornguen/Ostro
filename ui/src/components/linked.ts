import { useCallback, useState } from "react";

// Pointing at a run, or moving the focus to it, lights it wherever the page shows it.
export function useLinked() {
  const [pointed, setPointed] = useState<string>();
  const [focused, setFocused] = useState<string>();
  const link = useCallback(
    (run: string) => ({
      onPointerEnter: () => setPointed(run),
      onPointerLeave: () => setPointed(undefined),
      onFocus: () => setFocused(run),
      onBlur: () => setFocused(undefined),
    }),
    [],
  );
  return { lit: pointed ?? focused, link };
}

export type Linked = ReturnType<typeof useLinked>;
