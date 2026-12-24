import "@testing-library/jest-dom/vitest";
import { act, cleanup, fireEvent, render, screen } from "@testing-library/react";
import { memo } from "react";
import { afterEach, expect, test } from "vitest";
import { type Linked, useLinked, useLinkedRow } from "./linked";

afterEach(cleanup);

const drawn: string[] = [];

const Row = memo(function Row({ run, linked }: { run: string; linked: Linked }) {
  const { lit, handlers } = useLinkedRow(linked, run);
  drawn.push(run);
  return (
    <button type="button" className={lit ? "lit" : undefined} {...handlers}>
      {run}
    </button>
  );
});

function Rows({ runs }: { runs: string[] }) {
  const linked = useLinked();
  drawn.push("page");
  return runs.map((run) => <Row key={run} run={run} linked={linked} />);
}

const row = (run: string) => screen.getByRole("button", { name: run });

test("pointing at a run draws only the rows that change", () => {
  render(<Rows runs={["a", "b", "c"]} />);
  drawn.length = 0;
  fireEvent.pointerEnter(row("b"));
  expect(row("b")).toHaveClass("lit");
  expect(drawn).toStrictEqual(["b"]);
  fireEvent.pointerLeave(row("b"));
  fireEvent.pointerEnter(row("c"));
  expect(new Set(drawn)).toStrictEqual(new Set(["b", "c"]));
});

test("a pointed run that goes away gives way to the focused one", () => {
  const { rerender } = render(<Rows runs={["a", "b"]} />);
  act(() => row("a").focus());
  fireEvent.pointerEnter(row("b"));
  expect(row("a")).not.toHaveClass("lit");
  rerender(<Rows runs={["a"]} />);
  expect(row("a")).toHaveClass("lit");
});
