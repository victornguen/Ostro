import "@testing-library/jest-dom/vitest";
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import type { MouseEvent } from "react";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { rowLink } from "./rowLink";

const followed = vi.fn();
const other = vi.fn();
const follow = (spy: () => void) => (event: MouseEvent) => {
  event.preventDefault();
  spy();
};

beforeEach(() => {
  render(
    <table>
      <tbody>
        <tr {...rowLink}>
          <td>
            <a href="/run" onClick={follow(followed)}>
              chain a
            </a>
          </td>
          <td>Running</td>
          <td>
            <a href="/other" onClick={follow(other)}>
              another
            </a>
            <button type="button">Copy</button>
          </td>
        </tr>
        <tr {...rowLink}>
          <td>No link here</td>
        </tr>
      </tbody>
    </table>,
  );
});
afterEach(() => {
  cleanup();
  window.getSelection()?.removeAllRanges();
  vi.clearAllMocks();
});

test("a plain click anywhere on a row follows the row's link", () => {
  fireEvent.click(screen.getByText("Running"));
  expect(followed).toHaveBeenCalledTimes(1);
  expect(other).not.toHaveBeenCalled();
});

test("a click on the link itself follows it once", () => {
  fireEvent.click(screen.getByRole("link", { name: "chain a" }));
  expect(followed).toHaveBeenCalledTimes(1);
});

test.each(["ctrlKey", "metaKey", "shiftKey", "altKey"])("a click with %s held is left alone", (key) => {
  fireEvent.click(screen.getByText("Running"), { [key]: true });
  expect(followed).not.toHaveBeenCalled();
});

test("a click on another link or on a button is left to it", () => {
  fireEvent.click(screen.getByRole("link", { name: "another" }));
  fireEvent.click(screen.getByRole("button", { name: "Copy" }));
  expect(other).toHaveBeenCalledTimes(1);
  expect(followed).not.toHaveBeenCalled();
});

test("a click that ends a selection of text is left alone", () => {
  const range = document.createRange();
  range.selectNodeContents(screen.getByText("Running"));
  window.getSelection()?.addRange(range);
  fireEvent.click(screen.getByText("Running"));
  expect(followed).not.toHaveBeenCalled();
});

test("a row without a link does nothing, and takes no focus and no role of its own", () => {
  fireEvent.click(screen.getByText("No link here"));
  expect(followed).not.toHaveBeenCalled();
  const row = screen.getByText("No link here").closest("tr");
  expect(row).not.toHaveAttribute("tabindex");
  expect(row).not.toHaveAttribute("role");
});
