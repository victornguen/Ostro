// A plain click anywhere on a row follows the row's first link. That link stays the one stop for the keyboard and for
// opening a tab, so the row takes neither a role nor the focus.
import type { MouseEvent } from "react";

function follow({ target, currentTarget, ctrlKey, metaKey, shiftKey, altKey }: MouseEvent<HTMLElement>) {
  // Another link or a button answers for itself, as does the row's own link.
  if (ctrlKey || metaKey || shiftKey || altKey || (target as Element).closest("a, button")) return;
  // The click that ends a selection of text is not a wish to leave the page.
  if (window.getSelection()?.toString()) return;
  currentTarget.querySelector("a")?.click();
}

// For the element of a row: `data-opens` is what the styles know it by.
export const rowLink = { "data-opens": true, onClick: follow } as const;
