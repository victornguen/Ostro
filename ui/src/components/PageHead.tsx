import { type ReactNode, useCallback, useEffect, useRef } from "react";
import { PROJECT } from "../api/project";

const focusHeading = () => document.querySelector("h1")?.focus();

export function PageHead({ title, children }: { title: string; children?: ReactNode }) {
  useEffect(() => {
    document.title = `${title} - ${PROJECT}`;
  }, [title]);
  return (
    <div className="page-head">
      {/* It takes the focus of a button beside it that is gone. */}
      <h1 tabIndex={-1}>{title}</h1>
      {children}
    </div>
  );
}

// For a button that opens a dialog and that an answer may take away: the ref to put on it, and what gives the focus
// back when the dialog closes. Without the button the focus goes to the heading.
export function useOpener() {
  const button = useRef<HTMLButtonElement>(null);
  // React calls the cleanup while the button is still on the page.
  const ref = useCallback((element: HTMLButtonElement) => {
    button.current = element;
    return () => {
      button.current = null;
      if (document.activeElement === element) focusHeading();
    };
  }, []);
  // The browser does it by itself only if the button had the focus: in Safari a click does not focus one.
  const giveBack = useCallback(() => (button.current ? button.current.focus() : focusHeading()), []);
  return [ref, giveBack] as const;
}
