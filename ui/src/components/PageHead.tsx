import { type ReactNode, useCallback, useEffect, useRef } from "react";
import { formatTime } from "../api/clock";
import type { Live } from "../api/live";
import { PROJECT } from "../api/project";
import { Said } from "./Said";

export const focusHeading = (options?: FocusOptions) => document.querySelector("h1")?.focus(options);

export function useTitle(title: string) {
  useEffect(() => {
    document.title = `${title} - ${PROJECT}`;
  }, [title]);
}

type PageHeadProps = {
  title: string;
  // What the heading shows, where that is more than the title's plain words.
  heading?: ReactNode;
  // A line that belongs right under the heading.
  under?: ReactNode;
  // Of a page that shows an answer. The line under the heading says when it is an old one.
  live?: Live;
  // Of a page whose tab tells a state: the words, and what the page is about, for when they are too old to tell.
  tab?: { words: string; about: string };
  children?: ReactNode;
};

export function PageHead({ title, heading, under, live, tab, children }: PageHeadProps) {
  // A state is never named while what is on screen is old or no newer one is asked for.
  const told = tab ? (live?.still ? `Not live: ${tab.about}` : tab.words) : title;
  useTitle(told);
  return (
    <div className="page-top">
      <div className="page-head">
        {/* It takes the focus of a button beside it that is gone, and of a link that led to this page. */}
        <h1 tabIndex={-1}>{heading ?? title}</h1>
        {children}
      </div>
      {under}
      <Said reserved warn>
        {live?.stale && `This page has not been refreshed since ${formatTime(live.since)}.`}
      </Said>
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
