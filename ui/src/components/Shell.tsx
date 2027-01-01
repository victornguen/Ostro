// What every page has: the areas, who leads, how old the data is, who is signed in, and the settings. And which page a
// person gets who is not signed in, or may read nothing.
import { Link, Outlet, useMatch, useRouter } from "@tanstack/react-router";
import { Fragment, type ReactNode, type RefObject, useEffect, useRef, useState } from "react";
import { isDenied, isOut, serverWords } from "../api/client";
import { age, faultWords, formatDuration, isStale, nodeName, serverNow, useHeard } from "../api/clock";
import { everySecond, useOnScreen } from "../api/live";
import { nextPath, SIGN_IN, useMay, useMe, useWait } from "../api/me";
import { PROJECT } from "../api/project";
import { settings, useSettings } from "../api/settings";
import { Account } from "./Account";
import { NoRead } from "./NoRead";
import { focusHeading } from "./PageHead";
import { SettingsMenu } from "./SettingsMenu";
import { cn } from "./ui/cn";

const AREAS = [
  ["/", "Overview"],
  ["/flows", "Flows"],
  ["/runs", "Runs"],
  ["/pools", "Pools"],
  ["/limits", "Limits"],
] as const;

// The age of the data grows while no answer arrives, so it needs a clock of its own.
function useEverySecond() {
  const [, setTick] = useState(0);
  useEffect(() => everySecond(() => setTick((tick) => tick + 1)), []);
}

// `quiet`: no page asks anything of the servers, so there is nothing to say of them.
function Cluster({ quiet }: { quiet: boolean }) {
  // The bar asks nothing itself: it says what the screens' calls have told.
  const { head: latest, answered, ...heard } = useHeard();
  const { asOf, error, recorded } = useOnScreen();
  // Over history's page alone nothing of the node's is on screen, and no answer brings a head: what the last one told of
  // the leader, and its age, would be said of a page that has neither.
  const head = recorded || quiet ? undefined : latest;
  const { updates } = useSettings();
  const { data: me } = useMe();
  useEverySecond();
  // Of what the page shows, if it shows anything: the latest call may have been for something else.
  const failed = asOf === undefined ? heard.failed : error !== undefined;
  const said = asOf === undefined ? heard : error ? { words: serverWords(error), denied: isDenied(error) } : {};
  const words = faultWords(head ? nodeName(head.node) : "The server", said);
  const old = asOf === undefined ? age() : (serverNow() ?? asOf) - asOf;
  // Such a page asks nothing that could make the age say so.
  const paused = recorded && updates === 0;
  const stale = head !== undefined && old !== undefined && (failed || isStale(old, updates));
  const node = head && nodeName(head.node);
  const silent = words || (node ? `${node} is not answering` : "Not answering");
  return (
    <div className="cluster">
      {!quiet && (
        <>
          {/* One on the bar, and on a narrow page two lines of it. */}
          <div className="who">
            {head &&
              (head.epoch === undefined ? (
                <span className="leader is-warn">No leader</span>
              ) : (
                // A long name is cut on the bar, and the title has it whole.
                <span className="leader" title={nodeName(head.leader)}>
                  Leader <b>{nodeName(head.leader)}</b>
                  <span className="epoch">, epoch {String(head.epoch)}</span>
                </span>
              ))}
            <span className={cn("age", (stale || (!head && (failed || paused))) && "is-warn")}>
              {head && <span className="pulse" aria-hidden="true" />}
              {!head ? (
                <span title={words}>{failed ? silent : paused ? "Paused" : answered ? "Answering" : "Connecting"}</span>
              ) : stale ? (
                <span title={words}>
                  {updates === 0 && "Paused, "}
                  {formatDuration(old)} old{failed && `, ${silent}`}
                </span>
              ) : (
                <span title={node}>
                  Live from <b>{node}</b>
                </span>
              )}
            </span>
          </div>
          {/* Said once when a call fails, and again only in other words; the age above changes every second and is not read out. */}
          <span role="status" className="sr-only">
            {failed ? silent : ""}
          </span>
        </>
      )}
      {me?.asks && me.reply?.name && <Account me={me.reply} />}
      <SettingsMenu head={head} />
    </div>
  );
}

// The field that finds a run by its key, on Runs.
export const FIND = "find-run";

// "/" goes to it from any page, to Runs first. A field, a menu and a dialog keep their keys, and where shortcut keys
// are off it is a character like any other.
function useFindKey(off: boolean) {
  const router = useRouter();
  useEffect(() => {
    if (off) return;
    const listener = (event: KeyboardEvent) => {
      if (event.key !== "/" || event.ctrlKey || event.metaKey || event.altKey || event.defaultPrevented) return;
      if (settings().shortcuts === "off") return;
      // Held down, the press that led to the field would go on typing into it.
      if (event.repeat && (event.target as Element).id === FIND) {
        event.preventDefault();
        return;
      }
      const typing = (event.target as Element).closest("input, textarea, select, [contenteditable], [role=menu]");
      if (typing || document.querySelector("dialog[open]")) return;
      event.preventDefault();
      const field = document.getElementById(FIND);
      if (field) field.focus();
      // The address names the field, so the field takes the focus itself and not the page's heading.
      else void router.navigate({ to: "/runs", search: true, hash: FIND });
    };
    document.addEventListener("keydown", listener);
    return () => document.removeEventListener("keydown", listener);
  }, [router, off]);
}

// A link that led to another page is gone with its own page, and its focus with it. A task that the address names takes
// the focus itself. Nor has the page for signing in anything to give it back to where no page was `shown` before it.
function useFocusOnPage(shown: RefObject<boolean>) {
  const router = useRouter();
  useEffect(
    () =>
      router.subscribe("onResolved", ({ fromLocation, toLocation, pathChanged }) => {
        if (!fromLocation || !pathChanged || toLocation.hash) return;
        if (shown.current || toLocation.pathname !== SIGN_IN) focusHeading();
      }),
    [router, shown],
  );
}

// Nobody is signed in where somebody has to be: the page gives way to the one for signing in, which knows the way back.
// What the browser's address bar has is as a link would write it. Replaced, or Back would only lead here again.
function useWayOut(out: boolean) {
  const router = useRouter();
  useEffect(() => {
    if (!out) return;
    const next = nextPath(location.pathname + location.search + location.hash);
    void router.navigate({ to: SIGN_IN, search: next === "/" ? {} : { next }, replace: true });
  }, [out, router]);
}

export function Shell() {
  const { data: me } = useMe();
  const wait = useWait();
  const signingIn = useMatch({ from: SIGN_IN, shouldThrow: false }) !== undefined;
  const out = me !== undefined && isOut(me);
  const mayRead = useMay("read");
  const given = wait === "over" && !out && !signingIn;
  const shown = useRef(false);
  useEffect(() => {
    if (given) shown.current = true;
  }, [given]);
  useFocusOnPage(shown);
  useFindKey(out || signingIn);
  useWayOut(out && !signingIn);
  // No page is there before it is known whether this person may ask for it, or that no server says. The one for signing
  // in says itself that it waits. A page of somebody else's begins anew.
  let page: ReactNode = (
    <Fragment key={me?.turn ?? 0}>
      <Outlet />
    </Fragment>
  );
  if (wait === "long" && !signingIn) page = <p className="note">Waiting for the first answer.</p>;
  else if (!given && !signingIn) page = null;
  else if (!signingIn && me?.reply && !mayRead) page = <NoRead me={me.reply} />;
  return (
    <>
      <a
        href="#content"
        className={cn(
          "sr-only focus:not-sr-only focus:absolute focus:top-2 focus:left-2 focus:z-10",
          "focus:rounded-control focus:bg-sheet focus:px-3 focus:py-1.5 focus:text-ink",
        )}
      >
        Skip to content
      </a>
      <header className="shell">
        <Link to="/" activeOptions={{ exact: true }} className="brand">
          {/* Runs on a clock: three lanes, each begun later than the one above. */}
          <svg viewBox="0 0 22 22" aria-hidden="true">
            <rect width="22" height="22" rx="6" fill="var(--action)" />
            <path d="M5 6.75h7M7.5 11h7M11 15.25h6" stroke="#fff" strokeWidth="2.25" strokeLinecap="round" />
          </svg>
          {PROJECT}
        </Link>
        {given && (
          <nav className="areas" aria-label="Areas">
            {AREAS.map(([to, name]) => (
              <Link key={to} to={to} activeOptions={{ exact: to === "/" }}>
                {name}
              </Link>
            ))}
          </nav>
        )}
        <Cluster quiet={!given || !mayRead} />
      </header>
      <main id="content" tabIndex={-1}>
        {page}
      </main>
    </>
  );
}
