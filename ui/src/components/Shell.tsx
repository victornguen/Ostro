// What every page has: the areas, who leads, how old the data is, and the settings.
import { Link, Outlet, useRouter } from "@tanstack/react-router";
import { useEffect, useState } from "react";
import { serverWords } from "../api/client";
import { age, formatDuration, isStale, nodeName, serverNow, useHeard } from "../api/clock";
import { useOnScreen } from "../api/live";
import { PROJECT } from "../api/project";
import { useSettings } from "../api/settings";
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
  useEffect(() => {
    const timer = setInterval(() => setTick((tick) => tick + 1), 1000);
    return () => clearInterval(timer);
  }, []);
}

function Cluster() {
  // The bar asks nothing itself: it says what the screens' calls have told.
  const { head, answered, ...heard } = useHeard();
  const { asOf, error } = useOnScreen();
  const { updates } = useSettings();
  useEverySecond();
  // Of what the page shows, if it shows anything: the latest call may have been for something else.
  const failed = asOf === undefined ? heard.failed : error !== undefined;
  const words = asOf === undefined ? heard.words : error && serverWords(error);
  const old = asOf === undefined ? age() : (serverNow() ?? asOf) - asOf;
  const stale = old !== undefined && (failed || isStale(old, updates));
  const node = head && nodeName(head.node);
  const silent = words
    ? `${node ?? "The server"} cannot answer: ${words}`
    : node
      ? `${node} is not answering`
      : "Not answering";
  return (
    <div className="cluster">
      {head &&
        (head.epoch === undefined ? (
          <span className="leader is-warn">No leader</span>
        ) : (
          <span className="leader">
            Leader <b>{nodeName(head.leader)}</b>, epoch {String(head.epoch)}
          </span>
        ))}
      <span className={cn("age", (stale || (!head && failed)) && "is-warn")}>
        {head && <span className="pulse" aria-hidden="true" />}
        {!head ? (
          <span title={words && silent}>{failed ? silent : answered ? "Answering" : "Connecting"}</span>
        ) : stale ? (
          <span title={words && silent}>
            {updates === 0 && "Paused, "}
            {formatDuration(old)} old{failed && `, ${silent}`}
          </span>
        ) : (
          <span>
            Live from <b>{node}</b>
          </span>
        )}
      </span>
      {/* Said once when a call fails, and again only in other words; the age above changes every second and is not read out. */}
      <span role="status" className="sr-only">
        {failed ? silent : ""}
      </span>
      <SettingsMenu />
    </div>
  );
}

// A link that led to another page is gone with its own page, and its focus with it. A task that the address names takes
// the focus itself.
function useFocusOnPage() {
  const router = useRouter();
  useEffect(
    () =>
      router.subscribe("onResolved", ({ fromLocation, toLocation, pathChanged }) => {
        if (fromLocation && pathChanged && !toLocation.hash) focusHeading();
      }),
    [router],
  );
}

export function Shell() {
  useFocusOnPage();
  return (
    <>
      <a
        href="#content"
        className="sr-only focus:not-sr-only focus:absolute focus:top-2 focus:left-2 focus:z-10 focus:rounded-[3px] focus:bg-sheet focus:px-3 focus:py-1.5 focus:text-ink"
      >
        Skip to content
      </a>
      <header className="shell">
        <Link to="/" activeOptions={{ exact: true }} className="brand">
          {PROJECT}
        </Link>
        <nav className="areas" aria-label="Areas">
          {AREAS.map(([to, name]) => (
            <Link key={to} to={to} activeOptions={{ exact: to === "/" }}>
              {name}
            </Link>
          ))}
        </nav>
        <Cluster />
      </header>
      <main id="content" tabIndex={-1}>
        <Outlet />
      </main>
    </>
  );
}
