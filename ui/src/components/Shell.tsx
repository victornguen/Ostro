// What every page has: the areas, who leads, how old the data is, and the settings.
import { Link, Outlet } from "@tanstack/react-router";
import { useEffect, useState } from "react";
import { age, formatDuration, isStale, useHeard } from "../api/clock";
import { PROJECT } from "../api/project";
import { useSettings } from "../api/settings";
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
  const { head, answered, failed } = useHeard();
  const { updates } = useSettings();
  useEverySecond();
  const old = age();
  const stale = old !== undefined && isStale(old, updates);
  const silent = head ? `${head.node} is not answering` : "Not answering";
  return (
    <div className="cluster">
      {head &&
        (head.epoch === undefined ? (
          <span className="leader is-warn">No leader</span>
        ) : (
          <span className="leader">
            Leader <b>{head.leader}</b>, epoch {String(head.epoch)}
          </span>
        ))}
      <span className={cn("age", (stale || (!head && failed)) && "is-warn")}>
        {head && <span className="pulse" aria-hidden="true" />}
        {!head ? (
          <span>{failed ? silent : answered ? "Answering" : "Connecting"}</span>
        ) : stale ? (
          <span>
            {updates === 0 && "Paused, "}
            {formatDuration(old)} old{failed && `, ${silent}`}
          </span>
        ) : (
          <span>
            Live from <b>{head.node}</b>
          </span>
        )}
      </span>
      {/* Said once when a server falls silent; the age above changes every second and is not read out. */}
      <span role="status" className="sr-only">
        {failed && (!head || stale) ? silent : ""}
      </span>
      <SettingsMenu />
    </div>
  );
}

export function Shell() {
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
