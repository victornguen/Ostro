import { useQuery } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import type { ReactNode } from "react";
import { overviewQuery } from "../api/client";
import { faultWords, useHeard } from "../api/clock";
import { sentence } from "../api/remark";
import { useSettings } from "../api/settings";
import { cn } from "./ui/cn";

// There is no such thing, and where to go from here. Such a page has nothing of its own to ask for: it asks for the
// overview, so that the top bar says what it says on every page.
export function Unknown({ children }: { children: ReactNode }) {
  useQuery(overviewQuery());
  return (
    <div className="sheet empty">
      <p>{children}</p>
      <p className="mt-2">
        Go to the <Link to="/">Overview</Link> or to the list of <Link to="/runs">Runs</Link>.
      </p>
    </div>
  );
}

// What a page says while it has nothing to show. `unknown` is given once a server has said that there is no such thing.
// Before the first answer it asks what the console has heard and not the query's own error, which goes
// away each time the page asks again.
export function Unanswered({ unknown }: { unknown?: ReactNode }) {
  const { failed, ...said } = useHeard();
  const { updates } = useSettings();
  if (unknown) return <Unknown>{unknown}</Unknown>;
  if (!failed) return <p className="note">Waiting for the first answer.</p>;
  const words = faultWords("The server", said);
  return (
    <p className={cn("sheet empty", !said.denied && "is-silent")}>
      {words ? sentence(words) : "No server has answered yet."}{" "}
      {updates ? "The page keeps asking." : "Updates are paused, so the page does not ask again."}
    </p>
  );
}
