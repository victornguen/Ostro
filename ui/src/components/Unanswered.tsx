import type { ReactNode } from "react";
import { useHeard } from "../api/clock";
import { useSettings } from "../api/settings";

// What a page says while it has nothing to show. `unknown` is given once a server has said that there is no such thing.
// Before the first answer it asks what the console has heard and not the query's own error, which goes
// away each time the page asks again.
export function Unanswered({ unknown }: { unknown?: ReactNode }) {
  const { failed } = useHeard();
  const { updates } = useSettings();
  if (unknown) return <p className="sheet empty">{unknown}</p>;
  if (!failed) return <p className="note">Waiting for the first answer.</p>;
  return (
    <p className="note">
      No server has answered yet.{" "}
      {updates ? "The page keeps asking." : "Updates are paused, so the page does not ask again."}
    </p>
  );
}
