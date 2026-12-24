import { useHeard } from "../api/clock";
import { useSettings } from "../api/settings";

// What a page says before its first answer. It asks what the console has heard and not the query's own error, which goes
// away each time the page asks again.
export function Unanswered() {
  const { failed } = useHeard();
  const { updates } = useSettings();
  if (!failed) return <p className="note">Waiting for the first answer.</p>;
  return (
    <p className="note">
      No server has answered yet.{" "}
      {updates ? "The page keeps asking." : "Updates are paused, so the page does not ask again."}
    </p>
  );
}
