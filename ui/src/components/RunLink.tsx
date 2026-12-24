import { Link } from "@tanstack/react-router";
import type { RunRow } from "../gen/console_pb";

// A run by its flow and key, as every table and the clock name it. The title is for a name cut short.
export function RunLink({ row: { run, flow, key } }: { row: Pick<RunRow, "run" | "flow" | "key"> }) {
  return (
    <Link className="run-link" to="/runs/$run" params={{ run }} title={`${flow} ${key}`}>
      <span className="flow">{flow}</span> <span className="key">{key}</span>
    </Link>
  );
}
