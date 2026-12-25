import { Link } from "@tanstack/react-router";
import type { RunRow } from "../gen/console_pb";
import { middle } from "./shape";
import { cn } from "./ui/cn";

// `most`: on a narrow page a key longer than this is written cut, where the styles ask for it.
type Props = { row: Pick<RunRow, "run" | "flow" | "key">; ofFlow?: boolean; most?: number };

// A run by its flow and key, as every table and the clock name it; on one flow's page (`ofFlow`) the key alone is its
// name. The title is for a name cut short.
export function RunLink({ row: { run, flow, key }, ofFlow, most }: Props) {
  const short = most === undefined ? key : middle(key, most);
  const cut = short !== key;
  return (
    <Link className="run-link" to="/runs/$run" params={{ run }} title={`${flow} ${key}`}>
      {!ofFlow && (
        <>
          <span className="flow">{flow}</span>{" "}
        </>
      )}
      <span className={cn("key", ofFlow && "is-name", cut && "is-cut")}>{key}</span>
      {cut && (
        <span className="key-cut" aria-hidden="true">
          {short}
        </span>
      )}
    </Link>
  );
}
