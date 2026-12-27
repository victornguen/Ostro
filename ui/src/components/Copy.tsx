// A small button beside a value that would otherwise be selected by hand.
import { useEffect, useState } from "react";
import { Button } from "./ui/button";

const SAID = 2000;

// `text` as a function: what is long is put together only when it is asked for.
export function Copy({ text, what }: { text: string | (() => string); what: string }) {
  const [said, setSaid] = useState<"" | "Copied" | "Not copied">("");
  useEffect(() => {
    if (!said) return;
    const timer = setTimeout(() => setSaid(""), SAID);
    return () => clearTimeout(timer);
  }, [said]);
  // ponytail: outside a secure context a browser offers no clipboard; select by hand there.
  if (!navigator.clipboard) return null;
  const name = `Copy ${what}`;
  return (
    <>
      <Button
        className="copy size-6 px-0"
        aria-label={name}
        title={name}
        onClick={() =>
          navigator.clipboard.writeText(typeof text === "string" ? text : text()).then(
            () => setSaid("Copied"),
            () => setSaid("Not copied"),
          )
        }
      >
        <svg viewBox="0 0 14 14" aria-hidden="true" fill="none" stroke="currentColor" strokeWidth="1.5">
          {said === "Copied" ? (
            <path d="M2.5 7.5l3 3 6-7" />
          ) : (
            <path d="M4.5 4.5h7v7h-7zM4.5 9.5h-2v-7h7v2" strokeLinejoin="round" />
          )}
        </svg>
      </Button>
      <span role="status" className={said === "Not copied" ? "copy-failed" : "sr-only"}>
        {said}
      </span>
    </>
  );
}
