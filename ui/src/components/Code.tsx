// The source of a task's function as it was published with the version: the text, with numbers to its lines, and in
// words why there is none.
import { Code, ConnectError } from "@connectrpc/connect";
import { useQuery } from "@tanstack/react-query";
import { useEffect, useRef, useState } from "react";
import { serverWords, sourceQuery } from "../api/client";
import { shortVersion } from "../api/flow";
import { sentence } from "../api/remark";
import type { TaskSpec } from "../gen/console_pb";
import { Copy } from "./Copy";
import { Button } from "./ui/button";

// What stands in place of the text, and whether asking again can help. By the call's code, in the console's own words.
// Only a call that may be answered another time is quoted: the server alone knows whether the store was silent, refused
// it, or had no place for the read.
function noSource(error: Error): { words: string; again?: boolean } {
  const { code } = ConnectError.from(error);
  // Of a hash that could not name a source none was ever stored.
  if (code === Code.NotFound || code === Code.InvalidArgument) {
    return { words: "This version was published without its source." };
  }
  if (code === Code.FailedPrecondition)
    return { words: "This server has no object storage, so it cannot show source." };
  if (code === Code.DataLoss) return { words: "What the store holds as this source is damaged, so it is not shown." };
  // What is left is UNAVAILABLE, from the server or from nobody.
  const said = serverWords(error);
  const words = said ? sentence(`The source cannot be shown: ${said}`) : "The call for the source got no answer.";
  return { words, again: true };
}

// Characters that change the order in which text is drawn: with them code can read as other than what runs.
const REORDERS = /[\u202A-\u202E\u2066-\u2069]/;

// The numbers are drawn by the stylesheet from an attribute, so that no selection and no copy has them. However many
// the lines, they and the text are one node each: a long source adds no element.
// Every line is laid out: draw them in parts if sources much over the server's 1 MiB are ever let in.
function Text({ text, name, focused }: { text: string; name: string; focused: boolean }) {
  const lines = text.split("\n").length - (text.endsWith("\n") ? 1 : 0);
  const numbers = Array.from({ length: lines }, (_, before) => before + 1).join("\n");
  const box = useRef<HTMLDivElement>(null);
  // What "Try again" asked for has come and taken the button away. The focus it held goes to the text, unless the
  // reader has moved it on since.
  useEffect(() => {
    if (focused && document.activeElement === document.body) box.current?.focus({ preventScroll: true });
  }, [focused]);
  return (
    // biome-ignore lint/a11y/useSemanticElements: a section would lose the line breaks
    // biome-ignore lint/a11y/noNoninteractiveTabindex: the keyboard scrolls what has the focus
    <div ref={box} className="code-text" role="region" aria-label={name} tabIndex={0}>
      <div className="code-lines">
        <span className="code-numbers" data-lines={numbers} aria-hidden="true" />
        <pre>{text}</pre>
      </div>
    </div>
  );
}

export function TaskCode({ spec: { id, entrypoint, codeHash } }: { spec: TaskSpec }) {
  const answer = useQuery(sourceQuery(codeHash));
  // While it is asked again a query without an answer forgets why, and the button must not leave from under the focus.
  const [held, setHeld] = useState<Error>();
  if (answer.error && answer.error !== held) setHeld(answer.error);
  const [retried, setRetried] = useState(false);
  const text = answer.data?.text;
  const failed = text === undefined ? (answer.error ?? held) : undefined;
  const no = failed && noSource(failed);
  const again = () => {
    if (answer.isFetching) return;
    setRetried(true);
    void answer.refetch();
  };
  return (
    <>
      <div className="code">
        <div className="code-head">
          <span className="mono entry">{entrypoint}</span>
          <span className="mono hash" title={`SHA-256 ${codeHash}`}>
            <span className="sr-only">source hash </span>
            {shortVersion(codeHash)}
          </span>
          {text !== undefined && <Copy text={text} what={`the source of ${id}`} />}
        </div>
        {text !== undefined ? (
          <Text text={text} name={`Source of ${id}`} focused={retried} />
        ) : (
          <div className="code-note">
            <p role="status">{no ? no.words : "Waiting for the source."}</p>
            {no?.again && (
              <Button aria-disabled={answer.isFetching} className="aria-disabled:opacity-60" onClick={again}>
                {answer.isFetching ? "Trying again" : "Try again"}
              </Button>
            )}
          </div>
        )}
      </div>
      {text !== undefined && REORDERS.test(text) && (
        <p className="code-warning">
          This source has characters that change the order in which text is drawn, so it may not read as it runs.
        </p>
      )}
      {!no && <p className="code-aside">The function as published with this version. What it calls is not shown.</p>}
    </>
  );
}
