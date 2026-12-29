// What a task runs. Of a Python task the source of its function as it was published with the version: the text, with
// numbers to its lines, and in words why there is none. Of a command task its command.
import { Code, ConnectError } from "@connectrpc/connect";
import { useQuery } from "@tanstack/react-query";
import { useEffect, useRef, useState } from "react";
import { serverWords, sourceQuery } from "../api/client";
import { type Command, commandLine } from "../api/command";
import { shortVersion } from "../api/flow";
import { PROJECT } from "../api/project";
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
// Control characters, but for the line feed: the others do not show, are copied, and a terminal may act on them.
const CONTROLS = /[^\P{Cc}\n]/u;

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

// The command as a shell would take it, in the box that a Python task has its source in. It is known at once and wraps.
export function TaskCommand({ spec: { id, inputs, outputs }, read }: { spec: TaskSpec; read: Command | "older" }) {
  if (read === "older") {
    return (
      <p className="code-warning">
        This task was compiled by an older SDK, which did not say where its command runs. Workers refuse it until its
        flow is compiled and published again.
      </p>
    );
  }
  const { command, image } = read;
  const line = commandLine(command);
  // Only what the task declares is said of files and a manifest, and no worker is spoken of that would run an image.
  const files =
    inputs.length > 0
      ? `Its inputs arrive as files${outputs.length > 0 ? " and it answers with a manifest" : ""}.`
      : outputs.length > 0 && "It answers with a manifest.";
  const listed =
    image === undefined &&
    `A worker runs it only if its operator lists the program in ${PROJECT.toUpperCase()}_COMMANDS.`;
  const aside = [files, listed].filter(Boolean).join(" ");
  return (
    <>
      <div className="code">
        <div className="code-head">
          <span className="entry">
            {image === undefined ? (
              "Runs in the pool's image"
            ) : image === "" ? (
              "Image with no name"
            ) : (
              <>
                Image <span className="mono">{image}</span>
              </>
            )}
          </span>
          <Copy text={line} what={`the command of ${id}`} />
        </div>
        <pre className="command-line">{line}</pre>
      </div>
      {REORDERS.test(line) && (
        <p className="code-warning">
          This command has characters that change the order in which text is drawn, so it may not read as it runs.
        </p>
      )}
      {CONTROLS.test(line) && (
        <p className="code-warning">
          This command has control characters, which do not show here and which a terminal may act on.
        </p>
      )}
      {image !== undefined && (
        <p className="code-warning">
          It names an image of its own, which this build's workers cannot run: they refuse it.
        </p>
      )}
      {aside && <p className="code-aside">{aside}</p>}
    </>
  );
}
