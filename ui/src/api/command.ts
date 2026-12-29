// What a command task runs, as its entrypoint says it (docs/adr/0020-command-tasks.md).
import type { TaskSpec } from "../gen/console_pb";

// `image`: of its own. Without one the command runs in the pool's image.
export type Command = { command: string[]; image?: string };

// A JSON escape can write half of a surrogate pair, which the worker takes for no text.
const isText = (value: unknown): value is string => typeof value === "string" && !/\p{Surrogate}/u.test(value);

// What the worker takes for a command, and nothing more (`command_refused` in crates/agent/src/agent.rs): it goes by the
// first character, and an image that is written is one, empty or not.
// "older": the bare array of an earlier SDK, which did not say where the command runs. Undefined: not a command that is
// known here, and a Python task's entrypoint is never one.
export function readCommand({
  kind,
  entrypoint,
}: Pick<TaskSpec, "kind" | "entrypoint">): Command | "older" | undefined {
  if (kind !== "container") return undefined;
  if (entrypoint.startsWith("[")) return "older";
  if (!entrypoint.startsWith("{")) return undefined;
  let written: Record<string, unknown>;
  try {
    written = JSON.parse(entrypoint);
  } catch {
    return undefined;
  }
  const { command, image, ...others } = written;
  if (Object.keys(others).length > 0) return undefined;
  if (!Array.isArray(command) || command.length === 0 || !command.every(isText)) return undefined;
  if (image !== undefined && !isText(image)) return undefined;
  // JSON.parse keeps the last of a repeated key, and the worker refuses the whole. Nothing that came this far holds an
  // object inside, so each string that a colon follows is a key as it was written.
  const keys = entrypoint.match(/"(?:[^"\\]|\\.)*"\s*:?/g)?.filter((token) => token.endsWith(":"));
  if (keys?.length !== Object.keys(written).length) return undefined;
  return image === undefined ? { command } : { command, image };
}

const PLAIN = /^[A-Za-z0-9_@%+=:,./-]+$/;

// The words as one line that a POSIX shell reads back as the same words. Quoted also where a plain word would read as
// something else: zsh expands one that begins with `=`, and a first word that holds `=` is taken for an assignment.
export const commandLine = (words: string[]): string =>
  words
    .map((word, at) => {
      const plain = PLAIN.test(word) && !word.startsWith("=") && !(at === 0 && word.includes("="));
      return plain ? word : `'${word.replaceAll("'", "'\\''")}'`;
    })
    .join(" ");

// The kind that the pages say of a task, on a plate, in the settings and in the table, and the line of one whose command
// is read.
export function declaredAs(spec: Pick<TaskSpec, "kind" | "entrypoint">): { kind: string; line?: string } {
  const read = readCommand(spec);
  return typeof read === "object" ? { kind: "command", line: commandLine(read.command) } : { kind: spec.kind };
}
