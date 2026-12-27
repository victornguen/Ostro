// Development only: what attempts printed, as a server reads it from object storage. An attempt that runs prints a line
// a second. `localStorage.log = "long"` is a log of 40,000 lines, over what the page holds; `"cut"` one of which only the
// first part was kept; `"odd"` one with colour codes, a progress bar, bytes that are not UTF-8, what looks like a page
// and a line without a space; `"empty"` an attempt that printed nothing; `"none"` one of which nothing is stored, and
// `"endless"` one whose end never comes. `"off"` is a node without object storage, `"silent"` one whose store does not
// answer (of a running attempt, after its first lines), and `"damaged"` one whose stored log cannot be a log.
import { Code, ConnectError } from "@connectrpc/connect";
import { TaskState } from "../gen/console_pb";
import { SAYS } from "../test/says";

const LOADED = Date.now();
const encode = (text: string) => new TextEncoder().encode(text);
const many = (count: number, line: (index: number) => string) =>
  Array.from({ length: count }, (_, index) => `${line(index)}\n`).join("");

function chunksOf(mode: string | null, task: string, attempt: number, live: boolean, failed: boolean): Uint8Array[] {
  const said = (line: string) => `[nightly-0300/1/${task} attempt ${attempt}] ${line}`;
  if (mode === "empty" || mode === "none") return [];
  if (mode === "long") {
    return Array.from({ length: 40 }, (_, chunk) =>
      encode(many(1000, (index) => said(`row ${chunk * 1000 + index}: matched ${(index * 37) % 991} products`))),
    );
  }
  if (mode === "odd") {
    return [
      encode(`\x1b[32mINFO\x1b[0m connected to the warehouse\r\n\x1b[1;31mERROR\x1b[0m one row was refused\n`),
      encode("copying   0%\rcopying  40%\rcopying 100% of 12,000 rows\n"),
      new Uint8Array([...encode("a word in another encoding: caf"), 0xe9, ...encode(", then a bell \x07\n")]),
      encode('<img src=x onerror="alert(1)"> <script>no()</script>\n'),
      encode(`${"0123456789abcdef".repeat(60)}\n`),
    ];
  }
  const lines = [said(`${task}(21)`), "2026-12-27 03:12:04,120 INFO demo: reading the stock file"];
  if (failed) {
    lines.push(
      "Traceback (most recent call last):",
      '  File "/srv/flows/demo.py", line 33, in flaky',
      '    raise RuntimeError("the first attempt fails on purpose")',
      "RuntimeError: the first attempt fails on purpose",
    );
  }
  if (mode === "cut") {
    lines.push(many(30, (index) => said(`row ${index}`)).trimEnd());
    lines.push("[the log is longer than 16 MiB: the rest was not kept]");
  }
  if (live) {
    const seconds = Math.floor((Date.now() - LOADED) / 1000);
    lines.push(...Array.from({ length: seconds }, (_, index) => said(`batch ${index + 1} of ${task} done`)));
  }
  return lines.map((line) => encode(`${line}\n`));
}

type Asked = { task: string; attempt: number; where: { case?: "from" | "before"; value?: number } };
type Row = { state?: TaskState; attempt?: number };

export function taskLog({ task, attempt, where }: Asked, row?: Row) {
  const mode = localStorage.getItem("log");
  if (mode === "off") {
    throw new ConnectError("this server has no object storage, so it has no logs", Code.FailedPrecondition, SAYS);
  }
  if (mode === "damaged") {
    throw new ConnectError("what is stored as this attempt's log is damaged", Code.DataLoss, SAYS);
  }
  const running = row?.state === TaskState.RUNNING || row?.state === TaskState.CANCELLING;
  const live = running && row?.attempt === attempt;
  // Of a running attempt the first lines come, and no more after them.
  if (mode === "silent" && (!live || where.case !== undefined)) {
    throw new ConnectError("the store did not answer", Code.Unavailable, SAYS);
  }
  const chunks = chunksOf(mode, task, attempt, live, attempt < (row?.attempt ?? 0));
  const ended = !live && mode !== "endless" && mode !== "none";
  // As a server answers: whole chunks, 64 and 1 MiB of them at most.
  const size = (from: number, to: number) => chunks.slice(from, to).reduce((sum, chunk) => sum + chunk.length, 0);
  const at = where.value ?? 0;
  let first = where.case === "from" ? Math.min(at, chunks.length) : (where.value ?? chunks.length);
  let next = first;
  if (where.case === "from") {
    while (next < chunks.length && next - first < 64 && size(first, next + 1) <= 1 << 20) next++;
  } else {
    while (first > 0 && next - first < 64 && size(first - 1, next) <= 1 << 20) first--;
  }
  const text = new Uint8Array(size(first, next));
  chunks.slice(first, next).reduce((from, chunk) => {
    text.set(chunk, from);
    return from + chunk.length;
  }, 0);
  return {
    text,
    first: text.length ? first : at,
    next: text.length ? next : at,
    ended: ended && next >= chunks.length,
    cut: mode === "cut",
    bytes: ended ? BigInt(size(0, chunks.length)) : 0n,
  };
}
