// What an attempt printed, as the answers to `GetTaskLog` give it: the window of it that the page holds, its text, and
// whether that window is at the newest lines. All that reads an answer is here.
//
// A log is stored in numbered chunks, and an answer holds whole ones without saying where each begins. So what one
// answer brought is kept and dropped as one, and the numbers that ask for more are those where a part begins or ends.
import { Code, ConnectError } from "@connectrpc/connect";
import type { TaskLog } from "../gen/console_pb";

// The most bytes of a log that the page holds.
export const HELD = 2 * 1024 * 1024;
// How long after an attempt is over its log is asked for without its end: only then does nothing stored mean that
// nothing will be.
export const GIVE_UP_MS = 30_000;

// What the end of a part leaves to the one after it: bytes that begin a character, and a carriage return or an escape
// sequence that is not finished.
type Carry = { tail: Uint8Array; held: string };
// The chunks of one answer, as they are stored.
type Chunks = { from: number; to: number; bytes: Uint8Array };

export type Part = Chunks &
  Carry & {
    // What it was read after, to read it again once the log turns out to end with it.
    was?: Carry;
    // Its lines that are ended, and the one that is not, which a carriage return of the next part may write anew.
    text: string;
    open: string;
    // Its first line wrote anew the one before it.
    overwrites: boolean;
  };

export type Log = {
  // One unbroken run of chunks.
  parts: Part[];
  // The number to ask `from` with.
  next: number;
  // The end is stored and the parts reach it.
  ended: boolean;
  cut: boolean;
  // Of the whole log, once its end is stored.
  size: bigint;
  // When the newest lines were last read, by the servers' clock.
  at: number;
  // An answer said that there is nothing earlier than the parts held.
  top: boolean;
  // There are lines after the window that it does not show, or may be: nothing is asked for it but by hand.
  behind: boolean;
  // The attempt is long over and nothing more came: it is not asked for again.
  lost: boolean;
  // More is there to be asked for at once: the latest answer brought text, or the end is stored and not reached.
  moved: boolean;
};

// Which part was asked for, as the request names it.
export type Asked = { case: "from" | "before"; value: number } | { case: undefined; value?: undefined };

// `drops`: what is too much may go from the top, as the reader follows the newest lines or asked for later ones. `over`:
// the attempt has been over for longer than a log is waited for.
type How = { drops: boolean; over: boolean; at: number };

export const heldBytes = ({ parts }: Pick<Log, "parts">) => parts.reduce((sum, { bytes }) => sum + bytes.length, 0);
export const logText = ({ parts }: Log) => parts.map(({ text, open }) => text + open).join("");
export const hasEarlier = ({ parts, top }: Log) => !top && parts.length > 0 && parts[0].from > 0;
// Whether the log is asked for without the reader asking: its window is at the newest lines, and more may come.
export const isLive = (log?: Log) => !log || !(log.behind || log.ended || log.lost);

// How many bytes at the end are the start of a character that is not all there.
function unfinished(bytes: Uint8Array): number {
  for (let back = 1; back <= Math.min(3, bytes.length); back++) {
    const byte = bytes[bytes.length - back];
    if (byte < 0x80) return 0;
    if (byte >= 0xc0) return back < (byte >= 0xf0 ? 4 : byte >= 0xe0 ? 3 : 2) ? back : 0;
  }
  return 0;
}

// Control sequences (CSI), strings that end with BEL or ST (titles, links and the like) and the shorter escapes.
// biome-ignore lint/suspicious/noControlCharactersInRegex: these are what is looked for
const ESCAPES = /\x1b(?:\[[0-?]*[ -/]*[@-~]|[\]PX^_][^\x07\x1b\n]*(?:\x07|\x1b\\)|[ -/]*[0-~])/g;
// biome-ignore lint/suspicious/noControlCharactersInRegex: these are what is looked for
const UNFINISHED = /(?:\r|\x1b(?:\[[0-?]*[ -/]*|[\]PX^_][^\x07\x1b\n]{0,4096}\x1b?|[ -/]*))$/;
// Control characters, and those that change the order in which text is drawn: each is drawn as a mark.
// biome-ignore lint/suspicious/noControlCharactersInRegex: these are what is looked for
const CONTROLS = /[\x00-\x08\x0b-\x1f\x7f-\x9f\u202a-\u202e\u2066-\u2069]/g;

// What is seen of a line: what was written after its last carriage return. One at its very end is followed by nothing
// and writes nothing away. By hand, as a search for this takes the square of a long line's length.
function written(line: string): string {
  let end = line.length;
  while (end > 0 && line[end - 1] === "\r") end--;
  return line.slice(line.lastIndexOf("\r", end - 1) + 1, end);
}

// The part that these chunks make after what was left over for them. `open`: more may follow. A carriage return writes
// its line anew as on a terminal, where only the last writing of a progress bar is seen.
function read(was: Carry | undefined, { from, to, bytes }: Chunks, open: boolean): Part {
  let all = bytes;
  if (was?.tail.length) {
    all = new Uint8Array(was.tail.length + bytes.length);
    all.set(was.tail);
    all.set(bytes, was.tail.length);
  } else if (!was && from > 0) {
    // What is before the window is not held: the rest of a character begun there is left out.
    let begun = 0;
    while (begun < 3 && (all[begun] & 0xc0) === 0x80) begun++;
    all = all.subarray(begun);
  }
  const half = open ? unfinished(all) : 0;
  let text = (was?.held ?? "") + new TextDecoder().decode(all.subarray(0, all.length - half));
  const held = open ? (UNFINISHED.exec(text)?.[0] ?? "") : "";
  const lines = text
    .slice(0, text.length - held.length)
    .replace(ESCAPES, "")
    .split("\n");
  // Of the first line: whether it wrote anew what was before it.
  const overwrites = lines[0].replace(/(?<!\r)\r+$/, "").includes("\r");
  text = lines.map(written).join("\n").replace(CONTROLS, "\ufffd");
  const end = text.lastIndexOf("\n") + 1;
  return {
    ...{ from, to, bytes, was, overwrites, held },
    text: text.slice(0, end),
    open: text.slice(end),
    tail: all.slice(all.length - half),
  };
}

// Puts a part after the others. One that writes its first line anew writes away the line they leave open, which may
// reach back over several of them.
function add(parts: Part[], part: Part) {
  for (let at = parts.length - 1; part.overwrites && at >= 0; at--) {
    if (parts[at].open) parts[at] = { ...parts[at], open: "" };
    if (parts[at].text) break;
  }
  parts.push(part);
}

// The window of these chunks, read forwards whichever way they were fetched, so that the text is the same either way.
function windowOf(chunks: Chunks[], ended: boolean): Part[] {
  const parts: Part[] = [];
  for (const [index, each] of chunks.entries()) {
    const last = parts.at(-1);
    const carried = last && { tail: last.tail, held: last.held };
    add(parts, read(carried, each, !(ended && index === chunks.length - 1)));
  }
  return parts;
}

// What was held back of a log that turns out to have ended is not going to be finished.
function closed(parts: Part[]): Part[] {
  const last = parts.at(-1);
  if (!last || !(last.tail.length || last.held)) return parts;
  const before = parts.slice(0, -1);
  add(before, read(last.was, last, false));
  return before;
}

// A copy, so that the answer it came in can go.
const chunksOf = ({ text }: TaskLog, from: number, to: number): Chunks => ({ from, to, bytes: text.slice() });

const empty = (next: number, at: number): Log => ({
  parts: [],
  next,
  ended: false,
  cut: false,
  size: 0n,
  at,
  top: false,
  behind: false,
  lost: false,
  moved: false,
});

// The log with the answer to `asked` taken in: unchanged where it answers what is no longer asked, and undefined only
// for such an answer to a log that is not held.
export function taken(log: Log | undefined, answer: TaskLog, asked: Asked, { drops, over, at }: How): Log | undefined {
  // What an end once told stays told.
  const facts = (was: Log) => ({ cut: was.cut || answer.cut, size: answer.bytes || was.size });
  if (asked.case === "before") {
    if (log?.parts[0]?.from !== asked.value) return log;
    // An empty answer's numbers mean nothing: there is nothing earlier.
    if (answer.text.length === 0) return { ...log, ...facts(log), top: true };
    const chunks: Chunks[] = [chunksOf(answer, answer.first, asked.value), ...log.parts];
    let size = answer.text.length + heldBytes(log);
    while (size > HELD && chunks.length > 1) size -= chunks.pop()?.bytes.length ?? 0;
    // Room was made at the newest end.
    const off = chunks.length <= log.parts.length;
    const parts = windowOf(chunks, log.ended && !off);
    const stands = off && { next: parts[parts.length - 1].to, ended: false, behind: true, lost: false, moved: false };
    return { ...log, ...facts(log), parts, top: answer.first === 0, ...stands };
  }
  // Also a second answer for the newest lines, and one for later lines than a window that has moved since.
  if (asked.value !== log?.next) return log;
  const now = log ?? empty(0, at);
  const told = { ...facts(now), at };
  if (answer.text.length === 0) {
    // An end that is stored says that there is more, whatever this answer had of it.
    const more = !answer.ended && answer.bytes > 0n;
    const parts = answer.ended ? closed(now.parts) : now.parts;
    const lost = !answer.ended && !more && over;
    // Nothing more is what says that the window is at the newest lines.
    return { ...now, ...told, parts, ended: answer.ended, behind: more && now.behind, lost, moved: more };
  }
  // What does not fit, while nothing may go for it, is left in the store: the window is no longer at the newest lines.
  if (!drops && heldBytes(now) + answer.text.length > HELD) {
    return { ...now, ...told, ended: false, behind: true, lost: false, moved: false };
  }
  const parts = [...now.parts];
  const last = parts.at(-1);
  const carried = last && { tail: last.tail, held: last.held };
  add(parts, read(carried, chunksOf(answer, answer.first, answer.next), !answer.ended));
  let { top } = now;
  for (let size = heldBytes({ parts }); size > HELD && parts.length > 1; top = false) {
    size -= parts.shift()?.bytes.length ?? 0;
  }
  const behind = now.behind && !answer.ended;
  return {
    ...now,
    ...told,
    parts,
    top,
    next: answer.next,
    ended: answer.ended,
    behind,
    lost: false,
    moved: !answer.ended,
  };
}

// What a failed call says of a log. `final`: the page does not ask again by itself.
export function logFault(error: Error): { code: Code; final: boolean } {
  const { code } = ConnectError.from(error);
  const final = [Code.InvalidArgument, Code.FailedPrecondition, Code.DataLoss].includes(code);
  return { code, final };
}
