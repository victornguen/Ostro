import { create } from "@bufbuild/protobuf";
import { expect, test } from "vitest";
import { TaskLogSchema } from "../gen/console_pb";
import { type Asked, HELD, heldBytes, isLive, type Log, logText, taken } from "./log";

const encode = (text: string) => new TextEncoder().encode(text);
const answer = (text: string | Uint8Array, first: number, next: number, more: object = {}) =>
  create(TaskLogSchema, { text: typeof text === "string" ? encode(text) : text, first, next, ...more });
const NEWEST: Asked = { case: undefined };
const from = (value: number): Asked => ({ case: "from", value });
const before = (value: number): Asked => ({ case: "before", value });
const HOW = { drops: true, over: false, at: 1000 };
const KEEPS = { ...HOW, drops: false };

// Takes each answer in, asked for as the page would ask: the newest first, then from where the last one ended.
function follow(...answers: (string | Uint8Array | [string | Uint8Array, object])[]): Log {
  let log: Log | undefined;
  for (const [index, each] of answers.entries()) {
    const [text, more] = Array.isArray(each) ? each : [each, {}];
    const next = (log?.next ?? 0) + (text.length ? 1 : 0);
    log = taken(log, answer(text, log?.next ?? 0, next, more), index ? from(log?.next ?? 0) : NEWEST, HOW);
  }
  return log as Log;
}

test("what comes after is put after, and the next number is asked for", () => {
  const first = taken(undefined, answer("a\nb\n", 3, 5), NEWEST, HOW) as Log;
  expect([logText(first), first.next, first.moved, first.parts[0].from]).toStrictEqual(["a\nb\n", 5, true, 3]);
  const second = taken(first, answer("c\n", 5, 6), from(5), HOW) as Log;
  expect([logText(second), second.next]).toStrictEqual(["a\nb\nc\n", 6]);
  // What is shown already is the same object, so the page leaves its text alone.
  expect(second.parts[0]).toBe(first.parts[0]);
});

test("nothing is taken from the numbers of an empty answer", () => {
  const log = follow("a\n");
  const later = taken(log, answer("", 0, 0), from(1), HOW) as Log;
  expect([later.next, later.moved, later.ended, later.parts]).toStrictEqual([1, false, false, log.parts]);
});

test("an answer to a question that is no longer asked changes nothing", () => {
  const log = follow("a\n");
  expect(taken(log, answer("z\n", 7, 8), from(7), HOW)).toBe(log);
  expect(taken(log, answer("z\n", 7, 8), before(8), HOW)).toBe(log);
  expect(taken(log, answer("z\n", 0, 1), NEWEST, HOW)).toBe(log);
});

test("earlier text is put before, and an empty answer for it is the beginning", () => {
  const log = taken(undefined, answer("c\n", 2, 3), NEWEST, HOW) as Log;
  const more = taken(log, answer("b\n", 1, 2), before(2), HOW) as Log;
  expect([logText(more), more.next, more.top]).toStrictEqual(["b\nc\n", 3, false]);
  const all = taken(more, answer("a\n", 0, 1), before(1), HOW) as Log;
  expect([logText(all), all.top]).toStrictEqual(["a\nb\nc\n", true]);
  const none = taken(log, answer("", 0, 0), before(2), HOW) as Log;
  expect([logText(none), none.next, none.top]).toStrictEqual(["c\n", 3, true]);
});

test("earlier text says nothing of when the newest lines were read", () => {
  const log = taken(undefined, answer("c\n", 2, 3), NEWEST, HOW) as Log;
  const later = { ...HOW, at: 9000 };
  expect((taken(log, answer("b\n", 1, 2), before(2), later) as Log).at).toBe(1000);
  expect((taken(log, answer("", 2, 2), before(2), later) as Log).at).toBe(1000);
  expect((taken(log, answer("", 3, 3), from(3), later) as Log).at).toBe(9000);
});

test("a character split between two answers is one character, read forwards or backwards", () => {
  const whole = "héllo ☃ 𝄞\n";
  const bytes = encode(whole);
  for (let at = 1; at < bytes.length; at++) {
    const [left, right] = [bytes.slice(0, at), bytes.slice(at)];
    expect(logText(follow(left, right))).toBe(whole);
    const later = taken(undefined, answer(right, 1, 2), NEWEST, HOW) as Log;
    expect(logText(later)).not.toContain("\ufffd");
    expect(logText(taken(later, answer(left, 0, 1), before(1), HOW) as Log)).toBe(whole);
  }
});

test("however the answers are cut, and whichever way they are read, the text is the same", () => {
  const bytes = encode(
    "é☃𝄞 \x1b[31mred\x1b[0m \x1b]0;a title\x07\x1b]8;;http://x\x1b\\link\x1bP q\x1b\\\r\n10%\r20%\r30%\ncopied 10% more\rcopied 50%\r\nend\x1b",
  );
  const whole = (ended: boolean) => logText(follow([bytes, { ended }]));
  // The number of an answer is its place among them.
  const part = (cuts: number[], index: number) => answer(bytes.slice(cuts[index], cuts[index + 1]), index, index + 1);
  const forwards = (cuts: number[], log: Log | undefined, ...rest: number[]) => {
    let held = log;
    for (const index of rest) held = taken(held, part(cuts, index), held ? from(index) : NEWEST, HOW);
    return held as Log;
  };
  const backwards = (cuts: number[], log: Log | undefined, ...rest: number[]) => {
    let held = log;
    for (const index of rest) held = taken(held, part(cuts, index), held ? before(index + 1) : NEWEST, HOW);
    return held as Log;
  };
  const different: string[] = [];
  for (let first = 1; first < bytes.length; first++) {
    for (let second = first + 1; second < bytes.length; second++) {
      const cuts = [0, first, second, bytes.length];
      const ahead = forwards(cuts, undefined, 0, 1, 2);
      // As after Show earlier dropped the newest, and after following dropped the oldest.
      const shorn = { ...ahead, parts: ahead.parts.slice(0, 2), next: 2 };
      const cropped = { ...ahead, parts: ahead.parts.slice(1) };
      const ways = {
        forwards: ahead,
        backwards: backwards(cuts, undefined, 2, 1, 0),
        "newest dropped and read again": forwards(cuts, shorn, 2),
        "oldest dropped and read again": backwards(cuts, cropped, 0),
      };
      for (const [way, log] of Object.entries(ways)) {
        if (logText(log) !== whole(false)) different.push(`${first},${second} ${way}: ${JSON.stringify(logText(log))}`);
      }
      // The end may be told with the last text, or after it.
      const closed = taken(ahead, answer("", 3, 3, { ended: true }), from(3), HOW) as Log;
      if (logText(closed) !== whole(true)) different.push(`${first},${second} ended late`);
    }
  }
  expect(different.slice(0, 5)).toStrictEqual([]);
});

test("bytes that are not UTF-8 show as a mark, and so does a character that the end cuts off", () => {
  expect(logText(follow(new Uint8Array([0x61, 0xff, 0x62])))).toBe("a\ufffdb");
  const half = new Uint8Array([0x61, 0xe2]);
  // More may come, so the half is waited for; once the end is stored it shows as cut off.
  expect(logText(follow(half))).toBe("a");
  expect(logText(follow([half, { ended: true }]))).toBe("a\ufffd");
  expect(logText(follow(half, ["", { ended: true }]))).toBe("a\ufffd");
});

test("colour, title and other string sequences are taken out, also long ones that two answers share", () => {
  expect(logText(follow("\x1b[1;31mred\x1b[0m \x1b]0;a title\x07\x1b]8;;http://x\x1b\\link\x1bc\n"))).toBe(
    "red link\n",
  );
  expect(logText(follow("a\x1bP1;2|body\x1b\\b\x1b_apc\x07c\x1b^pm\x1b\\d\x1bXsos\x1b\\e\n"))).toBe("abcde\n");
  const link = `\x1b]8;;http://example.invalid/${"q".repeat(3000)}\x1b\\`;
  expect(logText(follow(`see ${link.slice(0, 2000)}`, `${link.slice(2000)}here\n`))).toBe("see here\n");
});

test("a line that a carriage return writes anew shows as written last, also over two answers", () => {
  expect(logText(follow("10%\r20%\r30%\ndone\r\n"))).toBe("30%\ndone\n");
  expect(logText(follow("10%\r", "20%\r", "30%"))).toBe("30%");
  expect(logText(follow("kept\n10%", "\r20%", " more\n"))).toBe("kept\n20% more\n");
});

test("control characters, and those that reorder text, show as a mark that does nothing", () => {
  expect(logText(follow("a\x00b\x07c\x7f\x85\td\u202ee\u2066f\n"))).toBe(
    "a\ufffdb\ufffdc\ufffd\ufffd\td\ufffde\ufffdf\n",
  );
});

// Over 2 MiB in three.
const big = (letter: string) => `${letter.repeat(HELD / 2 - 1)}\n`;
const froms = (log: Log) => log.parts.map((part) => part.from);

test("what is over 2 MiB goes from the top while the newest lines are followed", () => {
  const two = follow(big("a"), big("b"));
  expect(heldBytes(two)).toBe(HELD);
  const followed = taken(two, answer(big("c"), 2, 3), from(2), HOW) as Log;
  expect([froms(followed), followed.top, followed.behind, followed.next]).toStrictEqual([[1, 2], false, false, 3]);
});

test("what does not fit beside a reader elsewhere is not taken: the window is no longer at the newest lines", () => {
  const two = follow(big("a"), big("b"));
  const kept = taken(two, answer("c\n", 2, 3), from(2), KEEPS) as Log;
  expect([kept.parts, kept.next, kept.behind, kept.moved, isLive(kept)]).toStrictEqual([
    two.parts,
    2,
    true,
    false,
    false,
  ]);
  // Asked for by hand it is taken, and only an answer that brings nothing more says that the newest are shown.
  const later = taken(kept, answer("c\n", 2, 3), from(2), HOW) as Log;
  expect([froms(later), later.behind, later.next]).toStrictEqual([[1, 2], true, 3]);
  const newest = taken(later, answer("", 3, 3), from(3), HOW) as Log;
  expect([newest.behind, isLive(newest)]).toStrictEqual([false, true]);
});

test("what earlier text puts over 2 MiB goes from the bottom, and the window stands off the newest lines", () => {
  const log = follow(big("a"));
  const held = { ...log, parts: [{ ...log.parts[0], from: 2, to: 3 }], next: 3, ended: true };
  const two = taken(held, answer(big("b"), 1, 2), before(2), HOW) as Log;
  expect([two.ended, two.behind]).toStrictEqual([true, false]);
  const three = taken(two, answer(big("c"), 0, 1), before(1), HOW) as Log;
  expect([froms(three), three.next, three.ended, three.behind, isLive(three)]).toStrictEqual([
    [0, 1],
    2,
    false,
    true,
    false,
  ]);
  // An answer that reaches the end shows it.
  const back = taken(three, answer("c\n", 2, 3, { ended: true }), from(2), HOW) as Log;
  expect([back.ended, back.behind]).toStrictEqual([true, false]);
  // One that brings nothing while the stored end is not reached says nothing.
  expect((taken(three, answer("", 2, 2, { bytes: 9n }), from(2), HOW) as Log).behind).toBe(true);
});

test("the end, its size and the cut are kept, and an attempt long over that gives nothing more is given up", () => {
  const log = follow(["a\n", { cut: true, bytes: 9n }]);
  expect([log.cut, log.size, log.ended, log.lost, log.at]).toStrictEqual([true, 9n, false, false, 1000]);
  expect((taken(log, answer("", 1, 1), from(1), HOW) as Log).size).toBe(9n);
  const over = { ...HOW, over: true };
  const none = follow("a\n");
  // Text that still arrives is no reason to give up.
  expect((taken(none, answer("b\n", 1, 2), from(1), over) as Log).lost).toBe(false);
  expect((taken(none, answer("", 1, 1), from(1), over) as Log).lost).toBe(true);
  expect((taken(none, answer("", 1, 1), from(1), HOW) as Log).lost).toBe(false);
  expect((taken(none, answer("", 1, 1, { ended: true }), from(1), over) as Log).lost).toBe(false);
  expect((taken(undefined, answer("", 0, 0), NEWEST, over) as Log).lost).toBe(true);
});

test("an end that is stored and not reached is asked for at once, and is no reason to give up", () => {
  const log = follow("a\n");
  const behind = taken(log, answer("", 1, 1, { bytes: 9n }), from(1), { ...HOW, over: true }) as Log;
  expect([behind.moved, behind.lost, behind.next]).toStrictEqual([true, false, 1]);
});
