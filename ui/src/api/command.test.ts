import { describe, expect, test } from "vitest";
import { commandLine, readCommand } from "./command";

const read = (entrypoint: string, kind = "container") => readCommand({ kind, entrypoint });

describe("a command task's entrypoint", () => {
  test("is read with and without an image of its own", () => {
    expect(read('{"command": ["run", "--all"]}')).toStrictEqual({ command: ["run", "--all"] });
    expect(read('{"image": "img:1", "command": ["run"]}')).toStrictEqual({ command: ["run"], image: "img:1" });
  });

  // The worker goes by what is there, not by what a compiler would write: an empty word, and an image that is no name.
  test("is read with an empty word, and with an empty image as an image", () => {
    expect(read('{"command": [""]}')).toStrictEqual({ command: [""] });
    expect(read('{"image": "", "command": ["run"]}')).toStrictEqual({ command: ["run"], image: "" });
  });

  test("is read with colons and quotes inside its values, which are no keys", () => {
    const written = { image: 'r:1 "a": b', command: ["a:b", '"command": [', "k\\", ":"] };
    expect(read(JSON.stringify(written))).toStrictEqual(written);
  });

  // JSON.parse keeps the last of them, and the worker refuses the whole.
  test.each([
    ['{"command": ["rm"], "command": ["ok"]}'],
    ['{"image": "a", "command": ["ok"], "image": "b"}'],
    ['{"com\\u006dand": ["rm"], "command" : ["ok"]}'],
  ])("is not read from a repeated key: %s", (entrypoint) => {
    expect(read(entrypoint)).toBeUndefined();
  });

  test("is of the older form where it starts as an array does", () => {
    expect(read('["run", "--all"]')).toBe("older");
    expect(read('["run"')).toBe("older");
  });

  test.each([
    ["registry/publish"],
    ['{"command": ["run"'],
    ['{"command": ["run", 2]}'],
    ['{"command": []}'],
    ['{"command": "run"}'],
    ['{"image": null, "command": ["run"]}'],
    ['{"image": 1, "command": ["run"]}'],
    ['{"command": ["run"], "env": {}}'],
    [' {"command": ["run"]}'],
    [' ["run"]'],
    // Half of a surrogate pair is no text, and the worker refuses it.
    ['{"command": ["\\ud800"]}'],
    ["null"],
    ["7"],
    [""],
  ])("is not read from %s", (entrypoint) => {
    expect(read(entrypoint)).toBeUndefined();
  });

  test("is not looked for in a Python task", () => {
    expect(read('{"command": ["run"]}', "python")).toBeUndefined();
    expect(read('["run"]', "python")).toBeUndefined();
  });
});

test.each([
  [["run", "--to=a/b.json", "x_%+:,@"], "run --to=a/b.json x_%+:,@"],
  [["daily summary"], "'daily summary'"],
  [["it's"], "'it'\\''s'"],
  [["run", ""], "run ''"],
  [["$HOME"], "'$HOME'"],
  [["café"], "'café'"],
  [["a\nb", "~", "*"], "'a\nb' '~' '*'"],
  [["`id`"], "'`id`'"],
  [["a\tb"], "'a\tb'"],
  [['a"b'], "'a\"b'"],
  [["a\\b"], "'a\\b'"],
  // zsh expands a word that begins with `=`, and a shell takes a first word that holds one for an assignment.
  [["run", "=ls"], "run '=ls'"],
  [["A=1", "printenv", "A=1"], "'A=1' printenv A=1"],
])("the words %j are written for a shell", (words, line) => {
  expect(commandLine(words)).toBe(line);
});
