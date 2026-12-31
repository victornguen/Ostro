// node --test website/parity.test.ts
// The two languages are kept equal by hand. This holds what a program can: the same pages, and in each page the same
// code, the same diagrams and as many headings, since those are the parts a translation must not touch.
import assert from "node:assert/strict";
import { readFileSync, readdirSync } from "node:fs";
import { join, relative } from "node:path";
import { test } from "node:test";

const ROOT = import.meta.dirname;
const SKIP = new Set(["node_modules", ".vitepress", "ru", "stubs", "public"]);

function pages(dir: string, top = dir): string[] {
  return readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
    if (entry.isDirectory()) return dir === top && SKIP.has(entry.name) ? [] : pages(join(dir, entry.name), top);
    return entry.name.endsWith(".md") ? [relative(top, join(dir, entry.name))] : [];
  });
}

function parts(text: string) {
  const code = text.match(/^```[\s\S]*?^```/gm) ?? [];
  const prose = text.replace(/^```[\s\S]*?^```/gm, "");
  return {
    code,
    diagrams: prose.match(/^<[A-Z][A-Za-z]*\b[^>]*\/>$/gm) ?? [],
    headings: (prose.match(/^#{1,6} /gm) ?? []).length,
  };
}

test("each page is there in both languages", () => {
  assert.deepEqual(pages(join(ROOT, "ru")).sort(), pages(ROOT).sort());
});

for (const page of pages(ROOT)) {
  test(`${page} has the same code, diagrams and number of headings in both`, () => {
    const en = parts(readFileSync(join(ROOT, page), "utf8"));
    const ru = parts(readFileSync(join(ROOT, "ru", page), "utf8"));
    assert.deepEqual(ru.code, en.code);
    assert.deepEqual(ru.diagrams, en.diagrams);
    assert.equal(ru.headings, en.headings);
    // A box without a title of its own gets the site's English one.
    assert.doesNotMatch(readFileSync(join(ROOT, "ru", page), "utf8"), /^::: (warning|info|tip|danger|details)$/m);
  });
}
