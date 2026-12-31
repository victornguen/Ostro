# 0027. The documentation site

Status: accepted, 2026-12-31.

What the system does and how it works was told in the README, in these records and in the evidence. That serves whoever
builds it. Whoever wants to know what it is, or to write a first flow, had no place to begin, and nothing was in Russian.

## Decision

A static site in `website/`, built by VitePress 1.6.4, in English at `/` and in Russian at `/ru/`. It is built and
served on one's own machine (`npm ci && npm run build && npm run preview`, <http://127.0.0.1:7490>), and published to
GitHub Pages.

**What it holds.** A home page, "How it works", a quick start, and four sections: Learn (the ideas, in reading order),
Guides (one task each), Reference (every name of the SDK and of the test kit, every command, every setting, every kind
of fact) and Internals (the guarantees, the measurements, the comparison with Airflow, the decisions, what is not
built). A fact has one home page and the others link to it.

**Where its statements come from.** From the code, these records and `docs/evidence`, read at the time of writing. A
number is on the site only if it is in `docs/evidence`, and it carries its conditions. The code on its pages was
compiled or run as shown. Each page was checked against the sources after it was written, the reference pages entry
by entry against the code.

**Diagrams are the site's own.** They are Vue components with SVG and CSS, and the Web Animations API where an order
of events is stepped through; no animation or chart library. The diagram of a run folds the same facts that the
example prints, and a test holds that (`journal.test.ts`). Each diagram has a text that says the same, stands still
when scripts are off, and stops moving under "Motion: reduced", which the reader sets and which starts from the
system's own setting.

**Russian is written from the checked English** and then edited as Russian. Code, commands, names and the anchors of
reference entries are the same in both, so a link works in either. A test holds what a program can: that each page is
there in both languages with the same code, the same diagrams and as many headings (`parity.test.ts`).

**It asks no other host for anything.** The typefaces (Geist and Geist Mono, OFL-1.1) are served from the site, as in
the console (0015). There are no analytics, embeds or remote images. The search is the framework's local one, an index
built with the site.

**The working name is typed once**, in `website/project.ts`; the pages say `%product%`.

**Licences as elsewhere.** `scripts/check_npm_licenses.py` reads the site's lockfile as it reads the console's. The
framework brings a set of brand icons under CC0-1.0, which is not on the list and which the site does not use: an
empty package of that name stands in for it (`website/stubs/no-brand-icons`), by an override in `package.json`.
Starlight was the other candidate; its image library ships binaries under the LGPL.

**CI builds it** (the job `website`): licences, the two tests, and the build, which fails on a link to a page that is
not there and when the framework rewords one of the six labels that the site translates by replacing them.

**Published from the default branch.** The workflow `pages` runs when `website/` changes there: the licence check,
the tests and the build as in CI, then the built pages go to GitHub Pages. They are served under the repository's
name, so the build takes its base path from `DOCS_BASE`, which the workflow sets from the repository; on one's own
machine it is `/`. Only the deploying job may write to Pages, and it publishes what the job before it built. The actions
are pinned by commit, as in CI. The site itself still asks no other host for anything: it is GitHub that serves it.

## What this costs

- Two languages are kept equal by hand. The test sees a missing page or changed code, not a sentence that drifted.
- The pages say what the code did when they were written. Nothing ties a sentence to the line it describes; the
  reference pages are the first to go stale when a name or a default changes.
- One more lockfile to keep under the licence rule.
- `npm audit` names the framework's bundler, Vite 5 with esbuild 0.21, for its development server (`npm run dev`): a
  page open in the same browser can ask that server for what it serves, and a development server that listens beyond
  the machine can be made to run code. VitePress 1 has no release with a later bundler. So the development
  server binds to 127.0.0.1 and is for whoever edits a page, while they edit, and the site is read from its built pages
  (`preview`), which hold none of that code. The preview takes no address to bind to: it listens on every interface of
  the machine, and serves those pages and nothing else. Nothing in CI runs `npm audit`, for the console either.

## Not done

- Pages per released version: there is no release yet.
- Generating the reference from the code.
