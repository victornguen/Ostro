---
name: Console
description: "The orchestrator's console: runs and tasks drawn against a clock, with the recorded reason beside each wait."
colors:
  ground: "light-dark(#eef1f6, #0a111e)"
  sheet: "light-dark(#ffffff, #121b2c)"
  layer: "light-dark(#f7f9fc, #19243a)"
  track: "light-dark(#e2e7ef, #1d2940)"
  raised: "light-dark(#ffffff, #2a3a57)"
  over: "light-dark(#ffffff, #1b2740)"
  ink: "light-dark(#111a28, #e8edf5)"
  ink-2: "light-dark(#455164, #b0bccd)"
  ink-3: "light-dark(#596577, #99a7bc)"
  rule: "light-dark(#e5e9ef, #223048)"
  rule-2: "light-dark(#ccd3dd, #3b4c68)"
  edge: "light-dark(#7f8a9a, #6d7e98)"
  shell: "#0b2a4a"
  shell-rule: "light-dark(#0b2a4a, #1f3a5c)"
  shell-ink: "#ffffff"
  shell-ink-2: "#b9c9dc"
  shell-hover: "#153a61"
  shell-chip: "#1b3d61"
  shell-wait: "#f0be55"
  action: "light-dark(#1d5fd6, #2e6be6)"
  action-ink: "light-dark(#ffffff, #ffffff)"
  action-hover: "light-dark(#174fb6, #2460d8)"
  accent: "light-dark(#1a58c9, #8fb8ff)"
  run: "light-dark(#2467e3, #5b96ff)"
  run-ink: "light-dark(#1a50b4, #a9c8ff)"
  run-soft: "light-dark(#e7effd, #1a2f55)"
  wait: "light-dark(#b07000, #e0a526)"
  wait-ink: "light-dark(#7a4d00, #f3c766)"
  wait-soft: "light-dark(#fcf1da, #392c14)"
  fail: "light-dark(#d6302a, #ff7365)"
  fail-ink: "light-dark(#a81f18, #ffaba2)"
  fail-soft: "light-dark(#fdebe9, #43211f)"
  done: "light-dark(#1a8a4d, #3fbf77)"
  done-ink: "light-dark(#11633a, #84dfa9)"
  done-soft: "light-dark(#e3f4ea, #143527)"
  "off": "light-dark(#6e7988, #8996a9)"
  off-ink: "light-dark(#4c5766, #b7c2d1)"
  off-soft: "light-dark(#ebeef3, #263248)"
  select: "light-dark(#ecf2fd, #1a2946)"
  focus: "light-dark(#0b57d0, #9cc2ff)"
  sheet-edge: "light-dark(transparent, #243350)"
typography:
  headline:
    fontFamily: "\"Geist\", system-ui, sans-serif"
    fontSize: "1.5rem"
    fontWeight: 600
    lineHeight: 1.25
    letterSpacing: "-0.022em"
  title:
    fontFamily: "\"Geist\", system-ui, sans-serif"
    fontSize: "1rem"
    fontWeight: 600
    lineHeight: 1.4
    letterSpacing: "-0.011em"
  body:
    fontFamily: "\"Geist\", system-ui, sans-serif"
    fontSize: "0.875rem"
    fontWeight: 400
    lineHeight: 1.5
  table:
    fontFamily: "\"Geist\", system-ui, sans-serif"
    fontSize: "0.84375rem"
    fontWeight: 400
    lineHeight: 1.4
  meta:
    fontFamily: "\"Geist\", system-ui, sans-serif"
    fontSize: "0.8125rem"
    fontWeight: 400
  badge:
    fontFamily: "\"Geist\", system-ui, sans-serif"
    fontSize: "0.78125rem"
    fontWeight: 500
  label:
    fontFamily: "\"Geist\", system-ui, sans-serif"
    fontSize: "0.75rem"
    fontWeight: 500
  mono:
    fontFamily: "\"Geist Mono\", ui-monospace, monospace"
    fontSize: "0.94em"
    fontWeight: 400
    letterSpacing: "-0.02em"
rounded:
  sm: "6px"
  md: "8px"
  lg: "12px"
spacing:
  cell: "14px"
  gutter: "24px"
  gap: "32px"
  row: "44px"
  section: "36px"
components:
  top-bar:
    backgroundColor: "{colors.shell}"
    textColor: "{colors.shell-ink}"
    height: "52px"
    padding: "0 24px"
  nav-link:
    textColor: "{colors.shell-ink-2}"
    rounded: "{rounded.md}"
    height: "32px"
    padding: "0 11px"
  nav-link-current:
    backgroundColor: "{colors.shell-chip}"
    textColor: "{colors.shell-ink}"
  button-default:
    backgroundColor: "{colors.sheet}"
    textColor: "{colors.ink}"
    rounded: "{rounded.md}"
    height: "32px"
    padding: "0 12px"
  button-default-hover:
    backgroundColor: "{colors.layer}"
  button-primary:
    backgroundColor: "{colors.action}"
    textColor: "{colors.action-ink}"
    rounded: "{rounded.md}"
    height: "32px"
    padding: "0 12px"
  button-primary-hover:
    backgroundColor: "{colors.action-hover}"
  button-danger:
    backgroundColor: "{colors.sheet}"
    textColor: "{colors.fail-ink}"
    rounded: "{rounded.md}"
    height: "32px"
    padding: "0 12px"
  button-danger-hover:
    backgroundColor: "{colors.fail-soft}"
  button-bar:
    textColor: "{colors.shell-ink-2}"
    rounded: "{rounded.md}"
    size: "32px"
  button-bar-hover:
    backgroundColor: "{colors.shell-hover}"
    textColor: "{colors.shell-ink}"
  segmented:
    backgroundColor: "{colors.track}"
    rounded: "{rounded.md}"
    padding: "3px"
  segment:
    textColor: "{colors.ink-2}"
    rounded: "{rounded.sm}"
    height: "26px"
    padding: "0 11px"
  segment-pressed:
    backgroundColor: "{colors.raised}"
    textColor: "{colors.ink}"
  field:
    backgroundColor: "{colors.sheet}"
    textColor: "{colors.ink}"
    rounded: "{rounded.md}"
    height: "32px"
    padding: "0 10px"
  badge:
    rounded: "{rounded.sm}"
    padding: "3px 8px 3px 6px"
  sheet:
    backgroundColor: "{colors.sheet}"
    rounded: "{rounded.lg}"
  table-head:
    backgroundColor: "{colors.layer}"
    textColor: "{colors.ink-3}"
    height: "36px"
  table-row:
    height: "{spacing.row}"
    padding: "0 14px"
  table-row-linked:
    backgroundColor: "{colors.select}"
  plate:
    backgroundColor: "{colors.sheet}"
    textColor: "{colors.ink}"
    rounded: "10px"
    width: "212px"
  menu:
    backgroundColor: "{colors.over}"
    textColor: "{colors.ink}"
    rounded: "{rounded.lg}"
  dialog:
    backgroundColor: "{colors.sheet}"
    textColor: "{colors.ink}"
    rounded: "{rounded.lg}"
    width: "min(520px, calc(100vw - 28px))"
  task-sheet:
    backgroundColor: "{colors.sheet}"
    textColor: "{colors.ink}"
    rounded: "0"
    width: "min(600px, 100vw)"
---

# Design System: Console

## Overview

The console says where every run is and why, and under that draws the same runs against the clock. Time goes from left
to right, one lane to a run or a task, with a line at now. What has happened stands to its left; what is due is marked
to its right. A flow is drawn as a graph whose lines show work moving into the task that runs.

The look is for an operator who arrives because something is late, often at night and on a laptop. Surfaces are calm and
layered, one blue marks what can be done, and the only other colours are those of a state, so that what needs attention
is what stands out. Sentences are plain and say what the servers recorded, what they did not, and how old the answer is.

**Key Characteristics:**

- A dark blue top bar in both themes, over cool light grey by day and near-black blue by night.
- Five status tones, each always with a shape and a word; the word stands on a soft tint of its tone.
- White sheets lifted by a soft shadow by day; by night lighter layers with an outline and no shadow.
- One family, Geist, with its monospaced cut for what is compared letter by letter or copied. Both self-hosted.
- Motion only where it means that work or a state changed, and none on stale data.

### What a person can change

The settings menu on the top bar keeps five choices in the browser. A new screen must honour all five.

| Setting | Choices | Effect |
| --- | --- | --- |
| Theme | System, Light, Dark | Sets `color-scheme`; every token is a `light-dark()` pair or one value for both. |
| Animation | Full, Simple | Simple stops everything that moves by itself. It is the default under reduced motion. |
| Updates | Every 1 s, 2 s, 5 s, Paused | How often the page asks. Data older than three intervals is stale. |
| Times | Local, UTC | How every time is written: `HH:MM:SS`, with the date when it is not today. |
| Shortcut keys | On, Off | Whether "/" goes to the field that finds a run. |

A key that acts without a modifier can fire by accident or clash with assistive software, so "Shortcut keys" can turn
such keys off (WCAG 2.2, 2.1.4). The one there is, "/", finds a run by its key or number, and the menu says so under
the setting's name. It is on unless turned off, holds at once on an open page and is kept like the others. Off, "/" is
a character like any other and the field no longer announces it. A new shortcut obeys the same choice.

## Colors

Cool neutrals carry the page; saturated colour is kept for state and for the one accent. Every colour is a custom
property in `ui/src/styles/tokens.css`, given as a `light-dark()` pair unless it is the same in both themes. The values
are at the head of this file. A test holds their contrasts.

### The top bar

- `shell`, with `shell-hover` (a link under the pointer), `shell-chip` (the current page and the two chips at the right
  end) and `shell-rule` (its lower edge): the same dark blue in both themes. White text sits on it (`shell-ink`),
  quieter text in `shell-ink-2`.
- `shell-wait`: a warning on the bar, the amber of the dark theme.

### The accent

- `action`, with `action-ink` and `action-hover`: blue as a fill under white text. The primary button, the tag of now,
  selected text and native controls.
- `accent`: the same blue as text and as a line, paler by night. Links in sentences, the line of now, the marks of what
  is due by schedule, the caret, the tick in the menu.
- `focus`: the focus ring. On the top bar the ring is white.

### State

Each tone has a base for shapes and fills, an `-ink` for words and a `-soft` tint that both stand on.

- `run`: work under way, and the held part of a capacity.
- `wait`: waiting, retrying, an agent that is not connected, a full limit, old data, a paused schedule.
- `fail`: failed, a limit that does not exist, a refusal.
- `done`: succeeded, connected.
- `off`: cancelled, cancelling, not taken, upstream failed, not active.

### Surfaces and text

- `ground`: the page behind the sheets.
- `sheet`: every surface that holds data, fields and dialogs.
- `layer`: the second layer inside a sheet: a table's head, a pool's heading, the foot of a dialog, a legend's chips.
- `track`: what is sunk into a surface: a segmented control, the free part of a capacity, the pill of a count.
- `raised`: a chip raised off a track. `over`: a menu, which lies over everything.
- `ink`, `ink-2`, `ink-3`: text; secondary text; column heads, notes, counts and absent values.
- `rule`, `rule-2`: lines between rows; the frame of a button and a stronger line.
- `edge`: the frame of a field, and a faint line that still says something.
- `select`: the row under the pointer where a click opens it, the linked run or task, the task named by the address.

### Contrast

In both themes the inks and the accent have at least 4.5:1 on every surface above, and a state's words on its tint, on
the page, on a sheet, on the second layer and on a selected row. A state's shape has at least 3:1 on its tint, on a
sheet and on the second layer, as have the primary button's fill on the page and on a sheet and a field's frame on a
sheet.

### Named Rules

**The Mark And Word Rule.** A state is never shown by colour alone. It has a shape, a colour and a word, and the
word cannot be left out. Fills and marks use the base token; words use its `-ink` partner.

**The Shape Follows The Work Rule.** Only work known to be under way has the open ring in blue. In amber it is a broken
link, an agent that is not connected, and in grey a dashed ring struck through, a cancel in progress.

## Typography

**Font:** Geist (with system-ui, sans-serif)
**Monospaced:** Geist Mono (with ui-monospace, monospace)

Both are variable fonts served by the console's own server, in their Latin files only.

### Hierarchy

- **Headline** (600, 1.5rem, 1.25): the one heading of a page, balanced when it wraps.
- **Title** (600, 1rem, 1.4): section and dialog headings, with a count beside it in a pill where listed.
- **Body** (400, 0.875rem, 1.5): text. A summary line stops at 75ch, a note under a sheet at 110ch.
- **Table** (400, 0.84375rem): boards, lists and plates. Names are weight 600.
- **Meta** (400, 0.8125rem): notes, breadcrumbs, the line under a heading, the top bar's right end. Buttons, the choices
  of a segmented control and labels of fields use the size at weight 500.
- **Badge** (500, 0.78125rem): the word of a state.
- **Label** (500, 0.75rem): column heads and fact names. Legends use the size at weight 400.

The product's name on the top bar is weight 600 at 1rem. The text of a plate's second line, the clock's times and the
tag of now are 0.71875rem.

### Named Rules

**The Copied Or Compared Rule.** A run's key and number, a version and a recorded time standing by itself are set in the
monospaced face, a little smaller than the text around them. Names, reasons, durations, counts and the times inside a
sentence are not.

**The Figures Line Up Rule.** Durations and counts in tables, lists, facts, the clock and the top bar use tabular
figures. Names and reasons stay proportional.

**The Date Is Quieter Rule.** A time of another day has its date before it. In a table the two stay on one line, with
the date in `ink-2`.

## Layout

One column of sections under a 52px top bar, centred and at most 1440px wide, with a 24px side gutter. Sections are 36px
apart (28px when stacked within a column) and start with a heading row that holds the section's own control at its right
end. A page's action sits at the right end of its heading.

Where a main list has companions, a two-column grid gives it three parts to one (the narrow column at least 280px, 32px
apart). The pages Pools and Limits are grids of sheets at least 416px wide and 20px apart, one to a pool or a limit:
three, two or, under about 900px, one beside the other, so that a figure stays near its name.

The overview goes from what is unfinished to what is over: the board, full width; the clock; limits and pools; the
latest ended runs. With two columns the ended runs stand under the clock in the wide one and limits and pools beside
both in the narrow one; with one column the page is read in that order, which is the document's at every width.

A flow's page goes: the facts; where history is kept, "Last runs"; the graph; the flow's runs, unfinished and then
ended, beside its parameters and versions; and "Tasks as declared".

Table rows are 44px with 14px cell padding, in the list of flows 52px, and column heads 36px. The tables that show the
state of runs and tasks as it changes have fixed column widths, so that a change of state moves no column. The list of
runs is the exception: its columns are at least as wide as the board's, grow with what stands in them, and leave the
rest to the remark. So a run that ended has one line, and one that ended before today no second one for its date.

A run's page goes from what happened to what bears it out: the heading with the line under it, the facts, the graph,
the tasks against the clock, the tasks. Its facts begin with the parameters, which tell two runs of a flow apart; the
run's number and key each have a 24px button that copies them; Created and Started are one fact when they fall in one
second. Its task table says how long a finished task's last attempt took in a right-aligned column of 84px, so that the
remark is left for reasons.

The page is usable at 390px wide without sideways scrolling of the page itself.

- **At 1100px and narrower:** the two columns become one, and the board's task and agent columns are dropped.
- **At 960px and narrower:** the top bar wraps and the areas become a row of their own that scrolls. Its right end is
  two lines of 0.8125rem at 18px, right-aligned in the 44px of the row: the age of the data ("Live from" and the
  server's name) over the leader, without its epoch, which the settings menu still says. A warning about the data takes
  both lines, and the leader then shows only if it is a warning too.
- **At 720px and narrower:** each table row becomes a two-column block, in the list of flows two halves, column heads
  are hidden from sight only, and values carry their own labels. The clock's label column shrinks to 140px.
- **Above 720px:** a board with fixed columns is at least 800px wide (the ended runs' 680px), a run's tasks at least
  960px, and its sheet scrolls sideways if need be. A shade at the sheet's edge says that there is more beyond it.
- **From 721px to 1399px:** in the list of runs, "took" and how long stand under "Ended" and its time, in every such
  row.

## Elevation & Depth

Depth is told in two ways, one for each theme.

- **By day** a sheet is white on the grey page and lifted by a soft shadow in two layers (`--lift`), without a line.
- **By night** no shadow would be seen: a sheet is lighter than the page and has a 1px outline (`--sheet-edge`), and
  what lies higher is lighter again (`ground`, `sheet`, `layer`, `raised`).

A chip that is raised off a track, a button and the tags on a graph have a small shadow (`--lift-chip`). Only a menu and
a dialog lie over the page and have a deep one (`--lift-over`); a dialog also dims the page behind it (`rgb(10 20 34 /
50%)`). Nothing rises under the pointer. Under forced colours, which draw no shadow, a sheet has a border.

Two other things look like depth and are information. The row of the task that the address names has the selection wash
and a line around it in the accent. On the clock, the time that has not come yet is tinted behind the bars.

## Shapes

Corners follow size: sheets, menus and dialogs have 12px (`--r-sheet`), a task's sheet at the window's edge none; plates
10px; buttons, fields, links of the top bar and the track of a segmented control 8px (`--r-control`); badges, chips,
pills and the tag of now 6px (`--r-small`); bars 4px. The cells of a capacity are round at their ends. An 8px dot says
live, and a ring of its size warning. A scheduled time is a small square stood on a corner; a time something falls due
is a dashed vertical line.

State has a shape in each place it appears:

| State | Mark (14px, drawn with a 1.5px line) | Bar on the clock |
| --- | --- | --- |
| Succeeded | ring with a tick | solid |
| Failed | ring with a cross | solid; with a cross in a disc at its end while the failure stands, "Failed" in the legend, and without it "Failed, then tried again" |
| Running | a quarter of a ring, over a faint whole one | two close blues, slanting one way |
| Agent not connected | broken link, amber | two close ambers, upright |
| Cancelling | dashed ring struck through, grey | two close greys, slanting the other way |
| Waiting | clock face | thin dashed line |
| Cancelled, or ended otherwise | ring struck through | hollow outline |
| A kind the page does not know | not applicable | plain thin line |

## Components

### Top bar and navigation

A 52px dark blue bar: the product's mark (three lanes, each begun later than the one above, white on a blue square) and
name, then Overview, Flows, Runs, Pools and Limits. A link is `shell-ink-2` at weight 500; the current one is white on a
chip in `shell-chip`, under forced colours in an outline. Hover fills with `shell-hover`.

At the right end are the leader and its epoch, the age of the data, each on a chip of its own while the bar is one line,
and the settings button. Fresh data reads "Live from" and the server's name after a green dot. Stale or paused data
turns amber, the dot becomes a ring, and the text gives the age and, after a failure, the server's own words on at most
two lines, whole in the tooltip. "No leader" is amber too. Over a run's page that is history's alone, with nothing of
the node's on screen, the bar names no leader and no age. It reads "Answering", or "Paused" in amber while updates are
paused. When the node does not answer it reads "Not answering", or "The server cannot answer: ..." with the server's
words. The settings button opens a menu with five groups of choices, a tick beside the chosen one. Where the bar has no
room for the epoch, the menu names the leader as the bar does: none over a history-only page, and "No leader" where
there is none.

The bar is one line from 961px and two below (see Layout), and is never wider than the page. On one line a long server
name is cut with an ellipsis where the page has no room for it, and its tooltip has it whole; the leader's epoch after
it is never cut.

The browser's tab tells the state too: "Failed: chain crit-b" on a run's page, "2 unfinished, 1 waits" on the overview,
each followed by the product's name. While the data is stale or paused it names no state and reads "Not live:" and what
the page is about. A hidden tab goes on asking every 15 s, or at the chosen interval if that is longer, so that its
title follows the run, and on return it asks at once. While it is hidden the page is judged old against that slower
pace, after three of its intervals. History is not asked in a hidden tab: the only title it gives is that of a run that
has ended, which does not change. It is asked at once when the tab is shown again, but for a list with "Older" pages,
which nothing but "Older" asks for again. A browser may hold back the timers of a tab hidden for minutes, and the title
may then fall behind until the tab is shown. The icon is the console's own file: the mark of the top bar, one for light
and dark tab strips.

### Page heading

On the Overview the summary is followed, where runs have failed, by the badge of failed with how many. Where history is
kept and has answered it reads "3 failed in the last 24 hours.", a count that is the servers', by their clock. It is
text, titled "Ended runs are from history, as of 21:47:22.", or "up to" a time where history is behind the node or the
node's answer is old, by the rule of the note under the list of runs, with the gap's words where there is one. Where a
gap of history reaches into those hours it reads "At least 3 failed in the last 24 hours." Beside it stands the link
"All failed runs, latest first": it opens every run that failed, not only those counted, so it is no part of the count.
It has the same title, so that a screen reader has the time and the reason for "At least". At none there is neither.

History may be behind the node, and on a busy node nearly always is by a step, so that alone does not take its count
away. The count gives way to the node's words where it may miss a failure that the node knows of: history is behind, and
the node lists a failed run that ended at history's time or after, or the node lists ended runs and all of them ended
then or after, so that how far back history lacks cannot be told. It comes back with an answer of history that has
something later than that run, or has caught up. The node's words are also shown where history is not kept, does not
answer or has not answered yet: "2 of 10 ended runs failed", a link, titled "Among the runs that server-1 lists."

Where history is known to be kept, by a server's words or an earlier answer, and does not answer, a line in `ink-2`
stands before the node's words, or alone where they have none: "Failures of the last 24 hours are not known: history
does not answer.", or, of a call that no server answered, "The call for ended runs got no answer, so recent failures are
not known." It is read out politely. It is not said where no history is kept, nor while history is merely waited for.

The heading takes focus when the page changes, unless the address names a task, which then takes it. Under it is a line
whose place is kept while it is empty (at least 36px). When the page is stale it reads, in amber with a ring on the
amber tint, "This page has not been refreshed since HH:MM:SS." On the Overview that line stands in the head itself,
after the badge of failed, on the same row where it fits, and no place is kept for it: the space below the head is 36px
with it as without, and a head that takes one more row for it moves the page down by that row.

A run is headed by its flow (weight 600) and its key (400, monospaced, `ink-2`). Between that and the line above, one
more line says what its state is about, at most 75ch wide, and keeps its height when it has nothing to say: "slow failed
on agent-2 at 23:07:55." with the reason and how many more tasks failed; "flaky waits." with why and when it retries;
"slow runs on agent-1, for 32 s."; "Waiting for agent-1 to stop slow."; "Took 1 min 31 s." The words are in `ink`, the
time and what follows it in `ink-2`, and the task's name is a link to its row, which keeps its own remark. While the
page is stale or paused, the line of an unfinished run ends "As of HH:MM:SS.", the time of its answer.

A run that ended and whose tasks the node no longer has, or that the node does not know, is shown from history, asked
for every 5 s, or at the chosen interval if that is longer, and not in a hidden tab, until it answers with the run,
keeps none, or cannot be read here. The page is a run's page: heading, state, facts, graph, clock, table and "Run
again". Nothing on it changes, so it is not said to be old, and under the line about its state stands "From
history.", with no time, since nothing of an ended run changes. The clock's note is "The line stands where the run
ended. Every attempt that ran is drawn, from history.", or, when the page has no room for some, "The latest attempts are
drawn; 50 more are not." in place of the second sentence. Of a task without a span there nothing is made: its lane says
its state and reason, and "Took" is empty. An ended run that never started has no "Started" among its facts. Where the
node's answer is on screen beside history's and is not refreshed, the page says "This page has not been refreshed since
HH:MM:SS." and "Run again" waits, as on any run's page.

Until history has answered, the page says "Waiting for history." in the place of the sentence about the run, save while
a run just triggered is still being asked for; where a call got no answer, "The call for this run's history got no
answer." stands before it. Where history then gives no page, the page is as without it. When history does not answer it
says "This run ended, and history does not answer, so its tasks cannot be shown.", or of a run the node does not know
"This server knows no run 7, and history does not answer." A run that a newer server wrote reads "This server cannot
read what history holds of this run. A newer server can.", and one whose page the server could not make "This server
could not build this run's page from what history holds." A run that neither knows reads "Neither this server nor
history knows a run 7.", followed by history's gaps if it has any. Such a run, and one that the node does not know where
no history is kept, is then asked of the node too no more often than history is asked, unless it was just triggered.

### Buttons

Compact and plain: 32px high, 12px side padding, 8px corners, a 1px border, 0.8125rem at weight 500. While pressed they
move down by 1px.

- **Default:** a sheet with a `rule-2` border and a small shadow; under the pointer the border is `edge` and the fill
  `layer`.
- **Primary:** the action fill with white words, one to a place: "Trigger run".
- **Danger:** a default button with red text; under the pointer a red border and the red tint: "Cancel run". It is never
  filled red.
- **Bar:** a 32px icon button on the top bar.
- **Unavailable or waiting:** 60% opacity with `aria-disabled`, so focus is not lost. The label says what is happening
  ("Triggering", "Cancelling").
- **Quiet link:** a link that acts for what it stands beside, in the accent without a frame, with the selection wash
  under the pointer: "All failed runs, latest first".

Colour, background and border change over 150ms.

### Segmented control

A track with choices 26px high, in `ink-2`. The pressed one is a chip raised off the track, in `ink`. The focus ring is
the ordinary one, drawn inside. Under forced colours, which draw neither fill nor shadow, the pressed one has a line
along its foot in the system's colour for what is selected. It orders the board and sets the clock's span.

### State mark

A badge: the 14px mark, a 5px gap and the word, on the tint of the tone with 6px corners. Tones are run, wait, fail,
done and off. On a plate, which is itself the tint, the badge has none. A long word may take a second line in it. A mark
stands without its word in three places, and in each it has words as its tooltip and the same words are there for a
screen reader. On a run's clock the mark before a task's name is hidden from screen readers, and the name of the task's
lane begins with the task and its state. Under "Latest ended" on the list of flows the marks stand 4px apart, one for
each of up to five runs, the latest at the right, each with its run's key and state; the latest one's badge and time
stand beside them. In the strip of last runs each mark is 12px and stands under its run's bar, and the link's name says
the state.

### A paused schedule

A flow with a schedule has "Pause schedule" or "Resume schedule", a default button, left of "Trigger run"; neither asks
first. While the schedule is paused, a mark "Paused" (a ring with two bars, `wait` tone) stands where the plain "Active"
would, in the head of the flow's page and in its row of the list of flows; a flow that is not active has both marks.
Where the next due time stands it reads "paused". On the Overview the lane "Due by schedule", which has nothing left of
the line of now, holds the mark and the flows' names there. An empty board says so where no other flow listed is due, and
names the first paused flow and how many more. Under the buttons
the page says "The schedule creates no runs while paused. Publishing the flow again does not resume it. Times missed
during the pause get no run.", which takes the place of most of the empty line under the heading: where it is one line,
nothing below moves; on a narrow page it takes three, and what is below moves down by two of them. A refusal stands there
too, in the server's words. A press is under way, and the
button says "Pausing" or "Resuming", until an answer has the new state; a node that is still behind after a second
question is shown as it answers. "Pausing" or "Resuming", and then "Schedule paused" or "Schedule resumed" once the page
shows it, are read out from a status that is not shown; a change that nobody pressed for is not, and a refusal goes once
the page shows the change made. At 720px and narrower the two buttons of such a flow have a row of their own, so that
neither the mark nor the longer label moves them.

### Board and tables

A sheet holding a ruled table, its head on the second layer. The unfinished runs' board has Run, State, Since, Tasks
ended, On task, Agent and Remark. A run is named by its flow (weight 600) and its key (monospaced, `ink-2`). The remark
wraps, and its follow-on ("Retries at ...") is in `ink-2`. A sentence that names tasks names three at most; of more it
names two, then "and 16 more", and its title has them all. Pointing at or focusing a run lights its row on the board and
its lane on the clock.

On a run's page a task with more than one attempt has, under its remark, a closed "3 attempts" that opens to one line
for each attempt the page has, or "2 of 5 attempts" where the page has fewer than the task has had: its agent, how and
when it ended and how long it took. On history's page a failed attempt also says who failed it, "in the task's own
code", "outside the task's own code" or "lost: its agent stopped answering", and its reason, or "reason not recorded";
of a lost attempt no reason is missed.

The columns beside the remark are kept narrow for its sake: a time with how long takes a second line where it must,
broken before "for" or "took" and never within a date and its clock. From 1101px, where "On task" stands beside "Tasks
ended", a wider gap parts the two headings, at no cost to the remark.

"Latest ended" is a table of fixed columns: Run (30%), Ended (140px), At (152px), Took (96px, right-aligned) and the
remark, which takes the rest. The overview shows ten and then one row, "All 24 that server-1 lists", which leads to the
list of runs; a flow's page shows all of its own and names a run by its key alone, as its board does. The note under it
says which server's list it is, and on a flow's page where history is kept "Older ones are on the page Runs.", or else
that the page Runs says whether older ones are kept. "Took" of an ended run without a start reads "never started" where
the run was cancelled, as the strip of a flow's page says it, and "not recorded" in any other state, of which nothing
more is certain. On the list of runs an ended row says "Ended 23:08:18, took 1 min 31 s".

The list of runs has a field at most 220px wide, "Key or run number", before its two filters; on the narrowest page its
label wraps, and the page does not scroll sideways at 320px. It narrows the rows as it is typed, is kept in the address
and is emptied by Esc. An unfinished run is found by any part of its key whatever its case, and so is an ended one where
no history is kept; history finds an ended run by the start of its key, and capitals count. "/" focuses the field from
any page, unless a field, a menu or a dialog has the focus. While it holds something and no run of the list is from
history, the count is "among the runs listed". Digits that match no listed row offer "Open run" with that number, also
while history is waited for. A space at either end of what is typed or pasted does not count. What narrowing gave is
read out once, half a second after the last choice, and not when an answer of the servers changes it; five seconds on it
is taken away, so that it does not stand beside other rows. "Show all runs" leaves the focus in the field.

Where the node keeps history, the ended runs of the list are history's. It is headed "Unfinished and ended", with the
count shown and, while history holds more, "and older" after it: unfinished runs first, then those that ended, the
latest end first, and no run twice, though the two answers are of different ages. A button "Older" under the table adds
the next 50 and gives the focus to the first of them, and says "Asking for older" while its call is out. "State" offers
Succeeded, Failed and Cancelled whether or not such a run is listed, and "Flow" every published flow. History is asked
every 5 s, or at the chosen interval if that is longer. Once a second page is shown nothing but "Older" asks it for that
list again (not the interval, a tab shown again, the network back, a changed interval or a way back to the list), so
that history's rows do not move under the reader; the node's still change, and a run that ends takes its place among the
ended. Once history has said that it keeps none, it is not asked on the interval again; a tab shown again, the network
back, a changed interval or the page drawn anew still asks once, and an answer then brings the interval back. Pages that
"Older" added are kept for 30 minutes after their list is left, and the way back or forth brings them without asking for
them, whether it is from another page or between two lists on Runs. A way back asks anew for a list of one page, and
from another page for what the node lists. From another page the way back also brings the place the page was scrolled to
and the link that had the focus; between two lists the rows come back but not the place. A link from elsewhere or to
another of the lists, and a choice in the filters, start a list anew. A key is asked for 300 ms after its last letter,
and what a choice gave is read out once history has answered it. The top bar says nothing of history.

When a press of "Older" gets nothing, the rows stay, and "Older runs could not be fetched. Press Older to try again."
stands under them and is read out. It holds until the next call for that list has ended, or a choice is made in the
filters, and is not said again on a way back from another page. The page does not say with it that history does not
answer. That is said only where the first page is all that is held, which is asked again, so that the sentence can be
taken back; of a list with a second page an error is only ever that of a press.

Where a key finds nothing, the empty sheet says what was searched: "No listed unfinished run has a key with "x", and
history finds no ended run whose key starts with it, capitals counted." With a state of ended runs chosen it says "With
these filters history finds no ended run whose key starts with "x", capitals counted."

The note under that list says how far history has got: "Ended runs are from history, as of 21:47:22." once it has what
the page's own answer has, "up to" a time before that or while the node's answer is old, and "History has not caught up
yet." while there is no time to give. The time "up to" is that of history's latest fact, or a later one that the page
gave before for the same list: history had everything up to then, and a time on screen does not step back while history
answers. A page left and come to again has forgotten what it gave, but for the pages that "Older" added. The later time
is not given where history has been set back since, or where a gap reaches into the time between the two or the node
lists a run that ended in it. The Overview's title and the line under a strip take their time by the same rule. With a
key the note says "History finds a key by its start, capitals counted; an unfinished run is found by any part of its
key.", and of its gaps "Runs that ended or were under way between ... and ... may be missing: the journal no longer had
them.", with "before ..." for a gap without a start. Above the table stands what says that ended runs may be missing
from it for want of history: that none are kept, that history does not answer, or that it has not been read up to now.
The words of its gaps stand under the table, as does the count of unfinished runs that are not listed. Where no history
is kept the page is headed "Unfinished and latest ended" and says above the table "Older runs are not kept yet." Until
history has answered the filter on screen it says "Waiting for history.", in the note or, where there is no row, in the
empty sheet.
When history does not answer it says above the table "History does not answer, so older runs are missing." or, over the
rows that it gave before for the same filter, "History does not answer. Its runs are as of ...". A call that no server
answered is not history's silence, and is not told of the node either, whose other calls may be answered: "The call for
ended runs got no answer, so older runs are missing." or "The call for ended runs got no answer. The ended runs are as
of ...". That time is the one the page last gave for those rows, not that of history's latest fact: judged again against
a node that has gone on, they would be dated earlier than the page has just said. The sentence about runs that may be
missing takes the same time as the note, or as that sentence.

Where history has not got as far as the node, and every run that the node lists as ended did so at the time of history's
latest fact or after, runs that ended between the two may be in neither's part of the list. Above the table then stands
"Runs that ended after 21:47:22 may be missing: history has not been read up to now, and server-1 lists only the
latest." What becomes of history is also read out, politely and without its times, from a status that is not shown:
"Ended runs are from history.", "History does not answer.", "The call for ended runs got no answer." or "No older runs
are kept yet." A choice that history answers as before says nothing.

Of a filter that asks for unfinished runs only, history is not asked. The page is then headed "Unfinished and latest
ended" and says nothing of history; "State" and "Flow" still offer what history can tell of, where it has answered
before.

The list of flows has "Latest ended" after the flow's name, the whole of it a link to the flow's ended runs, and "none
listed" where there is none. Its column keeps one width (262px of content, from 1400px 342px), so that a run that ends
moves no column; a date stands beside the badge at the greater width, and with its clock under it at the lesser.
"Active" is a plain word; "Not active" keeps its mark.

"Tasks as declared" has Task, Kind, Waits for, Returns (the type in words), Attempts, Timeout, Limits (name and weight)
and Entrypoint, and no run or state: those are on the graph. Of a command task Entrypoint holds its command line,
wrapped, and Kind reads "command". A rule for starting is written only where it is not the
usual one ("after all ended: a and b", "if any failed: a"). A task's name in it opens the task's sheet, as it does in
the tasks of a run.

A row that leads somewhere opens it on a plain click anywhere on it, on the board, the lists of runs and flows, the
ended runs and the clock's lanes. It shows the pointing hand and the wash, and the flow's name is underlined while the
row is pointed at. The click is left alone if text is selected, a modifier key is held, or it was on another link or a
button. The row itself is no stop for the keyboard, which goes to its links, and a tab is opened from a link. A task's
row in a table leads nowhere and takes no wash, unless it lights its lane; a task's lane on a run's clock does open its
sheet. The lane of what is due by schedule opens nothing and takes no wash.

### The clock

The signature view. A sheet with a time axis, one 36px lane per run or task, faint lines at the ticks, the line of now
in the accent with a filled time tag, dashed lines for retries and presumed losses, and diamonds for runs due by
schedule. Tasks of one run that overlap share its lane in up to three rows of thinner bars. A bar whose start is not
known fades in from the left, and a pointed or focused lane has a light blue wash. A bar is 12px high, thinner where
bars share a lane. The two tones of a bar for work that has not ended are close, so that it reads as one colour; its
slant and the legend tell its kind to who does not see the colour. The legend lists only the kinds drawn, each on a
chip. Spans are 10 min, 40 min and 2 h, plus "Whole run" on a run's page. Each lane is read out as one sentence, and a
note below says what is not drawn.

On the overview, under the lanes of unfinished runs and after a stronger line, stand up to eight of the runs that ended
within the time shown, the latest end first, whatever the order of the board; their names are in `ink-2`, their bars in
full colour, and the note counts the rest, as "at least" that many where the list of the latest may end within the time
shown. With no unfinished run and none that ended in that time, one lane of 36px says "Nothing ran between 22:46 and
now.", and offers the next longer time if a run ended within it. On an answer that is old or paused the sentence ends
with the answer's time, not "now". On a narrow page a key that would take a third line of a lane is cut in the middle,
and keeps its whole name for a screen reader.

"Whole run" of a run that has ended goes from its start to its end and 4% on, 5 s at the least, without the tint of time
to come, in steps of 1, 2 or 5 s upward; near the right edge the tag of the end stands left of its line. A run that ends
while it is watched keeps its axis, so that nothing jumps, until the page is visited again or "Whole run" is pressed. On
a run's clock each task's 14px state mark stands 8px before its name, and a lane with nothing to draw says why in
`ink-2`, over the grid's lines: right of the line of now; where less than 160px is free there, ending just before the
line; at the start of the axis once all is over. Where neither side has 160px it is left out and kept in the title, and
a longer sentence is cut with an ellipsis. A task cancelled before it started says "Cancelled before it started.", there
and in its row. A lane with nothing to draw and no reason recorded says the state in a word, on either clock
("Cancelled", for a task cancelled after an attempt that the servers no longer keep), so that no lane is silent. Of two
labels of what falls due that would run into each other, the second is left out. How long something took between two
recorded times has one decimal under ten seconds ("0.4 s", "under 0.1 s"); a time counted up to now, and the age on the
top bar, stay in whole seconds.

### The strip of last runs

On a flow's page, under the facts, a section headed "Last runs": the latest 50 runs of the flow that ended, from
history, the oldest at the left, one mark each. A mark is a column 24px wide and 64px high, the whole of it a link to
its run: a bar 12px wide on a faint line that all bars stand on, and 4px under it the run's state mark. The bar has the
clock's fill for the state (solid for succeeded and for failed, a hollow outline for cancelled) and is as high as the
run took between its recorded start and end: linear, the longest shown 40px, and none under 4px. A run without a start
has the 4px. A link is named, and titled, "KEY, Succeeded, took 2 min 31 s, ended 21:47:22", with the date when that was
not today. In place of how long it took, a run without a start reads "never started" where it was cancelled and "start
not recorded" in any other state. Under the pointer or with the focus the column takes the selection wash and its bar is
half as wide again; the focus ring is drawn inside it.

The heading names the section and the list of marks. The strip is one stop for the keyboard. That is the latest run
until another mark has had the focus, and again once that mark's run has left the strip; if that mark had the focus, the
focus goes to the new stop. Left and right arrows, Home and End move in it.

Under the marks, in the same sheet: "Of the last 50: 46 succeeded, 3 failed, 1 cancelled. Half took 2 min 31 s or less.
The latest ended 21:47:22.", with the date when that was not today. A state that none of them has is not named; runs in
a state the page has no word for are counted as "in another state". Runs without a start are not among those the half is
of, and where none has one the second sentence is left out. Of one run it reads "The last run succeeded and took 2 min
31 s.", with "failed", "was cancelled" or "ended in another state" in place of "succeeded", and in place of the time
"never started" for one that was cancelled without a start, or "its start is not recorded" for any other without one.
Under the sheet stands history's time, in the words and by the rule of the list of runs, and where history has gaps
their words, as there.

Where the marks do not fit (50 of them are 1200px), the strip scrolls sideways by itself, begins with the latest in
view and leaves the page as wide as it was; at 390px about 14 are in view. There are no fewer marks, so that they agree
with the count in words. At narrow widths nothing shows that there are more to the left: the sentence under them gives
the number.

Of history it shows one of four things.

- **Kept:** the strip, or with no run "No run of this flow has ended, as far as history goes."
- **Not kept:** no section, and the page is as without it.
- **Silent:** with marks from an earlier answer, they stay, and history's time gives way to "History does not answer.
  Its runs are as of 21:47:22.", the time last given for those marks, or of a call that no server answered "The call for
  ended runs got no answer. The ended runs are as of 21:47:22." With no answer ever, "History does not answer, so the
  last runs are not shown.", or "The call for ended runs got no answer, so the last runs are not shown."
- **Not answered yet:** once any call of history has been answered since the app was opened, the section stands as
  high as it will be and says "Waiting for history.", so that the graph does not move when the answer comes. History's
  time and gaps as last heard hold their room unseen. Before any such answer there is no section, and the first page of
  a session may move once when it comes.

The height held is that of a mark, and at narrow widths of two lines of words: a longer sentence, a gap that history
has only now met, or a sideways scrollbar that takes room where the marks overflow can still move what is below.

History is asked for it every 5 s, or at the chosen interval if that is longer, not while updates are paused and not in
a hidden tab, and no more on the interval once it has said that it keeps none. That history does not answer, that a call
got no answer and that ended runs are from history are read out here as on Runs; where none is kept nothing is said.

Nothing in it moves by itself. Under forced colours, which draw no background, a border keeps each bar's height.

### Limits, pools and agents

A name, a figure at the right ("4 of 4 held") and a line of explanation in `ink-3`. On the overview limits are one ruled
list on a sheet and pools another, with the agents indented under their pool. On their own pages each limit and each
pool has a sheet: a pool is its heading on the second layer, with its agents in rows under it, and a limit has its
holders under a line. There each pool is a list of its own, since it is a group with its own agents; the limits are one
list. Under a limit, and under an agent's slots on the page of pools, a measure shows one rounded cell per unit up to 24
and a single bar above that; held cells are blue, amber when all is held. The figures always stand beside it.

### Facts

A sheet of short names (0.75rem, `ink-3`) over their values, wrapping in a row. A run's number and key have a button
that copies them; where the browser gives no clipboard there is none.

### Flow graph

Tasks are plates 212px wide, 60px high or as high as what they say, laid out left to right on a canvas (the second layer
by day, the page's own colour by night, so that the plates are the lighter ones), on a sheet 180 to 560px high, on a
run's page the drawing 320px at most, its frame and foot on top of that, so that a large flow does not push the clock
away. Until the graph's code arrives a placeholder holds the room of the tallest column, the lines that pass it counted,
and 36px above and below. The sheet keeps that height while the laid out drawing has 16px above and below there; one
that needs more (several such lines, tasks joined unevenly) takes its own height with 36px around, and what is below
moves once. A graph too large to be read whole opens on the task the page is about, or else the first that is not over.
At the left and the right edge, where plates are out of sight, a tag stands on the sheet's edge, 6px above the foot, in
the room under the plates and not over their rows: "2 more" and a small arrow, 28px high with a touch area of 44px,
which moves the view by one screen; it counts only what lies beyond that edge, not above or below. When a press leaves
nothing there the tag goes, and a focus that was on it moves to the graph. A plate carries the task's id, cut in the
middle when long, then its kind or state mark, and the attempt. The plates of a running task, a waiting one, a failed
one and one whose agent is not connected have the tint of their tone and an edge in it. A solid line passes a value;
dots are order only; thin dashes in `edge`, on which nothing ever moves, give a parameter. A line is green from a task
that succeeded, faint from one that ended otherwise and blue into a running task. The foot holds a legend of the kinds
of line that are drawn, and zoom and fit buttons. The keys (arrows move, + and - zoom, 0 fits) are said only while they
work, with the focus on the graph and not on a tag; where the pointer is coarse, "Drag to move" stands in their place.
The wheel scrolls the page. The same dependencies are always given in words as well. A plate is a link: it opens its
task's sheet.

On a flow's page a plate also says the logic of its task, in parts of 0.71875rem under a faint line each: a row to an
input, its name in `ink` at the left and where it comes from at the right ("from parameter n", "from double", "= fast"
for a constant), three of them at most and then "2 more", which says at the right how many of these a parameter gives
("from parameter day", "1 from a parameter", "2 from parameters"); and a row "returns" with the type in words, or
"nothing". What a row has no room for ends in an ellipsis and is whole in its title. A row is 18px high, and a plate
grows with its rows. A table says how many columns it has, here and in the table of tasks. The flow's parameters have a
plate of their own one column before the first tasks, on the second layer: "Parameters", each with its type in words,
six of them at most and then "3 more". It leads nowhere, and a flow without parameters has none. A line goes from it to
the tasks of the first column that read a parameter. A task further on that reads one has no line, which would pass the
tasks before it: its rows say so, that of the inputs left out too. The tasks are laid out without the parameters, which
move none of them and make the drawing higher only where their plate is higher than all of it. The view never opens on
it where a task is under way. With a run of another version chosen the plates say what that version declares and lead to
that run's page. On a run's page the plates stay as they were, with the id, the state and the attempt, and there is no
plate of parameters.

### Task sheet

One task over the page, in a native modal dialog that is a panel at the right edge: 600px wide, as high as the window,
without corners or a frame but for the outline at its left, and the full width of a narrow page. It scrolls as a whole
and its head stays: a line in `ink-3` that says whose task it is ("Task of chain, run nightly-0245", "Task of chain, as
version f4017147ad3d declares it"), the task's name at 1.25rem, its state's badge, and a 32px button that closes it.
Which task is open is part of the address (`?task=double`), so a sheet can be linked, reloaded and closed with Back.
Esc, a click beside it and the button do the same: they go back to the page as it was, however many tasks were looked at
on the way, and the focus returns to what opened the sheet, or to the page's heading where the address did. It opens and
closes without motion, and the page behind neither scrolls nor marks a row, also where the address names one. While a
dialog is open, this or any other, the wheel does not move the page behind it.

Over a flow's page it has parts, each a heading at 0.875rem and what stands under it, with a rule between: "Takes",
"Returns", of a Python task "Code" or of a command task "Command", and "Declared settings". Where the run that the graph
shows is of the same version, a link above them opens the task in that run.

Over a run's page the head is followed, on the second layer, by the facts Attempt, Agent, Since and Took and under them
the task's remark, its earlier failures and its attempts, in the words of its row. The parts are then "Log", of a task
that has had an attempt, "Given", "Returned", "Code" or "Command", and "Declared settings". A task of a run that made
none is shown as declared, and the sheet says so.

A row of the first two parts has the name (weight 600) with its type in words after it in `ink-3`, and under it where it
comes from; a task named there is a link to that task's sheet. A result that is the task's only one has no name: its
type stands first, in `ink`. The value stands at the right, monospaced. So stands a number, true, false, null, or a text
of one line under 60 characters. A text has no quotes, unless it would be taken for another value ("42" as a constant or
where its type is "any value", "null" always) or has a space at an end. Any other has a box under the row, on the second
layer, that scrolls after sixteen lines and has the copy button in its corner: JSON indented by two spaces, with every
digit and the order of its keys as recorded, and a text as itself. What is stored elsewhere has a box with its address,
its size ("52.5 kB"), its version and checksum, cut in the middle and copied whole, and a table's columns with their
types.

Where there is no value a sentence in `ink-3` says why, at the right of the row and on a narrow page under it: "double
has not succeeded", "not recorded: double succeeded before results were kept", "left out: the answer was too large",
"none: the run has no parameter n", "nothing: it failed", "nothing: it was not run", "nothing yet: it has not
succeeded", and "not known yet" until an answer has it, or "not known" where none will.

The values are asked for with the page's own interval, not in a hidden tab, and no more once the task and those it takes
values from are over and an answer has been given for that. Right after a run ends nobody has them for a moment, so a
call that gets nothing is asked again without a word; after the third in a row, while a value is missing, the sheet says
in amber "The server cannot tell these values yet:" with the server's words, or "The call for these values got no
answer.", and that the page keeps asking, now at history's pace. Where some are held from an earlier answer they stay,
and it says "the missing values". The top bar says nothing of it. Where a server keeps no history the sheet says at once
that the values of an ended run, or those that are missing, are not known. When the run's page is old the sheet says so
too.

"Code" is one box on the second layer, framed as a value's box is. Its head has the entrypoint at the left and, at the
right, the first twelve digits of the SHA-256 of the text in `ink-3`, whole in their title, both monospaced, and once
the text is there its copy button. Under a rule stands the text, monospaced and never wrapped, with its line numbers in
`ink-3` at the left behind a rule of their own. The numbers stay where they are however far a long line is scrolled, and
are in no selection and no copy. Nothing is coloured by syntax. The box is six lines high at the least and 24 at the
most, then it scrolls both ways, and takes the focus so that the keyboard can scroll it. Under it, in `ink-3`: "The
function as published with this version. What it calls is not shown." Where the text has characters that change the
order in which it is drawn (the bidirectional controls), a line on the amber tint stands between the box and that
sentence: "This source has characters that change the order in which text is drawn, so it may not read as it runs."
The line height goes with the text's size, so that larger text keeps its lines apart. The focus ring goes around the box
and not inside it, where the numbers would be painted over it.

The text is asked for when the sheet opens and kept by its hash while the session lasts. Until it comes the box says
"Waiting for the source." and has the height of a box of six lines, which is all that is held for the text: one of up to
six lines moves nothing, a longer one makes the box grow once when it arrives, and what is below moves once. Where there
is no text the middle of the box says why, the sentence under the box is left out, and what is below moves up by its
lines: "This version was published without its source.", "This server has no object storage, so it cannot show source.",
"What the store holds as this source is damaged, so it is not shown.", and, each with "Try again", "The source cannot be
shown:" followed by the server's words (the store did not answer or refused the request, or the server's readers were
busy), or, where no server answered, "The call for the source got no answer." While it is asked again the button reads
"Trying again" and keeps the focus. A failure is not kept: the sheet opened again asks again. The top bar and the page's age say nothing of this
call.

"Command" is the same box, for a task that is a program. Its head has only where it runs, "Runs in the pool's image", or
"Image" and the name the task gives, in monospace ("Image with no name" where that is empty), and the copy button: the
program is the first word of what is under the rule. There stands the command line at the size of the code, its words
quoted as a POSIX shell needs them, wrapped and never scrolled, without numbers, and the box is as high as its text.
Under it, in `ink-3`, what is so of the task: "Its inputs arrive as files and it answers with a manifest.", of a task
with inputs alone "Its inputs arrive as files.", with an output alone "It answers with a manifest.", with neither no
such sentence; and after it "A worker runs it only if its operator lists the program in OSTRO_COMMANDS." Where the task
names an image of its own that last sentence is left out, and a line on the amber tint stands between the box and the
words: "It names an image of its own, which this build's workers cannot run: they refuse it." Where the command has
characters that change the order in which text is drawn, a line of the same kind comes first: "This command has
characters that change the order in which text is drawn, so it may not read as it runs." Where it has control characters
other than a line feed, one more follows it: "This command has control characters, which do not show here and which a
terminal may act on." Of a task that an older SDK compiled there is no box, only, on the amber tint: "This task was
compiled by an older SDK, which did not say where its command runs. Workers refuse it until its flow is compiled and
published again." The declared settings of a task with a box have no "Entrypoint", the part above holding the command,
and its kind reads "command" there, in the table of declared tasks and on its plate in the graph. An entrypoint that is
neither form has no part, and stands in the settings as it is.

"Log" is one box of the same kind: what one attempt printed. Its head has the attempt and its outcome ("Attempt 1 ·
failed"; "running" or "cancelling" while it runs, and the number alone where the page cannot tell how it came out), a
select of them where there were several; then, while the attempt runs, a dot in the running colour with "Live", or
"Paused" while updates are paused; and the copy button, which takes what the box shows. Under the rule stands the text,
monospaced at the size of the code, wrapped and without numbers. The box is six lines high at the least and about 60% of
the window's height at the most, then it scrolls, down only, takes the focus so that the keyboard can scroll it, and
keeps the wheel to itself; a log that does not scroll lets the wheel move the sheet.

The attempt shown is the latest. A new one takes its place only while the reader is at the newest lines of the one
shown, with nothing selected there, and has not chosen an attempt by hand since the sheet was opened; this is judged
once, as the new one starts. Otherwise the text stays, the select gains the attempt and "Attempt 2 is newer" stands in
the head.

The text is the attempt's as bytes, decoded as UTF-8 with U+FFFD for what is not, and drawn as text, never as markup.
Terminal colour, title, link and other escape sequences are taken out. A carriage return acts as on a terminal that
writes over a whole line: a line shows what was written after its last one, so a progress bar stays one line. Tabs and
line feeds are kept; other control characters, and those that change the order in which text is drawn, are drawn as
U+FFFD. The text is the same however the log was fetched.

The page holds one unbroken run of the log's chunks, the window, of 2 MiB at most, and moves it only as follows. It
opens at the newest lines and follows them: while the box stands at its bottom, what arrives keeps it there, and what is
over 2 MiB goes from the top. Once the reader is elsewhere in it, by wheel, keys, touch or the bar, or has text in it
selected, nothing moves under them and nothing is dropped from above them: what arrives is added below, and a "Newest"
button at the box's foot, outside the text, takes them down. "Show earlier" at the top of the text reads the chunks
before the window and keeps the lines being read where they are; where there is nothing earlier it gives way to "The
beginning of the log.".

The window leaves the newest lines in two ways: "Show earlier" passed 2 MiB and text went from the bottom, or an answer
did not fit beside a reader who is elsewhere and was not taken. The log is then not asked for by itself, the foot says
"Later lines are not shown here." and two buttons stand there. "Show later" reads the chunks after the window, dropping
from the top where needed, and the lines being read stay where they are; "Newest" reads the newest lines anew and keeps
what is shown until it has them. Both are the reader's own, so they ask at once, also while updates are paused. Where
"Show later" reaches the end, or a further question brings nothing, the window is at the newest lines again and can be
followed. Reading down to the window's end does nothing by itself.

The most the page holds of one log is 2 MiB of the log's bytes, the window, with the text drawn from them, and one
answer on its way, 1 MiB at most. Nothing else keeps log text, whatever is made of the Updates setting: the query that
asks keeps none of its answers, and the copy button puts the text together only when pressed. What is added leaves what
is already drawn as it is, so a selection lasts, and a long log is a few elements and not one to a line. Where the box
scrolls, its foot keeps the height of a button, so that nothing below moves as "Newest" comes and goes.

The words for where there is no text stand in the middle of the box: "Waiting for the log.", "No output yet." (the
attempt runs), "This attempt printed nothing.", "Nothing more has arrived from the worker for this attempt.", "This
server has no object storage, so it has no logs.", "What the store holds as this log is damaged, so it is not shown.",
and "The log cannot be shown:" with the server's words or "The call for the log got no answer.", followed by "The page
keeps asking." or, while updates are paused, that it does not, with "Try again". What a server says it lacks (no object
storage, no history) is said at once, not asked for again by itself, and offered to "Try again", also under text. That
the log is not found is not said at all: the run's page says that the attempt exists, so it is nothing yet. Where some
text is shown, the foot says what concerns it in `ink-3`: "The log is longer than 16 MiB: only its first 16 MiB were
kept.", that nothing more has arrived, "Not refreshed since 14:02:11:" with the server's words, under text that stays,
or that lines asked for by hand could not be read.

The log is asked for at the page's pace, so pausing and a hidden tab stop it; at once again while an answer brought
text, or while the end is stored and not reached. It stops at the log's end. An attempt that is over is asked about for
30 s after it ended, then given up with the words above; one that ended before the sheet was opened is counted from its
end, so an old run whose log was never stored says so after one question. A log can still arrive after that, as a worker
waits before it tries the store again, so those words come with "Try again": it asks at once, also while updates are
paused, and where the page asks by itself it goes on for 30 s more before it says them again. Where the run does not
tell when an attempt ended, the run's end stands for it, or the moment the sheet first saw it over. A line is read out
to a screen reader only where the reader asks: a checkbox "Announce new lines" at the foot, seen when the keyboard
reaches it, offered while the attempt runs. The top bar and the page's age say nothing of this call.

### Fields and dialogs

Fields are 32px high with 8px corners and an `edge` border that turns `ink-3` under the pointer and red when invalid; a
select has an arrow of the console's own. The label is weight 500 with "required" after it, the hint below in `ink-3`,
the error under that in red. A text field shows its default as a placeholder and leaves an empty value to the server.

What is typed into the key field is monospaced, as a key is everywhere.

A date field's hint ends with the form the date is sent in ("Sent as 2026-12-24."), since a browser shows it in the
reader's own order.

"Run again" on a run's page opens the trigger dialog filled in from that run, titled "Run chain again" and sent by
"Run again". One sentence under the title says so in `ink-2`, the run named by its key, or by its number where the page
has no key: "A new run of chain, on the flow's current version, with the parameters of run nightly-1." A run that the
schedule created adds "It is a manual run: it does not replace the scheduled one.", and one with a partition ends that
sentence "..., and its tasks get no partition", with "(the scheduled run's was 2026-12-24T03:00:00Z)" before the full
stop only where the key is not the partition. The key and the partition are monospaced, and each wraps as a whole. The
key field is filled in, a new key for each opening, focused and selected, so that typing replaces it. Each field holds the run's value, also where that is the flow's present default. A parameter the flow
declares no more is left out without a word. A value its field cannot hold (a choice not offered now, none or empty text
where an empty field sends something else, several lines, no date for a date) is named under the sentence, unless it is
the default, which the empty field sends. These lines describe the dialog, so a screen reader says them as it opens.

Dialogs are native modal dialogs, at most 520px wide; a task's sheet is one of another shape (above). The title names
what will happen to what, the fields scroll and the buttons stay at the foot, right-aligned on the second layer. A
refusal is shown in the server's words, at its field when it names one. When it is not known whether a call was carried
out, the dialog says what is safe to do.

### Empty and unanswered

A sheet with a small drawing of an empty tray and a short statement in the middle of it, its first phrase in `ink`:
"Nothing is running.", with the next run due by schedule. Before the first answer a line says "Waiting for the first
answer." Where no server has answered the sheet has a broken link in place of the tray, and says so.

### What the browser draws

Selected text is white on the action fill, the caret is in the accent, and native controls take the action's colour.
What scrolls inside the page has a thin scrollbar as quiet as the rules. There is one focus ring, 2px in `focus` and 2px
away, drawn inside where a box would cut it.

### Motion and freshness

With full animation and fresh data the following move. A change is played only if it arrived while the page was
seen; nothing is played on load.

- Dashes run along the line into a running task (800ms).
- A faint light passes over the bars of running work on the clock (2800ms), but not on the clock of a run that has
  ended.
- A task that changed state has its mark drawn again (200ms).
- A task that succeeded sends one pulse down each line out of it (700ms).
- A new layout glides (240ms), and its lines return when the plates have arrived (480ms).
- The clock's line of now and its open bars advance each second.

Colour changes stay with simple animation: 150ms on rows and controls, 180ms on the segmented control, 200ms on plates
and lines. Simple animation removes all the movement above. The clock is not frozen by it: the line of now and the open
bars move once with each answer. The line into a running task gets still dashes (larger dots, if it is order only). The
system's reduced-motion request also removes transitions, unless full animation was chosen. A graph that is stale or
paused is framed in amber and tagged "Not live" and stops moving. A stale or paused clock stands at the time of its
answer, and no light passes over its bars.

## Do's and Don'ts

### Do:

- **Do** give every state its mark, its word and its tone, using the existing state mark.
- **Do** put the recorded reason next to anything that makes a person wait.
- **Do** show a value that was not recorded as "not recorded", in `ink-3`. Never guess or compute a stand-in.
- **Do** show text from a server as text, in the server's words.
- **Do** say since when a page is old, in one amber line whose place is reserved, but for the Overview.
- **Do** stop all loops and growth while data is stale or updates are paused.
- **Do** keep column widths fixed in a table whose states change while it is watched, but for the list of runs.
- **Do** send focus to the page heading on a page change, and back to the opening button when a dialog closes.
- **Do** keep a new screen usable at 390px without sideways scrolling of the page, and from the keyboard alone.
- **Do** use the existing tokens, in both themes.

### Don't:

- **Don't** tell two states apart by colour alone; bars differ in shape and in the slant of their two tones.
- **Don't** animate for decoration or on load. Motion means that work flows or a state changed.
- **Don't** animate the focus ring.
- **Don't** request anything from another host: fonts, scripts and images are the console's own.
- **Don't** use the accent for a state, or a state's colour for decoration.
- **Don't** add gradients or blur for decoration, coloured stripes along an edge, or a shadow other than the three
  there are.
- **Don't** set names, reasons or durations in the monospaced face.
- **Don't** use `disabled` on a button that may hold focus while a call is out.
