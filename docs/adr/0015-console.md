# 0015. The browser console: a service of its own, served by every node

Status: accepted, 2026-12-24; amended by 0028, for servers that ask who calls, and by
0033, with which people sign in there.

A page in the browser that shows what is unfinished and why, starts a run and cancels one. Each server serves the
page and answers it. What it costs is measured in
[console-overview-cost.md](../evidence/console-overview-cost.md).

## Decision

**A service for the browser, not `Control`.** `ostro.console.v1.Console` (`crates/proto/console.proto`) has twelve
calls: `GetOverview`, `GetFlow`, `GetRun`, `Trigger`, `Cancel` and `SetPaused` (0021), `ListEndedRuns`, `GetRecentRuns`
and `GetPastRun` for the runs that ended, which are read from history (0016), `GetTaskData` for the values of one task
(0017), `GetSource` for the text of a task's function (0018), and `GetTaskLog` for what an attempt printed (0019).
`Control` stays with agents and the command line: whoever can call it can attach as an agent, publish a flow, declare an
agent gone or enable a feature, and a page needs none of that. So the console has a port of its own, which offers this
one service and the app's files, and a path of `Control` on it is refused. The two contracts also change apart: the
console's messages are pages made for reading.

**Any node answers reads.** A node builds the pages of `GetOverview`, `GetFlow` and `GetRun` from its own fold of the
journal, so they work on a standby and through a change of leader. Each says which node answered, how far in the journal
it is and when it was built, and who holds the lease. That is read from the lease row for each page, so such a page
needs the journal's database too: when it does not answer within 1 s the call is answered UNAVAILABLE, with a message
that says so, and the app goes on showing its last answer and how old it is. The three calls of history are answered
from the history database (0016). In place of the lease they say how far history has got, which node answered, its clock
and history's gaps, and name no leader.

**A page shows agents only of the leader it names.** Only the leader knows which agents are connected: any other node
asks the one the lease names (`Control.GetAgents`, 1 s deadline, the answer or its absence kept for 1 s). Agents of
another epoch than the lease's are left out, whoever told of them, and so are a node's own when it leads in another
epoch. A page built with one leader's agents is not handed out under the next one's. Without an answer the page says
that agents are not known.

An agent that the leader has not heard of since it took over reads as not connected, without a time: nobody saw when it
was lost.

**Old data is never shown as live.** One rule decides it for every page and for the top bar. A page is stale when its
latest call failed or when the answer on screen is older than three intervals. It then says since when it has not been
refreshed, its clock and its graph stand still, what it says of an unfinished run is dated, and neither a run's page
nor a flow's offers to trigger or to cancel. While updates are paused the same stands still, without that line unless
the latest call failed, and the actions stay. A page left behind is asked for anew and not shown again as it was. A tab
in the background keeps asking, every 15 s or at the chosen interval if that is longer, and is judged against that
pace, so that its title follows the run; shown again, it is judged and asks at once. A server that answers and says
why it cannot serve the page is quoted in its own words; "not answering" is said only when no server's words arrived.
`GetSource` counts neither way, being the object store's to answer: a task's sheet asks for it when it opens, keeps a
text for the session, and says in that place why there is none. The same holds for `GetTaskLog`, which the sheet asks
for at the page's pace while the attempt runs.

**A command task shows its command.** The app reads the entrypoint of a task of kind `container` (0020) itself: the kind
and the text are already sent, so no call was added. It takes for a command what a worker takes for one, and nothing
more. Of such a task the sheet has "Command" where a Python task has "Code", the table of declared tasks shows the
command line, its words quoted as a POSIX shell needs them, and that table, the sheet's settings and the graph's plates
call the kind "command". Of a text that starts as an array, which an older SDK wrote, the sheet says that workers refuse
it. Any other text is shown as it is. A Python task's entrypoint is never read so.

**Changes go to the leader.** The browser talks only to the node its page came from. A standby passes `Trigger` and
`Cancel` on to the leader, once, with a deadline of 5 s, and a refusal comes back with its code and in its words. If no
answer came, the page says so: triggering again with the same key returns the run that exists, and cancelling again is
safe.

**Pausing a schedule is a change like these.** `SetPaused` pauses a flow's schedule or resumes it (0021). A standby
passes it on as it passes `Cancel`, and it is safe to repeat: asking for the state the schedule is in changes nothing. A
flow's row and its page say `paused`, and give no next due time meanwhile. A leader that does not know the call yet, in
the middle of an upgrade, answers UNIMPLEMENTED.

**What the app does with a press.** It asks nothing first. A refusal stands by the button in the server's words; the
older leader's has none, so the app says that the leader runs an older build. Neither counts against the node: it
answered. The node may read the change a moment after the leader has made it, so the app does not show a state before an
answer has it: it asks for the page, and if that still has the old state, once more after a second, and the button says
"Pausing" or "Resuming" until then. After that it shows what the node says. "Paused" is taken from the flow's
`paused` and its schedule, never from a missing due time.

**"Run again" is a `Trigger`.** A run's page, live or from history, opens the flow's trigger dialog with each field
holding the run's value, so a new run with the same parameters takes two clicks. It is a new, manual run on the flow's
current version: the fields are that version's, and a parameter it declares no more is not sent. It has no partition,
which the dialog says of a scheduled run that had one. The console mints the key, one for each opening of the dialog,
and a person may type another; the servers have no call of their own for this.

**No sign-in, so loopback.** The console asks nobody who they are: whoever reaches it may read, trigger, cancel and
pause. A server serves one only when `OSTRO_CONSOLE_LISTEN` is set, and an address that is not loopback also needs
`OSTRO_NO_AUTH=yes`, as for the other port. The local stack (`compose.yaml`) publishes the three consoles on `127.0.0.1`
for this reason.

**Loopback does not keep other web pages out**, since a page from anywhere can make this machine's browser send
requests to it. So the listener holds every request to these rules, before it reads a file or calls the service:

- `Host` must be one of `OSTRO_CONSOLE_HOSTS`, port included. This stops a foreign name that resolves to this machine.
- Only GET, HEAD and POST. A POST must carry one `Origin`, that of the host it names. A service call must be a POST of
  gRPC-web in its binary framing. No answer carries a header that would open it to another origin.
- A call of the service may take 30 s as a whole, its body included, and is then answered 503 with a message that says
  so and that a change it asked for may or may not have been made: a body that trickles in is not waited for. The files
  and the refusals read no body, so they need no such limit.
- Every answer carries a content policy (`default-src 'self'`, with inline styles and `data:` images allowed, no
  framing, no form target), `nosniff` and `no-referrer`, the refusals and that 503 too. The page loads its fonts,
  scripts and styles from its node. Two answers are given outside these rules and lack the headers, with no body: to a
  call whose own time ran out, and to what is not HTTP.

**Reasons are typed, and are dispatch's own.** Why a ready task is held back (the run is full; a limit is missing,
full, too small, or kept for a task ahead) comes from `State::block`, which is what dispatch itself decides by. The
servers send the reason as a type with its numbers, and the app only puts it into words. The simulator replays each
dispatch pass and fails when a task was left waiting without a reason or was handed out against one. A ready task that
became ready after the reasons were worked out gets no reason, not a guessed one. A time that was not recorded is shown
as not recorded; the times of attempts are in the state only with the feature `attempt-times` (0012).

**Who caused a failure is typed too, and unknown is an answer.** A task that failed or waits to be tried again carries
who caused its latest failure: the task's own code, the platform (its agent reported the failure, or was confirmed
gone), or nobody (the agent stopped answering and the attempt was given up). The page words it only where no reason was
recorded. A node says unknown instead of guessing: when the journal did not tell the kinds apart at the time (before the
feature `failure-cause`, 0012, a platform failure is recorded as the task's), when it keeps no attempt of the task, and
when the state it started from cannot tell (failures of both kinds, or only the task's own and no reason). So the same
failure may read as the task's on a node that folded it and as unknown on one that started later.
Earlier attempts are told apart only by the state's two counts, so one that was lost reads, once the task is tried
again, as failed outside the task's own code.

**What a node remembers beyond the state is in memory, and bounded.** How and when the latest 10,000 runs ended; of
the latest 200 of them also their tasks, 20,000 tasks in all; and the earlier attempts of those runs and of unfinished
ones, 200 a run. It is filled from the facts the node folds and is lost when the node restarts. So two nodes may list
different ended runs, and a node may know nothing of a run that another still shows. The page says since when its node
has followed the journal.

**Pages are capped.** An overview has at most 500 unfinished runs and 2,000 flows, and 50 holders of a limit; the page
counts the ones left out of each. It has at most 200 bytes of a reason, and one that was cut ends in "…". It has at most
24 spans a run and none that ended more than 2 hours ago, and a run's page from `GetRun` has the run's latest 200 spans:
spans left out of these are not counted. Under the clocks of these pages the app says that only the latest attempts are
drawn, and not whether there were more. A past run's page from history has limits of its own and counts what it leaves
out (0016).

**History in the app.** Four pages read it: Runs, the page of a run that ended, a flow's page and the Overview. The
calls of history do not count towards the rule of old data, and the top bar says nothing of them. Over a page that is
history's alone it names no leader and no age, and reads "Answering", "Paused" while updates are paused, or that the
server is not answering when the page's calls fail. What becomes of history is read out on Runs and a flow's page,
without its times, from a status that is not shown.

Runs shows one of four things of the runs that ended:

- History is kept and has answered. The list is headed "Unfinished and ended", with the count shown and "and older"
  while there are more. The ended runs are history's, 50 at a time with "Older" for the next, and the node's ended runs
  from the time of history's latest fact on. The foot says how far history has got, without "as of" the present where
  the node's answer is old, and lists its gaps.
- None is kept. The page is the node's own, "Unfinished and latest ended", and says above the table "Older runs are not
  kept yet."
- History does not answer. The page says so above the table, and that older runs are missing, or, over the rows it gave
  before for the same filter, the time the page last gave for them. A call that no server answered is said to have got
  no answer. It is not told of the node, whose other calls may well be answered.
- History has not answered the filter on screen yet: "Waiting for history."

The node lists only the latest of the runs that ended. So where history has not got as far as the node, and all that the
node lists ended at history's time or after (the test by which the Overview gives up its count), runs that ended between
the two may be on neither side, and a sentence above the table says so: "Runs that ended after 21:47:22 may be missing:
history has not been read up to now, and server-1 lists only the latest." It takes the same time as the note under the
table. While history is silent that is the one the page last gave for those rows, and the sentence that says so has it
too, on Runs and on a flow's page alike, and not that of history's latest fact, by which the same rows would be dated
earlier than the page has just said. Nor does the time step back while history answers: where history has not got as far
as the node, Runs, a flow's strip and the Overview's title give the later of the time of history's latest fact and the
time they gave before for the same list, since history had everything up to then. The later one is not given where
history has been set back since, where a gap reaches into the time between the two, or where the node lists a run that
ended in it. Whether runs may be missing is still judged by history's latest fact.

The first page of history is asked for every 5 s, or at the chosen interval if that is longer, and not while updates are
paused. No call of history is made on the interval in a hidden tab, since the only title history gives is that of a run
that has ended, which does not change, and a tab that is shown again asks at once. Once a second page is held nothing
but "Older" asks history for that list again, not the interval, a tab shown again, the network back, a changed interval
or a way back to it, so that history's rows do not move under the reader; the node's still change, and a run that ends
takes its place among the ended. So an error of such a list is a press's, and is not taken to mean that history does not
answer. Once history has said that it keeps none, no list of it is asked on the interval; what else asks still asks
once, and an answer then brings the interval back. The pages that "Older" added are kept for 30 minutes after their list
is left. The way back or forth brings them without asking for them, from another page or between two lists on Runs, and
from another page with the place scrolled to and the focus; between two lists the rows come back and the place does not.
A list of one page is asked anew, and from another page so is what the node lists. Keeping the pages is an exception to
the rule that a page left behind is asked anew, made because a person who pages through history would else lose their
place, and each of its sentences says its time. A link from elsewhere or to another of the lists, and a choice in the
filters, start a list anew. The router's scroll restoration is not used: it restores when the route is drawn, and the
overview that the rows need is then still being asked for. A typed key is sent to history 300 ms after its last letter.
An ended run is found by the start of its key (0016); an unfinished run, which is the node's, by any part of it. Of a
filter that asks for unfinished runs only, history is not asked.

The page of a run asks history when the node does not know the run, or knows it ended and no longer has its tasks, every
5 s or at the chosen interval if that is longer, and not in a hidden tab. Until history has answered it says "Waiting
for history.", with "The call for this run's history got no answer." before it where one got none. Once neither the node
nor history has the run, or the node has it not and none is kept, the node is asked at that pace too, unless the run was
just triggered. With the run from history it is a run's page, with "From history." under the heading and no time:
nothing on it changes, so history is not asked again. The clock's note says that every attempt that ran is drawn, or
that the latest are and how many more are not, and a task with more than one attempt lists in words those that are
drawn. Where history gives no page, the page says so when history does not answer, or this server cannot read the run or
could not make a page of it, and of a run that the node does not know it says when history does not know it either, with
history's gaps. Where none is kept, or history holds no such run that the node knows ended, the page is the node's
alone.

A flow's page asks for the flow's latest 50 ended runs, at the same pace as the first page of the list and not in a
hidden tab, and draws them under the heading "Last runs" as a strip: one mark to a run, in the state's shape and tone,
with a bar as high as the run took, each a link to it named by its key, how it ended, how long it took and when it
ended, and under them how many ended each way, the time that half of those that started took at most, and when the
latest ended. The strip is one stop for the keyboard, and the focus goes to that stop when the mark that had it leaves
the strip. A cancelled run without a start reads "never started" in the strip and in the table of the latest ended, here
and on the Overview; of any other run without a start only this is said, that none is recorded. Where history is kept,
the note under this page's table says that older ones are on the page Runs. Where its marks do not fit it scrolls by
itself, the latest in view. Under it stand history's time and, where it has gaps, the words Runs has for them. With no
run it says that none has ended, as far as history goes. Where none is kept the page has nothing of it. When history
does not answer, or the call gets no answer, the page says which: marks it gave before stay, as of the time last given
for them, and with none it says that the last runs are not shown. So that the graph does not move when the answer comes,
a page that waits keeps the section's room once any call of history has been answered since the app was opened; the app
remembers for that what history last said of itself. Before any such answer the page has nothing of it and may move
once.

The Overview asks for the count alone, of all flows: the runs that ended as failed in the 24 hours before the answering
node's time, counted by the server. The page computes no period of its own: it compares the start of that period, which
the answer gives, with the ends of history's gaps, and says "At least" where one reaches into it. At none it says
nothing of failures. The count is text, with history's time and its gaps' words in its title, and apart from it stands a
link, "All failed runs, latest first", since the list it opens is not bounded to those hours. The link has the same
title, so that a screen reader has it. History follows the journal and is asked every 5 s, so on a busy node it is
nearly always a step behind; the count stands unless it may miss a failure that the node knows of. That is where history
is behind and the node lists a failed run that ended at the time of history's latest fact or after (the test by which
Runs adds the node's ended runs to history's), or where the node lists ended runs and all of them ended then or after,
so that the list does not reach back to where history stops. Then, and where history is not kept, does not answer or has
not answered yet, the page says what it said without history: how many of the ended runs that the node lists failed.
Where history is known to be kept and does not answer, it says before that, politely, that the failures of the last 24
hours are not known. A run that ends between two polls of history is not in the count until the next. Such a run changes
what the page says when it failed, or when all that the node lists is that new.

Neither is joined with the node's lists, as Runs is: a run that has just ended is in the node's tables before it is in
the strip.

**JavaScript licences.** What the console installs, tools included, must be under MIT, ISC, Apache-2.0, BSD-2-Clause,
BSD-3-Clause, MPL-2.0, MIT-0, Unlicense, PSF-2.0, OFL-1.1 (the typeface), 0BSD, CC-BY-4.0, BlueOak-1.0.0, Zlib or
Unicode-3.0. `scripts/check_npm_licenses.py` reads the lockfile and fails on anything else, on a package without a
licence, and on an expression it cannot read; of `A OR B` one side must be on the list, of `A AND B` both. Adding a
licence needs the owner.

**Tested in a browser.** `ui/e2e` runs against the local stack: the three nodes agree on the leader, runs are triggered,
refused and cancelled, the leader's container is stopped under a run, a page whose calls fail says since when and stands
still, as does one whose updates are paused, a link gives the focus to the heading of its page, the overview fits 390
pixels, no page asks another origin for anything, and axe finds no serious or critical violation in light or dark among
what it can decide (see "Limits known"). Of history: a run that ended is listed from it by its state and key and stays
so after a reload, 51 runs come page by page, a run opens from history when the test answers `GetRun` as a node that
does not know it, and a flow's page shows the strip with the run just ended, in which the arrows move. Further, the
Overview's count moves up when a run fails and its link lists that run; Back brings to Runs the pages that "Older"
added, with the place and the focus; with history's calls aborted in the browser, Runs, a flow's page and the Overview
say that the call got no answer, and take it back when the calls pass; and Runs does not scroll sideways at 320 pixels.

## Limits known

- **Size.** An overview of 5,000 unfinished runs of 20 tasks is 990,702 bytes (0.99 MB) before compression and took 12.0
  to 13.2 ms to build at the slowest, in five rounds; with every task ready and held back, 804,875 bytes and 30.4 to
  31.8 ms. Spans repeat the names of their task and agent. A task's id has at most 250 bytes where a flow is registered,
  as other names have; a flow registered before that limit keeps its ids. The largest case measured is 8,554,852 bytes
  (8.5 MB): task ids and agent names of 250 bytes, the longest reasons, and 24 spans on every row, all at once. The size
  with long task ids alone was not measured. A way out if such a size is met: a budget of bytes for the spans of an
  overview, as a past run's page has (0016).
- **Answers that are not read.** The listener bounds how many past runs' pages are built at a time and how many runs are
  read for them (0016), not the memory held by answers that a caller does not read: a call's time limit ends when its
  answer exists, sending it has none, and neither connections nor the streams of one are limited (read in the code, not
  run). A caller needs no account. This is older than history: an overview's answer can be as large. Limits on the
  listener's connections and streams and on the time an answer may take to be read would close it.
- **Edges have no limit of their own.** A run's page and a flow's page draw one edge for each pair of a task and one it
  waits for, with both ids, where the IR names the waiting task's id once. So within the IR's 4 MiB a dense flow with
  long ids makes a page of about 150 MB (reasoned, not measured). It takes someone who may register flows, and `GetRun`,
  `GetFlow` and `GetPastRun` share it, the first two building it in the node's main loop. A cap on a flow's edges where
  it is registered would close it for all three.
- **A task id is limited in bytes,** and Airflow limits it in characters, at 250 too. So an id in a script that takes
  more than a byte a character can be refused below 250 characters. Counting characters where a flow is registered would
  close it.
- **The main loop.** A node answers reads of its own pages in the loop that also folds the journal and, on the leader,
  decides. The listener has at most two of them in flight; the others wait up to 5 s and are then told that the node is
  busy. A standby answers one read after each turn of the rest, so reads never hold up the journal or the lease by more
  than one answer; while its database takes long to refuse a connection, that is one read every 10 to 20 s. On the
  leader reads come before the commands that wait.
- **Compression.** The listener packs each answer but the fonts anew, at gzip's fastest level: for an overview of 788 KB
  1.3 ms instead of 10.9 ms, and 188 KB instead of 152 KB. The app's scripts and styles are larger on the wire for it
  too, by about 60 KB for the script every page loads.
- **Age.** The app asks for a node's pages every second unless set otherwise. An overview is handed out again for 250
  ms, or for 20 times what it took to build if that is longer (so 250 ms when it took 12 ms, 640 ms when it took 32 ms).
  What holds tasks back is kept under the same rule and may be older than the page it is on by as much. Agents, on a
  standby, are up to 1 s older. Who leads is read before a page waits for its turn, so it may be up to 5 s old on a busy
  node. A standby is also behind by the time the journal takes to reach it. The top bar gives the age of the data once
  it passes three times the interval, or as soon as a call fails.
- **A tab in the background.** A browser may hold back the timers of a tab that has been hidden for long; its title
  then falls behind until the tab is shown. How far was not measured.
- **A run by its key.** The node lists every unfinished run up to the cap and the latest 200 that ended, and a run is
  found by key or number among those. A run the node remembers and does not list opens by its number. An older one is
  found only where history is kept: by the start of its key on Runs, or by its number.
- **A run under way at a gap of history** is not in history (0016). Once history has got past its end, the list of Runs
  leaves it out, though the node that answers may still remember it. On Runs the words about the gap are all that tell
  of it.
- **"At least" and a gap before the 24 hours.** The Overview says "At least" only where a gap of history ends inside
  them. A run that was under way at an older gap and failed inside them is not in history, and the count neither has it
  nor says that it may be short.
- **The page of a run that history lost at a gap** says "This run ended. Its tasks are not kept yet." when the node
  knows that the run ended and no longer has its tasks. It does not say the words about the gap, and history will never
  have those tasks.
- **Paused updates and a lost call.** When a past run's page asks history while updates are paused and the call reaches
  no server, the page says that the call got no answer and that it waits, and nothing asks again until updates are
  resumed or the page is loaded again.
- **The graph's first load.** The graph's code is fetched when first needed. Until then its place is held by an
  estimate, so what is below may move once.
- **Spans left out.** What a cap or the 2 hours takes from the clock of a node's page is missing there without a count
  (above).
- **Clocks that differ.** A page's time of answering is the wall clock of the node that answered, while the journal's
  times and the times since when an agent is connected or not follow the database's clock. A row's "for 1 min 34 s" is
  the one minus the other, so every such duration is off by what the two clocks differ, and nodes whose clocks differ
  show different ones. If the row would not have begun yet by the node's clock, none is shown.
- **Agents.** An agent that was cut off stays in the leader's list until it is declared gone or a new leader takes
  over, and the agents of a pool are not capped on a page: a pool whose agents come back under new names makes the page
  grow until then. A standby's list is up to 1 s old, so an agent that connects under a new name and starts a task
  within that second reads there as not connected until the next list. After a change of leader every agent reads as
  not connected until it has reached the new one.
- **Memory.** What a node remembers of ended runs is about 60 MB at worst, and about 250 MB if every run carries 64 KiB
  of small parameter values. This was reasoned from the sizes of the types, not measured.
- **Contrast.** The contrast of the graph's plates and legend and of the clock's labels is not checked by machine: axe
  cannot tell what is behind them. A check fails if what axe left undecided is anything but contrast, and all but the
  strip's attach the list of it. The tests check the overview, a run's page, Runs with history, a past run's page, a
  flow's page with its strip, and pages with a dialog or a task's sheet open, of which axe judges its contrast and not
  that of the page behind it. The other pages are not checked.
- **History's time on a new visit.** While a page stays open its time for a list steps back only for the reasons given
  under "History in the app". Runs, a flow's page or the Overview left and come to again starts from the time of
  history's latest fact, but for the pages that "Older" added, so it may be earlier than what was said before.
- **A busy history.** Above about 200 ends between two answers of history, the sentence that runs may be missing comes
  and goes with each answer.
- **Between two lists on Runs** the pages that "Older" added come back, but not the place the list was scrolled to.
- **Two sentences** keep their own words: the Overview's "The call for ended runs got no answer, so recent failures are
  not known." beside "Failures of the last 24 hours are not known: history does not answer.", and, where no history is
  kept, the "No older runs are kept yet." that is read out beside the "Older runs are not kept yet." that is shown.
- **A hole that Runs cannot see.** Where the node lists no run that ended, as one just started may not, nothing says
  that a history that is behind may lack runs.
- **None failed, and a gap.** At a count of 0 the Overview says nothing, also where a gap of history reaches into the 24
  hours, which reads as none failed.
- **A run that no server knows** is still asked for at the chosen interval where it was just triggered or history does
  not answer, and its page asks for the overview at that interval in any case.
- **Failures counted for nothing.** A flow's page's call for its latest runs has the server count the failures of the
  last 24 hours too, which the page does not show.
- **Arrows in the strip.** Nothing on the page tells a sighted keyboard user that the arrows move in the strip, as the
  graph's foot does for its keys.
- **Links in tables** are 20px high; the 36px rows give them the spacing that makes up for it.
- **A failing node** is announced twice, by the top bar and by the line under the heading, in different words.
- Behind a proxy, or on port 80 or 443, a browser leaves the port out of `Host`, so `OSTRO_CONSOLE_HOSTS` must name the
  host as the browser sends it.

## Not built

- A page of the record of who did what (0034), and who triggered or cancelled on a run's page.
- History on Pools and Limits, and in the lists and the clocks of the Overview and of a flow's page, which show what
  the node knows.
- What tasks print, which stays on the agent that ran them. What they return is told by `GetTaskData` (0017).
- Live streams: the page polls.
- Publishing flows, setting limits, or anything else of `Control`.
