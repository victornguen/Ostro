# 0016. Run history: rows derived from the journal, that nothing decides by

Status: accepted, 2026-12-25. The points marked provisional are defaults that the owner has not confirmed.

A node remembers the latest ended runs in memory (0015); older ones are gone from it. The servers can also keep every
run that ended, with every attempt, and the console's service answers for them. What it costs is measured in
[history-cost.md](../evidence/history-cost.md).

## Decision

**A read model beside the journal.** History is rows in a Postgres database, for each run, task and attempt, written
from committed facts and read by people. Nothing decides from it and nothing that decides waits for it: a history
database on a Postgres server of its own that is away, slow or broken leaves scheduling as it is. What writing history
costs the servers themselves in processor time and memory was not measured.

That promise is not made for a history database on the journal's own Postgres server. It shares the journal's disk,
write-ahead log and read load there. A disk that history filled would stop the journal's commits, and with them all
scheduling. That Postgres wrote 304,000 to 324,000 kB of write-ahead log in the time of a run instead of 143,000 kB, and
what this costs the start of tasks was not resolved ("What it costs"). Reads of the console take its processor and disk
time too, up to 4 at once for each server. Nothing deletes old history, so wherever it is kept its size has to be
watched until a policy of deletion exists.

- Provisional: it is kept in the database that `OSTRO_HISTORY_URL` names. Unset, there is no history: no server writes
  any, the console answers as before, and the three calls below say that this server keeps none. So does `GetTaskData`
  of a run that ended (0017).
- Provisional: that may be the journal's own database, because history has a schema of its own, `history`, with its own
  table of migrations. In one schema the two sets of migrations would share a table, each refusing the other's
  versions.
- Provisional: the local stack (`compose.yaml`) keeps it in a second database, `history`, on the journal's Postgres,
  and accepts what that shares. Postgres makes it with a new volume; an older one needs it made once, by the command
  written in that file.
- Postgres 15 or later is assumed: only from 15 on does `starts_with` use the index of keys. An older one would search
  the lists instead, with the same answers, slower (not run). The tests run on Postgres 17.

**Written inside every server, by one at a time.** Provisional. For each shard one server holds a session advisory lock
in the history database, and the others ask for it every 5 s. A batch of facts and the cursor, `projected.seq`, are
written in one transaction, so a batch is in history whole or not at all, and one whose cursor moved under it is
refused. It commits with `synchronous_commit` off, since rows and cursor are lost together and the journal still has the
facts. TCP keepalives (5 s idle, then 3 probes 1 s apart) make Postgres drop the session of a server that vanished, and
with it the lock. One step may take 60 s, and reads at most 1,000 facts and 16 MiB of them, the limit of a journal
batch, since the process that holds them also schedules. A journal that was set back, a fact this binary cannot read, or
a hole in the journal stops that server writing history until it is started again; another one, such as a newer binary,
can take the lock. Any other error is tried again and said once in each outage. The statements of history's sessions are
not logged, or sqlx would warn of each slow one with its whole text. When this costs the servers, it becomes a
deployment of its own.

**A journal that was set back**, by a restore to an earlier moment or by a failover that lost its last facts, is no
longer the one that history was made from. A server that takes the lock knows it by its end, if that is before the
cursor. Once it has grown past the cursor it is known by the fact there, whose time is compared with the one that
history read, with every page. What an operator does then: drop the schema `history` (`drop schema history cascade` in
its database) and start the servers again. History is then built anew from the facts that the journal still has. Runs
older than those are lost by it, and a gap is recorded where the journal's first facts are gone.

**Only runs it saw whole.** Provisional. The journal lets go of facts after 30 days (0008), so history that starts late
on an old journal, or stops for longer, finds a gap. It records the gap, deletes the runs that had not ended, passes
over later facts of runs it does not hold, and takes from the latest snapshot the flow versions registered in the gap
and whether the journal tells who caused a failure (0012). That snapshot may be later than the gap's end, and the
feature enabled in between: when history reads the fact that enabled it, it takes back whom it had blamed before that.
`TaskFailed` names no attempt, so a run carried across a gap would get a wrong history. The answers list the gaps.

**Nothing else is deleted from history.** Provisional: nobody has asked for a policy of deletion, and history is small
for what it keeps, a row for each run, task and attempt (the sizes are under "What it costs").

**Past the journal's retention history is the only copy of a run.** The journal lets go of facts after 30 days, and
there is no archive of them, so only what is younger can be built again. If older runs matter, the history database
needs a backup. (The first migration's comment says that all of it can be built again. It stays as it is: a database
that has run a migration refuses one that was changed.)

**Three calls of the console, which any node answers from the history database.** `ListEndedRuns` gives ended runs, 50
a page, the latest end first, by flow, by end and by the start of a key. `GetPastRun` gives one run with every attempt
that ran, up to the limits below, who caused each failure and why. `GetRecentRuns` gives the latest runs that ended, of
one flow or of all, as many as asked from none to 50, and how many failed: the runs of that flow, or of all, that ended
as failed no earlier than 24 hours before the answering node's clock. Cancelled runs are not counted, and a run that
history lacks for a gap is not counted either. All three say how far history has got, which may be behind the node that
answers. They take no turn of the node's loop and read no lease. Each read has 3 s, the wait for a connection included:
the read pool of 4 connections does not bound a whole call, since a database that has gone silent is waited for. What
went wrong goes to the log, and the browser is told one of two things, neither with the store's words. A stored flow,
task state or trigger that this binary cannot read, as a newer server may write them, gives "this server cannot read
what history holds of this run". An outcome or a cause of failure that it does not know fails the read itself and comes
out as "history did not answer"; `ListEndedRuns` and `GetRecentRuns` then fail for the whole answer if that is the cause
of a listed run's failed task.

- A past run's page is built by the code that builds a node's page, from the same shapes, made of the rows. With both
  features of 0012 on, it is the page that a server which saw the whole run showed at its end, with every attempt whose
  span fits (below), where a server's page stops at 200. Without `attempt-times` history still has the times, which
  every fact carries, while a node's state does not.
- Provisional: ended runs are ordered and paged by their end, not by their creation: a list by end is what an operator
  reads after something happened, and it is what the indexes serve. A call can ask for those that ended before a time.
- Provisional: history finds a key by its start and with regard to case, which an index can do. The list of unfinished
  runs goes on finding any part of it.
- Of a run with more than 10,000 attempts, 10,000 are read, the latest of every task before any other, and the rest are
  counted as left out. Fewer than that may be shown (below).

**Building a past run's page is bounded**, because the process that builds it also schedules. Its spans take at most 8
MiB, both copies of each counted. No run's page was measured for size; the largest page that was is an overview of
8,554,852 bytes (0015). Which attempts stay is decided as for those beyond 10,000: the latest of every task before any
other, then the latest assigned. The answer counts both together as left out, and of those that were read, not one that
never had a span. When not even one attempt of each task fits, as with thousands of failed tasks and long reasons, the
tasks whose latest attempts were assigned first have no span; their rows still say how each ended and why. Two such
pages are built at a time. A place is taken before the rows are read, so the rows of no more than two runs are held
either, and a third call waits for one within the 3 s it has for the wait and the read, then is told that history did
not answer. The page is built on a thread for blocking work. A browser that gives up while the rows are read frees its
place at once; once building has begun, the place is free when it ends.

## What is not recorded

| In history | When it is missing | In the answers |
| --- | --- | --- |
| a run's start | it was cancelled while queued | `started_ms` is absent |
| an attempt's start | its agent never accepted it | no span |
| who caused an attempt to fail | it did not fail, or failed before the feature `failure-cause` (0012); a lost attempt always reads as lost | `FAILED_BY_UNKNOWN` |
| a failure's reason | none was given, or it was before `failure-cause` | empty |
| when a flow version was registered | it is known from a snapshot, after a gap | not sent |
| when a gap began | history held nothing before it | `Gap.from_ms` is absent |

The outputs of tasks are kept from the second migration on; of a task that succeeded before it they are not recorded
(0017).

## What it costs

From [history-cost.md](../evidence/history-cost.md), measured on one machine, the reads at the store and not through the
console:

- With history on the journal's own Postgres, that Postgres wrote 304,000 to 324,000 kB of write-ahead log in the time
  of a run instead of 143,000 kB, more than twice as much.
- What it costs the start of tasks was not resolved at 2,000 tasks a second. One of six runs with history had a p99 of
  438 ms and a slowest start of 1,282 ms; the cause is not known. A run without history was once seen with as long a
  tail, outside those six.
- History projects about 91,000 to 96,000 facts a second. 1,000,000 runs of three tasks take 1,848,227,507 bytes.
- Over 1,000,000 runs a page of ended runs or one run's page is read in 9.5 ms at the slowest of 20 in the first of two
  runs of the measurement and 11 ms in the second, unless a key's start has to be searched for through the runs. Then it
  took up to 45 ms at the median in both, and at the slowest 363 ms in the first and 492 ms in the second. At 200,000
  runs such a search took 18.54 ms at the slowest in the first and 73.35 ms in the second; the cause is not known.
- The count of failed runs is read through the indexes of the lists. Over 1,000,000 runs, in the second run, counting
  50,000 failed runs of all flows took 5.7 ms at the median and 35 ms at the slowest of 20, and the latest 50 runs of
  one flow with its count of 2,500 took 2.1 ms at the median and 3.3 ms at the slowest.

## Limits known

- **A password under a misspelt key** of a database URL's query, the journal's or history's, or in a line of a `.pgpass`
  file that cannot be read, is logged with a `RUST_LOG` that lets warnings of sqlx's `sqlx_postgres::options` through.
  The servers' own filter does not. It is silent then also on why a `.pgpass` file was passed over (its permissions too
  open, or it could not be opened): the log says only that the login failed.
- **A login that switches to a role named `history`** (`role` in the URL's options, `alter role ... set role`, or a
  pooler that maps users) fails at the journal's migration, since its sessions look first in the schema named like the
  role. A login of that name is provided for: its sessions of the journal look in `public`, so a journal that it keeps
  elsewhere would seem to be missing.
- **Shards that share one journal database** also share its partitions by day, so one of them may keep old facts around
  a hole. That reads as a loss and stops the shard's history. Shards are not built.
- **A key's start that very many old runs have** is slow, and slower as history grows. Only the 3 s of a read bound it.
- **The failed runs are counted anew by each `GetRecentRuns`**, which takes longer the more of them the period has.
  Only the 3 s of a read bound it.
- **A server that froze** between two batches and is still there keeps the lock until it wakes, and history waits. In a
  batch or a read, Postgres ends its session after 60 s of waiting for the server's next statement: an open
  transaction keeps Postgres from cleaning up in the whole database, which may be the journal's. A session that is
  still sending the frozen server an answer is not waiting so, and stays.
- **A standby's reads of the journal** now also look up the fact before the page, which only history uses. What that
  costs a standby was not measured.
- **A page of the journal that takes more than 60 s to write** is begun again for ever. The log warns of it, and may
  warn again: the statement that was cut off can go on in Postgres and keep the lock, and a server that finds the lock
  taken counts its outage as over.
- **A journal that was set back is not always known by the fact at the cursor**: not if the new fact there has the very
  same millisecond, nor if the journal has let go of it.
- **Calls of history are not limited in number**, only the past pages that are built at once. The pool and the 3 s bound
  each read, not how many ask.
- **A read that was given up can keep one of the read pool's 4 connections.** sqlx 0.9.1 tests a dropped connection with
  a ping before it takes it back, without a limit, and sets no keepalive on its socket. So when history's database stops
  answering and does not close the connection, a read keeps the connection it had until the database answers or the
  socket fails. With all 4 held, every call of history on that node is refused after the pool's wait of 2 s; scheduling
  is not touched. By the code of sqlx, not run: a connection that hangs while it is made, or while it is checked before
  use, is dropped at that wait and keeps nothing.
- **Only the spans of a past run's page are capped in bytes.** Its task rows, with their reasons, its edges and params
  are what a node's own page of the run holds, and the flow and the params bound them; how large edges can get is in
  0015, "Limits known". The two places bound the pages being built and the runs being read, not the answers that wait to
  be read (0015). Encoding and compressing a page are still done on the async threads. How long any of this takes for
  the largest page was not measured.
- **A queue for past runs' pages can refuse all others.** Places are given in the order they are asked for, so one who
  keeps more than 3 s of large pages waiting has every other `GetPastRun` refused for as long as that lasts.
  `GetTaskData` of runs that ended uses the same two places (0017), so it can make a `GetPastRun` wait or be refused,
  and the other way round. A share of the places for each caller would close it, which needs the listener to tell
  callers apart.

## Not built

- Deletion, lineage, audit, metrics, search in parameters, and rebuilding history from an archive.
- A pause between two batches once history has caught up. A batch is written for every commit it hears of, so the rows
  of one run and task are written several times; a pause might write most of them once and save write-ahead log. Not
  measured.
