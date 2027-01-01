# 0035. How long data is kept

Status: accepted, 2027-01-01. Amends 0008, whose journal had a fixed age, 0016, whose history only grew, and 0034,
whose record did too.

Almost nothing left. Days of the journal went after 30 days, a fixed number. The history of ended runs grew without end,
and so did the record of who did what, whose list locks every day that is kept (0034). Nobody could say how long a
deployment keeps its data, and nobody could remove any of it but by SQL.

## Decision

**Three settings say how long each kind is kept, the leader removes what is older, and an administrator can have that
done now, after seeing what would go.** Only rows of Postgres are removed, never an object of the object store.

| Setting | Days | Unset | What goes |
| --- | --- | --- | --- |
| `OSTRO_KEEP_JOURNAL_DAYS` | 30 to 3650 | 30 | days of the journal, whole |
| `OSTRO_KEEP_HISTORY_DAYS` | 1 to 3650 | kept for ever | ended runs with their tasks and attempts, and versions of flows that no run of the history uses |
| `OSTRO_KEEP_AUDIT_DAYS` | 1 to 3650 | kept for ever | days of the record of who did what, whole |

Each server reads them at its start. Anything else than a whole number in the range stops the start, with the name and
the range. The values in force are one line in the log.

**The journal is never kept for less than 30 days,** by the setting or by a call. Nothing archives a day before it goes,
and the history is written from the journal. So a history that fell behind by more than the journal's age loses runs for
good (0016). 30 days is what every deployment had.

A day is old once it is before today less so many days, in UTC: with 40, one of 41 days ago goes and one of 40 stays.
A run is as old as its end, by the clock of the history's database.

## What leaves, and what does not

| Data | Removed by |
| --- | --- |
| Facts of the journal | their age, if the snapshots cover the day and it is archived where a shard archives |
| Ended runs in the history, with tasks, attempts and the outputs that are in the rows | their age, if one is set |
| Past versions of flows in the history | the last run that used them, with such an age, but never the newest of a flow |
| The record of who did what | its age, if one is set |
| Runs in the history that have not ended | never by an age. A gap in the journal removes them (0016) |
| Gaps of the history | nothing. There is one row for each loss |
| **Run keys** | **nothing** |
| Snapshots | the next ones: the latest three stay (0008) |
| Versions of flows in the state of each server, and so in every snapshot | nothing: each version that was ever published stays there. No age applies |
| Ended runs in the state of each server | the core, as before. No age applies |
| Roles and grants | `delete-role` and `revoke` (0031) |
| The lease, the lists of schema changes, which days were archived, and which shards archive | nothing. They hardly grow |
| Logs, values, source and code in the object store | nothing here. A rule of the bucket, if somebody makes one |
| Files of an agent | the agent, as before (0005, 0013, 0019). Values and logs that are kept on its disk stay until somebody removes its directory |

**Run keys stay, because the table is what keeps a key from making a second run** (invariant 5). An hour after a run
ended nothing else knows the key. A row has no time either. So a key whose run left the journal and the history long ago
still answers that it has its run, with a number that no page can show.

## The pass

The leader makes the days ahead and then removes, right at the start of its term and every hour. It does so beside its
work, over other connections than the one that holds its lease, and the removal never holds the row of the lease. If
more is left, or something could not go, it comes again after a minute, but for a run that is too large, see below. One
kind follows the other, and each has 10 s: the transaction that is under way then is the last. Ending it can take up to
35 s more for the days of a kind, and up to 8 s for the history. That is reckoned from the limits and was not run.

**Nothing goes while the clocks are more than a day apart.** What is old is reckoned by the clock of the database, and
the lease goes by it too. So a clock that jumps ahead would make everything old at once, and begin a term that removes
it at once. Before each transaction the server compares the time of that database with its own. If they differ by more
than a day, the kind `stopped` and says so, in the call, in a dry run, and as one warning in the log for each pass. This
holds for the days that a standby drops too. It does not cover two clocks that are wrong in the same way, as on one
machine or behind one time server, nor a clock that is wrong by less than a day, by which something can go up to a day
early.

**One pass at a time on a server.** A call that meets another, or the leader's own pass, is refused with `ABORTED` and
"a cleanup is under way", before anything is written. That holds for a dry run too. Each pass takes connections that the
rest of the server needs, and a client that gives up does not end its call. The leader's own pass that meets a call
comes again after a minute.

What went is a line in the log: the kind, how many, and up to which day. Nothing is logged if nothing went. The core is
not asked, no fact is written, and the state that is folded from the journal is the same after as before (invariant 6).

**Days of the journal and of the record go at most 8 in one transaction, the oldest first.** To drop a day Postgres
locks the whole table until the transaction ends, and the leader writes to it every few milliseconds. Before this, every
day that could go went in one transaction. Once an age is shortened that can be hundreds, with a lease of 5 s.

`drop_old_fact_days` does this for a few days of the journal:

1. It locks `fact_archiving`, so that no shard begins to archive meanwhile and no other drop runs.
2. It locks up to 8 days that are free to go against writing, and waits up to 2 s for each. Nobody but a late batch
   writes into a day that is so old.
3. It looks again which of them are free to go, as a batch may have been committed while it waited.
4. It drops them, and waits up to 200 ms for the lock on `fact`.

It answers how many went, how many are left that the next call can take, and how many wait for a snapshot or an archive.
For the record, `drop_old_audit_days` locks the table, for which it waits up to 200 ms, and drops up to 8 days. If
nothing is old it locks nothing.

**What a drop takes is said by a function that only reads,** `old_fact_days` and `old_audit_days`, and the drop itself
goes by it. So a dry run and a real one cannot differ.

**Ended runs leave the history 1,000 at a time,** and no more in one transaction than have 20,000 tasks together, those
that ended first before the others. Each transaction first locks the row that says how far the history has got. Whoever
writes history moves that row with every batch, so the two take turns. Then the attempts go, the tasks, and the runs. A
run leaves whole, so what the pages count of those that stay is right. Each statement has 2 s, and a wait for a lock 1
s.

**If so many take longer than the 2 s, half as many are tried,** in runs and in tasks, down to one run. The size of
outputs is not counted beforehand, and a few large ones weigh more than many small ones. The search has no part in the
10 s of a pass, or a pass could end each time before anything went. Each pass begins with 1,000 again.

**If one run alone takes too long, the history `stopped`, and the answer and the log name the run and its flow,** with
its size as the likely cause. As the oldest goes first, the runs after it wait too. Whoever runs the database has to
remove it by hand: its rows in `history.attempt`, then those in `history.task`, then its row in `history.run`. To find
such a run holds up whoever writes history for up to about 20 s. So the leader by itself leaves the history alone for an
hour then, also if another kind has it come back after a minute. A call tries at once.

When no old run is left, the versions of flows that no run uses go, in a transaction of their own.

**The newest version of a flow stays, used or not.** The next run is most likely of it, and the history cannot write a
run of a version that it does not have. If a run comes of a version that did leave, the writer takes the version from
the state of the journal and writes it with the run.

## The call

`Cleanup` runs the pass now. It needs `admin`, and only the leader answers it: another server refuses and names the
leader. For this one call a number can take the place of each setting, in the same range, but for the record of who did
what, see below.

```sh
ostro-server cleanup --dry-run --history-days 90
ostro-server cleanup --journal-days 60 --history-days 90
```

A line for each kind says the days in force or `for ever`, and what went or would go. Then, where it applies, how many
days wait, that there is `more`, and why it `stopped`. One call removes for as long as one pass does. If it says `more`,
it is called again. A kind that cannot go now, for example because somebody reads the table in a transaction that stays
open, says so, and the others go on. The command then prints all lines and ends with a failure, so that a job that runs
it each night notices. `more` alone is no failure.

**A dry run changes nothing and leaves no row.** It takes no lock that a write waits for, and says what would go if the
call were made until nothing is left. For the record it answers also for an age that the call itself is refused with,
see below.

**A call cannot remove the record of who did what sooner than the deployment has set.** With `audit_days` below the
leader's `OSTRO_KEEP_AUDIT_DAYS`, or with any while that is not set, a call is refused with `FAILED_PRECONDITION` before
its row is written and before anything of any kind is removed. Otherwise whoever has `admin` could remove all that is on
record of them but the last day or two, with one row to say so. Ages that are as long or longer go. A dry run may ask
with any age, and then says what a call with that age would remove if it were let.

So an administrator can remove by a call: days of the journal past 30, every run of the history that ended over a day
ago, and of the record only what the next pass would remove anyway. This holds against whoever has `admin` and no more.
Whoever sets the variables of the servers can shorten the record's age, and whoever can write to the database can remove
any row of it, and the record does not show either.

**Every other run is on record, also if nothing was old enough.** The row has the action `Cleanup`, the target `data`,
and the ages that the run goes by: `{"journal_days": 30, "history_days": 90, "audit_days": null}`, where `null` is a
kind that was left alone. It is written first and alone, in a small transaction that locks the row of the lease and
checks the epoch. Only once it is committed is anything removed. So nothing goes for a caller who is not on record, and
a leader that was replaced before the call writes no row and removes nothing (invariant 3). The row is of today, so no
run drops it.

**A leader that is replaced during a removal stops.** Before each transaction it reads the epoch of the lease, without a
lock, and if that has moved it says "this server no longer leads" and removes nothing more. This holds for what the
leader removes by itself too. What can still end after the new term began is the one transaction that was under way. It
does no harm: it goes by the journal's rules, which Postgres checks in that transaction. So the row names who asked and
with what ages, and not the term in which each removal ran.

**This is the second exception to "a row is there only for a change that is committed"** (0034), after `AgentGone`. A
row can stand for a run that removed less than it meant to, or nothing. What went is in the answer and in the log.

What the leader removes by itself has a line in the log and no row, like everything that the system does itself.

## Servers that differ

**For the journal the shortest age counts.** Whoever leads goes by its own settings, and a standby lets go of the
journal's days too, after each of its snapshots and by its own setting. So an age has to be made longer at every server
before the data is that old, and one server that was forgotten undoes it.

**For the history and the record the leader's age counts.** While a server leads that has none, they are kept for ever.
And a leader without `OSTRO_HISTORY_URL` removes no runs, whatever its age: it has no history to remove them from. It
says so once, at its start. What a shorter age removed under one leader is gone under the next.

Beside servers of an older build, or after a roll-back:

- An older leader drops days of the journal past 30, whatever the setting of the others is: 8 an hour, and a standby 8
  after each snapshot. A journal that is to be kept for longer is so only once every server is replaced.
- It knows no age for the history and the record, so those stay until a newer server leads.
- It does not know `Cleanup`. The command then says: "the leader runs an older build, which cannot remove old data on
  request".
- A leader of the first build that knew `Cleanup` takes any age for the record from a call, down to one day: the refusal
  above came one build later, and holds only once every server that can lead has it.
- **An older server that writes the history cannot put a version back.** It would meet a run of a version that left, and
  try the same batch again until a newer server takes over the writing, as a server with that step taken out did. That
  takes a run that is newly created of a version that is neither the newest nor used by any run in the history.
  Scheduling does not wait for history.

`drop_old_fact_partitions`, which older builds call, still gives nothing back. A connection that has such a call
prepared is refused from then on if the function's result changes its type: tried on Postgres 17.12, "cached plan must
not change result type".

## What this costs

- **Removed is removed.** There is no archive and no way back but a backup. Past the journal's age the history is the
  only copy of a run (0016). Links to a run that left say that the history has no such run.
- **A drop makes the leader wait** for up to 200 ms, if somebody reads the table, and the leader tries once a minute
  while that lasts. One of its batches can take that much longer. It ends no term.
- **Whoever writes history waits for each transaction that removes runs.** Removing 200,000 runs with five tasks and six
  attempts each took 5.3 and 5.7 s, 1,000 at a time. The longest transaction took 0.85 s:
  [cleanup-cost.md](../evidence/cleanup-cost.md).
- **Deleted rows leave room in the tables that only Postgres's own vacuum takes back,** and the files do not get
  smaller. The tables of the history are not cut by days. How much room is lost for how long was not measured, and
  neither was the load on a history that shares the journal's server.
- **A history that is built anew writes runs that are already too old,** if its age is shorter than the journal's. They
  are written and then removed by the next pass, so the work is done twice, and until then the pages show them. The two
  take turns and end with nothing older than the age.
- **A version that is put back costs a load of the whole state,** once for each batch that needs one.
- **Looking for unused versions reads every run once** and has 2 s. In a history of many millions of runs that may not
  be enough. The versions then stay, which the log says, and the runs go all the same.
- **A long age for the journal or the record means many days, and a question to either table locks each that it cannot
  leave out** before it is planned. 0034 has the numbers for the record. For the journal nothing was measured above 30.
- **A server that runs alone writes no snapshots, so no day of its journal goes,** as before (0008). The call says how
  many wait.

## Not built

- **Anything for objects of the object store.** Logs, values, source and code stay until a rule of the bucket removes
  them, also those of runs that left the history. What such a rule may and may not do is not decided here.
- An archive of a day before it is dropped, and so a journal shorter than 30 days.
- Ages for single flows, or for the parts of a run.
- A history that is cut by days, whose old part could leave without leaving room behind.
- Settings that change while a server runs, and a page of the console.

## Checked by

`crates/store/tests/archive.rs`: the age of a day, 8 at a time, an older build's connection across the change, and a
reader of the record. `crates/store/tests/history.rs`: what leaves and what stays, batches, a late fact of a run that
left, a history that catches up while its runs are removed, and versions. `crates/store/tests/access.rs`:
`inv3_a_cleanup_is_recorded_only_under_the_lease_of_its_epoch`. The unit tests of `crates/server/src/keep.rs`: the
settings, `inv3_an_old_leaders_cleanup_writes_no_row_and_removes_nothing`,
`inv3_a_leader_that_is_replaced_in_a_cleanup_removes_nothing_more`, clocks that are far apart, where the server's own is
moved and not the database's, and both databases have one clock, runs that take too long together and alone, two passes
at once, a call that asks for the record sooner than it is kept, a pass that is out of time, and a kind that cannot go;
of `crates/server/src/projector.rs`: a version that is put back. `crates/server/tests/cleanup.rs` asks real servers: 40
old days and 1,500 runs beside a leader that works, a dry run and what the real one then removes, who may not call it,
the command, and `inv5_inv6_after_a_cleanup_a_key_stays_taken_and_the_state_is_rebuilt_the_same`.
