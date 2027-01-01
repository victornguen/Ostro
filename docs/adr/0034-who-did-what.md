# 0034. Who did what

Status: accepted, 2027-01-01; amended the same day by 0035, by which old days of the record can leave. Amends 0028 and
0031, whose lines in the log were the only trace of who made a change.

Servers know who calls (0028, 0029, 0033) and what each may do (0031, 0032). Nothing said afterwards who did what. The
calls that change the journal dropped the caller before the leader decided, and a change of roles was a line in the log,
which a server that stops can lose.

## Decision

**A table `audit` in the journal's Postgres has a row for each change that a caller made, written in the transaction of
the change itself.** A change that is committed has its row, and a row is there only for a change that is committed. The
exceptions are `AgentGone`, below, and `Cleanup` (0035).

### What has a row

Twelve calls, over `Control` or the console, and `Cleanup`, which 0035 added:

| Call | `target` | `details` |
| --- | --- | --- |
| `PutFlow` | the flow | `version` |
| `Deactivate` | the flow | |
| `SetPaused` | the flow | `paused` |
| `SetLimit` | the limit | `capacity` |
| `Trigger` | `run:ID` | `flow`, `key`, `run`. Never the parameters: they may be large, or secret |
| `Cancel` | `run:ID` | |
| `AgentGone` | the agent | |
| `EnableFeature` | the feature | |
| `PutRole` | the role | `before` (`null` if there was none) and `after`, its permissions; `grants`, how many have it |
| `DeleteRole` | the role | `before` |
| `Grant`, `Revoke` | the subject | `role` |
| `Cleanup` | `data` | `journal_days`, `history_days`, `audit_days`: the ages it goes by, `null` for a kind that is left alone |

Each row also has `id`, `at`, `shard`, `epoch`, and of the caller:

- `actor`, the name, and `proven`, the word for how it was proven: `token`, `oidc` or `webhook`. A name is unique only
  together with it (0029). Only the word is kept, also if a newer server says more about the proof.
- `groups`, as they were at the call.
- `via`, the server that passed the call on for the person. Empty if they asked the leader themselves.

On a server that asks nobody who calls all of these are empty. What was done, and when, is recorded there too.

**A row needs a change.** A call that changed nothing has none: a limit that is already so, a key that has its run, a
flow that is published again as it is, a run that is being cancelled already. So the leader does not ask whether its
decision has facts, as a decision also has those of a schedule or a timer that was due just then. It looks for the one
fact that only this call makes, for example `SchedulePaused`, and for `Trigger` a `RunCreated` that is not a
schedule's.

**`AgentGone` is the exception, and always has a row.** Which agents are connected is not in the journal: a new leader
learns it from the agents themselves. So an agent that held nothing leaves no fact when it is said to be gone, and yet
the leader gives it no more work. It is a person's word that a worker is dead, it needs `operate`, and it is rare, so it
is recorded also if the agent was idle or unknown. Its row goes with the facts that follow at once, or in a batch of its
own. It does not say how many attempts the agent held: what the leader decides at that moment can belong to other runs
too, and the rest of a large agent's attempts follow in later batches.

**`Cleanup` is the other exception (0035).** It removes old data in many transactions, so its row is written first and
alone, under the same check of the epoch, and nothing is removed before it is committed. So the row says who asked and
with what ages. It may stand for a run that then removed less, or nothing: what went is in the answer and in the log. A
dry run has no row.

### How a journal call is written

The caller travels with the command to the leader's loop, beside the input. The core does not see it, and no fact has
an actor: the state that servers fold from the journal is as it was. `Store::append` writes the rows in the same
statement as the facts and the run keys, and under the same check of the epoch. A leader that lost its lease writes
neither. Rows count toward what one batch may hold. The caller hears that the change is made only after the commit, as
before.

`at` is the time of the facts in the same decision. For roles it is the database's time. Both are whole milliseconds.

`Store::change_access` writes its row in the transaction that changes the roles, which closes the cost that 0031 named.
The line in the log stays.

### What cannot be recorded is not done

The file of tokens can have names and groups of any length, and so can what another server says. If those of a caller
would make a row of a batch larger than 256 KiB, or have a zero character, which Postgres has no place for, each of
these calls is refused with `FAILED_PRECONDITION`. The message says which it is and not what the name was. Names and
groups from a provider or a service are short and plain already (0029). The table itself checks nothing: a batch that
Postgres refuses would be tried again until the leader loses its lease.

### The table

It is cut by days of UTC, as `fact` is, so that old days can leave whole. `id` comes from one sequence, and whoever
writes holds the lease row first, so within a shard a later commit has a higher one.

The same upkeep makes the days of both tables. **A term needs only the day it begins in:** the new leader makes today's
if they are missing, and ends its term if it cannot. The 7 days ahead come right after, beside its work, and then every
hour, or after a minute if they could not be made. A new day needs the whole table for a moment and waits 200 ms for it.
So whoever reads one of the tables in a transaction that stays open, as a dump does, delays the days ahead and ends no
term. The leader's writes to that table wait behind each try, so a batch can take 200 ms longer, once a minute while the
reader stays. What still stops changes is a missing today: the day began, none of the tries before could make it, and somebody
still reads. The leader's batches are then refused until its lease runs out, and no term begins until the reader is
done.

**No call of a server changes a row, and none removes one before its time.** Rows leave only as whole days, once they
are older than `OSTRO_KEEP_AUDIT_DAYS`: by the leader itself, or by a `Cleanup`, which is on record and cannot ask for
less (0035). Whoever sets that variable, or can write to the database, can have rows removed sooner, and the record does
not show it. Whoever can write to the database can change any row too.

### Reading it

`GetAudit` needs `admin`. Any server answers it, as the rows are in Postgres and not in the leader's state. It gives the
newest first, 100 or up to 1,000, and says whether there are more. `actor`, `action` and `target` are each the whole
text or left out; `since_ms` is a time.

```sh
ostro-server audit --actor alice --since 2027-01-31T00:00:00Z
ostro-server audit --target group:data-eng
```

A line is `id`, time, actor, proof, server passed through, call, target and details, with a tab between them. A
character that a reader does not see is written out, as `\u{a}`, so a name cannot make a line of its own. If there are
more, the last line is `more` and the option for the next page, `--before` with a word that is not to be read.

An answer ends before its rows take more than 3 MiB, and Postgres is asked for 50 rows at a time, so large ones after
the end are not read. One that takes longer than 5 s is given up with `DEADLINE_EXCEEDED`, which says to narrow the
question.

**Pages go by time and then `id`, the newest first,** and not by `id` alone. `at` is what the table is cut by, so
Postgres reads the newest day first and stops when the page is full. With 600,000 rows over 60 days, the plan of a page
without a filter is an `Append` of the days from the newest back, each by its primary key `(shard, at, id)`. It looked
into 5 of 60 days, the four newest of which had no row, and the other 55 were `never executed`. A page from the middle
looked into one day. By `id` alone it read the whole table. The plans are in
[audit-cost.md](../evidence/audit-cost.md).

Each filter has an index in the same order: `actor`, `target`, `action`. Of the actor and the target only the first 256
characters are in it, as an entry of an index has room for about 2,700 bytes, and the whole text is compared after.

## What this costs

- **Each change writes one more row,** with its entry in four indexes, about 410 bytes in all for a caller with a short
  name and one group, `alice` of `data-eng`. Every row has all the groups of its caller, so many groups make it larger.
  One server answered about 3 % fewer `Trigger` calls a second at the median of three runs, and the median answer took
  0.3 to 0.7 ms longer. The machine was busy, and runs of one build differ by more: see
  [audit-cost.md](../evidence/audit-cost.md).
- **A filter that matches few rows looks into the index of every day,** back to the first or to `since`. In the same
  table one for 12 rows of 600,000 looked into all 60 and read 124 blocks.
- **The table only grows unless an age is set for it** (0035). None is by default.
- **A page takes a lock on every day that is kept,** and on each of its indexes, before it reads any: five for a day.
  With 60 days a page took 305 locks, and with 365 days 1,830, and its plan took 117 ms the first time in a session and
  10 to 14 ms after. `--since` spares none of them: with the last day alone asked for they were as many. The room for
  locks is the database's, shared by all its sessions, 6,400 by Postgres's own settings. Reckoned and not run: after a
  year about four pages at once would fill it, and after three and a half years one. Postgres then refuses whoever needs
  one more, which may be the leader. An age for the record (0035) bounds the days, and with them the locks.
- **A leader of an older build writes no rows,** also for a change that a newer server's console passes on to it. So
  while servers are replaced, and after a roll-back, the record has gaps, and nothing in it says so.
- **The actor is as good as the proof.** A server's token can speak for anybody (0028), and the record then has the name
  that it gave, with the server in `via`.
- **A change can be made and its caller not told,** when the connection breaks or the leader steps down. The record then
  says that it was made.
- **Rows of two kinds can be out of order by a little.** A role's `at` is the database's clock and a run's the leader's.
  The order of commits is that of `id`.
- **Names of people are kept** with what they did, for as long as the rows are: for ever, if no age is set.

## Not done

- **Refusals,** by a permission or by the leader. They stay lines in the log. A row needs a change to be committed with,
  and a table that somebody without any right can fill is a way to fill the disk.
- **Signing in, and reads.** They change nothing, and there are many.
- **Calls that changed nothing,** for the same reasons.
- **What the system does by itself:** schedules, retries, a worker lost by its lease, and agents that connect. The
  journal has what follows from them, and nobody asked for it.
- A page of the console, and who started a run on the run's page.
- Sending the record to another system, and signing rows so that a change by a database administrator would show.

## Checked by

`crates/store/tests/memory.rs`, for both kinds of journal: `inv3_an_audit_row_is_written_with_its_batch_or_not_at_all`,
with facts and without, every filter, pages of each size, and a page that ends before it is too large.
`crates/store/tests/journal.rs`: which days a page looks into, how many large rows it reads, one that is given up, and
the days that are made. `crates/store/tests/access.rs`: a row for each change of roles, none for one that changes
nothing, is refused or has an old epoch. The unit tests of `crates/server/src/identity.rs`: what is recorded of each
kind of caller, and who is refused; of `crates/server/src/leader.rs`: a call that changed nothing while a schedule was
due, and a batch with audit rows counted as the journal counts it. `crates/server/tests/audit.rs` asks real servers:
each of the twelve calls twice, in the transaction of its fact; a change through a standby's console; a server that asks
nobody; an idle agent that is gone while the database refuses the row at first; the next leader's rows; a term that
begins while a reader keeps the days ahead from being made; the command; and a caller that cannot be recorded, with each
call.
