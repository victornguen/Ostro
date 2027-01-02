---
title: The journal
description: How facts are written to Postgres in fenced batches, how the state is rebuilt, and how long anything is kept.
---

# The journal

A server can die at any moment. Whatever it knew only in memory dies with it. It may also have told an agent to start a task and written nothing down. %product% avoids this with one place that holds every decision, the journal, and one rule: nobody acts on a decision before it is there.

[How it works](/how-it-works#what-a-fact-is) shows a fact, and what decide and fold are. This page is about how facts are stored and how long they stay.

## Decide and fold, once more

Decide does not change the state directly. It makes a fact and folds it at once. So the leader's state is by construction the result of its own facts, and a standby that folds the same facts gets the same state. Fold makes no choices. Which task becomes ready or is skipped is always a fact of its own.

Fold also refuses a fact that is older than the one before it. Time in the journal never goes back.

Not everything is a fact. Which agents are connected, lease renewals, deadlines and timers live only in the leader's memory. A new leader [rebuilds the deadlines and timers](/learn/leader-and-standbys#a-takeover-step-by-step), and the agents connect to it again.

## Sequence numbers

The journal is a table in Postgres, or [in YugabyteDB](/guides/yugabytedb). Each row is one fact: its sequence number, its time, its kind and the JSON bytes. The numbers have no gaps. Whoever reads the journal folds fact after fact in order. A reader that finds a gap, a kind it does not know, or a fact that does not fit the state stops. It does not fold past it.

A single row, the [lease](/learn/leader-and-standbys#the-lease), says who leads and what the last sequence number is.

## One batch, one transaction

The leader does not commit each decision alone. It collects facts for 10 milliseconds and writes them together. While one batch is being written, the next one fills.

A batch is one statement in one transaction. It does four things:

1. It moves the last sequence number in the lease row forward, only if the epoch is the writer's and the number is the one the writer expects. It also renews the lease.
2. It inserts the facts with the numbers that follow.
3. It writes the [keys of new runs](/learn/runs-and-attempts#run-keys).
4. It writes the rows of [the record of who did what](/guides/audit), when the batch has any.

If the first step matches no row, nothing is written. This is [the fence](/learn/leader-and-standbys#the-fence). The sequence numbers are computed in the same statement, so no writer can commit a gap or use a number twice.

Once the commit has answered, the leader notifies the standbys, on a connection of its own. A notification that is lost only delays a standby: it reads the journal every second anyway.

<BatchSteps />

Messages to agents and answers to clients leave only after their facts, and all facts before them, are committed. An agent is never told to start a task that the journal does not show as running.

A batch holds at most 5,000 rows and 16 MiB. One decision makes at most 4,500 facts. Work beyond that goes into the next decision, at once.

::: warning A commit is as safe as your Postgres
The leader sets `synchronous_commit = on`. That waits for a synchronous standby only if the database has one, and nothing checks at start that it does. Without one, a failover of Postgres [can lose facts](/how-it-works#what-was-measured) that agents and clients were told of.
:::

## Snapshots

Folding the whole journal on every start would take longer and longer. So each standby writes a snapshot of its state every 300 seconds, when something has changed. `OSTRO_SNAPSHOT_SECS` changes the period. The last three snapshots are kept, in Postgres. A snapshot that takes more than 35 seconds to send there is not written: see [when a connection falls silent](/learn/leader-and-standbys#when-a-connection-to-postgres-falls-silent).

A server that starts loads the latest snapshot and folds only the facts after it. If it cannot read that snapshot, it does not try an older one. It stops following and never leads, because a newer build may have written things it would skip.

## Days, and what is dropped

The journal is split into one partition for each day, in UTC. The leader makes them seven days ahead. A whole day is dropped at once, when both of these hold:

- it is older than `OSTRO_KEEP_JOURNAL_DAYS`, 30 days by default and at least;
- the oldest kept snapshot already covers all of its facts.

A server that runs alone writes no snapshots, so nothing is dropped for it.

At most 8 days go in one transaction, and none while the clocks of the database and of the server are more than a day apart. [How long data is kept](/guides/retention) has the settings and the command that removes old data now.

A new leader needs only the partition of the day in which it begins. It makes the days ahead beside its work. So a long transaction that reads the journal from outside, such as a dump, delays them, and does not stop a server from leading while today's partition is there.

The database can also record which days have been archived. Once archiving has begun, a day that is not recorded as archived is not dropped. No server or command of %product% archives yet.

Run keys are never dropped, so a key is not used twice even when its run is long gone.

## Run history

The state holds runs that are not finished. A server also remembers the latest ended ones in memory. To keep them all, set `OSTRO_HISTORY_URL` to a Postgres database.

The servers then copy every run that ends into rows for runs, tasks and attempts. One server at a time does the writing. The rows are made from committed facts, and nothing is decided from them.

::: warning What to know before you turn it on
On a Postgres server of its own, history that is slow or away leaves scheduling as it is. On the journal's server it shares the disk, the write-ahead log and the read load. Old runs leave it only [if you set an age](/guides/retention), so watch its size. Once the journal has dropped the days of a run, after 30 days by default, history is the only copy, so back it up if that matters.
:::

If the writing of history stops for longer than the journal keeps facts, it finds a gap. It records the gap and does not guess what was in it.

What history costs was [measured](/internals/measurements). The [console](/guides/console) reads it.

## Next

[Leader and standbys](/learn/leader-and-standbys): who is allowed to write the journal.
