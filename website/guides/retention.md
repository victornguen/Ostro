---
title: How long data is kept
description: What the servers keep and for how long, the three settings that change it, and the command that removes old data now.
---

# How long data is kept

The servers remove old data from their databases: days of the journal, ended runs in the history and days of [the record of who did what](/guides/audit). By default only the journal's days go. The servers remove nothing from the bucket.

## What is kept, and for how long

| Data | Where | By default | Setting |
| --- | --- | --- | --- |
| the facts of the journal | the journal's database, by whole days | 30 days | `OSTRO_KEEP_JOURNAL_DAYS` |
| runs that ended, with their tasks and attempts | the history database | for ever | `OSTRO_KEEP_HISTORY_DAYS` |
| versions of flows that no run of the history uses, but for the newest of each flow | the history database | for ever | `OSTRO_KEEP_HISTORY_DAYS` |
| the record of who did what | the journal's database, by whole days | for ever | `OSTRO_KEEP_AUDIT_DAYS` |
| run keys | the journal's database | never removed | none |
| snapshots of the state | the journal's database | the last three | none |
| roles and grants | the journal's database | until you delete or revoke them | none |
| logs, values, published source and code | the bucket | not removed by servers | a rule of the bucket |
| logs and values of an agent without object storage | the agent's directory | not removed by any program | none |

## Set how long

Each setting is a whole number of days. Give every server the same.

| Setting | Range | Not set |
| --- | --- | --- |
| [`OSTRO_KEEP_JOURNAL_DAYS`](/reference/settings#ostro-keep-journal-days) | 30 to 3650 | 30 days |
| [`OSTRO_KEEP_HISTORY_DAYS`](/reference/settings#ostro-keep-history-days) | 1 to 3650 | for ever |
| [`OSTRO_KEEP_AUDIT_DAYS`](/reference/settings#ostro-keep-audit-days) | 1 to 3650 | for ever |

A server reads them at start. Any other value stops the start, and the message names the setting and its range. The server then writes one line to its log with the ages that it goes by: `how long data is kept: where servers differ, the shortest counts for the journal, and the leader's for the rest`. With the journal in [YugabyteDB](/guides/yugabytedb) the line ends `where servers differ, the leader's counts`. With an age for the history and no `OSTRO_HISTORY_URL`, that line says `does not apply here: no OSTRO_HISTORY_URL`, and a warning follows.

Days are whole days in UTC. With 40, the day 41 days ago goes and the day 40 days ago stays. A run is as old as its end, by the clock of the history database.

The journal cannot be kept for less than 30 days, by the setting or by the command. Nothing archives a day before it goes, and the history is written from the journal. A history that falls further behind than the journal's age loses runs for good, and a shorter age would leave less time to notice.

## What is never removed

- **Run keys.** They keep a key from making a second run. A trigger with the key of a removed run still answers that the key has its run, with a number that no page can show.
- **The newest version of each flow** in the history, used or not.
- **Runs that have not ended.** No age removes them from the history.
- **The gaps that the history recorded.**
- **Versions of flows in the state of the servers,** and so in every snapshot. Each version that was ever published stays there.
- **A day of the journal that no snapshot covers yet.** A server that runs alone writes no snapshots, so it drops no day of the journal. Once archiving has begun, a day that is not recorded as archived stays too. See [Days, and what is dropped](/learn/journal#days-and-what-is-dropped).

A removed run is gone from the console: a link to it says that history has no such run.

## Objects in the bucket

No server removes an object. Logs, values, published source and published code stay in the bucket, also when their run has left the history. A lifecycle rule of the bucket can remove them. You have to write and test such a rule. No server or command of %product% writes days of the journal to the bucket yet.

::: warning What a rule must not remove
A rule must not expire noncurrent versions under `artifacts/`. A task that reads a value reads the exact version that was written, and a later write to the same key makes it noncurrent.
:::

## How old data is removed

The leader removes it: when its term begins and then every hour, beside its other work. It takes the journal, then the record, then the history, for about 10 seconds each. The transaction that is under way then is the last, and ending it can take up to 35 seconds more for days and up to 8 for the history; those two figures were reckoned from the limits, not run. If more is left, or something could not be removed, it comes back after a minute. The exception is a run too large to remove, described below.

- Days of the journal and of the record go at most 8 in one transaction, the oldest first.
- Runs leave the history 1,000 at a time, the oldest first, and no more in one transaction than have 20,000 tasks together. A run leaves whole, with its tasks and attempts.
- In Postgres a standby also drops old days of the journal, at most 8 after each of its snapshots, by its own setting. In YugabyteDB it drops none.

If the database cancels a batch of runs because it takes too long, half as many are tried, down to one run. While nothing has gone yet, this search does not count towards the 10 seconds. If one run alone takes too long, the history stops there, and the answer and the log name the run and its flow. The runs that ended after it wait too, until whoever runs the database [removes that run by hand](#remove-a-run-by-hand). Finding such a run holds up whoever writes the history for up to about 20 seconds. So on its own the leader then leaves the history alone for an hour, even when another kind of data brings it back after a minute. A `cleanup` tries at once. Each pass begins with 1,000 again.

Three checks can hold a removal back:

- **The clocks.** Before each transaction the server compares the time of the database with its own: of the journal's database for the journal and the record, of the history's for the runs. If they are more than a day apart, either way, nothing of that kind goes, in a dry run too, and a standby drops no day. The log warns once for each pass: `old data stays where it is. Of at least one kind: the clock of its database and that of this server are more than a day apart: set the wrong one right`. Two clocks that are wrong in the same way, or a clock that is wrong by less than a day, are not caught, and with the latter something can go up to a day early.
- **The lead.** Before each transaction the leader checks that it still leads. A leader that was replaced removes nothing more. Only the one transaction that was under way can still end after the new leader began.
- **One removal at a time.** While a `cleanup` or the leader's own pass is under way on a server, another call is refused with `a cleanup is under way`, a dry run too, and leaves no row. A pass of the leader that meets a call comes back after a minute.

The log says what went: `dropped old days of the journal`, `dropped old days of the audit record`, `removed old runs from the history` and `removed versions of flows that no run of the history uses`, each with how many. Nothing is logged if nothing went. A database that failed, or a table that is held, gives a warning that starts with `cannot`.

Somebody who reads a table in a transaction that stays open, as a dump does, keeps its days from going. The leader waits for the table, tries again after a minute and stays the leader. In Postgres it waits up to 200 ms. In YugabyteDB a wait ends later than its limit, a drop is tried three times, two seconds apart, and the leader's writes are held up for seconds.

### Remove a run by hand

The warning in the log names the run and its flow, and `cleanup` says the same after `stopped: `. For example: `run 42 of the flow "etl" alone takes too long to remove, most likely for the size of its outputs or the number of its tasks and attempts, and the runs that ended after it wait for it`.

1. Back up the history database, the one in `OSTRO_HISTORY_URL`. Past the journal's age it holds the only copy of the run.
2. Connect to that database and look at the run. The flow has to be the one that the message names. Here the run is 42, and `0` is the shard: the value of `OSTRO_SHARD`, `0` unless you set it.

```sql
select flow, key, state from history.run where shard = 0 and run = 42;
```

3. Delete its rows in one transaction: the attempts, then the tasks, then the run, the order in which the leader deletes them.

```sql
begin;
select from history.projected where shard = 0 for update;
delete from history.attempt where shard = 0 and run = 42;
delete from history.task where shard = 0 and run = 42;
delete from history.run where shard = 0 and run = 42;
commit;
```

The first statement after `begin` takes the row that whoever writes the history takes with every batch, as the leader's own removal does. So nothing writes to the run meanwhile. The writing of history waits until `commit`, so do not leave the transaction open. Scheduling does not wait.

4. Run `ostro-server cleanup` to go on with the other old runs at once. Without it the leader comes back to them after an hour.

Nothing puts a removal by hand on the record of who did what.

## Remove old data now

```sh
ostro-server cleanup [--dry-run] [--journal-days N] [--history-days N] [--audit-days N]
```

The command runs the removal at once. It needs [`admin`](/guides/roles#permissions), and only the leader answers it. The command line finds the leader among the servers in `OSTRO_SERVERS`. A number takes the place of the leader's setting for this one call, in the same range. A kind with neither is left alone. The record of who did what is different: [a call cannot remove it sooner than is set](#the-record-goes-no-sooner-than-is-set). A call can take more than 30 seconds: it gives each kind about 10 seconds, and the transaction that is under way then still has to end.

::: warning What is removed is gone
Only a backup of the database brings it back. Past the journal's age the history is the only copy of a run. Make a dry run first.
:::

A dry run changes nothing and leaves no row. It says what would go if you ran the command until nothing is left. In this example no age is set, and the command passes an age of 1 day for the record:

```sh
ostro-server cleanup --dry-run --audit-days 1
```

```text
journal	30 days	5 days would go	1 days wait for a snapshot or an archive
history	for ever	0 runs would go
audit	1 days	9 days would go
```

A real run prints `removed` where the dry run says `would go`. This command without `--dry-run` is refused there, because no age is set for the record: `audit_days: a call cannot remove the record of who did what sooner than the deployment has set by OSTRO_KEEP_AUDIT_DAYS, which is not set at this server, so the record is kept for ever. Nothing was removed. A dry run may ask with any age`.

The output has one line for each kind, with tabs between its parts:

| Part | What it says |
| --- | --- |
| `journal`, `history`, `audit` | the kind |
| `N days` or `for ever` | the age that this call went by; a kind kept for ever was left alone |
| `N days` or `N runs`, then `removed` or `would go` | how much went, or would go |
| `N days wait for a snapshot or an archive` | days of the journal that are old enough and stay for now |
| `more` | the time for one call ran out: run the command again |
| `stopped: …` | this kind could not go on, and why; the other kinds still go |

If a line says `stopped`, the command prints all lines and then ends with exit status `1`, in a dry run too. So a job that runs it each night notices. A line that only says `more` is no failure.

The [command reference](/reference/cli#cleanup) lists every message.

### The record goes no sooner than is set

A call cannot remove the record of who did what sooner than the leader's `OSTRO_KEEP_AUDIT_DAYS` says. A shorter `--audit-days` is refused, and so is any while that is not set. The refusal comes before anything of any kind is removed and before a row is written. A dry run may ask with any age, and an age as long as the setting or longer is accepted. With 90 days set, a shorter age is answered with `audit_days: a call cannot remove the record of who did what sooner than the deployment has set by OSTRO_KEEP_AUDIT_DAYS, which is 90 days at this server. Nothing was removed. A dry run may ask with any age`.

Without this rule whoever has `admin` could remove, with one call, what the record says of them on all but the last day or two. To remove older days of the record, change the setting of the deployment: set `OSTRO_KEEP_AUDIT_DAYS` at every server and start it again. The leader then removes them by itself.

This protects only against `admin`. Whoever sets the variables of the servers can shorten the age, and whoever can write to the database can remove rows. The record shows neither.

## On the record

Every run of the command that the leader takes up, and that is not a dry run, is on [the record of who did what](/guides/audit), also when nothing was old. The row has the call `Cleanup`, the target `data` and the details `journal_days`, `history_days` and `audit_days`: the ages that the call goes by, and `null` for a kind that it leaves alone.

The row is written first, in a transaction of its own, and nothing is removed before it is committed. So a row can stand for a run that removed less than was asked, or nothing. What went is in the answer and in the log. The row has today's date, so the run that it records does not remove it.

The leader's own removals appear in the log and leave no row.

## Old and new servers together

Where the settings of servers differ, it depends on the kind:

- **The journal:** in Postgres the shortest age counts. The leader goes by its own setting, and a standby drops days of the journal by its own. To keep the journal for longer, set the longer age at every server before the data is that old. In YugabyteDB the leader's age counts alone, since a standby removes no days there.
- **The history and the record:** the leader's age counts. While a server leads that has none, they are kept for ever, and a leader without `OSTRO_HISTORY_URL` removes no runs. What a shorter age removed under one leader stays removed under the next.

While servers are replaced, and after a roll-back:

- A server of an older build drops days of the journal that are older than 30 days, whatever the others set: as leader at most 8 an hour, as standby at most 8 after each of its snapshots.
- A leader of an older build knows no age for the history and the record. They stay until a newer server leads.
- A leader of a build from before `cleanup` does not know it. The command line then says `the leader runs an older build, which cannot remove old data on request`.
- A server of an older build that writes the history cannot put back a removed version of a flow. If a run of such a version comes, it tries the same batch again and again, and writes no more history until a newer server takes the writing over. Scheduling goes on.
- A server of the build before this one has `cleanup` without the refusal of a shorter age for the record. While it leads, a call can still remove the record sooner than is set, until it is replaced.

## What it costs

Removing runs from the history was measured with 200,000 ended runs of 5 tasks and 6 attempts each, with 200 bytes of output for each task, 1,000 at a time. They left in 5.3 and 5.7 seconds in two runs. The longest transaction took 0.85 seconds in one and 0.38 in the other, and whoever writes the history waits for such a transaction. The measurement called the removal directly, without a server. It and Postgres 17.12 shared one machine, an Apple M4 Pro with 14 cores and 24 GiB, which was not idle: its load average was 10 at the start and 6 at the end. By this rate one pass of 10 seconds takes about 350,000 runs; that was reckoned, not run. The method and the raw output are in `docs/evidence/cleanup-cost.md`.

Dropping days of the journal and of the record was not timed. Removing runs while the history is written or read, a history that does not fit in memory, a slower disk, Postgres on a machine of its own and larger outputs were not measured.

- Deleting runs leaves room in the tables that Postgres's vacuum makes usable again. The files do not get smaller, and the database was 740 MB before and after. How the tables bloat over time was not measured.
- To find unused versions, the leader reads every run once, with 2 seconds for it. With many millions of runs that may not be enough. The versions then stay, the log says so, and runs still leave.
- A long age for the journal or the record keeps many days, and a question to such a table [locks every day](/guides/audit#what-it-costs). The journal was not measured with more than 30.

## What is not built

- Removing objects from the bucket.
- An archive of a day before it goes.
- An age of its own for a flow, or for parts of a run.
- A change of the settings while a server runs.
- A page of the console for it.
