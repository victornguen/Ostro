# What run history costs

**Result: history projects about 91,000 to 96,000 facts a second, and over 1,000,000 runs a page of ended runs or one
run's page is answered in 9.5 ms at the slowest of 20 in the first run and 11 ms in the second, unless a key's start has
to be searched for through the runs. Then it took up to 45 ms at the median in both runs, and at the slowest 363 ms in
the first and 492 ms in the second. At 200,000 runs such a search took 18.54 ms at the slowest in the first run and
73.35 ms in the second; the cause is not known. Counting 50,000 failed runs, in the second run, took 5.7 ms at the
median and 35 ms at the slowest. A search for a key's start takes longer as history grows, and a count as the failures
of the period grow, so none of these figures is a bound; the reads' limit of 3 s on a statement is.** That the count's
time does not grow with the number of runs is read from its plan, not from the timings: the made-up data fails one run
in twenty throughout. Nothing here is a target. The test was run twice: the tables under "Projecting" and "Reading" are
of the first run, and the one under "Counting the failed runs" of the second.

## Projecting

The facts of runs of three tasks, applied in pages of 1,000, the page the servers read. Only the time inside `apply`
counts.

| Runs | Facts | Time in `apply` | Facts per second |
| --- | --- | --- | --- |
| the first 200,000 | 2,984,021 | 32.7 s | 91,325 |
| 200,001 to 400,000 | 2,984,000 | 31.0 s | 96,180 |
| 400,001 to 600,000 | 2,984,000 | 32.2 s | 92,695 |
| 600,001 to 800,000 | 2,984,000 | 31.7 s | 94,143 |
| 800,001 to 1,000,000 | 2,984,000 | 32.8 s | 90,950 |

Within the first 200,000, the first 40,000 runs went at 78,300 facts a second, and the four following slices of 40,000
at 94,424 to 96,483.

The history database, by `pg_database_size`: 457,119,411 bytes with 200,000 runs, 1,848,227,507 bytes with 1,000,000.

## Reading

Each question asks for a page of 51, as a page of 50 and one more to tell whether there is more. Each was asked 20
times, one after another. A time is from the call to the rows in the client: the transaction's start, how far history
has got, the query and the commit. "Old" runs are among the first created.

| Question | 200,000 runs: median, slowest | 1,000,000 runs: median, slowest | Rows |
| --- | --- | --- | --- |
| any flow, every end | 1.62 ms, 9.48 ms | 1.63 ms, 9.46 ms | 51 |
| any flow, failed | 1.58 ms, 2.15 ms | 1.56 ms, 1.74 ms | 51 |
| one flow of twenty, every end | 1.53 ms, 1.88 ms | 1.53 ms, 2.23 ms | 51 |
| one flow, failed | 1.60 ms, 2.15 ms | 1.60 ms, 2.35 ms | 51 |
| any flow, before the middle of history | 1.49 ms, 1.61 ms | 1.43 ms, 2.24 ms | 51 |
| one flow, before the middle of history | 1.53 ms, 2.19 ms | 1.53 ms, 6.46 ms | 51 |
| a key's start that one run has | 1.36 ms, 1.49 ms | 1.38 ms, 1.74 ms | 1 |
| a key's start that 100 runs have | 1.60 ms, 1.75 ms | 1.57 ms, 1.67 ms | 51 |
| a key's start that 9,500 old runs have | 9.49 ms, 18.54 ms | 45.36 ms, 363.14 ms | 51 |
| a key's start that 95,000 old runs have | 6.25 ms, 6.43 ms | 44.34 ms, 47.09 ms | 51 |
| a key's start that every run has | 1.64 ms, 2.15 ms | 1.70 ms, 1.95 ms | 51 |
| a key's start that no run has | 1.34 ms, 1.48 ms | 1.25 ms, 1.48 ms | 0 |
| one flow and a key's start that 9,500 old runs have | 1.94 ms, 2.46 ms | 3.95 ms, 17.79 ms | 51 |
| one flow and a key's start that 95,000 old runs have | 1.76 ms, 1.87 ms | 3.52 ms, 5.12 ms | 51 |
| a key's start that only failed runs have, every end | 6.64 ms, 8.24 ms | 28.99 ms, 36.61 ms | 51 |
| a key's start that only failed runs have, failed | 1.75 ms, 2.32 ms | 1.80 ms, 2.17 ms | 51 |
| one flow and a key's start that only failed runs have | 1.87 ms, 2.15 ms | 2.93 ms, 3.98 ms | 51 |
| one run, which succeeded | 2.15 ms, 3.43 ms | 2.47 ms, 5.42 ms | 3 attempts |
| one run, which failed | 2.15 ms, 2.30 ms | 2.34 ms, 2.59 ms | 3 attempts |

No read failed. The first question's slowest answer, about 9.5 ms against a median of 1.6 ms, was there at both sizes,
so it is probably not chance; its cause was not looked into.

### The two slow shapes

A list is read for each end by itself, from the newest run back, until a page is full. When many runs have the key's
start, the database reads by end in this way rather than by key (the plans are in the raw output). The start is
decided in the index, so a run whose key does not match is not fetched, but it is still passed over. Two kinds of
question pass over many:

- **A start that very many old runs have.** Every newer run is passed over first. The keys with `k-001` are those of
  runs 10,000 to 19,999, and those with `k-00` of runs 1 to 99,999, in both but for the failed ones. Since no failed
  run has such a key, asked for every end these also pass over every failed run to the beginning of history: their
  times are of both shapes together, not of this one alone.
- **An end with fewer matches than a page.** That end is passed over to the very beginning of history, however new the
  matches are. The keys with `kf-` are those of the failed runs, so asking them for every end walks all runs that
  succeeded and all that were cancelled. Asking for the failed ones only was quick.

With a flow, only that flow's runs are passed over. A start that few runs have is read from the index of keys instead,
and was quick.

**The time stays linear in the runs passed over.** It is not a bound: a read is given up when a statement of it takes
3 s. 5,000,000 runs were not measured, nor at what size either shape reaches that limit.

The slowest answer for `k-001` over 1,000,000 runs, 363 ms, is eight times its median. It was the first question to
pass over that much of the index, so reading it into memory may be why; the single answers' times were not kept, and
this was not checked. The machine was also busier then, as said below.

## Counting the failed runs

The latest ended runs with the number of those that failed since a moment: in one transaction how far history has got, a
page as above of as many runs as are asked for, none included, and the count. Each question was asked 20 times, one
after another. The times of the made-up journal are the numbers of its facts, so all of its history is within a few
hours: "all of history" is what a count of the last 24 hours would read of it. "The latest tenth" counts from the end of
the run that was created when nine tenths of the runs had been.

| Question | 200,000 runs: failures counted | median, slowest | 1,000,000 runs: failures counted | median, slowest |
| --- | --- | --- | --- | --- |
| all flows, the count alone, all of history | 10,000 | 2.37 ms, 11.91 ms | 50,000 | 5.70 ms, 35.20 ms |
| all flows, the count alone, the latest tenth | 1,001 | 1.65 ms, 1.73 ms | 5,001 | 1.95 ms, 2.35 ms |
| one flow, 50 runs and the count, all of history | 500 | 1.85 ms, 2.11 ms | 2,500 | 2.09 ms, 3.33 ms |
| one flow, 50 runs and the count, the latest tenth | 50 | 1.74 ms, 1.85 ms | 250 | 1.62 ms, 1.81 ms |

- **The indexes are those of the lists.** The count of all flows is read through `run_by_end`, that of one flow through
  `run_of_flow`. The shard, the flow if one is asked for, the state and the end's time are all in the index's condition,
  so no run of another end, of another flow or from before the moment is passed over. No index was added for it.
- **The time grows with the failures counted**: over 1,000,000 runs, 50,000 of them took longer than 5,001. That it
  does not grow with the number of runs is read from the plan, not from the timings: the made-up data fails one run in
  twenty throughout, so both grow together there. It was not measured for more than 50,000 failures.
- **The plans** were index-only scans but for one: all flows over all of 200,000 runs was a bitmap scan of `run_by_end`.
  Postgres answers from an index alone only for pages that are marked as seen by all. By `pg_class`, as the `analyze`
  before the reads left it, 31 of 8,664 pages of `run` were marked at 200,000 runs and 12,332 of 29,401 at 1,000,000.
  How many rows of the table the counts fetched was not measured, nor what a count takes once all pages are marked.

The medians of the second run's other reads came out close to the first's. Some of its slowest answers were longer:
over 1,000,000 runs 10.94 ms for any flow, every end, and 492 ms for the start `k-001`, and over 200,000 runs 73.35 ms
for that start, against 18.54 ms in the first run; the cause is not known. It projected 92,607 to 96,195 facts a second
after the first 200,000 runs, and its database had 1,863,980,723 bytes with 1,000,000 runs.

It ran on the machine, the software and the Postgres described below, on 2026-12-25, with a load average of 2.7 to 4.1
and 58 to 56 GiB of disk free. Other containers were running on the machine, a local stack of this system and its test
services; what they did during the run was not looked at.

## Method

```sh
export TEST_DATABASE_URL='postgres://USER:PASSWORD@HOST:5432/postgres'   # a server that lets the test make databases
( while :; do df -k / > df.new && mv df.new df.txt; sleep 5; done ) &     # the test starts no process itself
watcher=$!
OSTRO_HISTORY_COST_DF=$PWD/df.txt cargo test --release -p ostro-store --locked --test history -- \
    --ignored history_cost --nocapture
kill $watcher
```

The test is `history_cost` in `crates/store/tests/history.rs`. Without `TEST_DATABASE_URL` it says that it is skipped,
and counts as passed. It goes on from 200,000 runs to 1,000,000 only if the database is then under 1 GB and 15 GiB of
disk are free; without `OSTRO_HISTORY_COST_DF` it stops at 200,000. Here the database had 457,119,411 bytes and
31,592,611,840 bytes were free.

- **Hardware and software.** Apple M4 Pro, 14 cores, 24 GB, macOS 27.2.1, rustc 1.100.0, a release build.
- **Postgres** 17.12 (`postgres:17-alpine`) in a container of Docker 29.10.2 under Docker Desktop on the same machine
  (its virtual machine has 14 CPUs and 4.4 GB), reached through a published port. `shared_buffers` 128 MB, `work_mem`
  4 MB, `fsync` on. The projector's session runs with `synchronous_commit` off, as it does in the servers.
- **Load.** 2026-12-25. Load average 3.3 to 4.5 until the last minute of the run, then 11.6 as it ended; what raised it
  was not looked into. The reads over 1,000,000 runs were made in that minute, and by the times in the raw file the
  last 200,000 runs of projecting probably were too. Free disk fell from 30 to 28 GiB. Other containers were running on
  the machine, a local stack of this system and its test services, without work to do.
- **The data.** Made up in memory, not read from a journal; the first 100 runs of it were checked to fold. Twenty flows
  of three tasks, 100 runs under way at a time with their facts taking turns. Of each flow's runs one in twenty fails,
  at its third task and without a retry, and one in fifty is cancelled while its first task runs; the others succeed at
  the first attempt. Keys are `k-0000001` upwards, and `kf-` in the place of `k-` for failed runs, in the order in
  which the runs were created, which is nearly that of their ends.
- **Before the reads** `analyze` ran over `run`, `task` and `attempt`, and one call that is not counted went before the
  first question. Whether every counted answer found a connection open was not checked. The database had just been
  written, so much of it may still have been in memory.

The raw output, with the plan of every question that asks for a list, is in [raw/history-cost.txt](raw/history-cost.txt).

## What this does not show

- More than 1,000,000 runs, or a count of more than 50,000 failed runs.
- Reads while facts are being projected, or several reads at once.
- A database that was restarted or has not been read for a while.
- A database over a network, or on another machine.
- One that history shares with the journal, and what projecting then does to scheduling.
- A projector that reads its facts from a journal, and how long it takes to catch up from one.
- Runs with retries, long keys, long reasons, large parameters or large graphs, and a run with many attempts.
- Runs of more than three tasks.
- Other Postgres versions.

## Writing history while tasks are scheduled

**What it costs the start of tasks was not resolved: at 2,000 tasks a second the runs with and without history differ
by no more than runs of the same kind do, though in no pair was the median, p95 or p99 lower with history. One of the
six runs with it had a long tail, which was not shown to be history's, nor not to be. What it costs the database is
plain: with history on the journal's own Postgres, that Postgres wrote 304,000 to 324,000 kB of write-ahead log in the
time of a run instead of 143,000 kB, more than twice as much.**

The load test of the servers, six times without history and six times with it, in turns, the first of a pair being the
one without in pairs 1 to 3 and the one with it in pairs 4 to 6. Each run is 60 s of 2,000 empty tasks a second, in
runs of 1 + 50 tasks: 119,952 tasks and 486,866 facts. Times are in ms.

| From ready to user code running | p50 | p95 | p99 | Slowest |
| --- | --- | --- | --- | --- |
| without history, pairs 1 to 6 | 29, 29, 30, 28, 28, 28 | 34, 35, 35, 33, 33, 33 | 38, 41, 37, 35, 36, 35 | 96, 125, 58, 51, 54, 49 |
| with history, pairs 1 to 6 | 30, 29, 31, 29, 29, 29 | 35, 35, 131, 35, 34, 34 | 40, 43, 438, 36, 36, 36 | 65, 104, 1282, 72, 56, 62 |

- **The median** with history is 1 ms higher in five pairs and the same in one. Runs of one kind differ by 2 ms among
  themselves, and the figures are rounded to 1 ms. So there may be a cost of about 1 ms, and this does not show it.
- **The tail.** It was seen once in six runs with history, in pair 3: a p99 of 438 ms and a slowest start of 1,282 ms.
  None of the six without had it. A check with the same settings, apart from these six, saw it once without history: a
  p99 of 461 ms and a slowest start of 1,507 ms; its raw output was not kept. The run of pair 3 is slow by the core's
  clock too: from `TaskReady` to `TaskRunning` p95 35, p99 341 and at most 1,240 ms, against 13 to 20, 19 to 24 and 26
  to 107 ms in the others. So the delay lies between the core's decision that a task is ready and the agent's report
  that it runs, and not in the start of user code. The cause is not known. The database's log has no checkpoint in the
  middle of that run, and nothing else was looked at. It may be the machine, which was not idle, and it may be history.
- **History kept up.** In every run with history it held the whole journal when the test saw, by looking every 500 ms,
  that the last run had ended. It then had 2,352 ended runs, no gap, and 69 to 74 MB.
- **The database** wrote 142,680 to 142,698 kB of write-ahead log in a run without history, and 304,286 to 323,877 kB
  in one with it, a kB being 1,024 bytes. Dropping a run's database makes a checkpoint, and these are the distances from
  the one before. They count all that this Postgres wrote in between, whatever the database, and with it the making of
  the run's own: two with history, one without. Two of them take about 9,100 kB by the last lines of that output.

### Method

```sh
export TEST_DATABASE_URL='postgres://USER:PASSWORD@HOST:5432/postgres' LOAD_RATE=2000 LOAD_SECONDS=60
cargo test --release -p ostro-server --locked --test load -- --nocapture
# with history, in an empty database made before each run and dropped after it:
OSTRO_HISTORY_URL='postgres://USER:PASSWORD@HOST:5432/DATABASE' \
    cargo test --release -p ostro-server --locked --test load -- --nocapture
```

2026-12-25, on the machine and the Postgres described above, with 38 to 45 GiB of disk free. The history database was
on the same Postgres as the journal's, so both shared its memory, disk and log. Three servers, two agents played by the
test, and the database ran on one machine. It was not idle: its load average before each run is in the output, and an
endpoint scanner and other containers were running on it. Tests of another project were seen running six minutes before
the first run; whether any ran during these was not looked at. At first three pairs were to be made. Three more, in the
other order, were added because of the tail in pair 3.

Not shown: how far behind history was while the tasks ran, since the test looks only after the last run has ended and
it has read the whole journal; other rates, real tasks, runs longer than a minute, a first catch-up while tasks are
scheduled, a history database on another machine, and what history costs the servers in processor time and memory.

### Raw output

The lines of the test, without those of the test runner. The lines that begin with `history:` were read from the history
database after the run. The times of day are UTC+3.

```text
$ LOAD_RATE=2000 LOAD_SECONDS=60                        # pair 1, without; 09:17:08, load average 9.25 7.56 8.54
2352 runs of 1+50 tasks, 119952 tasks; asked for 2000/s, started 2000/s
ms from TaskReady to TaskRunning, by the core's clock: min 1, p50 11, p95 14, p99 21, max 79
ms from TaskReady to user code running, by the agent's wall clock: min 15, p50 29, p95 34, p99 38, max 96
$ LOAD_RATE=2000 LOAD_SECONDS=60 OSTRO_HISTORY_URL=...  # pair 1, with; 09:18:36, load average 6.07 6.96 8.22
history was 0 of 486866 facts behind once the runs were seen to have ended, and none 6 ms later
2352 runs of 1+50 tasks, 119952 tasks; asked for 2000/s, started 2000/s
ms from TaskReady to TaskRunning, by the core's clock: min 1, p50 11, p95 19, p99 22, max 39
ms from TaskReady to user code running, by the agent's wall clock: min 15, p50 30, p95 35, p99 40, max 65
history: 486866 facts, 2352 runs ended, 0 gaps, 69744307 bytes
$ LOAD_RATE=2000 LOAD_SECONDS=60                        # pair 2, without; 09:19:56, load average 5.38 6.57 7.95
2352 runs of 1+50 tasks, 119952 tasks; asked for 2000/s, started 2000/s
ms from TaskReady to TaskRunning, by the core's clock: min 2, p50 11, p95 19, p99 22, max 107
ms from TaskReady to user code running, by the agent's wall clock: min 14, p50 29, p95 35, p99 41, max 125
$ LOAD_RATE=2000 LOAD_SECONDS=60 OSTRO_HISTORY_URL=...  # pair 2, with; 09:21:07, load average 11.92 7.80 8.27
history was 0 of 486866 facts behind once the runs were seen to have ended, and none 7 ms later
2352 runs of 1+50 tasks, 119952 tasks; asked for 2000/s, started 2000/s
ms from TaskReady to TaskRunning, by the core's clock: min 1, p50 11, p95 20, p99 24, max 68
ms from TaskReady to user code running, by the agent's wall clock: min 14, p50 29, p95 35, p99 43, max 104
history: 486866 facts, 2352 runs ended, 0 gaps, 72357555 bytes
$ LOAD_RATE=2000 LOAD_SECONDS=60                        # pair 3, without; 09:22:18, load average 9.37 7.96 8.30
2352 runs of 1+50 tasks, 119952 tasks; asked for 2000/s, started 2000/s
ms from TaskReady to TaskRunning, by the core's clock: min 1, p50 11, p95 14, p99 21, max 40
ms from TaskReady to user code running, by the agent's wall clock: min 16, p50 30, p95 35, p99 37, max 58
$ LOAD_RATE=2000 LOAD_SECONDS=60 OSTRO_HISTORY_URL=...  # pair 3, with; 09:23:29, load average 7.09 7.57 8.12
history was 0 of 486866 facts behind once the runs were seen to have ended, and none 6 ms later
2352 runs of 1+50 tasks, 119952 tasks; asked for 2000/s, started 2000/s
ms from TaskReady to TaskRunning, by the core's clock: min 1, p50 12, p95 35, p99 341, max 1240
ms from TaskReady to user code running, by the agent's wall clock: min 15, p50 31, p95 131, p99 438, max 1282
history: 486866 facts, 2352 runs ended, 0 gaps, 74405555 bytes
end: 09:24:48, load average 9.23 8.18 8.30
$ LOAD_RATE=2000 LOAD_SECONDS=60 OSTRO_HISTORY_URL=...  # pair 4, with; 09:25:49, load average 5.69 7.33 7.97
history was 0 of 486866 facts behind once the runs were seen to have ended, and none 6 ms later
2352 runs of 1+50 tasks, 119952 tasks; asked for 2000/s, started 2001/s
ms from TaskReady to TaskRunning, by the core's clock: min 2, p50 11, p95 14, p99 21, max 51
ms from TaskReady to user code running, by the agent's wall clock: min 15, p50 29, p95 35, p99 36, max 72
history: 486866 facts, 2352 runs ended, 0 gaps, 69842611 bytes
$ LOAD_RATE=2000 LOAD_SECONDS=60                        # pair 4, without; 09:27:03, load average 5.19 6.91 7.77
2352 runs of 1+50 tasks, 119952 tasks; asked for 2000/s, started 2000/s
ms from TaskReady to TaskRunning, by the core's clock: min 1, p50 11, p95 13, p99 19, max 31
ms from TaskReady to user code running, by the agent's wall clock: min 15, p50 28, p95 33, p99 35, max 51
$ LOAD_RATE=2000 LOAD_SECONDS=60 OSTRO_HISTORY_URL=...  # pair 5, with; 09:28:15, load average 4.21 6.26 7.45
history was 0 of 486866 facts behind once the runs were seen to have ended, and none 7 ms later
2352 runs of 1+50 tasks, 119952 tasks; asked for 2000/s, started 2000/s
ms from TaskReady to TaskRunning, by the core's clock: min 2, p50 11, p95 13, p99 20, max 38
ms from TaskReady to user code running, by the agent's wall clock: min 14, p50 29, p95 34, p99 36, max 56
history: 486866 facts, 2352 runs ended, 0 gaps, 68720307 bytes
$ LOAD_RATE=2000 LOAD_SECONDS=60                        # pair 5, without; 09:29:31, load average 4.29 5.78 7.16
2352 runs of 1+50 tasks, 119952 tasks; asked for 2000/s, started 2000/s
ms from TaskReady to TaskRunning, by the core's clock: min 2, p50 11, p95 13, p99 19, max 37
ms from TaskReady to user code running, by the agent's wall clock: min 14, p50 28, p95 33, p99 36, max 54
$ LOAD_RATE=2000 LOAD_SECONDS=60 OSTRO_HISTORY_URL=...  # pair 6, with; 09:30:50, load average 4.40 5.47 6.92
history was 0 of 486866 facts behind once the runs were seen to have ended, and none 5 ms later
2352 runs of 1+50 tasks, 119952 tasks; asked for 2000/s, started 2000/s
ms from TaskReady to TaskRunning, by the core's clock: min 1, p50 11, p95 14, p99 20, max 36
ms from TaskReady to user code running, by the agent's wall clock: min 15, p50 29, p95 34, p99 36, max 62
history: 486866 facts, 2352 runs ended, 0 gaps, 68933299 bytes
$ LOAD_RATE=2000 LOAD_SECONDS=60                        # pair 6, without; 09:32:06, load average 6.08 5.81 6.93
2352 runs of 1+50 tasks, 119952 tasks; asked for 2000/s, started 2000/s
ms from TaskReady to TaskRunning, by the core's clock: min 1, p50 11, p95 13, p99 20, max 26
ms from TaskReady to user code running, by the agent's wall clock: min 14, p50 28, p95 33, p99 35, max 49
end: 09:33:14, load average 5.24 5.60 6.76
```

The write-ahead log, in the same order as the runs. The times are UTC. The distances of a few kB are those of the
history databases, dropped right after the run's own. The last four lines are of tests that came after, which make two
databases each and write little else. Each line is cut to its beginning and its distance.

```text
$ docker logs --since 2026-12-25T06:16:20Z --until 2026-12-25T06:34:00Z CONTAINER 2>&1 | grep 'checkpoint complete'
2026-12-25 06:16:20.189 checkpoint complete: wrote 5 buffers (0.0%); 0 WAL file(s) added, 0 removed, 1 recycled; distance=5043 kB
2026-12-25 06:18:15.510 checkpoint complete: wrote 7 buffers (0.0%); 0 WAL file(s) added, 0 removed, 8 recycled; distance=142684 kB
2026-12-25 06:19:44.169 checkpoint complete: wrote 5257 buffers (32.1%); 0 WAL file(s) added, 0 removed, 19 recycled; distance=305684 kB
2026-12-25 06:19:56.844 checkpoint complete: wrote 3 buffers (0.0%); 0 WAL file(s) added, 0 removed, 0 recycled; distance=6 kB
2026-12-25 06:21:05.066 checkpoint complete: wrote 6 buffers (0.0%); 0 WAL file(s) added, 0 removed, 9 recycled; distance=142697 kB
2026-12-25 06:22:15.378 checkpoint complete: wrote 5432 buffers (33.2%); 0 WAL file(s) added, 0 removed, 19 recycled; distance=313501 kB
2026-12-25 06:22:18.760 checkpoint complete: wrote 3 buffers (0.0%); 0 WAL file(s) added, 0 removed, 0 recycled; distance=5 kB
2026-12-25 06:23:27.057 checkpoint complete: wrote 7 buffers (0.0%); 0 WAL file(s) added, 0 removed, 9 recycled; distance=142685 kB
2026-12-25 06:24:37.925 checkpoint complete: wrote 5574 buffers (34.0%); 0 WAL file(s) added, 0 removed, 19 recycled; distance=323877 kB
2026-12-25 06:24:48.868 checkpoint complete: wrote 3 buffers (0.0%); 0 WAL file(s) added, 0 removed, 0 recycled; distance=5 kB
2026-12-25 06:26:57.945 checkpoint complete: wrote 5228 buffers (31.9%); 0 WAL file(s) added, 0 removed, 19 recycled; distance=305946 kB
2026-12-25 06:27:03.719 checkpoint complete: wrote 3 buffers (0.0%); 0 WAL file(s) added, 0 removed, 0 recycled; distance=6 kB
2026-12-25 06:28:11.567 checkpoint complete: wrote 6 buffers (0.0%); 0 WAL file(s) added, 0 removed, 9 recycled; distance=142698 kB
2026-12-25 06:29:23.182 checkpoint complete: wrote 5310 buffers (32.4%); 0 WAL file(s) added, 0 removed, 18 recycled; distance=304596 kB
2026-12-25 06:29:31.407 checkpoint complete: wrote 3 buffers (0.0%); 0 WAL file(s) added, 0 removed, 0 recycled; distance=5 kB
2026-12-25 06:30:39.368 checkpoint complete: wrote 7 buffers (0.0%); 0 WAL file(s) added, 0 removed, 9 recycled; distance=142680 kB
2026-12-25 06:31:59.463 checkpoint complete: wrote 5382 buffers (32.8%); 0 WAL file(s) added, 0 removed, 19 recycled; distance=304286 kB
2026-12-25 06:32:06.509 checkpoint complete: wrote 3 buffers (0.0%); 0 WAL file(s) added, 0 removed, 0 recycled; distance=6 kB
2026-12-25 06:33:14.765 checkpoint complete: wrote 7 buffers (0.0%); 0 WAL file(s) added, 0 removed, 8 recycled; distance=142680 kB
2026-12-25 06:33:54.869 checkpoint complete: wrote 977 buffers (6.0%); 0 WAL file(s) added, 0 removed, 1 recycled; distance=9136 kB
2026-12-25 06:33:54.876 checkpoint complete: wrote 2 buffers (0.0%); 0 WAL file(s) added, 0 removed, 0 recycled; distance=5 kB
2026-12-25 06:33:55.434 checkpoint complete: wrote 959 buffers (5.9%); 0 WAL file(s) added, 0 removed, 0 recycled; distance=9081 kB
2026-12-25 06:33:55.441 checkpoint complete: wrote 2 buffers (0.0%); 0 WAL file(s) added, 0 removed, 0 recycled; distance=5 kB
```
