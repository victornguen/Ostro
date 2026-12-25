# What run history costs

**Result: history projects about 91,000 to 96,000 facts a second, and over 1,000,000 runs a page of ended runs or one
run's page is answered in 9.5 ms at the slowest of 20, unless a key's start has to be searched for through the runs.
Then it took up to 45 ms at the median and 363 ms at the slowest. That time grows with the history, so none of these
figures is a bound; the reads' limit of 3 s on a statement is.** Nothing here is a target.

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

- More than 1,000,000 runs.
- Reads while facts are being projected, or several reads at once.
- A database that was restarted or has not been read for a while.
- A database over a network, or on another machine.
- One that history shares with the journal, and what projecting then does to scheduling.
- A projector that reads its facts from a journal, and how long it takes to catch up from one.
- Runs with retries, long keys, long reasons, large parameters or large graphs, and a run with many attempts.
- Runs of more than three tasks.
- Other Postgres versions.
