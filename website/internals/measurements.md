---
title: Measurements
description: What has been measured, on what, with what result, and what was not measured.
---

# Measurements

Each section says what was run, what came out and what it does not show. The full reports, with their raw output, are in `docs/evidence` in the repository.

::: warning
Every measured figure here comes from one machine, an Apple M4 Pro with 14 cores and 24 GB, running macOS or a Linux virtual machine on it. The machine was often busy with other work. Nothing was measured across several machines. These are not figures for your hardware, and %product% is an early prototype, not usable yet.
:::

Numbers describe the code of the date given. The code has changed since most of them.

## The simulator

Simulated runs of the core with faults, 2026-12-20. Report: `gate-simulator.md`.

| | |
| --- | --- |
| Simulated histories (seeds) | 560,000 |
| Flow runs finished | 13,517,908, of which 10,841,448 of flows that have tasks |
| Failed checks | none |
| Broken rules that the checks noticed | all 25 tried, 24 by the check of a [guarantee](/internals/guarantees) and one by the check of a success's outputs |

It does not show anything about Postgres, the network protocol, real processes or real time: those are models in the simulator. Later changes to the core and the simulator were not run through this campaign.

## Failover

Leader kills and Postgres failovers under load, 2026-12-20, on two Postgres 17.12 containers. Report: `gate-failover.md`.

| | 20 failovers of Postgres, synchronous standby | 100 kills of the leading server |
| --- | --- | --- |
| Runs, all succeeded | 4,623 | 2,278 |
| Tasks, each succeeded once | 27,738 | 13,668 |
| Acknowledged facts lost, tasks run twice, limits exceeded | 0 | 0 |
| From the kill to work going on | 0.50 to 0.53 s in 9 of the 10 with the standby in step, 5.0 s in the tenth; 4.7 to 4.9 s in the 10 where the standby was cut off first | 4.95 to 5.11 s to the next lease, median 5.03 s, with a 5 s lease |

With an **asynchronous** standby facts were lost: the run stopped at the second failover, with 31 acknowledged items missing.

Not shown: failures of a machine or disk, or a network partition; how long it takes to detect a dead database; agents that die, since the test played them; and load, which was a few runs a second.

## Start rate

1,000 empty tasks a second asked for 30 s, with real agents and a synchronous pair of Postgres, in a Linux container, 2026-12-20. The bar was 1,000 starts a second with the 95th percentile under 500 ms. Report: `gate-start-rate.md`.

| Agents × tasks each at once | Asked per second | Runs that met the bar | 95th percentile from ready to the task's first line |
| --- | --- | --- | --- |
| 4 × 50 | 1,000 | 6 of 6 | 53 to 107 ms |
| 2 × 100 | 1,000 | 11 of 12 | 55 to 61 ms in the 11; 3,430 ms in the miss |
| 1 × 200 | 1,000 | 1 of 3 | 80 ms, and about 3.6 s in the two misses |
| 1 × 200 | 600 | 3 of 3 | 64 to 66 ms |

The one miss with two agents is not explained. After a later change to the agent, two or more agents met the bar in 9 of 9 runs, and one agent in 1 of 3. One agent is not enough for 1,000 starts a second: it has one runner host, which starts one process at a time.

Not shown: a quiet machine, tasks that do work, values passed by reference, more than four agents or agents on separate machines.

## Killing many attempts

How long one agent takes to end all its tasks at once, with 10 s given to each task to stop, in a Linux virtual machine, 2026-12-20. Report: `agent-kill-timing.md`.

| | Time |
| --- | --- |
| 1,000 attempts, nine runs, up to 9,005 processes on the machine | 10.6 to 11.2 s |
| The same cases before a change to the agent | 27.6 to 64.5 s |

Measured again on 2027-01-02, when the agent began to send its signals by system call: 10.7 to 12.1 s in twelve runs of 1,000 attempts, against 10.7 to 12.3 s in nine runs that day with the `kill` program it ran before.

The design needs this to be under 30 s. The test ended the tasks by a command to kill and not by a lease running out, on a shared virtual machine, with shells for tasks.

## Values by reference

A check and not a measurement, 2026-12-20: one task writes a table and the next reads it through an object store. The journal held a reference and no rows, and the reader got the accepted version although the object was overwritten meanwhile. A reader that needs a column the writer did not write failed before its code ran. Report: `gate-outputs-by-reference.md`.

It was five rows and one local store. No throughput or large object was measured.

## Rolling upgrade

Three servers replaced one by one, rolled back, rolled forward and then given a new kind of fact, under load, 2026-12-20. One run. Report: `gate-upgrade.md`.

| | |
| --- | --- |
| Runs and tasks | 247 runs, 1,482 tasks, each succeeded once |
| Leader handing over to the next commit | 108 to 175 ms |
| Killed leader to the next commit, 5 s lease | median 5.05 s |
| An older server after the new kind of fact | stopped following and did not lead, as intended |

Not shown: agents of the older build, a synchronous standby, or an upgrade across more than one feature.

## Task logs

What keeping the logs costs the start of tasks: 100 empty tasks a second for 30 s on one agent, 2026-12-27. Report: `task-logs-cost.md`.

In the last three rounds the median from ready to running was 94, 109 and 301 ms with object storage, and 88, 88 and 89 ms without. **No slowdown caused by the change is shown, and none is ruled out.** The store did not keep up: at the worst moment 1,877 to 2,566 of 3,000 logs waited on the worker's disk.

Not measured: Linux, a real S3 service, reading logs, or tasks that print much.

## The console's overview

The time a server takes to build the console's Overview, from a state made up in memory, 2026-12-24. Report: `console-overview-cost.md`.

| 5,000 unfinished runs of 20 tasks | Size before compression | Median | Slowest of 21 |
| --- | --- | --- | --- |
| usual state | 990,700 bytes | 11.4 ms | 12.0 ms |
| every task ready and held back | 804,873 bytes | 30.7 ms | 31.8 ms |
| the longest names and reasons | 8,554,850 bytes | 14.5 ms | 16.2 ms |

The Overview has changed since 2026-12-24, and its cost in the browser, which the report also gives, was not measured again.

There was no database and no network, and nothing else ran in the server. How a leader slows down while browsers read was not measured.

## Run history

Writing and reading the history of ended runs, over made-up data in Postgres 17.12, 2026-12-25. Report: `history-cost.md`.

| | |
| --- | --- |
| Writing | about 91,000 to 96,000 facts a second |
| A page of ended runs, or one run, over 1,000,000 runs | 9.5 ms at the slowest of 20 (11 ms in a second run) |
| A search by the start of a key, over 1,000,000 runs | median up to 45 ms, slowest 363 ms and 492 ms in two runs |
| Size of 1,000,000 runs of three tasks | 1,848,227,507 bytes |

None of the read times is a bound. A search takes longer as history grows. The only bound is that a read is given up when a statement of it takes 3 s.

At 2,000 tasks a second, no difference in the start of tasks with and without history was resolved. With history in the journal's own Postgres, that Postgres wrote more than twice as much write-ahead log.

Not measured: more than 1,000,000 runs, reads while history is written, or a database on another machine.

## A connection pooler

A first trial of the journal behind PgDog, 2026-12-30. Report: `pgdog-trial.md`.

The journal's 15 tests passed directly against Postgres and through the pooler in session mode. In transaction mode 12 or 13 passed. Each round trip took about 0.3 ms more through the pooler. So the journal needs session mode. The servers' tests, the start rate and failover were not tried through it.

## Published code

From the trigger to the result of a run whose task's [code was published](/guides/published-code) and already on the worker, beside the same modules loaded by the runner host, 2026-12-31. Seven sets of ten runs each way, one run at a time. Sets 1 to 3 used an earlier form of the test. Raw output: `raw/published-code-starts.txt`.

| Set | Build | Published code, median | Loaded by the host, median |
| --- | --- | --- | --- |
| 1 | debug | 181 ms | 158.5 ms |
| 2 | release | 186 ms | 159.5 ms |
| 3 | release | 228 ms | 200.5 ms |
| 4 | release | 527.5 ms | 424 ms |
| 5 | debug | 343 ms | 323 ms |
| 6 | release | 197.5 ms | 178 ms |
| 7 | debug | 237.5 ms | 230 ms |

The figures do not hold still from set to set. Published code had the higher median in all seven.

Not measured: fetching the file, more than one machine, large code, or runs under way together.

## A lost database node

What a stopped node costs when the journal is in [YugabyteDB](/guides/yugabytedb), 2027-01-02. Three nodes ran in containers on the one machine, with no distance and no delay between them. Two servers, debug builds, each used a node of its own, and one agent ran a task that sleeps 75 s. Twenty trials, five cases four times, with one node stopped in each. Report: `yugabytedb-node-loss.md`, raw output: `raw/yugabytedb-node-loss.txt`.

| | Result |
| --- | --- |
| The run under way | succeeded in 20 of 20, and its sleeping task ran once |
| The leader lost the lease | in 14 of 20 |
| A server led again, in those 14 | 9.8 to 39.2 s after the stop, median 16.3 s |
| Longest time without a new run, in those 14 | 7.3 to 33.2 s, median 16.9 s |
| Longest time without a new run, in the other 6 | 1.1 to 5.0 s |
| Triggers that failed | 95 of 1,678, all in those 14 |

Which node stopped did not tell whether the leader would keep the lease. Not measured: more than one machine, any delay between nodes, a region that stays away, two lost nodes, and load. Nothing here shows that the system runs across regions. See [Several regions](/learn/geo-distribution#what-was-measured).

## Against Airflow

One comparison, with empty tasks, has [a page of its own](/internals/compared-with-airflow).

## Not measured at all

- Tasks that do real work, long tasks and large values.
- Servers, agents and databases on separate machines, or a real network between them.
- A quiet, dedicated machine.
