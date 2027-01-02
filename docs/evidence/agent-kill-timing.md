# Ending many attempts at once: the kill assumption, measured

**Result: at the capacity the agent allows, the assumption held in every run, since the agent reads the process table
once for all the tasks that are ending.** The design assumes a task's processes are gone within 30 s of the end of its
lease, and the core suspects an attempt 60 s after it ([0009](../adr/0009-starting-tasks-and-leases.md)). With the
production grace of 10 s, one agent ending 1,000 attempts at once (the most `OSTRO_CAPACITY` allows) took 10.6 to
11.2 s in nine runs: three with three processes for each attempt, three with 2,000 other processes on the machine, three
with nine processes for each attempt. Before the change the same three cases took 27.6 s, 41.4 s and 61.6 to 64.5 s,
the last past the core's 60 s ([below](#before-the-change-the-assumption-did-not-hold)). Measured on 2026-12-20
(19:11 to 19:30 UTC) on commit `736117c`, which makes the change.

| Attempts × processes each | Other processes | Processes on the machine | First `Kill` to the last result | First result | Runs | Before the change |
| --- | --- | --- | --- | --- | --- | --- |
| 50 × 3 | 0 | 155 | 10.1 s | 10.1 s | 1 | 10.1 s |
| 200 × 3 | 0 | 605 | 10.2 s | 10.1 s | 1 | 10.7 s |
| 500 × 3 | 0 | 1,505 | 10.3 s | 10.2 s | 1 | 14.3 s |
| 1,000 × 3 | 0 | 3,005 | 10.7 s, 10.6 s, 10.6 s | 10.3 s, 10.3 s, 10.3 s | 3 | 27.6 s, 27.8 s |
| 1,000 × 3 | 2,000 | 5,005 | 10.8 s, 10.8 s, 10.8 s | 10.5 s, 10.5 s, 10.6 s | 3 | 41.4 s |
| 1,000 × 9 | 0 | 9,005 | 11.2 s, 11.1 s, 11.2 s | 10.8 s, 11.0 s, 11.0 s | 3 | 62.5 s, 64.5 s, 61.6 s |

Raw: [every run after the change](raw/agent-kill-timing-shared-read.txt),
[every run before it](raw/agent-kill-timing.txt).

**The time beyond the grace no longer grows with attempts × processes.** It was 0.1 s for 50 attempts, 0.2 s for 200,
0.3 s for 500 and 0.6 to 0.7 s for 1,000 of three processes; 2,000 more processes on the machine added 0.1 s, and six
more processes for each attempt (6,000 in all, which the agent must also stop and kill) added 0.5 to 0.6 s. Before,
it was 5.7 to 6.3 µs for each pair of an attempt and a process: 17.6 s, 31.4 s and 51.6 to 54.5 s in those three
cases. The VM's 1-minute load average was at most 1.1 at the end of every run after the change; before, it was above
100 at the end of every run of 1,000 attempts.

**The change.** Reads of the table are made one at a time, and each is shared by every caller that asked before it
began (`Reads` in `crates/agent/src/procs.rs`). No caller gets a read that began before it asked: an end takes a
process for gone, or for stopped with nothing new started, from the read after its last signal, and a read begun
earlier may not show what that signal did. A read that fails fails its own caller only. The lookup of a task's
process at its start goes through the same reads, so the start path changed too; what that did to the start rate is
in [gate-start-rate.md](gate-start-rate.md).

**No run lost the agent's stream.** Before the change two of the eight runs with 1,000 attempts failed that way, at a
VM load above 100, and why was never established (below). It did not recur in the nine runs with 1,000 attempts after
the change, none of which saw a VM load above 1.1. That fits the loss being an effect of the overload, and does not
prove it: the agent's log of the two failures was not kept.

## Before the change: the assumption did not hold

Measured on 2026-12-20 (12:26 to 12:56 UTC) on commit `8b3c01e`. One agent ending 1,000 attempts at once took 27.6 s
when the machine ran nothing else, 41.4 s with 2,000 other processes on it, and 61.6 to 64.5 s when each attempt had
nine processes: past the 30 s, and in the last case past the core's 60 s. Up to 500 attempts of three processes it
stayed under 15 s.

| Attempts × processes each | Other processes | Processes on the machine | First `Kill` to the last result | First result | Runs |
| --- | --- | --- | --- | --- | --- |
| 50 × 3 | 0 | 155 | 10.1 s | 10.1 s | 1 |
| 200 × 3 | 0 | 605 | 10.7 s | 10.6 s | 1 |
| 500 × 3 | 0 | 1,505 | 14.3 s | 13.3 s | 1 |
| 1,000 × 3 | 0 | 3,005 | 27.6 s, 27.8 s | 25.8 s, 25.6 s | 2 |
| 1,000 × 3 | 2,000 | 5,005 | 41.4 s | 32.1 s | 1, and 1 that failed |
| 1,000 × 9 | 0 | 9,005 | 62.5 s, 64.5 s, 61.6 s | 33.5 s, 54.5 s, 52.0 s | 3, and 1 that failed |

**The time beyond the grace grew with attempts × processes on the machine:** 5.7 to 6.3 µs for each pair, in every
run from 200 attempts up (0.7 s for 121,000 pairs, 52.5 s for 9 million). That is what the code did: each ending
attempt read the whole process table for itself, every 20 ms while it waited and again for every round of the stop
and the kill, so a thousand ends read it a thousand times over. On this VM the 30 s was reached at about 3.4 million
pairs and the 60 s at about 8.6 million.

**Two of the eight runs with 1,000 attempts failed, and why is not known.** The first run with 2,000 other processes
and the first with nine processes each ended when the test lost the agent's stream (`h2 protocol error: error reading
a body from connection`, a reset connection), more than a minute into the test. They ran back to back and started at
a VM load above 100, left by the run before. The agent's log was not kept, so whether the agent ended or the test's
own side of the connection starved is not established. The same two cases passed when repeated, the nine-process one
three times; the last of those started at a VM load of 108, and the script would have printed the agent's log had
it failed. The VM's out-of-memory counter stayed at 0 in the later runs; it was not read in the two that failed.

## Method

`KILL_ATTEMPTS=<n> KILL_CHILDREN=<c> KILL_BYSTANDERS=<b> KILL_AFTER_MS=10000 cargo test --release -p ostro-agent
--locked --test agent measure_ending_many_attempts_at_once -- --nocapture`, in the Linux container (Debian 12, rustc
1.100.0, kernel 7.0.14-linuxkit, 14 CPUs, 4.06 GiB; Docker Desktop on an Apple M4 Pro), from an archive of the commit,
as one `docker run` for each run, in both rounds. The test starts one agent with capacity `n` against a control plane
played by the test, starts `n` attempts whose process is a shell that ignores the soft signal and has `c` sleeping
children, starts `b` unrelated sleeping processes, then sends a `Kill` for every attempt at once. An attempt's time
runs from the first `Kill` to its result, which the agent sends once all of the attempt's processes are confirmed gone
and the result is in its spool. The script waited for the host's load to fall below 8 before most runs of the first round and before
every run of the second, for at most two minutes; each run's load is in its lines.

## What this does not show

- When the processes died. The time is to the result, which also needs the confirming reads and the spool write: the
  processes are gone somewhat before it. How long before was not measured.
- The end of a lease. The attempts were ended by `Kill`, which runs the same code as a lease that ends, but leases
  count from each attempt's acceptance and would not all end in one instant.
- Tasks that stop when asked: every task here ignores the soft signal, so every one waits out the grace and needs the
  kill. A task that ends on the soft signal is done as soon as a read shows it gone.
- A real machine. The test, the agent and all the processes share one VM's 14 CPUs and its `/proc`; the two
  development containers (Postgres and the object store) were running beside it, idle. The cost of a read of `/proc`
  on a larger machine, with more or busier processes, was not measured.
- Capacities between 500 and 1,000, more than one run of the smaller ones, and why two runs failed before the change.
- More processes than 9,005 on the machine, or attempts with more than nine processes. One read of the table still
  costs about 5 µs for each process on the machine, and an end still needs four or five of them.
- A read that hangs. All ends and lookups now wait for the same read, and nothing bounds how long one may take.
- The agent's runner host and real tasks of the SDK: the attempts are shells started by the test.

## What it means

Invariant 6 (a new attempt waits until the old one is gone, [0007](../adr/0007-facts-and-fold.md)) rests on the agent
ending its tasks before the core gives them up. Before the change, at 1,000 attempts the end could pass the core's
margin, and then the record's own consequence applied: two attempts of one task could run at once. Of the three
remedies (a lower capacity, one read for all ending attempts, a wider margin in the core) the second was taken,
because it removes the product and changes neither a limit nor the core. After it, the largest case measured here
ends 1.2 s after the grace, with 18.8 s left to the 30 s and 48.8 s to the core's 60 s.

## 2027-01-02: signals by system call

The agent now sends its signals itself and no longer runs the `kill` program
([0010](../adr/0010-agent.md), the amendment of that day). Measured again on 2027-01-02 (11:42 to 12:25 UTC), the
change (`85ccb06`) and the commit before it (`97ff067`), in two stretches on one day.
Raw: [every run](raw/agent-kill-timing-system-call.txt).

**Result: the change made no difference that these runs can show with three processes for each attempt, and with nine
it took 0.1 to 0.4 s less. Every run stayed under the 30 s.**

| Attempts × processes each | Other processes | Processes on the machine | With the `kill` program, first `Kill` to the last result | By system call |
| --- | --- | --- | --- | --- |
| 50 × 3 | 0 | 157 | 10.1 s (one run) | 10.2 s (one run) |
| 200 × 3 | 0 | 607 | not run | 10.1 s (one run) |
| 500 × 3 | 0 | 1,507 | not run | 10.3 s (one run) |
| 1,000 × 3 | 0 | 3,007 | 10.8 s, 10.8 s, 10.7 s | 10.7 s, 10.7 s, 10.7 s |
| 1,000 × 3 | 2,000 | 5,007 | 10.9 s, 10.9 s, 10.9 s | 11.1 s, 10.8 s, 10.8 s |
| 1,000 × 9 | 0 | 9,007 | 12.3 s, 12.2 s, 12.2 s | 12.1 s, 11.9 s, 12.0 s, and after the runs of the other column 12.0 s, 11.9 s, 11.8 s |

The first result came 10.1 to 10.5 s after the first `Kill` in the runs of three processes each with either build, and
10.6 to 12.0 s in those of nine.

**Both builds took about a second longer with nine processes each than on 2026-12-20,** when that case took 11.1 to
11.2 s. Why was not established: the code between the two days was not measured, and other work ran on the machine on
both days. The largest case now ends 2.1 s after the grace at most, with 17.9 s left to the 30 s.

Method: as [above](#method), with these differences. The runs were made as a user without privileges, with the two
development containers beside them and nothing else of this project. The host's load was 3.7 to 7.8 at the start of a
run. The image has rustc 1.100.1 and the build used the 1.100.0 that the repository pins. Both commits were built into
one directory, and each archive's files were touched before its build, since cargo goes by file time and archived files
carry the commit's; the line that the test prints about what it does not count differs between the two builds and is
in every run. Left out of the raw file: one run of 50 attempts that tried the script (10.4 s, with eight more containers
running and the build in the same container), and a first start of the second stretch that was stopped before its
first result, because its sources had not been touched.

What this does not show is what the list [above](#what-this-does-not-show) names, and also: an agent short of
processes, memory or descriptors, which is the case the change was made for, and a sandbox that refuses the call.

