# Ending many attempts at once: the kill assumption, measured

**Result: the assumption does not hold at the capacity the agent allows.** The design assumes a task's processes are
gone within 30 s of the end of its lease, and the core suspects an attempt 60 s after it
([0009](../adr/0009-starting-tasks-and-leases.md)). With the production grace of 10 s, one agent ending 1,000 attempts
at once (the most `OSTRO_CAPACITY` allows) took 27.6 s when the machine ran nothing else, 41.4 s with 2,000 other
processes on it, and 61.6 to 64.5 s when each attempt had nine processes: past the 30 s, and in the last case past the
core's 60 s. Up to 500 attempts of three processes it stayed under 15 s. Nothing was changed because of this; it is
the owner's choice what to do (below). Measured on 2026-12-20 (12:26 to 12:56 UTC) on commit `8b3c01e`.

| Attempts × processes each | Other processes | Processes on the machine | First `Kill` to the last result | First result | Runs |
| --- | --- | --- | --- | --- | --- |
| 50 × 3 | 0 | 155 | 10.1 s | 10.1 s | 1 |
| 200 × 3 | 0 | 605 | 10.7 s | 10.6 s | 1 |
| 500 × 3 | 0 | 1,505 | 14.3 s | 13.3 s | 1 |
| 1,000 × 3 | 0 | 3,005 | 27.6 s, 27.8 s | 25.8 s, 25.6 s | 2 |
| 1,000 × 3 | 2,000 | 5,005 | 41.4 s | 32.1 s | 1, and 1 that failed |
| 1,000 × 9 | 0 | 9,005 | 62.5 s, 64.5 s, 61.6 s | 33.5 s, 54.5 s, 52.0 s | 3, and 1 that failed |

Raw: [every run](raw/agent-kill-timing.txt).

**The time beyond the grace grows with attempts × processes on the machine:** 5.7 to 6.3 µs for each pair, in every
run from 200 attempts up (0.7 s for 121,000 pairs, 52.5 s for 9 million). That is what the code does: each ending
attempt reads the whole process table for itself, every 20 ms while it waits and again for every round of the stop
and the kill (`end_reading` in `crates/agent/src/procs.rs`), so a thousand ends read it a thousand times over. On
this VM the 30 s is reached at about 3.4 million pairs and the 60 s at about 8.6 million. The VM's 1-minute load
average was above 100 at the end of every run of 1,000 attempts.

**Two of the eight runs with 1,000 attempts failed, and why is not known.** The first run with 2,000 other processes
and the first with nine processes each ended when the test lost the agent's stream (`h2 protocol error: error reading
a body from connection`, a reset connection), more than a minute into the test. They ran back to back and started at
a VM load above 100, left by the run before. The agent's log was not kept, so whether the agent ended or the test's
own side of the connection starved is not established. The same two cases passed when repeated, the nine-process one
three times; the last of those started at a VM load of 108, and the script would have printed the agent's log had
it failed. The VM's
out-of-memory counter stayed at 0 in the later runs; it was not read in the two that failed.

## Method

`KILL_ATTEMPTS=<n> KILL_CHILDREN=<c> KILL_BYSTANDERS=<b> KILL_AFTER_MS=10000 cargo test --release -p ostro-agent
--locked --test agent measure_ending_many_attempts_at_once -- --nocapture`, in the Linux container (Debian 12, rustc
1.100.0, kernel 7.0.14-linuxkit, 14 CPUs, 4.06 GiB; Docker Desktop on an Apple M4 Pro), from an archive of the commit,
as one `docker run` for each run. The test starts one agent with capacity `n` against a control plane played by the
test, starts `n` attempts whose process is a shell that ignores the soft signal and has `c` sleeping children, starts
`b` unrelated sleeping processes, then sends a `Kill` for every attempt at once. An attempt's time runs from the first
`Kill` to its result, which the agent sends once all of the attempt's processes are confirmed gone and the result is
in its spool. The script waited for the host's load to fall below 8 before most runs; each run's load is in its lines.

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
- Capacities between 500 and 1,000, more than one run of the smaller ones, and why two runs failed.
- The agent's runner host and real tasks of the SDK: the attempts are shells started by the test.

## What it means, and the choices

Invariant 6 (a new attempt waits until the old one is gone, [0007](../adr/0007-facts-and-fold.md)) rests on the agent
ending its tasks before the core gives them up. At the capacities measured for the
start rate (50 to 200) the end took under 11 s here. At 1,000 it can pass the core's margin, and then the record's own
consequence applies: two attempts of one task can run at once. The choices, none of them taken:

- lower the most `OSTRO_CAPACITY` allows, which bounds attempts but not the processes on the machine;
- read the process table once for all the attempts that are ending, which removes the product;
- widen the core's margin, which delays every retry of a task whose agent is lost.
