# Gate: start rate with real agents

**Result: met in 17 of 18 runs with two or more agents; one miss is not explained. After a later change to the agent,
met in 9 of 9 ([below](#after-the-agent-began-to-share-its-reads-of-the-process-table)).** Measured on 2026-12-20
(11:52 to 12:25 UTC) on commit `8b3c01e`, from an archive of that commit, in the Linux container, release build, on the
synchronous pair. At 1,000 tasks per second asked for 30 s (30,000 empty tasks of the SDK); the gate asks for 1,000
starts per second with p95 under 500 ms:

| Agents × capacity | Asked per second | Runs that met it | Started per second | p95 `TaskReady` → `TaskRunning` | p95 `TaskRunning` → first line | p95 `TaskReady` → first line |
| --- | --- | --- | --- | --- | --- | --- |
| 4 × 50 | 1,000 | 6 of 6 | 1,001 | 32 to 55 | 25 to 46 | 53 to 107 |
| 2 × 100 | 1,000 | 11 of 12 | 1,001 in the 11; 888 in the other | 38 to 41 in the 11; 3,320 | 23 to 30 in the 11; 237 | 55 to 61 in the 11; 3,430 |
| 1 × 200 | 1,000 | 1 of 3 | 886, 890, 1,000 | 3,668, 3,573, 61 | 22, 22, 23 | 3,685, 3,588, 80 |
| 1 × 200 | 600 | 3 of 3 (of 600) | 601 | 48 to 49 | 20 to 21 | 64 to 66 |

ms; each task ran exactly once and every run succeeded, in every run here, the ones that missed the rate included.
The host's 1-minute load average was 6.2 to 9.8 before each run and 7.1 to 15.0 after (14 cores); the development
containers were stopped. Raw: [every run](raw/gate-start-rate-final.txt).

- **How the runs were ordered.** A warm-up, then six rounds of 2 × 100 and 4 × 50 with the one-agent runs in the first
  three rounds (the order is the raw file's). Run 5 of 2 × 100 missed. Runs 7 to 12 of 2 × 100 were added because of
  it, to see how often it happens; they were not planned and all six met the gate.
- **The miss** (run 5 of 2 × 100): 13 seconds at 900 to 1,118 `TaskRunning` a second, then stalls and bursts, 122 to
  1,347 in a second; started 888 per second, p95 `TaskReady` → first line 3,430 ms. In that run alone the tasks' own
  start was slow too (`TaskRunning` → first line p95 237 ms, against 23 to 30). The test's container used more CPU
  than in the runs that passed (up to 914% of a CPU in its samples, against about 600%), Postgres less in the stalls.
  The agents and the servers logged no warning and no error. The host's load before it (8.6) was like the others'. The
  earlier campaign had one miss of the same kind in five runs of this configuration (below). Not explained; counted.
- **One agent is not enough at 1,000 per second:** two of three runs started 886 and 890 per second, the third 1,000.
  At 600 asked one agent kept up in 3 of 3. The limit is the agent's one runner host (below).
- The pair answered `b -> a: streaming sync` before the first run, after run 6 and after the last; neither node's log
  has a line with `wait for synchronous replication`.
- The commit measured is the one before the commit that first held this result, which added documents only.

## After the agent began to share its reads of the process table

Commit `736117c` changes the start path: the lookup of a task's process at its start, and the two reads of its end,
now share the agent's reads of the process table with every other task of that agent
([agent-kill-timing.md](agent-kill-timing.md) says why). The result above is of the code before it, so a shorter set
was run on `736117c` the same way, on 2026-12-20 (19:31 to 19:51 UTC):

| Agents × capacity | Asked per second | Runs that met it | Started per second | p95 `TaskReady` → `TaskRunning` | p95 `TaskRunning` → first line | p95 `TaskReady` → first line |
| --- | --- | --- | --- | --- | --- | --- |
| 4 × 50 | 1,000 | 3 of 3 | 1,001 | 31 to 34 | 23 to 25 | 51 to 53 |
| 2 × 100 | 1,000 | 6 of 6 | 1,001 | 38 to 39 | 23 to 30 | 55 to 60 |
| 1 × 200 | 1,000 | 1 of 3 | 1,000, 962, 895 | 61, 1,103, 3,398 | 22, 22, 20 | 80, 1,119, 3,414 |

ms; each task ran exactly once and every run succeeded. The warm-up before them, two agents of 100, also met it
(1,001 per second, p95 `TaskReady` → first line 65 ms); it is not counted. The host's 1-minute load average was 5.3 to
9.2 before each run and 6.9 to 9.2 after; the development containers were stopped. The pair answered `b -> a:
streaming sync` before the first run and after the last, and neither node's log has a line with `wait for synchronous
replication`. Raw: [every run](raw/gate-start-rate-shared-read.txt).

- **The result is the same.** Two or more agents met the gate in every run, and one agent did not at 1,000 per second.
  The two one-agent runs that missed fell short steadily, with 834 to 1,067 `TaskRunning` in every whole second and
  no stalls. The earlier campaign traced one agent's limit to its one runner host (below).
- **The test's container used less CPU.** The largest of its samples in a run (`docker stats`, one about every 7 s)
  was 525 to 554% of a CPU with two agents (594 to 663% in the eleven runs that met the gate before), 566 to 601% with
  four (631 to 711%) and 480 to 519% with one (551 to 597%).
- **The miss of two agents did not recur, and nothing shows that the change removed it.** Thirty more runs of two
  agents were made to catch one, with a sampler in the container beside the test (load, pressure, disk counters, and
  CPU time by process, once a second): twelve on this commit (19:55 to 20:14 UTC) and eighteen on the commit before
  it, `8b3c01e` (20:18 to 20:47 UTC). All thirty started 1,000 to 1,002 per second with p95 `TaskReady` → first line
  55 to 60 ms ([raw](raw/gate-start-rate-diagnostic.txt)); they are not counted with the gate's runs. So the code
  before the change missed in 2 runs of 35 over the day (1 of 30 on `8b3c01e`, 1 of 5 on the earlier campaign's
  tree), and the code after it in none of 19; at 2 in 35, nineteen runs without a miss are to be expected about one
  time in three.
- **The agents use about a quarter less CPU.** From the sampler, over the 20 busiest seconds of each run: the two
  agents together used 1.76 to 1.85 CPU-seconds a second before the change (18 runs) and 1.29 to 1.35 after it (12
  runs). The runner hosts with their live tasks (0.77 to 0.81) and the three servers (0.15 to 0.17) did not change.
  Before the change the two agents had 76 to 107 threads between them at their busiest (each read of the table runs
  on a thread of its own); after it the threads were not counted.
- **What the earlier miss was not.** Each agent's output holds the first line of every task with its time. In the
  run that missed, both agents' starts fell in the same seconds (184 and 186 in one second, 92 and 35, 87 and 91,
  against about 500 each), so it was not one agent falling behind: the stall was before the agents, or of the whole
  machine. Which, is not established.

## The earlier campaign: how the limit was found and removed

What follows was measured earlier the same day and is kept as the record of where the time went. Its numbers are of
earlier trees, on a busier machine, and are not the result above.

**As seen then: met in 4 of 5 runs with two agents of capacity 100 and in 3 of 3 with four of 50; never with one
agent.** On a busy machine, with one miss not explained, and with the code before the cut of
[0014](../adr/0014-batched-spool-writes.md) (below). In the Linux container, release build, on the synchronous pair.
At 1,000 tasks per second asked for 30 s (30,000 empty tasks of the SDK):

| Agents × capacity, after the change | Runs | Started per second | p95 `TaskReady` → `TaskRunning` | p95 `TaskRunning` → first line | p95 `TaskReady` → first line |
| --- | --- | --- | --- | --- | --- |
| 4 × 50 | 3, all passed | 1,000 to 1,001 | 35 to 101 | 27 to 71 | 57 to 175 |
| 2 × 100 | 5, 4 passed | 1,000 to 1,002 in the 4; 810 in the other | 41 to 76 in the 4; 7,419 | 31 to 53 in the 4 | 66 to 135 in the 4; 7,495 |
| 1 × 200 | 3, none passed | 771 to 843 | 5,117 to 8,550 | 28 to 41 | 5,140 to 8,579 |
| 1 × 50 | 3, none passed | 582 to 800 | 5,970 to 18,246 | 24 to 93 | 5,989 to 18,485 |

ms; each task ran exactly once and every run succeeded, in every run here. Before the change no configuration came
near: 215 to 646 started per second, p95 `TaskReady` → first line 15 to 101 s, the same with one agent or four.

**What was measured then.** Every run of the campaign and the sweep ran on `30671db` with `crates/agent/src/spool.rs`
replaced by one of the variants below; the batch measured as "after" is the batch of 0014 before its per-attempt cut.
One later run ran on `30671db` with the final `spool.rs` (the cut included), and one on `d890b83`, which includes the
three runner commits named next, with the later changes to `start_rate.rs` and the spool's tests ("Runs on later trees",
below). Three later commits to the Python runner and its tests (`96aa9cc`, `ba8c713`, `2cbda81`; 75 lines of
`python/ostro/runner.py`) were in no run of the campaign or the sweep. The final round above includes all of it.

- **The cap:** the agent's spool. Each attempt cost six syncs, written one file at a time by one thread; at about 400
  tasks per second (466, instrumented) that thread was busy 99% of the time and a record waited about 30 ms behind the
  writes queued before it (below). Capacity did not help: one agent of 200 started no more than one of 50.
- **What removed it:** the spool takes every write queued when it is free as one batch, syncs the batch's files side
  by side and each directory once, and answers the batch after (0014): 2.7 syncs per attempt, and the syncs of a
  batch overlap.
- **What limits it now:** one agent's runner host, which forks one task process at a time: at 809 started per second it
  used 88% of a CPU and the forks waited 189 ms at p50 for it; the spool, busy 88% of the time, is next. The highest
  rate one agent kept under 500 ms p95 here: **600 per second** with 200 slots, in 3 of 3 runs (600 to 601 started, p95
  `TaskReady` → first line 61 to 71 ms, loads 9.17 to 14.07). At 700 asked, 1 of 3 runs kept up (701 started, p95 65 ms)
  and 2 did not (619 and 639 started, p95 3,121 and 2,045 ms).
- **The 2 × 100 run that missed** (the third): it started 810 per second, at a lower host load (13.46) than the first
  two. Its container used more CPU than in the runs that passed (up to 892% of a CPU in its 5 s samples, against up to
  708% and 692% in the first two), and the batch variant started 816 per second in the same round. Not explained; it is
  counted.
- **Next fix and its cost:** more than one fork at a time per agent: a pool of runner hosts, or a host that forks
  from several connections. The host reads the fork line one byte at a time so that no other attempt's id is in its
  memory when it forks; keeping that with several hosts means the agent spreads attempts over them. Not built: it
  changes the runner host and its protocol with the agent, which this change leaves alone. Until then, one agent per
  machine was not enough; two and four were enough in the runs above.

### Every run of the earlier campaign at 1,000 per second asked

Started per second, p95 `TaskReady` → first line in ms, and the host's 1-minute load average before → after each run
(14 cores). In bold the runs that met the gate. Rounds 1 to 3 of each configuration were interleaved (all variants of
a configuration back to back); runs 4 and 5 of 2 × 100 after came later and have no counterpart before or with the
batch only. Raw: [runs](raw/gate-start-rate-runs.txt).

| Agents × capacity | Variant | Runs 1, 2, 3 (4, 5) |
| --- | --- | --- |
| 1 × 50 | before | 310/s, p95 60,901 (15.17 → 9.10); 249/s, p95 84,010 (11.14 → 10.36); 415/s, p95 39,912 (22.61 → 14.08) |
| 1 × 50 | after | 800/s, p95 5,989 (9.81 → 8.48); 582/s, p95 18,485 (10.36 → 11.24); 783/s, p95 7,741 (14.08 → 12.92) |
| 1 × 200 | before | 215/s, p95 100,999 (19.40 → 17.60); 285/s, p95 68,939 (23.98 → 27.04); 416/s, p95 39,993 (29.55 → 20.67) |
| 1 × 200 | batch | 418/s, p95 39,700 (17.60 → 31.61); 625/s, p95 14,640 (22.61 → 27.08); 683/s, p95 13,332 (20.67 → 30.48) |
| 1 × 200 | after | 771/s, p95 8,579 (24.46 → 30.42); 812/s, p95 6,621 (24.38 → 33.83); 843/s, p95 5,140 (23.79 → 20.27) |
| 2 × 100 | before | 340/s, p95 53,264 (24.93 → 37.88); 273/s, p95 75,362 (23.73 → 26.40); 414/s, p95 40,859 (20.27 → 96.73) |
| 2 × 100 | batch | 531/s, p95 25,551 (37.33 → 54.50); 728/s, p95 10,654 (23.91 → 22.44); 816/s, p95 6,717 (24.79 → 13.46) |
| 2 × 100 | after | **1001/s, p95 74** (30.52 → 34.05); **1002/s, p95 135** (22.44 → 30.04); 810/s, p95 7,495 (13.46 → 15.17); **1001/s, p95 105** (8.92 → 11.81); **1000/s, p95 66** (11.81 → 9.17) |
| 4 × 50 | before | 369/s, p95 47,882 (8.48 → 8.74); 315/s, p95 60,896 (11.24 → 10.43); 646/s, p95 15,434 (12.92 → 11.84) |
| 4 × 50 | after | **1001/s, p95 57** (8.74 → 11.14); **1000/s, p95 175** (10.43 → 22.61); **1001/s, p95 86** (11.84 → 13.27) |

The earlier runs, made while the change was built (single runs, the same file): before, 1 × 50 394/s, 1 × 200 417/s, 4 ×
50 642/s, and 401/s at 400 asked (p95 90 ms); with step counters in the agent and the runner host, the batch started
737/s with 1 × 200, 894/s with 2 × 100 and 1,000/s with 4 × 50 (p95 96 ms), and the side-by-side batch (before the cut)
844/s with 1 × 200 and 1,001/s with 2 × 100 (p95 68 ms). A first campaign of the code before, stopped when the machine's
load passed 80, started 170 to 509/s (same file).

In run 2 of 2 × 100 after, `TaskRunning` → first line has a negative minimum (−18 ms) and a p50 of 1 ms, against 16 to
25 ms in the other runs after but the third: the offset between the task process's clock and the database's, read once
within 10.7 ms in that run, was off by about 20 ms. Its `TaskReady` → first line p95 may be low by as much; 155 ms would
still meet the gate. `TaskReady` → `TaskRunning` is on one clock and is not affected.

Raw output: [runs](raw/gate-start-rate-runs.txt), [where the time goes](raw/gate-start-rate-steps.txt),
[the disk](raw/gate-start-rate-fsync.txt), [macOS](raw/gate-start-rate-macos.txt). In them the checkout, the build
directory and the temporary directory are shortened, cargo's build lines and the per-thread CPU samples are left out
(the shares they gave are in the steps file), and what follows a `#` line was added by the run's script. These four
files name commits by the hashes they had then: `98eea1f` is `30671db` here, and `bb75951` is `d890b83`.

## Setup

- Machine: Apple M4 Pro, 14 cores, 24 GB, macOS 27.2.1, shared with other work: its load average is next to every run.
  Docker Desktop, engine 29.10.2, one Linux VM (kernel 7.0.14-linuxkit) with 14 CPUs and 4.06 GiB of memory.
- Everything measured runs in the VM (macOS: see what was not measured): the test, its three servers and its agents in
  one container (Debian 12, rustc 1.100.1 in the earlier campaign and 1.100.0, the pinned one, in the final round,
  Python 3.12.16, release build, the source mounted read-only), Postgres in two more. The agents' directories were on
  the container's own file system: overlay on the VM's virtual disk, which both Postgres nodes share. Whether a sync there reaches the host's device, or only the VM's disk image, was not checked:
  a sync's cost here may be lower than on a real machine's disk.
- Postgres 17.12, the synchronous pair of `scripts/pg_pair.sh up sync` (`synchronous_commit = on`, one synchronous
  standby; the settings are listed in `gate-failover.md`). Checked synchronous before and after the measurements:
  `scripts/pg_pair.sh check a b sync` answered `b -> a: streaming sync`.
- Tasks: the `fan` flow of `python/tests/flows/end_to_end.py`, 50 tasks of the SDK that print one line (the
  function's first line, with the time) and return. A run's 50 tasks become ready together. The flow's
  `max_active_runs` is raised so that runs never wait for each other: what is measured starts at `TaskReady`.
- Agents: the agent binary with its Python runner host (`python -m ostro.runner`), as `python.rs` starts one, each
  with its own name and directory, all in the flow's pool. Kill grace 1 s; every other setting is the default.

## Method

`REAL_RATE=1000 REAL_SECONDS=30 REAL_AGENTS=<n> REAL_CAPACITY=<c> cargo test --release -p ostro-server --locked --test
start_rate -- --nocapture` in the container (the development image, the checkout mounted read-only), with the primary at
`host.docker.internal:55441`. The test (`crates/server/tests/start_rate.rs`) starts the servers and the agents, waits 3
s for the runner hosts to import the flow's module, then triggers a run of 50 tasks every 50 ms (20 runs a second) for
30 s, 30,000 tasks, and waits until every run has ended. It asserts that every run succeeded and that every task printed
its first line exactly once (one line per idempotency key), and prints:

- the build profile, the agents and their capacity;
- tasks asked for and started per second: started is the tasks divided by the time from the first first line to the
  last;
- percentiles (min, p50, p95, p99, max) of `TaskReady` → `TaskRunning` on the core's clock (the journal), `TaskRunning`
  → the function's first line, and `TaskReady` → the function's first line. The first line's time is the task
  process's wall clock, moved to the database's clock by an offset read once before the runs (read within a few ms;
  the line says how close).

The variants are measured round by round: in each round every configuration runs once with each variant, back to
back, so that the variants meet the same machine. Before each run the script waited up to 3 minutes for the host's
1-minute load average to fall below 25, and ran anyway after that. The variants differ only in
`crates/agent/src/spool.rs`:

- **before**: `30671db`, one write at a time;
- **batch**: the batch of 0014 with the files synced one after another;
- **after**: the batch with the files synced side by side.

### Runs on later trees

The cut of 0014 (writes that queue together are split so that no batch holds two writes of one attempt or two epochs,
and a batch of one file is synced without a thread) came after the campaign. With distinct attempts in a batch, as under
this load, the batch runs the same code as measured. The campaign was not repeated on it.

- `30671db` with the final `spool.rs`, without the three runner commits: one run, 2 × 100 at 1,000 per second asked
  (load 4.59 → 9.47), started 1,001 per second with p95 42 ms `TaskReady` → `TaskRunning`, 30 ms `TaskRunning` → first
  line and 65 ms `TaskReady` → first line (the runs file, "30671db with the final spool.rs").
- `d890b83` (with the three runner commits) with the later changes to `start_rate.rs` and the spool's tests: one run, 2
  × 100 at 1,000 per second asked (load 30.84 → 15.36), the tasks ready at the core at 1,000 per second over 30.0 s,
  started 1,001 per second, p95 40 ms `TaskReady` → `TaskRunning`, 34 ms `TaskRunning` → first line and 65 ms
  `TaskReady` → first line; `TaskRunning` 981 to 1,023 in each second; the clock offset 0.0 ms before and 0.1 ms after,
  each read within 1.2 ms; the agents' directories on `overlay` (the runs file, "d890b83 with the later changes"). Its
  assertions held: every task had one `TaskRunning` and one success in the journal and one first line.

The one-agent runs at 600 and 700 per second asked (`REAL_RATE=600` or `700`, `REAL_AGENTS=1 REAL_CAPACITY=200`) came
after the campaign, alternating, three of each.

## Where the time goes

Measured with timestamps added for the purpose and removed again: a debug line of the agent at each step of an
attempt (with its token), a line of the runner host for each fork (when it started reading the line, when it had
read it, when it had said `forked`), lines of the task process when it began and when it had said `ready`, the
time of every spool write, and counters of syncs, process table reads and `kill` runs, printed when the agent stopped.
A script joined them by token and pid. Every 2 s the CPU time of each thread of the agent, the runner host and the
servers was read from `/proc`. The debug log and the extra lines cost time themselves; these runs show where the
time goes and are not counted with the plain ones. One agent, capacity 50 unless said; ms, from
[raw](raw/gate-start-rate-steps.txt).

**One attempt's path, before the change, at 300 tasks/s** (below the cap; 302 started per second, 6,000 attempts;
load 6.57 → 8.46):

| Step | p50 | p95 | One attempt from the middle of the run, ms since its `Assign` |
| --- | --- | --- | --- |
| `Assign` heard → fork asked of the runner host | 0.00 | 0.02 | 0.06 |
| → the host starts reading the fork line: its queue | 15.51 | 36.76 | 0.13 |
| → line read (one byte at a time, on purpose: no other attempt's id is in the host's memory when it forks) | 0.15 | 0.29 | 0.25 |
| → forked, `forked` said | 0.50 | 0.86 | 0.85 |
| → `forked` heard by the agent | 0.02 | 0.07 | 0.86 |
| → the task process runs its own code | 0.49 | 0.62 | 1.46 |
| → `hello` heard | 0.14 | 0.22 | 1.62 |
| → `ready` heard (entrypoint resolved) | 0.26 | 0.34 | 1.94 |
| `forked` heard → the lookup of the process answered (beside the two above) | 0.31 | 0.45 | 1.10 |
| `ready` → `Accepted` said | 0.01 | 0.02 | 1.95 |
| → `Start` heard (the core commits `TaskRunning`, synchronous replication) | 10.08 | 14.69 | 16.09 |
| → the record on disk (the spool's queue, then the record's two syncs) | 13.32 | 19.56 | 17.64 |
| → the start line written, read, and the function's first line | 0.45 | 0.62 | 18.18 |
| → the result heard | 0.11 | 0.19 | 18.39 |
| → its processes gone (soft signal, then the end's next read 20 ms later) | 21.58 | 22.28 | 39.85 |
| → the result on disk and sent | 16.10 | 21.68 | 57.18 |
| → `Settled` | 9.30 | 13.78 | 71.46 |
| `Assign` → `Settled`: the slot is held | 89.65 | 115.85 | |

The first task of an idle agent: the fastest `TaskReady` → first line was 20 to 65 ms in every run of the campaign (its
raw file; the −4 ms of the run whose clock offset was off aside). The burst measurement (`warm_starts`) showed a minimum
of over 400 ms because it triggers its runs as soon as the agent process starts: in one such run the agent attached to
the leader 430 ms after its runner host started and the first `Assign` came 24 ms after that, while the minimum it
printed was 473 ms ([raw](raw/gate-start-rate-steps.txt), last section). The preparing path itself, `Assign` to
`Accepted`, took 1.95 ms in the attempt above, and 1.5 to 1.8 ms at the fastest in each instrumented run.

**Counted, per attempt**, from the agent's counters (6,000 and 20,000 attempts, every run alike):

- Syncs: **6.0** before (two for the record, three for the result and the removal of the record, one for the
  removal of the settled result); **2.5** with the batch, **2.7** after (the record's and the result's own files, and
  each batch's directory syncs: 7,296 batches for 20,000 attempts).
- Reads of the process table: **3.0** (the lookup of the new process, and two in its end: one before the soft
  signal, one 20 ms later that finds it gone). On Linux a read is `/proc`, no process.
- Processes started: **2**, the task process (a fork of the runner host) and one `kill` for the soft signal.
  Outside Linux each read of the table is a `ps` as well, 5 in all.
- Turns of the agent's loop: 15.

**What is serial** in an agent: its loop (one task); the spool's writer (one write, or one batch, at a time); the
runner host (one fork at a time). The lookups run beside them, on the agent's blocking threads.

**At 1,000/s asked, one agent**, three variants (each the only run of its kind, instrumented):

| | before, capacity 50 | batch, capacity 50 | after, capacity 200 |
| --- | --- | --- | --- |
| Started per second | 466 | 699 | 809 |
| Load average before → after | 8.69 → 7.84 | 5.64 → 6.47 | 12.24 → 9.02 |
| Spool writer busy (sum of its write or batch times / the run's length) | 42,470 ms / 42.9 s: 99% | 26,426 ms / 28.6 s: 92% | 21,822 ms / 24.7 s: 88% |
| Writes per batch, p50 / p95 | (one at a time; 41 / 50 queued behind it) | 11 / 29 | 6 / 21 |
| `Start` → record on disk, p50 / p95 | 30.33 / 40.97 | 9.81 / 17.49 | 4.47 / 8.47 |
| Fork asked → the host starts reading the line, p50 / p95 | 2.13 / 5.40 | 5.05 / 15.66 | 189.03 / 224.03 |
| Runner host's CPU (share of one CPU) | 37% | 53% | 88% |
| Agent's main thread, its spool thread | 8%, 10% | 9%, 10% | 15%, 9% |
| `Assign` → `Settled`, p50 / p95 | 105.48 / 129.81 | 70.62 / 88.87 | 247.45 / 288.82 |

Before, the spool's writer was busy all the time and every record waited behind about 40 writes: the cap. The
spool thread's CPU stays near 10%: it waits for the disk. With the batch it is still busy 92% of the time at 699/s.
With the files synced side by side, one agent's next limit is its runner host: 88% of a CPU, about 1 ms per fork
(reading the line 0.35, forking and saying so 0.65 at p50), and the forks queue there for 189 ms at p50. Its spool is
close behind, busy 88% of the time.

**Bounds, measured, not fixes**:

- With the agents' directory on a memory file system ([raw](raw/gate-start-rate-runs.txt); `TMPDIR=/dev/shm`, so that a
  sync costs nothing; the runner host still printed its step lines), the code before the change started 982/s with one
  agent of capacity 50 (p95 `TaskReady` → first line 393 ms; 50 slots at 982/s are held 51 ms each on average), 1,000/s
  with one of capacity 200 (p95 242 ms) and 1,002/s with four of 50 (p95 51 ms). Nothing but the syncs held the agent
  back.
- The disk, from the container, in Python ([raw](raw/gate-start-rate-fsync.txt)): one whole file written, synced,
  renamed and its directory synced, 0.40 to 0.73 ms; in batches of 8 to 32 with the files synced one after another
  and one directory sync, 0.26 to 0.41 ms per file; with the files synced from threads, 0.17 to 0.24 ms per file.

## What was not measured

- A quiet machine. The final round ran with nothing else started by this work, at load averages of 6 to 15 on 14
  cores; the earlier campaign shared the machine with other work (8 to 97), and the same configuration varied by up
  to a factor of two between its rounds (4 × 50 before: 315 to 646 per second).
- Why one run in twelve of 2 × 100 missed, and how often that happens: 1 of 12 here, 1 of 5 earlier.
- Whether a sync on the container's overlay reaches the host's device: the disk under every number here is the VM's
  virtual disk, as it is.
- Where the time goes on the committed tree: the step counts below are of the earlier trees.
- Tasks that do more than print a line, other flows, or values by reference: every task here is an empty one of the
  SDK, inline values only.
- More agents per machine than four, more than 200 slots, or agents on separate machines with disks of their own.
- The kill path under load: it holds a slot about 22 ms after the task's answer (the soft signal, then the end's
  read 20 ms later) and was not changed; at the capacities used here the slots were never what limited the rate.
- Several runner hosts per agent, a cheaper read of the fork line, or a lookup shared by several attempts: not built,
  so not measured. The lookup answered in 0.3 ms at p50 and is not on any queue.
- The agent's own tests and the end-to-end suite are checks, not measurements, and are not counted here.
- macOS, where agents run only in development, is not part of the gate and its cap was not looked for. One agent of 50
  at 200 per second asked, against the same synchronous pair from the host ([raw](raw/gate-start-rate-macos.txt)):
  before the change 33 per second. After it, two runs failed: in each, one task process of 2,000 failed at its start,
  `os.setpgid(0, 0)` refused with `EPERM` (the runner host makes the same call for it from the other side; macOS refuses
  the child's at times while the two race: 128 to 165 of 3,000 forks in a script that does only that; in all but one of
  the 448 the child already led its group). That refusal is handled in `2cbda81`, the commit before the one that holds
  this document; every macOS run in the raw file was made without it. With a patch of the same kind, two runs started 34
  and 37 per second. Linux never refused it in these runs.
