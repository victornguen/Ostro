# Step 3: no task is lost when the active core is killed

**Result: passed.** Measured on 2026-12-17 with commit `9bfdb00`.

| | Core kills | Agent kills |
| --- | --- | --- |
| Kills (SIGKILL) | 100 of the active core | 100 of agents, 1 of the active core |
| Duration | 1021 s | 411 s |
| Runs, all successful | 1,749 | 6,803 |
| Tasks, all successful | 17,490 | 68,030 |
| Executions | 17,490 | 70,616 |
| Attempts lost with their agent | 0 | 2,716 |
| Most tasks at once, with 100 slots | 100 | 100 |

From the kill to the first commit of the next core, 100 takeovers: p50 9.2 s, p95 9.7 s, maximum 9.8 s. Nearly all of it is
the rest of the 10 s lease. Running tasks go on meanwhile; new ones wait.

Raw results: [core kills](raw/step-3-core-kills.txt), [agent kills](raw/step-3-agent-kills.txt).

## Method

`KILLS=100 cargo test --release -p ostro-server --test failover -- --nocapture --test-threads=1`

- Three server processes, two agents with 100 places each, a real Postgres 17. A run is triggered every 40 ms: one task,
  then eight in parallel, then one. The tasks are pretended, 300 ms each, and write their start and end to a file.
- The active core is killed 0.5 to 1.5 s after it has written its first batch, at a different moment each time. It is
  started again at once and becomes a standby.
- Triggers wait while no core is active, so the load comes in bursts. At a kill tasks are running and others are ready.
- Agents are killed in turn, 4 s or more apart. A task that loses its worker three times in a row is given up as failed. With
  shorter gaps that happened, as intended, so the gap is part of the method.

Checked against the journal and the file, not against what the servers say: every acknowledged run exists and succeeded;
every task was executed; no two executions of a task overlap; never more executions than slots; every start was committed
before it happened; and without agent kills every task was executed exactly once.

Hardware: Apple M4 Pro (14 cores, 24 GB), macOS 27.2. Postgres in Docker on the same machine with default settings.

## What it found

- An agent that restarted could not say that its predecessor was dead, so the tasks kept their slots for 12 minutes. It
  now does, once their processes are gone.
- An agent killed while it wrote a marker left an empty file that its successor could not read, and the results behind it
  were never delivered. Files are now written under another name and renamed.
- A review found that one value the database refuses (a zero character, a date out of range, the same XCom twice) would fail
  the whole batch, make the core step down, and do the same to the next one. Input is now checked before it gets there.

Not measured: a network partition between real machines, a failover of Postgres itself, more than one machine.
