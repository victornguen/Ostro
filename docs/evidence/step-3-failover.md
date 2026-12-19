# Step 3: no task is lost when the active core is killed

Measured on the earlier design; kept for the record. It is not a statement about the current code.

**Result: passed.** Measured on 2026-12-18 with commit `ee40adf`.

| | Core kills | Agent kills |
| --- | --- | --- |
| Kills (SIGKILL) | 100 of the active core | 100 of agents, 1 of the active core |
| Duration | 1100 s | 411 s |
| Runs, all successful | 3,362 | 6,830 |
| Tasks, all successful | 33,620 | 68,300 |
| Executions | 33,620 | 70,920 |
| Attempts lost with their agent | 0 | 2,744 |
| Tasks that lost their agent twice | 0 | 0 |
| Most tasks at once after the first kill, with 100 slots | 100 | 100 |

From the kill to the first commit of the next core, 100 takeovers: p50 9.2 s, p95 9.8 s, maximum 9.9 s. Nearly all of it is
the rest of the 10 s lease. Running tasks go on meanwhile; new ones wait.

Raw results: [core kills](raw/step-3-core-kills.txt), [agent kills](raw/step-3-agent-kills.txt).

## Method

`KILLS=100 cargo test --release -p ostro-server --test failover -- --nocapture --test-threads=1`

- Three server processes, two agents with 100 places each, a real Postgres 17. A run is triggered every 40 ms: one task,
  then eight in parallel, then one. The tasks are pretended, 300 ms each, and write their start and end to a file.
- The active core is killed 0.5 to 1.5 s after it has written its first batch, at a different moment each time. It is
  started again at once and becomes a standby.
- Triggers wait while no core is active. As soon as the next core is active, 16 more runs are triggered together. Their
  parallel tasks alone ask for more than the 100 slots, so the limit binds while that core works from what it read in the
  journal. The steady load needs 75 slots.
- Agents are killed in turn, 4 s or more apart. A task that loses its worker three times in a row is given up as failed. With
  shorter gaps that happened, as intended, so the gap is part of the method.

Checked against the journal and the file, not against what the servers say: every acknowledged run exists and succeeded;
every task was executed; no two executions of a task overlap; never more executions than slots, and as many as slots at
some moment after the first kill; every start was committed before it happened; and without agent kills every task was
executed exactly once.

In the run with agent kills the pool is full after its one core kill. This test cannot show that the tasks of a missing
agent keep their slots, because here they die with the agent; `inv7_a_missing_worker_keeps_its_slots_…` in the core's
tests and the simulator check that.

Hardware: Apple M4 Pro (14 cores, 24 GB), macOS 27.2. Postgres in Docker on the same machine with default settings.

## What it found

- An agent that restarted could not say that its predecessor was dead, so the tasks kept their slots for 12 minutes. It
  now does, once their processes are gone.
- An agent killed while it wrote a marker left an empty file that its successor could not read, and the results behind it
  were never delivered. Files are now written under another name and renamed.
- A review found that one value the database refuses (a zero character, a date out of range, the same XCom twice) would fail
  the whole batch, make the core step down, and do the same to the next one. Input is now checked before it gets there.

- With a pool of 50 slots, which this load keeps full all the time, 2 of 28 runs of the short test (10 agent kills)
  ended with one task given up. A task that lost its agent then waited behind the others for about as long as the
  agents are killed apart, and the starts in the log show that it was started just before three kills in a row. The rule
  worked as written. Four more such runs had 2, 13, 0 and 0 tasks that lost their agent twice; 15 runs with 100 slots
  had none. What it means outside the test: agents that are restarted one after the other at a steady pace, while a pool
  is full, can fail tasks.
- The limit used to count as reached if the pool was full at any time. It could be full before the first kill only,
  which says nothing about a failover. The test now asks for a full pool after the first kill.

**Open.** One run of the short test with the core of commit `496d1fb`, before the fixes of this round, ended with runs
that did not finish within 120 s. The journal had 60 tasks as running, 48 of them never started by an agent, and in
their log the agents say several times that the core does not answer. It did not happen again in more than 60 runs on
the later code. Which change removed it, if any did, is not known.

Not measured: a network partition between real machines, a failover of Postgres itself, more than one machine.
