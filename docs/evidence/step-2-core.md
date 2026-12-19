# Step 2: core and simulator

Measured on the earlier design; kept for the record. It is not a statement about the current code.

Goal: 100,000 simulated runs with faults break no invariant.

**Result: 1,000,000 simulations, no invariant broken.** Each one has its own DAGs, load and faults, all fixed by its
seed. Measured on 2026-12-18 with commit `ddc392d`, Apple M4 Pro (14 cores, 24 GB), macOS 27.2, Rust 1.100.0, release
build. The machine was busy with other builds (load average about 166), so the 671.7 s say nothing about speed; the
version of 2026-12-17 took 294.5 s on an idle machine.

```
$ cargo run --release --locked -p ostro-sim -- 1000000
1000000 simulations in 671.7s: Stats {
    runs: 10842942,
    results: 48332371,
    takeovers: 6023000,
    commits: 1210983794,
    refused_commits: 1672755,
    agent_crashes: 2091979,
    self_stops: 6698,
    late_starts_refused: 20511,
    rejected_results: 116647,
    lost_attempts: 1831555,
    journal: 15312629446899313083,
}
```

`journal` is a hash of the final journal of every simulation, combined with XOR. A second run on the same commit gave
the same counts and the same hash.

Faults: crashes and freezes of the active core (also between commit and answer), lost, late, repeated and reordered
messages, crashed agents with and without their disk, deaths that are confirmed, late or never confirmed, and broken
connections for up to 20 minutes. After the faults stop, every run has to finish.

## Can the simulator fail at all?

`python3 scripts/sim_mutants.py` breaks one rule at a time in a copy of the code and runs up to 100,000 simulations on
each. With commit `ddc392d`:

```
effects of a refused commit are sent: caught by invariant 2, invariant 9
the journal ignores the epoch: caught by invariant 4, invariant 5
a stale attempt may finish a task: caught by invariant 4, invariant 9
the next scheduled date is not saved: caught by invariant 6
a lost worker is not recorded: caught by the journal can be restored
a cut connection frees the slots at once: caught by invariant 7, invariant 9
the lease is shorter than the agent's deadline: caught by invariant 7, invariant 9
the agent accepts a start that was long on its way: caught by invariant 7, invariant 9, max_active_tasks
a core without the lease confirms heartbeats: caught by a run never finished
a pool takes one task too many: caught by invariant 7
max_active_tasks is off by one: caught by max_active_tasks
a restored worker is never asked to reconnect: caught by a run never finished
```

One of these is caught only just: a start that was long on its way breaks a pool limit in about 3 of 100,000 simulations
(30 in 1,000,000, counted by letting the script go on after the first failures). When the simulator also paused and
unpaused DAGs at random, the pools were full less often, the rate halved (14 in 1,000,000) and the first failing seed
came after 100,000: the mutant survived. The pauses were taken out again for that reason.

## What it found while being built

1. After a takeover, a worker that only sent heartbeats kept its lease but never got work. The core now asks every
   worker it does not know fully to introduce itself again.
2. A `WorkerUp` overtaken by a heartbeat was dropped, and with it the only sign that a start message had been lost.
   About 1 in 100,000 simulations hung because of it. It is now processed whatever its order.
3. `max_active_tasks` counted waiting tasks. Tasks of low priority in a full pool could block everything else in the run.
   (Found by a unit test.)

## What a review found in the simulator itself

1. A killed core could come back with its memory, and a node that was down could count as the leader: 2 and 36 times
   in 20,000 simulations, counted with two temporary assertions in the old simulator. A crash now drops everything the
   core knew; a batch it was writing may still land.
2. The check of invariant 2 accepted a start if the task had ever been lost or started with a later attempt. It now
   requires that exactly this attempt was committed as running.
3. The check of invariant 6 compared rows only. It now compares every index and timer that the core derives from them.
4. The determinism test compared counts. It now compares the journal as well.

None of the stronger checks found a broken invariant in the core. The review also found errors that no invariant
covers (a task mapped over a mapped task, runs before a new start date, ids at the end of an epoch); they have unit tests
in `crates/core`.

## Compared with Airflow 3.4.1

| What | Cases | Differences |
| --- | --- | --- |
| Trigger rules, all 13, with setups | 870 | 0 |
| Cron in 6 time zones, around clock changes | 3,980 | 0 |

## Limits of this evidence

The simulator replaces the database, the network and the agent with models. It says nothing about Postgres, gRPC or
processes: steps 3 and 4 test those. Simulated DAGs have at most 8 tasks; larger graphs are covered only by the load test.
The simulator never pauses a DAG: pausing is covered by unit tests and by the property test of invariant 6, which mixes
pauses with restores, not by simulations with faults.
