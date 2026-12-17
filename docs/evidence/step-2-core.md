# Step 2: core and simulator

Goal: 100,000 simulated runs with faults break no invariant.

**Result: 1,000,000 simulations, no invariant broken.** Each one has its own DAGs, load and faults, all fixed by its
seed. Measured on 2026-12-17, Apple M4 Pro (14 cores, 24 GB), macOS 27.2, Rust 1.100.0, release build, 294.5 s:

```
$ cargo run --release -p ostro-sim -- 1000000
1000000 simulations in 294.5s: Stats {
    runs: 10864963,
    results: 48148554,
    takeovers: 6023069,
    commits: 1208387178,
    refused_commits: 1655946,
    agent_crashes: 2091917,
    self_stops: 6691,
    late_starts_refused: 20453,
    rejected_results: 116282,
    lost_attempts: 1829944,
}
```

Repeated after the last change of the core, with commit `b8e2815`: the same counts in 313.2 s, and all mutants below caught.

Faults: crashes and freezes of the active core (also between commit and answer), lost, late, repeated and reordered
messages, crashed agents with and without their disk, deaths that are confirmed, late or never confirmed, and broken
connections for up to 20 minutes. After the faults stop, every run has to finish.

## Can the simulator fail at all?

`python3 scripts/sim_mutants.py` breaks one rule at a time in a copy of the code:

```
effects of a refused commit are sent: caught by invariant 2, invariant 9
the journal ignores the epoch: caught by invariant 4, invariant 5
a stale attempt may finish a task: caught by invariant 4, invariant 9
the next scheduled date is not saved: caught by invariant 6
a lost worker is not recorded: caught by the journal can be restored
a cut connection frees the slots at once: caught by invariant 7, invariant 9
the lease is shorter than the agent's deadline: caught by invariant 7, invariant 9
the agent accepts a start that was long on its way: caught by invariant 7, max_active_tasks
a core without the lease confirms heartbeats: caught by a run never finished
a pool takes one task too many: caught by invariant 7
max_active_tasks is off by one: caught by max_active_tasks
a restored worker is never asked to reconnect: caught by a run never finished
```

## What it found while being built

1. After a takeover, a worker that only sent heartbeats kept its lease but never got work. The core now asks every
   worker it does not know fully to introduce itself again.
2. A `WorkerUp` overtaken by a heartbeat was dropped, and with it the only sign that a start message had been lost.
   About 1 in 100,000 simulations hung because of it. It is now processed whatever its order.
3. `max_active_tasks` counted waiting tasks. Tasks of low priority in a full pool could block everything else in the run.
   (Found by a unit test.)

## Compared with Airflow 3.4.1

| What | Cases | Differences |
| --- | --- | --- |
| Trigger rules, all 13, with setups | 870 | 0 |
| Cron in 6 time zones, around clock changes | 3,980 | 0 |

## Limits of this evidence

The simulator replaces the database, the network and the agent with models. It says nothing about Postgres, gRPC or
processes: steps 3 and 4 test those. Simulated DAGs have at most 8 tasks; larger graphs are covered only by the load test.
