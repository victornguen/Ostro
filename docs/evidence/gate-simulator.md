# Gate: ten million simulated runs with faults

**Result: passed.** 560,000 seeds, 13,517,908 flow runs finished, 10,841,448 of them of flows that have tasks; no
check failed and no leader made a fact it could not fold. Measured on 2026-12-20 on commit `f181c7d`, clean tree.
The commits after it, up to the one that holds this document, change neither `crates/core/src` nor `crates/sim`.

| | |
| --- | --- |
| Command | `./target/release/ostro-sim 560000 0` (seeds 0 to 559,999), built with `cargo build --release --locked -p ostro-sim` |
| Machine | Apple M4 Pro, 14 cores, 24 GB, macOS 27.2.1; rustc 1.100.0; 14 threads |
| Time | 531.1 s of wall clock, 6,648 s of CPU; about 25,450 finished runs a second |
| Seeds that failed | none (the program prints each failing seed and exits with 1; it exited with 0) |
| Flow runs finished | 13,517,908 |
| of flows with tasks | 10,841,448 |
| Facts journaled | 261,949,128 |
| Takeovers | 13,838,105 |
| Commits whose outcome the leader could not know | 8,003,702 |
| Assignments abandoned | 10,721,178 |
| Attempts suspected | 466,763 |
| Attempts whose user code started | 31,357,986 |
| Attempts that ran user code and that the journal gave up on as lost | 385,033 |
| Attempts that ran on after their machine woke from a freeze past their lease (at most 30 s each, or the check fails) | 54,519 |
| Agents' own kills at the end of a lease | 343,125 |
| Results that came after the attempt was given up: accepted, rejected | 6,261 and 34,955 |
| Facts a leader made and could not fold | 0 |
| Seeds in which the feature that records a failure's cause was switched on | 196,562 |

Raw output: [raw/gate-simulator.txt](raw/gate-simulator.txt). The machine's load average was 6.4 before the run; the
run itself uses every core.

One flow in ten of those the simulator makes has no tasks, and a run of such a flow finishes in the step that starts
it. The second count leaves those runs out: it is the one to hold against ten million.

## What a seed does

The simulator (`crates/sim`) runs the real `decide` and `fold` of `crates/core` under a clock, a network, a journal and
agents of its own, all driven by one seed. One seed gives one journal: a failing seed is reproduced, with every event,
by `cargo run --release -p ostro-sim -- 1 SEED`.

Nine seeds in ten take faults at random: leaders crash, freeze, lose the outcome of a commit, lag as standbys and
run with skewed clocks; messages are lost, repeated, delayed and reordered in both directions; agents crash, freeze and
are cut off. One seed in ten has no faults but one outage of every core, of a length up to the bound that running
tasks must survive (decision record 0009).

After every step the simulator checks invariants 2 to 11 (decision record 0007) against its own account of the
journal, kept apart from the core's fold, and against what its simulated processes really did: which code ran, when,
and for how long. A check that fails panics, and the seed is counted as failed.

## Whether the checks would notice

`python3 scripts/sim_mutants.py` breaks one rule at a time in a copy of the repository and requires the simulator to
fail within 100,000 seeds. Run on 2026-12-20 on the commit that holds this document, before its last corrections to the
documents (the code is the same): all 25 mutants were caught, 24 by an invariant's check and one by the check of a
success's outputs, and the one change that must be harmless (messages of an agent's older connection are taken, which
the core fences by token and agent) survived, as it must. The script exited with 0 after 4 min 41 s. [Raw
output](raw/gate-simulator-mutants.txt). Invariants 12 and 13 are not the simulator's to check, and no mutant is caught
by invariant 1.

## What this does not show

- No Postgres, no gRPC, no real process and no real time: the journal, the network and the agents are models. The
  server's tests and [gate-failover.md](gate-failover.md) cover the real ones.
- The agents are the simulator's own, written from the protocol's rules, not the agent's code (`crates/agent`).
- Kills that take longer than the design assumes. A simulated agent ends its task within 30 s of the lease's end. The
  real agent took longer when it ended 1,000 attempts at once, until it shared its reads of the process table
  ([agent-kill-timing.md](agent-kill-timing.md)); no seed has that case.
- The counts are of one range of seeds. Another range gives other counts. They are not split by kind of seed: how
  many of the runs finished in the nine seeds in ten with random faults, and how many in the tenth with its one
  outage, was not counted.
- Nothing here is a rate of the real system: the runs per second are simulated runs on 14 cores.
