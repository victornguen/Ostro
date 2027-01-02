---
title: Guarantees
description: What the system promises, the test or simulator check that holds each promise, and what is not checked.
---

# Guarantees

This page lists what %product% promises and what holds each promise. A promise is here only if a test or the simulator checks it. The numbers are those of record `docs/adr/0007-facts-and-fold.md`, and the tests carry them in their names.

::: info
%product% is an early prototype, not usable yet. A check shows that a rule held in the cases it ran. It is not a proof.
:::

## How the promises are checked

- **Tests** of the core, the store, the server and the agent. Most test names below begin with `inv` and the number of their promise.
- **The simulator** (`crates/sim`) runs leaders, standbys and agents on a controlled clock and network. It crashes and freezes leaders and agents, and loses, repeats, delays and reorders messages. It keeps its own account of the journal, written apart from the code that it checks, and checks promises 2 to 11, most of them after every step and the one about outages over each run that has one. One seed gives one history, so a failure can be run again.
- **The continuous integration workflow** is set to run the test suites with Postgres and an object store, and 20,000 simulated histories, on each pull request and each push to the main branch.

A campaign of 560,000 seeds found no failed check. It ran on 2026-12-20, before later changes to the core and the simulator. See [Measurements](/internals/measurements#the-simulator).

`scripts/sim_mutants.py` breaks one rule at a time and requires the checks to notice. In the recorded run, of 2026-12-20, they noticed all of them. The list of broken rules has grown since, and no recorded run covers the new ones.

## The promises

### 1. The control plane runs no user code

The server embeds no interpreter, starts no process and does not depend on the agent.

Held by `inv1_the_server_runs_no_user_code` in `crates/server/tests/no_python.rs`, which reads the server's dependencies and sources. The simulator does not check this one.

### 2. Nothing is sent before its facts are committed

A task is offered to a worker only after the decision to offer it is committed to the journal's database, Postgres or [YugabyteDB](/guides/yugabytedb).

Held by `inv2_nothing_is_sent_before_its_facts_are_committed`, which holds the leader's lease row in the database so that no batch can commit, and sees that nothing leaves, and by the simulator.

The limit: "committed" means committed to the database that you gave it. The leader asks for synchronous commit, which in Postgres waits for a standby only if the database has a synchronous one. Nothing checks at start that it does.

### 3. An old leader writes nothing

Each write carries the leader's [epoch](/learn/leader-and-standbys) and the number of the last fact it knows. A write with an old one changes nothing.

Held by `inv3_a_batch_is_fenced_by_epoch_and_previous_seq`, `inv3_a_deposed_leader_writes_nothing_more` and the simulator.

The limit: a leader whose machine was suspended may send messages with its old epoch before it learns that its lease ended. Its first write is still refused.

### 4. State rebuilt from the journal equals the leader's state

A standby or a restarted server that folds the [journal](/learn/journal) holds the same state as the leader.

Held by `inv4_folding_the_journal_gives_the_leaders_state`, `inv4_standbys_and_a_restarted_node_fold_to_the_leaders_state` and the simulator.

### 5. A task's code starts only after its start is recorded

Held by `inv5_code_starts_only_after_running_is_recorded` in the core, `inv5_user_code_starts_only_on_start_and_an_unanswered_accept_is_asked_again` in the agent, and the simulator.

### 6. A new attempt waits for the old one

The old attempt counts as gone when its agent reports that its processes ended, when an operator confirms that the machine is dead, or when no renewal came for the lease and 60 s more. The last is a deadline and not a proof that the process is gone.

Held by `inv6_a_new_attempt_waits_for_the_old_one_to_be_gone` in the core, three `inv6_` tests in `crates/agent/tests/agent.rs`, and the simulator.

The limits:

- The third case assumes that a process is gone within 30 s of the end of its lease. The agent kills it, but nothing bounds how long a machine takes to do that. See [Measurements](/internals/measurements#killing-many-attempts).
- A process that the agent cannot read is neither ended nor confirmed dead. The next attempt still starts after the lease and 60 s, so it may run beside the old process.
- A task that makes itself a daemon outlives its attempt, beside the next one. A test records this gap as known: `known_gap_a_daemon_of_a_task_outlives_the_end_of_the_task`.
- A server that asks nobody lets whoever reaches the control port declare an agent dead while it runs. One that asks who calls lets only a caller with the permission [`operate`](/guides/roles) do that.

### 7. One result is accepted for a task

A repeated result records nothing. A result of a stale attempt changes nothing. A late success of an attempt that was presumed lost is accepted while no newer attempt has been assigned.

Held by `inv7_one_result_is_accepted_per_task` and the simulator.

### 8. A key creates one run

A flow has one run for a key, so a scheduled time is never run twice by its schedule. A trigger by hand with a key in the form of a scheduled one is refused.

Held by `inv8_a_key_creates_one_run`, `inv8_a_run_key_is_stored_once`, `a_client_cannot_use_the_text_of_a_scheduled_key` and the simulator.

### 9. Limits are never exceeded

No task is given room in a [limit](/learn/limits) unless it fits the capacity in force, also while the leader changes. Lowering a capacity stops nothing that runs, so a limit can stay over it until tasks end. A task whose agent is missing keeps its slot until it is confirmed gone, or its lease and 60 s more have passed.

Held by `inv9_limit_holders_never_exceed_capacity` and the simulator, which checks both the journal and its simulated processes.

### 10. Running tasks survive an outage of the servers

A running task goes on through an outage of up to three quarters of its lease, less the time to elect a leader and answer one renewal. At the default lease of 5 minutes the tested bound is 215 s. Nothing tests a longer outage.

Held by the `inv10_` tests in the agent and the simulator.

### 11. Journaled time never goes back

Held by `inv11_journaled_time_never_decreases` and the simulator.

### 12. A value too large for the journal is refused

Held by `inv12_an_inline_value_over_the_limit_is_refused`.

### 13. A reference reads the version that was accepted

A value [passed by reference](/learn/data) keeps reading the version that the task's result named.

Held by `inv13_an_accepted_reference_reads_the_version_that_was_accepted`, which needs an object store.

The limit: this holds against tasks that use only the URLs they are given. If an init process of the same user started the agent, as under `docker run --init`, a task can read the storage keys in the environment of that process and delete a version.

## Across failures

Two more tests run the checks together:

- `inv5_inv6_inv7_inv9_runs_survive_leader_kills`: three servers and agents played by the test, while leaders are killed.
- `postgres_failovers_under_load_gated_by_failovers`: the same across failovers of Postgres. It needs a pair of Postgres servers and is not part of continuous integration.

The recorded result of 100 leader kills and 20 failovers is in [Measurements](/internals/measurements#failover). With an asynchronous standby, committed facts were lost.

## What is not promised

- **A task's effects happen once.** One result is accepted, but the function may run more than once: after a failure, or when its worker is lost. Use the [idempotency key](/learn/runs-and-attempts) for effects outside.
- **Protection from who can reach the servers.** There are no limits by flow and no TLS. By default nobody is asked who they are; a server can be told to ask, by [tokens](/guides/tokens) or [a sign-in](/guides/sign-in), and then it allows what [roles](/guides/roles) give.

## What no check holds

- That the core reads time only from the clock it is given. A lint forbids the usual clock calls, and no test covers it.
- At most one active generation of a flow and partition. Generations are not built.
- Behaviour across several machines with a real network partition. The recorded failover runs were on one machine.
