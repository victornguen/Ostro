# 0007. The core decides once and records facts

Status: accepted, 2026-12-19. The point marked provisional below is not yet confirmed by the owner.

This record and 0008 to 0014 describe this design. They replace 0002 to 0006.

## Decision

- **The core is two functions.** `Leader::decide(input, now)` turns an input into `Output { facts, effects, reply, fault
  }`. `State::fold(&fact)` applies one fact. `crates/core` does no I/O, has no async code and reads no clock.
- **The journal is the only source of truth.** A fact is a decision that has been made, never a request. `fold` makes no
  decision: which task becomes ready, skipped or cancelled is always an explicit fact that `decide` emitted.
- **`decide` changes the state only through `emit`**, which folds each fact the moment it is made. The leader's state is
  therefore the fold of its facts by construction, and a standby that folds the same facts has the same state. If the
  leader's own fact cannot be folded, the fact is left out of the output, `Output::fault` is set, and the caller gives
  up the lease without committing that output.
- **Effects follow the commit.** Messages to agents and replies to clients leave only after the facts of their output
  and of every earlier output are committed (`crates/server/src/leader.rs`, `Leading::release`). An output without facts
  waits too, because it may answer from facts that are not durable yet.
- **What is not journaled is rebuilt at the takeover** by `Leader::take_over`: agents (they announce themselves again),
  accept deadlines and lease deadlines (see 0009), and the timers.
- **Time.** `decide` uses `max(now, state.time())`, every fact carries that value as `at`, and `fold` refuses a fact
  older than the state's time. Journaled time never goes back, even if a clock did.
- **Ids.** A run id is `epoch << 32 | n`. A leader that has issued all `n` creates no more runs and reports it
  (`Leader::ids_left`); the server gives up the lease and the next epoch starts again. A token (`run`, `task`,
  `attempt`, `nonce`) names one attempt; the nonce comes from OS randomness, so a token is not issued twice even if
  journal writes were lost.
- **Trigger rules** are `all_success`, `all_done` and `any_failed`. A task with `any_failed` whose upstreams all
  succeeded ends as `NotTaken`.

## Facts

There are 21 kinds (`fact::KINDS`): limits, flow registration, activation and deactivation, schedule cursor, run
created, started, cancelling and finished, for a task ready, assigned, assignment abandoned, running, succeeded, failed,
attempt suspected, skipped, cancelling and cancelled, a feature enabled (0012), and a schedule paused or resumed (0021).
A fact is stored as its kind and its bytes. `fact::decode` refuses a kind it does not know, so a standby stops instead
of folding past it; it then never asks for the lease
(`a_standby_that_meets_an_unknown_fact_kind_stops_and_never_leads`). A fact has no version number. New content is
written only once a committed fact enables its feature (0012).

## Provisional: JSON for facts and for the flow format

Facts, the flow description (`ir.rs`, format 2) and snapshots are JSON written by serde. The journal column is `bytea`
and holds exactly the bytes `fact::encode` returns, so the schema does not change with the format.

- Why: nothing but serde derives is needed, and a fact can be read by hand in SQL.
- If reversed: one encode/decode pair in `fact.rs`, the serde types of the flow, and the snapshot change. A binary
  format would make facts smaller and quicker to decode. Nobody has measured how much; the load gate must be measured
  again after the change.

## Limits

| Constant | Value | Where | Why |
| --- | --- | --- | --- |
| `MAX_TASKS` | 4,000 | `ir.rs` | creating or cancelling a run records a fact per task; that must fit a batch |
| `MAX_FACTS` | 4,500 | `leader.rs` | one decision's facts are one journal batch; the store takes 5,000 rows |
| `MOST_ROWS`, `MOST_BYTES` | 5,000, 16 MiB | `store/journal.rs` | a longer batch could cost the lease |
| `INLINE_MAX` | 4,096 bytes of JSON | `leader.rs` | a larger value goes to storage (0013) |
| `SCHEMA_MAX` | 16,384 bytes of JSON | `leader.rs` | a reference's schema is the only part a task supplies (0013) |
| IR, params, one result | 4 MiB, 64 KiB, 1 MiB | `server/wire.rs` | the journal refuses whole batches |
| A flow's parameter defaults | 64 KiB of JSON, names included | `server/wire.rs` | every run and assignment holds a copy (0011) |
| `PARAMS_ROOM` | 1 MiB of params | `leader.rs` | the runs one decision creates by schedule must fit a batch (0011) |

A decision never records more than `MAX_FACTS` facts. When a batch is full, dispatch, timers, queued runs and the loss
of an agent's attempts go on at the next decision, and `Leader::next_wakeup` asks for it at once. The server asserts at
compile time that one output fits one batch. A decision records one large fact for its input. The runs a schedule
creates carry their flow's parameter defaults, and a decision stops creating them once they hold 1 MiB of params
(`PARAMS_ROOM`, 0011). Every other fact holds names, numbers and tokens, well under 1 KiB.

## Removed

The earlier state machine (`Core::handle`, `graph`, `machine`, `trigger`), its row-based tables and single-statement
commit, the first protocol (`ostro.proto`), the agent's Execution API facade, XCom handling and the `check-dag`
subcommand are gone. Migrations 0001 to 0006 became one file, `0001_journal.sql`; nothing was deployed, so there is no
upgrade path. `Schedule` (cron and time zones) is kept, with its tests against answers recorded from Airflow.

## Invariants and their witnesses

The tests are numbered as below. The list in `AGENTS.md` is the earlier numbering and does not match it; it is not
revised here. Test names start with `inv<N>_`; crates in brackets.

1. The control plane runs no user code: `inv1_the_server_runs_no_user_code` (server).
2. Nothing is sent before its facts are committed: `inv2_nothing_is_sent_before_its_facts_are_committed` (server).
   Narrower than the design's wording, which has the facts committed to a synchronous quorum; the owner decides whether
   the design or the code changes. Implemented: commit before effect; the test holds the lease row so that no batch can
   commit and sees that nothing leaves. Not implemented: the quorum. The leader's session sets `synchronous_commit = on`
   (`crates/store/src/journal.rs`), which waits for a synchronous standby only if the database has one, and nothing at
   start checks that it does. Only the gated campaign on a synchronous pair exercises the quorum (`FAILOVERS`,
   `scripts/pg_pair.sh`, `docs/evidence/gate-failover.md`; below). CI does not run it.
3. A batch is fenced by epoch and previous seq: `inv3_a_batch_is_fenced_by_epoch_and_previous_seq` (store),
   `inv3_a_deposed_leader_writes_nothing_more` (server).
4. A fold of the journal equals the leader's state: `inv4_folding_the_journal_gives_the_leaders_state` (core),
   `inv4_standbys_and_a_restarted_node_fold_to_the_leaders_state` (server).
5. User code starts only after `TaskRunning` is recorded: `inv5_code_starts_only_after_running_is_recorded` (core),
   `inv5_user_code_starts_only_on_start_and_an_unanswered_accept_is_asked_again` (agent).
6. A new attempt waits until the old one is gone: `inv6_a_new_attempt_waits_for_the_old_one_to_be_gone` (core) and three
   more `inv6_` tests in `crates/agent/tests/agent.rs` (lease counted from sending, kill of everything a task started, a
   restarted agent ends what it ran before it reports).
7. One result is accepted per task: `inv7_one_result_is_accepted_per_task` (core).
8. A key creates one run: `inv8_a_key_creates_one_run` (core), `inv8_a_run_key_is_stored_once` (store). Narrower than
   the design's wording, which adds that at most one generation of a flow and partition is active. Generations are not
   built in this phase: every run is generation 1 (`crates/core/src/leader/runs.rs`), so that half has no test.
   A scheduled run's key is the text of its due instant, and that form is the schedule's: a client's trigger with a
   key the schedule could print is refused as invalid (`a_client_cannot_use_the_text_of_a_scheduled_key`). The
   schedule looks for its key only among the keys in memory, so a client's run with such a key would later make the
   schedule write a second one, which the journal refuses.
9. Limit holders never exceed capacity: `inv9_limit_holders_never_exceed_capacity` (core).
10. Running tasks survive an outage of the control plane of up to three quarters of their lease less a margin: the
    `inv10_` tests in the agent and in the simulator. Narrower than the design's wording, which has an outage shorter
    than the lease; the owner decides whether the design or the code changes. The bound and what tests it are in 0009.
11. Journaled time never decreases: `inv11_journaled_time_never_decreases` (core). That the core reads time only
    through the clock it is given has no test. It is a lint: `crates/core/clippy.toml` bans `Instant::now`,
    `Instant::elapsed`, `SystemTime::now` and `SystemTime::elapsed` (and environment reads, thread spawns, files,
    sockets and processes), and `jiff` is built without `std`, so it has no `now()` (workspace `Cargo.toml`). CI
    runs clippy with `-D warnings`. `chrono` and `time` are not in the core's dependency tree. A clock read through a
    path the list lacks passes.
12. An inline value over the limit is refused: `inv12_an_inline_value_over_the_limit_is_refused` (core).
13. An accepted reference keeps reading the version that was accepted:
    `inv13_an_accepted_reference_reads_the_version_that_was_accepted` (agent, needs the object store; 0013). It holds
    against tasks that use only their URLs: on Linux a task can read the storage secret and delete a version (0013).

Also `inv5_inv6_inv7_inv9_runs_survive_leader_kills` (three servers, test agents, leader kills; needs
`TEST_DATABASE_URL`), and `postgres_failovers_under_load_gated_by_failovers`, the same checks across failovers of
Postgres itself, which does nothing unless `FAILOVERS` is set and needs a Postgres pair. The simulator (`crates/sim`,
test `inv2_to_inv11_hold_under_faults`) keeps its own account of the journal, written apart from the core's fold, and
checks invariants 2 to 11 after every step against what its simulated processes really did. It faults leaders (crash,
freeze, unknown commit, standby lag, clock skew), the network (loss, repetition, delay, reordering) and agents (crash,
freeze, cut off). One seed gives one journal, and a failing seed reproduces with
`cargo run --release -p ostro-sim -- 1 SEED`. `scripts/sim_mutants.py` breaks one rule at a time and requires the
checks to notice.

## Measured and not measured

Measured, in `docs/evidence`, which says on what, how, and what it does not show: takeover time under leader kills and
Postgres failovers with load (`gate-failover.md`), and the start rate with real agents and a synchronous standby
(`gate-start-rate.md`). `step-*.md` there are measurements of the earlier design.

Not measured: the cost of the JSON encoding of facts and snapshots (size, encode and decode time), and the time of a
planned hand-off (0008).
