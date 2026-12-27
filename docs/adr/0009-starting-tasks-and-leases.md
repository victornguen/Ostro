# 0009. Starting a task in three steps, and leases

Status: accepted, 2026-12-19. Three points marked provisional below are not yet confirmed by the owner.

## Decision

**Three steps.** An agent never starts the task's function on an assignment alone. Code of the flow does run while an
attempt is prepared: the runner host imports the flow's modules, and the attempt's process resolves its entrypoint and
evaluates its annotations, and at-fork hooks run (0012).

1. The core records `TaskAssigned` and, once it is committed, sends `Assign`. The agent prepares the attempt (a process
   forked, its entrypoint resolved) and answers `Accepted`.
2. The core records `TaskRunning` for a token that is `Assigned` to that agent, and once it is committed sends `Start`.
3. The agent writes its record of the attempt to disk and only then sends the start line to the task process. The
   task's function runs after that.

So the task's function never runs for a task whose running state is not in the journal. `Accepted` for anything but
the current `Assigned` attempt is answered like `AskStart`: `Start` if the attempt is running, `Abandon` otherwise. A
`Start` that arrives more than the start window (`OSTRO_START_MS`) after `Accepted` was sent is dropped by the agent.
Every message about an attempt carries its token and the agent's name; a message from another agent, or for an older
attempt, changes nothing.

**One attempt at a time.** A new attempt of a task is assigned only when the old one is confirmed gone, or when its
lease plus the margin has passed:

- the agent failed it, which it does only after every process of it that the agent identified, and everything those
  started, is dead (a refusal before its process is identified waits for the agent's lookup of that process, and a
  lookup that answers after the preparing deadline but before `Start` still hands the process over to be ended
  first; a process the lookup does not find, cannot read or never answers for is neither confirmed nor tracked, one
  it finds only after `Start` or a `Kill` is ended but the failure may be told before that, and such a process, or
  what its import code started, may still run when the retry starts: see the known gaps in 0010); or
- `AgentGone` named the agent (a confirmed death; see below); or
- `AttemptSuspected`: no renewal arrived for the lease plus `LEASE_MARGIN_MS`.

**Leases.** A task has a lease, `lease_ms` in the flow (the SDK defaults to 5 minutes). The agent renews every quarter
of it. A renewal carries a number; the core answers `Renewed` with the same number once the earlier batches are
committed. The agent counts the lease from when it sent exactly that renewal, never from when the answer came, and the
first term from when it sent `Accepted`. A message of an older epoch extends nothing. A task whose lease ran out is
killed with everything it started. Renewals are not journaled: the core keeps the deadline in memory, and after a
takeover every running attempt gets a full new lease and margin from the takeover's time.

| Constant | Value | Where |
| --- | --- | --- |
| `ACCEPT_MS` | 10 s | `crates/core/src/leader.rs`; the agent's `OSTRO_ACCEPT_MS` defaults to 8 s, below it (0012) |
| Wait for `Start` | 10 s | the agent's `OSTRO_START_MS` |
| `LEASE_MARGIN_MS` | 60 s | same file |
| `INFRA_ATTEMPTS` | 3 | same file: a task loses at most this many attempts to lost workers |
| `AskStart` and renewal retries | every 3 s | the agent's `OSTRO_AGAIN_MS` |

An attempt that is lost with its worker (a confirmed death or a passed margin) spends the infrastructure budget, never
the author's retries; the third such loss fails the task. The author's retries (`max_attempts`, delay, backoff) are
spent only by a failure of the task's own code.

## Semantics chosen for the odd cases

- **A late success of a suspected attempt is accepted** until a newer attempt is assigned, because it did the work and
  its outputs are real. Not after the task has failed on a spent infrastructure budget: its run may have ended.
- **A late failure of a suspected attempt is answered and changes nothing**: the retry is already scheduled.
- **An abandoned assignment** (never accepted within `ACCEPT_MS`, or an `AskStart` for an attempt still `Assigned`)
  records `AssignmentAbandoned`. The task is `Ready` again at the back of its pool's queue and its slots are free at
  once. The task's function did not run, so it spends neither budget, though its imports may have; its attempt
  number is still used.
- **A repeated result** for the accepted token records nothing and is answered `Settled`. A stale token changes nothing.
- **An agent's silence is never proof of death.** When an agent connects, `Up` lists the attempts it holds. An attempt
  of that agent that the list leaves out is not taken as lost: the list may be older than the attempt, or a copy. Only a
  confirmed death or the attempt's own lease ends a running attempt. An `Assigned` one is sent again. (Provisional. If
  reversed: after an agent process restarts without being reported dead, its running tasks restart at once and not after
  a lease and margin. Today the restarted agent reports its own attempts as failed itself, see 0010.)
- `AgentGone` is the only fast path. Nothing sends it yet except tests and operators; a watcher that confirms the end of
  a pod is not built.

## Provisional: what an outage of the control plane may last

Narrower than the design's wording, which has running tasks survive an outage shorter than their lease; the owner
decides whether the design or the code changes. `AGENTS.md` still states 10 minutes, for the earlier design.

What the code does. The agent renews every quarter of the lease and counts the lease from when it sent the last renewal
that was answered (`due` in `crates/agent/src/agent.rs`). The outage may start just after the leader received a renewal
and before the agent heard the answer; the agent then counts from the renewal before, a quarter lease older. So the
outage, the election, the reconnection and one answered renewal must fit in three quarters of the lease. A renewal
left unanswered is sent again every `OSTRO_AGAIN_MS` (3 s by default, or a quarter lease if that is shorter). At the
SDK's default lease of 5 minutes (`LEASE` in `python/ostro/compiler.py`) three quarters are 225 s, or 222 s less one
retry of 3 s. The core has no rule for the bound: on a renewal it moves its own deadline for suspecting the attempt and
answers `Renewed` (`renew` in `crates/core/src/leader/attempts.rs`), and after a takeover it gives every running
attempt a full lease and margin (above). The agent counts its lease from the sending of a renewal
(`inv6_the_lease_is_extended_only_by_a_current_renewal_and_counted_from_its_sending`, in
`crates/agent/tests/agent.rs`).

What is tested:

- The simulator's bound, `survivable` in `crates/sim/src/world.rs`, is three quarters of the lease less 10 s for the
  election, the reconnection and one renewal: 215 s at the default lease. Its outage runs (one seed in ten of its mixed
  runs, and `inv10_running_tasks_survive_an_outage_shorter_than_three_quarters_of_their_lease`) fail if an outage up to
  that bound cuts a running attempt short. No run asserts survival of a longer outage.
- The agent's test (`inv10_a_running_task_survives_an_outage_shorter_than_three_quarters_of_its_lease_less_a_retry`)
  cuts the connection for 3 s of an 8 s lease, whose bound is 5.9 s with the test's retry of 100 ms.

Nothing tests an outage longer than 215 s at the default lease. The simulator's bound is below the agent's 222 s
because it allows 10 s where the agent's retry is 3 s.

- If reversed: renewing more often (every eighth of the lease would give seven eighths) raises the bound and costs
  messages, not journal rows. A task that must survive longer declares a longer lease.

## Provisional: the kill assumption

The agent kills a task when its lease ends (soft signal, then stop and kill after at most 10 s; the agent refuses a
longer `OSTRO_KILL_AFTER_MS`). The design **assumes the process is gone within 30 s of the lease end**, while the core
waits 60 s before it suspects the attempt. The 10 s cap on the grace bounds the wait; what follows it is the agent's
own work, and that was first measured not to hold at the capacity the agent allows: one agent ending 1,000 attempts
at once took 28 to 64 s, because every ending task read the whole process table for itself. The agent now reads it
once for all of them, and the same cases took 10.6 to 11.2 s, in nine runs of nine
([measured](../evidence/agent-kill-timing.md)). That is one VM with up to 9,005 processes: nothing bounds the time
of a read on a machine with many more, and where the assumption is wrong, two attempts of one task can run at once.
The simulator draws kill times up to 30 s and no longer.

A machine that is frozen or suspended is the same case: the agent counts the suspended time once it wakes (0010) and
kills then, which may be later than the margin. The simulator models this as an overrun after a freeze, accepts it only
there, and checks that no process outlives the wake by more than 30 s.

## Not built

`container` tasks with an image of their own (0011, 0020). Until the `failure-cause` feature is enabled (0012), a
failure the agent reports for an infrastructure reason is charged to the task's own retries, as before that feature
existed.
