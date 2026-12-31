# 0012. New journal content behind a feature, and a failure's cause

Status: accepted, 2026-12-19. One point marked provisional below is not yet confirmed by the owner.

## Decision

**New content is written in two steps.** A binary first learns to read it; an operator enables it, once every node
runs such a binary, with `EnableFeature` (`ostro-server enable-feature NAME`). That records one `FeatureEnabled
{ at, feature }` fact, and from then on the leader writes the new content. Until then a node writes facts and
snapshots of the same kinds and fields, in the same form, as the binaries before the feature: for a fixed script,
`crates/core/tests/golden.rs` compares the bytes with files written before the feature existed, and its second pair
(`feature-*`) pins the new form. Which facts a decision records may still change without a feature: a later binary
may refuse what an earlier one accepted (0013), and every node reads and folds both journals alike. A roll-back is
safe until the feature is enabled, and not after. Changes of the schema do not end it earlier: they only add, and what
an older binary cannot live with waits for a feature too (0024).

- Provisional: `fact::Feature` is an enum of the features this binary knows. A name it does not know is refused where
  it is read: in
  `EnableFeature` (`INVALID_ARGUMENT`), in a fact (`fact::decode`, like an unknown kind) and in a snapshot. The node
  then stops and never leads (`a_standby_that_meets_an_unknown_feature_stops_and_never_leads`,
  `a_node_that_meets_a_snapshot_with_an_unknown_feature_stops_and_never_leads`). So `fold` is never handed an unknown
  name; it refuses a feature enabled twice. If reversed: a name as text, checked by `decide`, `fold` and snapshot
  loading each.
- The state's features, and any other new state, are left out of a snapshot while empty. A binary that knows no
  feature refuses a snapshot with a field it does not know, so it stops at a newer snapshot too.
- A feature cannot be disabled. Enabling one twice records one fact.
- Enabled while nodes of the version before still run, it stops those nodes: the cluster has no failover until they
  are upgraded.
- Upcasters for old facts are not built: no fact has changed its form.

**The first feature, `failure-cause`.** A failure an agent reports carries `infra` and `reason`.

- `infra` is set by the agent only: when it failed the attempt for a reason that is not the task's (it restarted
  under the attempt, it could not prepare the attempt or record its start in time, it had no random id for it). A
  task's own failure, its timeout once its start is recorded, a task that cannot run as declared, and a task process
  that ends without an answer are the task's, whether or not the runner host is connected: otherwise user code could
  choose its budget by exiting, and a task can end its own runner host first.
- Code of the flow runs while an attempt is prepared, before `Start`: the runner host imports the flow's modules,
  the attempt's process resolves its entrypoint and evaluates its annotations, and at-fork hooks run. The task's
  function does not run before `Start`. So an attempt whose own process ends before `Start`, or whose identified
  process is not ready within the preparing deadline, is not dropped: it is accepted (if it was not yet) and fails on
  `Start` as the task's own failure, with retry, as an entrypoint that cannot be loaded does. The failure is
  reported only once the identified process and all it started are gone, so a refusal that comes before the process
  is identified waits, unaccepted, for the lookup. If the lookup finds no such process, fails, or has not answered by
  the deadline, the attempt is accepted without it and fails on `Start` all the same. An attempt with no process
  identified by the deadline and no refusal waiting (none forked, its lookup failed or is pending, the host said
  nothing) is dropped and assigned again at no cost, as before: the agent can neither end nor confirm a process it
  has not identified, and its own failure to find one is not the task's doing. A process the agent never identified
  is neither ended nor tracked (0010).
- During preparation only what happens where no process of the attempt was identified by the preparing deadline, or
  where the agent itself failed, is the platform's: no runner host forked it, no random id. An attempt with no process
  identified by then, and no refusal, is dropped at no cost: it fails against neither budget. A process that ends,
  or whose connection closes, before it is identified is the task's (above). The spool that cannot record an attempt
  fails it after `Start`, also as the platform's.
- A spool that is slow is charged like one that fails (changed on 2026-12-31; it was the task's). The timeout counts
  from `Start`, and the task's code starts once the attempt is recorded, so with a slow disk the timeout can run out
  before any of that code ran. That is the platform's failure, with the reason "its record was not written before it ran
  out of time" (`a_task_that_ran_out_of_time_before_its_record_was_written_is_the_platforms_failure`). It still counts
  from `Start`, and not from the record, so that an attempt behind a disk that hangs is ended and reported by its
  timeout. Once the record is written the timeout is the task's, however much of it the write took. A slow write does
  not make the agent refuse work, as a failed one does, and the retry comes at once: a disk that stays slow can spend
  all of the platform's budget of a task with a short timeout.
- The agent's preparing deadline (`OSTRO_ACCEPT_MS`, 8 s from the assignment's arrival) ends before the core's
  accept deadline (10 s from its decision to assign, which comes before the commit), so by default an attempt that
  hangs while prepared spends the task's retry. The gap reopens only when the deadline is configured at or above the
  core's, or when the commit, the assignment and `Accepted` together take longer than the difference: the core then
  gives the attempt up first and assigns it again at no cost. The wait for `Start` after `Accepted` is a separate
  setting (`OSTRO_START_MS`, 10 s): a `Start` implies a committed `Running`, so it is not tied to the preparing
  deadline.
- A flow module whose import ends or hangs the runner host gets every attempt of that agent that waits to be forked
  dropped and assigned again at no cost, without bound, while the host is down: isolation between flows on one agent
  is not built.
- Nothing a task process sends can set `infra`; what a task does can. A task runs as the agent's user, so it can end
  its agent or change its spool, and the restarted agent then reports the platform's failure for it. It can also
  stop its agent (`SIGSTOP`): the core then suspects its attempts and spends the platform's budget, whether or not
  the feature is enabled. The lever is bounded by the platform's budget, and it is closed only by running tasks as
  another user or in a container, which is not built.
- An infrastructure failure of a running attempt is recorded as `TaskFailed { cause: infra }`, the fact an attempt
  lost with its agent already writes, so `fold` did not change for it and no kind was added for it. It spends the
  platform's budget, never the task's retries, and `retry` is ignored for it. The budget is `INFRA_ATTEMPTS` = 3
  platform failures per task, shared with attempts lost with their agent and suspected ones: the task runs again
  after the first two and fails at the third, so the platform adds at most two runs to the task's own. A late one for
  a suspected attempt changes nothing.
- It is retried at once, like an attempt lost with its agent, and may be assigned to the same agent again.
- Once the feature is enabled, a task that declared one attempt is run again after a platform failure, up to the
  platform's budget, whatever `retry` and its own attempts say. A task that finished its side effects before its
  agent died repeats them. Before, such a failure spent the task's own retries.
- `reason` is text for people: the task's exception type and message, or the agent's own words. The server keeps at
  most 1,000 bytes, cut between characters; `TaskFailed` carries it (`reason`, left out when empty). The state keeps
  the latest of each task while its run is in the state, and `GetRun` shows it then; once the run ends, only the
  journal has it. A task's reason stays in its run's status after a later attempt of it succeeds. Nothing in the core
  reads it, and no server logs a reason an agent sent.
- Before the feature, every failure an agent reports is the task's own and has no reason, as before.

**The second feature, `attempt-times`.** From the fact that enables it on, the state keeps when each task's latest
attempt was assigned, started and ended, and when its run's cancellation began, so that a page can show since when.
The facts do not change, since they always carried these times; only the state and its snapshots do. `fold` writes the
times, and nothing in the core reads them.

| Fact | Change |
| --- | --- |
| `TaskAssigned { at }` | the task's `assigned_at` is `at`; `started_at` and `ended_at` are cleared |
| `AssignmentAbandoned` | `assigned_at` is cleared |
| `TaskRunning { at }` | `started_at` is `at` |
| `TaskSucceeded`, `TaskFailed`, `AttemptSuspected`, `TaskSkipped`, `TaskCancelled` `{ at }` | `ended_at` is `at` |
| `RunCancelling { at }` | the run's `cancel_at` is `at` |

- Each is left out of a snapshot while there is none, so until the feature is enabled a snapshot keeps its bytes. The
  third golden pair (`times-*`) pins the form with it.
- Not kept: the times of earlier attempts, which only the journal has, and whatever happened before the feature was
  enabled. An attempt that was running then has an end and no start, one that was assigned then and started after has
  a start time and no assignment time, and the missing times are not guessed.
- `ended_at` is the latest end: a suspected attempt that succeeds after all ended with its success, and a task that is
  cancelled while it waits for a retry ended with the cancellation. A task that is skipped, or cancelled before any
  attempt, has only an end.
- The times go with the run when it ends, as the rest of its state does.

## Not built

The simulator does not run nodes of two versions, so a standby that does not know a feature is not one of its faults;
the server tests cover it. The upgrade test between two builds is not part of this record.
