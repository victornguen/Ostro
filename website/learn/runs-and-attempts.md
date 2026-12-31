---
title: Runs and attempts
description: Runs and their keys, the states of tasks, retries, whose failure a failure is, cancelling, and running again.
---

# Runs and attempts

A flow is a plan. Each time it is carried out, something has to say which steps are done, which failed, and whether a step may be tried again. It also has to make sure that the same work is not started twice. That is what runs, keys and attempts are for.

## A run

A run is one execution of one version of a flow. It is created by a trigger or by the flow's schedule. It records the version, a key, the parameters with their defaults filled in, and a partition if it has one.

A run is queued, then running, and `cancelling` while it is being [cancelled](#cancelling). A flow has at most `max_active_runs` running at once, and queued runs start oldest first. A run ends as `succeeded`, `failed` or `cancelled`.

## Run keys

Every run has a key, and a flow has at most one run for each key. A trigger names its key:

```sh
ostro-server trigger FLOW KEY [PARAMS_JSON]
```

A second trigger with the same key starts nothing. It returns the run that has the key, whatever parameters it carries. So a client that got no answer can trigger again.

The key of a scheduled run is the time it was due, such as `2026-12-17T06:00:00Z`. A trigger with a key in that form is refused. So the schedule and a client can never compete for one key.

A scheduled run is never created twice: its key is stored with it, and a second run with that key is refused. [Schedules](/learn/schedules) has the rest. Keys are never deleted.

## The states of a task

<TaskStates />

| State | Meaning |
| --- | --- |
| `pending` | It waits for the tasks before it. |
| `ready` | It may run. It waits for a worker, and for [limits](/learn/limits). |
| `assigned` | An agent was given it and has not started it. |
| `running` | An attempt runs. |
| `retry_wait` | An attempt failed and the next one is due later. |
| `succeeded` | Done. |
| `failed` | It failed and is not tried again. |
| `upstream_failed`, `not_taken` | Skipped, without an attempt. |
| `cancelling`, `cancelled` | The run was cancelled. |

## Attempts

An attempt is one try at a task. It starts in [three steps](/how-it-works#the-life-of-one-run). The number of an attempt counts assignments, also those that were taken back because the agent did not accept in time.

`ostro.context()` gives a running task its attempt number and its idempotency key. The key is the same for every attempt of the task in this run. Use it to make an outside write safe to repeat.

At most one result is accepted for a task. A repeated report of the accepted result changes nothing. A report from an older attempt changes nothing either.

One case is less obvious. A leader that hears nothing from an attempt past its lease and a margin of 60 seconds marks it as suspected. If that attempt still reports success before a new one is assigned, the success is accepted, because the work was done. The exception is a task that has already failed.

## Retries

By default a task has one attempt. `Retry` changes that.

```python
@task(retry=Retry(max_attempts=4, delay=timedelta(seconds=10), backoff=2))
def load(n: int) -> int:
    return n
```

| Field | Default | Meaning |
| --- | --- | --- |
| `max_attempts` | 1 | How many failures of the task's own code end it. The first attempt counts. |
| `delay` | 1 minute | The wait before the second attempt. |
| `backoff` | 1.0 | Each later wait is the one before times this. |
| `max_delay` | 1 hour | No wait is longer. |

The task above waits 10, 20 and 40 seconds.

`timeout` ends an attempt that runs too long. That counts as a failure of the task, and is retried like one. One case is the platform's, once `failure-cause` is enabled: the time ran out before the agent had recorded the attempt's start, so none of the task's code ran.

Most failures of a task are retried this way. That includes everything a [command task](/guides/command-tasks) gets wrong in its outputs, such as an output that it did not declare. A few are not retried:

- an input or a return value of a Python task that does not fit its declared type, because another attempt would get the same;
- a return value of a Python task that is too large to travel inline, for the same reason;
- a command task whose program the worker does not list.

## Whose failure

[How it works](/how-it-works#when-a-task-fails) has the table of what each failure costs. A task has two budgets. Its own, `max_attempts`, is spent by failures of its code. The platform's is three attempts for each task, spent by lost workers and by agents that could not do their part. After a failure of the platform the task runs again at once, and its retries are untouched.

A worker is lost when an attempt on it stays silent past its lease and the margin, or when the worker is confirmed dead. The leader decides that itself, and charges the platform whether or not any feature is enabled.

An agent can also report a failure as the platform's: it restarted under the attempt, or it could not prepare the attempt or record its start. Such a report is charged to the platform only once the feature `failure-cause` is [enabled](/learn/leader-and-standbys#features-and-roll-back). Until then it is charged to the task's own attempts, and the journal keeps no reason for any failure. So with the feature off, an agent that restarts and reports its attempt as failed costs the task one of its own attempts, and a task with one attempt fails for good.

::: warning A task with one attempt may still run again
A task with a single attempt runs again after a lost worker, because that failure is the platform's. If it had already made its side effects, it makes them again. The idempotency key is the way to notice.
:::

## After a task fails

Each task has a rule that says when it runs, given the tasks before it.

| `rule` | The task runs | Otherwise |
| --- | --- | --- |
| `all_success` | when every task before it succeeded | skipped: `upstream_failed` as soon as one fails or was itself `upstream_failed`, `not_taken` if one was `not_taken` |
| `all_done` | when every task before it has ended, however | it waits |
| `any_failed` | when all have ended and at least one `failed` or was skipped as `upstream_failed` | skipped as `not_taken` |

```python
@task(rule="all_done")
def tidy() -> None:
    print("tidy")


@task(rule="any_failed")
def alert(rows: int | None) -> None:
    print("load failed", rows)


@flow(namespace="shop")
def nightly(n: int = 1) -> None:
    rows = load(n)
    alert(rows)
    after(tidy(), rows)
```

`alert` takes the output of `load`. When `load` failed there is none, and `alert` gets `None`. That is why its type says `int | None`. A task whose type does not allow it would fail. Use `after()` when a task only needs the order.

A run fails if any of its tasks failed or was skipped as `upstream_failed`. A clean-up task that succeeds afterwards does not change that. Otherwise the run succeeds, also with tasks that were `not_taken`.

## Cancelling

```sh
ostro-server cancel RUN
```

A queued run that is cancelled never starts. Tasks that wait are cancelled at once. A task that has an attempt goes to `cancelling`, and its agent is told to end it. Whatever that attempt then reports, success included, the task is `cancelled`. The run ends as `cancelled` when no task is left open. What the task already did outside stays done.

## Running again

A run that has ended does not change, and no call runs one of its tasks again. To do the work again, you trigger a new run with a new key.

The [console](/guides/console) has a button for it, `Run again`. It opens the trigger form with the old run's parameters and a fresh key. The new run uses the flow's current version. It is a manual run: it has no partition, and it does not replace a scheduled one.

## Next

[The journal](/learn/journal): where all of this is written down.
