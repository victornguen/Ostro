---
title: Facts
description: Every kind of fact the leader can write to the journal, with when it is written, its fields and what folding it changes.
---

# Facts

The leader records each decision as a fact in the [journal](/learn/journal). There are 21 kinds. The leader decides and
writes; every server folds the same facts into the same state.

A fact is one JSON object. Every fact has two fields besides those of its kind.

| Field | Type | Meaning |
| --- | --- | --- |
| `kind` | string | The kind, such as `task_failed`. |
| `at` | integer | The leader's time when it decided, in milliseconds since 1970 UTC. It never goes back: a fact older than the state is refused. |

The kind is stored beside the fact too. A server that meets a kind it does not know stops instead of folding past it.
A fold that does not fit the state is refused as a whole: it changes nothing.

| Kind | About |
| --- | --- |
| [`limit_set`](#limitset), [`feature_enabled`](#featureenabled) | the cluster |
| [`flow_registered`](#flowregistered), [`flow_activated`](#flowactivated), [`flow_deactivated`](#flowdeactivated), [`schedule_paused`](#schedulepaused), [`fired`](#fired) | flows and schedules |
| [`run_created`](#runcreated), [`run_started`](#runstarted), [`run_cancelling`](#runcancelling), [`run_finished`](#runfinished) | runs |
| [`task_ready`](#taskready), [`task_assigned`](#taskassigned), [`assignment_abandoned`](#assignmentabandoned), [`task_running`](#taskrunning), [`task_succeeded`](#tasksucceeded), [`task_failed`](#taskfailed), [`attempt_suspected`](#attemptsuspected), [`task_skipped`](#taskskipped), [`task_cancelling`](#taskcancelling), [`task_cancelled`](#taskcancelled) | tasks and attempts |

A run is `queued`, `running` or `cancelling` until it finishes. A task of a run is `pending`, `ready`, `assigned`,
`running`, `retry_wait`, `cancelling`, or ended: `succeeded`, `failed`, `not_taken`, `upstream_failed` or `cancelled`.
In a fact, `run` is the run's id, whose upper 32 bits are the epoch of the leader that made it, and `task` is the task's
position in the compiled flow, from 0.

Some facts and fields are written only after a [feature](#featureenabled) is enabled, so that a server that cannot read
them never meets them.

## LimitSet

Kind `limit_set`. Written when a [limit](/learn/limits) is created, or its capacity changes. Setting the capacity it
has writes nothing.

| Field | Type |
| --- | --- |
| `name` | string |
| `capacity` | integer |

Fold: a new limit is created with nothing held, and the capacity is set.

```json
{"kind":"limit_set","at":1767225600000,"name":"x","capacity":1}
```

## FlowRegistered

Kind `flow_registered`. Written when a version of a flow is published that the cluster has not seen.

| Field | Type |
| --- | --- |
| `flow` | object: the compiled flow |

The compiled flow is what `compile` writes to `<flow id>.json`: `format` (2), `id`, `namespace`, `version`, `image`,
`pool`, `params`, `schedule`, `catch_up`, `max_active_runs`, `max_active_tasks` and `tasks`. A task has `id`, `kind`,
`entrypoint`, `code_hash`, `inputs`, `after`, `rule`, `outputs`, `retry`, `timeout_ms`, `lease_ms`, `limits`,
`resources` and `mode`, and `secrets`, a list of names, if it declares any.

Fold: the flow is created if it is new, inactive, and the version is kept.

::: details The compiled form of a small flow
```python
from ostro import flow, task


@task
def greet(name: str) -> None:
    print(f"hello {name}")


@flow(namespace="examples", max_active_runs=1)
def hello(name: str = "world") -> None:
    greet(name)
```

```json
{
  "catch_up": "none",
  "format": 2,
  "id": "hello",
  "image": "local",
  "max_active_runs": 1,
  "max_active_tasks": 16,
  "namespace": "examples",
  "params": {"name": {"default": "world", "type": {"kind": "str"}}},
  "pool": "default",
  "schedule": null,
  "tasks": [
    {
      "after": [],
      "code_hash": "57206083396a3fa5f422344cdca79cf6a8c1af5e3ae9701b50c2152a015aaeb9",
      "entrypoint": "hello:greet",
      "id": "greet",
      "inputs": [{"from": {"param": "name"}, "name": "name"}],
      "kind": "python",
      "lease_ms": 300000,
      "limits": [],
      "mode": "warm",
      "outputs": [],
      "resources": {},
      "retry": {"backoff": 1.0, "delay_ms": 60000, "max_attempts": 1, "max_delay_ms": 3600000},
      "rule": "all_success",
      "timeout_ms": null
    }
  ],
  "version": "dc9aa231ce9dc049735e7d8cce2a85affd5449ec7405afe88ac7c0cb72477d31"
}
```
:::

## FlowActivated

Kind `flow_activated`. Written when a published version is not the current one of an active flow.

| Field | Type |
| --- | --- |
| `flow` | string: the flow's id |
| `version` | string |

Fold: the version becomes current and the flow active. If the flow was inactive or the schedule differs, the schedule
starts counting from this moment: no runs are made for the time before.

```json
{"kind":"flow_activated","at":1767225600000,"flow":"f","version":"f1"}
```

## FlowDeactivated

Kind `flow_deactivated`. Written when you deactivate an active flow.

| Field | Type |
| --- | --- |
| `flow` | string |

Fold: the flow is inactive. Its schedule makes no more runs and new triggers are refused. Runs that exist go on.

```json
{"kind":"flow_deactivated","at":1767229200000,"flow":"s"}
```

## Fired

Kind `fired`. Written when the leader has handled a due time of a flow's schedule, whether or not it made a run. It
says that every due time up to `due` has been handled. See [Schedules](/learn/schedules).

| Field | Type |
| --- | --- |
| `flow` | string |
| `due` | integer: a time in milliseconds |

Fold: the flow's place in its schedule moves to `due`, which must be later than before.

```json
{"kind":"fired","at":1767229200000,"flow":"s","due":1767229200000}
```

## RunCreated

Kind `run_created`. Written when you trigger a run with a new key, or a schedule is due.

| Field | Type |
| --- | --- |
| `run` | integer |
| `flow`, `version` | string: the version that is current now, which the run keeps |
| `key` | string: yours, or for a scheduled run the due time in RFC 3339 |
| `partition` | string or `null`: the due time of a scheduled run, or the one a [local run](/reference/cli#run) is given |
| `generation` | integer: always `1` |
| `params` | object: the parameters, with the flow's defaults filled in |
| `trigger` | `"schedule"` or `"manual"` |

Fold: a queued run with that key. No two runs of one flow have one key.

```json
{"kind":"run_created","at":1767225600000,"run":4294967297,"flow":"f","version":"f1","key":"one","partition":null,"generation":1,"params":{"a":0.30000000000000004,"m":"é\n","z":1},"trigger":"manual"}
```

## RunStarted

Kind `run_started`. Written for the oldest queued run of a flow when fewer than `max_active_runs` of its runs are
running or cancelling.

| Field | Type |
| --- | --- |
| `run` | integer |

Fold: the run is running and each of its tasks is `pending`.

```json
{"kind":"run_started","at":1767225600000,"run":4294967297}
```

## TaskReady

Kind `task_ready`. Written when a task may be given to an agent: a task with no upstream task, when its run starts; any
other, when its [rule](/reference/sdk#task) is met; and again when the wait before a retry is over.

| Field | Type |
| --- | --- |
| `run`, `task` | integer |

Fold: the task is `ready`, and waits its turn from this moment.

```json
{"kind":"task_ready","at":1767225600000,"run":4294967297,"task":0}
```

## TaskAssigned

Kind `task_assigned`. Written when the leader gives a ready task to an agent of the flow's pool: the longest waiting task
first, to the least loaded agent with room. A task that would exceed `max_active_tasks` or a [limit](/learn/limits)
waits, and packed code goes only to an agent that [takes it](/reference/settings#ostro-code).

| Field | Type |
| --- | --- |
| `token` | object: `run`, `task`, `attempt` and `nonce`, integers |
| `agent` | string: the agent's name |

The token is what every later message about this attempt must carry. The message to the agent is sent after the fact is
committed.

Fold: the task is `assigned`, takes its place on the agent and its weight of each limit. `attempt` must be one more than
the last.

```json
{"kind":"task_assigned","at":1767225600000,"token":{"run":4294967297,"task":0,"attempt":1,"nonce":10451216379200822465},"agent":"w"}
```

## AssignmentAbandoned

Kind `assignment_abandoned`. Written when an assignment that did not start is given up: the agent did not accept it
within 10 seconds, asked about it when its acceptance had not arrived, no longer has a feature the task needs, or is
confirmed gone.

| Field | Type |
| --- | --- |
| `run`, `task` | integer |

Fold: the task is `ready` again, at the back of the queue. No failure is counted.

```json
{"kind":"assignment_abandoned","at":1767225600000,"run":4294967297,"task":0}
```

## TaskRunning

Kind `task_running`. Written when the agent says it has prepared its assigned attempt. The word to start is sent after
the fact is committed.

| Field | Type |
| --- | --- |
| `run`, `task` | integer |

Fold: the task is `running`.

```json
{"kind":"task_running","at":1767225600000,"run":4294967297,"task":0}
```

## TaskSucceeded

Kind `task_succeeded`. Written when the leader accepts an attempt's success with the declared outputs: from a running
attempt, or a late one from a [suspected](#attemptsuspected) attempt whose task waits for a retry or is ready again.

| Field | Type |
| --- | --- |
| `token` | object: the attempt |
| `outputs` | list of `{"name", "value"}`. A value is `{"inline": ...}` or `{"ref": {"uri", "version_id", "checksum", "size", "schema"}}`. |

Fold: the task is `succeeded`, keeps the outputs and gives up its place.

```json
{"kind":"task_succeeded","at":1767225961000,"token":{"run":4294967297,"task":0,"attempt":5,"nonce":8195237237126968761},"outputs":[{"name":"return","value":{"ref":{"uri":"s3://bucket/n/f/a/return","version_id":"v1","checksum":"sha256:00","size":2,"schema":{"type":"integer"}}}}]}
```

## TaskFailed

Kind `task_failed`. Written when a running attempt is known to have failed: its result says so, its outputs are not the
declared ones or are too large, or its agent is confirmed gone.

| Field | Type |
| --- | --- |
| `run`, `task` | integer |
| `cause` | `"user"`, the task's own failure, or `"infra"`, the worker's. An agent's report counts as `infra` only once `failure-cause` is enabled. |
| `retry_at` | integer or `null`: when to try again. `null`: the task is not tried again. |
| `reason` | string, optional: text for people. Written only once `failure-cause` is enabled. |

A `user` failure spends one of the task's `max_attempts`. An `infra` failure spends one of three attempts that the
platform has of its own.

Fold: the failure is counted by its cause. The task is in `retry_wait` if there is a `retry_at`, else `failed`.

```json
{"kind":"task_failed","at":1767225600000,"run":4294967297,"task":0,"cause":"user","retry_at":1767225601000}
```

## AttemptSuspected

Kind `attempt_suspected`. Written when a running attempt's lease and a margin of 60 seconds have passed without a
renewal. The leader does not know whether it failed. The agent ends an attempt whose lease has run out, so it is
normally gone by then, [with known gaps](/internals/guarantees). See [Leader and standbys](/learn/leader-and-standbys).

| Field | Type |
| --- | --- |
| `run`, `task` | integer |
| `retry_at` | integer or `null` |

Fold: it counts as one of the platform's three attempts. The task is in `retry_wait` or `failed`. If a retry is left,
the attempt's success is still accepted until another attempt is assigned. If none is left, the task is `failed` and a
late success is dropped.

```json
{"kind":"attempt_suspected","at":1767225961000,"run":4294967297,"task":0,"retry_at":1767225961000}
```

## TaskSkipped

Kind `task_skipped`. Written when a pending task's [rule](/reference/sdk#task) can no longer be met.

| Field | Type |
| --- | --- |
| `run`, `task` | integer |
| `reason` | `"upstream_failed"` or `"not_taken"` |

Fold: the task ends as `upstream_failed` or `not_taken`.

```json
{"kind":"task_skipped","at":1767225961000,"run":4294967297,"task":2,"reason":"not_taken"}
```

## TaskCancelling

Kind `task_cancelling`. Written, when a run is cancelled, for each task an agent holds. The agent is told to stop it.

| Field | Type |
| --- | --- |
| `run`, `task` | integer |

Fold: the task is `cancelling`, and still holds its place and its limits.

```json
{"kind":"task_cancelling","at":1767225961000,"run":4294967298,"task":0}
```

## TaskCancelled

Kind `task_cancelled`. Written for a task of a cancelled run: at once if no agent holds it, else when its agent answers,
when its deadline passes, or when the agent is confirmed gone.

| Field | Type |
| --- | --- |
| `run`, `task` | integer |

Fold: the task is `cancelled` and holds nothing.

```json
{"kind":"task_cancelled","at":1767225961000,"run":4294967298,"task":1}
```

## RunCancelling

Kind `run_cancelling`. Written when you cancel a queued or running run.

| Field | Type |
| --- | --- |
| `run` | integer |

Fold: the run is `cancelling`. A queued run never starts.

```json
{"kind":"run_cancelling","at":1767225961000,"run":4294967298}
```

## RunFinished

Kind `run_finished`. Written when a run has no task left to end.

| Field | Type |
| --- | --- |
| `run` | integer |
| `end` | `"cancelled"` if the run was cancelled; else `"failed"` if a task ended as `failed` or `upstream_failed`; else `"succeeded"` |

Fold: the run leaves the state. Its key is kept for at least an hour, so that a repeated trigger finds it; after that the
journal's database still knows it.

```json
{"kind":"run_finished","at":1767225961000,"run":4294967297,"end":"failed"}
```

## FeatureEnabled

Kind `feature_enabled`. Written when you [enable a feature](/reference/cli#enable-feature) that is not yet enabled.

| Field | Type |
| --- | --- |
| `feature` | `"failure-cause"`, `"attempt-times"`, `"schedule-pause"` or `"secrets"` |

| Feature | What it allows |
| --- | --- |
| `failure-cause` | An agent's failure can be the platform's, and `task_failed` carries a `reason`. |
| `attempt-times` | The state keeps when each latest attempt was assigned, started and ended, and when a run's cancellation began. |
| `schedule-pause` | The fact `schedule_paused`. |
| `secrets` | A task of a registered flow may have `secrets`. |

Fold: the feature is on. It is never turned off.

```json
{"kind":"feature_enabled","at":1767225600000,"feature":"failure-cause"}
```

## SchedulePaused

Kind `schedule_paused`. Written when you pause or resume a flow's schedule and that changes something. Needs the feature
`schedule-pause`.

| Field | Type |
| --- | --- |
| `flow` | string |
| `paused` | boolean |

Fold: the schedule makes no runs while `paused`. On resume it counts from this moment: nothing is made up for.

```json
{"kind":"schedule_paused","at":1767225600000,"flow":"s","paused":true}
```
