# 0002. The Task SDK runs without an Airflow server

Status: describes the earlier design; replaced by 0011, in which the project's own SDK and runner run tasks and the Task
SDK does not. It stood as: proven for Task SDK 1.4.1 / Airflow core 3.4.1, 2026-12-17. The version is provisional: the
production version is not known. It is pinned only in `python/pyproject.toml`.

## Question

Can the unmodified Task SDK run tasks with nothing but a local HTTP server that answers its Execution API?

## Result

Yes. `python/tests/test_task_sdk.py` runs real tasks through the SDK's own `supervise_task` against a small recording
server. The metadata database URL points to a path that cannot exist, so any use of the database would fail.

| Covered | Task |
| --- | --- |
| Start, heartbeat, rendered fields, success | all |
| Connection, Variable, missing Variable | `@task` |
| XCom push, pull, missing key, mapped length, lazy sequence | `@task`, mapped `@task` |
| Provider operator with Jinja templates | `BashOperator` |
| Failure, retry, skip, branch | `@task`, `@task.branch` |
| Reschedule, deferral | `DateTimeSensor`, `TimeDeltaSensor` |
| Triggering another DAG | `TriggerDagRunOperator` |

The exchanges are in `crates/agent/tests/fixtures`. The requests are the SDK's. The responses are ours, and proven only
in the sense that the SDK accepted them and the task behaved correctly.

## What "without Airflow" means

The SDK has `apache-airflow-core` as a hard dependency: the environment holds 130+ packages, including Airflow itself.
No Airflow *process* or *database* is needed, but worker images still carry the Airflow code, and a DAG group's lock
file has to agree with its dependency ranges. Separate images per DAG group still isolate groups from each other.

## Consequences for the agent

- **Answer heartbeats locally.** The SDK kills the task after a few failed heartbeats, so they must not depend on the
  control plane (invariant 8).
- **Send a result only after the process exits.** `TriggerDagRunOperator` writes XComs after it reported `success`.
- A 404, 409 or 410 reply to a heartbeat makes the SDK stop the task. That is how the agent cancels one.
- On macOS the SDK always starts a fresh interpreter instead of forking. Warm mode can only be measured on Linux.
- `supervise_task` and the generated models are not a public, stable API. Every version change needs new recordings.
