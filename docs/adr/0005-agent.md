# 0005. The agent answers the Execution API and forks for every task

Status: describes the earlier design; replaced by 0010 (the agent), 0009 (leases) and 0011 (the runner). It stood as:
accepted, 2026-12-17.

## Decision

**One Python host per agent** (`crates/agent/python/launch.py`). It imports the SDK, the DAG parser and the modules named in
`OSTRO_PRELOAD` once. For every attempt it forks a process that calls the SDK's `supervise_task`, which forks the task. The
SDK itself is not changed.

- The host has a single thread. If a preloaded module starts threads, a fork could copy a lock that nobody will ever
  release, so every attempt then gets a fresh interpreter, and the host says so. A task can also ask for one with
  `mode: process`.
- macOS libraries do not survive a fork. There every attempt gets a fresh interpreter.
- The DAG file is parsed again for every task. Only its imports are shared.
- Code next to the DAG files can be imported, also by a trigger. The folder is at the end of the import path, where
  Airflow puts it, and not in `PYTHONPATH`: a file there named like a module of the standard library or of an installed
  package is never imported in its place. In `PYTHONPATH` such a file stopped the host and with it every task.
- The agent and the host talk over the host's stdin and stdout, one JSON line each way. Every order has a number and
  its answer repeats it, so a late answer to one order is never taken for the answer to another. Nothing else may
  appear on that stdout: the host keeps it for itself and gives its tasks stderr. `launch.py` describes the protocol.

**The agent is the Execution API server** (`facade.rs`), on localhost, with a random token for every attempt.

- It answers heartbeats itself. Refusing one is how a task is stopped. The control plane can be away for 10 minutes and
  the task does not notice: calls that need the core wait until it is back.
- XComs and the final state stay in the agent until the attempt's processes are gone, because the SDK goes on writing XComs
  after it has reported success. They are committed together or not at all.
- Connections and variables come from the environment or the secrets backend of the worker. The SDK asks those first, so
  the facade only says "not found". The core never sees a secret.
- Questions about other runs (`ExternalTaskSensor`, the previous successful run in templates) go to the journal through one
  RPC, `FindRuns`, and the facade puts the answer in Airflow's terms. They never reach the active core's memory.
- A call that is not supported fails the task and says why.
- A call to the core is repeated only if the answer says that nothing happened: an explicit list of gRPC codes, and
  the mark that a standby puts on its refusal (`ostro_proto::standby`). The wording of a message decides nothing.

**Nothing outlives its agent** (invariant 9). Every process of every attempt holds a file lock. A new agent in the same
directory waits until the lock is free before it reports anything about the attempts of its predecessor.

- When the agent dies, the host's stdin ends. It stops all processes first, so none can start another, and kills them.
- If the host dies in the same moment, the SDK's supervisors get no answers to their heartbeats and stop their tasks.
  With the SDK's defaults that takes up to 100 s. A new agent waits 150 s for the lock and exits if it is still held.
- A daemon that a task starts with a plain `fork` holds the lock too. The agent then refuses to start.
- A kill only hits a process that was born while the attempt ran: a process id can be given to another process.

**Known gap in invariant 9.** A process that a task starts in a session of its own (`subprocess` with
`start_new_session`, a real daemon) does not hold the lock and is not in the group that the SDK kills. If the agent and
its host die together, the attempt is reported gone while that process lives. `crates/server/tests/orphans.rs` shows
it; the test is switched off until the owner has chosen a remedy. On Linux a cgroup for every attempt would close it.

**Stopping.** The SDK sends SIGTERM, which only operators with `on_kill` react to, and SIGKILL 60 s later. After 75 s the
host kills the whole tree. With the 5 s between two checks of the deadline this stays inside the margin of 120 s.

**Deferred tasks** wait in the same attempt: a task of our own (`ostro_wait.py`) runs the trigger under the SDK, then the
original task goes on with the event.

## Consequences

- A deferred task keeps its slot and a process while it waits, and an agent that restarts starts the task from the
  beginning. Three such losses fail it. One shared process for all triggers is the next step if many tasks defer.
- If a trigger ends a task with success, the task's `on_success_callback` does not run.
- The SDK does not always notice at once that a task has ended. It does at its next heartbeat, so the agent sets the
  interval to 1 s. The shortest that the SDK accepts still delays 2 to 7 % of the tasks' results by up to 1 s.
- Logs stay on the worker's disk, one file for each attempt, and nothing removes them.
- The agent runs the DAG files it has. It does not check that they are the version the run was created with.

## Not supported yet, so the task fails with a message

`Variable.set`, XComs over 64 KiB or of earlier runs (`include_prior_dates`), `reset_dag_run` for an existing run, runs
triggered for later, `ExternalTaskSensor` for a task group, reading assets and their events, human-in-the-loop, task and
asset state stores.

Asset events that a task produces are dropped with a warning in the agent's log. The compiler refuses such tasks unless the
owner accepts that (`--allow asset-events`).
