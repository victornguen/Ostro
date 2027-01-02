# 0011. A native SDK and a runner instead of the Airflow Task SDK

Status: accepted, 2026-12-19; amended by 0026, for workers that may run published code. Two points marked provisional
below are not yet confirmed by the owner.

## Decision

Flows are written with the `ostro` Python package, compiled to a flow description, and run by a runner that belongs to
this project. The real Airflow Task SDK no longer runs tasks.

**This reverses the earlier decision** (0002, 0005, and decision 6 in `AGENTS.md`, which still lists it) that the real
Task SDK runs the tasks while the agent plays its Execution API server. Why:

- The Task SDK needs `apache-airflow-core` and over 130 packages, so every worker image carries Airflow (0002).
- Its supervisor and generated models are not a stable public API: every version change needed new recordings, and the
  agent needed a large facade (with replay and asking code) to answer the Execution API.
- XCom values are untyped, so a wrong value shows up in the consumer at run time. The native SDK declares the type of
  every value and checks every edge when the flow is compiled.

Airflow compatibility, if it comes, is a later layer on top of this core, not part of it. `python/analyzer`,
`python/compiler` and `python/oracle` are still in the tree; nothing in the new path uses the compiler or the oracle.

2027-01-02: `python/compiler` and all of `python/oracle` but `cron.py` were removed; `python/analyzer` stayed. The same
day `python/oracle/connections.py` came, for how a connection is read (0037).

## Authoring and compiling

- `ostro` uses only the standard library. `@task` functions and an `@flow` body build a graph: calling a task inside the
  flow body adds a node and returns a handle, and passing a handle binds that output to the parameter, which makes the
  dependency. A task called outside a flow body is a plain function, so task code is unit-testable.
- `python -m ostro compile MODULE --image DIGEST --pool NAME --out DIR` imports the module on the author's machine and
  writes `DIR/<flow id>.json` and `DIR/limits.json`. It reports every problem it finds, not the first. The same input
  gives the same bytes: `version` is the SHA-256 of the canonical flow, and `code_hash` that of each function's source.
  The text itself is written beside the flow, in `DIR/source/`, and published with it (0018).
- **The server checks the flow without importing user code.** `PutFlow` takes the JSON, and `Flow::new` checks the
  format, unique task ids, that every binding and `after` names a task and a declared output, that there is no cycle,
  the bounds (including 4,000 tasks), and the schedule. Nothing of the author's runs in a control-plane process
  (invariant 1).
- **Values.** A task has at most one output, named `return`. Values are JSON typed by descriptors: scalars, `list`,
  `optional`, `enum`, `record` (`Schema` or a dataclass) and `table`. A reader accepts a writer that has every field it
  names (extra writer fields are fine; enum values may shrink; `int` may feed `float`). An enum value belongs to the
  type by value and by JSON kind, as the runner's reader decides it: `true` is not 1 and 1 is not 1.0 (inside a list
  or an object that is an enum's value they compare as Python does, so `[true]` is `[1]`). An enum value
  that JSON cannot return as it was (a set, an object, `nan`, `inf`, a tuple) is a compile problem. A value up to 4,096
  bytes of JSON travels inline in the journal. Mappings are described only as JSON, so their value types are not
  compared across an edge.
- The compiler refuses `bytes` where a value is passed inline (a parameter or an output of type `bytes`, or one that
  holds `bytes` anywhere inside, except in a `dict`), `async def` and generator tasks, and a task that is not defined
  at the top level of an importable module. `bytes` in `Ref[...]` is not refused by the compiler.
- `container(command=[…])`, with `image` or without, compiles to a task of kind `container` (0020).
- **A flow parameter's default is applied by the leader when it creates the run**, by trigger or by schedule: every
  declared parameter that the run was not given gets its default, and `RunCreated` records the result, so a task gets
  the same value whoever reads the flow later. A value that was given is kept, `null` included, and a default may be
  `null`. A trigger that names no value for a parameter without a default is refused (`INVALID_ARGUMENT`, naming up to
  ten of them) before anything is recorded; a repeated trigger of a key that has a run still answers with it.
  - The check is no more than that. A value's type is checked only by the runner, when a task takes it, so `null`
    for a parameter without a default creates the run. A name the flow does not declare passes through, so a
    misspelt name of a parameter with a default runs with the default.
  - A scheduled run cannot be refused. The compiler refuses a scheduled flow that has a parameter without a default;
    a flow made otherwise gets its runs, and a task that reads the parameter gets `null`, which fails it unless its
    type takes `null`.
  - Until this was built the default was written to the flow and read by nobody: a task got `null` for a parameter
    the run was not given, by schedule too, which failed it or, where its type takes `null`, ran it with `None` in
    place of the default. Runs created before stay as they were recorded.
  - The leader reads `{name: {"type": {...}, "default": value}}` from the flow's `params` (`Ir::declared`). An entry
    that is not an object whose `type` is an object declares nothing. The core calls no form an error: it took any
    `params` before, and it checks a flow again whenever it folds one from the journal.
  - Sizes. `PutFlow` refuses defaults of more than 64 KiB together, counted as the JSON a run given no parameter would
    hold, the size a trigger's params may have: every run gets a copy, and every assignment carries the run's params and one
    more copy for each input bound to a parameter. A version already in a journal may hold more: it keeps running,
    but it cannot be put again, so it cannot be made current again once another version is. A late schedule
    creates hundreds of runs in one decision, so a decision stops creating runs by schedule once those it created
    hold 1 MiB of params (`PARAMS_ROOM`) and goes on at the next one (0007).
  - It is a change of what a leader decides and adds nothing to the journal's format, so it has no feature (0012):
    during a rolling upgrade a run gets its defaults or not according to the leader that created it.
  - Tests: `a_run_gets_the_defaults_of_the_parameters_it_was_not_given` and the five after it in
    `crates/core/tests/facts.rs`; the refusal as a client sees it in `crates/server/tests/leader.rs`; the bound at
    `PutFlow` in `what_the_journal_would_refuse_is_kept_out` (`crates/server/src/wire.rs`); a default compiled by the
    SDK and read by a task in `sdk_flow_passes_values_retries_and_outlives_its_leader`. The simulator's flows declare
    a default, and its model fails a run created without it.

## Provisional: order-only dependencies are `after(...)`, and `a >> b` is not offered

`after(downstream, *upstream)` adds an order-only dependency (`after` in the IR). `a >> b` is not offered, because a
task call returns a typed value and an operator would break its type.

- If reversed: add an operator to the handle type in `authoring.py`; the IR does not change. Type checkers cannot see
  `after` effects either way.

## The runner

The agent listens on a Unix socket (`OSTRO_RUNNER_SOCKET`) and starts the runner host, `python -m ostro.runner
MODULE...`. The host imports `ostro` and the named modules once, starts no thread (so a fork never copies a held lock),
and forks one process per attempt. Lines are JSON, at most 1 MiB. A message that does not fit its sender closes the
connection.

| From | To | Message | When |
| --- | --- | --- | --- |
| host | agent | `host {protocol, features}` | first line, once; `features` since 0037; only from the process the agent started; another number than the agent's is refused (0025), and none where published code runs (0026) |
| agent | host | `fork {id, entrypoint}`, with storage also `log` | an assignment arrived; `entrypoint` is `module:function` or `{"command": [...]}` (0020); `log` is the file for its output (0019), and `code` that of the packed code it runs from, if it does (0026) |
| host | agent | `forked {id, pid}` | the child leads its own process group; the host keeps no `id` |
| host | agent | `exited {pid, status}` | a task process was reaped, before any later `forked` |
| task | agent | `hello {id}` | first line of the task process's own connection; `id` is a secret per attempt |
| task | agent | `ready`, or `broken {reason}` | its entrypoint is resolved, or could not be |
| agent | task | `start {inputs, params, partition, attempt, idempotency_key, outputs}`, and `secrets` if the task declares any (0037) | after `Start` and the record on disk |
| task | agent | `result {outputs}`, or `failure {retry, reason}` | the function returned or raised |

While its code runs, a task process may also ask for storage URLs for its values by reference, and it answers an
output it wrote to storage with its name and schema only (0013). A value declared `Ref[...]` is written to and read
from storage by the runner through those URLs; a table travels only that way (0013, the runner's side). A task given
a table gets an iterator of its rows, read from storage as it is consumed: it can be read once.

After it answers, the task process waits for its socket to close and then exits; a command task's kills its process
group, itself included (0020). The host exits when its connection closes. `ostro.context()` gives a running task its
attempt number, its idempotency key (the same for every attempt of the task), its partition and its parameters.

## Provisional: importing modules is not user code, for the rule that user code starts after `TaskRunning`

The host imports the modules it was started with, and a task process imports nothing for its entrypoint: a task
runs only if its module is loaded, being a `MODULE` or one that a `MODULE` imported. Any other entrypoint is refused
with nothing imported, and the reason says to name the module when the worker's runner is started, or, for a named
module that could not be imported, why. There is no sign-in, so whoever reaches the control port can publish a flow,
and a flow must not run the top level of whatever module is installed on a worker. What it costs: a flow in a new module
needs its workers' runners restarted with that module named. A worker whose operator sets `OSTRO_CODE` also runs code
that is published with the flow, without a restart: each task process imports it for itself, after `start` (0026).

The refusal is the task's failure, retried as any entrypoint that cannot be loaded is: nothing a task process says
charges the platform (0012). Another worker of the pool, which may have the module, gets the task only while it has
attempts left.

Importing at the host's start is therefore not counted as running user code. The contract that follows for authors,
stated in `ostro/runner.py`:

- importing a module must have no side effects: no thread, no open file or connection, no network call;
- a task's code is its function body, and that runs only after `start`;
- a task's annotations are evaluated before `start`, so they must be plain types;
- a descriptor that a module opens at import points to `/dev/null` in a task process.

The runner finds the entrypoint without running descriptors or module `__getattr__`, and runs a function only if
`task` made it a task, in whichever form: a flow cannot have it run another, however annotated. The runner cannot stop
other code that a module runs on import. If reversed: a warm start would no longer be warm, as every attempt would have
to import its module after `Start`.

## Not built

- `container` tasks with an image of their own. The compiler and the core accept them; the agent accepts the
  assignment and, on `Start`, fails it without retry and says why. The IR has no image field per task yet, so the image
  is only in `code_hash` and the entrypoint. Without an image, such a task is a command that the runner runs, if the
  agent lists its program (0020).
- Log shipping was left out here and was built later (0019). Without storage settings, task output still goes to one
  file of the agent (0010).
- The runner's failure `reason` goes to the control plane with the result, and the core keeps a reason only once
  `failure-cause` is enabled (0012). Until then the journal and `GetRun` have none: with the feature off,
  `sdk_tasks_past_their_timeout_end_on_the_soft_signal_or_the_kill` (`crates/server/tests/python.rs`) finds a
  `TaskFailed` without a reason for a task that ran out of time. The agent writes the runner's reason only at debug
  level, which `RUST_LOG=debug` shows; its default is info. Once the feature is enabled, `TaskFailed` carries the
  reason, cut to 1,000 bytes, and `GetRun` shows it while the run is in the server's state; after the run ends only the
  journal has it (`an_enabled_failure_cause_reaches_the_journal_and_get_run` in `crates/server/tests/leader.rs`; the
  runner's own reason for a reader whose input lacks a column is read back from the journal in
  `inv13_a_table_passes_by_reference_and_the_reader_gets_the_accepted_version`, in `python.rs`).

## Not measured

Fork time of this runner, empty tasks, on Linux, on `30671db`: `docs/evidence/gate-start-rate.md`. At p50, reading the
fork line took 0.15 ms and forking and saying so 0.5 ms in the run at 300 tasks a second, 0.35 and 0.65 ms in the run at
1,000 asked with one agent of 200. One runner host forks one task at a time; at 809 forks a second it used 88% of a CPU
and was what limited one agent. The runner changes after `30671db` were not measured. Warm starts with tasks that import
more than the SDK were not measured.
