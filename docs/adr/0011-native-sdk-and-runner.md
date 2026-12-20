# 0011. A native SDK and a runner instead of the Airflow Task SDK

Status: accepted, 2026-12-19. Two points marked provisional below are not yet confirmed by the owner.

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

## Authoring and compiling

- `ostro` uses only the standard library. `@task` functions and an `@flow` body build a graph: calling a task inside the
  flow body adds a node and returns a handle, and passing a handle binds that output to the parameter, which makes the
  dependency. A task called outside a flow body is a plain function, so task code is unit-testable.
- `python -m ostro compile MODULE --image DIGEST --pool NAME --out DIR` imports the module on the author's machine and
  writes `DIR/<flow id>.json` and `DIR/limits.json`. It reports every problem it finds, not the first. The same input
  gives the same bytes: `version` is the SHA-256 of the canonical flow, and `code_hash` that of each function's source.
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
- `container(image=…, command=[…])` compiles to a task of kind `container`.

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
| host | agent | `host` | first line, once; only from the process the agent started |
| agent | host | `fork {id, entrypoint}` | an assignment arrived |
| host | agent | `forked {id, pid}` | the child leads its own process group; the host keeps no `id` |
| host | agent | `exited {pid, status}` | a child was reaped, before any later `forked` |
| task | agent | `hello {id}` | first line of the task process's own connection; `id` is a secret per attempt |
| task | agent | `ready`, or `broken {reason}` | its entrypoint is resolved, or could not be |
| agent | task | `start {inputs, params, partition, attempt, idempotency_key}` | after `Start` and the record on disk |
| task | agent | `result {outputs}`, or `failure {retry, reason}` | the function returned or raised |

While its code runs, a task process may also ask for storage URLs for its values by reference, and it answers an
output it wrote to storage with its name and schema only (0013). A value declared `Ref[...]` is written to and read
from storage by the runner through those URLs; a table travels only that way (0013, the runner's side). A task given
a table gets an iterator of its rows, read from storage as it is consumed: it can be read once.

After it answers, the task process waits for its socket to close and then exits. The host exits when its connection
closes. `ostro.context()` gives a running task its attempt number, its idempotency key (the same for every attempt of
the task), its partition and its parameters.

## Provisional: importing modules is not user code, for the rule that user code starts after `TaskRunning`

The host preloads the flow's modules, and a task process may import its entrypoint's module before `Start`. Importing is
therefore not counted as running user code. The contract that follows for authors, stated in `ostro/runner.py`:

- importing a module must have no side effects: no thread, no open file or connection, no network call;
- a task's code is its function body, and that runs only after `start`;
- a task's annotations are evaluated before `start`, so they must be plain types;
- a descriptor that a module opens at import points to `/dev/null` in a task process.

The runner finds the entrypoint without running descriptors or module `__getattr__`. It cannot stop other code that a
module runs on import. If reversed: every attempt would import its module after `Start`, and a warm start would no
longer be warm.

## Not built

- `container` tasks. The compiler and the core accept them; the agent accepts the assignment and, on `Start`, fails it
  without retry and says why in its log. The IR has no image field per task yet, so the image is only in `code_hash`.
- Log shipping: task output goes to one file of the agent (0010).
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
