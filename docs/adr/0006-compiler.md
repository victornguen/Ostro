# 0006. The compiler imports a DAG file twice, without network

Status: accepted, 2026-12-17.

## Decision

`python -m compiler BUNDLE [FILE ...]` imports each DAG file in processes of its own, the same way the worker does, and
writes a graph for each DAG. `ostro-server check-dag` validates graphs with the core's own rules and needs no server.

**Sandbox.** On Linux the process enters a new network namespace before it imports anything. Where that is not allowed
(Docker's default profile, Ubuntu's AppArmor rule), it goes on only if there is no network anyway, such as in a container
with `--network none`, and refuses otherwise. On macOS, for development, it runs under `sandbox-exec`. The environment is
empty, the home directory temporary, the time limited. It is not a defence against hostile code: the process runs as
the same user, can read and write what that user can, and reach Unix sockets. In CI it belongs in a container that has no
secrets.

**Inputs are declared.** Reading an Airflow Variable while the file is imported is an error unless `--inputs` names it.
A variable that does not exist is declared as null, because `Variable.get(name, default)` would hide the difference. Connections cannot be
declared: without a network they are of no use. `env` in the same file sets environment variables, including Airflow's
own settings such as `AIRFLOW__SCHEDULER__CREATE_CRON_DATA_INTERVALS`, which must be those of production.

**Reproducible.** The version is the SHA-256 of the graph, of the files in the bundle that the import has loaded, and of
the SDK's version. The file is imported twice, one after the other, and must give the same graph. That finds random
values and `datetime.now()`.

**Timetables written in Python** are asked for their runs up to 100 after today. The graph carries them, with their data
intervals.

**What the prototype does not have is refused**, never dropped in silence:

- Always: schedules that depend on assets or partitions, `@continuous`, task loops, mapped task groups, human-in-the-loop
  operators, mapping over zipped results, priority strategies of plugins, cron triggers with a data interval of their own.
- Unless the owner of the DAG accepts the difference with `--allow NAME`: `asset-events`, `dag-callbacks`,
  `dagrun-timeout`, `deadline`, `depends-on-past`, `executor-config`, `fail-fast`, `max-active-tis`,
  `pause-after-failures`, `paused-upon-creation`, `run-as-user`, `start-from-trigger`, `task-dates`.

The queue of the tasks becomes the worker group. A DAG that uses several needs `--group`. A task gets a process of its
own with `executor_config={"ostro": {"mode": "process"}}`, which Airflow's executors ignore.

## Limits

- A read of an environment variable that nobody declared is not noticed; the variable just does not exist. A date
  without a time, such as "today", gives a new version every day. The static analyzer reports both.
- Files that the import opens itself, such as SQL or YAML, are not part of the version.
- Calls that a task makes when it runs, such as asking a person for input, are not seen. They fail the task with a message.
- After the last of the 100 runs a Python timetable needs a new compilation. Nothing does that by itself yet.
