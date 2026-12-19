# 0006. The compiler imports a DAG file twice, without network

Status: describes the earlier design; replaced by 0011. Its code is still in the tree, and nothing in the new path uses
it. It stood as: accepted, 2026-12-17.

## Decision

`python -m compiler BUNDLE [FILE ...]` imports each DAG file in processes of its own, with Airflow's own loader, and
writes a graph for each DAG. `ostro-server check-dag` validates graphs with the core's own rules and needs no server.

**Sandbox.** On Linux the process enters a new network namespace before it imports anything. Where that is not allowed
(Docker's default profile, Ubuntu's AppArmor rule), it goes on only if there is no network anyway, such as in a
container with `--network none`, and refuses otherwise. On macOS, for development, it runs under `sandbox-exec`. The
environment is empty, the home directory temporary, the time limited. Nothing of the bundle runs before the network is
cut: the bundle is not on `PYTHONPATH`, Airflow's loader appends it to the path later, so a bundle file can never stand
in for a module of the standard library either. The parent checks the shape of the child's answer before it uses it. It
is not a defence against hostile code: the process runs as the same user, can read and write what that user can, and
reach Unix sockets. In CI it belongs in a container that has no secrets.

**Inputs are declared.** Reading an Airflow Variable while the file is imported is an error unless `--inputs` names it.
A variable that does not exist is declared as null, because `Variable.get(name, default)` would hide the difference. Connections cannot be
declared: without a network they are of no use. `env` in the same file sets environment variables, including Airflow's
own settings such as `AIRFLOW__SCHEDULER__CREATE_CRON_DATA_INTERVALS`, which must be those of production.

**Reproducible.** The version is the SHA-256 of the graph, of the files in the bundle that the import has loaded, and of
the SDK's version. The file is imported twice, one after the other and with different hash seeds, and must give the
same graph. That finds random values, `datetime.now()` and an order that comes from iterating over a set.

**Timetables written in Python** are asked for their runs up to 100 after today. The graph carries them, with their data
intervals.

**What the prototype does not have is refused**, never dropped in silence:

- Always: schedules that depend on assets or partitions, `@continuous`, task loops, mapped task groups, human-in-the-loop
  operators, mapping over zipped results, priority strategies of plugins, cron triggers with a data interval of their own,
  a timetable that plans a run without a data interval, settings under `ostro` that the core does not know.
- Unless the owner of the DAG accepts the difference with `--allow NAME`: `asset-events`, `dag-callbacks`,
  `dagrun-timeout`, `deadline`, `depends-on-past`, `executor-config`, `fail-fast`, `max-active-tis`,
  `pause-after-failures`, `paused-upon-creation`, `run-as-user`, `start-from-trigger`, `task-dates`.

The queue of the tasks becomes the worker group. A DAG that uses several needs `--group`. A task gets a process of its
own with `executor_config={"ostro": {"mode": "process"}}`, which Airflow's executors ignore.

A file that the compiler finds itself and that defines no DAG is passed over, as Airflow does. A file named on the
command line that defines none is an error.

## Limits

- A DAG file that writes a well-formed answer itself is believed: it runs as the same user as the check. A process it
  starts in a session of its own is not killed with it.
- On a worker the bundle comes first on the path, so a bundle module with the name of an installed one is found there
  and not here.
- A read of an environment variable that nobody declared is not noticed; the variable just does not exist. A date
  without a time, such as "today", gives a new version every day. The static analyzer reports both.
- Files that the import opens itself, such as SQL or YAML, are not part of the version.
- Calls that a task makes when it runs, such as asking a person for input, are not seen. They fail the task with a message.
- After the last of the 100 runs a Python timetable needs a new compilation. Nothing does that by itself yet.
