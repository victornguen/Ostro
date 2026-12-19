# Step 0: analyzer and baseline

Measured on the earlier design; kept for the record. It is not a statement about the current code.

Status: **works, not done.** "Done" needs a run over the real DAG repository and 20 classifications
checked by the owner. Neither is possible without access to that repository.

Run on 2026-12-17 over the example DAGs shipped with Airflow 3.4.1 (Apache-2.0), the only real-world
corpus available. They are small, so the shares below say nothing about production.

```sh
cd python && uv run python -m analyzer DAG_DIRECTORY --json report.json --summary report.md
```

| Classification | Core examples | Standard provider examples |
| --- | ---: | ---: |
| manual | 0 | 0 |
| unknown | 59 | 5 |
| needs_inputs | 0 | 1 |
| unchanged | 30 | 19 |
| **total** | 89 | 25 |

"Unknown" includes everything that the prototype does not have, such as schedules that depend on assets. The compiler
imports the same files and gives a second opinion: it refuses no DAG that is "unchanged" here. In the other direction the
analyzer is stricter for 10 DAGs that do compile: it cannot see some arguments without running the file, and it names
sensors that compile but fail when they run (assets, task groups of other DAGs). It does not notice a task that uses a
state store; the comparison in Step 6 did.

Files that could not be determined: 2.

The report lists 20 DAGs to check by hand, chosen with a fixed seed.

## Baseline SQL

`python/analyzer/sql/start_delays.sql` and `load.sql` were run on Postgres 17 against:

- the `task_instance` table generated from Airflow 3.4.1's own model (empty): they execute;
- synthetic rows with known delays, in both schema layouts: the percentiles are exact.

Airflow 3.4 keeps earlier attempts in `task_instance`; 3.0 to 3.3 keep them in `task_instance_history`. The
files detect which one they are on. They have **not** been run against a production database.

## Blocked on the owner

| Missing | Blocks |
| --- | --- |
| DAG repository | finishing this step; the list of trigger rules, operators and timetables really in use |
| Metadata replica DSN | the delay baseline, tasks per day, peak per second |
| Production Airflow version | confirming the Task SDK pin |
| Executor; whether everything runs in Kubernetes | how a lost worker is confirmed dead in production |
