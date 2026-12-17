# Step 0: analyzer and baseline

Status: **works, not done.** "Done" needs a run over the real DAG repository and 20 classifications
checked by the owner. Neither is possible without access to that repository.

Run on 2026-12-17 over the example DAGs shipped with Airflow 3.4.1 (Apache-2.0), the only real-world
corpus available. They are small, so the shares below say nothing about production.

```sh
cd python && uv run python -m analyzer DAG_DIRECTORY --json report.json --summary report.md
```

| Classification | DAG definitions |
| --- | ---: |
| manual | 0 |
| unknown | 31 |
| needs_inputs | 0 |
| unchanged | 58 |
| **total** | 89 |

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
