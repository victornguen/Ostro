# Step 6: proof

**Result: partly shown.** Measured on 2026-12-17.

| Goal | Result |
| --- | --- |
| 50 real DAGs compile and run | **Not shown.** There is no access to them. 76 example DAGs of Airflow stand in |
| 1,000 empty task starts/s, p95 below 500 ms | **Control plane: passed**, p95 17 ms. **With real Python tasks: not reached.** One machine starts 138/s with a p95 of 69 ms, and 179/s at most |

## The same DAGs in Airflow and in Ostro

Every example DAG of Airflow 3.4.1 that compiles (76, with `--allow asset-events`, `dagrun-timeout`, `deadline` and
`depends-on-past`) ran once in Airflow itself (`dag.test()`) and once here, with the real Task SDK in both. Compared are the
state of the run and the final state of every task.

| | DAGs |
| --- | ---: |
| Every state is the same (303 tasks; 8 of the runs fail, in both) | 62 |
| Asks for something that is not built | 9 |
| Differs for another reason | 5 |

Not built: assets and their events (5 DAGs), state stores of tasks (3), human-in-the-loop (1). Such a task fails and its
log says why. In three of these DAGs the states are equal, because the task fails in Airflow too, for its own reasons. They
are not counted as the same.

One of the 62, `example_external_task_marker_child`, says little: in both it waits for a run of another DAG that nobody
started. With that run its next task would fail here, because it waits for a task group, which is not built.

The other five:

- `example_branch_operator`, `example_branch_python_operator_decorator`: their branches are chosen with `random`.
- `example_params_ui_tutorial`: a required parameter is missing. Airflow refuses to create the run, here the task fails. The
  control plane does not check parameters when a run is triggered.
- `example_external_task`: it triggers another DAG and waits for it. That succeeds here. `dag.test()` has no scheduler that
  would run the other DAG, so there it waits until the 240 s that each run gets are over.
- `example_sensors`: one sensor waits for an hour in both. `dag.test()` runs one task after the other and had not reached
  eight tasks that were over here. No task that ended in both ended differently.

There was no internet, so tasks that download something or call a web service fail in both.

```sh
cd python
OSTRO_DATABASE_URL=postgres://… python -m oracle.compare_runs ../target/release OUT
```

Raw result: [step-6-comparison.txt](raw/step-6-comparison.txt).

### What it found

- Templates such as `prev_data_interval_end_success` and `ExternalTaskSensor` failed, because the agent could not ask for
  other runs. Built now, with a test.
- A task with outlets failed at its start even when the compiler had been told to ignore asset events. Fixed.
- Ostro accepted two runs of a DAG for the same logical date. Airflow does not, and `ExternalTaskSensor` waited for ever,
  because it found two runs where it expects one. A second one is now refused, with a test.
- The first version of the comparison counted three DAGs as the same that failed for different reasons.

## Load

From "dependencies met" to "task code running", in ms. Empty tasks, at a steady rate.

| Tasks | Asked for | Reached | p50 | p95 | p99 | Maximum |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Pretended by the agent | 1,000/s for 60 s | 1,000/s | 14 | 17 | 18 | 45 |
| Pretended by the agent | 2,000/s for 60 s | 2,000/s | 6 | 11 | 20 | 34 |
| Pretended by the agent | 4,000/s for 30 s | 3,997/s | 12 | 14 | 15 | 22 |
| Real Task SDK, warm | 100/s for 60 s | 99/s | 52 | 62 | 67 | 81 |
| Real Task SDK, warm | 140/s for 60 s | 138/s | 58 | 69 | 75 | 111 |
| Real Task SDK, warm, overloaded | 1,000/s for 10 s | 179/s | 16,421 | 29,687 | 30,420 | 30,562 |
| Real Task SDK, fresh interpreter | 5/s for 30 s | 5/s | 747 | 786 | 825 | 847 |

What this means:

- The control plane is not the limit. Every start in the first three rows was committed to Postgres before it was sent.
- Starting Python is. At 138/s this machine keeps far below 500 ms, so 1,000/s would take about 8 such machines, if it scales
  evenly. That was **not measured**, and neither were more than two agents.
- A fresh interpreter misses the 500 ms. Only warm workers can meet the goal.
- The tasks import nothing beyond Airflow. A DAG file with heavy imports starts later unless they are preloaded.

### Method

`cargo test --release -p ostro-server --test load -- --nocapture` with the variables shown in the
[raw result](raw/step-6-load.txt). Runs of one task followed by 50 (real tasks: 10) at once, triggered at a steady rate. For
pretended tasks the time ends when the agent says that the task has started, for real ones with the task's own clock.

Servers, agents, Postgres 17 with default settings and the tasks share one Linux VM with 14 cores and 4 GB (Docker on an Apple
M4 Pro, macOS 27.2). Nothing else was running on purpose, but it is a desktop computer: the load average before was about 5.
