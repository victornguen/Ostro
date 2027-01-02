---
title: Compared with Airflow
description: One timing comparison with Airflow 3.4.1 on one laptop, with empty tasks, its conditions and its limits.
---

# Compared with Airflow

One comparison has been made, of the time and the resources that each system spends on a task that does nothing. It says nothing of tasks that do work, of other Airflow executors, or of %product% running an Airflow DAG, which was not done. The report is `docs/evidence/airflow-speed.md`, with its raw output beside it.

::: warning
%product% is an early prototype, not usable yet. It lacks much of what Airflow does. The values of Airflow connections [can be taken over](/guides/secrets-and-connections#take-over-your-airflow-connections); hooks cannot.
:::

## What ran

Measured on 2026-12-26. Both systems ran in Linux containers in one Docker virtual machine, one at a time, on an Apple M4 Pro with 14 cores and 24 GiB. The virtual machine had 14 CPUs and about 4 GiB of memory. Each had Postgres 17 on default settings and 32 task slots.

| | %product% | Airflow |
| --- | --- | --- |
| Version | the build of that day | 3.4.1, Python 3.13.18 |
| Processes | 3 servers, 2 agents of 16 slots | api-server, scheduler with LocalExecutor (parallelism 32), dag-processor |
| Extras on | history, failure cause, attempt times, console | none |

At that time %product% did not yet keep task logs, and it ran with authentication off. Airflow ran with its logging as shipped and with a signing secret for its task API. What either adds to the cost of a task was not measured.

There were three settings of Airflow. **Shipped** is its defaults, with what the setup needs. **Tuned** raises the per-DAG limits, shortens the scheduler's idle sleep to 0.1 s and changes three other settings. **Tuned, 4 API** adds four api-server processes. %product% had two, which differ only in the limits of a flow. The first is shown. The second gave almost the same times and CPU. Its idle memory was lower, 133 MiB against 180, which is not explained, and both are in the table.

## Figures

Medians, in seconds unless said. Where Airflow has two or three numbers, they are separate passes.

| | %product% | Airflow shipped | Airflow tuned | Airflow tuned, 4 API |
| --- | --- | --- | --- | --- |
| From a task's end to the start of the task after it (n=270) | 0.059 | 1.056 | 0.143; 0.144 | not run |
| From a trigger to the first task's start (n=30) | 0.044 | 0.484 | 0.149; 0.150 | not run |
| A chain of 10 tasks, from trigger to end | 0.574 | 8.49 | 1.44 | not run |
| 1,000 tasks, from the first trigger to the last end | 1.69 | 72.3; 77.9 | 33.2; 33.9; 32.6 | 19.3 |
| CPU-seconds for 1,000 tasks, whole system | 5.78 | 127.6; 129.3 | 132.6; 133.9; 132.9 | 119.7 |
| From a scheduled minute to the task's start (n=5) | 0.047 | 0.600; 0.543 | 0.121; 0.201 | not run |
| Idle memory, MiB | 180; 133 | 1,496; 1,650 | 1,815; 1,747 | not run |
| Idle CPU, % of one core | 5.8 | 6.4; 6.3 | 19.1; 21.4 | not run |

## A new flow until its first task runs

| | Seconds, each repetition |
| --- | --- |
| %product% | 1.11, 0.95, 1.02 |
| Airflow shipped | 165.0, 79.2, 233.4 in one pass; 8.8, 58.4, 120.9 in another |
| Airflow tuned | 4.28, 1.48, 0.94 in one pass; 1.51, 3.81, 4.32 in another |

These are not the same kind of figure. Airflow's shipped setting looks for new files every 300 s, met at a random moment. The %product% time is compiling, publishing and restarting both agents so that they load the new code. Publishing code to running agents did not exist then, and was not timed here.

## Where Airflow came out ahead

- With shipped and tuned settings, one trigger call during bursts took a median of 0.009 to 0.016 s on Airflow, mostly under %product%'s 0.0135 to 0.0140 s. With tuned settings its 95th percentile was far worse, up to 0.50 s against 0.018 s or less.
- With shipped settings, 50 triggers in a row were all accepted sooner in 5 of 6 bursts.
- The single fastest new flow was Airflow's, tuned, at 0.94 s against 0.95 s. Its medians were slower.

Idle CPU with shipped settings was about the same on both.

## What the figures cannot carry

- The virtual machine was small. Airflow swapped during bursts, up to 1,898 MiB in one. The time in which a process waited on memory rose by at most 0.92 s over a burst, so swapping does not explain Airflow's burst times. A larger machine was not tried.
- Containers of other projects ran on the machine throughout.
- The laptop slept during the first Airflow pass. What ran after it was repeated.
- The %product% times from a trigger include starting a command-line process. Airflow's driver kept a connection open. About 0.68 s of the 1.69 s burst is the driver sending 50 triggers one after another.
- The scripts were changed between runs, and as they stand have not been run from start to end.

Not measured: tasks that do work, long tasks, wide fan-out, large values, Airflow with more memory, several schedulers or the Celery or Kubernetes executors, a cold start, failover, or a real network.
