# Timing next to Airflow 3.4.1 on one machine

**Result: with empty tasks, on one laptop, Ostro started a dependent task 0.059 s after the task before it ended
(median of 270), against 1.06 s for Airflow 3.4.1 with shipped settings and 0.14 s with its scheduler tuned. A
scheduled run began 0.047 s after its minute against 0.54 to 0.60 s and 0.12 to 0.20 s. 1,000 empty tasks cost 5.8
CPU-seconds across Ostro's whole stack against 120 to 134 across Airflow's, and took 1.7 s from the first trigger to
the last task's end against 65 to 78 s (shipped), 31 to 37 s (tuned) and 19 to 25 s (tuned, four api-server
processes). Idle, Ostro's stack held 133 to 180 MiB against 1,650 to 1,815 MiB. Airflow answered one trigger call
slightly sooner in most bursts. These are costs of the systems themselves per task, on this machine, under
LocalExecutor: they say nothing of tasks that do work, of other executors, or of Ostro running an Airflow DAG.**

Measured 2026-12-26 at commit `f203303`. Every repetition is in `raw/airflow-speed-ostro.txt` and
`raw/airflow-speed-airflow.txt`; the tables below only pick figures out of them.

## What ran

Both sides in Linux containers in one Docker virtual machine, one stack at a time, each with `postgres:17-alpine` on
its default settings and 32 task slots.

| | Ostro | Airflow |
| --- | --- | --- |
| Version | this repository, image `ostro-play:local` | `apache/airflow:3.4.1`, Task SDK, Python 3.13.18 |
| Processes | 3 servers (one leads), 2 agents of 16 slots | api-server, scheduler with LocalExecutor (parallelism 32), dag-processor |
| Flows | `scripts/bench/bench_flows.py`, Python 3.12.16 | the same work as TaskFlow DAGs, `scripts/bench/bench_dags.py` |
| Extras left on | history database, failure cause, attempt times, console | none; no triggerer, as nothing is deferred |

A task writes one line when its body begins and one when it ends, with its own clock, to a file all workers share
(`stamp.py`). The driver notes the time just before it sends a trigger. All clocks are the one virtual machine's. An
empty task returns a number, which each system passes to the next task its own way.

Configurations. Ostro `default`: 16 runs and 16 tasks at once per flow; `tuned`: 1,000 of each. Airflow `default`:
shipped settings plus what the setup needs; `tuned`: per-DAG limits 1,000, scheduler idle sleep 0.1 s,
`max_tis_per_query` 0, 100 runs per loop, DAG folder rescan every 5 s; `workers4`: tuned plus four api-server
processes. Airflow's effective settings were read with `airflow config get-value` in its containers and are in the raw
file.

What Ostro does not do yet: it does not ship task logs anywhere, and it ran with authentication off. Airflow ran with
its logging settings as shipped and with the signing secret for its task API set, as its compose files here show.
Whether either adds to its cost per task, and how much, was not measured.

Hardware: Apple M4 Pro, 14 cores (10 performance, 4 efficiency), 24 GiB, macOS 27.2.1. Docker 29.10.2, virtual
machine with 14 CPUs and 4,363,177,984 bytes of memory, kernel 7.0.14-linuxkit, arm64.

## Figures

Median of all repetitions unless said; seconds unless said. Values separated by `;` are separate passes, in the order
of the raw file.

| Aspect | Ostro default | Ostro tuned | Airflow default | Airflow tuned | Airflow workers4 |
| --- | --- | --- | --- | --- | --- |
| Gap between dependent tasks, n=270 | 0.059 | 0.059 | 1.056 | 0.143; 0.144 | not run |
| the same, 95th percentile | 0.067 | 0.067 | 1.073 | 0.154; 0.154 | not run |
| Trigger to first task's begin, n=30 | 0.044 | 0.045 | 0.484 | 0.149; 0.150 | not run |
| Trigger to last end, chain of 10 tasks | 0.574 | 0.580 | 8.49 | 1.44; 1.44 | not run |
| 1,000 tasks, first trigger to last end (least to most of 3) | 1.69 (1.69-1.70) | 1.69 (1.68-1.70) | 72.3 (67.2-73.5); 77.9 (65.2-78.5) | 33.2 (32.3-36.9); 33.9 (33.7-35.3); 32.6 (31.3-35.6) | 19.3 (18.8-25.3) |
| the same as tasks per second | 591 | 590 | 13.8; 12.8 | 30.1; 29.5; 30.7 | 51.8 |
| CPU-seconds per 1,000 tasks, whole stack | 5.78 | 5.77 | 127.6; 129.3 | 132.6; 133.9; 132.9 | 119.7 |
| Scheduled: minute to task's begin, n=5 (slowest) | 0.047 (0.056) | 0.048 (0.049) | 0.600 (1.073); 0.543 (0.876) | 0.121 (0.184); 0.201 (0.243) | not run |
| Idle memory, MiB | 180 | 133 | 1,496; 1,650 | 1,815; 1,747 | not run |
| Idle CPU, % of one core | 5.8 | 5.9 | 6.4; 6.3 | 19.1; 21.4 | not run |

Where the CPU time of 1,000 tasks went, median of three bursts, CPU-seconds:

| Ostro default | | Airflow tuned (last pass) | |
| --- | --- | --- | --- |
| 2 agents, tasks included | 4.57 | scheduler, tasks included | 75.0 |
| postgres | 0.84 | api-server | 33.6 |
| 3 servers | 0.41 | postgres | 24.0 |
| | | dag-processor | 0.3 |

Both systems filled all 32 slots when tasks stayed 2 s (read from each system's own database and from the stamps).
With empty tasks the stamps show at most 9 at once on Ostro and 6 on Airflow: the tasks end sooner than the next can
start.

## A new flow until its first task runs

| | Every repetition, seconds |
| --- | --- |
| Ostro default | 1.11, 0.95, 1.02 |
| Airflow default | 165.0, 79.2, 233.4; 8.8, 58.4, 120.9 |
| Airflow tuned | 4.28, 1.48, 0.94; 1.51, 3.81, 4.32 |

These are not the same kind of figure. Airflow's default is its setting of 300 s between looks for new files, met at
a random moment; with 5 s it is the 0.9 to 4.3 s shown. Ostro's about 1.0 s is compiling the flow (0.13 to 0.18 s),
publishing it (0.02 s) and restarting both agents so that they load the new code (0.64 to 0.75 s), then one trigger.
An agent does not load new code without a restart, and what a restart does to tasks running on it was not measured.

## What the figures can and cannot carry

- **Memory.** The virtual machine has about 4 GiB, and Airflow's stack swapped during bursts: up to 1,898 MiB written
  out in one burst, against none in Ostro's. The kernel's own count of time in which any process waited on memory rose
  by at most 0.92 s over a burst (3.6 % of it), and by 2.0 % or less in every other burst, so swapping does not explain
  Airflow's burst times. A larger virtual machine was not tried.
- **What held Airflow back in bursts.** With tuned settings the one api-server process used 33.6 CPU-seconds in a
  burst of about 33 s, a whole core, and four processes brought the burst to 19.3 s. That the shipped settings'
  13 to 15 tasks a second come from 16 tasks of one DAG at a time and a loop that sleeps 1 s is inference, not
  measured.
- **Other containers.** Nine containers of other stacks ran throughout, sampled before each aspect at 3.5 to 11.7 % of
  one core (36 % once, before Ostro's first burst) and 291 to 762 MiB.
- **Sleep.** The laptop slept during the first Airflow pass. Shipped-settings gap, bursts and the 2 s tasks ran before
  it; everything after was repeated awake, and both versions are in the raw file and in the tables. The scheduled start
  with tuned settings was 0.121 s in the first pass and 0.201 s awake; that is not explained.
- **The trigger.** Ostro's figures that start at a trigger include starting a command-line process for each one
  (0.014 s in bursts, 0.026 s between chain runs); Airflow's driver kept one HTTP connection open. About 0.68 s of
  Ostro's 1.69 s burst is the driver sending 50 triggers one after another.
- **Tuning has a price.** Airflow's tuned settings raised its idle CPU from about 6 % to 19 to 21 % of a core.
- **Checks.** After each set, the driver found one begin and one end stamp for every task, and each system's database
  showed every attempt as the first and none unsuccessful.

## Where Airflow came out ahead

- One trigger call during bursts with shipped and tuned settings: median 0.009 to 0.016 s, mostly under Ostro's
  0.0135 to 0.0140 s. Its 95th percentile was far worse with tuned settings (up to 0.50 s against 0.018 s or less).
- All 50 triggers of a burst accepted sooner in 5 of 6 bursts with shipped settings (0.47 to 0.61 s against 0.68 to
  0.69 s; the sixth took 1.42 s). Not with tuned settings (1.2 to 6.1 s).
- Its single fastest new flow with tuned settings (0.94 s) against Ostro's fastest (0.95 s); its medians were slower.

Idle CPU with shipped settings was about the same on both.

## Odd and unexplained

- Ostro's idle memory was 180 MiB in one configuration and 133 MiB in the other, though only flow limits differ.
- Airflow's Postgres used 23 to 24 CPU-seconds per 1,000 tasks with one api-server process and 12.8 with four.
- In the first `workers4` burst one trigger call took 4.9 s and the first task began 5.6 s after the first trigger; the
  scheduler logged 24 warnings about a first try of a task's call. All tasks succeeded on the first try.
- Airflow's slowest trigger to first begin in each chain set, about 1.9 s, is that set's first run.

## How the raw files were made

`scripts/bench/run_ostro.sh` wrote Ostro's file in one run. Airflow's file is several runs joined, in this order,
with three notes written by hand between them (the sleep, a setting read in the wrong container, and what the last
two passes are):

    scripts/bench/run_airflow.sh
    BENCH_APPEND=1 BENCH_ASPECTS="B probe F D" scripts/bench/run_airflow.sh default
    BENCH_APPEND=1 BENCH_ASPECTS="A B" scripts/bench/run_airflow.sh tuned
    BENCH_APPEND=1 scripts/bench/run_airflow.sh workers4
    BENCH_APPEND=1 BENCH_ASPECTS="E" scripts/bench/run_airflow.sh default
    BENCH_APPEND=1 BENCH_ASPECTS="B probe F E D" scripts/bench/run_airflow.sh tuned

The scripts were changed between runs: they now keep the machine awake, wait for runs to close before reading the
database, and read the api-server's setting in its own container. The scripts as they stand have not been run from
start to end, and both raw files are from earlier versions of them. A plain rerun of either script overwrites its file.

    scripts/bench/run_ostro.sh      # needs the image ostro-play:local (docker compose build)
    scripts/bench/run_airflow.sh    # needs the image apache/airflow:3.4.1, about 3.4 GB

## Not measured

- Tasks that do work, long tasks, large fan-out, large values passed between tasks.
- Airflow with more memory, with several schedulers, or with the Celery or Kubernetes executors.
- Ostro running an Airflow DAG, Ostro with authentication, Ostro shipping task logs.
- Start from cold, failover, anything across a real network.
