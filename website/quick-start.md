---
title: Quick start
description: Run one flow on your own machine with one command, without Postgres or object storage.
---

# Quick start

You run one flow once on your machine with one command and read what happens. It needs no Postgres and no object storage.

::: warning Early prototype
%product% is an early prototype, not usable yet. Use it to look at the design and to try flows.
:::

## What you need

- Linux or macOS.
- A copy of the repository.
- Rust 1.100 and `protoc`, to build the two programs.
- Python 3.12, and `uv` to set up its environment.

## Build and set up

In the root of the repository:

```sh
cargo build -p ostro-server -p ostro-agent
(cd python && uv sync --locked) && . python/.venv/bin/activate
export OSTRO_BIN=$PWD/target/debug PYTHONPATH=$PWD/python:$PWD/examples
```

The first line builds the server and the agent. `OSTRO_BIN` tells the command where they are. Without it, the command looks on `PATH`. `PYTHONPATH` makes the SDK and the example flows importable.

## The flow

The flow `chain` is in `examples/demo.py`. This is its part of the file.

```python
@task
def double(n: int) -> int:
    _say(f"double({n})")
    return n * 2


@task(retry=Retry(max_attempts=2, delay=timedelta(seconds=1)))
def flaky(n: int) -> int:
    _say(f"flaky({n})")
    if ostro.context().attempt == 1:
        raise RuntimeError("the first attempt fails on purpose")
    return n + 1


@task(timeout=timedelta(minutes=10))
def slow(n: int, seconds: int) -> int:
    _say(f"slow({n}) sleeps {seconds} s")
    time.sleep(seconds)
    log.info("slept %s s", seconds)
    return n


@task
def total(a: int, b: int) -> int:
    _say(f"total({a}, {b}) = {a + b}")
    return a + b


@flow(namespace="demo")
def chain(n: int, seconds: int = 20) -> None:
    """n -> double -> flaky (fails once) -> slow; total adds double's value and slow's."""
    doubled = double(n)
    total(doubled, slow(flaky(doubled), seconds))
```

`_say` is a helper in the same file. It prints a line with the task's idempotency key and attempt number.

## Run it

```sh
python -m ostro run demo:chain --param n=3 --param seconds=1
```

`demo:chain` is the module and the flow in it. Each `--param` gives one parameter of the flow.

This run of the flow is shown as it was printed. In the traceback the paths are cut to `...`.

```text
note: every feature of the core is on here; a cluster may have fewer
run of chain (local-1798589756810-74300): n=3, seconds=1; no partition
double#1 started
double#1 | [chain/local-1798589756810-74300/1/double attempt 1] double(3)
double#1 succeeded after 0.11 s: 6
flaky#1 started
flaky#1 | [chain/local-1798589756810-74300/1/flaky attempt 1] flaky(6)
flaky#1 | Traceback (most recent call last):
flaky#1 |   File ".../python/ostro/runner.py", line 457, in _run
flaky#1 |     value = fn(*bound.args, **bound.kwargs)
flaky#1 |             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
flaky#1 |   File ".../examples/demo.py", line 33, in flaky
flaky#1 |     raise RuntimeError("the first attempt fails on purpose")
flaky#1 | RuntimeError: the first attempt fails on purpose
flaky#1 failed after 0.12 s: RuntimeError: the first attempt fails on purpose; attempt 2 in 1.00 s
flaky#2 started
flaky#2 | [chain/local-1798589756810-74300/1/flaky attempt 2] flaky(6)
flaky#2 succeeded after 0.14 s: 7
slow#1 started
slow#1 | [chain/local-1798589756810-74300/1/slow attempt 1] slow(7) sleeps 1 s
slow#1 | 2026-12-30 03:16:00,019 INFO demo: slept 1 s
slow#1 succeeded after 1.15 s: 7
total#1 started
total#1 | [chain/local-1798589756810-74300/1/total attempt 1] total(6, 7) = 13
total#1 succeeded after 0.12 s: 13
run succeeded after 3.49 s: 4 succeeded
```

## What the lines mean

| Line | Meaning |
| --- | --- |
| `note: ...` | Something that may differ from what you expect. |
| `run of chain (...)` | The run was created. Its key is in parentheses. Then come its parameters and its partition. |
| `flaky#1 started` | Attempt 1 of the task `flaky` started. |
| `flaky#1 \| ...` | What that attempt printed, with its traceback if it raised. |
| `flaky#1 failed after 0.12 s: ...; attempt 2 in 1.00 s` | The attempt failed, the reason, and when the next one starts. |
| `flaky#2 succeeded after 0.14 s: 7` | The attempt succeeded. After the last colon is the value the task returned. |
| `run succeeded after 3.49 s: 4 succeeded` | The run ended. The counts say how its tasks ended. |

A value passed by reference is shown as `a reference to N bytes`. The exit status is 0 only for a run that succeeded. The options and the other exit statuses are in the [command line reference](/reference/cli).

## A run that fails

The flow `mixed` in the same file also runs two programs. This run of it failed, with exit status 1, because the worker was given no list of the programs it may run.

```sh
python -m ostro run demo:mixed --param n=2
```

```text
note: every feature of the core is on here; a cluster may have fewer
run of mixed (local-1798589760680-74717): n=2; no partition
double#1 started
double#1 | [mixed/local-1798589760680-74717/1/double attempt 1] double(2)
double#1 succeeded after 0.11 s: 4
square#1 started
square#1 failed after 0.02 s: this worker does not run the program `ostro-example-task`: its operator lists the programs a task may run in OSTRO_COMMANDS
summary skipped: a task before it did not succeed
add_one skipped: a task before it did not succeed
run failed after 0.31 s: 1 succeeded, 1 failed, 2 skipped
```

The tasks that come after the failed one are skipped. See [command tasks](/guides/command-tasks) for the list of programs.

## What started

The command compiles the module. Then it starts the same server program and the same agent that a cluster runs. The server keeps its journal in memory. Retries, skips and timeouts are decided by the same code as on a cluster. When the run ends, the command stops both and removes its temporary directory. Nothing of the run is kept.

## What this does not show

::: warning Side effects are real
Tasks run as you, with your files, environment and credentials. Every write a task makes is real. Of your `OSTRO_*` variables only `OSTRO_COMMANDS` is handed on to the server and the agent that the command starts.
:::

A local run differs from a cluster in these points:

- **Another machine.** A worker has its own Python, packages and list of programs. It runs only modules that its runner host loaded, unless its operator lets it [run published code](/learn/what-a-worker-runs).
- **Other runs.** No other run competes for a limit or for a place on a worker. Limits have the capacities the module declares, not those an operator set.
- **Failures of the system.** No worker is lost and the leader never changes.
- **Object storage.** Values by reference are files here. A cluster keeps them in a bucket, where a task is given a URL for one object for 15 minutes. That is no barrier against a task that goes after other objects: it runs as the agent's user, and if an init process of that user started the agent, as under `docker run --init`, it can read the storage secret in the environment of that process. Running tasks as another user, which would close this, is not built.
- **The same features.** Every [feature](/learn/leader-and-standbys#features-and-roll-back) is on here. A cluster has those its operators enabled.

A task has no terminal, so `breakpoint()` fails it. A retry waits as long as on a cluster: one minute unless the task sets another delay.

## Where to go next

- [Write a flow](/guides/write-a-flow) of your own.
- [Test a flow](/guides/test-a-flow) with the test kit.
- [Flows and tasks](/learn/flows-and-tasks) explains what you ran.
- [The local stack](/guides/local-stack) starts three servers with Postgres.
