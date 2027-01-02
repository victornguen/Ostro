---
title: Test a flow
description: Run a flow for real inside a unit test with ostro.testing, and test one task as a plain function.
---

# Test a flow

`ostro.testing.run` runs a flow once inside a test and gives back what became of it. It starts the core and the worker that a cluster runs, with the core on a journal in memory. Both are gone after the run. You need no Postgres, no object storage and no cluster.

::: info
%product% is an early prototype, not usable yet.
:::

## Build what a run needs

A run needs the two programs `ostro-server` and `ostro-agent`, on `PATH` or in the directory that `OSTRO_BIN` names, and Python 3.12. In a checkout of the repository:

```sh
cargo build -p ostro-server -p ostro-agent
(cd python && uv sync --locked) && . python/.venv/bin/activate
export OSTRO_BIN=$PWD/target/debug PYTHONPATH=$PWD/python:$PWD/examples
```

Without the programs, `testing.run` raises a `LocalError` that says how to build them. It does not skip the test: a skipped test is not a pass.

## Test a whole run

The flow `orders` in `examples/demo.py` writes `n` rows to a table and adds up their amounts. Save this file as `test_orders.py`:

```python
import unittest
from datetime import date
from decimal import Decimal
from unittest import mock

import demo
import ostro
from ostro import testing


class Orders(unittest.TestCase):
    def test_the_total_is_of_all_rows(self):
        day = date(2026, 12, 17)
        run = testing.run(demo.orders, params={"day": day, "n": 2}, timeout=30)
        self.assertEqual(run.end, "succeeded", run.text)
        rows = [demo.Order(0, day, Decimal("0")), demo.Order(1, day, Decimal("0.25"))]
        self.assertEqual(run.tasks["extract_orders"].output, rows)
        self.assertEqual(run.tasks["order_total"].output, Decimal("0.25"))
        self.assertIn("order_total = 0.25", run.tasks["order_total"].printed[0])
        steps = ["extract_orders#1 started", "extract_orders#1 succeeded"]
        steps += ["order_total#1 started", "order_total#1 succeeded"]
        self.assertEqual(run.path, steps)

    def test_the_second_attempt_adds_one(self):
        attempt = ostro.Context(attempt=2, idempotency_key="k", partition=None, params={})
        with mock.patch("ostro.context", return_value=attempt):
            self.assertEqual(demo.flaky(6), 7)
```

Run it from the directory that holds the file:

```sh
python -m unittest test_orders
```

The first test is a real run. It reads these from the result:

| Name | What it holds |
| --- | --- |
| `run.end` | `"succeeded"`, `"failed"` or `"cancelled"`. A run that failed raises no error, so check this first |
| `run.tasks[name]` | a task's state, attempts, reason, cause, printed lines and output. The output has the type that the task declares, and a table is a list of rows |
| `run.path` | the steps of the run, such as `order_total#1 started` |
| `run.text` | what `python -m ostro run` would have printed. Pass it as the message of the first assertion, and a failed test shows the run |

The [test kit reference](/reference/testing) lists every field.

## Test one task without a run

The second test calls a task outside a flow. There the task is its plain function: no core, no retry, no timeout and no check of types. It needs neither program.

- Only `ostro.context()` has to be given, as the test does with `mock.patch`. For a module that did `from ostro import context`, patch the name in that module.
- A table that the task returns is whatever the function returns, a generator for instance. A list will do for a table that it takes.
- A command task runs only inside a flow.

## Test what happens when a task fails

A test file may hold its own flows, at its top level. Save this file as `test_failures.py`:

```python
import unittest
from datetime import timedelta

import ostro
from ostro import Retry, flow, task, testing


@task(retry=Retry(max_attempts=2, delay=timedelta(milliseconds=200)))
def flaky() -> int:
    attempt = ostro.context().attempt
    print(f"attempt {attempt}")
    if attempt == 1:
        raise RuntimeError("the first attempt fails on purpose")
    return attempt


@flow(namespace="test")
def retried() -> None:
    flaky()


@task
def breaks() -> int:
    raise ValueError("broken on purpose")


@task
def never(n: int) -> None:
    print(n)


@flow(namespace="test")
def broken() -> None:
    never(breaks())


class Failures(unittest.TestCase):
    def test_a_retry_has_two_attempts_and_the_reason_of_the_first(self):
        run = testing.run(retried)
        self.assertEqual(run.end, "succeeded", run.text)
        outcome = run.tasks["flaky"]
        self.assertEqual((outcome.state, outcome.attempts, outcome.output), ("succeeded", 2, 2))
        reason = "RuntimeError: the first attempt fails on purpose"
        self.assertEqual((outcome.reason, outcome.cause), (reason, "user"))
        steps = ["flaky#1 started", "flaky#1 failed", "flaky#2 started", "flaky#2 succeeded"]
        self.assertEqual(run.path, steps)

    def test_what_comes_after_a_failure_is_skipped(self):
        run = testing.run(broken)
        self.assertEqual(run.end, "failed", run.text)
        self.assertEqual(run.path, ["breaks#1 started", "breaks#1 failed", "never skipped"])
        self.assertEqual(run.tasks["breaks"].reason, "ValueError: broken on purpose")
        never_ran = run.tasks["never"]
        self.assertEqual((never_ran.state, never_ran.attempts), ("skipped", 0))
        self.assertEqual(never_ran.reason, "upstream_failed")
        with self.assertRaisesRegex(LookupError, "`breaks` has no output: failed, ValueError"):
            _ = run.tasks["breaks"].output
```

```sh
python -m unittest test_failures
```

`reason` and `cause` are those of the last attempt that failed, also if a later one succeeded. `cause` is `"user"` for the task's own failure, `"infra"` for the worker's, and `None` where none is recorded. A task that was skipped has no attempt, and reading its output raises a `LookupError`.

Retries wait as long as on a cluster, a minute unless the task says otherwise, and the wait counts against the time limit of the test. Give a task under test a short delay.

## Bound the time of a test

`timeout` is 60 s unless you say otherwise, compiling included. When it passes, the run is cancelled and `testing.run` raises a `TimeoutError` with the last 200 lines of the text. It bounds the run and not the call. The call still waits for the tasks to end: 10 s more for one that ignores the signal, and longer if the worker or the core has to be killed.

## What a task sees of your test

The tasks run in other processes, which import the flow's module anew.

- Files, parameters and environment variables reach a task. Of the `OSTRO_*` variables only `OSTRO_COMMANDS` does, which a flow with [command tasks](/guides/command-tasks) needs.
- `mock.patch` in the test does not reach a task.
- A task's secrets are those that you give `testing.run` in `secrets`, never the real ones. See [Secrets and connections](/guides/secrets-and-connections#test-a-flow-with-made-up-secrets).
- The flow has to be at the top level of a module. A flow made inside a function, or in the script that Python was started with, is refused.
- Call `run` inside a test. At the top level of the flow's own module it would start itself again.

::: warning
Side effects are real. Tasks run as you, with your files, environment and credentials, and nothing undoes what a task writes. Give it a directory of the test's own.
:::

## Write assertions that hold

- Tasks side by side start and end in any order. Compare the whole `path` only if each task waits for the one before. Otherwise compare the steps of one task: `[step for step in run.path if step.startswith("total#")]`.
- What is kept of a run is bounded: the last 4,000,000 characters of the text, and 64 MiB of values passed by reference in all. The output of a value beyond that raises a `LookupError`. The run itself is not affected.

## What a test does not show

A test runs on one machine. It does not show:

- the workers' own machine: its Python, packages, system and list of programs;
- the modules that the workers' runner was started with;
- limits as an operator set them, and other runs beside this one;
- lost workers and changes of leader;
- a bucket. Values passed by reference are files in the run's directory, which a task can find and change.

Every feature of the core is on in a test, and a cluster has only those that its operators enabled. A task has no terminal, so `breakpoint()` fails it.
