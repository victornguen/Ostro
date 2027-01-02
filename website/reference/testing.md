---
title: Test kit
description: Every public name of ostro.testing, which runs a flow for real inside a test and tells what became of it.
---

# Test kit

`ostro.testing` runs a flow once inside a test, with the core and the worker of a cluster, started for this run and
gone after it. It is [`python -m ostro run`](/reference/cli#run) as a function. It needs the programs `ostro-server`
and `ostro-agent`, in the directory that [`OSTRO_BIN`](/reference/settings#ostro-bin) names or on `PATH`, and neither
Postgres nor object storage. [Test a flow](/guides/test-a-flow) walks through it.

```python
from ostro import testing
```

It exports four names: [run](#run), [Run](#run-class), [Outcome](#outcome) and [LocalError](#localerror).

::: warning
Side effects are real. Tasks run with your files, environment and credentials, and what they write stays written.
:::

The tasks run in other processes, which import the flow's module anew. This limits what a test can do:

- The flow must be at the top level of a module that has a name. A test file's own flows work. A flow in the script
  that Python was started with, or one made inside a function, does not.
- `mock.patch` does not reach a task. Files, parameters and environment variables do. Of the `OSTRO_` variables only
  `OSTRO_COMMANDS` does.
- What tasks pass by reference is gone with the run, so `run` reads it into memory before.
- Call `run` inside a test. At the top level of the flow's own module it would start itself again.

## run

```python
def run(
    flow: Flow[..., object] | str,
    *,
    params: Mapping[str, object] | None = None,
    partition: str | None = None,
    secrets: Mapping[str, str] | None = None,
    timeout: float = 60.0,
) -> Run
```

Runs `flow` once and returns when the run is over. A run that failed is no error: look at [`Run.end`](#run-class).

| Parameter | Default | Meaning |
| --- | --- | --- |
| `flow` | required | The decorated flow, or `"MODULE:FLOW"`. Without `:FLOW`, the flow named like the module's last part. |
| `params` | `None` | The run's parameters as Python values, such as a `date` or a dataclass. `Run.text` shows their names only. |
| `partition` | `None` | A time the flow's schedule is due, such as `"2026-12-17T06:00:00Z"`, or a date on which it is due once. |
| `secrets` | `None` | The [secrets](/guides/secrets-and-connections) of the flow's namespace, by name: `{"crm": "..."}`. A task that declares one which is not here fails. The real settings are never read. Give made-up values: `Run.text` shows what a task prints as it is. |
| `timeout` | `60.0` | Seconds, compiling included, after which the run is cancelled. |

When the time is up, the run is cancelled, and once its tasks have ended `run` raises `TimeoutError` with the last 200
lines of the text. Tasks get 10 s to end before they are killed, so the call can take that much longer, and a few
minutes at the very worst. The wait between a task's attempts counts: give a task under test a short
[`Retry`](/reference/sdk#retry) delay. A run that ends by itself while it is being cancelled is returned as it ended.

It raises [`LocalError`](#localerror) when there was no run or it could not be followed. In the main thread a signal,
as from Ctrl-C, cancels the run and then does what it would have done without `run`.

The flow below is `orders` in `examples/demo.py`, with that directory on `PYTHONPATH`.

```python
import unittest
from datetime import date
from decimal import Decimal

import demo
from ostro import testing


class Orders(unittest.TestCase):
    def test_the_total_is_of_all_rows(self):
        day = date(2026, 12, 17)
        run = testing.run(demo.orders, params={"day": day, "n": 2}, timeout=30)
        self.assertEqual(run.end, "succeeded", run.text)
        self.assertEqual(run.tasks["order_total"].output, Decimal("0.25"))
```

A local run differs from a cluster. Every [feature](/reference/facts#featureenabled) is on, there is one worker with room
for 16 tasks, and values by reference are files on your machine. The machine of a real worker, its limits and lost
workers are not modelled. More: [Runs and attempts](/learn/runs-and-attempts).

## Run {#run-class}

```python
@dataclass(frozen=True)
class Run:
    end: str
    tasks: dict[str, Outcome]
    path: list[str]
    text: str
    facts: list[Fact]
```

A run that is over.

| Field | Holds |
| --- | --- |
| `end` | `"succeeded"`, `"failed"` or `"cancelled"`. |
| `tasks` | An [`Outcome`](#outcome) for each task, by id, in the flow's order. |
| `path` | What happened to the tasks, in order: `"a#1 started"`, `"a#1 failed"`, `"a#2 succeeded"`, `"b skipped"`. The words are `started`, `succeeded`, `failed`, `skipped` and `cancelled`. |
| `text` | What the command would have printed, at most the last 4,000,000 characters in whole lines. If that is not all, the first line says how many were left out. |
| `facts` | Every [fact](/reference/facts) the core committed, as dicts, in order. |

`text` and `facts` are left out of the object's `repr`. Tasks that run side by side come in any order, so compare the
whole `path` only if each task waits for the one before.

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


class Retried(unittest.TestCase):
    def test_the_path_has_two_attempts(self):
        run = testing.run(retried)
        self.assertEqual(run.end, "succeeded", run.text)
        steps = ["flaky#1 started", "flaky#1 failed", "flaky#2 started", "flaky#2 succeeded"]
        self.assertEqual(run.path, steps)
```

More: [Runs and attempts](/learn/runs-and-attempts).

## Outcome

```python
@dataclass(frozen=True)
class Outcome:
    state: str
    attempts: int
    reason: str | None
    cause: str | None
    printed: list[str]

    @property
    def output(self) -> Any
```

What became of one task.

| Field | Holds |
| --- | --- |
| `state` | `"succeeded"`, `"failed"`, `"skipped"` or `"cancelled"`; else `"unfinished"`. |
| `attempts` | How many attempts it got. `0` if none. |
| `reason` | Why the last attempt that failed did so, also if a later one succeeded. For a skipped task `"upstream_failed"`, or `"not_taken"` when the tasks before it did not meet its rule. For an attempt the core gave up on, `"the worker stopped renewing it"`. |
| `cause` | `"user"` for the task's own failure, `"infra"` for the worker's, else `None`. |
| `printed` | The lines all its attempts printed, in order, with control characters written out. A line of 64 KiB or more may come in pieces. |

`output` is what the task returned, as the type it declares: `None` if it returns nothing, and a list of rows if it
returns a table. It is made anew each time you ask.

| `output` raises | When |
| --- | --- |
| `LookupError` | The task did not succeed. Or its value by reference was not read: the file was gone or of another size, the cancelled run was not waited for, or the values of the run passed 64 MiB. |
| `ValueError` | The value does not fit the type, as that of a command task may not. |
| what the import raises | The flow was given by name and its module cannot be imported in this process. |

`run` reads the values by reference of one run in the order in which the tasks succeeded, 64 MiB in all, and passes
over each that would go beyond that. The run itself is not affected.

With the flow `retried` of the example above:

```python
class RetriedOutcome(unittest.TestCase):
    def test_the_reason_is_that_of_the_first_attempt(self):
        outcome = testing.run(retried).tasks["flaky"]
        self.assertEqual((outcome.state, outcome.attempts, outcome.output), ("succeeded", 2, 2))
        self.assertEqual(outcome.cause, "user")
        self.assertEqual(outcome.reason, "RuntimeError: the first attempt fails on purpose")
```

More: [Runs and attempts](/learn/runs-and-attempts).

## LocalError

```python
class LocalError(Exception)
```

There was no run, or it could not be followed to its end. The text is for you to read. It is raised when:

- `ostro-server` or `ostro-agent` is not found; the text says how to build them;
- no directory can be made for the run, or the temporary directory's path is too long or has a comma in it, which
  `TMPDIR` can change;
- the flow is in the script being run;
- the module does not compile, or has no flow of that name;
- a parameter is not JSON, holds an integer beyond 64 signed bits, or is refused by the core, as a missing one is;
- `partition` is given for a flow without a schedule, or names no time at which its schedule is due;
- the core or the worker ended before the run did.

If the run had printed anything, the last 200 lines are added to the exception as a note.

This script needs no programs, because the refusal comes first.

```python
from ostro import flow, testing


@flow(namespace="examples")
def here() -> None:
    pass


try:
    testing.run(here)
except testing.LocalError as error:
    print(error)
```

```text
the flow `here` is in the script being run, which the processes of the run cannot import. Start the tests with `python -m unittest`, or put the flow in another module
```

More: [Test a flow](/guides/test-a-flow).
