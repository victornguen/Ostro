---
title: Write a flow
description: From an empty file to a compiled flow with tasks, a parameter, a retry and an output passed on.
---

# Write a flow

You start with an empty file and end with a compiled description of a flow. No server is needed. %product% is an early prototype, not usable yet.

## Before you start

You need the repository, Python 3.12 and `uv`. From the root of the repository:

```sh
(cd python && uv sync --locked) && . python/.venv/bin/activate
export PYTHONPATH=$PWD/python
```

Then make a directory of your own, and work in it.

## One task, one flow

A [task](/learn/flows-and-tasks) is a function with type annotations. A flow is a function that calls tasks. Put this in `squares.py`:

```python
from ostro import flow, task


@task
def numbers(n: int) -> list[int]:
    return list(range(1, n + 1))


@flow(namespace="tutorial")
def squares() -> None:
    numbers(3)
```

Compile it:

```sh
python -m ostro compile squares --image local --pool default --out out
```

`out/` now holds `squares.json`, the description that a cluster runs, `limits.json`, and the text of each task's function under `source/`. `--pool` names the [pool](/learn/agents#pool-and-room) whose agents run the flow. `--image` names the code that the workers have. On your own machine any name will do.

## Pass an output on

Add a second task, and give it what the first one returns:

```python
@task
def total(values: list[int]) -> int:
    return sum(value * value for value in values)


@flow(namespace="tutorial")
def squares() -> None:
    total(numbers(3))
```

Passing the output makes the dependency: `total` runs after `numbers`. The flow body does not compute anything. It runs once, at compile time, and records which task reads what. The [values](/learn/data) move when the flow runs.

## Add a parameter

A parameter of the flow function is a parameter of each run:

```python
@flow(namespace="tutorial")
def squares(n: int = 10) -> None:
    total(numbers(n))
```

A run that is given no `n` gets 10. A parameter without a default must be given.

## Add a retry and finish

A task has one attempt unless you say otherwise. Give `total` three, ten seconds apart, and add a task that reports the result for a day. This is the whole file:

```python
from datetime import date, timedelta

from ostro import Retry, flow, task


@task
def numbers(n: int) -> list[int]:
    return list(range(1, n + 1))


@task(retry=Retry(max_attempts=3, delay=timedelta(seconds=10)))
def total(values: list[int]) -> int:
    return sum(value * value for value in values)


@task
def report(day: date, result: int) -> None:
    print(f"{day}: {result}")


@flow(namespace="tutorial")
def squares(day: date, n: int = 10) -> None:
    report(day, total(numbers(n)))
```

Compile it again with the same command. [The SDK reference](/reference/sdk) lists the other options of a task.

## Let the compiler find mistakes

The compiler checks every edge against the types. Change the parameter of `total` to `list[str]`, compile, and it says:

```text
flow `squares`, task `total` (squares.py:23), parameter `values`: expects list[str] but task `numbers` gives list[int]: list item: expected str, got int
```

In the flow body a task's output has no value yet. So `if total(numbers(n)) > 1:` is refused:

```text
flow `squares` (squares.py:23): a comparison on a task's output or a flow parameter: it has no value while the flow is compiled. Branch and map blocks are not available yet. Compute it inside a task, which gets the value.
```

While there is a problem the compiler writes nothing, and it reports all problems together.

## Check a task by itself

Outside a flow a task is its plain function:

```sh
python -c 'import squares; print(squares.total(squares.numbers(3)))'
```

```text
14
```

## Next

- Run the flow on your machine: `python -m ostro run squares:squares --param day=2026-12-17`. It needs the two built programs, as in the [quick start](/quick-start).
- [Test a flow](/guides/test-a-flow).
- [Publish it to a cluster and run it](/guides/publish-and-run).
