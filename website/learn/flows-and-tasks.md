---
title: Flows and tasks
description: What a flow and a task are in the SDK, how types connect them, what compiling checks, and how a flow gets versions.
---

# Flows and tasks

In %product% you declare the steps of a piece of work and what passes between them, and the declaration is checked before anything runs. When the steps are only calls in a script, nothing outside the script knows their order, and a wrong value shows up when the next step reads it.

## Tasks

In the Python SDK a task is a typed function marked with `@task`. It is the unit that runs on a worker and that is retried.

```python
from datetime import date
from decimal import Decimal

from ostro import Ref, Schema, Table, after, flow, task


class Order(Schema):
    order_id: int
    amount: Decimal


@task
def extract(day: date) -> Ref[Table[Order]]:
    return [Order(order_id=1, amount=Decimal("10.50"))]


@task
def total(orders: Ref[Table[Order]], rate: Decimal) -> Decimal:
    return sum((order.amount for order in orders), Decimal(0)) * rate


@task
def publish(amount: Decimal) -> None:
    print(amount)


@task
def clean_up() -> None:
    print("done")
```

Called outside a flow, a task is its plain function. You can test it like any other.

Every parameter and the return value need a type annotation. Write `-> None` for a task that returns nothing. A task is a plain function: `async def` and generator functions are refused. It is defined at the top level of a module, because a worker finds it by module and name.

A task can also be a program in any language. See [command tasks](/guides/command-tasks). A whole flow can also be [written in Rust or Go](/guides/rust-and-go).

## Flows

A flow is a function marked with `@flow`. It says which tasks run and what each one gets.

```python
@flow(namespace="shop")
def revenue(day: date, rate: Decimal = Decimal("1.2")) -> None:
    published = publish(total(extract(day), rate))
    after(clean_up(), published)
```

The body of a flow runs once, when the flow is compiled. It does not run during a run. A task called there does not execute: the call adds a task to the graph and returns a handle. Passing that handle to another task makes the dependency.

<FlowGraph />

A handle has no value, so the body cannot decide anything from it. `if`, `for`, comparisons, arithmetic, indexing and f-strings on a handle are compile errors. Compute inside a task, which gets the value. There are no branch blocks, no map blocks and no flows inside flows.

## Order without data

`after(downstream, *upstream)` runs one task only after others have ended, without passing a value. Its arguments are what task calls returned in this flow body. Whether the later task runs at all when an earlier one failed is decided by its [rule](/learn/runs-and-attempts#after-a-task-fails).

## Task names

A task in a flow has an id. It is the function's name. The second use of the same task gets `name_2`, the third `name_3`. `named()` gives a use a fixed id, so that adding a call does not rename the ones after it.

## Types from task to task

A value that passes between tasks is one of these:

- `int`, `float`, `str`, `bool`, `date`, `datetime`, `Decimal`, `bytes`;
- `list[T]` and `T | None`;
- an enum;
- a record: a `Schema` subclass or a dataclass;
- a `dict`: the compiler checks it only as JSON, and a Python task checks each value of a `dict[str, T]` as a `T`;
- `Table[Row]`: rows with the columns of a record.

The compiler checks every edge. A reader accepts a writer that has every field the reader names. The writer may have more fields. An enum may have fewer values. An `int` may feed a `float`. A reader of `T | None` accepts a `T`, and a `dict` reader accepts any value.

A task has at most one output. A value travels inline in the journal, up to 4,096 bytes of JSON. A value declared `Ref[...]` goes to object storage and only its reference travels. A `Ref` and an inline value do not convert into each other. `bytes` cannot travel inline. A table travels only by reference, so declare it as `Ref[Table[Row]]`: the compiler accepts a table without `Ref`, and the task then fails when it runs. See [data between tasks](/learn/data).

## Parameters

The arguments of the flow function are its parameters. They are typed like task inputs and always travel inline.

A default is applied by the leader when it creates the run, and the run records the result. A trigger that leaves out a parameter without a default is refused. A scheduled flow gets no parameters, so each of its parameters needs a default.

::: warning Types of parameters are checked late
A trigger does not check the type of a value. A Python task checks it when it takes it. A [command task](/guides/command-tasks) gets it unchecked. A name the flow does not declare passes through, so a misspelt name of a parameter with a default runs with the default.
:::

## Options

`@task(...)` takes these options. All are optional.

| Option | Default | What it sets |
| --- | --- | --- |
| `retry` | one attempt | [Retries](/learn/runs-and-attempts#retries). |
| `timeout` | none | How long an attempt may run. |
| `rule` | `"all_success"` | When the task runs, [given the tasks before it](/learn/runs-and-attempts#after-a-task-fails). |
| `lease` | 5 minutes | How long an attempt may go on [without word from the leader](/learn/leader-and-standbys#what-running-tasks-notice). |
| `limits` | none | Shared capacities the task takes. See [limits](/learn/limits). |
| `secrets` | none | The [secrets](/guides/secrets-and-connections) the task is given. |

`resources` and `mode` are accepted and written into the compiled flow. Nothing acts on them yet.

`@flow(...)` takes `namespace`, which is required, `schedule` and `catch_up` (see [schedules](/learn/schedules)), and `max_active_runs` and `max_active_tasks`, both 16 by default.

## Compiling

```sh
python -m ostro compile MODULE --image DIGEST --pool NAME --out DIR
```

Compiling imports the module on your machine and writes one JSON file for each flow, `limits.json`, and the source of each Python task. `--pool` names the agents that run the tasks. Instead of `--image` you can give `--code DIR`, which packs your modules so that a worker [can fetch them](/guides/published-code). The same input gives the same files.

The compiler checks, among other things:

- every input of every task is bound, and its type fits;
- no tasks wait for each other in a cycle;
- ids are unique and made of letters, digits, `_`, `.` and `-`;
- options have valid values, and a task does not need more of a limit than the limit has;
- the schedule is one the server accepts;
- a flow has at most 4,000 tasks.

It reports all problems together, and writes nothing if there is one. This file, `broken.py`, has two:

```python
from ostro import flow, task


@task
def count() -> str:
    return "3"


@task
def double(n: int) -> int:
    return n * 2


@flow(namespace="shop")
def bad() -> None:
    double(count())
    if double(1):
        pass
```

```text
flow `bad` (broken.py:17): `if`, `while`, `and`, `or` or `not` on a task's output or a flow parameter: it has no value while the flow is compiled. Branch and map blocks are not available yet. Control flow must be declared in the graph, not computed at compile time.
flow `bad`, task `double` (broken.py:16), parameter `n`: expects int but task `count` gives str
```

The server checks the JSON again when you publish it. It runs none of your code.

## Versions

The version of a flow is the SHA-256 of its compiled form. That includes the graph, the types, the options, the image, the pool and a hash of each task function's source.

Publishing a version makes it the one that new runs use. A run keeps the version it was created with until it ends. Publishing an older version again makes it current again. A deactivated flow gets no new runs.

::: warning A version does not fix the code on a worker
By default a worker runs the modules that its runner host loaded when it started, whatever version a run has. A version fixes its code only when it is [published code](/guides/published-code). See [what a worker runs](/learn/what-a-worker-runs).
:::

## Next

[Runs and attempts](/learn/runs-and-attempts): what happens when a flow runs. To write your own, start with [the guide](/guides/write-a-flow).
