---
title: SDK
description: Every name the Python SDK exports, with its signature, its parameters, what it refuses and an example.
---

# SDK

This is the reference of the Python SDK. Flows can also be [written in Rust or Go](/guides/rust-and-go); those two SDKs are described there and in the README files in `sdk/rust` and `sdk/go`.

The `ostro` package exports the 20 names below. It needs Python 3.12.

A flow's body runs once, when the flow is compiled. A task call in it adds a node to a graph and returns a handle, not
a value. The compiler reports the problems of a flow together, as one [CompileError](#compileerror). Some end the work
at once: a handle used as a value stops the flow body there, and `daily()` and `container()` refuse a bad argument as
the module is imported.
[Flows and tasks](/learn/flows-and-tasks) explains this, and [Write a flow](/guides/write-a-flow) walks through it.

| Group | Names |
| --- | --- |
| Flows and tasks | [flow](#flow), [task](#task), [container](#container), [after](#after), [Retry](#retry), [Limit](#limit) |
| Types | [Ref](#ref), [Schema](#schema), [Table](#table) |
| Schedules | [cron](#cron), [daily](#daily), [every](#every) |
| Inside a running task | [context](#context), [Context](#context-class), [secret](#secret), [connection](#connection), [Connection](#connection-class) |
| Compiling | [compile_flow](#compile_flow), [Compiled](#compiled), [CompileError](#compileerror) |

## flow

```python
def flow[**P, R](
    *,
    namespace: str,
    schedule: Schedule | None = None,
    max_active_runs: int = 16,
    max_active_tasks: int = 16,
    catch_up: CatchUp = "none",
) -> Callable[[Callable[P, R]], Flow[P, R]]
```

Makes a function a flow. The flow's id is the function's name. A flow that is called outside a flow body runs its
function as plain Python.

| Parameter | Type | Default | Accepted | Meaning |
| --- | --- | --- | --- | --- |
| `namespace` | `str` | required | 1 to 250 ASCII letters, digits, `_`, `.` or `-`, but not `.` or `..` | Part of the path under which the flow's outputs and logs are stored. |
| `schedule` | `cron()`, `daily()`, `every()` or `None` | `None` | one of those | When the flow runs by itself. `None`: only when you trigger it. |
| `max_active_runs` | `int` | `16` | 1 to 4294967295 | Runs of this flow that run at once. Others wait, the oldest starting first. |
| `max_active_tasks` | `int` | `16` | 1 to 4294967295 | Tasks of one run that may hold a place on a worker at once. |
| `catch_up` | `"none"`, `"latest"` or `timedelta` | `"none"` | a `timedelta` from 1 ms to ten years | What happens to due times that passed while nothing handled them. |

`catch_up` decides what a leader does with a schedule that is behind:

- `"none"` starts a run only when exactly one due time has passed since the last one handled. With two or more, none
  of them runs, not even the latest.
- `"latest"` starts one run, for the latest due time.
- A `timedelta` starts one run for each due time inside that window before now, and drops older ones.

The id is what a cluster knows the flow by. Two flows with one id are one flow to it, whatever their namespaces:
publishing the second makes it a new version of the first.

A flow parameter is passed by name and needs a type annotation. It cannot be `*args`, `**kwargs`, positional-only or
`Ref`. A scheduled run is given no parameters, so every parameter of a scheduled flow needs a default.

Refused at compile time:

- a bad id or namespace, a parameter as above, a default that does not fit its type;
- a flow that calls a flow: sub-flows are not available;
- a count, a `catch_up` or a schedule that is out of range;
- more than 4000 tasks;
- any use of a handle's value in the body. There is no value yet: branch and map blocks are not available.

| In the flow body you cannot use a handle in | Instead |
| --- | --- |
| `if`, `while`, `and`, `or`, `not`, a `for` loop, unpacking, `len()`, `in` | declare the control flow in the graph |
| `.attribute`, indexing, an f-string, `str()`, `int()`, `float()`, a comparison, arithmetic | compute it inside a task |

A handle inside a list, a dict or a record is refused too: pass it as an argument of its own.

```python
from ostro import flow, task


@task
def greet(name: str) -> None:
    print(f"hello {name}")


@flow(namespace="examples", max_active_runs=1)
def hello(name: str = "world") -> None:
    greet(name)
```

More: [Flows and tasks](/learn/flows-and-tasks).

## task

```python
@overload
def task[**P, R](fn: Callable[P, R], /) -> Task[P, R]
@overload
def task[**P, R](**options: Unpack[TaskOptions]) -> Callable[[Callable[P, R]], Task[P, R]]
```

Makes a function a task, as `@task` or `@task(...)`. Inside a flow body a call adds a node to the graph. Anywhere else
it runs the function. A worker runs only functions that were made tasks this way.

A task's id is the function's name. Each further use in a flow is `name_2`, `name_3`, in call order, so adding a call
renames the ones after it. `.named("id")` gives a use an id that stays.

A task is a plain function at the top level of a module that is not run as a script. `async def` and generators are
refused. Every parameter and the return value need an annotation (`-> None` if it returns nothing). `*args` and
`**kwargs` are refused.

| Option | Type | Default | Accepted | Meaning |
| --- | --- | --- | --- | --- |
| `retry` | [`Retry`](#retry) | `Retry()`, one attempt | see [Retry](#retry) | Whether a failed attempt is tried again. |
| `limits` | list or tuple of [`Limit`](#limit) or `Limit.use(n)` | none | each limit once | Capacity that the task holds while it has a place on a worker. |
| `timeout` | `timedelta` or `None` | `None` | 1 ms to ten years | The agent ends an attempt that runs longer, and `retry` applies. With `failure-cause` enabled its reason reads `it ran out of time: N ms`. If the time runs out before the agent has recorded the attempt's start, none of the task's code ran: with `failure-cause` enabled that is the platform's failure, with the reason `its record was not written before it ran out of time: N ms`; until then it uses up one of the task's own attempts. |
| `lease` | `timedelta` | 5 minutes | 1 ms to ten years | How long an attempt goes on when no renewal of it is answered. |
| `rule` | `"all_success"`, `"all_done"` or `"any_failed"` | `"all_success"` | those three | When the task is ready, see below. |
| `mode` | `"warm"` or `"pod"` | `"warm"` | those two | Checked and written into the compiled flow. Nothing acts on it. |
| `resources` | mapping of JSON values | `{}` | JSON | Checked and written into the compiled flow. Nothing acts on it. |
| `secrets` | list or tuple of `str` | none | at most 32 names, each once: 1 to 64 of `a-z`, `0-9`, `_` and `-`, a letter first | The [secrets](/guides/secrets-and-connections) that the task is given, read with [`secret`](#secret) or [`connection`](#connection). They need the feature `secrets` and an agent with `OSTRO_SECRETS`. |

A lease matters when the connection or a machine is lost: see [Runs and attempts](/learn/runs-and-attempts).

A task's upstream tasks are those whose output it takes and those named by [`after()`](#after). A task with none is
ready when its run starts, whatever its rule.

| `rule` | Ready when | Skipped when |
| --- | --- | --- |
| `all_success` | every upstream task succeeded | one failed, was cancelled, or was skipped for a failure (at once); or all ended and one was skipped for its rule |
| `all_done` | every upstream task ended, in any way | never |
| `any_failed` | every upstream task ended, and one failed or was skipped for a failure | all ended and none did |

Under `all_done` or `any_failed` an upstream task may have ended without its output. The input is then null. In a
Python task a parameter typed `T | None`, `dict`, `dict[str, Any]` or `dict[str, object]` gets `None`. Any other type
fails the attempt, and so does a `Ref[...]` parameter. A [command task](#container) gets `null` in `x.json`.

Refused at compile time: an unknown option, an option of the wrong type or out of range, a missing or unsupported
annotation, an argument that does not fit its parameter, two tasks with one id, and a cycle.

```python
from datetime import timedelta

from ostro import Retry, flow, task


@task(retry=Retry(max_attempts=3, delay=timedelta(seconds=10)), timeout=timedelta(minutes=2))
def fetch() -> int:
    return 1


@task
def report(n: int) -> None:
    print(n)


@flow(namespace="examples")
def fetch_and_report() -> None:
    report(fetch())
    report.named("report_zero")(0)
```

### Types of parameters and outputs

| Annotation | Note |
| --- | --- |
| `int`, `float`, `str`, `bool` | An integer must fit 64 signed bits. |
| `date`, `datetime`, `Decimal` | Travel as text in JSON. |
| an `Enum` | Its values need a JSON form. |
| `dict`, `dict[str, T]` | Keys are strings. |
| `list[T]` | |
| `T \| None` | Unions of two or more types besides `None` are not supported. |
| a [`Schema`](#schema) subclass or a dataclass | A record. It may not contain itself. |
| [`Ref[T]`](#ref) | Outermost only. The value is in object storage. |
| [`Table[Row]`](#table) | Rows. Use it as `Ref[Table[Row]]`. |

`bytes` is a type name the compiler knows, but it has no JSON form: inline it is refused at compile time, and as
`Ref[bytes]` it compiles and then fails when the task runs. `Any` and a bare `list` are refused.

An edge is checked by structure. A reader needs only the fields it names. A writer's enum values must be among the
reader's. `int` may go into `float`, `T` into `T | None`, and anything into a `dict`. Nothing else converts. The compiler
does not look inside a `dict`: a value that does not fit `dict[str, int]` fails the task when it runs. A constant written
in the flow body is checked against the parameter's type.

More: [Flows and tasks](/learn/flows-and-tasks).

## container

```python
def container(
    *,
    command: Sequence[str],
    inputs: Mapping[str, object],
    output: object = None,
    image: str | None = None,
    name: str = "container",
    **options: Unpack[TaskOptions],
) -> Task[..., Any]
```

A task that is a program in any language. Despite the name, it starts no container: without `image` the command runs
as a process on a worker of the flow's pool.

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `command` | list of strings, not empty | required | The program and its arguments. No shell reads them. |
| `inputs` | mapping of name to type | required | The task's parameters. Each name must be a Python name. |
| `output` | a type, or `None` | `None` | The type of the one output, named `return`. `None`: no output. |
| `image` | non-empty string or `None` | `None` | An image of its own. It compiles, but does not run: that needs a container runtime, which is not built. |
| `name` | `str` | `"container"` | The task's id: `name`, `name_2`, and so on, unless `.named()` sets it. |
| `**options` | | | Those of [`task`](#task). |

The command's first word must be listed, as written, in the worker's
[`OSTRO_COMMANDS`](/reference/settings#ostro-commands). A worker without it there refuses the task, which fails
without a retry.

The program is run in a directory of the attempt's own, with nothing on standard input. It inherits the agent's
environment, from which the storage and token settings and every variable whose name starts with `OSTRO_SECRET` are
removed, and is also given these variables.

| Variable | Holds |
| --- | --- |
| `OSTRO_CONTRACT` | The number of this arrangement of files and variables, `1`. |
| `OSTRO_IN` | A directory with the inputs. |
| `OSTRO_OUT` | A directory for the outputs. |
| `OSTRO_ATTEMPT` | The attempt's number, from 1. |
| `OSTRO_IDEMPOTENCY_KEY` | The same for every attempt of this task in this run. |
| `OSTRO_PARTITION` | The run's partition. Not set when the run has none. |
| `OSTRO_SECRETS_IN` | A directory with a file for each of the task's [secrets](/guides/secrets-and-connections#give-a-command-its-secrets). Not set when it declares none. |

| Files | What they hold |
| --- | --- |
| `$OSTRO_IN/x.json` | The value of input `x`, when it comes inline. |
| `$OSTRO_IN/x` and `$OSTRO_IN/x.ref.json` | For an input by reference: the stored bytes, and what is known of them. A table is JSON lines. |
| `$OSTRO_OUT/manifest.json` | What the program writes before it exits, at most 1 MiB. |

For an inline output the manifest is `{"outputs": {"return": {"value": ...}}}`. For a `Ref[...]` output it is
`{"outputs": {"return": {"file": "<a file under OSTRO_OUT>", "schema": {...}}}}`. The schema is
`{"codec": "json", "type": ...}`, or `"jsonl"` for a table. A task that reads it checks that type against its
parameter. The type of an inline value is not checked when the command writes it.

The attempt fails, and `retry` applies, when the program exits with a status other than 0; when an output is declared
and there is no manifest; or when a manifest does not parse or does not name exactly the declared output. The program
must not exit before everything it started has finished writing. It shares a process group with the process that runs it, so `kill 0` fails the attempt.

Refused when the flow module is imported: an input name that is not a Python name (`TypeError`). Refused at compile
time: an empty `command` or `image`. Calling the task outside a flow raises `TypeError`.

```python
from ostro import container, flow

square = container(command=["square-program"], inputs={"n": int}, output=int, name="square")


@flow(namespace="examples")
def squares(n: int = 3) -> None:
    square(square(n))
```

More: [What a worker runs](/learn/what-a-worker-runs) and [Command tasks](/guides/command-tasks).

## after

```python
def after(downstream: object, *upstream: object) -> None
```

Makes `downstream` wait for the tasks of `upstream` without passing data. The arguments are what task calls returned
in this flow body. Its upstream tasks count for its [`rule`](#task) like any other. Outside a flow body `after()` does
nothing.

Refused at compile time: the task itself in place of what calling it returned, anything that is not a handle, a handle
from another flow, a flow parameter, and an order that makes a cycle.

```python
from ostro import after, flow, task


@task
def load() -> None:
    print("loaded")


@task
def notify() -> None:
    print("done")


@flow(namespace="examples")
def load_then_notify() -> None:
    loaded = load()
    notified = notify()
    after(notified, loaded)
```

More: [Flows and tasks](/learn/flows-and-tasks).

## Retry

```python
@dataclass(frozen=True)
class Retry:
    max_attempts: int = 1
    delay: timedelta = timedelta(minutes=1)
    backoff: float = 1.0
    max_delay: timedelta = timedelta(hours=1)
```

How often a task may fail in its own code, and how long to wait in between.

| Field | Default | Accepted | Meaning |
| --- | --- | --- | --- |
| `max_attempts` | `1` | 1 to 4294967295 | Attempts that may fail in user code, the first included. `1` means no retry. |
| `delay` | 1 minute | 0 to ten years | The wait before the second attempt. |
| `backoff` | `1.0` | a finite number, 1 or more | Each wait is the one before times this. |
| `max_delay` | 1 hour | 0 to ten years | No wait is longer than this, the first one included. |

The fields are checked when a flow that uses them is compiled, not when the `Retry` is made.

An attempt whose code raises is tried again while attempts are left. A value that does not fit its declared type fails
the task without a retry, since another attempt would get the same.

Attempts lost with a worker are counted apart and do not use these up. A failure that an agent reports as the
platform's, such as its own restart while the task ran, is counted apart only once the feature
[`failure-cause`](/reference/cli#enable-feature) is enabled. Until then it uses up the task's own attempts, so with the
default of one attempt it fails the task. See [Runs and attempts](/learn/runs-and-attempts).

Here the waits are 30, 60 and 120 seconds.

```python
from datetime import timedelta

from ostro import Retry, flow, task

patient = Retry(
    max_attempts=4, delay=timedelta(seconds=30), backoff=2.0, max_delay=timedelta(minutes=10)
)


@task(retry=patient)
def call_service() -> None:
    print("calling")


@flow(namespace="examples")
def nightly_call() -> None:
    call_service()
```

## Limit

```python
@dataclass(frozen=True)
class Limit:
    name: str
    capacity: int

    def use(self, weight: int) -> LimitUse
```

A named capacity shared by every task that uses it, across flows. `limits=[database]` takes a weight of 1;
`limits=[database.use(2)]` takes 2.

| Parameter | Accepted | Meaning |
| --- | --- | --- |
| `name` | a string; a cluster takes 1 to 250 bytes, without the zero character | What the limit is called in the cluster. |
| `capacity` | 1 to 4294967295 | How much weight may be held at once. |
| `weight` | 1 to `capacity` | What one task holds of it. |

The capacity is not part of the compiled flow. Compiling writes it to `limits.json`, and the cluster gets it from
[`ostro-server set-limit`](/reference/cli#set-limit). A task that uses a limit the cluster has not been given waits.
`python -m ostro run` and [the test kit](/reference/testing) set the limits themselves.

Refused at compile time: a limit named twice on one task, a weight over the capacity, and one name with two
capacities.

```python
from ostro import Limit, flow, task

database = Limit("database", 4)


@task(limits=[database])
def read() -> None:
    print("read")


@task(limits=[database.use(2)])
def rebuild() -> None:
    print("rebuild")


@flow(namespace="examples")
def maintenance() -> None:
    read()
    rebuild()
```

More: [Limits](/learn/limits).

## Ref

```python
type Ref[T] = T
```

An annotation that says a value lives in object storage and only its reference travels. To a type checker `Ref[T]` is
`T`. It is allowed outermost on a task's parameter or return type, takes exactly one type, and is not allowed on a
flow parameter.

A `Ref` output can only feed a `Ref` parameter, and an inline output only an inline one. An output without `Ref` may
take at most 4096 bytes as JSON; a longer one fails the attempt. A task with a `Ref` input or output needs a worker
with object storage, or with [`OSTRO_LOCAL_STORAGE`](/reference/settings#ostro-local-storage), as a local run has.

```python
from ostro import Ref, flow, task


@task
def numbers(n: int) -> Ref[list[int]]:
    return list(range(n))


@task
def total(values: Ref[list[int]]) -> int:
    return sum(values)


@flow(namespace="examples")
def sums(n: int = 1000) -> None:
    total(numbers(n))
```

More: [Data](/learn/data).

## Schema

```python
@typing.dataclass_transform()
class Schema
```

The base class of records and table rows. The annotated class attributes are the fields. A subclass is a dataclass, so
a record can be written as a constant. `@dataclass(frozen=True)` above the class makes it frozen. A plain dataclass
works wherever a `Schema` subclass does.

A field's type is one of the [types above](#types-of-parameters-and-outputs). A record that contains itself is refused.

```python
from datetime import date
from decimal import Decimal

from ostro import Schema, flow, task


class Order(Schema):
    order_id: int
    day: date
    amount: Decimal


@task
def first_order(day: date) -> Order:
    return Order(order_id=1, day=day, amount=Decimal("9.50"))


@task
def show(order: Order) -> None:
    print(order.order_id, order.amount)


@flow(namespace="examples")
def one_order(day: date) -> None:
    show(first_order(day))
```

More: [Data](/learn/data).

## Table

```python
class Table[T](typing.Protocol):
    def __iter__(self) -> Iterator[T]: ...
```

Rows with the columns of `T`, a `Schema` subclass or a dataclass. A task returns any iterable of rows. A task that
takes a table gets an iterator, read from storage as it is consumed, so it can be read once.

Write it as `Ref[Table[Row]]`. The compiler also accepts `Table[Row]` without `Ref`, but a table travels only by
reference, and such a task fails when it runs. A table cannot be a constant.

```python
from ostro import Ref, Schema, Table, flow, task


class Row(Schema):
    n: int


@task
def make_rows(count: int) -> Ref[Table[Row]]:
    return (Row(n=i) for i in range(count))


@task
def sum_rows(rows: Ref[Table[Row]]) -> int:
    return sum(row.n for row in rows)


@flow(namespace="examples")
def row_sum(count: int = 10000) -> None:
    sum_rows(make_rows(count))
```

More: [Data](/learn/data).

## cron

```python
def cron(expression: str, *, tz: str = "UTC") -> Cron
```

A five-field cron schedule in the time zone `tz`: minute, hour, day of month, month, day of week.

| Field | Values |
| --- | --- |
| minute | 0 to 59 |
| hour | 0 to 23 |
| day of month | 1 to 31, or `L` for the month's last day |
| month | 1 to 12, or `jan` to `dec` |
| day of week | 0 to 7, where 0 and 7 are Sunday, or `sun` to `sat`; `5#3` is the third Friday |

A field is `*`, a value, a range (`1-5`, or `22-2`, which wraps), a step (`*/15`, `10-30/5`, `5/10`, with a step from 1
to 127) or a list of these. When neither the day of month nor the day of week is `*`, a day that matches either one
runs. Words such as `@daily` are refused.

When the zone's clock changes and the hour field is `*` or `*/1`, a time that occurs twice runs twice and a time that
is skipped does not run. With any other hour field, a repeated time runs once, at its later occurrence, and a skipped
time runs shifted forward.

The expression and the zone are checked at compile time.

```python
from ostro import cron, flow, task


@task
def report() -> None:
    print("report")


@flow(namespace="examples", schedule=cron("30 6 * * mon-fri", tz="Europe/Berlin"))
def weekday_report() -> None:
    report()
```

More: [Schedules](/learn/schedules).

## daily

```python
def daily(*, at: str = "00:00", tz: str = "UTC") -> Cron
```

Every day at `at` in the time zone `tz`. It returns the cron schedule `M H * * *`.

`at` is a time of day on a whole minute, such as `"03:00"`. `daily()` raises `ValueError` at once for a time it cannot
read, one with seconds, and one with a time zone in it. The zone itself is checked at compile time.

```python
from ostro import daily, flow, task


@task
def clean() -> None:
    print("clean")


@flow(namespace="examples", schedule=daily(at="03:00", tz="Europe/Berlin"))
def nightly_clean() -> None:
    clean()
```

More: [Schedules](/learn/schedules).

## every

```python
def every(interval: timedelta, *, anchor: datetime = EPOCH) -> Every
```

A run every `interval`. Due times are `anchor` plus whole multiples of the interval, before and after it: the anchor
sets the phase, not a start date. `EPOCH` is 1970-01-01 00:00 UTC, so with an interval that divides an hour or a day,
runs fall on each whole hour or midnight UTC.

| Parameter | Accepted |
| --- | --- |
| `interval` | 1 second to ten years |
| `anchor` | a `datetime` with a time zone, in the years 1 to 9998 |

Both are checked at compile time.

```python
from datetime import timedelta

from ostro import every, flow, task


@task
def poll() -> None:
    print("poll")


@flow(namespace="examples", schedule=every(timedelta(minutes=5)))
def poller() -> None:
    poll()
```

More: [Schedules](/learn/schedules).

## context

```python
def context() -> Context
```

The [Context](#context-class) of the running task. Outside a running task it raises `LookupError`. A test that calls a
task as a plain function replaces `ostro.context`, as below.

```python
from unittest import mock

import ostro


@ostro.task
def key() -> str:
    return ostro.context().idempotency_key


fake = ostro.Context(attempt=2, idempotency_key="k", partition=None, params={})
with mock.patch("ostro.context", return_value=fake):
    assert key() == "k"
```

More: [Runs and attempts](/learn/runs-and-attempts).

## Context {#context-class}

```python
@dataclass(frozen=True)
class Context:
    attempt: int
    idempotency_key: str
    partition: str | None
    params: Mapping[str, object]
```

The attempt a task runs in.

| Field | Meaning |
| --- | --- |
| `attempt` | Counts from 1 and rises with each further attempt. |
| `idempotency_key` | The same for every attempt of one task in one run: `{flow}/{run key}/{generation}/{task id}`. Use it to make an outside write safe to repeat. |
| `partition` | The run's partition. A scheduled run has the time it was due. A run you trigger on a cluster has `None`. |
| `params` | The run's parameters as JSON values, not decoded into your types. |

A [command task](#container) gets the first three as environment variables.

```python
import ostro
from ostro import flow, task


@task
def which_attempt() -> None:
    running = ostro.context()
    print(running.attempt, running.idempotency_key, running.partition, running.params)


@flow(namespace="examples")
def report_attempt() -> None:
    which_attempt()
```

More: [Runs and attempts](/learn/runs-and-attempts).

## secret

```python
def secret(name: str) -> str
```

The text of a secret that the running task declares in `secrets`. The worker reads it for this attempt. It raises
`LookupError` outside a running task, and for a name that the task does not declare.

```python
from ostro import flow, secret, task


@task(secrets=["api_token"])
def check_token() -> None:
    token = secret("api_token")
    print(f"the token has {len(token)} characters")


@flow(namespace="examples")
def check() -> None:
    check_token()
```

More: [Secrets and connections](/guides/secrets-and-connections).

## connection

```python
def connection(name: str) -> Connection
```

The secret of that name read as a [Connection](#connection-class): a URI or a JSON object, as Airflow reads them from a
variable `AIRFLOW_CONN_...`. It raises as [`secret`](#secret) does, and `ValueError` for a secret that is neither. The
error quotes nothing of the value.

```python
from ostro import connection, flow, task


@task(secrets=["warehouse"])
def where() -> None:
    warehouse = connection("warehouse")
    print(warehouse.type, warehouse.host, warehouse.port)


@flow(namespace="examples")
def show_where() -> None:
    where()
```

More: [Take over your Airflow connections](/guides/secrets-and-connections#take-over-your-airflow-connections).

## Connection {#connection-class}

```python
@dataclass(frozen=True)
class Connection:
    type: str | None
    host: str | None
    port: int | None
    login: str | None
    password: str | None
    schema: str | None
    extra: dict[str, Any]
```

How to reach a system outside. What the secret does not say is `None`, or empty. The text of the object, as `print` or a
log would show it, has neither `password` nor `extra`.

## compile_flow {#compile_flow}

```python
def compile_flow(target: Flow[..., object], *, image: str, pool: str) -> Compiled
```

Compiles one flow to the form the core runs. The same input gives the same bytes. Most of the time you use
[`python -m ostro compile`](/reference/cli#compile) instead.

| Parameter | Meaning |
| --- | --- |
| `target` | A function decorated with `flow`. |
| `image` | The digest of the code image, written into the flow. |
| `pool` | The pool whose agents run the flow's tasks. |

It raises [`CompileError`](#compileerror) with every problem it finds. The version of the compiled flow is the SHA-256
of its canonical JSON with `version` empty.

With the `examples` directory of the repository on `PYTHONPATH`:

```python
from demo import chain
from ostro import compile_flow

compiled = compile_flow(chain, image="local", pool="default")
print(compiled.ir["id"], [task["id"] for task in compiled.ir["tasks"]])
```

```text
chain ['double', 'flaky', 'slow', 'total']
```

More: [Publish and run](/guides/publish-and-run).

## Compiled

```python
@dataclass(frozen=True)
class Compiled:
    ir: dict[str, object]
    limits: dict[str, int]
    sources: dict[str, str]
```

What `compile_flow` returns.

| Field | Holds |
| --- | --- |
| `ir` | The flow as JSON values: what is published to a cluster. |
| `limits` | The capacity of each limit the flow uses, by name. The `ir` has no place for them. |
| `sources` | For each Python task, by its id, the source text whose hash is in the `ir`. |

```python
from demo import mixed
from ostro import compile_flow

compiled = compile_flow(mixed, image="local", pool="default")
print(sorted(compiled.sources))
```

```text
['double', 'summary']
```

The command tasks `square` and `add_one` have no Python source. More: [Publish and run](/guides/publish-and-run).

## CompileError

```python
class CompileError(Exception):
    def __init__(self, problems: list[str]) -> None
```

A flow cannot be compiled. `problems` is the list of everything found; the exception's text is the same list, one a
line. A problem names what it is about, as far as it can: the flow, the task, the file and line, the parameter.

```python
from ostro import CompileError, compile_flow, flow


@flow(namespace="two words", max_active_runs=0)
def broken() -> None:
    pass


try:
    compile_flow(broken, image="local", pool="default")
except CompileError as error:
    for problem in error.problems:
        print(problem)
```

```text
flow `broken`: the namespace must be 1 to 250 letters, digits, `_`, `.` or `-`, not 'two words'
flow `broken`: max_active_runs must be a whole number from 1 to 4294967295, not 0
```

More: [Flows and tasks](/learn/flows-and-tasks).
