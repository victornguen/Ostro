---
title: How data moves between tasks
description: Small values travel in the journal, large ones through object storage with only a reference in the journal.
---

# How data moves between tasks

One task makes a value and the next one reads it, often on another worker. The leader has to know that the value exists. The journal records every decision and is not the place for a table of a million rows. So a value travels in one of two ways, and the task's annotations say which.

## Values in the journal

By default a task's output travels inline: the fact that records the success holds the value. The next assignment carries it to the worker.

A task has at most one output, its return value. It is JSON, typed by the annotation: numbers, text, booleans, dates, date-times, decimals, enums, lists, optional values, mappings, and records made with `Schema` or a dataclass. The compiler checks every edge between tasks against these types.

An inline value is at most 4,096 bytes of JSON. A Python task that returns more fails, with no retry; a [command task](/guides/command-tasks) is retried. A task that returns `list(range(2000))` fails with:

```text
the return value is 8891 bytes of JSON, more than the 4096 a value may have inline: declare it Ref[...] to pass it through storage
```

The parameters of a run are inline too. They are recorded with the run, and are at most 64 KiB.

## Values by reference

Wrap the type in `Ref[...]`, and the value goes through S3-compatible object storage. The journal holds only where it is. A `Table[Row]` travels this way and no other. This pair of tasks is from `examples/demo.py`:

```python
class Order(Schema):
    order_id: int
    day: date
    amount: Decimal


@task
def extract_orders(day: date, n: int) -> Ref[Table[Order]]:
    _say(f"extract_orders({day}, {n})")
    # Rows one at a time: the runner writes each away before it takes the next.
    return (Order(order_id=i, day=day, amount=Decimal(i) / 4) for i in range(n))


@task
def order_total(orders: Ref[Table[Order]]) -> Decimal:
    amount = sum((order.amount for order in orders), Decimal(0))
    _say(f"order_total = {amount}")
    log.info("the total is %s", amount)
    return amount
```

The writer returns any iterable of rows. The runner writes each row before it takes the next, so a generator never holds them all in memory. The reader gets an iterator of rows, read from storage as it goes. It can be read once.

`Ref[T]` and `T` do not convert into each other: both ends of an edge must say the same, or the flow does not compile. The columns are matched by name. A reader may name fewer columns than the writer wrote, and a missing column is an error.

## From one worker to the next

<ValueSteps />

1. The function returns. The runner checks the value against its type and writes it to a temporary file.
2. The task asks its agent for a URL to write one object. The URL works for 15 minutes.
3. The task uploads, and answers with the output's name and schema. It says nothing about where or how large.
4. The agent asks storage what is there, and builds the reference from that answer.
5. The leader records the success with the reference.
6. The reader asks its agent for a URL, and gets exactly the version that was recorded.

The agent never gives a task the storage secret: the task works with URLs that the agent signs, and each URL shows the key id. On Linux the agent also hides its own environment and memory from tasks. But if an init process of the same user started the agent, as under `docker run --init`, a task can read the secret from the environment of that process. So there the limits of a URL hold only against a task that does not do that.

## What the journal holds

| Field | Content |
| --- | --- |
| `uri` | `s3://` bucket and key. The key names the namespace, flow, run, task, attempt and output. |
| `version_id` | The version of the object that was accepted. |
| `size` | Bytes. |
| `checksum` | The object's ETag. |
| `schema` | The codec and the declared type, at most 16,384 bytes. |

A table is stored as JSON lines, one row on each line. Anything else is one JSON document. Because the reference pins a version, a later write to the same key does not change what the reader gets.

## What the workers need

Each agent of a pool that runs such flows needs the five `OSTRO_S3_*` [settings](/reference/settings), all or none, and a bucket with versioning enabled. An agent without them fails such a task as the platform's failure. Until the feature `failure-cause` is enabled, that costs one of the task's own attempts.

::: warning Limits of this today
Storage is reached over plain HTTP. A value is written with a single upload. The reader checks the number of bytes, not the checksum. Nothing deletes stored objects.
:::

The path was checked on 20 December 2026, in a Linux container (Debian 12, Python 3.12.16) with Postgres 17 and a local S3-compatible store: a table went from one task to the next, the journal held none of its rows, and an object overwritten in between did not change what was read. It was a check with five rows, not a measurement. Size and speed were not measured.

On [a run on your machine](/quick-start), values by reference are files in the run's directory, and none of this needs a store.

## What a reader of the console sees

The [console](/guides/console) shows, for each task, what it was given and what it returned.

- An inline value is shown as it is.
- A value in storage is shown by its address, version, checksum, size and schema. There is no preview of its content.
- One answer carries at most 2 MiB of values. Those that do not fit are marked as left out.
- For a run that has ended, the values come from [run history](/reference/settings). Without it the console has none.

::: warning Do not pass secrets as values
The console redacts nothing. By default whoever reaches it reads the parameters and the values. Where the server asks who calls, [roles](/guides/roles) or [a service of yours](/guides/policy-service) decide, and the permission `read` already shows the parameters of runs and the texts of failures. Task values need `read-data`.

Declare a password as a [secret](/guides/secrets-and-connections) and read it in the task. The agent then replaces it in the task's log and failure reasons, and fails a task whose output holds it. [Not every form of it is found](/guides/secrets-and-connections#know-what-is-hidden).
:::
