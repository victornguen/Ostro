---
title: Command tasks
description: Make a program in any language a task, with its inputs as files and its outputs named in a manifest.
---

# Command tasks

A compiled binary or a shell script can be a task of a flow. It gets its inputs as files and names its outputs in a manifest file. %product% is an early prototype, not usable yet.

To write a whole flow in Rust or Go, see [Write a flow in Rust or Go](/guides/rust-and-go). The SDK handles the input files and the manifest for you.

## Write the program

This wrapper is `examples/add-one.sh`. It reads a number `n` and answers with one more:

```sh
#!/bin/sh
# An example command task: it reads the number `n` it is given and answers with one more, with nothing beyond the shell,
# `cat` and `printf`.
set -eu
n=$(cat "$OSTRO_IN/n.json")
case $n in
'' | *[!0-9-]*)
    # Shell arithmetic would evaluate whatever else the file held.
    echo "add-one.sh: not a whole number: $n" >&2
    exit 1
    ;;
esac
sum=$((n + 1))
echo "add-one.sh: $n plus one is $sum"
printf '{"outputs": {"return": {"value": %s}}}\n' "$sum" >"$OSTRO_OUT/manifest.json"
```

Make it executable. The inputs come from outside, so check them before you use them.

`examples/example-task` does the same kind of work in Rust.

## Try it by hand

The arrangement is plain files and variables, so you can try the program without %product%:

```sh
mkdir -p run/in run/out
echo 41 > run/in/n.json
OSTRO_IN=$PWD/run/in OSTRO_OUT=$PWD/run/out examples/add-one.sh
cat run/out/manifest.json
```

```text
add-one.sh: 41 plus one is 42
{"outputs": {"return": {"value": 42}}}
```

## Declare it in a flow

`container` makes a task of a command. You give the types of its inputs and of its one output:

```python
from ostro import container

add_one = container(command=["add-one.sh"], inputs={"n": int}, output=int, name="add_one")
```

Call `add_one` in a flow body like any task. The compiler checks the types on every edge. The worker runs the command without a shell. `container` takes `retry`, `timeout`, `limits` and the other options of a task.

## List it for the worker

A worker runs only the programs that its operator lists in the agent's `OSTRO_COMMANDS`:

```sh
export OSTRO_COMMANDS="ostro-example-task add-one.sh"
```

The first word of the command must be in the list exactly as the flow writes it. The program must be on the worker, on `PATH` or at the path given, along with Python for the runner host. [What a worker runs](/learn/what-a-worker-runs#listed-programs) says why, and why you must never list a shell or an interpreter.

## Run it on your machine

The flow `mixed` in `examples/demo.py` has Python tasks, the Rust program and the script. Set up as in the [quick start](/quick-start), then run this from the root of the repository:

```sh
cargo build -p ostro-example-task
export PATH="$PWD/examples:$PWD/target/debug:$PATH"
export OSTRO_COMMANDS="ostro-example-task add-one.sh"
python -m ostro run demo:mixed
```

Without the list, the first command task fails and the tasks after it are skipped, as in this output of a run:

```text
square#1 failed after 0.02 s: this worker does not run the program `ostro-example-task`: its operator lists the programs a task may run in OSTRO_COMMANDS
summary skipped: a task before it did not succeed
add_one skipped: a task before it did not succeed
```

## What the program is given

The program starts in a new directory of the attempt's own, with these variables:

| Variable | Holds |
| --- | --- |
| `OSTRO_IN` | The directory with the inputs, a file for each. |
| `OSTRO_OUT` | The directory for the manifest and the output files. |
| `OSTRO_ATTEMPT` | The attempt number, from 1. |
| `OSTRO_IDEMPOTENCY_KEY` | The same for every attempt of this task in this run. Use it to make an outside write safe to repeat. |
| `OSTRO_PARTITION` | The run's partition, if it has one. |
| `OSTRO_CONTRACT` | `1`, the number of this arrangement. A program may refuse a number it does not know. |
| `OSTRO_SECRETS_IN` | The directory with a file for each [secret](/guides/secrets-and-connections#give-a-command-its-secrets) of the task, if it declares any. |

The program does not get the run's parameters. Pass what it needs as inputs.

## Pass a table in storage

An output declared `Ref[...]` is a file under `OSTRO_OUT`. The manifest names it and says what it holds. This script writes the numbers from 1 to `n` as a table, one JSON object on each line:

```sh
#!/bin/sh
# Writes the numbers from 1 to n as a table: one JSON object a line.
set -eu
n=$(cat "$OSTRO_IN/n.json")
case $n in
'' | *[!0-9]*)
    echo "count-to.sh: not a whole number: $n" >&2
    exit 1
    ;;
esac
i=1
while [ "$i" -le "$n" ]; do
    printf '{"i": %s}\n' "$i"
    i=$((i + 1))
done >"$OSTRO_OUT/rows.jsonl"
schema='{"codec": "jsonl", "type": {"kind": "table", "columns": {"i": {"kind": "int"}}}}'
printf '{"outputs": {"return": {"file": "rows.jsonl", "schema": %s}}}\n' "$schema" >"$OSTRO_OUT/manifest.json"
```

A Python task reads it as it reads any [table by reference](/learn/data#values-by-reference):

```python
from ostro import Ref, Schema, Table, container, flow, task


class Row(Schema):
    i: int


add_one = container(command=["add-one.sh"], inputs={"n": int}, output=int, name="add_one")
count_to = container(
    command=["count-to.sh"], inputs={"n": int}, output=Ref[Table[Row]], name="count_to"
)


@task
def total(rows: Ref[Table[Row]]) -> int:
    return sum(row.i for row in rows)


@flow(namespace="tutorial")
def counting(n: int = 7) -> None:
    total(count_to(add_one(n)))
```

The worker needs the new script as it needs `add-one.sh`. Save it as `count-to.sh` in a directory on `PATH`, make it executable with `chmod +x count-to.sh`, and list it:

```sh
export OSTRO_COMMANDS="add-one.sh count-to.sh"
```

On a cluster, the `Ref` output also needs object storage, set by the agent's [`OSTRO_S3_*` settings](/reference/settings).

A Python reader checks the schema that you write against its own type. A table has the codec `jsonl`, and any other value `json`.

For an input by reference, `in/x` holds the stored bytes and `in/x.ref.json` holds `uri`, `version_id`, `checksum`, `size` and `schema`.

## How it ends

The task succeeds if the program exits with status 0 and its manifest fits the declaration. Otherwise the attempt fails as it would on a Python exception, and is retried as your `retry` says. The reason is the exit status or signal, or what is wrong with the manifest.

- An inline output is `{"value": ...}`, at most 4,096 bytes of JSON. An output by reference is `{"file": ..., "schema": ...}`.
- A task with no output needs no manifest.
- The worker refuses a file outside `OSTRO_OUT`, also one reached through a link.
- The worker does not check the types of inline outputs. A Python task that reads one of the wrong type fails.

::: warning Finish before you exit
Do not exit before everything you started has finished writing. Do not signal the whole process group, as `trap 'kill 0' EXIT` does in a shell: that also ends the process that runs your command, and the attempt fails.
:::

A command task cannot run in an image of its own yet: a flow that names one compiles, and the worker refuses the task. A command task gets no CPU or memory limit.
