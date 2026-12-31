# The Rust SDK

Flows and their tasks written in Rust. A project builds **one program**: it compiles the project's flows into the
description the server takes, and a worker runs each of their tasks as a command of that same program. Nothing changes
on the server or the agent.

## Install

The crate is not published to a registry. Depend on it by path, from a checkout of this repository:

```toml
[dependencies]
ostro = { path = "../ostro/sdk/rust" }
serde = { version = "1", features = ["derive"] }
```

It needs Rust 1.100 or later.

## The example

[`examples/pipeline/src/main.rs`](examples/pipeline/src/main.rs) is a flow of four tasks: `extract` makes a day's
orders, `count` and `revenue` read them side by side, `report` puts the two together. `revenue` fails its first attempt
by design and is retried.

```rust
#[derive(Serialize, Deserialize)]
struct Order {
    id: i64,
    day: Date,
    city: String,
    amount: f64,
}

/// What `count` and `revenue` take: the field's name is the input's.
#[derive(Deserialize)]
struct Orders {
    orders: Ref<Table<Order>>,
}

fn count(input: Orders) -> Result<i64> {
    let mut count = 0;
    for order in input.orders {
        order?;
        count += 1;
    }
    Ok(count)
}

// `extract`, `revenue` and `report` are functions of the same kind.

fn flows() -> Vec<Flow> {
    let extract = task("extract", extract).timeout(Duration::from_secs(600));
    let count = task("count", count);
    let retry = Retry { max_attempts: 3, delay: Duration::from_secs(1), ..Retry::default() };
    let revenue = task("revenue", revenue).retry(retry);
    // At most two reports at once, over all runs of all flows.
    let report = task("report", report).limit(Limit { name: "reports", capacity: 2 }, 1);

    let mut flow = Flow::new("examples", "orders_rust").schedule(daily("03:00", "UTC"));
    // A scheduled run is given no parameters, so each has a default.
    let day = flow.param_or("day", Date::from("2026-01-01"));
    let size = flow.param_or("count", 1000_i64);

    let orders = flow.call(extract.with("day", day).with("count", size));
    let number = flow.call(count.with("orders", orders));
    let total = flow.call(revenue.with("orders", orders));
    flow.call(report.with("day", day).with("orders", number).with("revenue", total));
    vec![flow]
}

fn main() -> ExitCode {
    ostro::main(flows())
}
```

Build it, compile the flow, publish it and start a run:

```sh
cargo build --release -p pipeline
target/release/pipeline ostro compile --out compiled
ostro-server check-flow compiled/orders_rust.json
ostro-server set-limit reports 2                    # for each entry of compiled/limits.json
ostro-server put-flow compiled/orders_rust.json
ostro-server trigger orders_rust first-run '{"count": 10}'
```

A task is a function of one struct, whose fields are its inputs, or of `()`. It returns its one output, or `()`, in a
`Result` with any error that can be printed.

## Values and types

| Rust | Python | Note |
| --- | --- | --- |
| `bool`, `String` | `bool`, `str` | |
| `i8` to `i64`, `u8` to `u64`, `isize`, `usize` | `int` | Within 64 bits signed: a larger `u64` fails the attempt. `i128` and `u128` are refused. |
| `f32`, `f64` | `float` | `NaN` and infinity fail the attempt. An `int` output may feed a `float` input. |
| `Date`, `DateTime`, `Decimal` | `date`, `datetime`, `Decimal` | Text, in the form Python writes: `2026-12-31`; `2026-12-31T06:00:00+00:00`, not `Z`; `9.50`, not `9,50` or `1e3`. Another form fails where it is written or read. |
| `Vec<T>` | `list[T]` | |
| `Option<T>` | `T \| None` | |
| `HashMap` and `BTreeMap` with string keys, `serde_json::Value` | `dict` | The description says any JSON. What a map holds is still checked, in constants and in what a task reads. |
| a struct | a `Schema` or dataclass | |
| an enum whose variants hold nothing | an `Enum` | By the names serde gives the variants. |
| `Ref<T>` | `Ref[T]` | Through storage, as one JSON file, read whole. |
| `Ref<Table<Row>>` | `Ref[Table[Row]]` | Through storage, as JSON lines, written and read a row at a time. |

A value without `Ref` travels inline and may be at most 4,096 bytes of JSON.

An integer too large for 64 bits is refused where a task of these SDKs writes it. One that a program without an SDK puts
into a file passed by reference is read into `serde_json::Value` as a float.

A flow may have tasks in Python and in Rust, and either reads what the other wrote. An input is accepted if it has at
least what its field names: a writer may have more fields.

The compile step learns a type from how serde reads it, by handing it made-up values. It therefore refuses tuples, fixed
arrays, bytes, enums with data, `#[serde(alias)]`, and types that will not read an empty text, such as `IpAddr`. A struct
with `#[serde(flatten)]` is refused or typed as any JSON.

## Retries, timeouts and limits

```rust
let fetch = task("fetch", fetch)
    .retry(Retry { max_attempts: 3, delay: Duration::from_secs(10), backoff: 2.0, ..Retry::default() })
    .timeout(Duration::from_secs(600))
    .limit(Limit { name: "database", capacity: 4 }, 1);
```

- **`retry`**: one attempt unless said. The wait is a minute, grows by `backoff` (1 unless said) and stops growing at
  `max_delay` (an hour). A `delay` of zero is no wait. `max_attempts` of 0 is refused.
- **`timeout`**: none unless said. **`lease`**: how long an attempt goes on when no renewal of it is answered, five
  minutes unless said.
- **`limit`**: a capacity shared by name by the tasks of all flows; the operator sets it with `set-limit`.
- **`rule`**: `AllSuccess` unless said. Under `AllDone` or `AnyFailed` the input made of what a task that did not succeed
  would have given is empty: declare it an `Option`. A `Ref` input cannot be one, so it needs its task to succeed.

A task fails by returning an error or panicking, and every failure counts against `retry`. A command task has no way to
say "do not retry this one".

`context()` gives a running task its attempt number (from 1), an idempotency key that is the same for every attempt, and
the run's partition, `None` when it has none.

## Flows and schedules

`Flow::new(namespace, id)`. Ids that differ only in case are refused.

- `with` binds an input to another call's output or to a parameter, `constant` to a value written in the flow. Every
  input is bound; `#[serde(default)]` does not make one optional.
- `after` orders two tasks without passing data.
- `param` is a parameter every run must be given, `param_or` one with a default.
- Uses of a task have the ids `name`, `name_2`, and so on; `named` gives a use an id that stays.
- **The graph is fixed when it is compiled.** There are no branches or loops over data.

A schedule is `cron(expression, tz)`, `daily("06:00", tz)`, `every(interval)` or `every_from(interval, anchor)`. The time
zone is always given, by name, such as `"UTC"` or `"Europe/Berlin"`; there is no default. A name that the building
machine does not know is refused, and on a machine with no time zone data the server decides. `catch_up` takes
`CatchUp::None` (the default), `CatchUp::Latest` or `CatchUp::All(window)`. `max_active_runs` and `max_active_tasks` are
16 unless said, and 0 is refused.

## Testing a task

`Task::test` runs one task through its files, as on a worker, with no server. Inputs are given as JSON would have them, a
table as a list of its rows. `Task::test_with` chooses what `context()` shows; it shows it on the thread the task runs
on, not on threads the task starts.

```rust
let revenue = task("revenue", revenue);
let order = json!({"id": 1, "day": "2026-01-01", "city": "Oslo", "amount": 2.5});
let orders = json!({"orders": [order, order]});
assert_eq!(revenue.test(&orders).unwrap_err().to_string(), "the price service is not up yet");
let second = Context { attempt: 2, idempotency_key: "test".into(), partition: None };
assert_eq!(revenue.test_with(&second, &orders).unwrap(), 5.0);
```

## The two commands

```sh
PROGRAM ostro compile --out DIR [--program NAME_OR_PATH] [--pool POOL]
```

writes `DIR/<flow id>.json` for every flow and `DIR/limits.json`. It refuses a graph with a cycle, an input that is
missing or of the wrong type, and a schedule or a name that the server would not take, and then writes nothing.

- `--program` is how a worker starts your program: by default its own file name, or an absolute path. No spaces.
- `--pool` is the pool of the workers that run these tasks, `default` unless said.

The same step is the function `ostro::compile`, for a project's own tests.

```sh
PROGRAM ostro task NAME
```

is what a worker starts; you do not run it by hand.

A program with a command line of its own calls `ostro::main(flows)` when its first argument is `ostro`. `main` knows the
tasks its flows call. A program with others, such as tasks that only flows declared in Python call, gives them too:

```rust
ostro::Program::new().flow(flow).task(&score).main()
```

A Python flow calls such a task with `container(command=["PROGRAM", "ostro", "task", "score"], ...)`.

## What an operator sets on a worker

- The program, built for the worker's system, where the command names it: on the `PATH` for a bare name, or at the
  absolute path given to `--program`. For a Linux worker, build it on Linux, or cross-compile with
  `cargo build --release --target x86_64-unknown-linux-gnu` and a linker for that target.
- `OSTRO_COMMANDS` listing that name or path, **written exactly as in the description**, such as
  `OSTRO_COMMANDS="pipeline"`. A worker runs no program that is not listed.
- `OSTRO_POOL` equal to the flow's `--pool`.
- What every worker has, the Python task runner included.
- For values by reference: object storage (`OSTRO_S3_*`), or `OSTRO_LOCAL_STORAGE=yes` on a single machine.

## Limits worth knowing

- **A rebuilt program is not a new version of the flow.** The description holds the command, not the program's code, so
  publishing after a rebuild changes nothing, and runs that are under way take whatever program the worker has when each
  task starts. If a run must keep the code it began with, give the new build another name or path.
- **Workers still need Python** with the `ostro` package, also for a flow with no Python task: the task runner is what
  starts a command.
- **There is no local run command** for a flow written in Rust. `Task::test` runs one task; `python -m ostro run` runs a
  Python flow that calls your tasks.
- **An error's text is in the attempt's log**, above the line that the task runner adds. The run's own record of the
  failure says only how the program ended: `the command exited with status 1`.

## Developing the SDK

```sh
cd sdk/rust
cargo test --workspace --locked
cargo test --release -p pipeline --test speed -- --ignored --nocapture   # measures; asserts no time
```

The tests that run a real server and agent use the repository's `target/debug` (after `cargo build`) and
`python/.venv` (after `uv sync` in `python/`), or what `OSTRO_BIN` and `OSTRO_TEST_PYTHON` name. Without them they say
that they are skipped; with `CI=true` they fail. `tests/python/record.py` records what the Python SDK writes, which the
Rust tests compare with byte for byte.
