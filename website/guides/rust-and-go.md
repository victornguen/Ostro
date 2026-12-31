---
title: Write a flow in Rust or Go
description: Write a whole flow and its tasks in Rust or Go, publish it, and set up the worker that runs it.
---

# Write a flow in Rust or Go

A flow and its tasks can be written in Rust or in Go, with the SDK of that language. The two SDKs follow one design. Java and Kotlin SDKs are not built. %product% is an early prototype, not usable yet.

## How it works

A project builds one program with the SDK. That program compiles the project's flows into the descriptions that the server takes. A worker runs each of their tasks as a [command](/guides/command-tasks) of the same program, so nothing changes on the servers or the agents.

## Depend on the SDK

Neither SDK is published to a registry. Depend on it by path, from a checkout of the repository. The Go module path `ostro.invalid/sdk` is a placeholder. Rust needs 1.100 or later. Go needs 1.25 or later, and its SDK uses the standard library only.

::: code-group

```toml [Rust]
# Cargo.toml
[dependencies]
ostro = { path = "../ostro/sdk/rust" }
serde = { version = "1", features = ["derive"] }
```

```text [Go]
// go.mod
require ostro.invalid/sdk v0.0.0

replace ostro.invalid/sdk => ../ostro/sdk/go
```

:::

## The example

The same flow in both languages. `extract` makes a day's orders, `count` and `revenue` read them side by side, and `report` puts the two together. `revenue` fails its first attempt on purpose and is retried.

::: code-group

```rust [Rust]
use std::process::ExitCode;
use std::time::Duration;

use ostro::{Date, Flow, Limit, Ref, Result, Retry, Table, context, daily, task};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Order {
    id: i64,
    day: Date,
    city: String,
    amount: f64,
}

#[derive(Deserialize)]
struct Extract {
    day: Date,
    count: i64,
}

/// The orders of a day, made up here where a real task would query them. Rows are written one at a time.
fn extract(Extract { day, count }: Extract) -> Result<Ref<Table<Order>>> {
    let orders = (1..=count).map(move |id| Order {
        id,
        day: day.clone(),
        city: if id % 2 == 0 { "Oslo".into() } else { "Zürich".into() },
        amount: id as f64 * 0.25,
    });
    Ok(Ref(Table::new(orders)))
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

fn revenue(input: Orders) -> Result<f64> {
    // Stands for a service that is not up yet. An error fails the attempt, and `retry` gives the task another.
    if context().is_some_and(|running| running.attempt == 1) {
        return Err("the price service is not up yet".into());
    }
    let mut total = 0.0;
    for order in input.orders {
        total += order?.amount;
    }
    Ok(total)
}

#[derive(Deserialize)]
struct Report {
    day: Date,
    orders: i64,
    revenue: f64,
}

fn report(Report { day, orders, revenue }: Report) -> Result<String> {
    Ok(format!("{day}: {orders} orders, {revenue:.2}"))
}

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

```go [Go]
package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"ostro.invalid/sdk"
)

// Order is one row of the table that extract returns. The json names are the columns.
type Order struct {
	ID     int        `json:"id"`
	Day    ostro.Date `json:"day"`
	City   string     `json:"city"`
	Amount float64    `json:"amount"`
}

// The inputs of a task are the fields of a struct.
type extractInput struct {
	Day   ostro.Date `json:"day"`
	Count int        `json:"count"`
}

// The orders of a day, made up here where a real task would query them. Rows are written one at a time.
var extract = ostro.NewTask("extract", func(_ context.Context, in extractInput) (ostro.Ref[ostro.Table[Order]], error) {
	return ostro.Ref[ostro.Table[Order]]{V: func(yield func(Order, error) bool) {
		for id := 1; id <= in.Count; id++ {
			city := "Zürich"
			if id%2 == 0 {
				city = "Oslo"
			}
			if !yield(Order{ID: id, Day: in.Day, City: city, Amount: float64(id) * 0.25}, nil) {
				return
			}
		}
	}}, nil
}, ostro.Options{Timeout: 10 * time.Minute})

// What count and revenue take: the field's name is the input's.
type ordersInput struct {
	Orders ostro.Ref[ostro.Table[Order]] `json:"orders"`
}

var count = ostro.NewTask("count", func(_ context.Context, in ordersInput) (int, error) {
	count := 0
	for _, err := range in.Orders.V {
		if err != nil {
			return 0, err
		}
		count++
	}
	return count, nil
})

var revenue = ostro.NewTask("revenue", func(ctx context.Context, in ordersInput) (float64, error) {
	// Stands for a service that is not up yet. An error fails the attempt, and Retry gives the task another.
	if ostro.FromContext(ctx).Attempt == 1 {
		return 0, errors.New("the price service is not up yet")
	}
	total := 0.0
	for order, err := range in.Orders.V {
		if err != nil {
			return 0, err
		}
		total += order.Amount
	}
	return total, nil
}, ostro.Options{Retry: ostro.Retry{MaxAttempts: 3, Delay: time.Second}})

type reportInput struct {
	Day     ostro.Date `json:"day"`
	Orders  int        `json:"orders"`
	Revenue float64    `json:"revenue"`
}

// At most two reports at once, over all runs of all flows.
var reports = ostro.Limit{Name: "reports", Capacity: 2}

var report = ostro.NewTask("report", func(_ context.Context, in reportInput) (string, error) {
	return fmt.Sprintf("%s: %d orders, %.2f", in.Day, in.Orders, in.Revenue), nil
}, ostro.Options{Limits: []ostro.LimitUse{reports.Use(1)}})

var orders = ostro.Flow{
	Namespace: "examples",
	ID:        "orders_go",
	Schedule:  ostro.Daily("03:00", "UTC"),
	// The body runs when the flow is compiled: it wires the tasks, and sees no values.
	Body: func(g *ostro.Graph) {
		// A scheduled run is given no parameters, so each has a default.
		day := ostro.Param(g, "day", ostro.Date("2026-01-01"))
		size := ostro.Param(g, "count", 1000)

		rows := extract.Call(g, ostro.Args{"day": day, "count": size})
		number := count.Call(g, ostro.Args{"orders": rows})
		total := revenue.Call(g, ostro.Args{"orders": rows})
		report.Call(g, ostro.Args{"day": day, "orders": number, "revenue": total})
	},
}

func main() { ostro.Main(orders) }
```

:::

A task is a function of one struct, whose fields are its inputs. In Go it also takes a context. It returns one output or an error. In Go, make tasks at package level: a worker finds a task by its name among those the program has made.

The graph is fixed when it is compiled. There are no branches or loops over data.

## Build, publish and run

First [set up the worker](#set-up-the-worker). Then run these in `sdk/rust` or in `sdk/go` of a checkout, with `ostro-server` on `PATH` and `OSTRO_SERVERS` naming your cluster:

::: code-group

```sh [Rust]
cargo build --release -p pipeline
target/release/pipeline ostro compile --out compiled
ostro-server check-flow compiled/orders_rust.json
ostro-server set-limit reports 2                    # for each entry of compiled/limits.json
ostro-server put-flow compiled/orders_rust.json
ostro-server trigger orders_rust first-run '{"count": 10}'
```

```sh [Go]
go build -o pipeline ./example
./pipeline ostro compile --out compiled
ostro-server check-flow compiled/orders_go.json
ostro-server set-limit reports 2                    # for each entry of compiled/limits.json
ostro-server put-flow compiled/orders_go.json
ostro-server trigger orders_go first-run '{"count": 10}'
```

:::

Every program that uses an SDK has two commands:

- `PROGRAM ostro compile --out DIR [--program NAME_OR_PATH] [--pool POOL]` writes `DIR/<flow id>.json` for each flow and `DIR/limits.json`. A graph with a cycle, a missing input or an input of the wrong type is refused, and then nothing is written. `--program` is how a worker starts the program: its file name by default, or an absolute path, without spaces. `--pool` is `default` unless you say otherwise.
- `PROGRAM ostro task NAME` is what a worker starts. You do not run it by hand.

## Types

| Python | Rust | Go | Note |
| --- | --- | --- | --- |
| `bool`, `str` | `bool`, `String` | `bool`, `string` | |
| `int` | `i8` to `i64`, `u8` to `u64`, `isize`, `usize` | `int`, `int8` to `int64`, `uint8` to `uint32` | Within 64 bits signed. In Rust a larger `u64` fails the attempt, and `i128` and `u128` are refused. In Go `uint` and `uint64` are refused. |
| `float` | `f32`, `f64` | `float32`, `float64` | `NaN` and infinity fail the attempt. An `int` output may feed a `float` input. |
| `date`, `datetime`, `Decimal` | `Date`, `DateTime`, `Decimal` | `ostro.Date`, `ostro.DateTime`, `ostro.Decimal` | Text in the form Python writes: `2026-12-31`, `2026-12-31T06:00:00+00:00` and not `Z`, `9.50`. |
| `list[T]` | `Vec<T>` | `[]T` | Go writes a nil `[]T` as an empty list. |
| `T \| None` | `Option<T>` | `*T` | |
| `dict` | `HashMap` and `BTreeMap` with string keys, `serde_json::Value` | `map[string]T`, `map[string]any` | The description says any JSON. |
| a `Schema` or dataclass | a struct | a struct | |
| an `Enum` | an enum whose variants hold nothing | none | Rust uses the names that serde gives the variants. A Python enum cannot feed a Go `string`. |
| `Ref[T]` | `Ref<T>` | `ostro.Ref[T]` | Through storage, as one JSON file, read whole. In Go the value is in `.V`. |
| `Ref[Table[Row]]` | `Ref<Table<Row>>` | `ostro.Ref[ostro.Table[Row]]` | Through storage, as JSON lines, written and read a row at a time. |

The compile step refuses what it cannot describe. In Rust that includes tuples, fixed arrays, bytes, enums with data and `#[serde(alias)]`; a struct with `#[serde(flatten)]` is refused or typed as any JSON. In Go it includes embedded fields, types that write their own JSON such as `time.Time`, bytes, fixed arrays, and map keys that are not strings.

## Values by reference and tables

A value without `Ref` travels inline and may be at most 4,096 bytes of JSON. Anything larger goes through storage: declare it `Ref`. A table of rows is `Ref` of `Table`, and is written and read a row at a time, so it need not fit in memory at once.

In the example Rust returns `Ref(Table::new(orders))` from an iterator, and reads rows with `for order in input.orders`. Go returns `ostro.Ref[ostro.Table[Order]]{V: ...}` with a function that yields the rows, or with `ostro.Rows(rows)`, and ranges over `.V`. In both, each row comes with a possible error: handle it.

An input is accepted if it has at least what its field names: the writer may have more fields.

## Retries, timeouts and limits

::: code-group

```rust [Rust]
let fetch = task("fetch", fetch)
    .retry(Retry { max_attempts: 3, delay: Duration::from_secs(10), backoff: 2.0, ..Retry::default() })
    .timeout(Duration::from_secs(600))
    .limit(Limit { name: "database", capacity: 4 }, 1);
```

```go [Go]
var database = ostro.Limit{Name: "database", Capacity: 4}

var fetch = ostro.NewTask("fetch", fetchFn, ostro.Options{
	Retry:   ostro.Retry{MaxAttempts: 3, Delay: 10 * time.Second, Backoff: 2},
	Timeout: 10 * time.Minute,
	Limits:  []ostro.LimitUse{database.Use(1)},
})
```

:::

- A task gets one attempt unless you say otherwise. The wait between attempts is a minute, grows by the backoff factor, 1 by default, and stops growing at an hour unless you set the longest wait.
- There is no timeout unless you set one. The lease is five minutes unless you set it.
- A limit is a capacity that tasks of all flows share by name. An operator sets it with `set-limit`.
- The trigger rule is `AllSuccess` unless you set another with `rule` in Rust or `Rule` in Go. Under `AllDone` or `AnyFailed` (`ostro.AllDone` and `ostro.AnyFailed` in Go), the input fed by a task that did not succeed is empty: declare it `Option<T>` or `*T`. A `Ref` input cannot be optional, so it needs its task to succeed.
- In Go a zero means "not said". `Delay: 0` waits a minute, `ostro.NoDelay` is no wait, and `MaxAttempts: 0` is one attempt. In Rust a delay of zero is no wait, and `max_attempts` of 0 is refused.

A task fails by returning an error or by panicking, and every failure counts against the retries. A running task can read its attempt number, an idempotency key that is the same for every attempt, and the run's partition: `context()` in Rust, `ostro.FromContext(ctx)` in Go. The Go context is not cancelled at a timeout: the worker ends the process.

## Test one task

Both SDKs run one task through its files, as a worker does, with no server.

::: code-group

```rust [Rust]
let revenue = task("revenue", revenue);
let order = json!({"id": 1, "day": "2026-01-01", "city": "Oslo", "amount": 2.5});
let orders = json!({"orders": [order, order]});
assert_eq!(revenue.test(&orders).unwrap_err().to_string(), "the price service is not up yet");
let second = Context { attempt: 2, idempotency_key: "test".into(), partition: None };
assert_eq!(revenue.test_with(&second, &orders).unwrap(), 5.0);
```

```go [Go]
order := Order{ID: 1, Day: "2026-01-01", City: "Oslo", Amount: 2.5}
in := ordersInput{ostro.Ref[ostro.Table[Order]]{V: ostro.Rows([]Order{order, order})}}
_, err := revenue.Test(context.Background(), in) // "the price service is not up yet"
second := ostro.WithContext(context.Background(), ostro.Context{Attempt: 2, IdempotencyKey: "test"})
total, err := revenue.Test(second, in) // 5
```

:::

## Set up the worker

The operator of each worker in the pool sets up:

- The program, built for the worker's system, where the command names it: on `PATH` for a bare name, or at the absolute path given to `--program`. Put it in the image of the pool's workers.
- `OSTRO_COMMANDS` with that name or path, written exactly as in the description, such as `OSTRO_COMMANDS="pipeline"`. A worker runs no program that is not listed.
- `OSTRO_POOL` equal to the flow's `--pool`.
- Python with the `ostro` package, also for a flow with no Python task: the runner host that starts a command is Python.
- For values by reference, object storage with the [`OSTRO_S3_*` settings](/reference/settings#object-storage), or `OSTRO_LOCAL_STORAGE=yes` on a single machine. The example needs one of the two.

For a Linux worker, build the program on Linux or cross-compile it. Rust: `cargo build --release --target x86_64-unknown-linux-gnu`, with a linker for that target. Go: `GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build`.

Both examples build a program named `pipeline`. If one pool runs both, give one of them another name.

## Mix languages in one flow

A flow declared in Python can call compiled tasks as [command tasks](/guides/command-tasks), and either side reads what the other wrote. A flow declared in Rust or Go holds only its own tasks. This flow gives rows made in Python to `revenue` of the example:

```python
from datetime import date, timedelta

from ostro import Ref, Retry, Schema, Table, container, flow, task


class Order(Schema):
    id: int
    day: date
    city: str
    amount: float


revenue = container(
    command=["pipeline", "ostro", "task", "revenue"],
    inputs={"orders": Ref[Table[Order]]},
    output=float,
    name="revenue",
    retry=Retry(max_attempts=3, delay=timedelta(seconds=1)),
)


@task
def make_orders(day: date) -> Ref[Table[Order]]:
    return [Order(id=1, day=day, city="Oslo", amount=2.5)]


@flow(namespace="examples")
def orders_mixed(day: date = date(2026, 1, 1)) -> None:
    revenue(make_orders(day))
```

The program can run every task that it has made, whether a flow of its own calls it or not. In Go, `ostro.Main` knows every task made with `NewTask`. In Rust, `ostro::main` knows the tasks that its flows call; give it others with `ostro::Program::new().flow(flow).task(&score).main()`.

## Speed

A task that does nothing is not faster: a command is still started by the Python runner host. What is faster is the task's own work. In these measurements it took 4.7 times less in Rust and 6.6 times less in Go on a sum, and 3.8 times less in Go on reading a table.

| Session | What was timed | Python task | Compiled task |
| --- | --- | --- | --- |
| Rust | a run of one task that does nothing | 258 and 263.5 ms | 266.5 and 273 ms |
| Rust | the task's time, a sum of squares up to 20,000,000 | 772.5 and 780 ms | 165.5 and 163.5 ms |
| Go | a run of one task that does nothing | 300.5 ms | 308.5 ms |
| Go | the task's time, the same kind of sum | 728.5 ms | 111 ms |
| Go | the task's time, adding up one column of a table of 51 MB | 6,131 ms | 1,632 ms |

Read these figures with their limits:

- They are medians of 20 runs, and of 5 for the table. The Rust session was run twice, so it has two figures.
- They were taken on one Apple M4 Pro with 14 cores, on macOS, with a real server and agent. The machine was busy with other builds both times, so an idle machine gives other figures.
- The two languages were measured in separate sessions, each against Python. Read a row across, not one language against the other.
- In the Rust session the server and agent were debug builds.
- Linux and a cluster were not measured.

## Limits of these SDKs

- A rebuilt program is not a new version of the flow. The description holds the command, not the program's code, so publishing after a rebuild changes nothing, and runs under way take whatever program the worker has when each task starts. To keep old code for a run, give the new build another name or path.
- The text of an error is in the attempt's log only. The run's record says `the command exited with status 1`.
- A task cannot say "do not retry".
- No one command runs a Rust or Go flow on your machine. `python -m ostro run` runs a Python flow that calls your tasks.
- No test runs a whole flow inside a test process, as the [Python test kit](/reference/testing) does.
- The SDKs are not published to registries, and the Go module path is a placeholder.

The record behind this is `docs/adr/0030-sdks-for-compiled-languages.md`.
