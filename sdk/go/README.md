# The Go SDK

Flows and their tasks written in Go. A project builds **one program**: it compiles the project's flows into the
description the server takes, and a worker runs each of their tasks as a command of that same program. Nothing changes
on the server or the agent.

## Install

The module is not published, and `ostro.invalid/sdk` is a placeholder for its path. Point your `go.mod` at a checkout of
this repository:

```
require ostro.invalid/sdk v0.0.0

replace ostro.invalid/sdk => ../ostro/sdk/go
```

It needs Go 1.25 or later and uses the standard library only.

## The example

[`example/main.go`](example/main.go) is a flow of four tasks: `extract` makes a day's orders, `count` and `revenue`
read them side by side, `report` puts the two together. `revenue` fails its first attempt by design and is retried.

```go
type Order struct {
	ID     int        `json:"id"`
	Day    ostro.Date `json:"day"`
	City   string     `json:"city"`
	Amount float64    `json:"amount"`
}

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

// extract, revenue and report are tasks of the same kind.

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

Build it, compile the flow, publish it and start a run:

```sh
go build -o pipeline ./example
./pipeline ostro compile --out compiled
ostro-server check-flow compiled/orders_go.json
ostro-server set-limit reports 2                    # for each entry of compiled/limits.json
ostro-server put-flow compiled/orders_go.json
ostro-server trigger orders_go first-run '{"count": 10}'
```

A task is a function of a context and one struct, whose fields are its inputs (named as `encoding/json` names them), or
of `struct{}` for none. It returns its one output, or `struct{}` for none, and an error. Make tasks at package level:
a worker finds a task by its name among those the program has made.

## Values and types

| Go | Python | Note |
| --- | --- | --- |
| `bool`, `string` | `bool`, `str` | |
| `int`, `int8` to `int64`, `uint8` to `uint32` | `int` | Within 64 bits signed: `uint` and `uint64` are refused. |
| `float32`, `float64` | `float` | `NaN` and infinity fail the attempt. An `int` output may feed a `float` input. |
| `ostro.Date`, `ostro.DateTime`, `ostro.Decimal` | `date`, `datetime`, `Decimal` | Text. A date and a time as `isoformat()` writes them: `2026-12-31`, `2026-12-31T06:00:00+00:00`, not `Z`; `ostro.DateTimeOf(t)` writes a `time.Time`. A decimal as `str()` writes it: `9.50`, not `9.50e0`. |
| `[]T` | `list[T]` | A nil slice is written as an empty list. |
| `*T` | `T \| None` | |
| `map[string]T`, `map[string]any` | `dict[str, T]`, `dict` | A nil map is written as an empty one. What is in it is not written into the description; the values of a `map[string]T` are still checked as `T`. |
| a struct | a `Schema` or dataclass | |
| none | an `Enum` | A Python enum cannot feed a Go `string`. |
| `ostro.Ref[T]` | `Ref[T]` | Through storage, as one JSON file, read whole. The value is in `.V`. |
| `ostro.Ref[ostro.Table[Row]]` | `Ref[Table[Row]]` | Through storage, as JSON lines, written and read a row at a time. |

A value without `Ref` travels inline and may be at most 4,096 bytes of JSON.

A flow may have tasks in Python and in Go, and either reads what the other wrote. An input is accepted if it has at
least what its field names: a writer may have more fields. Reading is as strict as in Python: a missing field, a `null`
where the type has none or a value of another kind fails the attempt.

A table is ranged over with its errors:

```go
for order, err := range in.Orders.V {
	if err != nil {
		return 0, err
	}
	total += order.Amount
}
```

A task returns one as `ostro.Ref[ostro.Table[Row]]{V: ...}`, of a function that yields the rows one at a time, or of
`ostro.Rows(slice)`.

The compile step refuses what it cannot describe: embedded fields, the `json` tag option `string`, `omitempty` on a
field that is not a pointer, types that write their own JSON (such as `time.Time`), bytes, map keys that are not
strings, fixed arrays, types that contain themselves, interfaces with methods, channels and functions.

## Retries, timeouts and limits

A zero in Go means "not said". So `Delay: 0` waits a minute (`ostro.NoDelay` is no wait), `MaxAttempts: 0` is one
attempt, and `MaxActiveRuns: 0` is 16.

```go
var database = ostro.Limit{Name: "database", Capacity: 4}

var fetch = ostro.NewTask("fetch", fetchFn, ostro.Options{
	Retry:   ostro.Retry{MaxAttempts: 3, Delay: 10 * time.Second, Backoff: 2},
	Timeout: 10 * time.Minute,
	Limits:  []ostro.LimitUse{database.Use(1)},
})
```

- **`Retry`**: one attempt unless said. The wait is a minute, grows by `Backoff` (1 unless said) and stops growing at
  `MaxDelay` (an hour).
- **`Timeout`**: none unless said. **`Lease`**: how long an attempt goes on when no renewal of it is answered, five
  minutes unless said.
- **`Limits`**: a capacity shared by name by the tasks of all flows; the operator sets it with `set-limit`.
- **`Rule`**: `ostro.AllSuccess` unless said. Under `ostro.AllDone` or `ostro.AnyFailed` the input made of what a task
  that did not succeed would have given is empty: declare it `*T`. A `Ref` input cannot be a pointer, so it needs its
  task to succeed.

A task fails by returning an error or panicking, and every failure counts against `Retry`. A command task has no way to
say "do not retry this one".

`ostro.FromContext(ctx)` gives a running task its attempt number (from 1), an idempotency key that is the same for every
attempt, and the run's partition, `""` when it has none. The context is not cancelled at a timeout: the worker ends the
process.

## Flows and schedules

`ostro.Flow` names a namespace, an `ID` and a `Body`. Flow ids that differ only in case are refused.

- `Call` binds every input, by name, to a constant, a parameter of the flow, or what another call returned.
- `g.After(a, b)` makes `a` wait for `b` without passing data.
- `ostro.Param(g, "name")` is a parameter every run must be given, with its type written `ostro.Param[int](g, "n")`;
  `ostro.Param(g, "name", value)` has a default.
- Uses of a task have the ids `name`, `name_2`, and so on; `task.Named("id")` gives a use an id that stays.
- **The graph is fixed when it is compiled.** There are no branches or loops over data.

A schedule is `ostro.Cron(expression, tz)`, `ostro.Daily("06:00", tz)` (the time as `HH:MM`) or
`ostro.Every(interval, anchor...)`. The time zone is a name, such as `"Europe/Berlin"`; `""` is UTC. A name that the
building machine does not know is refused, and on a machine with no time zone data the server decides. `CatchUp` is
`ostro.CatchUpNone` (the default), `ostro.CatchUpLatest` or a window such as `ostro.CatchUp(24*time.Hour)`. A scheduled
flow needs a default for every parameter. `MaxActiveRuns` and `MaxActiveTasks` are 16 unless said.

## Testing a task

`Test` runs one task through its files, as on a worker, with no server. The function sees attempt 1, or what
`ostro.WithContext` gives it.

```go
order := Order{ID: 1, Day: "2026-01-01", City: "Oslo", Amount: 2.5}
in := ordersInput{ostro.Ref[ostro.Table[Order]]{V: ostro.Rows([]Order{order, order})}}
_, err := revenue.Test(context.Background(), in) // "the price service is not up yet"
second := ostro.WithContext(context.Background(), ostro.Context{Attempt: 2, IdempotencyKey: "test"})
total, err := revenue.Test(second, in) // 5
```

## The two commands

```sh
PROGRAM ostro compile --out DIR [--program NAME_OR_PATH] [--pool POOL]
```

writes `DIR/<flow id>.json` for every flow and `DIR/limits.json`. It refuses a graph with a cycle, an input that is
missing or of the wrong type, two tasks of one name, and a schedule or a name that the server would not take, and then
writes nothing. Each problem is on a line of its own, with the file and line of the call where it is a task's.

- `--program` is how a worker starts your program: by default its own file name, or an absolute path. No spaces.
- `--pool` is the pool of the workers that run these tasks, `default` unless said.

```sh
PROGRAM ostro task NAME
```

is what a worker starts; you do not run it by hand.

A program with a command line of its own calls `ostro.Main(flows...)` when its first argument is `ostro`. A worker can
run every task the program has made with `NewTask`, in a flow or not, such as one that only a flow declared in Python
calls, as `container(command=["PROGRAM", "ostro", "task", "score"], ...)`. So `compile` holds the names and types of all
of them to the same rules.

## What an operator sets on a worker

- The program, built for the worker's system (for example `GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build`), where
  the command names it: on the `PATH` for a bare name, or at the absolute path given to `--program`.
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
- **There is no local run command** for a flow written in Go. `Test` runs one task; `python -m ostro run` runs a Python
  flow that calls your tasks.
- **An error's text is in the attempt's log**, above the line that the task runner adds. The run's own record of the
  failure says only how the program ended: `the command exited with status 1`.

## Developing the SDK

```sh
cd sdk/go
go test ./...
```

The tests that run a real server and agent use the repository's `target/debug` (after `cargo build`) and
`python/.venv` (after `uv sync` in `python/`), or what `OSTRO_BIN` and `OSTRO_TEST_PYTHON` name. Without them they say
that they are skipped; with `CI=true` they fail. `testdata/golden.json` is what the Python SDK writes for the flow in
`likeness_test.go`, the same file as in `sdk/rust/tests/fixtures`; the Go compiler must write the same bytes.
`SDK_GO_MEASURE=1` adds the timing of Go tasks against Python's: `go test -run Measure -v -timeout 30m`.
