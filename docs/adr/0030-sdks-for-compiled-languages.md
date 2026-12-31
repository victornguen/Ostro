# 0030. SDKs for compiled languages: one program that compiles its flows and runs its tasks

Status: accepted, 2026-12-31. Builds on 0020, whose contract it is written against, and on 0011.

Flows were written in Python alone. A program in another language could be one task of a Python flow (0020), with its
inputs read from files and its outputs named in a manifest by hand, and with no types that the compiler could check.
A team that writes Rust or Go wants the whole flow in its language, and tasks that do their work at that language's
speed.

## Decision

**An SDK is a library, and a project that uses it builds one program.** That program is two things.

- **The compiler of its flows.** `PROGRAM ostro compile --out DIR [--program NAME_OR_PATH] [--pool POOL]` writes what
  `python -m ostro compile` writes: one description for each flow, which `ostro-server check-flow` and `put-flow` take,
  and `limits.json`. The graph is fixed when it is compiled, as in Python.
- **Each of its tasks.** Every task of such a flow is a command task of 0020 whose command is
  `[PROGRAM, "ostro", "task", NAME]`, with no image of its own. `PROGRAM ostro task NAME` runs under contract 1: it
  refuses a contract number that it does not know, reads its inputs from `$OSTRO_IN`, calls the function, writes
  `out/manifest.json` and its files, and exits 0; on a failure it prints the reason as its last line and exits 1.

**Nothing changes in the servers, the agent, the journal or the runner.** A compiled flow is a flow of command tasks,
and what runs it was already there. `PROGRAM` is what the worker's operator lists in `OSTRO_COMMANDS`, as it is written
in the description: the program's file name by default, or the value of `--program`, which may be an absolute path.

**The first two are Rust (`sdk/rust`) and Go (`sdk/go`), and they are one design in two languages.** Each has the same
concepts under the names its language would give them: a task (a named function of typed inputs with one output, and
the options of Python's `@task` that something acts on: retry, timeout, lease, trigger rule, limits with weights), a
flow (namespace, id, typed parameters with defaults, a schedule and catch-up, the two caps, and a body that wires
outputs and parameters to inputs), values inline and by reference, what the attempt knows of itself (its number, its
idempotency key, its partition), and a helper that runs one task alone through files, with no server. `mode` and
`resources`, which the Python SDK takes and nothing acts on, are left out.

**A description is the same bytes whatever language wrote it.** The same flow written in Python, in Rust and in Go
compiles to identical files, so it has the same `version`: field order, indentation, text outside ASCII written as
`\uXXXX`, a float written as Python writes it (`2.0`, `1e-05`). Each SDK holds the description that the Python compiler
writes for one flow and a test that its own compiler writes exactly those bytes; CI also compares the two copies. The
`image` of a compiled flow is `none`: no image is named.

**Values cross languages.** An inline value is JSON, at most 4,096 bytes, with integers inside 64 bits signed. A value
by reference is declared as one (`Ref<T>`, `Ref[T]`), and a table of rows as `Ref<Table<Row>>` or
`Ref[Table[Row]]`: JSON lines, written and read a row at a time, with the schema Python writes. A Python task reads
what a Rust or Go task wrote and the reverse, in one flow, which each SDK's tests run through a real server and agent.
A date, a time and a decimal are text in the form Python writes, and are checked where they are read and where they are
written; a number that JSON cannot hold fails the attempt of the task that made it.

**Types are checked at the compile step, by the SDK.** An output that does not fit the input it is bound to, an input
that is bound to nothing, a cycle, and a type that the description cannot hold are refused there, each with the task
and the input named, and nothing is written. The server's check still refuses a cycle; it does not read types (0020).

**Each SDK is a project of its own.** The Rust one is a Cargo workspace apart from the system's, with `serde`,
`serde_json` and `sha2` and nothing of `crates/`; it passes the system's `deny.toml`. The Go one is a module of the
standard library alone. `ostro.invalid/sdk`, the Go module's path, is a placeholder until one is published: a name that no host can
answer for, so that a project without the `replace` line fetches nothing from anybody.

## What this costs

- **A worker still needs Python and the `ostro` package**: the runner host that starts a command is Python. The
  program itself starts in milliseconds, and the run of a task that does nothing is not shorter than a Python
  one's: its median was 8 to 10 ms longer in both sessions. What is faster is the task's own work.
- **A rebuilt program is not a new version.** `code_hash` covers the command as it is written, the program's name and
  the task's, not what the program does. A changed signature does change the version, since the types are described.
- **An error's text is in the attempt's log, not in the run's record**, which says `the command exited with status 1`.
- **A program cannot say "do not retry"**: contract 1 has no word for it, so an attempt that failed on its inputs is
  tried again as often as the task's retry allows.
- **No run on one machine by one command**: `python -m ostro run` takes a Python module. A flow that Python declares
  with compiled tasks in it can be run so.
- **The operator lists the program** in `OSTRO_COMMANDS` on every worker of the pool, and puts it in the pool's image.

## Measured

`docs/evidence/compiled-sdk-speed.md` has the method, the commands and every raw number. On an Apple M4 Pro (14 cores,
macOS) that was busy with other builds, through a run on that machine with the real server and agent, medians of 20:

| | Python | compiled |
| --- | --- | --- |
| Rust's session: a run of one task that does nothing | 258 and 264 ms | 267 and 273 ms |
| Rust's session: the task's own time, a sum over 20,000,000 integers | 773 and 780 ms | 166 and 164 ms |
| Go's session: a run of one task that does nothing | 301 ms | 309 ms |
| Go's session: the task's own time, the same kind of sum | 729 ms | 111 ms |
| Go's session: the task's own time, reading a table of 51 MB (median of 5) | 6,131 ms | 1,632 ms |

The two were measured apart, each against Python in its own session: a row is to be read across, not against the
other language's. Linux and a cluster were not measured.

## Not done

- Starting a command from the agent, with no Python in the path.
- The program's own digest in the version; an error's text in the record; a status that means "do not retry"; a run on
  one machine from a directory of descriptions. Each is a change to the system, not to an SDK.
- Java and Kotlin, and publishing the two SDKs to their registries.
- A whole flow run inside a test process, as the Python test kit does.

## Checked by

Each SDK's own tests: reading and writing every kind of value, the manifest's bytes, the refusals of the compile step,
the description's bytes against the Python compiler's, and the example and a mixed flow run to success through the real
server and agent, with a retry. CI runs both suites with the built server and agent; without them the tests fail there
and skip, saying why, on one's own machine.
