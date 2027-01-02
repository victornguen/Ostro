# Ostro

A workflow orchestrator built in-house. Early prototype, not usable yet.

A Rust control plane in which one leader decides what happens and records it as facts in a Postgres journal, and
standbys fold the same journal. Agents run Python tasks, written with the project's own SDK, as processes forked by a
runner host. A task may also be a command, a program in any language that the workers' image holds, which gets its
inputs as files and names its outputs in a manifest (`docs/adr/0020-command-tasks.md`). An output declared by
reference (`Ref[...]`) goes through S3-compatible storage, and only its reference travels through the journal. No code
of the run path imports Airflow.

| Path | Holds |
| --- | --- |
| `crates/core` | `decide` and `fold`: what a leader records and how every node applies it; no I/O, no clock |
| `crates/proto` | the gRPC protocol (`v2.proto`) between servers, agents and clients |
| `crates/store` | the Postgres journal: fenced batches, snapshots, takeover; the history of runs derived from it |
| `crates/server` | gateway and core in one binary: leader, standbys, takeover |
| `crates/agent` | the three-step start, leases, the runner host, the result spool, storage URLs |
| `crates/blob` | the client of S3-compatible object storage that agents and servers use |
| `crates/sim` | the deterministic simulator |
| `ui` | the browser console: a React app that each server serves |
| `website` | the documentation site, in English and Russian: `npm ci && npm run build && npm run preview` in it serves it on <http://127.0.0.1:7490> |
| `python/ostro` | the Python SDK, the compiler (`python -m ostro compile`), a run on one machine (`python -m ostro run`), the test kit (`ostro.testing`) and the runner |
| `sdk/rust`, `sdk/go` | the SDKs for Rust and Go, each a project of its own: a program that compiles its flows and runs their tasks as commands (`docs/adr/0030-sdks-for-compiled-languages.md`) |

`python/analyzer`, `python/oracle/cron.py`, the decision records 0002 to 0006 and `docs/evidence/step-*.md` come from
the earlier design, which ran Airflow's Task SDK in the workers. Nothing of it is on the path of a run. The analyzer
takes stock of existing Airflow DAGs without running them, and `cron.py` records Airflow's answers that the core's cron
test compares with.

## What a flow can run on a worker

Only functions that were made tasks with `task`, in modules that the worker's runner host loaded, and programs that
the worker's operator listed. The host loads the modules it is started with (`python -m ostro.runner MODULE...`) and
what they import, and nothing later: a flow in a new module needs the runner restarted with that module named.

A worker whose operator sets `OSTRO_CODE=yes` for the agent also runs code that is published: `python -m ostro compile
MODULE --code DIR` packs the modules under DIR, `put-flow` stores them in the bucket, and the agent fetches them for
each version. It needs the `OSTRO_S3_*` settings, with keys that may read `code/`. Start the runner host of such a worker
with libraries only: a flow whose module the host has itself loaded fails there. **Whoever may publish and write in the
bucket then runs any Python as the agent's user**, and a task may find the bucket's keys in the environment of an init
that started the agent. Where the servers ask nobody who they are, that is everyone who reaches the control port. It is
off by default, and tasks of such flows then wait for a worker that has it
(`docs/adr/0026-published-code-on-a-worker.md`).

A command task names a program that the worker's image holds. A worker runs only the programs that its operator lists
in the agent's `OSTRO_COMMANDS`, names or absolute paths separated by spaces, each matched as the flow writes it; unset
or empty, it runs no command task. A listed program gets any arguments a flow gives it, so never list a shell or an
interpreter that takes code or a script's path as an argument (`sh`, `bash`, `python`, `env`, `xargs`...): listing one
allows everything. Write a wrapper script for each job and list that, as `examples/add-one.sh` is.

## Run a flow on your machine

`python -m ostro run MODULE:FLOW` runs one flow once, without Postgres or object storage. It starts the core and the
worker that a cluster runs, the core on a journal in memory, and ends both with the run (`docs/adr/0022-local-run.md`).
It needs the two programs, `ostro-server` and `ostro-agent`, on `PATH` or in the directory that `OSTRO_BIN` names, and
Python 3.12. In this repository:

```sh
cargo build -p ostro-server -p ostro-agent
(cd python && uv sync --locked) && . python/.venv/bin/activate
export OSTRO_BIN=$PWD/target/debug PYTHONPATH=$PWD/python:$PWD/examples
```

Two runs of flows in `examples/demo.py`, as they were printed, but for the paths, cut to `...` in the traceback and to
`python` in the command:

```
$ python -m ostro run demo:chain --param n=3 --param seconds=1
note: every feature of the core is on here; a cluster may have fewer
run of chain (local-1798589756810-74300): n=3, seconds=1; no partition
double#1 started
double#1 | [chain/local-1798589756810-74300/1/double attempt 1] double(3)
double#1 succeeded after 0.11 s: 6
flaky#1 started
flaky#1 | [chain/local-1798589756810-74300/1/flaky attempt 1] flaky(6)
flaky#1 | Traceback (most recent call last):
flaky#1 |   File ".../python/ostro/runner.py", line 403, in _run
flaky#1 |     value = fn(*bound.args, **bound.kwargs)
flaky#1 |             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
flaky#1 |   File ".../examples/demo.py", line 33, in flaky
flaky#1 |     raise RuntimeError("the first attempt fails on purpose")
flaky#1 | RuntimeError: the first attempt fails on purpose
flaky#1 failed after 0.12 s: RuntimeError: the first attempt fails on purpose; attempt 2 in 1.00 s
flaky#2 started
flaky#2 | [chain/local-1798589756810-74300/1/flaky attempt 2] flaky(6)
flaky#2 succeeded after 0.14 s: 7
slow#1 started
slow#1 | [chain/local-1798589756810-74300/1/slow attempt 1] slow(7) sleeps 1 s
slow#1 | 2026-12-30 03:16:00,019 INFO demo: slept 1 s
slow#1 succeeded after 1.15 s: 7
total#1 started
total#1 | [chain/local-1798589756810-74300/1/total attempt 1] total(6, 7) = 13
total#1 succeeded after 0.12 s: 13
run succeeded after 3.49 s: 4 succeeded
```

This one failed, with exit status 1, because the worker was given no list of programs:

```
$ python -m ostro run demo:mixed --param n=2
note: every feature of the core is on here; a cluster may have fewer
run of mixed (local-1798589760680-74717): n=2; no partition
double#1 started
double#1 | [mixed/local-1798589760680-74717/1/double attempt 1] double(2)
double#1 succeeded after 0.11 s: 4
square#1 started
square#1 failed after 0.02 s: this worker does not run the program `ostro-example-task`: its operator lists the programs a task may run in OSTRO_COMMANDS
summary skipped: a task before it did not succeed
add_one skipped: a task before it did not succeed
run failed after 0.31 s: 1 succeeded, 1 failed, 2 skipped
```

A line begins with the task and its attempt. After `|` is what the attempt printed, with its traceback if it raised.
Each line is shown once it is complete: a progress bar that never ends its line appears when the attempt ends, or in
pieces of 64 KiB, as does any longer line. Control characters but tab are written out, as `\x1b` for an escape, so that
no output can pass for a line of the command's own. The time is that of the attempt alone, and a value after it is what
the task returned, or `a reference to N bytes` for one passed by reference. A task that waits for a limit while others
run is not mentioned until it starts.

| Option | |
| --- | --- |
| `MODULE:FLOW` | the module as Python imports it from here, and the flow in it; without `:FLOW`, the flow with the module's own name |
| `--param NAME=VALUE` | a parameter, as often as needed. Text, dates, times and decimals are written as they are, anything else as JSON |
| `--params FILE` | a JSON object with parameters; `--param` wins over it. For secrets: other users of the machine can see a command's options, and of these parameters only the names are printed. `--json` prints the values too |
| `--partition TIME` | runs it for a time its schedule is due, `2026-12-17T06:00:00Z`, or for a date on which it is due once |
| `--json` | the facts of the run on standard output, one JSON object a line, as the core committed them, with the values of all parameters; the lines above go to standard error |

The exit status is 0 only for a run that succeeded: 1, it failed; 2, there was no run, or it could not be followed to
its end; 130, it was cancelled. Ctrl-C, like Ctrl-\, cancels the run, waits for its tasks to end, which takes 10 s for
one that ignores the signal, and leaves nothing behind. A second Ctrl-C ends the wait for the run, not the wait for its
tasks. If the command itself is killed (SIGKILL), the tasks still end, but its directory stays, `ostro-*` in the
temporary directory, with what the tasks printed, the parameters and the values passed by reference in it: remove it.

What to know before trusting it:

- **Side effects are real.** Tasks run as you, with your files, environment and credentials. Only the settings of Ostro
  are taken away: of your `OSTRO_*` variables `OSTRO_COMMANDS` alone is handed on. The others that a task sees are the
  settings of this run's own worker. An idempotency key here is never one of a real run.
- **Every feature of the core is on**, and a cluster has those its operators enabled. One without `failure-cause`
  counts a failure that an agent reports of itself against the task's own attempts; a worker that is lost costs one of
  the platform's either way.
- **Not modelled:** the workers' own machine (its Python, packages, system and list of programs), the modules their
  runner was started with, limits as an operator set them, other runs beside this one, lost workers and changes of
  leader.
- **Values by reference** (`Ref[...]`) are files in the run's directory, those of failed attempts too, and go with it.
  A cluster keeps them in a bucket, which differs: there a task gets a URL for one object and 15 minutes, here a path,
  so it can find and change the files of others; `uri`, `version_id` and `checksum` look different, and the checksum is
  no digest of the bytes; no network can fail or be slow; and the space is that of your temporary directory.
- **No debugger:** a task has no terminal, so `breakpoint()` fails it.
- **Retries wait as long as on a cluster**, a minute unless the task says otherwise.
- `--partition` makes a run by hand. The scheduled run of the same partition is another run.

The run's directory has to be safe from other users. If it is refused, or its path is too long for a socket, set
`TMPDIR` to another place, such as a `/tmp` with the sticky bit. A volume of mode 0777 without that bit, as some CI
executors and containers have, does not do. Whoever drives `ostro-server local` without this command keeps the directory
of compiled flows as private: who can write in it decides what runs.

## Test a flow

`ostro.testing.run` is that command as a function: it runs a flow once, with the core and the worker of a cluster, and
gives back what became of it (`docs/adr/0023-testing-a-flow.md`). It needs what the command needs, `OSTRO_BIN`
included; without the two programs it raises an error that says how to build them, and skips nothing. With the setup
above, this file is `test_orders.py`, and `python -m unittest test_orders` beside it runs it. The flow is in
`examples/demo.py`.

```python
import unittest
from datetime import date
from decimal import Decimal
from unittest import mock

import demo
import ostro
from ostro import testing


class Orders(unittest.TestCase):
    def test_the_total_is_of_all_rows(self):
        day = date(2026, 12, 17)
        run = testing.run(demo.orders, params={"day": day, "n": 2}, timeout=30)
        self.assertEqual(run.end, "succeeded", run.text)
        rows = [demo.Order(0, day, Decimal("0")), demo.Order(1, day, Decimal("0.25"))]
        self.assertEqual(run.tasks["extract_orders"].output, rows)
        self.assertEqual(run.tasks["order_total"].output, Decimal("0.25"))
        self.assertIn("order_total = 0.25", run.tasks["order_total"].printed[0])
        steps = ["extract_orders#1 started", "extract_orders#1 succeeded"]
        steps += ["order_total#1 started", "order_total#1 succeeded"]
        self.assertEqual(run.path, steps)

    def test_the_second_attempt_adds_one(self):
        attempt = ostro.Context(attempt=2, idempotency_key="k", partition=None, params={})
        with mock.patch("ostro.context", return_value=attempt):
            self.assertEqual(demo.flaky(6), 7)
```

The first test is a real run. Each task has its `state`, `attempts`, the `reason` and `cause` of its last failure, the
lines it `printed`, and its `output` as the type it declares, a table as a list of rows. A run that failed is no error:
look at `run.end`. `run.text` is what the command would have printed.

The second test is one task without a run. Called outside a flow, a task is its plain function: no core, no retry, no
timeout, no check of types. A table it returns is whatever the function returns, a generator say, and a list will do for
one it takes. Only `ostro.context()` has to be given, as here; for a module that did `from ostro import context`, patch
the name in that module. A command task runs only inside a flow.

- **The tasks run in other processes, which import the flow's module anew.** Files, parameters and environment variables
  reach them, but of the `OSTRO_*` variables only `OSTRO_COMMANDS`, which a flow with command tasks needs. `mock.patch`
  of a Python name in the test does not. The flow has to be at the top level of a module: a test file may hold its own,
  but not the script that Python was started with, nor a function.
- **Side effects are real**, as with the command: what a task writes, it writes. Give it a directory of the test's own.
- **Tasks side by side start and end in any order.** Compare the whole `path` only if each task waits for the one before,
  else the steps of one task: `[step for step in run.path if step.startswith("total#")]`.
- **Retries wait as long as on a cluster**, a minute by default, and the wait counts against `timeout`. Give a task under
  test a short one, `Retry(max_attempts=2, delay=timedelta(milliseconds=200))`.
- **`timeout`**, 60 s by default and compiling included, cancels the run and raises a `TimeoutError` with the last 200
  lines of the text. It bounds the run and not the call, which still waits for the tasks to end: 10 s more for one that
  ignores the signal, and longer if the worker or the core has to be killed.
- **What is kept is in memory and bounded:** of the text, and so of what the tasks printed, the last 4,000,000
  characters; of the values by reference 64 MiB in all. A value that would go beyond that is not read, and its `output`
  raises a `LookupError` that says so. The run itself is not affected.

## The console

A page in the browser that shows which runs are unfinished and why, starts a run and cancels one. A server serves it
when `OSTRO_CONSOLE_LISTEN` is set, a standby too. It has no sign-in: whoever reaches it may trigger, cancel and pause,
so an address other than loopback also needs `OSTRO_NO_AUTH=yes` (`docs/adr/0015-console.md`). With `OSTRO_TOKENS`
instead, a file of who may call, or `OSTRO_AUTH`, a provider or a service that says whose a token is, each call needs a
token (`docs/adr/0028-who-is-calling.md`, `docs/adr/0029-sign-in-modules.md`) or, from a browser, a session. With
`OSTRO_SESSION_KEY_FILE` the server opens one, through the provider or by a token of the file
(`docs/adr/0033-browser-sign-in.md`); the page does not offer that yet, and is refused what it asks for until somebody
has signed in, which through the provider is done at `/auth/login`. A caller may then do what a role gives it, and
`OSTRO_ADMINS` names the first administrators (`docs/adr/0031-who-may-do-what.md`), or a service of your own decides
(`docs/adr/0032-a-service-that-decides.md`). With the local stack of `compose.yaml` up, the three servers' consoles are
at <http://localhost:7481>, <http://localhost:7482> and <http://localhost:7483>.

With `OSTRO_HISTORY_URL` set to a Postgres database, the servers keep every run that ended there. The console's Runs
page then lists them, and a run whose tasks a server no longer has opens from them (`docs/adr/0016-run-history.md`).

On a Postgres server of its own this history leaves scheduling as it is, slow or away. It may also be on the journal's
server, or in the journal's own database, and then shares the disk, the write-ahead log and the read load. Nothing
deletes old runs from it unless `OSTRO_KEEP_HISTORY_DAYS` is set (`docs/adr/0035-how-long-data-is-kept.md`), so watch
its size; and past the days that the journal keeps, 30 by default, it is the only copy of a run, so back it up if that
matters.

The local stack keeps them in a second database, `history`, on the journal's Postgres. A stack whose volume is older
than that needs it made once, and until then its console says that history does not answer:

```sh
docker compose exec postgres createdb -U postgres history
```

The app is in `ui`. Its checks need Node:

```sh
(cd ui && npm ci && npm run check && npm run build)     # types, lint, unit tests, the built app
python3 scripts/check_npm_licenses.py
(cd ui && npm run e2e)                                  # in a browser, against the local stack
```

`VITE_FIXTURE=1 npm run dev` in `ui` shows the pages with made-up data and needs no servers.

## Checks

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --exclude ostro-server --locked
cargo test -p ostro-server --locked -- --test-threads=1     # one at a time: each test starts three servers
cargo run --release --locked -p ostro-sim -- 20000          # simulated runs with faults
cargo deny check
(cd python && uv sync --locked && uv run python -m unittest discover -s tests)
uv run --project python ruff format --check . && uv run --project python ruff check .
(cd python && uv run mypy)
uv run --project python python scripts/check_licenses.py
```

What they need beyond the toolchain (Rust 1.100, `protoc`, `uv`, `cargo-deny`):

| Variable | For |
| --- | --- |
| `TEST_DATABASE_URL` | a Postgres in which the tests may create databases, as a superuser (some set event triggers): the store and server suites |
| `OSTRO_TEST_PYTHON` | the interpreter of `python/.venv` after `uv sync` (`$PWD/python/.venv/bin/python`): flows run with the real agent and runner |
| `OSTRO_TEST_S3`, `OSTRO_TEST_S3_KEY`, `OSTRO_TEST_S3_SECRET` | an S3-compatible store that keeps versions, and `curl`: values passed by reference |

A Rust suite whose service is missing says `SKIPPED` and why, and fails when `CI` is set. A skipped suite is not a pass.
The Python tests of the analyzer skip, whatever `CI` says, without `TEST_DATABASE_URL` and `psql` (its baseline SQL) or
without Airflow installed.

Some tests are measurements and do nothing unless asked; their headers say how. `FAILOVERS=N` runs the Postgres
failover campaign on a Docker pair from `scripts/pg_pair.sh`, `KILLS=N` sets the number of leader kills (3 by default),
`UPGRADE_OLD_SERVER` names the older server that `scripts/old_binary.sh` builds for the rolling-upgrade test (CI sets
it), `REAL_RATE`, `LOAD_RATE` and `WARM_RUNS` size the start-rate, load and warm-start measurements,
`KILL_ATTEMPTS` runs the agent's measurement of ending many attempts at once, and `CODE_CHECKS=N` that of checking a
file of packed code.
`python3 scripts/sim_mutants.py` breaks the system on purpose, one rule at a time, in a copy of the repository, and
checks that the simulator notices.

## Where things are written down

Decisions are in `docs/adr`: 0007 to 0036 describe the current design. Measurements are in `docs/evidence`, with
their raw output in `docs/evidence/raw`:

| Gate | Result | Document |
| --- | --- | --- |
| 1,000 task starts a second, p95 under 500 ms, synchronous replication | met in 17 of 18 runs with two or more agents, and in 9 of 9 after a later change to the agent; one agent is not enough | `gate-start-rate.md` |
| 100 leader kills and 20 Postgres failovers under load | passed | `gate-failover.md` |
| 10 million simulated runs with faults | passed | `gate-simulator.md` |
| A rolling upgrade with a new fact kind under load | passed, one run | `gate-upgrade.md` |
| Outputs by reference between Python tasks, typed and pinned | passed, as a check | `gate-outputs-by-reference.md` |
| The 20 hardest flows ported | blocked: no flow repository was available | |

`agent-kill-timing.md` measures an assumption the design rests on: that an agent ends its tasks in time. It did not
hold at the largest capacity an agent allows, and holds in every run since the agent shares its reads of the process
table. The project's rules are in `AGENTS.md`.
