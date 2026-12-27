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
| `python/ostro` | the SDK, the compiler (`python -m ostro compile`) and the runner |

`python/analyzer`, `python/compiler`, `python/oracle`, the decision records 0002 to 0006 and `docs/evidence/step-*.md`
belong to the earlier design, which ran Airflow's Task SDK in the workers, and are kept for now. (`python/oracle`
recorded the answers that the core's cron test compares with.)

## What a flow can run on a worker

Only functions that were made tasks with `task`, in modules that the worker's runner host loaded, and programs that
the worker's operator listed. The host loads the modules it is started with (`python -m ostro.runner MODULE...`) and
what they import, and nothing later: a flow in a new module needs the runner restarted with that module named.

A command task names a program that the worker's image holds. A worker runs only the programs that its operator lists
in the agent's `OSTRO_COMMANDS`, names or absolute paths separated by spaces, each matched as the flow writes it; unset
or empty, it runs no command task. A listed program gets any arguments a flow gives it, so never list a shell or an
interpreter that takes code or a script's path as an argument (`sh`, `bash`, `python`, `env`, `xargs`...): listing one
allows everything. Write a wrapper script for each job and list that, as `examples/add-one.sh` is.

## The console

A page in the browser that shows which runs are unfinished and why, starts a run and cancels one. A server serves it
when `OSTRO_CONSOLE_LISTEN` is set, a standby too. It has no sign-in: whoever reaches it may trigger, cancel and pause,
so an address other than loopback also needs `OSTRO_NO_AUTH=yes` (`docs/adr/0015-console.md`). With the local stack of
`compose.yaml` up, the three servers' consoles are at <http://localhost:7481>, <http://localhost:7482> and
<http://localhost:7483>.

With `OSTRO_HISTORY_URL` set to a Postgres database, the servers keep every run that ended there. The console's Runs
page then lists them, and a run whose tasks a server no longer has opens from them (`docs/adr/0016-run-history.md`).

On a Postgres server of its own this history leaves scheduling as it is, slow or away. It may also be on the journal's
server, or in the journal's own database, and then shares the disk, the write-ahead log and the read load. Nothing
deletes old runs from it, so watch its size; and past the 30 days that the journal keeps, it is the only copy of a run,
so back it up if that matters.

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
| `TEST_DATABASE_URL` | a Postgres in which the tests may create databases: the store and server suites |
| `OSTRO_TEST_PYTHON` | the interpreter of `python/.venv` after `uv sync` (`$PWD/python/.venv/bin/python`): flows run with the real agent and runner |
| `OSTRO_TEST_S3`, `OSTRO_TEST_S3_KEY`, `OSTRO_TEST_S3_SECRET` | an S3-compatible store that keeps versions, and `curl`: values passed by reference |

A Rust suite whose service is missing says `SKIPPED` and why, and fails when `CI` is set. A skipped suite is not a pass.
The Python tests of the analyzer skip, whatever `CI` says, without `TEST_DATABASE_URL` and `psql` (its baseline SQL) or
without Airflow installed.

Some tests are measurements and do nothing unless asked; their headers say how. `FAILOVERS=N` runs the Postgres
failover campaign on a Docker pair from `scripts/pg_pair.sh`, `KILLS=N` sets the number of leader kills (3 by default),
`UPGRADE_OLD_SERVER` names the older server that `scripts/old_binary.sh` builds for the rolling-upgrade test (CI sets
it), `REAL_RATE`, `LOAD_RATE` and `WARM_RUNS` size the start-rate, load and warm-start measurements, and
`KILL_ATTEMPTS` runs the agent's measurement of ending many attempts at once.
`python3 scripts/sim_mutants.py` breaks the system on purpose, one rule at a time, in a copy of the repository, and
checks that the simulator notices.

## Where things are written down

Decisions are in `docs/adr`: 0007 to 0016 describe the current design. Measurements are in `docs/evidence`, with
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
