# Ostro

In-house orchestrator that runs existing Airflow 3 DAGs: a Rust control plane, Postgres as the
journal, the real Airflow Task SDK in the workers. Working name: it lives in `core::PROJECT`, the
`ostro-` crate prefix and the proto package, nowhere else.

This milestone is a prototype that proves or disproves the design, not the finished product.
Design decisions are recorded in `docs/adr`; measured results in `docs/evidence`.

| Path | Holds |
| --- | --- |
| `crates/core` | pure state machine `(state, event, now) -> (changes, effects)`; no I/O, no async, no clock |
| `crates/proto` | gRPC protocol between the control plane, agents and clients |
| `crates/store` | Postgres schema, batched fenced writes, recovery |
| `crates/server` | gateway and core in one binary, lease handling |
| `crates/agent` | process launch, heartbeats, Execution API facade, result spool |
| `crates/blob` | client for S3-compatible object storage, signed by hand |
| `crates/http` | HTTPS client for what a server asks of other services |
| `crates/sim` | deterministic simulator: controlled time, network and crashes |
| `python/analyzer` | read-only static DAG analyzer (standard library only) |
| `python/compiler` | DAG file -> graph JSON, imported in a sandbox |

## Start and verify

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked          # store and server suites need TEST_DATABASE_URL, and the one with the
                                         # real Task SDK OSTRO_TEST_PYTHON=$PWD/python/.venv/bin/python
cargo deny check
(cd python && uv sync --locked && uv run python -m unittest discover -s tests)
uv run --project python ruff format --check . && uv run --project python ruff check .
(cd python && uv run mypy)               # strict; the files it covers are listed in python/pyproject.toml
uv run --project python python scripts/check_licenses.py
```

Tests that need a service skip when its variable is unset and say so. A skipped suite is not a pass.

## Decisions

1. Built in-house: no commercial service, no paid edition, nothing a vendor can switch off.
2. Dependencies only under the licences in `deny.toml` (Rust) and `scripts/check_licenses.py`
   (Python). Never link, vendor or copy from AGPL, GPL, SSPL or BSL projects. AGPL software may
   only run unmodified, as a separate service that the system works without. Airflow code is
   Apache-2.0: reuse is allowed with the notice kept.
3. Control plane in Rust with tokio and sqlx. Agents connect over gRPC.
4. Postgres is the only required stateful service besides S3-compatible storage. No broker.
5. One active core, two standbys. No sharding now, but every key includes a shard number.
6. The real Airflow Task SDK runs the tasks; the agent acts as its Execution API server.
   Do not reimplement operators.

## Invariants

Each has at least one automated test that fails when it is broken. Name the test `inv<N>_...`.

1. User Python never runs inside a control-plane process.
2. A task is sent to a worker only after its transition is committed to Postgres.
3. Every core write checks the lease epoch in the same transaction. An old core writes nothing.
4. At most one accepted result per task. A stale attempt token is rejected; repeating the same
   valid completion is harmless.
5. `(dag_id, run_key)` is unique: a scheduled run is never created twice.
6. State rebuilt from Postgres equals the live in-memory state after every commit.
7. Pool limits are never exceeded, including during failover. A task whose worker is missing keeps
   its slot until it is confirmed dead or its lease runs out.
8. Running tasks survive a control-plane outage of up to 10 minutes.
9. A new attempt starts only when the old worker is confirmed gone, or after the agent's own stop
   deadline plus the safety margin.
10. The core reads time only through an injected clock.

## Rules

- `crates/core` stays free of I/O: the simulator and the shadow run depend on it. CI checks it.
- The system is DAG-agnostic: no DAG, team or operator names in code. What is not known about the
  production DAGs is listed as blocked, not guessed.
- Rust: no `unwrap`, `expect` or `panic` outside tests; SQL only in `crates/store`.
- `thiserror` in libraries, `anyhow` in binaries. Comments say why, not what.
- The Task SDK and Airflow versions are pinned once, in `python/pyproject.toml`.
- Wire formats come from recorded fixtures, not from memory.
- No credentials in code, logs, fixtures or commits. Scrub recorded HTTP exchanges.
- Report measured numbers only, with hardware, method and raw results next to them. If something
  was not measured, say so.
- Never weaken, skip or delete a failing test to move on. Explain what it found.
- Record important engineering choices as short ADRs in `docs/adr`.
- Preserve unrelated working-tree changes.

Stop and ask the owner before: changing an invariant or a decision above, adding a stateful
service, adding a dependency under another licence, or dropping a required Airflow feature.

Out of scope for this milestone: UI, accounts and roles, backfill UI, sharding, multiple regions,
the Airflow bridge, DAG migration. Leave room for them, do not build them.
