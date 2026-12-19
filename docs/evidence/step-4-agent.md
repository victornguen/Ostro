# Step 4: the real Task SDK under the agent

Measured on the earlier design; kept for the record. It is not a statement about the current code.

**Result: passed.** Measured on 2026-12-17.

`crates/server/tests/python.rs` runs server, agent and the unmodified Task SDK 1.4.1 together, on macOS (fresh
interpreters) and on Linux (forks). Both pass.

| Checked | How |
| --- | --- |
| Every kind of call recorded in Step 1 | The same DAG, now with our server instead of the recorder |
| Deferral | A trigger that fires, raises, stays silent, times out, or ends the task itself; exact numbers survive |
| Retries, reschedules, branches, mapping, triggering another DAG | Final states, number of tries, XComs |
| Unsupported calls and XComs over 64 KiB | The task fails and its log says why |
| Agent killed under a running task | The old process is dead before the second attempt starts |
| Agent and Python host killed together | The same, though only the SDK's own supervisor is left to stop the task |
| All servers gone for 12 s | The task ends, waits with its XCom request, and succeeds in its only attempt |
| Servers gone for longer than the stop deadline | The agent stops the task; it runs again later |

The outage is 12 s long here. The simulator covers 10 minutes; with real processes that was not measured.

## How long a start takes

From "dependencies met" to the first line of the task's own code, by the task's clock. Empty tasks, one agent.

| | Rate reached | p50 | p95 | p99 |
| --- | --- | --- | --- | --- |
| Fresh interpreter | 4/s | 755 ms | 828 ms | 924 ms |
| Warm, DAG parser not preloaded | 32/s | 183 ms | 200 ms | 207 ms |
| Warm | 39/s | 57 ms | 69 ms | 75 ms |
| Warm | 135/s | 57 ms | 75 ms | 85 ms |

Method: `LOAD_RATE=140 LOAD_SECONDS=20 LOAD_WIDTH=10 LOAD_AGENTS=1 LOAD_CAPACITY=32 OSTRO_TEST_PYTHON=… cargo test --release
-p ostro-server --test load -- --nocapture`, for the fresh interpreter with `LOAD_MODE=process`, `LOAD_RATE=5` and a capacity
of 16. Servers, agent, Postgres and tasks share one Linux VM with 14 cores and 4 GB in Docker on an Apple M4 Pro.
