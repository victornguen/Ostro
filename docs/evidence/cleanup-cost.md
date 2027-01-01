# What removing old runs from the history costs

**Result: 200,000 ended runs with 5 tasks and 6 attempts each left the history in 5.3 and 5.7 s, 1,000 at a time: about
35,000 to 37,000 runs a second. Half of the transactions took 15 ms, and the longest 0.85 s in one of the two runs and
0.38 s in the other.** Whoever writes history waits for such a transaction. With 4,000 at a time it was about one and a
half times as fast, 55,000 a second, and the longest took 1.2 s. With 200 at a time it was 24,000 a second, and the
longest took 0.17 s.

So the servers remove 1,000 at a time. No transaction takes more runs than have 20,000 tasks together, which is what
4,000 of these runs have. A pass goes on for 10 s, which here would be some 350,000 runs.

## Method

`removal_cost` in `crates/store/tests/history.rs` fills a history in a database of its own by SQL: 200,000 runs of
twenty flows with two versions each, one run a second, all of them older than the age. Each has five tasks, every one
with 200 bytes of output, and six attempts, as the fifth task failed once. Then it vacuums and analyzes the three
tables, makes a checkpoint, and calls `History::remove_old_runs` with an age of 30 days until nothing is left. That is
what a server calls. The time of a transaction is that of the whole call, with the wait for a connection. The four
rounds ran one after the other: 200, 1,000, 4,000 and 1,000 again, each on tables that were truncated and filled anew.

The machine: Apple M4 Pro, 14 cores, 24 GiB, macOS 27.3.1. The test, a release build, and Postgres 17.12 (Linux,
aarch64, `shared_buffers` 128 MB, `fsync` and `synchronous_commit` on) share it. **It was not idle:** its load average
was 10 at the start and 6 at the end, in part from other work.

## Results

| At a time | All of it | Runs a second | Transactions | Median | 99 of 100 within | Longest |
| --- | --- | --- | --- | --- | --- | --- |
| 200 | 8.5 s | 23,618 | 1,000 | 5.1 ms | 87.9 ms | 168.2 ms |
| 1,000 | 5.3 s | 37,385 | 200 | 15.2 ms | 416.1 ms | 849.2 ms |
| 4,000 | 3.6 s | 55,471 | 50 | 42.8 ms | 1.2 s | 1.2 s |
| 1,000 again | 5.7 s | 35,239 | 200 | 15.4 ms | 288.0 ms | 383.9 ms |

With all the runs there, counting the old ones, which is what a dry run does, took 21 to 31 ms. Looking for versions of
flows that no run uses took 76 to 102 ms.

The database had 740 MB before and as many after: what was deleted left no smaller file.

Why a few transactions took so much longer than the others was not looked into. Each size was run once, and 1,000 twice,
so the figures choose a size and do not say exactly what it costs.

## Not measured

- **The bloat that deleting leaves in the tables and indexes:** how soon Postgres's own vacuum makes the room usable
  again, and what reads cost until then.
- **The load on a history database that shares the journal's server:** what a removal does to the leader's commits
  there.
- A removal beside a server that writes history or beside somebody who reads it, a database whose tables do not fit into
  memory, a slower disk, and Postgres on a machine of its own.
- **Larger outputs.** Here each task had 200 bytes of them. A task may have several outputs, and each may have up to 4
  KiB in its row. Larger ones make a transaction longer, by how much was not measured here. Postgres ends one after 2 s,
  and the server then tries half as many runs (0035).
- Dropping days of the journal and of the audit record. A test has 40 of each go beside a leader that works, and checks
  that it keeps its lease, but takes no time.

The raw output is in [raw/cleanup-cost.txt](raw/cleanup-cost.txt).
