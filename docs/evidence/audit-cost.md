# What the record of who did what costs

**Result: with a row in the audit record for each `Trigger`, one server answered 3,899 calls a second in place of 4,034
with 64 calls at once, and 7,050 in place of 7,234 with 1,024 at once: about 3 % fewer, at the median of three runs. The
median answer took 15.8 ms in place of 15.1 ms, and 142.8 ms in place of 142.5 ms. The runs of one build differ from
each other by more than that, so the figures say that the cost is small and not exactly what it is.** A row takes about
410 bytes with its indexes, if its caller has a short name and one group, `alice` of `data-eng`. Every row has all the
groups of its caller, so many groups make it larger.

## Method

`crates/server/tests/trigger_rate.rs` starts a cluster on a database of its own, stops two of its three servers, and
publishes a flow of one task. Then it asks the one server for 20,000 runs by distinct keys, over 64 connections that are
open before the time counts. Each connection has one call at a time, or 16. Each call carries a token of the file, so a
caller is known. There is no agent, so no task starts: a call commits the facts of its run, its key and, after the
change, its audit row. A time is from the call to its answer, which comes after the commit.

The build before is commit 659a3fc, the build after the same with the record. Both are release builds, asked by the same
test in turn, three times, the one before always first. After the runs one line of the build after was changed: a row
takes the time of its facts in place of reading the clock once more. The figures stand for it, as that is one reading of
the clock less for each call and the row is as large. The test checks that there is a run for each key, and counts the
audit rows: none before, 20,000 after.

The machine: Apple M4 Pro, 14 cores, 24 GiB, macOS 27.3.1. Server, client and Postgres 17.12 (Linux, aarch64, `fsync`
and `synchronous_commit` on) share it. **It was not idle:** its load average was 12 to 14, from other work.

## Results

64 calls at once:

| Run | Before: calls/s, p50, p95 | After: calls/s, p50, p95 |
| --- | --- | --- |
| 1 | 3,831, 15.53 ms, 18.86 ms | 3,409, 16.39 ms, 20.79 ms |
| 2 | 4,260, 14.99 ms, 16.08 ms | 3,994, 15.80 ms, 17.59 ms |
| 3 | 4,034, 15.08 ms, 19.95 ms | 3,899, 15.82 ms, 19.17 ms |

1,024 calls at once:

| Run | Before: calls/s, p50, p95 | After: calls/s, p50, p95 |
| --- | --- | --- |
| 1 | 6,823, 142.59 ms, 231.76 ms | 7,200, 142.76 ms, 153.31 ms |
| 2 | 7,281, 142.47 ms, 143.88 ms | 7,050, 143.04 ms, 153.99 ms |
| 3 | 7,234, 142.41 ms, 154.67 ms | 6,562, 142.47 ms, 328.86 ms |

With 64 at once every run after was slower than the run before it, by 3 to 11 %. With 1,024 one of the three was faster.

The database had 19.69 MB before and 27.88 MB after at the median, so 20,000 rows took 8.2 MB.

## The list

On a table of 600,000 rows over 60 days, by `explain (analyze, buffers)`:

| Question, a page of 100 and one more | Days looked into | Blocks |
| --- | --- | --- |
| the newest, no filter | 5, of which 4 had no row | 16 |
| from the middle, no filter | 1 | 5 |
| an actor with one row in twenty | 5, of which 4 had no row | 58 |
| an actor with 12 rows in all | 60 | 124 |
| the newest by `id` alone, which the list does not ask | 60, each read whole | 13,889 |

Times of these were not measured. They are plans of the plain queries. The server asks by a cursor, whose plans, run on
the same table later, looked into the same days and as many blocks, but 132 for the actor with 12 rows.

## The locks

A page of 100 and one more, on tables of 100 rows a day, by `explain (analyze)` in a session of its own, three times in
each. The locks are those of `pg_locks` on the table, its days and their indexes before the transaction ends.

| Days | Question | Locks | To plan: first time, then | To run |
| --- | --- | --- | --- | --- |
| 60 | no filter | 305 | 18.9 ms, 0.6 to 0.9 ms | 0.1 to 0.3 ms |
| 60 | since the last day | 305 | 20.5 ms, 1.0 to 1.1 ms | up to 0.1 ms |
| 365 | no filter | 1,830 | 117.2 ms, 10.3 to 11.4 ms | 1.2 to 1.7 ms |
| 365 | since the last day | 1,830 | 120.1 ms, 12.2 to 13.5 ms | up to 0.1 ms |

The load average was 7 to 8. Many pages at once were not run, and neither was a database that has no room for more
locks.

## Not measured

A longer run, a large table that is written to, the other calls, and Postgres on a machine of its own.

The raw output is in [raw/audit-cost.txt](raw/audit-cost.txt).
