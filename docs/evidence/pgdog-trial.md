# The journal through a connection pooler (PgDog): a first trial

2026-12-30. A question, not a plan: would the journal work behind PgDog, and what would the extra hop cost? PgDog is
under the AGPL-3.0; it ran here unmodified, as a process of its own, as `docs/adr/0001-licences.md` allows. Nothing of
it is in this repository, and nothing here needs it.

## What was run

The journal's own test suite, unchanged (`crates/store/tests/journal.rs`, 15 tests, one at a time), with
`TEST_DATABASE_URL` pointing at PgDog instead of Postgres. The suite makes one database for each test, and PgDog routes
only to databases named in its configuration, so each of those 16 names was listed there, all leading to the one
Postgres. Three runs for each setting.

| Setting | Passed | What failed |
| --- | --- | --- |
| Postgres directly | 15 of 15, three runs | |
| PgDog, session mode | 15 of 15, three runs | |
| PgDog, transaction mode | 12 of 15, three runs | `a_standby_hears_of_a_commit`: `LISTEN` is refused, "pub/sub disabled"; and the two below |
| PgDog, transaction mode, `pub_sub_channel_size = 4096` | 13 of 15, three runs | `the_lease_is_taken_only_after_it_expires`, `a_partition_is_not_dropped_under_a_batch_that_writes_into_it` |

The two tests that fail in transaction mode both look in `pg_stat_activity` for the session of a holder by its
application name, and find none. That is how the tests watch a holder, and it is also how a takeover ends the sessions
of the holder before it (`crates/store/src/journal.rs`). By reading, not shown here: in transaction mode a holder has no
session of its own between two statements, so there is nothing under its name to find or to end. Whether a takeover
through such a pooler could leave an old holder's statement running was not tried.

Session mode held everything the suite holds: the fenced append, the takeover of a stalled holder, a standby hearing of
a commit, the partition upkeep.

## What the hop costs

One query (`select 1`), one connection, 8 s, `pgbench` in the Postgres container, both ways through the host's address
so that the network path is the same but for the pooler:

| | Average round trip, three runs |
| --- | --- |
| Postgres directly | 0.269 to 0.277 ms |
| Through PgDog, session mode | 0.536 to 0.597 ms |

About 0.3 ms more for each round trip, on a laptop that was running another test suite at the time (load average 7.5).
A batch of the journal is one statement, and the leader gathers batches for 10 ms, so this is small beside it; the
journal's own commit time through the pooler was not measured.

## Not run

- The servers' suites and the start-rate measurement through PgDog: they make databases whose names carry a process id,
  which a fixed configuration cannot list. Whether PgDog can route to databases it was not told of was not looked into.
- Sharding by PgDog, replicas, a failover behind it: none tried. The journal has one writer for each shard, so there
  was nothing to shard.
- More than one connection, long runs, a pooler that restarts under load.

## What follows from it

Behind PgDog the journal's connections need session mode; transaction mode takes away the session that the journal's
fencing rests on. In session mode the pooler multiplexes nothing for them, so for the journal it would be one more hop
and one more thing to run, with no gain that was measured here. Where a pooler could pay is the read side (the console's
queries on run history), which this trial did not touch.

- **Hardware and software.** Apple M4 Pro, 14 cores, 24 GB, macOS 27.3.1; Docker 29.10.2; Postgres 17.12 and PgDog
  `vb58de8a` (image `ghcr.io/pgdogdev/pgdog:main` of that day), each in a container; rustc 1.100.0, a debug build of the
  test program.
- **Raw results:** `raw/pgdog-trial.txt`.
