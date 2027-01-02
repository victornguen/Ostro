# 0036. The journal on YugabyteDB

Status: accepted, 2027-01-02, for one node. Several nodes and regions are not decided here. Amends 0008, whose journal
was in Postgres alone.

The journal and its lease were in one Postgres. A deployment that has to survive the loss of a region needs a database
that is replicated across regions, and Postgres is not by itself. The lease cannot move to another service: what keeps
an old leader from writing is that each write checks the epoch in its own transaction, so the lease is where the journal
is. So the journal needs a second database, and the store needs to work on it without becoming a second store.

## Decision

**The store also works with the journal in YugabyteDB, through the code that works with Postgres.** YugabyteDB speaks
Postgres's protocol and most of its SQL. There is one schema, one set of statements and one pool; about a hundred lines
in six places know of the other database, each with the reason beside it. A test that can run on both runs on both, and
the store's suite is the measure: what it proves on Postgres it has to prove there.

**Which database it is, is found out, not set.** A store asks `select version()` when it connects; `-YB-` in the answer
means YugabyteDB. The server says in its log which database the journal is in, and its version. There is no setting.

**A database that cannot keep the store's promises is refused when the server starts,** with everything that is missing
in one message, `this database cannot be used: ...`:

| Needed | Why | Said when it is missing |
| --- | --- | --- |
| version 2026.1 or later | the first that was tried; none older is known to work | `it is YugabyteDB {number}, and 2026.1 is the first version known to work` |
| `ysql_yb_ddl_transaction_block_enabled=true` | otherwise a day's table that is made in a transaction stays when the transaction is rolled back | `a change of the schema does not roll back with its transaction: ...` |
| `enable_object_locking_for_table_locks=true` | otherwise `lock table` knows one mode, and a change of the schema and a write cannot keep out of each other's way | `tables cannot be locked: ...` |
| `yb_enable_read_committed_isolation=true` | the store's statements are written for read committed | `it has no isolation level read committed: ...` |
| a database made `with colocation = true` | each table, index and day is otherwise a tablet of its own on every replica, and a small node refused the 286th | ``the database {name} is not colocated, ...: make one with `create database {name} with colocation = true` `` |

Transactional changes of the schema are off by default there, and table locks are early access in 2026.1. Whoever puts
the journal there runs on both.

**No notifications there.** `LISTEN/NOTIFY` is early access, and the store does not use it on YugabyteDB, whatever the
node allows. Followers and the writer of the history look for commits by themselves once a second, as they always did
beside the notifications. The log says so once at the start. A follower is so up to a second behind, where a
notification had it within milliseconds; who leads, and what is written, does not depend on it.

**The fence is the same statement.** A write reads the epoch in the statement that writes, and a takeover changes the
epoch's row. Where two meet at read committed, Postgres looks at the row again and YugabyteDB starts the statement
again; the statement is right under both. Shown by tests that run on both databases and first see the sessions wait:
a batch behind a takeover writes nothing, a takeover behind a batch that renews gets nothing, and of two that are sent
at once either the batch is in and the takeover knows its number, or the batch is refused. The test fails on both
databases when the check is taken out of the statement.

What is different there, and what is done about it:

| There | So |
| --- | --- |
| `lock_timeout` does not end a wait for a row | the statement's limit ends it, and where a caller tells "held by somebody" from "cancelled", that limit's error is given as the first |
| a wait for a lock ends late: 1.3 to 1.8 s after its limit, for rows and tables (measured by hand, limits of 200 ms to 2 s) | nothing; see what it costs |
| a table lock is a call to another process, and now and then one takes longer than its limit with nobody in the way: about once in 130 databases made, and 6 of 24 drops of a day stalled to 1.7 to 2.0 s | changes of the schema, making days and dropping days are tried three times there, two seconds apart; the leader reads the epoch and the clocks again before each try of a drop. One try on Postgres, as before |
| two servers that load the first schema at once get a serialization failure, 20 of 20 rounds | the same three tries |
| each wait ends late, so removals that follow each other leave the leader's writes no room: with standbys dropping too it could not renew for 12.5 and 13.2 s | the leader waits two seconds after every transaction that removes days there, and a standby removes none: the leader does within the hour. On Postgres neither changes |
| an error for a key that exists names no constraint and no table | a run key that is taken is told by asking for the batch's keys after the error, since keys never leave; never by the words of the message |
| a page of the record of who did what reads 1,024 rows ahead of every day | the page's transaction asks for 50 at a time |
| numbers of the record come in hundreds for each session | nothing: pages go by time, and the number only orders rows of one instant. Whoever follows the record by number misses rows there |
| no `create constraint trigger`, no `referencing old table` | only tests used them; those force the same failure another way on both databases, but one test of the server still needs the second and does not run there |

Seven tests of the store and half of one need a session that listens or tells, and say when they do not run there.

## What it costs, and what is not covered

- **One node only.** Nothing here was tried with more than one node, with regions, or with a node lost. By hand, on
  two nodes, a node neither saw nor could end the sessions of the other, so what a takeover does to the old leader's
  sessions reaches only the node it asks; the fence does not rest on it. Until several nodes are shown to hold, nothing
  says that the system runs across regions.
- **Only the store's suite ran there**, one test at a time: 160 passed, none failed, in about 1,100 s on one node with
  2.4 GB, where Postgres takes about 170 s for the journal's part. Two real servers on that node were tried by hand: one
  led a second after the start, and after the leader was killed the other held the lease after 5.0 to 5.1 s and took a
  run 0.35 s later, three times. The server's own suites were not run there.
- **A drop of old days that meets a long reader holds the leader's writes up for 3 to 4 s**, where it is 200 ms on
  Postgres. With somebody reading both the journal and the record in a transaction that stays open, the longest time
  from one written batch to the next was 3.01 to 3.74 s in twenty passes, with a lease of 5 s. Without room between the
  removals it was 4.4 to 5.6 s, and with one second of room one pass in forty took 5.01 s, which costs the leader its
  term; so the room is two seconds. A single try that is slow by itself can still take longer, and so can a change of
  the schema by a server that starts during a drop, which was not measured. A leader that is held up for longer than
  its lease loses the term and writes nothing wrong. Fewer days in one transaction would shorten the wait and needs a
  change of the schema. The passes were the server's own code against the store, not a running server.
- **Old days leave up to an hour later there**, since only the leader removes them. So the leader's
  `OSTRO_KEEP_JOURNAL_DAYS` alone says how long the journal is kept there, where on Postgres the shortest of the
  servers' counts (0035). A leader whose clock and the database's differ by more than a day removes nothing, as
  everywhere, and warns.
- **The refusals for a missing flag and an old version were tried on what the database would have said**, not on such a
  node: there was none. The one for a database that is not colocated ran against a real one.
- **The history** may be in YugabyteDB too, by the same checks, which its writer makes when it connects; a history that
  is unfit is a warning there and not a refused start, as for a history that cannot be reached.
- **Do not switch `ysql_yb_enable_listen_notify` on together with `ysql_colocate_database_by_default`.** The node then
  tries for ever to make an internal table and fails each time, "Failed to create LISTEN/NOTIFY objects ... cannot
  colocate hash partitioned table", and writes the whole statement to its log at each try: 29 GB in about eight hours
  on the test node, whose disk filled. Statements that change the schema hung for minutes before that.
- **A node for tests has `ysql_enable_auto_analyze=false`.** That service, on by default, opens sessions in a database
  that is being dropped; they never finish starting, and the drop waits for them without end. The journal's database is
  never dropped, so a deployment may leave the service on. The tests cut a drop off after 10 s and try again all the
  same.
- **No job of the continuous integration runs the suite there yet.**

## Verification

`crates/store/src/database.rs` has the tests of what is refused. `crates/store/tests/journal.rs`:
`inv3_of_a_batch_and_a_takeover_that_meet_the_later_sees_the_earlier`,
`inv3_a_batch_is_fenced_by_epoch_and_previous_seq`, `nobody_waits_for_the_row_of_the_lease_without_end`,
`a_follower_has_a_commit_within_the_time_of_its_poll`, `a_yugabyte_database_that_is_not_colocated_is_refused` and the
tests of the three tries; `crates/store/tests/access.rs`: `inv3_a_change_of_roles_with_an_old_epoch_writes_nothing`.
To run the suite there:

```sh
TEST_DATABASE_URL=postgres://USER:PASSWORD@localhost:5433/yugabyte \
  cargo test -p ostro-store --locked --no-fail-fast -- --test-threads=1
```

against a node of 2026.1 started with the three flags above, `ysql_colocate_database_by_default=true` and
`ysql_enable_auto_analyze=false`.
