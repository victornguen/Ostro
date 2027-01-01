# 0024. Schema changes that leave the roll-back open

Status: accepted, 2026-12-30.

A roll-back to an older build is safe until a feature is enabled (0012). That held for the journal's content, and for
its schema only because there was one migration. The journal's database now needs more tables.

## What was wrong, as run

Both on 2026-12-30, with one server on a database of its own.

- **An older build could not lead any more.** The server of commit `b11d361` on a database whose table
  `_sqlx_migrations` had one row more than it knew took the lease and stepped down, again and again: "migration 2 was
  previously applied but is missing in the resolved migrations". sqlx refuses unknown rows by default, and each leader
  ran the migrations at the start of its term. In a mixed cluster such a node would also take the lease from nodes that
  can lead. In the upgrade test, with a change recorded there, the roll-back to that build ended with nobody
  committing for 60 s.
- **A change longer than the lease never finished.** The build before this record, with a second migration that sleeps
  6 s, led nowhere in 80 s: in six terms the lease of 5 s ended the change, its transaction was rolled back, and the
  next term began it again ("migrating the schema took too long").

## Decision

**A change only adds.** New tables, new columns that are nullable or have a default, new indexes, new functions, and
replaced functions whose old callers still get what they expect. So an older build leads and follows with every change
in place, and a roll-back needs nothing undone.

**What an older build cannot live with waits behind a feature.** Dropping, renaming or retyping a column, or giving a
function's answer another meaning, is a second step. It comes after a feature is enabled (0012), because the
`FeatureEnabled` fact is what an older node stops at and never leads past. There is no second gate. Such a step would be
a command that an operator runs once the feature is on, and that refuses while it is off; it does not go into the
directory of changes, which every node applies by itself. No such command is built: there is no such step to make.

**Changes are recorded in two places.** `crates/store/migrations/0001_journal.sql` is recorded in `_sqlx_migrations`
and stays alone in its directory, unchanged, for ever. The builds from before this record look only there. Every later
change is a file in `crates/store/changes`, numbered from `0002`, and is recorded in the table `schema_change`. A build
ignores rows there that it does not know. The file is not edited once a database may have it: a row whose checksum is
not the build's own counts as a change that is missing, and is not run over.

**Changes run outside the term.** Each node looks at its start, and again before it asks for the lease: one query when
there is nothing to do. If something is missing, a task beside the node's loop makes the change, however long it takes.
The node goes on following and answering meanwhile, whoever leads goes on leading, and the node does not ask for the
lease before the change is there. The leader changes nothing. It looks once more at the start of its term, and steps
down with the names of what is missing. In a database without a schema the first node makes all of it before it does
anything else, as before.

- Nodes take turns by an advisory lock of our own, one for all shards. Not by sqlx's: an older leader waits for that one
  at the start of its term, and a long change would cost it the lease. A node that waits asks again after 10 ms, then
  ever later, up to every 250 ms. It has no statement open in between, so it holds no old snapshot that the change of
  another node would have to wait for.
- A change has no time limit, and its connection is watched instead. Every 5 s the node asks, on another connection,
  whether Postgres still has the session, and gives the change up if it does not, as after a failover of the database.
  Postgres ends a session that hears nothing for 5 s while no statement runs (`idle_session_timeout`, from Postgres 14
  on). So a lost connection is noticed about 5 s
  after the host vanished, or at most about 10 s after the end of the statement that was running. The node says so once,
  and makes the change again 5 s later. The node's other connections are as silent then, and it asks for the lease once
  it has given them up: at most about 35 s after they fell silent, and 1 s more for each idle one (0008).
- The same limit of Postgres takes the turn from a node that froze. While a statement of it runs, the turn stays its own
  until that ends.
- A session that makes changes gives up waiting for a table's lock after 200 ms, and each file sets its own
  `lock_timeout` besides. While a change waits for a lock, the leader's writes to that table queue behind it. A change
  that gave up is tried again after 5 s.
- A change that fails leaves nothing behind, since it runs in a transaction with its row. The node says in its log what
  is missing and why, tries again every 5 s and does not lead. Nodes of the older build still do.

**The same for run history (0016).** Its projector ignores changes that it does not know, so from this build on an
older server goes on writing history after a newer one changed its tables. The rule that a change only adds holds there
too. Servers from before this record still refuse, and write no history until they are replaced: scheduling does not
wait for them.

## Writing a change

- A lock is kept until the transaction ends, so `lock_timeout` does not bound how long it is held. A file that takes a
  lock which the leader's writes need does nothing long afterwards. Filling a column is a file of its own, and must not
  lock rows that the leader updates.
- An index on a table that holds much is not a change yet, see "Not built".
- `crates/store/build.rs` has the crate built again when a file comes into one of the directories. Without it a build
  that had been made before did not see a new file.

## What an operator does for a long change

Replace one node first, and wait for "the schema is up to date" in its log before the next. Until then only nodes of the
older build can lead, so replacing them all would leave nobody to schedule. If the node is stopped during a change, the
change starts from the beginning, after Postgres has ended the statement that was running. If the node loses its
connection to the database during a change, it says so in its log within about 10 s of the end of the statement that
was running, and begins the change again 5 s later by itself: nothing is to be done, but the wait starts anew.

## The first changes

`0002_fact_archive.sql` makes the table `fact_archive`: which days of the journal were archived, by shard, with the seqs
they hold. Whoever archives a day writes it, and since 0003 the drop of old partitions reads it.

`0003_drop_only_archived_days.sql` makes `fact_archiving`, the shards that archive, and replaces the body of
`drop_old_fact_partitions`: once a shard archives, a day with a fact of it that is not recorded as archived is not
dropped, by builds from before either. The rule for dropping moved there from `0001_journal.sql`, and on to 0006.

`0004_roles_and_grants.sql` makes the tables of who may do what (0031), and changes none.

`0005_audit.sql` makes the table of who did what (0034) and the function that makes its days, and changes none.

`0006_drop_a_few_days_at_a_time.sql` makes the functions that say which days of the journal and of the audit record are
old, and that drop at most 8 of them a call (0035). It replaces the body of `drop_old_fact_partitions` once more, so the
rule for dropping lives there from now on. That function still returns nothing: a connection of an older build that has
the call prepared would be refused once the result had another type.

## Not built

- A step behind a feature, and the command for it.
- A command that changes the schema without starting a server.
- An index built with `create index concurrently` as a change, which a large table that the leader writes needs. Tried
  by hand on Postgres 17.12: with a session beside it that kept a snapshot for 3 s, as a dump does, the build gave up
  after the 200 ms of `lock_timeout` and left an invalid index. The next try failed with "already exists", and with `if
  not exists` it succeeded and left the index invalid. A file cannot drop it first either: it is sent as one query, and
  Postgres refuses two such statements in one. As a change, one failure would so keep every node of the new build from
  leading until somebody drops the index by hand. It needs a way of its own before it is used.
- History's own changes still have the 60 s of one step of the projector: a longer one is begun again for ever. Nobody's
  schedule waits for it.

## Measured

On an Apple M4 Pro, macOS 27.3.1, Postgres 17.12 in a container on the same machine, debug builds, one run of each test.

| What | Result | Test |
| --- | --- | --- |
| A change that sleeps 6 s, while another session leads | done after 6.05 s; 437 batches meanwhile, the slowest in 13 ms | `a_change_longer_than_the_lease_completes` |
| A change that needs a lock which an open batch holds | gives up after 239 ms, connecting included | `a_change_does_not_wait_behind_the_leaders_writes_for_ever` |
| A batch behind a change that waits for a lock | five, 196 to 200 ms each | the same |
| A change that sleeps 7 s, made by a standby that starts | there after 7.2 s; the leader kept its lease and created 56 runs | `a_starting_node_changes_the_schema_while_the_leader_leads` |
| The way to the database falls silent, no connection is closed: the host vanished during a change of 12 s | noticed after 5.0 s, the change made after 22.1 s | `a_change_whose_connection_falls_silent_is_given_up_and_made_again` |
| The same, but Postgres goes on with the statement of 12 s | 20.2 s and 37.2 s | the same |
| The same while the node waits for its turn | 5.0 s and 22.1 s; in two runs on Linux 10.0 s and 27.1 to 27.2 s | the same |

The older build itself leads and follows with the change in place in the upgrade test (`crates/server/tests/upgrade.rs`,
step 3). With the change put into the first directory instead, that test fails there: nobody commits for 60 s.
