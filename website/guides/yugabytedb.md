---
title: Keep the journal in YugabyteDB
description: The version, the node flags and the database that the journal needs in YugabyteDB, what the server says at its start, and what differs from Postgres.
---

# Keep the journal in YugabyteDB

The [journal](/learn/journal) and its lease can be in YugabyteDB instead of Postgres. The server works with both through the same code. No setting says which one it is: the server asks the database. Why you might want this, and what is not shown yet, is in [Several regions](/learn/geo-distribution).

## What the database needs

You need YugabyteDB 2026.1 or later, since no older version is known to work, node flags and a colocated database. The trials used 2026.1.3.3. The server checks at its start what the database gives.

## Node flags

| Flag | Why |
| --- | --- |
| `ysql_yb_ddl_transaction_block_enabled=true` | Without it a day's table that is made in a transaction stays when the transaction is rolled back. |
| `enable_object_locking_for_table_locks=true` | Without it `lock table` knows one mode, and a change of the schema and a write cannot keep out of each other's way. |
| `yb_enable_read_committed_isolation=true` | The server's statements are written for the isolation level read committed. |

In 2026.1 the first is off by default, and table locks are early access. The trials set the first two on the tablet servers and the masters alike. They did not set the third: the nodes, started by `yugabyted`, gave read committed and the server accepted them. Set it if your nodes do not give read committed.

::: warning Never both
Do not switch `ysql_yb_enable_listen_notify` on together with `ysql_colocate_database_by_default`. The node then tries for ever to make an internal table, fails each time and writes the whole statement to its log. This filled the disk of a test node. The server uses no notifications in YugabyteDB, so leave the first of the two off.
:::

A node on which you run the tests also needs `ysql_colocate_database_by_default=true`, since the tests make databases of their own, and `ysql_enable_auto_analyze=false`: with that service on, a `drop database` can wait without end. The journal's database is never dropped, so a deployment may leave the service on.

## Make the database

```sql
create database DATABASE with colocation = true;
```

In a database that is not colocated each table, index and day of the journal is a tablet of its own on every replica, and a small node runs out of tablets.

## Point the server at it

```sh
OSTRO_DATABASE_URL=postgres://USER:PASSWORD@HOST:5433/DATABASE ostro-server serve
```

The URL is a Postgres URL, since YugabyteDB speaks Postgres's protocol. A server connects to the one node in it. When that node is gone, the server cannot lead until the node is back, so give the servers different nodes.

## What the server says

At its start the server logs which database the journal is in and its version, and that YugabyteDB tells nobody of commits. These are the two messages, without their fields:

```text
the journal is in YugabyteDB
YugabyteDB tells nobody of commits: followers look for them by themselves
```

Its line about how long data is kept ends `where servers differ, the leader's counts`.

A database that lacks something stops the start, and one message names all that is missing. A node without the flag for table locks, whose database was not colocated, got this:

```text
this database cannot be used: tables cannot be locked: start its servers with enable_object_locking_for_table_locks=true; the database yugabyte is not colocated, so each table, index and day would be a tablet of its own: make one with `create database yugabyte with colocation = true`
```

Record `docs/adr/0036-the-journal-on-yugabytedb.md` lists the other messages.

## What differs from Postgres

- **No notifications.** Followers and the writer of the history look for commits each second, where a Postgres notification tells them within milliseconds. Who leads and what is written do not depend on it.
- **Old days.** Only the leader drops them, within the hour, so its `OSTRO_KEEP_JOURNAL_DAYS` alone says how long the journal is kept. A standby removes none. A drop that meets somebody who reads the tables in a transaction that stays open holds the leader's writes up for seconds. See [How long data is kept](/guides/retention).
- **A takeover** ends the old leader's sessions only at the node that the new leader is connected to. An old leader that stalls in the middle of a write at another node keeps the lease's row until its own limits end it, and until then a takeover cannot succeed. Nothing wrong is written, since each write checks the epoch.
- **Numbers of [the record of who did what](/guides/audit)** are given to database sessions a hundred at a time, so they do not grow with time. `audit` goes through the record by time. A program of yours that follows the record by number misses rows.

## Limits

- The store's tests ran on one node, and [a node was stopped](/learn/geo-distribution#what-was-measured) on three nodes on one machine. Nothing was tried across regions.
- The server's own test suites were not run on YugabyteDB, and no job of the continuous integration runs tests there.
- The history database in `OSTRO_HISTORY_URL` can be in YugabyteDB too, by the same checks. One that lacks something does not stop the start: the server warns.
