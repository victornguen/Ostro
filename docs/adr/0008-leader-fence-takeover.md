# 0008. One leader, fenced writes, takeover

Status: accepted, 2026-12-19. The point marked provisional below is not yet confirmed by the owner.

## Decision

- **One active core per shard, others follow.** Every node holds a gateway and a core in one binary (`crates/server`).
  One node leads; the others fold the journal and answer reads. Every key in the schema starts with the shard number.
  Sharding itself is not built: `OSTRO_SHARD` defaults to 0.
- **The lease is one row**, `core_lease`: `epoch`, `holder`, `expires_at`, `address` and `last_seq`. The database's
  clock judges it (`clock_timestamp()`, not `now()`, which stands still inside a transaction). The clocks of the nodes
  are never compared.
- **A batch is one statement in one transaction** (`Store::append`). It updates the lease row only where the epoch is
  the caller's and `last_seq` equals the `prev_seq` the caller names, sets `last_seq` to `prev_seq + n` and renews
  `expires_at`; it inserts the facts with seq `prev_seq + 1` onward, the run keys and the notification. If the update
  changes no row, nothing is written and the caller gets `Fenced`. Seqs and `last_seq` come from the same array in
  SQL, so no caller can commit a gap or a repeat.
- **Why the previous seq alone orders the writers.** The update takes the lease row's lock. Two batches built on the
  same `prev_seq` cannot both pass: the second reads the moved row and fails (store test
  `inv3_a_batch_is_fenced_by_epoch_and_previous_seq`). So the journal is one sequence whoever writes, and a leader's
  state is the fold up to the `last_seq` it names. The epoch check does something else: only the holder of the lease
  writes. Without it, a deposed core whose view of the journal is still exact could write before the new leader's first
  batch, and that batch would then be refused. The epoch also travels on every message to agents, which drop anything
  older than the newest epoch they have seen.
- **The leader steps down at the first doubt**, and the node rebuilds its state from the journal before it may follow or
  lead again. The doubts are: `Fenced`, `KeyClash` (a run key already exists: a bug), `Unknown` (the connection failed
  at or after `COMMIT`: the batch may or may not be there, so nobody assumes either), a fact the core cannot fold, and a
  lease that ran out on this node's monotonic clock, counted from when the last successful renewal was *sent*. A batch
  that failed before `COMMIT` wrote nothing and is tried again after 50 ms.
- **Takeover order.** `Store::take_over` first judges the lease and, in the same statement, ends the database sessions
  of the holder it replaces (`pg_terminate_backend`, found by the session's `application_name`, which is the holder's
  unique name); only then does it take the row with `epoch + 1` and the same `last_seq`. The first statement takes no
  lock: a standby that asks while the lease is held neither waits nor ends anybody's session. Taking the row first would
  wait behind a stalled old leader that holds the row's lock in an open transaction, until a timeout
  (`a_takeover_ends_a_stalled_holder`).
- **Notification inside the transaction.** `pg_notify('ostro_journal', 'shard:last_seq')` is part of the batch
  statement, so a standby never hears of a batch that did not commit. Notifications can still be lost; standbys also
  read the journal every second.
- **Before it decides, the leader's state is the fold of the journal up to exactly `Held.last_seq`.** A gap, a fact of
  an unknown kind or a fact that does not fold stops a follower for good: it keeps serving as a gateway and never asks
  for the lease.
- **The leader's clock** is the database's time at the takeover plus a monotonic clock (`crates/server/src/clock.rs`);
  it follows later changes of the database clock only at the next takeover. The core keeps journaled time from going
  back (0007).
- **Planned hand-off.** On SIGTERM the leader stops taking input, commits what it decided, releases the lease and exits,
  so a standby, which asks every 100 ms, can lead at once. A test fails if the next leader takes the lease, or commits
  a trigger, a second after the signal (`a_planned_hand_off_takes_under_a_second`); no time of it is recorded.

| Setting | Value | Where |
| --- | --- | --- |
| Lease | 5 s, renewed by every batch | `LEASE` in `server/src/leader.rs` |
| Idle renewal, group commit | 1 s empty batch, 10 ms | `IDLE`, `BATCH` |
| Standby asks for the lease, reads the journal | 100 ms, 1 s | `standby.rs` |
| Pause after a term under 60 s | 1 s, doubled each time, up to 64 s | `node.rs` |
| Leader's session | `synchronous_commit = on`; statement 5 s, lock 1 s, idle in transaction 5 s | `connect_as` |

The pause keeps a batch that the journal refuses from costing the cluster a takeover every lease. The leader's
connection is its own: reads for the gateway cannot hold up a commit.

## The gateway's duties towards the core

The core relies on these, and the hub (`crates/server/src/hub.rs`) makes them structural:

- An agent has one stream at a time. Once a newer stream is open, nothing of an older one reaches the core.
- The end of a stream, or a stream the hub could not write to, is reported as `AgentCut` for that stream only.
- A stream belongs to one term. When the term ends, every stream ends and the agents look for the next leader.
- A non-leader refuses leader-only calls as a standby and names the leader from the lease row.

## Reads

`GetRun` reads no history: it answers from the node's folded state for an unfinished run and from a list of the last
10,000 finished runs for their end state. Anything older gets "not found: this server does not have that run; where
history is kept, the console has the runs that ended" (0016). `GetState` returns the node's whole state and its seq, for
tests and operators.

## Provisional: snapshots stay in Postgres

Every standby writes a snapshot of its folded state every 300 s (`OSTRO_SNAPSHOT_SECS`) into the `snapshot` table as
`bytea`; the latest three stay. A fresh node starts from the latest snapshot plus the tail. A node that runs alone
writes none. Fact partitions are made 7 days ahead and dropped whole after 30 days, and only behind the oldest kept
snapshot. Partitions are cut on UTC days and the upkeep names them by the session's date, so it relies on the driver
opening every session in UTC, which sqlx does whatever the database's zone
(`a_database_time_zone_does_not_move_the_partitions`). Run by hand from a session in another zone, the upkeep would
make the wrong days.

- If reversed: the table keeps a pointer to an object, and a data plane (not built) holds the body. Electing one
  snapshot writer is also left for later.

## Not built, and known gaps

- Authentication and TLS. Anyone who reaches the port can act as an agent or a client, including `AgentGone`. The server
  refuses any address but loopback unless `OSTRO_NO_AUTH=yes`.
- A leader whose machine is suspended counts that time no more than its monotonic clock does. After it wakes it may
  release effects, which carry its old epoch, before it learns that the lease ended. Its first write is still fenced.
- Separate gateway replicas, the outbox, the history database.

## Measured and not measured

Measured, in `docs/evidence`, which says on what, how, and what it does not show: the time from a leader kill, and from
a failover of Postgres, to the next lease or the first commit on the new primary, with load (`gate-failover.md`), and
the start rate with real agents, whose commits wait for a synchronous standby (`gate-start-rate.md`). The earlier
design's numbers (`step-3-failover.md`) are for a 10 s lease and one statement per batch of a different schema.

Not measured: the time of a planned hand-off (the test above bounds it and prints it, and no figure is recorded); the
journal's commit rate and batch sizes on their own; the size of a snapshot, and the time a fresh node takes to load
one and fold the journal after it.
