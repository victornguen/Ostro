# The journal on three YugabyteDB nodes when one of them stops

**Result: in 20 trials that each stopped one node of three, the run that was under way succeeded, and its sleeping task
ran once. In 14 of them the leader stepped down and the lease was taken anew: a server led again 9.8 to 39.2 s after the
stop (median 16.3 s), and the longest time without a new run was 7.3 to 33.2 s (median 16.9 s). In the other 6 the
leader kept the lease, and that time was 1.1 to 5.0 s. The three nodes were on one machine, so this says nothing of
regions.**

Which node stops did not tell whether the leader keeps the lease. It lost it in all 8 trials that stopped the leading
server's node, and also in 2 of the 4 that stopped a node which no server used and which did not lead the masters.

The same day, the store's fence tests passed with their contenders at two nodes, and a node without the flag for table
locks was seen to refuse them with SQLSTATE `0A000`.

## Method

Everything here ran on 2027-01-02. The machine: Apple M4 Pro, 14 cores, 24 GiB, macOS 27.3.1, with 14 CPUs and 4.06 GiB for Docker's virtual machine. **It
was not idle:** other work ran on it. The database was YugabyteDB 2026.1.3.3-b3, the image `yugabytedb/yugabyte`.

### The cluster

Three containers on one Docker network with 1,150 MB of memory each, started with `yugabyted start`, the second and
third with `--join`, each with a `--cloud_location` of its own (`local.east.a`, `local.west.a`, `local.north.a`), then
`yugabyted configure data_placement --fault_tolerance=region`. The replication factor was 3. Tablet servers and masters
alike had these flags:

```text
ysql_yb_ddl_transaction_block_enabled=true
enable_object_locking_for_table_locks=true
ysql_colocate_database_by_default=true
ysql_enable_auto_analyze=false
```

The regions are names only: all three nodes were on one machine, with no distance and no delay between them. The
journal's database was made with `create database ... with colocation = true`. The cluster stood for four minutes before
anything was measured.

### The fence from two nodes

The store's `inv3_` tests with `TEST_DATABASE_URL` at node 1 and `TEST_DATABASE_URL_2` at node 2:

```sh
cargo test -p ostro-store --locked --no-fail-fast -- --test-threads=1 inv3_
```

Three of them put the two that contend at the two nodes: `inv3_a_batch_is_fenced_by_epoch_and_previous_seq` and
`inv3_of_a_batch_and_a_takeover_that_meet_the_later_sees_the_earlier` in `crates/store/tests/journal.rs`, and
`inv3_a_change_of_roles_with_an_old_epoch_writes_nothing` in `crates/store/tests/access.rs`.

### A node without the flag for table locks

One node was started without `enable_object_locking_for_table_locks`. It was asked for
`lock table pg_class in share row exclusive mode` inside a branch that never runs, and for the same in `access share`
mode. Then the server, built from this tree, was started against it.

### A node that stops

Two servers, debug builds, server a connected to node 1 only and server b to node 2 only, and nothing connected to node
3. One real agent with the Python runner and local storage. The flows are those of `examples/demo.py`: `chain` with
`{"n": 3, "seconds": 75}`, whose task `slow` sleeps 75 s, and `tick`. A script that is not in the repository drove the
trials. A trial:

1. Wait until a server leads. If the case needs another node to lead the masters, move their leader with
   `yb-admin master_leader_stepdown`.
2. Trigger `chain` and wait until `slow` runs on its first attempt.
3. Stop one node with `docker stop -t 1`. For 100 s from that moment, trigger `tick` once a second through the command
   line with both servers listed. A call that takes longer delays the next.
4. Read from the servers' logs every "took the lease", "leading" and "stepped down" with its offset from the stop, the
   epoch before and after, each call's outcome and duration, and the state of the `chain` run and its tasks.
5. Start the node again. The next trial begins 150 s later.

Five cases, four rounds each, in the order C A B D E:

| Case | The node that stops | Does it lead the masters |
| --- | --- | --- |
| A | the one that no server uses | no |
| B | the leading server's | no, another does |
| C | the leading server's | yes |
| D | the standby server's | yes |
| E | the one that no server uses | yes |

A fifth round was not run: the run ended itself when free disk fell below 25 GiB. The journal was the one left by a trial
run before it: epochs 1 and 2, no flows, no runs.

## Results

### The fence from two nodes

10 passed, 0 failed, in one run.

### A node without the flag

The node answered `share row exclusive` with SQLSTATE `0A000`, "SHARE ROW EXCLUSIVE not supported yet", and took
`access share`. The server ended its start with:

```text
this database cannot be used: tables cannot be locked: start its servers with enable_object_locking_for_table_locks=true; the database yugabyte is not colocated, so each table, index and day would be a tablet of its own: make one with `create database yugabyte with colocation = true`
```

The second half is there because that node's default database was not colocated.

### A node that stops

"Leases" is how many times the lease was taken after the stop. "Led again" is when a server first wrote "leading" after
the stop. "Lost again" is how many times a server that led after the stop stepped down. "Gap" is the longest time within
the 100 s between two triggers that made a run.

| Case | Round | Stopped | Led before | Masters' leader | Leases | Led again | Lost again | Gap | Slowest call | Calls failed |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| A | 1 | node 3 | b (node 2) | node 2 | 0 | never lost | 0 | 1.1 s | 0.1 s | 0 of 100 |
| A | 2 | node 3 | a (node 1) | node 1 | 0 | never lost | 0 | 1.3 s | 0.3 s | 0 of 100 |
| A | 3 | node 3 | a (node 1) | node 1 | 1 | 16.0 s | 0 | 16.9 s | 5.5 s | 6 of 89 |
| A | 4 | node 3 | b (node 2) | node 2 | 1 | 25.9 s | 0 | 21.2 s | 4.1 s | 17 of 96 |
| B | 1 | node 2 | b (node 2) | node 1 | 1 | 15.5 s | 0 | 16.9 s | 4.3 s | 4 of 87 |
| B | 2 | node 1 | a (node 1) | node 2 | 1 | 16.7 s | 0 | 18.7 s | 5.1 s | 4 of 45 |
| B | 3 | node 2 | b (node 2) | node 1 | 1 | 15.6 s | 0 | 16.8 s | 4.3 s | 4 of 88 |
| B | 4 | node 2 | b (node 2) | node 1 | 1 | 20.6 s | 0 | 22.6 s | 4.0 s | 7 of 85 |
| C | 1 | node 1 | a (node 1) | node 1 | 3 | 10.3 s | 2 | 27.2 s | 7.0 s | 6 of 42 |
| C | 2 | node 2 | b (node 2) | node 2 | 1 | 15.6 s | 0 | 16.7 s | 4.2 s | 7 of 89 |
| C | 3 | node 2 | b (node 2) | node 2 | 1 | 16.6 s | 0 | 16.8 s | 4.0 s | 4 of 88 |
| C | 4 | node 1 | a (node 1) | node 1 | 1 | 31.5 s | 0 | 33.2 s | 5.6 s | 10 of 44 |
| D | 1 | node 2 | a (node 1) | node 2 | 1 | 15.8 s | 0 | 7.3 s | 4.2 s | 2 of 96 |
| D | 2 | node 1 | b (node 2) | node 1 | 0 | never lost | 0 | 5.0 s | 5.0 s | 0 of 47 |
| D | 3 | node 2 | a (node 1) | node 2 | 0 | never lost | 0 | 2.0 s | 1.0 s | 0 of 100 |
| D | 4 | node 2 | a (node 1) | node 2 | 0 | never lost | 0 | 1.8 s | 0.8 s | 0 of 99 |
| E | 1 | node 3 | a (node 1) | node 3 | 2 | 9.8 s | 1 | 13.3 s | 4.2 s | 6 of 94 |
| E | 2 | node 3 | b (node 2) | node 3 | 1 | 17.4 s | 0 | 8.6 s | 4.5 s | 4 of 96 |
| E | 3 | node 3 | a (node 1) | node 3 | 0 | never lost | 0 | 2.1 s | 1.1 s | 0 of 99 |
| E | 4 | node 3 | a (node 1) | node 3 | 1 | 39.2 s | 0 | 18.5 s | 4.3 s | 14 of 94 |

- **The run that was under way.** In all 20 trials the `chain` run succeeded, and its task `slow` ran once: it ran on
  attempt 1 before the stop and never got a second one.
- **The lease.** It was taken anew in 14 trials and kept in 6. It was lost with the leading server's own node (8 of 8),
  and also with a node that no server used and that did not lead the masters (2 of 4). It was kept four times (D2, D3,
  D4, E3) when the stopped node led the masters. The trials do not say which part of the database a node led beyond the
  masters.
- **Why a leader stepped down.** All 17 times a server stepped down, its reason was "the lease ran out on this node's
  clock": the database did not commit its renewal within the 5 s of the lease. No server that took the lease stepped
  down before it led.
- **Lost twice.** In 2 of the 20 trials (C1, E1) a server that led again lost the lease again, twice and once, before it
  held it.
- **Failed calls.** 95 of 1,678 calls failed, all in the 14 trials in which the lease was taken. The raw output keeps at
  most three failed calls of a trial, the first two and the last. Each of those was told either "this node is a standby",
  and then nothing was changed, or "the leader stepped down; the change may or may not have been made", and then the
  caller does not know.
- **The lease's length** is 5 s, a constant (`LEASE` in `crates/server/src/leader.rs`), not a setting.

## Not measured

- More than one machine, any distance or delay between nodes, and clocks that differ. No region was tried.
- A node that stays away longer. Each was started again after the 100 s of the calls.
- Two nodes lost, and a node that comes back while the lease is being taken.
- More than two servers, or one server with several database addresses. A server connects to one address: when its node
  is gone, that server cannot lead until the node is back.
- The server's own test suites on YugabyteDB.
- A day of the journal that is missing just after a node is lost.
- Load. The trials triggered one run a second.
- YDB, for which nothing is built.

The raw output of the trials is in [raw/yugabytedb-node-loss.txt](raw/yugabytedb-node-loss.txt); that of the fence tests
and of the node without the flag is not in the repository. In the raw output, "slow run" is the `chain` run. "Tasks at the end" is
the last list of its tasks that was read: a run that has ended leaves the live state with its tasks. "Expected" and "NOT
AS EXPECTED" are the script's guess of how often the lease would be taken, and no failure. The "tablet" that it names was
not verified and says nothing.
