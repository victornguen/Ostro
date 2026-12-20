# Gate: leader kills and Postgres failovers under load

**Result: passed.** Measured on 2026-12-20 (11:08 to 11:47 UTC) on commit `f181c7d`, clean tree, each test under
`nice -n 10`. No other build, test or measurement was started on the machine meanwhile; the load samples below show
what it was doing. Earlier campaigns on `a1751f7` and `f2ea082` also passed and are not the evidence.

The commits after `f181c7d`, up to the one that holds this document, change nothing this campaign runs: the agent (the
campaign's agents are the test kit's), one test of the core, a comment in the protocol file, and documents.

| | Postgres failovers, synchronous standby | Leader kills on the same synchronous pair | Negative: asynchronous standby |
| --- | --- | --- | --- |
| What was done | 20 failovers: 10 at a moment that differs each time, 10 with the standby cut off 200 ms before the kill | 100 SIGKILLs of the leading server | 4 asked for; stopped at the 2nd, the first with the standby cut off 200 ms before the kill, where acknowledged facts were lost |
| Duration | 1,287 s | 907 s | 130 s |
| Runs, all succeeded | 4,623 | 2,278 | |
| Tasks, each succeeded once | 27,738 | 13,668 | |
| Facts in the journal | 124,834 | 61,661 | |
| Takeovers | 11: the 10 failovers with the standby cut off and one kill at a moment of its own (failover 4), each after `the outcome of a commit is unknown`. In the other 9 the leader's batch was refused before `COMMIT`, tried again, and the same leader went on | 100 | 1: the leader was fenced (`epoch 1 cannot write: ... the journal moved`) |
| Kill to the first commit on the new primary (failovers) or to the next lease (kills), ms | without the cut: 497 to 533 (p50 511) in the 9 where the leader went on, 5,046 in failover 4; with it: 4,740 to 4,899 (p50 4,766) | min 4,949, p50 5,025, p95 5,090, max 5,105 | |
| Without a synchronous standby after the promotion, ms | where the leader went on: 718 to 977; after a takeover: 4,922 to 5,260 | | |
| Acknowledged facts missing, attempts run twice, overlapping attempts, slots exceeded, self-kills | 0, 0, 0, 0, 0 | 0, 0, 0, 0, 0 | 31 missing on the new primary: 1 trigger, 11 `Assign`, 11 `Start`, 8 settled successes |
| Lines matching `wait for synchronous replication` in the Postgres logs | 0 (counted by the test) | 0 on each node (`scripts/pg_pair.sh waits`) | not applicable: no commit waits for an asynchronous standby |
| Load average of the machine, 1 min, sampled every 30 s | 4.22 to 8.49; above 8 only at 11:10:12, 11:10:42 and 11:16:42 | 4.13 to 7.91 | 4.69 to 6.65 |

Raw output: [failovers](raw/gate-failover-sync.txt), [leader kills](raw/gate-leader-kills.txt),
[asynchronous standby](raw/gate-failover-async.txt), [a commit waiting for a missing standby](raw/gate-commit-wait.txt),
and an earlier attempt at the leader kills, on `f2ea082` (its raw file names that commit `defd46e`, the hash it had
then) with the test kit's changes not yet committed, that the old stuck rule failed
([raw](raw/gate-leader-kills-backlog.txt)), where the rate in the stuck rule's bound comes from. In the raw files the
build directory and the temporary directory are shortened to `target/` and `$TMPDIR/`, and cargo's build lines are left
out; what follows a `#` line was added by the run's script, as that line says. The asynchronous file ends with the
servers' log lines, read from the directory the failed test left. Every load figure here is taken from the samples in
each file.

## Setup

- Machine: Apple M4 Pro, 14 cores, 24 GB, macOS 27.2.1. Docker Desktop, engine 29.10.2, one Linux VM (kernel
  7.0.14-linuxkit) with 14 CPUs and 4.06 GiB of memory. The three servers and the test with its two agents run on the
  host; both Postgres nodes run in that VM and share its virtual disk.
- Postgres 17.12 (image `postgres:17-alpine`, id `cc4e2396139b`), two containers `ostro-gate-pg-a` and
  `ostro-gate-pg-b` on a network and volumes of their own, published on 127.0.0.1:55441 and :55442. Made and changed by
  `scripts/pg_pair.sh`.
- Settings of both nodes, as `scripts/pg_pair.sh status` reads them from the primary:

  | Setting | Value | Why |
  | --- | --- | --- |
  | `synchronous_commit` | `on` | a commit returns once the standby has flushed it |
  | `synchronous_standby_names` | the other node (`b` or `a`) | exactly one synchronous standby |
  | `wal_level` | `replica` | |
  | `max_wal_senders` | `5` | |
  | `wal_keep_size` | `256MB` | WAL kept for a standby that reconnects, without a slot |
  | `hot_standby` | `on` | |
  | `wal_sender_timeout` | `5s` | |
  | `wal_receiver_status_interval` | `1s` | |
  | `fsync`, `full_page_writes` | `on`, `on` | defaults, stated |
  | `wal_sync_method` | `fdatasync` | default on Linux |
  | `shared_buffers`, `max_connections` | `64MB`, `100` | small, for the VM's memory |

  `synchronous_standby_names` names the other node while the pair is synchronous and is empty on a freshly promoted
  primary until its new standby streams (see the window below). The leader's own session sets
  `synchronous_commit = on` itself as well (`connect_as`). The standby connects with `application_name` set to its
  node name, streams WAL (`pg_basebackup -X stream -R`), and has `hot_standby = on`; there is no replication slot and no
  WAL archive.
- The address of the primary. sqlx takes one host, so the servers, the agents' reads and the test reach Postgres through
  a TCP forwarder in the test kit (`Forwarder` in `crates/server/tests/cluster/mod.rs`), on one local port. It stands in
  for a read-write service address: the test points it at the new primary after the promotion, and it drops every open
  connection when it is pointed elsewhere, as a real move of the service does.
- Load: the flow of the leader-kill test (one task, four in parallel, one), all six tasks in a limit of 8 slots, two
  test agents with 10 places each, played by the test in its own process. A run is triggered every 250 ms (every 50 ms in
  the leader-kill test); after each failover or kill 8 more are triggered at once, whose tasks ask for more than the 8
  slots. Tasks take 150 ms; in every 32nd run (in the leader-kill test: the first run of each term) one task takes 10 s,
  so attempts are running while the database or the leader changes.

## Method

`FAILOVERS=20 cargo test --release -p ostro-server --locked --test failover
postgres_failovers_under_load_gated_by_failovers -- --nocapture`

Each failover, in this order:

1. At least 60 s after the previous failover, plus 0 to 1 s that differs each time: a server whose term lasted under 60 s
   waits longer before it asks for the lease again (`node.rs`), and a failover of the database is rare, so the test does
   not let that back-off decide the outcome.
2. Check, not assume, that the standby streams with `sync_state = sync` (`pg_stat_replication` on the primary).
3. Every other failover: take the standby off the pair's network (`docker network disconnect`) and wait 200 ms, so
   that it is behind when the primary dies. With a synchronous standby the primary's commits then wait, so the primary
   dies with the leader's commit in flight; an asynchronous primary answers them without the standby.
4. `docker kill` the primary: SIGKILL, no shutdown, no checkpoint. Put the standby back on the network if it was off.
5. Promote the standby (`pg_promote(true, 60)`), check that it left recovery, that its `synchronous_standby_names` is
   empty, and that it accepts a write.
6. Read the lease row on the new primary directly, before anything else can reach it: that is where the last commit
   before the kill left it. Then point the forwarder at the new primary.
7. Wait for the first commit on the new primary: the lease's `expires_at` moves past the value read in step 6 (every
   batch renews it). The time from the kill to then is "kill to first commit". When the epoch changed, a takeover
   happened in between.
8. Compare what was acknowledged so far with the journal on the new primary (below).
9. Rebuild the dead node from scratch as a standby of the new primary (`pg_basebackup` into a fresh volume; its copy of
   `synchronous_standby_names` is removed), wait until it streams, set `synchronous_standby_names` to it, reload, and
   wait until `pg_stat_replication` shows it `sync`. From step 5 to here the new primary runs without a synchronous
   standby: "the window".
10. Trigger 8 runs at once.

At the end: stop the load, wait until every run has ended, run the checker, check the pair is synchronous again, and
count the lines of both nodes' logs, saved as each container was removed, that contain `wait for synchronous
replication` (Postgres writes it when a commit's wait for the standby is cancelled or cut by a terminate). The wait for
the runs now fails when no run has ended for 120 s, or when they take longer than the work left allows: 120 s plus, for
each task still to run, twice the 250 ms per task and slot that the earlier leader kills measured (`settle_bound`).
All three runs here used this rule; the asynchronous run failed before the wait.

The leader kills: `scripts/pg_pair.sh up sync`, then `KILLS=100 TEST_DATABASE_URL=<the primary> cargo test --release
-p ostro-server --locked --test failover inv5_inv6_inv7_inv9_runs_survive_leader_kills -- --nocapture`, unchanged but
for the extended checker. The pair is checked synchronous before and after, and `scripts/pg_pair.sh waits a` and
`waits b` count the lines of each node's log that contain `wait for synchronous replication`; the commands and their
output are in the raw file.

The negative: the same failover test with `FAILOVER_STANDBY=async`, where `synchronous_standby_names` stays empty and
step 2 checks `sync_state = async`.

## What the checker verifies

From the journal on the final primary and the agents' own logs, not from what the servers say:

- Every run whose trigger was answered ends, and succeeded.
- Each task succeeded exactly once (no duplicate acceptance, invariant 7), and no task is missing.
- Every attempt that ran was started once: as many executions as tasks.
- Invariant 5: every attempt's `TaskRunning` was committed before its code started (the journal's `last_seq`, read by the
  agent when `Start` arrived and before the code ran, is at or after it).
- Invariant 6: no two attempts of one task ran at the same time.
- Invariant 9: never more tasks ran at once than the limit's 8 slots, and the limit was full at some moment after the
  first disruption.

Added for the failover ("acknowledged" means a client or agent was told the fact is recorded; the comparison runs after
every failover on the new primary, and again at the end; the journal is always read after what it is compared with, so a
missing fact was lost, not late):

- A trigger answered with a run id: the journal has a `RunCreated` with that run id **and that key**. Comparing ids
  alone would miss a lost run whose id a later leader gave to another key.
- An `Assign` an agent received: its `TaskAssigned` is in the journal.
- A `Start` an agent received: the `TaskRunning` that follows that very `TaskAssigned` is in the journal.
- A success that an agent sent and that was answered `Settled`: a `TaskSucceeded` with exactly that token. The core also
  answers `Settled` to a result of a stale attempt without recording it; in these tests no attempt is ever replaced (the
  executions-equal-tasks check above), so here every settled success must be recorded.
- Synchronous runs only: no wait for the standby was cut short in either node's log. Such a commit is visible on the
  primary before the standby has it. In the leader kills this can happen: a takeover ends the sessions of the holder
  it replaces, and one of them may be waiting for the standby. In the failovers the check shows less: a node killed
  with SIGKILL writes nothing more, so a commit waiting on it leaves no line; the check covers only the node that
  survives each failover.

## Results

**Synchronous standby: nothing acknowledged was lost.** After each of the 20 failovers, every run id a client had been
told, every `Assign` and `Start` the agents had received and every success they had settled was in the journal of the
new primary, and the final check passed: every run ended and succeeded, every task succeeded once, no attempt ran twice
or overlapped another, and never more than 8 tasks ran at once (8 at some moment after the first failover).

In the 10 failovers with the standby cut off, the primary died while the leader waited in `COMMIT` for the standby. The
leader could not know whether that batch was recorded, stepped down (`the outcome of a commit is unknown`), and a server
took the lease in a new epoch 4.7 to 4.9 s after the kill (the rest of the 5 s lease), on the new primary, from what
its journal said. One kill without the cut, failover 4, also caught a commit in flight (`terminating connection due to
unexpected postmaster exit`): the leader stepped down the same way and a server took the lease 5.0 s after the kill. In
4 of these 11 takeovers it was the server that had just stepped down. In the other 9 failovers the leader logged `the
journal refused a batch` (a batch that fails before `COMMIT` leaves nothing behind), tried it again on the new primary
and went on in the same term about half a second after the kill. The raw output ends with every step-down, takeover and
refused batch from the servers' logs.

**Leader kills on the synchronous pair: passed,** with the same checks, the acknowledged facts at the end, and the pair
still synchronous afterwards. In an earlier attempt on `f2ea082` the old rule, a fixed 120 s from the start of the wait,
failed this test with "runs are stuck" while runs were still ending: while leaders are killed, the test triggers runs
faster than its 8 slots finish them, and working off the backlog took longer than 120 s
([raw](raw/gate-leader-kills-backlog.txt)). The rule now bounds the wait by the work left (see Method), with the rate
per task and slot taken from that file.

**Asynchronous standby: acknowledged facts were lost, as expected.** The first failover, at a moment of its own, lost
nothing. At the second, with the standby cut off 200 ms before the kill, the primary had answered without the standby,
and the comparison on the new primary reported 31 items lost, of all four kinds it checks:

- the trigger of `run445`, answered with run 4294967750;
- 11 `Assign` and the 11 `Start` of the same attempts (runs 4294967713, 4294967749 and 4294967750);
- 8 successes answered `Settled` (runs 4294967713 and 4294967748 to 4294967750).

The leader's batch in flight was cut off with its connection (`the journal refused a batch`). Tried again on the new
primary, it failed the fence, because that journal no longer ended where the leader had left it, and the leader stepped
down (`epoch 1 cannot write`). Another server took the lease 4 s later at seq 12,198, where the new primary's journal
ended. So no leader wrote past the hole, but what clients and agents had been told was gone. This is what the
synchronous standby is for. The raw file ends with the servers' log lines; what the new primary held was not read this
time.

## The window without a synchronous standby

From the promotion until the rebuilt node streams synchronously (step 5 to step 9) the new primary commits alone:
718 to 977 ms when the leader went on, 4,922 to 5,260 ms when it stepped down. The kit rebuilds the old primary only
after the first commit on the new one, so the window includes the wait for a takeover. A second failure in that window
(the new primary dies before its standby is back) can lose acknowledged commits, and is outside what this campaign
claims. Here the database is small, so `pg_basebackup` takes about a second; with a real journal it takes as long as
copying it.

## A commit that waits for a missing standby

Measured by hand on a pair made by the same script, on 2026-12-19 before the campaign
([raw](raw/gate-commit-wait.txt)): with the synchronous standby killed, `COMMIT` waits without end. `statement_timeout` (1 s) does not end it; the client was stopped after 12 s and a `create table` waited
2 min. A cancel or a terminate ends the wait; Postgres then logs a WARNING whose DETAIL says the transaction "has
already committed locally, but might not have been replicated to the standby" (the raw file has these lines, not a
query that saw the row). In the server this is the case the leader treats as `Unknown`: its lease runs out on
its own clock and it steps down, and the next takeover ends its session. This campaign never kills a primary while its
standby is down.

## What this does not show

- One machine. Both Postgres nodes are containers in one VM on one virtual disk; the servers, the test and its agents
  share the host. No failure of a machine, a disk or a power supply.
- `fsync` on a virtual disk. The dead primary's data directory is never reused (it is rebuilt from the new primary), so
  crash recovery of a killed primary is not tested.
- No network partition between the Postgres nodes beyond the 200 ms cut in step 3, none between the servers and
  Postgres, and no primary that is cut off but alive: the old primary is always dead before the address moves. A real
  read-write service that still routes to a live old primary is not modelled.
- The failover is driven by the test, at once. Detecting a dead primary (Patroni or a cloud service) adds its own time,
  which is not in "kill to first commit".
- A second failure inside the window above.
- A slow synchronous standby that is not cut off, or one that is slow for longer than the leader's lease.
- Load: a trigger every 250 ms (every 50 ms in the leader-kill test); 3.6 runs a second were created in the failovers
  and 2.5 in the leader kills (runs over duration), of six empty tasks each, in 8 slots; far
  below production rates.
- Only 11 failovers caught a commit in flight: 10 made so by cutting the standby off, and one kill at a moment of its
  own (failover 4) out of 10 (11 with the asynchronous run).
- "Unknown, but the commit did land": the cut keeps the standby from receiving the commit in flight, so in the 10
  failovers with the cut that commit is missing on the new primary. In failover 4 the standby was not cut off and may
  have had the commit; that was not looked at. So a failover where the standby has the commit and the primary dies
  before its acknowledgement reaches the leader is not shown to have been produced. The leader kills cover the reading
  side of that case: a killed leader's last commit may or may not have landed.
- The negative was stopped at its first loss; how often an asynchronous standby loses facts is not measured.
- The agents are played by the test kit, in the test's own process (`TestAgent` in
  `crates/server/tests/cluster/mod.rs`). They never die or restart: servers are killed, agents are not. They reconnect
  to whichever server leads, and they do not run the real agent's kill path.
- Every task runs exactly one attempt: the checker asserts as many executions as tasks, so a run in which any task got a
  second attempt fails the test (the kit's `flow` also sets `max_attempts` to 1, which limits only the task's own
  retries). So no legitimate second attempt is ever running while the leader or the database changes. The checks "no
  attempt ran twice" and "no two attempts of one task overlapped" can fail, and would if a leader started a running task
  again after a takeover; they never meet the case where a second attempt is allowed: after a suspected attempt, after
  `AgentGone`, or after an agent restart.
- Invariant 6 holds only if an agent has ended a task's processes within 30 s of its lease running out (0009). That
  was not measured on Linux. The kit's agents end an attempt at once when its lease runs out, and the real agent's kill
  path was timed only on empty tasks (`gate-start-rate.md`).
