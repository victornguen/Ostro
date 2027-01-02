---
title: Leader and standbys
description: The lease, the fence, a takeover step by step, what an outage costs running tasks, and upgrades that can be rolled back.
---

# Leader and standbys

One server must decide, or two of them could give the same task to two workers. But a single server can fail. %product% runs several servers, lets exactly one of them lead, and keeps the others ready to take its place. The hard case is a slow leader that still believes that it leads.

## The lease

Who leads is one row in the journal's database, Postgres or [YugabyteDB](/guides/yugabytedb). This row is the lease. It holds the holder's name, its address, the epoch, the time the lease expires and the [last sequence number](/learn/journal#sequence-numbers) of the journal. The epoch is a number that grows by one with every takeover.

The lease lasts 5 seconds. Every batch the leader writes renews it, and an idle leader writes an empty batch each second. The database decides by its own clock whether it has expired. The clocks of the servers are never compared.

`ostro-server leader` asks who leads.

## The fence

Every [batch](/learn/journal#one-batch-one-transaction) checks the epoch and the last sequence number against the lease row. A server that slept through a takeover has an old epoch and writes nothing, also when the new leader has not written yet. The sequence number stops a batch that was built on a journal that has since moved. The epoch also travels on every message to agents, and an agent drops a message that is older than the newest epoch it has seen.

## What a standby does

A standby folds the journal. It hears of each commit through a Postgres notification, and reads every second in case one was lost. YugabyteDB sends no such notification, and there a standby only reads. From its state it answers reads. It writes [snapshots](/learn/journal#snapshots). It decides nothing. A call that only the leader may answer is refused, and the refusal names the leader. The console of a standby passes triggers, cancels, pauses and resumes on to the leader instead.

It also asks every 100 milliseconds whether the lease is free.

## A takeover, step by step

1. **The lease is free.** It expired, or its holder gave it up.
2. **The old leader's database sessions are ended.** A leader that froze in the middle of a batch can then not hold the lease row locked. In YugabyteDB this reaches only the sessions at the node that the new leader is connected to; the fence holds without it.
3. **The standby takes the row.** The epoch goes up by one. The last sequence number stays.
4. **It folds the journal up to exactly that number.** It decides from nothing else.
5. **It rebuilds what was never written down.** Every running attempt, and every one that is being cancelled, gets a full new task lease, counted from now. Every assigned attempt gets a new deadline to be accepted. Timers for retries and schedules are set again, and queued runs that have room are started.
6. **It leads.** Agents connect to it and list the attempts they hold, and it compares that list with the journal.

After a leader is killed, the longest part of this is waiting for its lease to run out. The times were [measured](/how-it-works#what-was-measured).

## When the leader steps down

A leader gives up at the first doubt:

- its batch is refused by the fence;
- the connection fails during a commit, so it cannot know whether the batch is in;
- its lease runs out on its own clock, counted from when its last successful renewal was sent;
- it made a fact that it cannot fold, or a run key already exists.

It then drops its state and rebuilds it from the journal before it may lead again. A batch that fails before the commit wrote nothing, and is tried again. A server that led for less than a minute waits before it asks again, and the wait doubles up to 64 seconds. So a batch that the database keeps refusing does not cause a takeover every few seconds.

On `SIGTERM` or Ctrl-C the leader hands over instead. It stops taking input, commits what it has decided, releases the lease and exits. A standby can take over at once.

A server that cannot fold the journal, or cannot read its latest snapshot, stops following. It refuses reads and never asks for the lease until it is started again. A newer build is usually what it needs.

::: warning Nobody is asked by default
By default nobody who reaches a server is asked who they are. They can act as a client or as an agent, and can declare an agent dead. With [tokens](/guides/tokens) or [a sign-in](/guides/sign-in) a server refuses a caller that it does not know, and allows one that it knows only what [a role](/guides/roles) gives. A server listens on an address other than loopback only with `OSTRO_TOKENS`, `OSTRO_AUTH` or `OSTRO_NO_AUTH=yes`.
:::

The lease has one known gap. A leader whose machine is suspended may not count that time on its own clock. When it wakes it can send messages with its old epoch before it learns that it lost the lease. Its first write is still refused.

## When a connection to Postgres falls silent

A firewall that forgets a connection, or a database host that vanishes, closes nothing: what was sent is never answered. A server gives such a connection up and makes a new one, so it can lead again without a restart:

- A statement is given up 5 seconds after Postgres would have ended it: after 35 seconds on the connections that a server follows the journal with.
- An idle connection that does not answer a ping within 1 second is replaced before it is used.

So a server can lead again at most about 35 seconds after its connections fell silent, and 1 second later for each idle one that it comes upon, of which there are at most 9: about 45 seconds. This holds if new connections reach the database by then, and without [the wait after a short time as leader](#when-the-leader-steps-down). A leader with a batch under way steps down when its lease ends, as in any other outage.

The 45 seconds are reckoned, not measured. Measured: a server whose read of the journal was under way when its connections fell silent led 35.1 to 37.1 seconds after that, in ten runs, on an Apple M4 Pro with Postgres 17.12 in a container on the same machine and a debug build. The silence was made by a forwarder that passes nothing on. A network that drops packets was not tried.

Every session that a server opens has TCP keepalives set in Postgres: `tcp_keepalives_idle` 5, `tcp_keepalives_interval` 1 and `tcp_keepalives_count` 3. So Postgres ends a dead session that is idle after about 8 seconds, and not after hours; one at a statement ends no sooner than the statement. If an answer was sent and never confirmed, the system's own limit for sending again counts instead, which is minutes. When Postgres ends a dead session was not measured.

A server also says soon that it cannot reach its database, so that whoever asks can go to another. A standby refuses a change within about 1 second, `ostro-server leader` and `ostro-server audit` are refused as soon, and the command line then [asks the next server](/reference/cli#ostro-server). What a lost database node costs in YugabyteDB is in [Several regions](/learn/geo-distribution#what-was-measured).

### Connections a server holds

| Database | What for | At most |
| --- | --- | --- |
| journal | every server: following the journal and answering calls | 10 |
| journal | every server: hearing of commits | 1 |
| journal | the leader also: writing its batches, and telling the standbys | 2 |
| journal | the server that writes history also: hearing of commits | 1 |
| history | every server: reading for the console | 4 |
| history | the server that writes history also | 1 |

So a server that leads and writes history holds at most 14 connections to the journal's database and 5 to history's. A server also opens one for a moment when it asks for the lease or for the right to write history, and up to two while it changes the journal's schema. `max_connections` must hold these for every server, and the dead sessions until Postgres ends them. It counts the databases of one Postgres server together.

When history's database stops answering, a read that was given up keeps one of the 4 connections for up to 8 seconds. With all 4 held, the console's calls of history on that server are refused after a wait of 2 seconds. Scheduling is not touched.

### Known gaps

- A connection by which a server hears of commits, once silent, is not noticed: the server hears nothing more on it until it is started again. This only delays, since a standby reads the journal every second anyway.
- A new such connection that gets no answer while it is set up is given up after 10 seconds, and another is tried. Each try leaves a socket behind until the system ends it: one about every 11 seconds, for as long as connections are made and nothing answers on them.
- A snapshot that takes more than 35 seconds to send is not written, and the log says so at each try. Then no day of the journal is dropped, and a fresh server folds more and more.
- A commit that waits for a synchronous standby, of a statement that is its own transaction, is also given up after 35 seconds, though it might have ended well.

## What running tasks notice

A takeover, or a time with no leader at all, does not end a running attempt by itself. The attempt goes on while its own lease holds. That is the task's lease, `lease` in `@task`, 5 minutes by default. It is not the 5 second lease of the leader.

The [agent](/learn/agents) renews it every quarter of its length, and counts each term from when it sent the renewal. So the outage, the takeover, the reconnection and one more renewal have to fit into three quarters of the lease. Tests stop a little short of that bound, and longer outages are not tested. See [what running tasks notice](/how-it-works#what-running-tasks-notice).

<TimeLine of="lease" />

If the lease runs out, the agent ends the task and what it started. A task that must survive a longer outage declares a longer lease:

```python
@task(lease=timedelta(minutes=30), timeout=timedelta(hours=2))
def report(rows: int) -> None:
    print(rows)
```

A task that finishes while no server answers does not lose its result. The [agent](/learn/agents) keeps it on disk and sends it until the leader confirms it. No new task starts while there is no leader. What a schedule missed is handled by its [`catch_up`](/learn/schedules).

A failover of Postgres itself needs a synchronous standby to keep what was acknowledged. See [the measurements](/internals/measurements).

## Features and roll-back

Servers are replaced one by one, so for a while two builds read one journal. An old server stops at a fact kind it does not know. So new journal content waits behind a feature. You enable it once every server runs a build that knows it:

```sh
ostro-server enable-feature NAME
```

| Feature | What it adds |
| --- | --- |
| `failure-cause` | [Whose failure](/learn/runs-and-attempts#whose-failure) it was, and the reason. |
| `attempt-times` | When each attempt was assigned, started and ended, in the servers' state. |
| `schedule-pause` | [Pausing a schedule](/guides/pause-a-schedule). |
| `secrets` | Tasks that declare [secrets](/guides/secrets-and-connections). |

You can roll back to the older build until you enable a feature, and not after. A feature cannot be disabled. Enabled while an old server still runs, it stops that server.

## Schema changes

A change of the database schema only adds tables, columns, indexes and functions, or replaces a function so that older builds still get what they expect from it. So an older build leads and follows with the change in place, and a roll-back undoes nothing.

A server applies missing changes by itself, beside its normal work and not while it holds the lease. Until they are applied it does not ask to lead. For a long change, replace one server first and wait for `the schema is up to date` in its log before you replace the next. Otherwise nobody may be able to lead until the change is done.

## Next

[Several regions](/learn/geo-distribution): what a deployment needs when a region is lost.
