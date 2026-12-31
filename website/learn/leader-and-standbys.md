---
title: Leader and standbys
description: The lease, the fence, a takeover step by step, what an outage costs running tasks, and upgrades that can be rolled back.
---

# Leader and standbys

One server must decide, or two of them could give the same task to two workers. One server is also one thing that can fail. %product% runs several servers, lets exactly one of them lead, and keeps the others ready to take its place. The hard case is a leader that is not dead, only slow, and still believes that it leads.

## The lease

Who leads is one row in Postgres, the lease. It holds the holder's name, its address, the epoch, the time the lease expires and the [last sequence number](/learn/journal#sequence-numbers) of the journal. The epoch is a number that grows by one with every takeover.

The lease lasts 5 seconds. Every batch the leader writes renews it, and an idle leader writes an empty batch each second. The database's clock judges whether it has expired. The clocks of the servers are never compared.

`ostro-server leader` asks who leads.

## The fence

Every [batch](/learn/journal#one-batch-one-transaction) checks the epoch and the last sequence number against the lease row. A server that slept through a takeover has an old epoch and writes nothing, also when the new leader has not written yet. The sequence number stops a batch that was built on a journal that has since moved. The epoch also travels on every message to agents, and an agent drops a message that is older than the newest epoch it has seen.

## What a standby does

A standby folds the journal. It hears of each commit through a Postgres notification, and reads every second in case one was lost. From its state it answers reads. It writes [snapshots](/learn/journal#snapshots). It decides nothing. A call that only the leader may answer is refused, and the refusal names the leader.

It also asks every 100 milliseconds whether the lease is free.

## A takeover, step by step

1. **The lease is free.** It expired, or its holder gave it up.
2. **The old leader's database sessions are ended.** A leader that froze in the middle of a batch can then not hold the lease row locked.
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

One gap is known. A leader whose machine is suspended may not count that time on its own clock. When it wakes it can send messages with its old epoch before it learns that it lost the lease. Its first write is still refused.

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

You can roll back to the older build until you enable a feature, and not after. A feature cannot be disabled. Enabled while an old server still runs, it stops that server.

## Schema changes

A change of the database schema only adds: tables, columns, indexes and functions. So an older build leads and follows with the change in place, and a roll-back undoes nothing.

A server applies missing changes by itself, beside its normal work and not while it holds the lease. Until they are applied it does not ask to lead. For a long change, replace one server first and wait for `the schema is up to date` in its log before you replace the next. Otherwise nobody may be able to lead until the change is done.

## Next

[Agents](/learn/agents): the other side of an attempt.
