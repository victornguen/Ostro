---
title: Several regions
description: What has to be in every region for %product% to go on when one is lost, what of it is built, and what was measured with the journal on three YugabyteDB nodes.
---

# Several regions

To go on when a region is lost, a deployment needs everything it depends on in another region too. Nothing shows yet that %product% does this across regions. Its journal can be in YugabyteDB, a database that replicates, and that was tried on three nodes on one machine.

## What has to be in every region

| Part | What has to survive the loss of a region |
| --- | --- |
| The journal and its lease | one database that replicates them across the regions |
| Object storage | the values, logs, published source and code in the bucket |
| Servers | a server in another region that can take the lease |
| Agents | workers of each pool in another region |

**The journal.** Postgres by itself does not replicate across regions, and YugabyteDB does. The server works with the journal in either through the same code, with one schema and the same statements. See [Keep the journal in YugabyteDB](/guides/yugabytedb).

**Object storage.** %product% copies nothing from one bucket to another. A [reference to a value](/learn/data) names the version of the object, so a copy of the bucket has to keep the identifiers of the versions. No replicated bucket was tried.

**Servers.** One server leads. An agent takes its orders from the leader alone, so each agent has to reach whichever server leads. A server connects to one database address, and while that node is gone the server cannot lead. So give the servers the addresses of different database nodes.

**Agents.** When a worker is lost with its region, the leader waits for the task's lease and 60 s more before the task can be tried again. See [Agents](/learn/agents).

The history database in `OSTRO_HISTORY_URL` serves the console, and nothing is decided from it. It can be in YugabyteDB too.

## Why the lease stays with the journal

A write checks the leader's epoch in the statement that writes, in its own transaction. So an old leader's write and a takeover meet at one row of one database, and the database puts one before the other. A lease in another service could not be checked inside that transaction: an old leader could lose the lease after its check and still write. The lease is therefore where the journal is. See [the fence](/learn/leader-and-standbys#the-fence).

## What was measured

The trials ran on 2 January 2027 on an Apple M4 Pro with 14 cores and 24 GiB, which was not idle, with debug builds of the server. Three nodes of YugabyteDB 2026.1.3.3 ran in containers on it, with 1,150 MB of memory each and three replicas of the data. The three regions were names only, with no distance and no delay between them. Two servers used two of the nodes, and one agent ran a task that sleeps 75 s. From the moment one node was stopped, a second flow was triggered once a second for 100 s. Each of five cases ran four times. The masters are the part of YugabyteDB that keeps its catalog, and one of them leads.

| The node that stopped | Lease taken anew | Longest time without a new run |
| --- | --- | --- |
| used by no server, did not lead the masters | 2 of 4 | 1.1 to 21.2 s |
| the leading server's, another node led the masters | 4 of 4 | 16.8 to 22.6 s |
| the leading server's, led the masters too | 4 of 4 | 16.7 to 33.2 s |
| the standby server's, led the masters | 1 of 4 | 1.8 to 7.3 s |
| used by no server, led the masters | 3 of 4 | 2.1 to 18.5 s |

- In all 20 trials the run that was under way succeeded, and its sleeping task ran once.
- In the 14 trials in which the lease was taken anew, a server led again 9.8 to 39.2 s after the stop (median 16.3 s), and the longest time without a new run was 7.3 to 33.2 s (median 16.9 s). In the 6 in which the leader kept the lease, that time was 1.1 to 5.0 s.
- Which node stopped did not tell whether the leader would keep the lease.
- Each time a leader stepped down, the database had not committed its renewal within the 5 s of the lease.
- 95 of 1,678 triggers failed, all in the trials in which the lease was taken anew.

The method, every trial and the raw output are in `docs/evidence/yugabytedb-node-loss.md`.

## What it means if you run it

- A lost database node can cost tens of seconds without new runs, also a node that no server uses. The longest in these trials was 33.2 s.
- Running tasks go on as long as the time without a leader fits into [their lease](/learn/leader-and-standbys#what-running-tasks-notice).
- In these trials a failed call was told `this node is a standby`, after which nothing was changed and you can send it again, or `the leader stepped down; the change may or may not have been made`, after which you look before you send a change again. The raw output keeps at most three failed calls of a trial, so it does not show what each was told. A trigger can be repeated [with the same key](/reference/cli#trigger).
- The lease lasts 5 s. It is not a setting.

## Not built and not measured

- More than one machine, any distance or delay between nodes, and clocks that differ.
- A region that stays away: each stopped node was started again after the 100 s.
- Two nodes lost, and a node that comes back while the lease is being taken.
- More than two servers.
- Several database addresses for one server. This is not built.
- The server's own test suites on YugabyteDB.
- A day of the journal that is missing just after a node is lost.
- Load: the trials triggered one run a second.
- A replicated bucket.
- YDB. Nothing is built for it.

## Next

[Agents](/learn/agents): the other side of an attempt.
