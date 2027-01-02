---
title: Agents
description: What an agent is, how it starts, watches and stops an attempt, and what it says of itself when it connects.
---

# Agents

The leader decides what runs, and runs nothing itself. A task needs a process on some machine, which the leader cannot see. The agent on that machine starts the process, stops it and reports what became of it.

## One agent on each worker

An agent is the program `ostro-agent`, one on each worker. It connects to the servers. It starts a runner host, which runs your Python functions and starts listed programs, and it takes orders from the leader alone.

`OSTRO_AGENT` names it: a name that is unique to this machine and stays the same when the agent restarts on it. A new machine never takes the name of a dead one. `OSTRO_AGENT_DIR` is a directory of the agent's own, and is required too. [Settings](/reference/settings) lists these and the rest.

## Pool and room

A flow is compiled for one pool, and only agents of that pool run its tasks. An agent says its pool with `OSTRO_POOL` and its capacity, the number of tasks it runs at once, with `OSTRO_CAPACITY`. The leader hands out the task that has waited longest first. It gives it to the connected agent that holds the fewest tasks and still has room. Among equals it takes the first by name.

An agent that cannot run work says that its capacity is 0. It does so while no runner host is connected to it, and while it cannot write to its disk.

The journal holds no list of agents. A new leader learns of each one when it connects again.

## Three steps to a start

A message can be lost, and a leader can die at any moment. So an agent never starts your function on an assignment alone.

<StartLanes />

1. **Assigned.** The leader records `TaskAssigned`, then sends the assignment. The agent gets a process ready and answers that it accepts.
2. **Accepted.** The leader records `TaskRunning`, then sends the start.
3. **Started.** The agent writes a record of the attempt to its disk, and only then tells the process to run the function.

So your function never runs for a task whose running state is not in the journal. Some of your code does run earlier: the runner host has imported your modules, and the task's annotations are evaluated while the process gets ready. Of [published code](/learn/what-a-worker-runs#code-that-was-published), nothing runs before the start.

Each step has a deadline.

- The leader takes an assignment back if it is not accepted within 10 seconds. The task is ready again, and it loses none of its retries.
- A process that is not ready 8 seconds after the assignment arrived is given up (`OSTRO_ACCEPT_MS`). If the agent knows the process, the attempt fails as the task's own. If it knows none, or the process is one of published code, the attempt is dropped at no cost.
- An agent that accepted waits 10 seconds for the start (`OSTRO_START_MS`), asking again every 3 seconds, then drops the attempt.

## Leases

Silence does not prove that a worker is dead. So an attempt runs on a lease: a term that the agent has to keep renewing. The default is 5 minutes. A task asks for another with `lease` in `@task`.

The agent renews each lease every quarter of it. It counts the new term from the moment it sent the renewal that the leader answered, not from the moment the answer came. Renewals are not written to the journal. A new leader gives every running attempt a full new lease.

When a lease runs out, the agent kills the task and what it can find of what the task started. A suspended machine does not stop the count. The leader waits 60 seconds longer than the lease. Then it records that it suspects the attempt, and the task can be tried again. If the old attempt still reports a success before a new one is assigned, the leader takes it, unless the task has already failed.

This also bounds [what running tasks notice](/how-it-works#what-running-tasks-notice) of an outage of the servers.

## The runner host and the task process

The agent runs your code through two kinds of process.

- The **runner host** is `python -m ostro.runner MODULE...`. The agent starts it, and starts it again when it ends. It imports the modules once and starts no thread.
- A **task process** is forked from the host for one attempt. It has the host's modules already, runs one function and ends. It imports published code itself. A task of a command [runs its program](/guides/command-tasks) from there.

The agent writes a result to its disk before it sends it. It sends the result again every 5 seconds until the leader settles it. A restarted agent first ends everything that its records name. It sends the results it finds. It reports an attempt that had started and has no result as a failure of the platform. With the feature `failure-cause` enabled, that spends one of the platform's three attempts. Until then it is charged to the task's own attempts, so a task with one attempt fails for good. A lost worker is different: it spends the platform's attempts either way. See [runs and attempts](/learn/runs-and-attempts).

## Stopping a task

The agent ends a task on a cancel, past its `timeout` (none by default), when its lease runs out, and when the agent itself stops. It sends SIGTERM to the task's processes. Those that are still there after 10 seconds are stopped and then killed. `OSTRO_KILL_AFTER_MS` can shorten that wait and cannot lengthen it.

The design assumes that a task is gone within 30 seconds of the end of its lease. In a measurement, one agent ended 1,000 attempts at once on an order to stop, which runs the same code as a lease that ends. All ignored SIGTERM. From the first order to the last result it took 10.6 to 11.2 seconds, 10 of them the wait, on 20 December 2026 in a Debian 12 container (14 CPUs, 4.06 GiB; Docker Desktop on an Apple M4 Pro) with up to 9,005 processes. [Measurements](/internals/measurements) says what was not measured.

::: warning What the agent cannot end
A process that detaches itself from its task, as a daemon does, outlives it and is not tracked. Tasks also run as the agent's own user. A task can stop or end its agent and read every file that the agent's user can read. There is no isolation between tasks.
:::

## When the connection breaks

A broken connection ends nothing. The agent's tasks keep their slots, and it gets no new ones until it is back. If a worker is gone for good, `ostro-server agent-gone AGENT` tells the leader not to wait for the leases. Use it only when you know that the machine is dead: otherwise two attempts of one task can run at once.

## What an agent says when it connects

The agent sends its pool, its capacity, the number of the protocol it speaks, the list of its features, and the attempts it holds. An assignment that the leader believes it has, and that is missing from the list, is sent again.

A feature is something an agent can do beyond what every agent can. There are two today: `code`, for [published code](/learn/what-a-worker-runs#code-that-was-published), and `secrets`, for [tasks that declare secrets](/guides/secrets-and-connections). An agent says `secrets` if it has `OSTRO_SECRETS` and its runner host knows of secrets. Work that needs a feature goes only to agents that said it. Until one connects, such a task waits. It takes no slot, holds no limit, and the tasks behind it go past. The console says which feature is missing.
