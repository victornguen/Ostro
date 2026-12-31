---
title: Limits and pools
description: How to cap what runs at once, how the leader keeps the cap, and why a task that is ready still waits.
---

# Limits and pools

A database accepts four heavy queries at once. Forty tasks that query it are ready. Something has to hold back thirty-six of them, across every flow that uses the database.

## Declare a limit

A limit is a named capacity. A task says which limits it takes a slot of, and how many.

```python
from ostro import Limit, flow, task

warehouse = Limit("warehouse", 4)


@task(limits=[warehouse])
def small_query(n: int) -> int:
    return n


@task(limits=[warehouse.use(3)])
def big_query(n: int) -> int:
    return n


@flow(namespace="tutorial", max_active_tasks=8)
def queries(n: int = 1) -> None:
    small_query(n)
    big_query(n)
```

`small_query` takes 1 of `warehouse`, and `big_query` takes 3. Every task that names `warehouse` shares the same capacity, whatever its flow. The compiler refuses a weight larger than the capacity, a limit that a task names twice, and two capacities for one name in a module.

The declaration does not create the limit on a cluster. `python -m ostro compile` writes the capacities to `limits.json`, and an operator creates each limit:

```sh
ostro-server set-limit warehouse 4
```

Until then, tasks that name the limit wait. [A run on your machine](/quick-start) takes the capacities from the code.

## Who holds a slot

A task holds its slots while its attempt may be alive on a worker: from the assignment until the task succeeds, fails, is cancelled or its attempt is given up. A task that waits for a retry holds nothing.

The count is part of the state that every server folds from the journal. A new leader starts with the same count as the old one.

Lowering a capacity stops nothing that runs. The limit stays over its capacity until enough tasks end.

## How the leader hands tasks out

The leader takes the ready tasks of a pool, the longest waiting first. A task goes out when an agent of the pool has room, the run is under its own cap, and every limit of the task has room for its weight.

A heavy task could wait for ever behind a stream of light ones. So a task that finds a limit full reserves it for the rest of that pass: no task behind it takes that limit. Tasks that do not use the limit still go out. A task that could never fit, or whose limit does not exist, reserves nothing.

<LimitQueue />

## Three other caps

| Cap | Where it is set | Default |
| --- | --- | --- |
| Tasks on one agent | `OSTRO_CAPACITY` of the [agent](/learn/agents) | 16 |
| Tasks of one run at once | `max_active_tasks` of `@flow` | 16 |
| Runs of one flow at once | `max_active_runs` of `@flow` | 16 |

A pool has no capacity of its own. It is the sum of what its agents say.

## Why a task waits

The [console](/guides/console) says why each waiting task waits. The reason is not a second opinion: the servers work it out with the same function that the leader uses to hand tasks out.

| The console says | What holds the task |
| --- | --- |
| `Waiting for extract.` | A task before it has not ended. |
| `The flow runs 1 at a time and 1 is running.` | `max_active_runs`: the run is queued. |
| `The run works on 8 tasks at a time and 8 are active.` | `max_active_tasks`. |
| `Limit warehouse does not exist.` | Nobody created the limit. |
| `Limit warehouse is full: 4 of 4 held.` | The limit is full. |
| `Limit warehouse is kept for a task ahead of this one that needs more than is free.` | A heavier task reserved it. |
| `Needs 3 of limit warehouse, which holds only 2.` | The capacity was set below the weight. It never fits. |
| `No agent of pool default is connected.` | No worker to run it. |
| `No agent of pool default has room.` | Every agent is full. |
| `Needs the feature code, which no agent of pool default has, of 2 connected.` | No agent of the pool can run [published code](/learn/what-a-worker-runs#code-that-was-published). |

The names and numbers above are examples. The console also says when a task waits for a retry, and when it was sent to an agent that has not accepted it yet. A task that became ready after the reasons were worked out shows none, instead of a guessed one.

## When a worker is lost

A slot is not freed because a worker is silent. The task may still be running there, and freeing its slot would let one more query reach the database than the limit allows.

If the worker stays away, the slot is freed in one of two ways. An operator confirms that the agent is gone with `ostro-server agent-gone`. Or the attempt's [lease](/learn/agents#leases) runs out and 60 seconds more pass. With the default lease of 5 minutes, a dead worker can hold its slots for 6 minutes after its last renewal. A change of leader frees nothing: the new leader gives running attempts a full new lease.

<TimeLine of="slot" />
