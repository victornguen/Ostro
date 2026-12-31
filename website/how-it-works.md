---
title: How it works
description: The pieces of %product%, what a fact is, the life of one run, and what happens when a task fails or the leader dies.
---

# How it works

One server decides. It writes every decision to a journal, and nobody acts on a decision that is not there yet. The rest of the system follows from that one rule.

## The pieces

%product% has two programs of its own: a server and an agent. Three servers run side by side. One of them leads and the other two stand by. Agents run on the workers, where your tasks run.

<Pieces />

The servers can also keep a history of the runs that have ended, in a Postgres database that you name, so that the console can still show them later. Nothing is decided from it, so the picture leaves it out.

## What a fact is

A fact is a decision that has already been made. It is never a request. "The task `extract_orders` is ready" is a fact, and so is "attempt 1 of it is assigned to `agent-1`". There are 21 kinds. Each fact has a number and a time, and once it is written it is not changed.

In the journal a fact is a small piece of JSON. This one comes from the project's own test data. It says that an attempt failed, that the task's code was the cause, and when to try again:

```json
{
  "kind": "task_failed",
  "at": 1767225600000,
  "run": 4294967297,
  "task": 0,
  "cause": "user",
  "retry_at": 1767225601000
}
```

Two functions work with facts.

- **Decide** takes something that happened, such as a trigger or a result, and answers with facts. Only the leader does this.
- **Fold** takes one fact and applies it to the state. Every server does this. Fold decides nothing: if a task becomes ready, there is a fact that says so.

So the state of the system is the list of facts, applied in order. Two servers that have folded the same facts have the same state. The two step-by-step diagrams below work the same way: each keeps a short list of facts and draws what they fold to.

## The life of one run

The example flow `orders` has two tasks. The first makes a table, the second adds up a column of it. Here is its run, from the trigger to the end, with the journal below.

<RunSteps />

An attempt starts in three steps, not one: assigned, accepted, started. If the agent does not accept within 10 seconds, the leader takes the assignment back and gives it out again. That costs the task nothing, because its function has not run.

## When a task fails

When an attempt is reported as failed, the leader records `TaskFailed`. When its worker falls silent, nobody reports anything: once the wait described below is over, the leader records `AttemptSuspected`. Either fact carries the time of the next attempt, if there is one. When that time comes, the task is ready again, and its next assignment has the next attempt number. If no attempt is left, the task has failed, and tasks that needed its success are recorded as skipped.

What a failure costs depends on whose it was.

| What happened | What it costs |
| --- | --- |
| The function raised an error, ran past its timeout, or its process ended without an answer, or a process that the agent knows was not ready in time (a task of published code loses nothing for that) | One of the task's own attempts. You set their number and the wait between them. The default is a single attempt. |
| The worker was lost, or its agent could not do its part: for example, the time ran out before it had recorded the attempt's start | One of three attempts that the platform allows itself for each task. At the third such loss the task fails. |
| The assignment was never accepted | Nothing. The task is ready again. |

For failures that an agent reports about itself, the second row holds once an operator has enabled the feature `failure-cause`. Until then they count against the task's own attempts.

### Never two attempts at once, by design

Silence does not prove that a worker is dead. So the leader waits before it starts a new attempt. The old one must be confirmed gone, or its lease must have run out and another 60 seconds must have passed.

The agent keeps the other side of this bargain. It renews the lease of each attempt, and it ends an attempt whose lease has run out, with everything that attempt started. This has known gaps. A process that detaches itself from its task can outlive it, for example.

## When the leader dies

Which server leads is written in one row in Postgres, the lease. It names the holder and an epoch, a number that grows by one with every takeover.

<Failover />

### The fence

Each batch of facts is one statement in one transaction. It names the writer's epoch and the number of the last fact that the writer knows. If either differs from the row, the batch writes nothing. A server that slept through a takeover cannot slip a decision in, however sure it is that it still leads.

A leader also steps down at the first doubt. If the connection breaks during a commit, it cannot know whether the batch went in. It does not guess. It gives up its state and reads the journal again.

### What was measured

The leading server was killed 100 times under load, and started again each time. The lease was taken again after 4.95 to 5.11 seconds, half of the time in under 5.03 seconds. No attempt ran twice.

The test ran on 20 December 2026 on an Apple M4 Pro with 14 cores and 24 GB. It had three servers, two agents played by the test, and Postgres 17.12 with a synchronous standby in Docker.

The synchronous standby matters. In a run with an asynchronous one, a failover of Postgres itself lost facts that clients and agents had already been told of.

### What running tasks notice

Usually nothing. An attempt goes on while its own lease holds. With the default lease of 5 minutes, simulated tasks survive an outage of the control plane of up to 215 seconds. Longer outages are not tested. A task that must survive more can ask for a longer lease.

## What a worker may run

A flow cannot make a worker run just anything. By default a worker runs two things:

- **Python functions** that were made tasks, in modules that its runner host loaded when it was started, or that those modules import. A flow in a new module needs a restart of the runner host with that module named.
- **Programs** that the worker's operator has listed in `OSTRO_COMMANDS`. A program gets its inputs as files and names its outputs in a manifest file. With no list, a worker runs no programs.

An operator can open a worker further with `OSTRO_CODE=yes`. The agent then also fetches code that was published with a flow and runs that. It checks the code against its SHA-256 before it uses it.

::: warning Who may publish then decides what runs
By default nobody is asked who they are. With `OSTRO_CODE=yes`, whoever can publish a flow and write to the bucket can run any Python on that worker, as the agent's user. The setting is off by default. Turn it on only where everyone who may call the server may do that: everyone who reaches it, or, where it asks who calls, everyone whom it lets in by [a token](/guides/tokens) or [your sign-in](/guides/sign-in). There are no roles.
:::
