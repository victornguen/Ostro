# Product

<!-- impeccable:product-schema 1 -->

## Platform

web

## Stack

Chosen by the owner from a recommendation: a React and TypeScript single-page app built with Vite, served as
static files by the control-plane servers themselves; gRPC-web to the same service the command line uses; TanStack
Query, Router and Table; shadcn/ui on Radix and Tailwind; React Flow with dagre for the graph; Vitest and
Playwright.

## Users

Two people, the first one first.

- The operator on call. Opens the console because something is late or a page fired, often at night and often on
  a laptop. Needs to see in seconds what is running, what waits and why, whether the workers are there, and which
  server leads.
- The data engineer who owns flows. Opens it during the working day to start a run, follow its tasks, and read why
  one failed.

## Product Purpose

Ostro is an in-house workflow orchestrator, built to replace Airflow. The console is the way to see what it is
doing and to act on it without the command line. It succeeds when a question that begins "why is this not running"
is answered by the screen, with the reason the control plane itself recorded.

## Positioning

Every decision the control plane takes is a fact in one journal, and every server folds the same journal. So the
console never guesses: a waiting task has a recorded reason, the leader is a recorded fact, and any server can
answer a read.

## Operating Context

- Three control-plane servers, one of which leads; workers ("agents") connect to the leader and run tasks.
- A flow is a graph of tasks with typed parameters, registered in versions. A run is one execution of a flow,
  identified by the flow and a key. A task has attempts.
- Pools limit how many tasks run at once; a task waits for a slot in its pool.
- People reach the console from a browser inside the company network.

## Capabilities and Constraints

Confirmed for the first version:

- Live state only: flows, unfinished runs with their tasks, pools and their use, agents, the leader. A run that
  ended is known for a short time after; older history is not kept in a form the console can read yet.
- Trigger a run with parameters, cancel a run, and pause or resume a flow's schedule. Nothing else changes state from
  the console.
- No sign-in and no roles yet. The console is reachable on the local machine only until they exist.
- A task's sheet shows what each attempt printed, while it runs and after, from object storage. No search in a log, no
  download of the whole of one, and no redaction of secrets: what a task prints is shown.

Undecided, and not to be invented: run history and its store, sign-in and roles, alerts.

Terms, as the product uses them: flow, version, run, key, task, attempt, pool, slot, agent, leader, epoch, journal,
fact. Not "DAG", "job", "worker node" or "queue" for these.

## Brand Commitments

The name is Ostro, a working name. No logo, palette or typeface is fixed.

## Evidence on Hand

- A running local stack of three servers and two agents, with two example flows in `examples/`.
- The task states the control plane records: pending, ready, assigned, running, waiting to retry, succeeded,
  failed, not taken, upstream failed, cancelling, cancelled. Run states: queued, running, cancelling, and how it
  ended.
- No users outside the owner, no measurements of the console, no screenshots. None are to be made up.

## Product Principles

1. Say why. Every state that makes a person wait shows the recorded reason next to it.
2. Show what the system knows, and say plainly what it does not keep.
3. The whole system first, one flow second: the first screen answers the operator's question.
4. An action names exactly what it does and reports exactly what happened, including a refusal's own words.
5. Live means live: a view says how old its data is and which server answered.

## Accessibility & Inclusion

State is never carried by colour alone. Everything works from the keyboard. Text contrast meets WCAG 2.2 AA.
