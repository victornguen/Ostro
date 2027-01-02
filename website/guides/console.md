---
title: Use the console
description: What each page of the browser console shows, why a task waits, and what you can do there.
---

# Use the console

The console is a page in the browser that shows which runs are unfinished and why. From it you trigger a run, cancel one and pause a schedule.

::: warning
By default the console asks nobody who they are. Whoever reaches it may trigger, cancel and pause, and can read what tasks were given, returned and printed. The console redacts nothing. If the server asks who calls, by [a file of tokens](/guides/tokens) or [your sign-in](/guides/sign-in), the console asks you to [sign in](#signing-in-and-rights). %product% is an early prototype, not usable yet.
:::

## Open it

On the [local stack](/guides/local-stack), open `http://localhost:7481`. The second and third servers are on ports 7482 and 7483.

On your own cluster, a server serves the console when `OSTRO_CONSOLE_LISTEN` is set, on a port of its own. A standby serves it too.

| Setting | What it is |
| --- | --- |
| `OSTRO_CONSOLE_LISTEN` | the address. Another address than loopback also needs `OSTRO_NO_AUTH=yes`, or `OSTRO_TOKENS` or `OSTRO_AUTH`, behind which a person has to [sign in](/guides/browser-sign-in) |
| `OSTRO_CONSOLE_DIR` | the built app, required with `OSTRO_CONSOLE_LISTEN`: without it the server does not start. Build it with `(cd ui && npm ci && npm run build)`, which needs Node |
| `OSTRO_CONSOLE_HOSTS` | the hosts that a browser may name, as `HOST:PORT` separated by commas. Set it for a mapped port or a proxy. Behind a proxy, or on port 80 or 443, a browser may send the host alone: name it as it is sent, without a port |

Three parts of the console need more settings:

- runs that ended, with `OSTRO_HISTORY_URL` set on the servers;
- the source of tasks, with the `OSTRO_S3_*` settings on the servers and on `put-flow`;
- the logs of tasks, with the `OSTRO_S3_*` settings on the servers and the agents.

To look at the pages with made-up data and no servers, run `VITE_FIXTURE=1 npm run dev` in `ui`.

## Signing in and rights

If the server asks who calls, the console opens its sign-in page: see [Sign in from a browser](/guides/browser-sign-in). The top bar then shows who is signed in, and under the name the button `Sign out`.

[Roles](/guides/roles), or [a service of yours](/guides/policy-service), decide what you may do. The console says what you may not do:

| What | Needs | Without it the console says |
| --- | --- | --- |
| every page | `read` | `Nothing to show` |
| `Trigger run` | `run` | `Triggering a run needs the permission run.` |
| `Run again`, `Cancel run` | `run` | `Run again and Cancel run need the permission run.`; `Run again needs the permission run.` for a run that has ended; `Cancel run needs the permission run.` for an unfinished run of which only the state is left |
| `Pause schedule`, `Resume schedule` | `operate` | `Pausing or resuming the schedule needs the permission operate.` |
| the log of a task | `read-data` | `The log needs the permission read-data.` |
| what a task was given and returned | `read-data` | `What this task was given and returned needs the permission read-data.` |
| the source of a task | `read-data` | `The source needs the permission read-data.` |

The console dims a button that you may not use. The keyboard still reaches it, and its line is on the page. An open dialog follows your rights too, and says why you may not use it. A task's declared settings stay visible without `read-data`.

Without `read`, the console shows `Nothing to show` in place of every page. It says who you are and names your subject, as `user:token:bob`, so that an administrator can grant you a role. Where a service decides, it says to ask whoever runs that service.

The console asks again who is signed in when its window gets the focus. If somebody has given you a role in the meantime, you do not have to reload: come back to the window, or press `Look again` on that page. The button says `Looking` while it asks. If you still do not have the role, or no server has answered, it then says `You still do not have it.` or `No server has answered.`

What the console dims or leaves out only saves you from a refusal: the server decides on every call. Where the server asks nobody, or does not answer who you are, the console offers everything. Where a service decides, the server asks it about each permission before it answers who you are, so the console waits up to 20 seconds for that answer. After 10 seconds without it, the pages open with everything offered. When the server refuses a change, its words show where you asked for the change, and the buttons then follow your new rights.

The console shows a refused read as a refusal, with the server's words: on the page after `The server refuses this:`, and in the top bar after the server's name and `refuses this:`. A service that decides can refuse a read while it still says that you have the permission. When the server refuses only a call for history, the pages do not show the refusal: they say `History does not answer`.

## The top bar

The bar holds the five pages: **Overview**, **Flows**, **Runs**, **Pools** and **Limits**. It names the leader and its epoch, or says `No leader`. It says which server answers, as `Live from` and the server's name.

When the answers get old, the bar says how old they are. The pages of a run and of a flow then hold back their buttons, so that you do not act on old data.

The **Settings** menu has:

| Setting | Choices |
| --- | --- |
| Theme | System, Light, Dark |
| Animation | Full, Simple. Until you choose, it follows your system's setting for reduced motion |
| Updates | every 1 s, 2 s or 5 s, or paused |
| Times | Local, UTC |
| Shortcut keys | On, Off. With them on, `/` finds a run by its key or number |

The console asks the server for fresh data at the interval you choose. A tab in the background asks every 15 s.

## Overview

The Overview shows the unfinished runs, those that need attention first or the newest first. Where something holds a run up, its row says what. Beside them are the recent attempts against the clock, the limits, the pools and their agents, and the runs that ended last.

With history, it also says how many runs failed in the last 24 hours and links to all failed runs.

## Flows

**Flows** lists every flow with its latest ended run, whether it is active, paused or not active, its schedule, the next due time, the pool, the version and how many runs are queued and running.

A flow's page shows its runs, its graph, its parameters, its current version and its tasks as declared: what each waits for, returns, how often it is tried, its time limit, the limits it names and its entry point. From this page you can:

- **Trigger run**. Give a key, which names the run, and a value for each parameter. A key that had a run already starts nothing, and the console shows that run's parameters.
- **Pause schedule** and **Resume schedule**, on a flow that has a schedule. See [Pause a schedule](/guides/pause-a-schedule).

## Runs

**Runs** lists unfinished runs and runs that ended. Filter them by a key or a run number, by flow and by state. The console finds an unfinished run by any part of its key, and a run in history by the start of the key. Where history is kept, **Older** loads earlier runs.

Without history a server lists, beside the unfinished runs, only the latest ended runs that it remembers. It forgets those ended runs when it restarts.

## A run

When a run is not moving, its page says why under the heading. It shows the run's parameters, key, version, what triggered it, its partition and times, then its graph, its tasks against the clock and a table of its tasks.

From this page you can:

- **Cancel run**. It asks for confirmation first. Tasks that have not started will not run, and the leader tells running tasks to stop.
- **Run again**. It opens the trigger dialog with the run's parameters and a new key. The new run is a run by hand, of the current version, with no partition.

## A task

Select a task to open it beside the run. It shows:

- the attempt, the agent, the times and why it waits or failed;
- the log of an attempt. You choose the attempt. A running attempt's log grows as you watch. A log keeps at most 16 MiB and says when it was cut;
- what the task was given and returned. For a value passed by reference you see its address, size, version, checksum and columns;
- the source of the task, or the command of a command task;
- the settings it was declared with.

The line under the table of tasks on a run's page still says that logs are not shown. That line is out of date: selecting a task shows its log.

## Pools and Limits

**Pools** lists each pool with its ready tasks and its agents, whether each is connected, and how many tasks it holds of its capacity.

**Limits** lists each limit with how much of it is held, by which tasks, and how many tasks wait for it. The page marks a limit that tasks name and nobody created as `Does not exist`.

## Why a task waits

Beside a task that waits, the console says why in one sentence:

| The console says | What to look at |
| --- | --- |
| Waiting for `a` and `b`. | tasks before it that have not ended |
| The flow runs N at a time and M are running. | the run is queued |
| The run works on N tasks at a time and M are active. | the flow's limit on tasks at once |
| Limit `x` does not exist. | create it with `set-limit` |
| Limit `x` is full: H of C held. | **Limits** shows who holds it |
| Limit `x` is kept for a task ahead of this one that needs more than is free. | the heavier task goes first |
| Needs W of limit `x`, which holds only C. | it never fits: raise the limit or lower the weight |
| No agent of pool `p` is connected. | start an agent of that pool |
| No agent of pool `p` has room. | add agents or capacity |
| Needs the feature `f`, which no agent of pool `p` has, of N connected. | for `code`, see [Publish code with a flow](/guides/published-code); for `secrets`, see [Secrets and connections](/guides/secrets-and-connections#when-something-goes-wrong) |
| Sent to `a`, which has not accepted it yet. | the agent is preparing the task, or cannot |
| Waiting for `a` to stop `t`. | a task that was told to stop has not ended |
| Attempt N failed: the reason. Retries at T. | the retry delay |
| `a` has not been connected since T. | the agent is lost. The console says when it is presumed gone |

[Limits](/learn/limits) and [Runs and attempts](/learn/runs-and-attempts) explain what is behind these.

## What the console does not do

- It has no page for [roles](/guides/roles) and grants, or for [the record of who did what](/guides/audit), and the page of a run does not say who triggered or cancelled it. It has no list of who is signed in, and it does not renew a session.
- It does not publish flows or set limits. Use the [command line](/guides/publish-and-run).
- The Pools and Limits pages show the present only, with no history.
- It asks for data at intervals. No server pushes changes to it.

The records `docs/adr/0015-console.md` to `docs/adr/0019-task-logs.md`, and `0021` for pausing, describe the console.
