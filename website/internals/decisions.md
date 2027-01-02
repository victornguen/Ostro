---
title: Decisions
description: The decision records behind the current design, each with what was decided and why.
---

# Decisions

Each decision of the design has a record in `docs/adr` in the repository. A record says what was decided, why, and what was left out. This page lists records 0007 to 0026 and 0028 to 0037, which describe the current design. Records 0002 to 0006 describe an earlier one, which ran Airflow's Task SDK in the workers.

Some records mark single points as provisional: they are built, and not yet confirmed. Where a record and the code differ, the code is what runs.

## The core, the journal and the servers

| Record | Title | What was decided, and why |
| --- | --- | --- |
| 0007 | The core decides once and records facts | The core is two functions: one decides and emits facts, one folds a fact into state. The journal is the only source of truth, so a standby that folds the same facts has the same state |
| 0008 | One leader, fenced writes, takeover | One server leads and the others follow. Every write names the leader's epoch and the last fact it knows, so an old leader writes nothing |
| 0009 | Starting a task in three steps, and leases | A task's function starts only after the journal says that it runs. A lease bounds how long the core waits for a silent worker |
| 0012 | New journal content behind a feature, and a failure's cause | A server first learns to read new content and an operator then enables it, so that a roll-back is safe until then. A failure says whether the task or the platform caused it |
| 0024 | Schema changes that leave the roll-back open | A change of the database schema only adds, and an older build reads past what it does not know. One more row in the old migration table had stopped an older server from leading |
| 0028 | Who is calling | With a file of tokens, every request has a known caller or is refused. Roles and a record of who did what both need that first |
| 0029 | Sign-in modules | Beside the file of tokens, a server can take the word of an OpenID Connect provider or of a webhook about whose a token is, since a company already has a place where its people sign in. The servers themselves still need tokens of the file |
| 0031 | Who may do what | A server that asks who calls allows only what a role gives, since a token made for one job could do every other. Roles are rows of Postgres, which the leader writes |
| 0032 | A service that decides | A server can ask a service of yours about each call in place of the roles, since some keep such rules elsewhere already. No answer refuses the call |
| 0033 | Sign-in in the browser | A server runs the provider's sign-in itself, or takes a token of the file, and the browser keeps a signed cookie, since the console's page could not say who used it. No server keeps a session |
| 0034 | Who did what | Each change that a caller made has a row in Postgres, written in the transaction of the change, since a line in a log can be lost |
| 0035 | How long data is kept | Old journal days, ended runs and days of the record leave the databases by ages that you set, and the journal keeps at least 30 days, since history is written from it |
| 0036 | The journal on YugabyteDB | The journal and its lease can be in YugabyteDB, through the code that works with Postgres; tried on one node and on three nodes on one machine, so nothing yet says that the system runs across regions |

## Agents, workers and data

| Record | Title | What was decided, and why |
| --- | --- | --- |
| 0010 | The agent | One process per worker. One part of it owns every attempt, and slow work runs elsewhere, so that no lease timer waits for it |
| 0011 | A native SDK and a runner instead of the Airflow Task SDK | Python flows are written with the `ostro` package and run by the project's own runner. The Airflow Task SDK needs Airflow and over 130 packages in every worker image |
| 0013 | Outputs by reference: the agent hands out storage URLs and builds references from what storage says | A value too large for the journal goes through object storage. The agent hands out storage URLs and builds the reference from what the store answers, not from what the task claims |
| 0014 | The agent's spool writes in batches | The agent writes what waits together in one batch, because one write at a time was the limit on how many tasks an agent could start |
| 0020 | Tasks that are commands | A task can be a program in any language that the worker's image holds. The worker's operator lists the programs that may run |
| 0025 | What an agent says of itself when it connects | An agent names its protocol and features, so that work which needs a feature goes only to agents that have it |
| 0026 | A worker runs the code that a flow was published with | A worker may fetch published code, so that a changed task needs no new image. It is off by default, because whoever may publish then runs any Python there |
| 0037 | Secrets and connections for tasks | A task declares the secrets it reads, and the agent reads them for each attempt from where its operator says, so that no server ever has a value |

## Console, history and schedules

| Record | Title | What was decided, and why |
| --- | --- | --- |
| 0015 | The browser console: a service of its own, served by every node | A service of its own for the browser, served by every server, a standby too |
| 0016 | Run history: rows derived from the journal, that nothing decides by | Rows for people to read, written from committed facts. Nothing decides by them, so a slow or lost history database on a server of its own leaves scheduling alone |
| 0017 | What a task is given and what it returned, in the console's service | The console shows a task's declared inputs and outputs, and fetches the values of one task in a call of their own |
| 0018 | The source of tasks, published with a flow and told by the console's service | The text of each task's function is stored beside the flow at publish time, outside the description and the journal |
| 0019 | Each attempt's output is a log of its own in object storage | One log per attempt in object storage, so that it can be read while the task runs, from any server and after the worker is gone |
| 0021 | Pausing a flow's schedule | A pause is a flag of its own, which only a resume ends. Publishing does not resume, since a deployment does not know why the schedule was paused |

## Writing and testing flows

| Record | Title | What was decided, and why |
| --- | --- | --- |
| 0022 | Running one flow on a developer's machine | `python -m ostro run` starts the real core and worker without Postgres, so that a flow can be tried before it is published |
| 0023 | Testing a flow | The test kit is the local run as a function: a real run and not a model of one |
| 0030 | SDKs for compiled languages: one program that compiles its flows and runs its tasks | A project builds one Rust or Go program, and each of its tasks is a command task. So nothing changes in the servers, the agent or the runner |
