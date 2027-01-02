---
title: Command line
description: Every command and option of python -m ostro, ostro-server and ostro-agent, with their exit statuses.
---

# Command line

| Program | Commands |
| --- | --- |
| [`python -m ostro`](#python-m-ostro) | [compile](#compile), [run](#run) |
| [`ostro-server`](#ostro-server) | [serve](#serve), [check-flow](#check-flow), [local](#local), [put-flow](#put-flow), [deactivate](#deactivate), [pause](#pause), [resume](#resume), [set-limit](#set-limit), [trigger](#trigger), [cancel](#cancel), [get-run](#get-run), [agent-gone](#agent-gone), [enable-feature](#enable-feature), [leader](#leader), [put-role](#put-role), [delete-role](#delete-role), [grant](#grant), [revoke](#revoke), [access](#access), [whoami](#whoami), [audit](#audit), [cleanup](#cleanup) |
| [`ostro-agent`](#ostro-agent) | takes the runner host's command |

A program built with the Rust or Go SDK has two commands of its own, `ostro compile` and `ostro task`. See [Write a flow in Rust or Go](/guides/rust-and-go#build-publish-and-run).

[Settings](/reference/settings) lists the environment variables they read.

## python -m ostro

Needs Python 3.12. A command line it cannot read ends with exit status 2.

### compile

```sh
python -m ostro compile MODULE (--image DIGEST | --code DIR) --pool NAME --out DIR
```

Compiles every flow that `MODULE` defines. A flow that the module imports from another one is not among them. Nothing is
written unless all of them compile.

| Argument | Meaning |
| --- | --- |
| `MODULE` | The module, as Python imports it from here. |
| `--image DIGEST` | The digest of the code image, written into each flow. |
| `--code DIR` | Packs the `.py` files under `DIR`, `MODULE` among them, for workers to import. Data files, compiled extensions and names that start with a dot are left out. Links are refused. |
| `--pool NAME` | The pool whose agents run the tasks. Required. |
| `--out DIR` | Where to write. Required. It may not be inside the `--code` directory. |

One of `--image` and `--code` is required, not both.

| Written to `--out` | What it is |
| --- | --- |
| `<flow id>.json` | One compiled flow, for [`put-flow`](#put-flow). |
| `limits.json` | The capacity of each limit, by name, for [`set-limit`](#set-limit). |
| `source/<hash>.py` | The source of each Python task. A source longer than 1 MiB is not stored, and a line says so. |
| `code/<digest>.zip` | With `--code`, the packed files. The image of each flow is then `code:sha256:<digest>`. |

With `--code` there are at most 2000 Python files, and the packed file is at most 8 MiB. A directory under `DIR` that
holds Python files needs an `__init__.py`, and no top-level module may have a name of Python's standard library or of
the SDK.
[Published code](/guides/published-code) explains what a worker needs for them.

| Exit status | |
| --- | --- |
| `0` | Written. |
| `1` | Something is wrong. The problems are on standard error and nothing was written. |
| `2` | The command line could not be read. |

For the flows of `examples/demo.py`, with that directory and `python` on `PYTHONPATH`:

```sh
python -m ostro compile demo --image local --pool default --out out
```

This writes `chain.json`, `mixed.json`, `orders.json`, `tick.json`, `limits.json` and `source/`.

More: [Publish and run](/guides/publish-and-run).

### run

```sh
python -m ostro run MODULE[:FLOW] [--param NAME=VALUE]... [--params FILE] [--partition TIME] [--json]
```

Runs one flow once on this machine, with the core and the worker that a cluster runs. It needs neither Postgres nor
object storage. It needs `ostro-server` and `ostro-agent`, in the directory that
[`OSTRO_BIN`](/reference/settings#ostro-bin) names or on `PATH`. What the tasks do is real. Nothing of the run is kept.

| Argument | Meaning |
| --- | --- |
| `MODULE[:FLOW]` | The module and the flow in it. Without `:FLOW`, the flow named like the module's last part. |
| `--param NAME=VALUE` | A parameter, as often as needed. Text, dates, times and decimals are written as they are, anything else as JSON. `null` is no value for an optional one. Other users of the machine can see it in the process list. |
| `--params FILE` | A JSON object with parameters. `--param` wins over it. Only their names are printed, but `--json` prints the values too. |
| `--partition TIME` | A time the flow's schedule is due, such as `2026-12-17T06:00:00Z`, or a date on which it is due once. |
| `--json` | The [facts](/reference/facts) of the run on standard output, one JSON object a line, with the values of all parameters. The lines for people go to standard error. |

There is one worker, which runs up to 16 tasks at once. Command tasks run only programs that
[`OSTRO_COMMANDS`](/reference/settings#ostro-commands) lists.

The [secrets](/guides/secrets-and-connections) that tasks declare are read where your `OSTRO_SECRETS` says, as on a
worker. Without it, a flow that declares secrets is refused at once. What a task prints is shown as it is, a secret
too.

| Exit status | |
| --- | --- |
| `0` | The run succeeded. |
| `1` | The run failed. |
| `2` | There was no run, or it could not be followed to its end. |
| `130` | The run was cancelled, by Ctrl-C, Ctrl-\\, `SIGTERM` or `SIGHUP`. |

Cancelling waits for the tasks to end. A second Ctrl-C ends the wait for the run, not the wait for its tasks.

More: [Test a flow](/guides/test-a-flow) and [Quick start](/quick-start).

## ostro-server

One program is both the server and the client of a cluster.

A command that talks to a cluster tries each server in [`OSTRO_SERVERS`](/reference/settings#ostro-servers) until one
takes it: a standby refuses a change, and a server that has not read the
[roles](/guides/roles) yet cannot say what you may do. Either way the next one is asked. The exit status is `0` on success and `1` on any error,
which is written to standard error. There is no `--help`: run it with no arguments for the usage text.

Before it sends a command to a server, the command line asks that server who leads. It gives the connection and that
answer 5 seconds together, and passes over a server that cannot be reached or does not answer in that time. The command
itself then has no time limit, since a leader may need long for it. `leader` and `audit`, which only read, also go on
from a server that cannot read its database. If no server takes the command, you get what the last one said, for example
`http://HOST:PORT gave no answer within 5s`.

Where a command refuses, the message is the server's. These can come from any command that changes something:

| Message | When |
| --- | --- |
| `… may not call …: it needs the permission …` | The servers ask who calls, and no [role](/guides/roles) of yours, or [the service that decides](/guides/policy-service), allows the command. |
| `nothing was changed: the name … of this caller …` | [The record of who did what](/guides/audit#when-a-change-cannot-be-recorded) cannot hold the caller's name and groups. |
| `this node is a standby` | No server in the list leads. |
| `the leader stepped down; the change may or may not have been made` | The leader changed meanwhile, or the database did not answer a change of roles or grants. Look, then ask again. |

### serve

```sh
ostro-server serve
```

Runs a server: it takes agents and clients, and leads or stands by. It needs
[`OSTRO_DATABASE_URL`](/reference/settings#ostro-database-url). On `SIGTERM` or Ctrl-C a leader commits what it decided
and gives up its lease, so that a standby takes over at once. See
[Leader and standbys](/learn/leader-and-standbys).

### check-flow

```sh
ostro-server check-flow IR_JSON_FILE...
```

Checks each compiled flow as `put-flow` would when the server takes it. It needs no server. It prints nothing when all
files pass, and stops at the first that does not, naming the file.

### local

```sh
ostro-server local DIR FLOW REQUEST_FILE
```

One run of one compiled flow, with no database, for a program that starts an agent of its own. `python -m ostro run` is
that program, and you rarely need this command.

| Argument | Meaning |
| --- | --- |
| `DIR` | What `compile` wrote. |
| `FLOW` | The id of a flow in it. |
| `REQUEST_FILE` | `{"params": {...}, "partition": null}`, where the partition may also be a date or time of the schedule. A file, so that the values are not on a command line: keep it readable by you alone. |

It prints `{"listening": "unix:/..."}`, the address for the agent, then `{"seq": n, "fact": {...}}` for each committed
fact. It does not stop by itself when the run ends. The line `cancel` on standard input cancels the run, and the end of
input or a stop signal stops the server. It exits with `0` if the run had ended, however it ended, and all of it was
printed, and with `1` otherwise.

It refuses a `DIR` that others could change. Nobody but you may be able to write in the directory that holds `DIR`, in
one above it that has no sticky bit, or in `DIR` if others can reach it.

### put-flow

```sh
ostro-server put-flow IR_JSON_FILE
```

Publishes one compiled flow. Its version is registered if the cluster has not seen it, and becomes the current one.
Runs that exist keep their version. It prints nothing on success.

With the [`OSTRO_S3_*`](/reference/settings#object-storage) settings, it first stores the source of the tasks, from
`source/` beside the file. Without them it says that the source is not published and goes on. For a flow with packed
code, the settings are required: the code from `code/` beside the file is stored first, and the flow is not registered
if that fails.

It does not read `limits.json`. The server refuses a flow that fails [`check-flow`](#check-flow): one of more than
4 MiB, one with more than 64 KiB of parameter defaults, or one with an invalid description.

### deactivate

```sh
ostro-server deactivate FLOW
```

Stops the flow's schedule and refuses new runs of it. Runs that exist go on. Publishing the flow again activates it.
For a flow that was never published it is refused with `no such active flow`.

### pause

```sh
ostro-server pause FLOW
```

The flow's schedule creates no runs until `resume`, also when the flow is published again. You can still trigger it. It
needs the feature `schedule-pause`, see [enable-feature](#enable-feature), and is refused with `the feature
schedule-pause is not enabled on this cluster` without it. A flow that was never published is refused with `no flow of
this name was ever published`. See [Pause a schedule](/guides/pause-a-schedule).

### resume

```sh
ostro-server resume FLOW
```

Lets the schedule create runs again, from the next due time on. Due times that passed while it was paused are not made
up for.

### set-limit

```sh
ostro-server set-limit NAME CAPACITY
```

Creates a [limit](/learn/limits) or changes its capacity. `CAPACITY` is a whole number from 0 to 4294967295. Tasks that
use a limit which does not exist yet wait, as do tasks that need more than it has. Lowering a capacity stops nothing
that already holds it.

### trigger

```sh
ostro-server trigger FLOW KEY [PARAMS_JSON]
```

Creates a run of an active flow and prints its id, a tab, and `created`. `KEY` is yours: with a key the flow already
has a run for, nothing is created and it prints that run's id and `existed`. Repeating a command is therefore safe.

| Argument | Accepted |
| --- | --- |
| `KEY` | 1 to 250 bytes. Not the text of a scheduled run's key, which is its due time. |
| `PARAMS_JSON` | A JSON object of at most 64 KiB. A parameter left out takes its default. |

The server does not check the types of the values. A Python task fails on a value that does not fit its parameter's
type. A `dict` or `dict[str, Any]` parameter takes any value, and a command task's inputs are not checked.

| Refused with | When |
| --- | --- |
| `no such active flow` | The flow was never published, or is deactivated. |
| `params: no value for ...` | A parameter without a default is missing. |
| `key: this form is reserved for scheduled runs` | The key is the text of a due time. |
| `the journal's database did not answer, and nothing was changed` | The server could not read the run's key there. |

### cancel

```sh
ostro-server cancel RUN
```

Cancels an unfinished run by its id. Tasks that no worker holds are cancelled at once, and the others are stopped. It
is refused with `no unfinished run with this id`. See [Runs and attempts](/learn/runs-and-attempts).

### get-run

```sh
ostro-server get-run RUN
```

Prints the run's state, flow and key, separated by tabs, then a line for each task: id, state, number of attempts.

| State of | Values |
| --- | --- |
| a run | `queued`, `running`, `cancelling`; once ended `succeeded`, `failed`, `cancelled` |
| a task | `pending`, `ready`, `assigned`, `running`, `retry_wait`, `succeeded`, `failed`, `not_taken`, `upstream_failed`, `cancelling`, `cancelled` |

For a run that has ended it prints only the state: flow, key and tasks are empty. A server remembers the last 10,000
ended runs, in memory. For others it answers `not found`. With history kept, the [console](/guides/console) has them.

### agent-gone

```sh
ostro-server agent-gone AGENT
```

Your word that the agent's machine is gone for good. Its attempts are given up at once, so that the tasks can run
elsewhere without waiting for their leases.

::: warning
Say it only of a machine that is really gone. If it is not, a task can run twice at once. A new machine must never take
the dead one's name.
:::

See [Agents](/learn/agents).

### enable-feature

```sh
ostro-server enable-feature NAME
```

Turns on a feature of the core, once every server runs a version that knows it. It cannot be turned off.

| `NAME` | What it adds |
| --- | --- |
| `failure-cause` | A failure that an agent reports as the platform's does not use up the task's attempts, and a failure carries its reason. |
| `attempt-times` | The state keeps the times of attempts, which the console draws. |
| `schedule-pause` | `pause` and `resume`. |
| `secrets` | `put-flow` takes a flow whose tasks declare [secrets](/guides/secrets-and-connections). |

An unknown name is refused with `the leader does not know this feature`.

### leader

```sh
ostro-server leader
```

Prints the leader's epoch, a tab, and its address, or `nobody leads`. A server that cannot read the lease within 1 second
answers `the lease cannot be read`, and the next one is asked.

### put-role

```sh
ostro-server put-role NAME PERMISSION...
```

Makes a role, or replaces the one of this name. The permissions are `read`, `read-data`, `run`, `operate`, `publish` and
`admin`. Replacing a role changes the rights of everyone who has it, at once. It needs `admin` and prints nothing on success. See [Who may do what](/guides/roles).

### delete-role

```sh
ostro-server delete-role NAME
```

Deletes a role that somebody made. It is refused while the role is granted. A role that is not there is no error. It
needs `admin` and prints nothing.

### grant

```sh
ostro-server grant SUBJECT ROLE
```

Gives a role to `group:NAME`, or to `user:PROOF:NAME` where `PROOF` is `token`, `oidc` or `webhook`. It needs
`admin` and prints nothing. Granting it again is harmless.

### revoke

```sh
ostro-server revoke SUBJECT ROLE
```

Takes a role from a subject. It needs `admin` and prints nothing. Revoking what was not granted is harmless.

### access

```sh
ostro-server access
```

Prints a line for each role, with `built in` or `made` and its permissions, a line for each grant, how many subjects
`OSTRO_ADMINS` names and how many changes there were, separated by tabs, and last `decided by`: `roles` or `webhook`. It
needs `admin`.

### whoami

```sh
ostro-server whoami
```

Prints your name, how it was proven, your groups, roles and permissions, one line each, and last `decided by`: `roles` or [`webhook`](/guides/policy-service). It needs no role.

### audit

```sh
ostro-server audit [--actor NAME] [--action CALL] [--target TEXT] [--since TIME] [--limit N] [--before PLACE]
```

Prints who changed what, the newest first, one line for each change: the number, the time, the actor, how the name was proven, the server that passed the call on, the call, the target and the details, separated by tabs. Each filter takes the whole text. `--since` is a time such as `2027-01-31T09:00:00Z`. Without `--limit` there are at most 100 lines, and the limit is 1 to 1,000. A last line `more` gives the `--before` option for the next page. It needs `admin`. See [Who did what](/guides/audit).

| Option | Which rows |
| --- | --- |
| `--actor NAME` | of this name, whatever the proof. `--actor ""` gives the rows without a name |
| `--action CALL` | of this call, as `Trigger` |
| `--target TEXT` | of this target: a flow, `run:ID`, a limit, an agent, a feature, a role, a subject or `data` |
| `--since TIME` | from this time on, as `2027-01-31T09:00:00Z`; an offset such as `+03:00` may stand for the `Z` |
| `--limit N` | at most this many: 1 to 1,000, and 100 without the option |
| `--before PLACE` | the page that follows |

| Message | When |
| --- | --- |
| `--since is a time as 2027-01-31T09:00:00Z` | the time has another form |
| `--limit is a number` | the value of `--limit` is not a number |
| `limit: must be 1 to 1000` | the number is outside these limits |
| `--before is what the last line of an answer says` | the value is not one that `audit` printed |
| `the answer took too long: narrow the question, with another filter or a later time to begin at` | reading took longer than 5 seconds: give a later `--since` or a smaller `--limit`; a filter that matches few rows still reads every day |
| `the journal's database did not answer` | the last server asked could not read its database. It gives the lease 1 second, so a server that is only busy can answer so too |

### cleanup

```sh
ostro-server cleanup [--dry-run] [--journal-days N] [--history-days N] [--audit-days N]
```

Removes now what is older than it is kept, which the leader does each hour by itself. It needs `admin`, and only the leader answers: the command tries the servers in `OSTRO_SERVERS` until one takes it. One cleanup runs on a server at a time. Every cleanup that the leader takes up, other than a dry run, is on [the record of who did what](/guides/audit). See [How long data is kept](/guides/retention).

| Option | What it does |
| --- | --- |
| `--dry-run` | removes nothing and leaves no row: says what would go if the command ran until nothing is left |
| `--journal-days N` | goes by `N` days for the journal in this call, 30 to 3650, in place of `OSTRO_KEEP_JOURNAL_DAYS` |
| `--history-days N` | the same for runs in the history, 1 to 3650, in place of `OSTRO_KEEP_HISTORY_DAYS` |
| `--audit-days N` | for the record, 1 to 3650. Without `--dry-run` it must not be shorter than the leader's `OSTRO_KEEP_AUDIT_DAYS`, and none is taken while that is not set. With `--dry-run` any is |

It prints a line for `journal`, `history` and `audit`, with tabs between the parts: the age in days, or `for ever` for a kind that was left alone; how many days or runs were removed, or `would go`; then, where it applies, `N days wait for a snapshot or an archive`, `more` and `stopped:` with the reason. A call gives each kind about 10 seconds, and the transaction that is under way then still has to end, so a call can take more than 30 seconds. With `more`, run it again. If a line says `stopped`, the exit status is `1`, in a dry run too, after all lines are printed. A line that only says `more` is no failure: the exit status is `0`.

| `stopped:` | When |
| --- | --- |
| `this server has no history database` | an age is set or asked for the history, and the server has no `OSTRO_HISTORY_URL`. So with `OSTRO_KEEP_HISTORY_DAYS` set and no history, every `cleanup` ends with exit status `1`, a dry run too |
| `somebody reads it in a transaction that stays open, or has another lock on it: try again later` | the days of the journal or of the record could not be locked |
| `its tables could not be locked in time: somebody reads it in a transaction that stays open, or has another lock on it, or its database was slow to answer: try again later` | the same in YugabyteDB, where taking a lock can run past its time limit with nobody in the way |
| `its database did not answer as it should, and the log of this server says how` | the database failed |
| `the clock of its database and that of this server are more than a day apart: set the wrong one right` | the two clocks differ by more than a day, either way |
| `this server no longer leads` | another server took the lead during the call |
| `run N of the flow "FLOW" alone takes too long to remove, most likely for the size of its outputs or the number of its tasks and attempts, and the runs that ended after it wait for it` | one run of the history cannot be removed in time; `N` and `FLOW` are that run and its flow. The later ones wait until it is [removed by hand](/guides/retention#remove-a-run-by-hand). The log warns with the same words, and the leader then leaves the history alone for an hour; `cleanup` tries at once |

| Message | When |
| --- | --- |
| `journal_days: must be 30 to 3650` | the number for the journal is outside these limits |
| `history_days: must be 1 to 3650`, `audit_days: must be 1 to 3650` | the number for the history or the record is outside these limits |
| `--journal-days is a number of days`, `--history-days is a number of days`, `--audit-days is a number of days` | the value is not a whole number from 0 |
| the usage text | another option, or an option without its value |
| `audit_days: a call cannot remove the record of who did what sooner than the deployment has set by OSTRO_KEEP_AUDIT_DAYS, which is not set at this server, so the record is kept for ever. Nothing was removed. A dry run may ask with any age` | `--audit-days` without `--dry-run`, and the leader has no `OSTRO_KEEP_AUDIT_DAYS`; nothing of any kind is removed and nothing is recorded |
| `audit_days: a call cannot remove the record of who did what sooner than the deployment has set by OSTRO_KEEP_AUDIT_DAYS, which is 90 days at this server. Nothing was removed. A dry run may ask with any age` | `--audit-days` without `--dry-run` is shorter than the leader's `OSTRO_KEEP_AUDIT_DAYS`, here 90; nothing of any kind is removed and nothing is recorded |
| `a cleanup is under way` | another call, or the leader's own pass, is under way on the server (`ABORTED`); nothing is recorded |
| ``not everything that is old could go: the lines with `stopped` say why`` | printed after the lines when a kind stopped |
| `the journal's database did not answer, and nothing was removed` | that the command was asked for could not be put on the record |
| `nothing was removed; the record may say that it was asked for` | it is not known whether the row was written |
| `the leader runs an older build, which cannot remove old data on request` | the leader does not know the command |

In the local stack of `compose.yaml`, these commands run in a container of their own, for example
`docker compose run --rm cli leader`. See [Local stack](/guides/local-stack).

## ostro-agent

```sh
ostro-agent [RUNNER HOST COMMAND...]
```

Runs tasks for a cluster: one agent on each worker. It starts the command it is given, the runner host, and starts it
again whenever it ends. Without a command, a runner host started in another way may connect to its socket.

| Argument | Meaning |
| --- | --- |
| `-h`, `--help` | As the first argument: prints the usage and the settings, and exits with `0`. |
| anything else | The runner host's command and its arguments. |

The runner host of Python tasks is `python -m ostro.runner MODULE...`, with the modules whose tasks this worker runs:

```sh
ostro-agent python -m ostro.runner demo
```

All else comes from [settings](/reference/settings#agent): `OSTRO_AGENT` and `OSTRO_AGENT_DIR` are required. It
stops on `SIGTERM` or Ctrl-C, ending every task it runs. The exit status is `0` after such a stop and `1` when it cannot
start.

It does not start unless it can read every process in the process table and may send signals. On Linux, `/proc` must
be mounted without `hidepid`, and the soft limit of open files must cover the capacity.
