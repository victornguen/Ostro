---
title: Who may do what
description: The six permissions, the roles that hold them, and how to give a role to a person, a group or an automation.
---

# Who may do what

A server that asks who calls, by [a file of tokens](/guides/tokens) or [a sign-in](/guides/sign-in), allows nothing that is not given. A known caller without a role may ask who leads and what its own rights are, and nothing else. This page describes roles. A server can ask [a service of yours](/guides/policy-service) instead of using them.

A server that asks nobody checks nothing: everyone who reaches it may do everything. A [local run](/reference/cli#local) checks nothing either.

::: warning Before you upgrade a server that already asks who calls
Older builds let every known caller do everything. With `OSTRO_TOKENS` or `OSTRO_AUTH` set, after the upgrade nobody may do anything that needs a permission until `OSTRO_ADMINS` or grants exist. No agent can attach unless its token is in the group `system:agents`. Set `OSTRO_ADMINS` and the group before you replace the servers: an older build ignores both. Make the grants after: an older build does not have the commands. While old and new builds run together, and after a roll-back, a leader of the older build lets every known caller do everything. A newer build also does not start with a file of tokens that has the [digest of an empty text](/guides/tokens#make-a-token): remove such an entry first.
:::

## Permissions

There are six. Find the command that was refused:

| Permission | Commands | Calls of the servers |
| --- | --- | --- |
| `read` | `get-run` | `GetAgents`, `GetRun`; on the console's port `GetOverview`, `GetFlow`, `GetRun`, `ListEndedRuns`, `GetPastRun`, `GetRecentRuns` |
| `read-data` | none | on the console's port `GetTaskData`, `GetSource`, `GetTaskLog` |
| `run` | `trigger`, `cancel` | `Trigger`, `Cancel` |
| `operate` | `pause`, `resume`, `set-limit`, `agent-gone` | `SetPaused`, `SetLimit`, `AgentGone` |
| `publish` | `put-flow`, `deactivate` | `PutFlow`, `Deactivate` |
| `admin` | `put-role`, `delete-role`, `grant`, `revoke`, `access`, `enable-feature`, `audit`, `cleanup` | `PutRole`, `DeleteRole`, `Grant`, `Revoke`, `GetAccess`, `GetAudit`, `EnableFeature`, `GetState`, `Cleanup` |

`leader` and `whoami` need no permission. Neither does the console's [`WhoAmI` call](/guides/browser-sign-in#the-whoami-call), which is also answered to somebody who is not signed in.

::: warning read shows parameters and failure texts
`read` covers the page of a run in the console, which shows the run's parameters, and the text of a task's failure, of which at most 1,000 bytes are kept. Keep secrets out of both. Task values, source and logs need `read-data`. `GetState`, the whole state of a server, needs `admin`.
:::

## Built-in roles

A role is a name for some permissions. A caller may do what any of its roles gives. Four roles are there from the start and cannot be changed:

| Role | Permissions |
| --- | --- |
| `viewer` | `read` |
| `operator` | `read`, `read-data`, `run`, `operate` |
| `publisher` | `read`, `read-data`, `run`, `publish` |
| `admin` | all six |

Whoever may publish chooses what runs on the workers, and published code can read what a worker can. Give `publish` as carefully as `admin`. Whoever may publish a flow in a namespace can also read that namespace's [secrets](/guides/secrets-and-connections).

## Make a role of your own

```sh
ostro-server put-role nightly read run
ostro-server grant user:token:nightly-job nightly
```

The name of a role is 1 to 63 lower-case ASCII letters, digits and `-`, and does not begin with `system`. A role has at least one permission. `put-role` with the name of a role that exists replaces it and changes the rights of everyone who has it, at once. There can be at most 1,000 roles and 10,000 grants.

To delete a role, revoke its grants first:

```sh
ostro-server revoke user:token:nightly-job nightly
ostro-server delete-role nightly
```

These four commands print nothing when they succeed. Doing the same again is harmless.

## Subjects

A role is given to a subject:

| Subject | Who it is |
| --- | --- |
| `group:NAME` | every caller in this group |
| `user:PROOF:NAME` | the caller of this name, proven this way. `PROOF` is `token`, `oidc` or `webhook` |

A name needs its proof. A person at a provider may have the same name as an automation in the file, so `user:alice` would be two callers, and it is refused. `user:token:alice` and `user:oidc:alice` are different subjects.

A group needs no proof. Whatever says who is in a group, the file, a provider or a webhook, is trusted with that. Give a role to a group only if you trust each of those that you use to fill it.

The server compares subjects as they are written, capitals included. A provider's names come in lower case and a webhook's come as it sends them. Copy the name and the proof from `whoami`. A group that begins with `system:` shows there too, but no role can be given to it.

## Grant and revoke

```sh
ostro-server grant group:data-eng operator
ostro-server grant user:token:ci-publisher publisher
ostro-server revoke user:token:ci-publisher publisher
```

A server that does not lead refuses, and the command line goes on to the next server in `OSTRO_SERVERS`. Each change is a line in the leader's log, `changed who may do what`, with who made it and what it was. It also has a row in [the record of who did what](/guides/audit), written with the change.

## See what there is

`access` shows all roles and grants. It needs `admin`. With the role `nightly` made and three grants given, it prints:

```sh
ostro-server access
```

```text
role	viewer	built in	read
role	operator	built in	read, read-data, run, operate
role	publisher	built in	read, read-data, run, publish
role	admin	built in	read, read-data, run, operate, publish, admin
role	nightly	made	read, run
grant	group:data-eng	operator
grant	user:token:ci-publisher	publisher
grant	user:token:nightly-job	nightly
OSTRO_ADMINS	1 there
changes	4
decided by	roles
```

The line `OSTRO_ADMINS` says how many subjects that setting names, not who they are. `changes` counts the changes of roles and grants. `decided by` says whether the roles decide or [a service of yours](/guides/policy-service).

`whoami` shows your own name, how it was proven, your groups, roles and permissions. It needs no role:

```sh
ostro-server whoami
```

```text
name	alice
proven	token
groups	platform-admins
roles	admin
permissions	read, read-data, run, operate, publish, admin
decided by	roles
```

## The first administrator

`OSTRO_ADMINS` names subjects, separated by commas, who have the role `admin` whatever the grants say:

```sh
export OSTRO_ADMINS=group:platform-admins,user:token:alice
```

It is the way in for the first administrator, and the way back after a mistake. They have these rights also while a server cannot read the roles. A server reads it at start and goes by its own setting, so give every server the same and restart them to change it. An entry that is not a subject stops the start, and so does a setting with nothing in it.

## Set up from nothing

1. Set up who is known: [a file of tokens](/guides/tokens), and [a sign-in](/guides/sign-in) if people sign in at a provider. In the file, put the tokens of agents in `system:agents` and those of servers in `system:servers`:

```json
[
  {"sha256": "<sha256 of the token of alice>", "name": "alice", "groups": ["platform-admins"]},
  {"sha256": "<sha256 of the token of ci-publisher>", "name": "ci-publisher", "groups": []},
  {"sha256": "<sha256 of the token of server-1>", "name": "server-1", "groups": ["system:servers"]},
  {"sha256": "<sha256 of the token of agent-1>", "name": "agent-1", "groups": ["system:agents"]}
]
```

2. Name the administrators and start every server with these settings:

```sh
export OSTRO_TOKENS=tokens.json
export OSTRO_ADMINS=group:platform-admins
```

3. As `alice`, check that you are an administrator. `roles` must say `admin`:

```sh
export OSTRO_TOKEN_FILE=alice-token
ostro-server whoami
```

4. Give roles to groups and automations, then look at the result:

```sh
ostro-server grant group:data-eng operator
ostro-server grant user:token:ci-publisher publisher
ostro-server access
```

Keep `OSTRO_ADMINS` set. An administrator can revoke the last grant of `admin`, their own too. With the setting there is still a way in; without it, set it again and restart the servers.

A server that asks nobody takes these commands from anyone, so roles can be made ready before `OSTRO_TOKENS` or `OSTRO_AUTH` is set. By the same rule anyone who reached it could have made some: look at `access` first.

## Workers and servers

| Program | What it needs |
| --- | --- |
| `ostro-agent` | a token of the file in the group `system:agents`. No role gives this, `admin` neither, and a group of this name from a provider or a webhook does not count |
| `ostro-server serve` | a token of the file in the group `system:servers`, so that a [standby can pass changes on](/guides/tokens#a-change-made-at-a-standby) |

An agent that is already connected stays connected when you take the group away, until its connection breaks.

The standby and the leader both check a change that a standby's console passes on, each by the caller's own rights. The server's token gives the caller nothing more.

## When something is refused

A refusal names the caller, how it was proven, the call and the permission that it needs:

```text
Error: code: 'The caller does not have permission to execute the specified operation', message: "\"ci-publisher\", proven by token, may not call AgentGone: it needs the permission `operate`, and none of the caller's roles gives that (`ostro-server whoami` shows them)"
```

The server logs a warning that starts with `refused a call:`. A caller that is not known at all is refused earlier, as `UNAUTHENTICATED`: see [Ask callers for a token](/guides/tokens#when-something-is-refused) and [Connect your sign-in](/guides/sign-in#when-it-does-not-work).

| Message | Cause | What to do |
| --- | --- | --- |
| `… may not call …: it needs the permission …` | no role of the caller gives the permission | run `whoami`; have an administrator grant a role |
| `Attach is for workers, …` | the agent's token is not in `system:agents` in the file | add the group to its entry |
| `this server has not read the roles and grants yet, …` | it has not read them since it started, it knows of a change that it could not read, or it could not confirm them for 60 s. The command line asks the next server | read its log for `cannot read the roles and grants`, or for `the roles and grants read before could not be confirmed for 60 s and no longer count` |
| `the change was made, and this server has not read it yet` | the change is in the database, and the leader could not read the roles after it | look with `access` before you repeat anything; repeating the same command is harmless |
| `there are … already, which is as many as there can be` | there are 1,000 roles or 10,000 grants | delete roles or revoke grants that are not used |
| ``a subject is `group:NAME`, …`` | the subject has another form | write `group:NAME` or `user:PROOF:NAME` |
| `there is no role "…"` | the role was not made, or its name is misspelt | see `access` |
| `the role "…" is given by … grants, …` | a role that is granted cannot be deleted | revoke its grants first |
| `this role is built in and stays as it is` | a built-in role cannot be replaced or deleted | make a role with another name |
| `the leader runs an older build, which cannot say who may do what` | the leader was not upgraded yet | upgrade it |
| start: `OSTRO_ADMINS is set and names nothing` | the setting is empty | name a subject, or leave the variable out |

## How fast a change counts

At the leader a change counts as soon as the leader has read it: usually at once, and up to 10 seconds later when the database hangs. At the other servers it counts within about two seconds. A command that reaches a standby just after a grant can be refused once more. A server that could not confirm its copy of the roles for 60 s, plus up to about 7 s, drops it and refuses whatever needs a permission until it reads again, `OSTRO_ADMINS` apart. When the database is away for longer than a minute, every server reaches that state. Until then a server goes on with what it read before, and a revoke does not reach it.

A server that knows of a change and cannot read it refuses whatever needs a permission, as `UNAVAILABLE`, to everyone but the subjects of `OSTRO_ADMINS`, until it has read it. So does a server that has not read the roles since it started. The command line then goes on to the next server.

## What is not built

- There are no limits by flow. A role counts for all flows: whoever has `run` may run every one, and whoever has `read` sees all of them.
- A service of your own can decide in place of the roles: see [A service that decides](/guides/policy-service). It has no limits by flow either.
- The console has no page for roles and grants: make and give them with the command line. It [says what a person may not do](/guides/console#signing-in-and-rights).
- An agent's token is not tied to a name or a pool.

A server's token can speak for anybody, so it is worth an administrator's. Names are compared byte by byte: a letter that Unicode writes in two ways makes two names, so grant to the name that `whoami` shows. A subject with a comma cannot stand in `OSTRO_ADMINS`, which is separated by commas: grant it the role `admin` instead.

`docs/adr/0031-who-may-do-what.md` records this decision.
