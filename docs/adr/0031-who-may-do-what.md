# 0031. Who may do what

Status: accepted, 2026-12-31. Amends 0028 and 0029, where whoever is known may call anything.
Amended by 0032, with which a service can decide in place of the roles.
Amended by 0033, whose call `WhoAmI` needs no permission and no caller.
Amended by 0034, which records who made a change, of roles too.

With 0028 and 0029 each call has a known caller, and every known caller had the same rights. A token made for one
schedule could publish a flow, and a person who was to look at runs could declare an agent dead.

## Decision

**A server that asks who calls allows a call only if a role gives it.** Without `OSTRO_TOKENS` and `OSTRO_AUTH` nobody
is asked and nothing is checked, as before, and a local run (0022) is always so. There is no setting between the two. A
known caller without a role may ask who leads and what its own rights are, and nothing else. A switch that turned the
check off, or a mode that only warned, would be left on in some deployment, and nobody would see that from outside.

**There are six permissions:**

| Permission | What it is for | Calls of `Control` | Calls of `Console` |
| --- | --- | --- | --- |
| `read` | which flows, runs and agents there are, and how they stand | `GetAgents`, `GetRun` | `GetOverview`, `GetFlow`, `GetRun`, `ListEndedRuns`, `GetPastRun`, `GetRecentRuns` |
| `read-data` | what tasks wrote, their source and their logs | | `GetTaskData`, `GetSource`, `GetTaskLog` |
| `run` | start a run and cancel one | `Trigger`, `Cancel` | `Trigger`, `Cancel` |
| `operate` | pause a schedule, set a limit, declare an agent dead | `SetPaused`, `SetLimit`, `AgentGone` | `SetPaused` |
| `publish` | change which code runs | `PutFlow`, `Deactivate` | |
| `admin` | change who may do what, switch on a feature, remove old data, and read the whole state | `GetState`, `EnableFeature`, `PutRole`, `DeleteRole`, `Grant`, `Revoke`, `GetAccess`, `GetAudit` (0034), `Cleanup` (0035) | |

`Leader` and `GetMyAccess` need none. The lines are drawn where the harm differs. `read-data` is apart from `read`,
since a table or a log may hold what a list of runs does not. `publish` is apart from `run`: whoever publishes chooses
what runs on the workers. `operate` touches work that is not one's own. `admin` is what gives the others, and a feature
that is on cannot be switched off. Finer ones, one for each call, would be more to give and to get wrong.

`GetState` gives the whole state of a server, the values that tasks returned and the parameters of all runs among it,
and nothing can be left out of it for some callers. It is for tests and administrators, so it needs `admin`: with less
it would go around `read-data`. Two things that people write stay with `read`, since a run cannot be told from another
or understood without them: a run's parameters, on its page in the console, and the text of a task's failure, of which
at most 1,000 bytes are kept.

**One function says what a call needs,** by its path, for both services. A call that it does not know is refused, as
`UNIMPLEMENTED`: that is also what a client expects from a server without the call. A test goes through the services as
the protocol declares them and fails if one of their calls is not decided there.

**A role is a name for some permissions.** Four are built in and cannot be changed:

| Role | Permissions |
| --- | --- |
| `viewer` | `read` |
| `operator` | `read`, `read-data`, `run`, `operate` |
| `publisher` | `read`, `read-data`, `run`, `publish` |
| `admin` | all six |

An administrator can make others. The name of one is 1 to 63 lower-case ASCII letters, digits and `-`, and does not
begin with `system`. A role has at least one permission. It cannot be deleted while it is granted. Replacing it changes
the rights of everybody who has it, at once; the log then has the permissions before and after, and how many grants name
the role. Nothing inherits from anything: a caller may do what any of its roles gives.

**A role is granted to a subject,** which is `group:NAME` or `user:PROOF:NAME`, where `PROOF` is `token`, `oidc` or
`webhook`. For example `group:data-eng`, or `user:oidc:alice`. Subjects are compared as they are written, capitals
included.

- **A name needs its proof.** Nothing keeps a person at a provider from having the name of an automation in the file
  (0029), so `user:alice` would be two callers. It is refused.
- **A group needs none.** What a deployment lets say who is in a group, the file, a provider or a service, is trusted
  with that. Give a role to a group only if you trust each of those that you use to fill it.
- **A group of the system's cannot be a subject.** `system:servers` and `system:agents` say what a program is, and only
  the file gives them.

**`OSTRO_ADMINS` names administrators in the settings,** as subjects separated by commas, for example
`group:platform-admins,user:token:alice`. They have the role `admin` whatever the grants say. It is the way in for the
first administrator, who could otherwise be made only by another, and the way back after a mistake. A subject that is
none stops the start, and so does a setting with nothing in it. The log has their number, not their names. Their rights
depend on no row, so they have them also while a server cannot read the roles. Each server goes by its own setting, so
give all of them the same.

### Where roles are kept

**Roles and grants are rows of Postgres and not facts of the journal.** They decide nothing about a run. The core does
not need them, a replay of the journal would not come out otherwise for them, and `crates/core` is as it was. The tables
`access_role` and `access_grant` hold them, and `access_version` counts the changes. `0004_roles_and_grants.sql` adds
the three and changes nothing else, so a server of an older build can lead with them there.

**Only the leader changes them, in one transaction that first checks its epoch,** as every write of the core does. It
takes the row of the lease `for update`, so that a server that lost the lease writes nothing (invariant 3), and two
changes go one after the other: a role is not deleted beside a grant of it. A change that finds everything as it is to
be is harmless and does not count. A server that does not lead names the leader, as for `put-flow`, and the command line
goes there.

**There are at most 1,000 roles and 10,000 grants,** and one more is refused. Every server holds all of them and reads
them again after each change, and `access` shows them in one answer.

**What is in the table can be taken out of it.** `Revoke` does not ask whether the subject has a form that this build
knows, only that it is not empty, not longer than 4,096 bytes and without a zero character: after a roll-back there may
be grants that a newer build made.

**A change does not wait for its client.** The change, its line in the log and the leader's own read go on when the
client has gone away, so that going away alone keeps none out of the log. If the outcome of the commit is unknown, a
warning says who asked for what.

**Every server that asks keeps a copy.** It reads all at the start, then every 2 s the counter, and all again if that
moved. The leader reads right after its own change, before it answers. The copy is replaced as a whole, so a call sees
the roles before a change or after it.

- **A read that fails leaves the copy as it was, for up to 60 s,** if the server knows of no change since. The log says
  so once until one works again. Roles would otherwise stop everybody at a hiccup of the database.
- **A copy that no look could confirm for more than 60 s no longer counts.** Each look that works confirms it, also one
  that finds the counter where it was. The first that fails after the 60 s drops the copy, and the log says so: a server
  that is cut off from the database would else obey a right without end that was taken away. The time is enough for a
  restart or a fail-over of the database. The next look that works brings the copy back.
- **A copy from before a known change is not used.** If the leader made a change and cannot read the roles after it, or
  a server sees that the counter moved and cannot read the rest, it drops its copy: else somebody could go on with a
  right that was taken away, and give it back to themselves. The administrator who made the change is then told, as
  `UNAVAILABLE`, that it was made and that this server has not read it yet.
- **A server without a copy allows only what needs no permission, and what `OSTRO_ADMINS` allows.** Everybody else gets
  `UNAVAILABLE` and the reason, with `ostro-roles-unread` in the metadata, and the command line then asks the next
  server. The server goes on trying and does not stop: agents can attach to it and clients find the leader through it.

### Where it is checked

**In the layer that finds the caller,** right after that, before the body is read and in front of every handler. On the
console's port the rules about `Host` and `Origin` still come first.

**A change that a standby's console passes on is checked twice,** at the standby and at the leader, each time by the
person's name, groups and proof. The leader's answer is the one that counts. A proof that the leader does not know by
its word, or that comes with more about it, gives rights by the groups alone.

**In its own name a server may make one call.** A standby's console asks the leader for its agents, in the server's name
(0028). `GetAgents` is therefore open to a token of the file in `system:servers` too. Everything else that servers ask
each other is in a person's name. That does not make such a token a small one: by `x-ostro-for` its holder can speak for
anybody, an administrator too, so it is worth an administrator's.

**A worker attaches with a token of the file in `system:agents`.** No role gives that, `admin` neither: an agent is
handed the work and its data, and says how it ended. A group of that name from a provider or a service is left out, as
0029 says, and one on behalf of somebody does not count.

**A refusal says who, what and how to look:** the caller's name and proof, the call, the permission that it needs, and
the command `whoami`, which shows the caller's own groups, roles and permissions. It does not list the groups. The log
has a warning for each, with the name, the proof, the call and the permission. A change of roles or grants is a line
with who made it and what it was.

### Commands

```sh
ostro-server put-role nightly read run
ostro-server grant group:data-eng nightly
ostro-server access          # all roles, all grants, how many OSTRO_ADMINS names, how many changes there were
ostro-server whoami
ostro-server revoke group:data-eng nightly
ostro-server delete-role nightly
```

A server that asks nobody takes these too, as it takes everything, so roles can be made ready before `OSTRO_TOKENS` or
`OSTRO_AUTH` is set. By the same rule anybody who reached it before could have made some: look at `access` first.

## What this costs

- **A server with tokens needs `OSTRO_ADMINS` with this build,** or it lets nobody do anything until somebody writes
  one. Its agents need `system:agents` in the file, which nothing asked for before. Set both before servers are
  replaced: the build before ignores them.
- **While builds are mixed the older one decides if it leads.** A leader of the build before lets every known caller do
  everything, and so does the whole cluster after a roll-back. Roles count once every server has this build.
- **A revoke is late at a standby,** by up to the 2 s between two looks and the time of a read. If the standby cannot
  read even the counter, it is late by up to 60 s and one more look, which takes 7 s at most with the wait before it. In
  that time it still shows what the caller could read. Changes are checked again by the leader. One that has just taken
  over goes by what it read as a standby, until its next look.
- **At the leader the old rights count until its read after the change ends,** which is at once as a rule, and up to 10
  s if the database hangs: 5 s for a look that was under way and 5 s for its own.
- **A grant is late at a standby too.** A console or a command that asks one just after it may be refused once more.
- **A server that has no copy of the roles is of no use to people** until it can read them, those of `OSTRO_ADMINS`
  apart. They have to ask another. A database that is away for longer than a minute brings every server there.
- **An open stream outlives its right,** as it does its token (0028): an agent whose group is withdrawn stays connected
  until its connection breaks.
- **There are no limits by flow.** Whoever has `run` may run every flow, and whoever may read sees all of them in each
  list.
- **Whoever may publish can reach much of the rest.** Published code runs on the workers and can read what they can.
- **An administrator can take the last grant of `admin` away,** also their own. `OSTRO_ADMINS` and a restart are the way
  back.
- **Names are compared byte by byte.** Unicode can write one letter in two ways, `ë` as one character or as `e` and a
  mark, and two such names are two people. Grant to the name that `whoami` shows.
- **A subject with a comma cannot stand in `OSTRO_ADMINS`,** which is separated by them, for example a name from LDAP.
  It stops the start. Grant the role `admin` to it instead.
- **A change can be made and not logged when the server stops.** If its commit is under way when the server is told to
  stop, or dies, the change is made, and the line may not be written. The record of 0034 has it all the same: its row is
  written in the change's own transaction.
- **Every refusal is a warning in the log,** as in 0028, so a page that is refused and asks again fills it at its own
  pace.

## Not done

- Roles for some flows only, and lists that leave out the others.
- A service of the deployment's own that decides about each call, as one can say whose a token is (0029). 0032 adds it.
- A record of who did what, beyond the lines in the log. 0034 adds it.
- Pages of the console for roles, and hiding there what a person may not do.
- Tying an agent's name and pool to its token.

## Checked by

The unit tests of `crates/server/src/access.rs`: what each declared call needs, subjects, names of roles, the union over
a caller's name and groups, what holds without a copy, a copy that is not confirmed for a minute, and the words of a
refusal. `crates/store/tests/access.rs`: each change, a repeated one, the counter, a role that is replaced or deleted
beside a grant of it, how many there can be, and
`inv3_a_change_of_roles_with_an_old_epoch_writes_nothing`. `crates/server/tests/access.rs` asks real servers: every call
without a role and with each single permission, the whole state, administrators of the settings, a worker with and
without its group, a grant and a revoke that reach a standby, a standby with an old copy, a change whose client goes
away or whose outcome is unknown, a database without the roles or with a change that cannot be read, the commands, and a
change of the leader.
