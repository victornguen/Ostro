---
title: Who did what
description: The record of changes that the servers keep, what a row of it holds, how to read it and what it costs.
---

# Who did what

The servers keep a record of who changed what. It is a table in the journal's Postgres, with a row for each change that a caller made. The leader writes the row in the same transaction as the change. A committed change has its row, and a change that is not committed has none. Two calls are exceptions: [`AgentGone` and `Cleanup`](#what-is-not-recorded). No call changes a row. The leader removes rows only by whole days, once they are older than [the age set for the record](/guides/retention); by default it removes none. Read the record with `ostro-server audit`. There is no page of the console for it yet.

## What is recorded

The record covers thirteen calls. Each has the same name from the command line and from the console:

| Call | Command | Target of the row | Details of the row |
| --- | --- | --- | --- |
| `PutFlow` | `put-flow` | the flow | `version` |
| `Deactivate` | `deactivate` | the flow | none |
| `SetPaused` | `pause`, `resume` | the flow | `paused`: `true` or `false` |
| `SetLimit` | `set-limit` | the limit | `capacity` |
| `Trigger` | `trigger` | `run:ID` | `flow`, `key`, `run`. Never the run's parameters |
| `Cancel` | `cancel` | `run:ID` | none |
| `AgentGone` | `agent-gone` | the agent | none |
| `EnableFeature` | `enable-feature` | the feature | none |
| `PutRole` | `put-role` | the role | `before` and `after`: its permissions, with `null` before for a new role; `grants`: how many grants it has |
| `DeleteRole` | `delete-role` | the role | `before`: its permissions |
| `Grant` | `grant` | the subject | `role` |
| `Revoke` | `revoke` | the subject | `role` |
| `Cleanup` | `cleanup` | `data` | `journal_days`, `history_days`, `audit_days`: the ages it goes by, `null` for a kind that is left alone |

## What is not recorded

- A call that changed nothing. Either it was refused, or it asked for what was already so: a limit with this capacity, a flow published again as it is, a pause of a paused schedule, a grant that is there, a trigger with a key that has its run, a cancel of a run that is being cancelled.
- What the system does by itself: runs that a schedule creates, retries, a worker that is lost because its lease ran out, agents that connect, data that the leader removes because it is old.
- Signing in, reads, and a dry run of `cleanup`.
- Refusals. A call refused for want of a permission leaves only a line in the server's log, which starts with `refused a call:`.

`AgentGone` and `Cleanup` are the two exceptions. `AgentGone` always has a row, also when the agent held nothing or the servers do not know it. The journal does not say which agents are connected, and with this call a person states that a worker is dead. The row does not say how many attempts the agent held.

`Cleanup` removes in many transactions. The leader therefore writes its row first, in a transaction of its own, and removes nothing before that transaction commits. The row says who asked and with what ages. The call behind a row may have removed less, or nothing at all: the answer and the log say what went. `Cleanup` [cannot remove the record itself sooner than is set](/guides/retention#the-record-goes-no-sooner-than-is-set).

When the connection breaks or the leader steps down, a change can be made without its caller hearing of it. The record still has the change.

## What a row holds

| Part | What it says |
| --- | --- |
| number | a later change has a higher one |
| time | UTC, in milliseconds |
| actor | the caller's name |
| proof | how the name was proven: `token`, `oidc` or `webhook`. A name is unique only together with it |
| groups | the caller's groups, as they were at the call |
| through | the name of the server that passed the call on for the caller; empty if the caller asked the leader itself |
| call | the name of the call, as in the table above |
| target | what it was done to |
| details | a small JSON object. It differs by call, and newer builds may add to it |
| epoch | the epoch of the leader that made the change |

A change of roles and a `Cleanup` take their time from the database's clock, and every other change from the leader's. Number and time can therefore disagree a little. The number gives the order in which the changes were committed.

A row never holds a run's parameters or a token.

At a server that asks nobody who calls, the actor, the proof and the groups are empty. The server still records what was done, and when.

How far to trust a name depends on how it was proven. The token of a server [can speak for anybody](/guides/tokens#a-change-made-at-a-standby): the row then has the name that the server gave, and the server's own name as the part "through".

## Read the record

```sh
ostro-server audit [--actor NAME] [--action CALL] [--target TEXT] [--since TIME] [--limit N] [--before PLACE]
```

The newest rows come first. A line has the number, the time, the actor, the proof, the server that passed the call on, the call, the target and the details, with a tab between them. It does not show the groups and the epoch: they are in the table, and in the answer of the `GetAudit` call. This prints four rows and says that there are older ones:

```sh
ostro-server audit --limit 4
```

```text
31	2027-01-31T09:12:04.517Z	alice	oidc		Cancel	run:4294967297	{}
30	2027-01-31T09:10:31.082Z	ci-publisher	token		Trigger	run:4294967297	{"flow":"daily","key":"by-hand","run":4294967297}
29	2027-01-31T09:05:12.340Z	alice	oidc	server-1	SetPaused	daily	{"paused":false}
28	2027-01-31T08:58:47.005Z	alice	oidc		Grant	group:data-eng	{"role":"operator"}
more	--before 1801385927005-28
```

A line `more` at the end says that there are older rows. For the next page, give the same filters again and the option from that line. Treat its value as opaque:

```sh
ostro-server audit --limit 4 --before 1801385927005-28
```

| Option | Which rows |
| --- | --- |
| `--actor NAME` | of this name, whatever the proof. `--actor ""` gives the rows without a name |
| `--action CALL` | of this call, as `Trigger` |
| `--target TEXT` | of this target: a flow, `run:ID`, a limit, an agent, a feature, a role, a subject or `data` |
| `--since TIME` | from this time on, as `2027-01-31T09:00:00Z`; an offset such as `+03:00` may stand for the `Z` |
| `--limit N` | at most this many: 1 to 1,000, and 100 without the option |
| `--before PLACE` | the page that follows |

Each filter takes the whole text, not a part of it, and with several a row must satisfy all. A page whose rows are very large has fewer rows than you asked for, and ends in `more`.

```sh
ostro-server audit --target run:4294967297
ostro-server audit --actor alice --since 2027-01-31T00:00:00Z
ostro-server audit --action Grant --target group:data-eng
```

The target of a `Trigger` row is the run, not the flow. To see who started runs of a flow, use `--action Trigger` and look for `flow` in the details.

The command writes out a character that a reader does not see, such as a line end in a name or one of the separators U+2028 and U+2029, as `\u{a}` or `\u{2028}`. A name therefore cannot make a line or a column of its own.

The server gives a read 5 seconds. It gives up a question that takes longer, with `DEADLINE_EXCEEDED` and `the answer took too long: narrow the question, with another filter or a later time to begin at`. Give a later `--since`, so that the database reads fewer days, or ask for fewer rows with a smaller `--limit`. A filter can help too, but with one that matches few rows the database still looks into every day back to `--since`.

## Who may read it

Reading the record needs the permission [`admin`](/guides/roles#permissions). Any server answers, a standby too. With [a service that decides](/guides/policy-service), the server asks it about the call `GetAudit` of `Control` with the permission `admin`.

A server that asks nobody who calls gives the record to anyone who reaches it.

## While servers are upgraded

The table needs no step of yours: a server of this build makes it when it starts.

::: warning The record has gaps while old and new servers run together
A leader of an older build writes no rows, also for a change that a newer server's console passes on to it. The same holds after a roll-back. Nothing in the record says where the gaps are.
:::

A server of an older build does not answer `audit`. The command line asks the next server in `OSTRO_SERVERS`. When none can answer, it says `the leader runs an older build, which cannot say who did what`.

## When a change cannot be recorded

The server does not make a change that it cannot record. If a row cannot hold a caller's name and groups, the server refuses each of these calls with `FAILED_PRECONDITION`, and nothing changes. The message does not repeat the name. Names and groups from a provider or a webhook are short and plain already, so look at [the file of tokens](/guides/tokens), or at the server that passed the call on.

| Message | What to do |
| --- | --- |
| `nothing was changed: the name and the groups of this caller have … bytes, and the record of who did what holds 253952` | shorten the name or the list of groups of this caller |
| `nothing was changed: the name of this caller, of one of its groups or of the server that passed the call on has a zero character, which the record of who did what cannot hold` | remove the zero character from the entry in the file |

## What it costs

Each change writes one more row, with its entry in four indexes: about 410 bytes in all for a caller with a short name and one group, `alice` of `data-eng`. Every row has all the groups of its caller, so many groups make it larger.

The cost of writing was measured with 20,000 `Trigger` calls with distinct keys, a token of the file and no agent. The builds with and without the record ran in turn, the one without always first. After the runs one line of the code changed, so that a row reads the clock once less. The row stayed as large. Server, client and Postgres 17.12 shared one machine, an Apple M4 Pro with 14 cores and 24 GiB. The machine was busy, with a load average of 12 to 14. Medians of three runs:

| Calls at once | Without the record | With the record |
| --- | --- | --- |
| 64 | 4,034 calls a second, median answer 15.1 ms | 3,899 calls a second, median answer 15.8 ms |
| 1,024 | 7,234 calls a second, median answer 142.5 ms | 7,050 calls a second, median answer 142.8 ms |

That is about 3 % fewer calls. The runs of one build differ from each other by more than that, so these figures show that the cost is small and do not fix its size. Other calls, a longer run, writing to a large table and Postgres on a machine of its own were not measured. The method and the raw output are in `docs/evidence/audit-cost.md`.

Unless `OSTRO_KEEP_AUDIT_DAYS` is [set](/guides/retention), the servers keep rows for ever, with the names of people in them and what those people did. Whoever can write to the database can change or remove rows, and nothing would show it.

The table is cut into one part for each day. A list without a filter reads the newest days first and stops when the page is full. With a filter that matches few rows, the database looks into every day, back to the first one or to `--since`. On a table of 600,000 rows over 60 days, the newest page without a filter looked into 5 days and read 16 blocks, and a list for a name with 12 rows looked into all 60 days and read 124 blocks, or 132 when asked through a cursor, as the server asks. Times of these plans were not measured. Give `--since` when you can.

A page also takes a lock on every day that is kept, and on each of its indexes, before it reads any of them: five locks for a day. With 60 days a page took 305 locks, and with 365 days 1,830. At 365 days the plan of a page took 117 ms the first time in a session and 10 to 14 ms after. `--since` spares none of these locks: asking for the last day alone took as many. These tables had 100 rows a day, and the load average was 7 to 8. All sessions of the database share its room for locks, 6,400 with Postgres's default settings. By calculation, not by a test run, about four pages at once would fill it after a year, and one page after three and a half years. Postgres then refuses whoever needs one more, which may be the leader. Neither many pages at once nor a database out of room for locks was tried. Setting an [age for the record](/guides/retention) bounds the days, and with them the locks.

A new leader needs only today's part of the table. Right after it takes over, it makes the parts for the 7 days ahead beside its other work, then again every hour, and after a minute if it could not make them. Making the part for a new day needs the whole table for a moment. A reader from outside that keeps a transaction open, such as a dump or a report, therefore delays the days ahead but does not stop a server from leading. The leader's writes to the table wait behind each try, so a change can take 200 ms longer once a minute while the reader stays. One case still stops changes: today's part is missing, no earlier try could make it, and somebody still reads. The leader's writes then fail until its lease runs out, and no server takes the lead until the reader is done.

## What is not built

- There is no page of the console for the record, and the page of a run does not say who started or cancelled it.
- The servers do not send the record to another system, and do not sign rows.
- The record does not hold sign-ins, reads or refusals.

The decision record is `docs/adr/0034-who-did-what.md`.
