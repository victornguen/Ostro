# 0032. A service that decides

Status: accepted, 2027-01-01. Amends 0031, where only the roles in Postgres say who may do what.

With 0031 a call is allowed if a role gives it. Some deployments keep such rules elsewhere already: in a policy engine,
in a directory, or in a service of their own. They would have to copy them into roles, and keep the copy right.

## Decision

**`OSTRO_AUTHZ` chooses what decides:** `roles`, the default, which is all of 0031 as it was, or `webhook`, a service of
the deployment's own that is asked about each call. Any other word, an empty one too, stops the start.

| Setting | What it says |
| --- | --- |
| `OSTRO_AUTHZ` | `roles` or `webhook`. |
| `OSTRO_AUTHZ_WEBHOOK` | Required with `webhook`. The URL that is asked, for example `https://policy.example.com/may`. |
| `OSTRO_AUTHZ_WEBHOOK_TOKEN_FILE` | A file of the token that a server presents there. |
| `OSTRO_AUTHZ_WEBHOOK_INSECURE_HTTP` | `yes` allows `http://`: whoever is on the way can then allow every call. |

`OSTRO_CA_FILE` counts here as it does for a way to sign in (0029).

- **`webhook` needs callers that are known.** On a server without `OSTRO_TOKENS` and `OSTRO_AUTH` it stops the start:
  there is nobody to ask about.
- Settings of the service while the roles decide do nothing, and a server that starts with some says which.
- Each server goes by its own setting, so give all of them the same.

**It is a service and not code that a server loads.** A server holds the lease, the journal's database and every
caller's token. Code that somebody else wrote could take each of these, or stop the server, and it would have to be
built for the server's own version. A service is written in any language, is replaced without touching the servers, and
can do no more harm than answer wrongly. That is why a way to sign in is one too (0029). The two are asked by the same
code: the settings, the limit of open questions, the time an answer may take and the memory are in
`crates/server/src/outside.rs`.

### The question and the answer

The server sends a `POST` with this body, and with `authorization: Bearer` and its own token if a file of one is set:

```json
{"caller": {"name": "alice", "proven": "oidc", "groups": ["data-eng"]},
 "service": "Control", "call": "Trigger", "permission": "run"}
```

- `proven` is how the caller itself was proven: `token`, `oidc` or `webhook`. A name is unique only together with it
  (0029), so a rule for a name must look at both.
- `groups` are the caller's as the server knows them. A token of the file can have `system:servers` or `system:agents`
  among them, which nothing outside can give.
- If a server passed the call on for the caller, `caller` also has `"passed_on_by"` with the name of that server.
- `service` and `call` are the names in the protocol, `Control` or `Console` and one of its calls. `permission` is what
  0031 says that the call needs, so a service can go by six words and need not know the calls.
- The caller's token is not sent, nor anything of what the call is about: the question is asked before the body is read.

The service answers with the status 200 and one of these:

```json
{"allowed": true, "expires_s": 30}
```

```json
{"allowed": false, "reason": "only the owners of a flow may cancel its runs", "expires_s": 30}
```

- **`allowed` must be `true` or `false`.** Everything else is no answer: another status, a redirect too, no JSON object,
  no `allowed` or one that is a string, an `expires_s` that is not a whole number from 0, more than 1 MiB, or nothing
  within 3 seconds, the connection included. Other fields are ignored.
- **No answer refuses the call,** as `UNAVAILABLE` with "the service that decides who may do what did not answer", and
  is not remembered. If calls were let through while the service is down, whoever can bring it down could do everything.
  The log has the reason once, until an answer comes again. A call that found no place to ask is told and logged as
  that, see below.
- **`reason` is shown to the caller,** in the text of the refusal, and is in the log. It is left out if it is longer
  than 200 bytes, begins or ends with white space, or has a character that a reader does not see, by the rule for names
  of 0029.
- **A refusal is `PERMISSION_DENIED`,** and has the caller's name and proof, the call, the permission, that the service
  said no, and the reason. The log has a warning for each, as in 0031, without the groups.

### What is remembered

**Without `expires_s` nothing is, and each call asks.** With it a server goes by the answer for that long without asking
again: a yes for 300 seconds at most and a no for 30. A no is remembered with its `reason`.

- **The time runs from when the question was sent,** as the service may have decided at any moment since. An answer that
  took longer than its own `expires_s` is good for the call that asked and is not remembered.
- **An answer counts for one caller and one call.** The caller is the name, the proof, the groups in their order and the
  server that passed the call on. Whoever has another group since is asked about anew.
- The answer that came last counts. One without `expires_s` takes away what was remembered.
- Each server remembers for itself, at most 10,000 answers. The one that came first goes for a new one.
- **At most 64 questions of a server are open at once, and at most 8 of them about one caller,** which here is a name
  with the word for its proof, whatever its groups. So a caller uses up its own places and nobody else's: anybody with a
  token can make calls that need a question, also with no right at all. A call waits for its turn within the same 3
  seconds, first for one of its caller's places and then for one of the 64, and when it comes takes the answer that
  another call has got meanwhile.
- **A call that got no place, or got it too late for an answer,** is refused as `UNAVAILABLE` with "there was no place
  in time to ask the service that decides who may do what". That says nothing of the service, so the log does not call
  it silent: it has a line of its own with how many questions are open and, if they are one caller's, whose. The line
  comes once, until a call finds a place without waiting.

### What is never asked

- **What needs no permission:** `Leader` and `GetMyAccess`.
- **`Attach`,** which is for a token of the file in `system:agents` and nothing else. Work goes on without the service.
- **`GetAgents` from a server** with its token of the file in `system:servers`.
- **A call that the server does not have,** which is `UNIMPLEMENTED`.
- **Whoever `OSTRO_ADMINS` names.** They may do everything, and no question is asked. They are the way in when the
  service is down, or says no to everybody by mistake. A deployment in which the service alone is to decide leaves the
  setting out. Its way back is then a restart with other settings.

**A call that a standby's console passes on is asked about twice:** at the standby as a call of `Console`, and at the
leader as the call of `Control` of the same name, where `passed_on_by` names the standby. A no at the standby ends the
call there, and the leader has the last word on what the standby lets through, as with roles: the change is made only
if both say yes. At the leader's own console it is one question, as `Console`. So a rule that looks at `service` has to
allow both, or it lets a person start a run at one console and not at another. `permission` is the same in each.

### What `whoami` and `access` show

`GetMyAccess` finds the permissions by six questions, one for each, in which `service` and `call` are `""`. That means:
has this caller this permission at all? It is asked to show it and never to let a call through, and an answer to it
counts for no call. They are asked one after the other, so a slow service can keep `whoami` waiting for up to 18 s. If
one gets no answer, the rest are not asked and `GetMyAccess` is `UNAVAILABLE`. There are no roles in it. For somebody of
`OSTRO_ADMINS` it has the role `admin` and all six, without a question.

Both answers have a field `decided_by`, `roles` or `webhook`, and the commands print it as `decided by`.

### The roles in Postgres

They stay, and `put-role`, `grant` and the others still change them, for the day that the setting goes back. A server
with `webhook` keeps no copy of them and does not read them, and its log says at the start that they are not asked and
at which host the service is, not its whole address: that may hold a secret.

## What this costs

- **Without `expires_s` each call asks,** over a connection of its own, and waits for the answer. A page of the console
  makes several calls each time it looks. An `expires_s` of some seconds takes most of that away.
- **The service is in the path of every call,** and its outage stops people: they can start, cancel and see nothing
  until it is back, but for what is still remembered. It does not stop work that runs: schedules, workers and the
  servers among themselves do not ask it.
- **A right that is taken away is late by what is remembered,** 300 seconds at most and `expires_s` as a rule. There is
  no way to make a server forget sooner but a restart. A right that is given is late by 30 seconds at most.
- **The two checks of a call that is passed on may differ for that long,** as each server remembers its own answer. A
  standby can let one pass that the leader refuses. The other way round it is refused at the standby, although the
  leader would take it.
- **The roles in Postgres can drift.** Nothing compares them with the service. Look at `access` before the setting goes
  back.
- **While servers have different settings each goes by its own,** and for a change the leader's counts. A server of an
  older build does not know the setting and goes by the roles.
- **`whoami` shows what the service says of a permission,** which may be more or less than it says of a call.
- **A slow service takes the 64 places,** and calls that find none within 3 seconds are refused.
- **The log can miss that the service fell silent.** If it stops answering, without an error, while every call has to
  wait for a place, the log says only that there are no places.
- **Eight callers together can still take the 64 places** if the service gives no `expires_s`, and then others are
  refused. So give one with a no as well: the few questions that a caller can be the subject of are then remembered, and
  its next calls ask nothing.
- **A caller with many calls at once waits for itself.** An automation that makes more than 8 at a time gets them
  answered 8 by 8 if the answers are not remembered, and those whose turn does not come within the 3 s are refused.
- **The service learns who calls what and when.** It can allow anybody anything. Trust it as you trust `OSTRO_ADMINS`.
- **A proof of a newer server is told whole.** If a server passes a caller on with more than a word for the proof,
  `proven` is the text of that JSON and not the word alone: it could be the same name at another provider.

## Not done

- Limits by flow. The question names no flow, since it is asked before the body is read.
- The caller's roles in the question.
- A program that is given the question on standard input, in place of an address.
- Asking the next server when one gets no answer: the command line ends with that refusal.

## Checked by

The unit tests of `crates/server/src/decider.rs`: the question for a plain caller and for one passed on, yes and no,
which reasons are shown, each kind of no answer, what is remembered, for whom and for how long, the open questions of
all and of one caller, the time they have, what is never asked, the six questions of `whoami`, and the settings. Those
of `crates/server/src/outside.rs`: the memory, and that want of a place is not the service's silence.
`crates/server/tests/access.rs` asks real servers with a service that the test starts: every declared call at the leader
and at a standby with a yes and a no, a call passed on by a standby's console, the service gone and back, an answer that
changes, the commands, and the settings that stop a start or are warned of.
