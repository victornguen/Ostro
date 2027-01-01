---
title: A service that decides
description: Let a service of your own say who may do what, call by call, in place of the roles.
---

# A service that decides

A server that asks who calls allows a call only if something says so. By default that is [the roles](/guides/roles). With `OSTRO_AUTHZ=webhook` it is a service of yours, which the server asks over HTTP. No code is loaded into the server.

::: warning
The service can allow anybody anything, and it learns who calls what and when. Trust it as you trust the setting `OSTRO_ADMINS`. %product% is an early prototype, not usable yet.
:::

## Roles or a service

Keep the roles if they can say what you need. They are read from the database, and a call waits for nobody.

Choose a service when your rules are kept elsewhere already, in a policy engine, a directory or a program of yours, and you do not want to copy them into roles and keep the copy right.

With a service the roles and grants in the database are not asked and not read. They stay, and `put-role`, `grant` and the others still change them, for the day the setting goes back. These commands need `admin`, by the service's word.

## Turn it on

The servers must know who calls, by [a file of tokens](/guides/tokens) or [a sign-in](/guides/sign-in). Then set on every server:

```sh
export OSTRO_AUTHZ=webhook
export OSTRO_AUTHZ_WEBHOOK=https://policy.example.com/may
export OSTRO_AUTHZ_WEBHOOK_TOKEN_FILE=policy-token
export OSTRO_ADMINS=user:token:alice
```

Each server goes by its own settings, so give all of them the same. [`OSTRO_CA_FILE`](/reference/settings#ostro-ca-file) counts here as it does for a sign-in. The four settings are in [Settings](/reference/settings#ostro-authz).

## The question

The server sends a `POST` with this body. With a token file set, it also sends `authorization: Bearer` with that token.

```json
{"caller": {"name": "alice", "proven": "oidc", "groups": ["data-eng"]},
 "service": "Control", "call": "Trigger", "permission": "run"}
```

| Field | What it says |
| --- | --- |
| `caller.name` | the caller's name |
| `caller.proven` | how the caller was proven: `token`, `oidc` or `webhook`. A name is unique only together with it, so a rule for a name must look at both |
| `caller.groups` | the caller's groups as the server knows them. A token of the file can have `system:servers` or `system:agents` among them |
| `caller.passed_on_by` | there only when a server passed the call on for the caller: the name of that server |
| `service` and `call` | the names in the protocol: `Control` or `Console`, and one of its calls |
| `permission` | the one of the [six permissions](/guides/roles#permissions) that the call needs. A service can go by these words and need not know the calls |

The caller's token is not sent, and nothing of what the call is about: the question is asked before the body of the call is read.

For [`whoami`](#what-whoami-and-access-show) the server asks six questions, one for each permission, in which `service` and `call` are empty:

```json
{"caller": {"name": "alice", "proven": "oidc", "groups": ["data-eng"]},
 "service": "", "call": "", "permission": "run"}
```

They mean: has this caller this permission at all? The answer is only shown. It never lets a call through.

## The answer

The service answers with status 200 and a JSON object:

```json
{"allowed": true, "expires_s": 30}
```

```json
{"allowed": false, "reason": "only the owners of a flow may cancel its runs", "expires_s": 30}
```

| Field | What it says |
| --- | --- |
| `allowed` | required: `true` or `false` |
| `reason` | optional, read only with `false`. The caller sees it and the log has it, so put no secret in it. It is left out if it is longer than 200 bytes, begins or ends with white space, or has a control, invisible or text-direction character |
| `expires_s` | optional: a whole number of seconds from 0, for which the server may go by the answer without asking again |

Other fields are ignored. Everything else is no answer: another status, a redirect too, a body that is not a JSON object, no `allowed` or one that is not `true` or `false`, another kind of `expires_s`, more than 1 MiB, or nothing within 3 seconds, the connection included.

No answer refuses the call, as `UNAVAILABLE`. If calls went through while the service is down, whoever can bring it down could do everything.

## What is remembered

- Without `expires_s` nothing is remembered, and each call asks.
- With it, a yes counts for 300 seconds at most and a no for 30, counted from when the question was sent. An answer that takes longer than its own `expires_s` serves the call that asked and is not remembered. Give a no an `expires_s` too.
- An answer counts for one question: this caller, with these groups in this order and this `passed_on_by`, and this call. A caller whose groups have changed is asked about anew.
- No answer is never remembered.
- Each server remembers for itself, 10,000 answers at most. The oldest goes first.
- A server has at most 64 questions open at once, and at most 8 of them about one caller: here a name with the way it was proven, whatever its groups. A call waits for its turn within the same 3 seconds, first for one of its caller's places and then for one of the 64, and takes the answer that another call has got meanwhile.
- A call that got no place, or got it too late for an answer, is refused as `UNAVAILABLE` with `there was no place in time to ask the service that decides who may do what`.

## When nothing is asked

- `leader` and `whoami`, which need no permission. `whoami` asks its six questions only to show. The console's [`WhoAmI` call](/guides/browser-sign-in#the-whoami-call) is the same: it needs no permission, and asks them to show a caller who is known.
- An agent that attaches. It takes a token of the file in `system:agents` and nothing else.
- A server that asks the leader for its agents, with its token of the file in `system:servers`.
- Whoever `OSTRO_ADMINS` names. They may do everything.

So work goes on without the service: schedules, workers and the servers among themselves do not ask it. `OSTRO_ADMINS` is the way in when the service is down, or says no to everybody by mistake. If you want the service alone to decide, leave the setting out. The way back is then a restart with other settings.

## A call through a standby's console

A change that a standby's console passes on is asked about twice: at the standby as a call of `Console`, and at the leader as the call of `Control` of the same name, with `passed_on_by`:

```json
{"caller": {"name": "alice", "proven": "token", "groups": ["data-eng"], "passed_on_by": "server-1"},
 "service": "Control", "call": "Trigger", "permission": "run"}
```

The leader's answer is the one that counts. A rule that looks at `service` must allow both, or a person can start a run at one console and not at another. `permission` is the same in each.

## What whoami and access show

With `OSTRO_AUTHZ=webhook`, `whoami` has no roles: the line `permissions` is what the service answers to the six questions. The questions are asked one after another, so a slow service can keep `whoami` waiting for up to 18 seconds. If one gets no answer, `whoami` fails. For a subject of `OSTRO_ADMINS` it shows the role `admin` and all six, without a question. The console's `WhoAmI` call asks, waits and fails in the same way. The console waits up to 20 seconds for it. It asks what you may do only to show it: a service that decides call by call can still refuse a page's read, and the console then [shows the refusal](/guides/console#signing-in-and-rights) with the service's words.

`whoami` and `access` end with the line `decided by`, which says `webhook` or `roles`.

## An example service

This is an example of the contract, not a product. It lets `platform-admins` do everything and `data-eng` read and run. It needs Python and nothing else.

```python
import hmac
import json
import pathlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

TOKEN = pathlib.Path("policy-token").read_text().strip()


def may(question):
    groups = question["caller"]["groups"]
    if "platform-admins" in groups:
        return {"allowed": True, "expires_s": 30}
    if "data-eng" in groups and question["permission"] in ("read", "read-data", "run"):
        return {"allowed": True, "expires_s": 30}
    return {"allowed": False, "reason": "ask the platform team", "expires_s": 30}


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        sent = self.headers.get("authorization", "")
        if not hmac.compare_digest(sent.encode(), f"Bearer {TOKEN}".encode()):
            self.send_error(401)
            return
        question = json.loads(self.rfile.read(int(self.headers["content-length"])))
        answer = json.dumps(may(question)).encode()
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(answer)))
        self.end_headers()
        self.wfile.write(answer)


ThreadingHTTPServer(("127.0.0.1", 8181), Handler).serve_forever()
```

The file `policy-token` holds the token that the servers present, so that nobody else can ask the service. The example speaks plain HTTP. To try it on one machine, make the file, start the service, and give the server these settings:

```sh
export OSTRO_AUTHZ=webhook
export OSTRO_AUTHZ_WEBHOOK=http://127.0.0.1:8181/may
export OSTRO_AUTHZ_WEBHOOK_TOKEN_FILE=policy-token
export OSTRO_AUTHZ_WEBHOOK_INSECURE_HTTP=yes
```

Anywhere else, put the service behind a proxy with TLS and give the servers its `https://` address.

## When something is refused

A refusal names the caller, how it was proven, the call and the permission, says that the service said no, and ends with the reason if there is one to show:

```text
Error: code: 'The caller does not have permission to execute the specified operation', message: "\"alice\", proven by token, may not call PutFlow: it needs the permission `publish`, and the service that decides who may do what said no: ask the platform team"
```

The server logs a warning that starts with `refused a call:`.

| Message | Cause | What to do |
| --- | --- | --- |
| `… and the service that decides who may do what said no` | the service answered `false` | look at the rule in the service |
| `the service that decides who may do what did not answer` | the service is down, is slow or answers in another form. The command line does not go on to the next server | read the server's log |
| `there was no place in time to ask the service that decides who may do what` | 64 questions are open at the server, or 8 about this caller | give `expires_s` with every answer, a no too, and make the service faster. The log says `no place within 3 s that left time for an answer`, how many questions are open and, if they are one caller's, whose |
| log: `OSTRO_AUTHZ_WEBHOOK: …; what it is to decide is refused until it answers` | the reason of the failure, said once until an answer comes again | correct what it names |
| log: `set and not used, as OSTRO_AUTHZ is roles: …` | settings of the service without `OSTRO_AUTHZ=webhook` | set it, or remove them |
| start: `OSTRO_AUTHZ is one of roles or webhook` | the value is misspelt or empty | correct it, or leave the variable out |
| start: `OSTRO_AUTHZ=webhook needs OSTRO_TOKENS or OSTRO_AUTH: …` | the servers do not know who calls | set one of them |
| start: `OSTRO_AUTHZ=webhook needs OSTRO_AUTHZ_WEBHOOK` | the address is missing | set it |
| start: `OSTRO_AUTHZ_WEBHOOK is not encrypted, …` | the address begins with `http://` | use `https://` |
| start: `OSTRO_AUTHZ_WEBHOOK_TOKEN_FILE: a token is one word of printable ASCII` | the file does not hold one token | correct the file |

## What it costs

- Without `expires_s` each call asks, over a connection of its own, and waits. A page of the console makes several calls each time it looks. An `expires_s` of some seconds takes most of that away.
- The service is in the path of every call. While it is down people can start, cancel and see nothing but what is still remembered.
- A right that is taken away is late by what is remembered, and nothing but a restart makes a server forget sooner. A right that is given is late by 30 seconds at most.
- Each server remembers its own answers, so the two checks of a call that is passed on can differ for that long.
- A slow service takes the 64 places, and calls that find none within 3 seconds are refused. Eight callers together can still take all of them if the service gives no `expires_s`, so give one with a no as well.
- If the service stops answering without an error while every call has to wait for a place, the log says only that there are no places.
- Nothing compares the roles in the database with the service. Look at `access` before the setting goes back.
- A server of an older build does not know the setting and goes by the roles.

## What is not built

- There are no limits by flow: the question names no flow.
- The caller's roles are not in the question.
- There is no program that gets the question on standard input. The service has an address.
- The command line does not ask the next server when the service gives one no answer.

The record behind this is `docs/adr/0032-a-service-that-decides.md`.
