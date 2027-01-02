---
title: Ask callers for a token
description: Make a server refuse requests that carry no known token, give each program its token, and withdraw one.
---

# Ask callers for a token

By default a server asks nobody who they are. With `OSTRO_TOKENS` set, a request on the control port or the console port needs a token that the server knows. On the console port the session of a person who [signed in from a browser](/guides/browser-sign-in) counts too. The server refuses a request that has neither before it reads the body.

The file suits agents, servers and automation. For people there is another way beside it: [connect your sign-in](/guides/sign-in).

::: warning
A token says who calls, not what the caller may do: that is decided by [roles](/guides/roles) or [a service of yours](/guides/policy-service), and a caller without one may do next to nothing. An agent's token in `system:agents` can attach as an agent of any name. There is no TLS: tokens cross the network unencrypted. Use them on a network that nobody else listens to, or behind a proxy that encrypts. %product% is an early prototype, not usable yet.
:::

## What you get and what you do not

You get a name for every caller. The server logs each refused request as a warning, with the call and the reason, never the token. When an agent connects, the log line has its caller's name. [The record of who did what](/guides/audit) has the name with each change that a caller makes.

You do not get:

- a sign-in with people's own accounts by the file alone: [connect your sign-in](/guides/sign-in) for that;
- a tie between a token and an agent's name or pool.

The console's own files are served without a token. A [local run](/reference/cli#local) asks nobody.

## Make a token

Make one token for each person or automation, each server and each agent. Take it from random bytes, not from words:

```sh
TOKEN=$(openssl rand -hex 32)
printf %s "$TOKEN" | sha256sum
```

Where there is no `sha256sum`, use `shasum -a 256`. The first word of the output is the digest.

The digest must be of the token alone, without a line end. A program drops the line end of its token file before it sends the token. `printf %s` adds none. `echo`, or a digest of a file that ends in a line end, gives a digest that matches nothing.

::: warning Check that TOKEN is set before you make a digest
When the variable is not set, the command still prints a digest: that of an empty text. A server does not take a file that has it. It does not start with such a file, also after an upgrade of a server that did. A running server keeps the list it had. The reason names the entry: `its sha256 was made of an empty text, so there is no such token: …`.
:::

## Write the file

The server's file holds digests, never tokens. It is a JSON list with one entry for each token:

```json
[
  {"sha256": "<sha256 of the token of alice>", "name": "alice", "groups": ["data-eng"]},
  {"sha256": "<sha256 of the token of server-1>", "name": "server-1", "groups": ["system:servers"]},
  {"sha256": "<sha256 of the token of agent-1>", "name": "agent-1", "groups": ["system:agents"]}
]
```

- Each entry has these three fields and no other. `groups` may be an empty list.
- `name` may not be blank. No two entries may have the same digest.
- The tokens of servers are in the group `system:servers`. A server needs this to [pass changes on](#a-change-made-at-a-standby).
- The tokens of agents go in `system:agents`. Without this group an agent cannot attach.
- Other callers need [a role](/guides/roles) to do anything.
- A list with no entry is an error.
- It must be a regular file, or a link to one. A pipe or a device is refused.

Any server may lead, so each server's file needs every entry. Point `OSTRO_TOKENS` at it:

```sh
export OSTRO_TOKENS=tokens.json
```

A file that is wrong at start stops the server. It says why and names the entry by its place.

## Give each program its token

A program sends its token when it has one of these settings:

| Setting | What it holds |
| --- | --- |
| `OSTRO_TOKEN_FILE` | the path of a file that holds the token. It wins |
| `OSTRO_TOKEN` | the token itself |

They are the same for the client commands, `ostro-agent` and `ostro-server serve`, which presents the token to the leader. Another program that calls a server sends the header `authorization: Bearer TOKEN`.

```sh
export OSTRO_TOKEN_FILE=ostro-token
ostro-server leader
```

An agent keeps both settings from the runner host, and so from tasks. A task still runs as the agent's user and can read what that user can, the token file among it.

## Turn it on in a running cluster

Do it in this order. From the last step on, the console asks people to sign in. Give the servers the settings of the [browser sign-in](/guides/browser-sign-in) before that step, or nobody can use the console after it.

1. Make the tokens and write the file.
2. Give every client, agent and server its token, and restart the agents and the servers. A server without `OSTRO_TOKENS` ignores tokens, so nothing changes yet. Each server warns once that it has a token of its own and neither `OSTRO_TOKENS` nor `OSTRO_AUTH`; this is expected.
3. Restart the servers with `OSTRO_TOKENS` and [`OSTRO_ADMINS`](/guides/roles#the-first-administrator). Remove `OSTRO_NO_AUTH` at the same time: with both, a server does not start. A server that listens beyond this machine then warns once that tokens cross the network unencrypted; this is expected.

During step 3 some servers have the file and some do not:

- agents that have their tokens work with both, and so do the client commands of an administrator; other callers need [a role](/guides/roles) at a server with the file;
- a server without the file still lets anyone in;
- a change made at a standby's console is refused if the leader has no file and the standby asked who the caller is;
- it is also refused if the leader has the file and the standby asked nobody.

## Withdraw or replace a token

To withdraw a token, remove its entry from the file of every server. A server reads its file every second, whether or not requests come, and takes it when its content has changed. No restart is needed. Look for `read OSTRO_TOKENS again` in its log.

If the changed file is wrong, the server keeps the list it had, so the token you removed still works. The log then says `OSTRO_TOKENS is not taken, and the tokens it had before still count`. An empty list is wrong too, and so is anything but a regular file. A read that does not return within 5 s, as from a mount that hangs, is given up: the server keeps the list it had and says so in its log. To withdraw every token, stop the servers, or leave one entry whose token nobody has.

An agent that is already connected stays connected until its connection breaks or the leader changes. To cut it off at once, restart the leader or the agent.

To replace a token, add the new digest to the files, write the new token to the program's token file, then remove the old digest. An agent reads its token file again at every connection.

## A change made at a standby

A standby's console passes a change on to the leader. It does so in the caller's name: it presents its own token and says who the caller is. The leader takes the change as that caller's. The list of agents that a standby shows also comes from the leader, but the standby asks for it in its own name.

So each server needs a token of its own, and the file of every server must list it in `system:servers`. A server's token is worth every person's: whoever holds it can act in any name. Guard it.

In a browser this works for a person who has [signed in](/guides/browser-sign-in). A program that calls the console's port sends its token.

## When something is refused

| Message or status | Cause | What to do |
| --- | --- | --- |
| `UNAUTHENTICATED`, `no token: …` | the program sends no token | set `OSTRO_TOKEN_FILE` or `OSTRO_TOKEN` |
| `PERMISSION_DENIED`, `… may not call …` or `Attach is for workers, …` | the caller is known and has no right to this | see [Who may do what](/guides/roles#when-something-is-refused) |
| `UNAUTHENTICATED`, `no such token is known here` | the file has no digest of this token, or the digest was made with a line end | make the digest again with `printf %s`, and check that the server read the file |
| `OSTRO_TOKEN_FILE: …`, or `a token is one word of printable ASCII` | the program's token cannot be read, or is not one word | fix the setting or the file |
| `UNAUTHENTICATED`, `… asked nobody who was calling: it has neither OSTRO_TOKENS nor OSTRO_AUTH` | the standby has a token of its own and asks nobody | give the standby the settings of the other servers |
| `PERMISSION_DENIED`, `x-ostro-for is for servers alone, …` | a caller that is not a server sent `x-ostro-for` | do not send it |
| `UNAVAILABLE`, `the leader at … refused this server itself, …` | the leader does not know the standby's token, the standby has none, or it is not in `system:servers`. The person's token is not at fault | correct the standby's token or its entry in the leader's file |
| `UNAVAILABLE`, `… counts only at a server that asks who calls, and the one that refuses it has neither OSTRO_TOKENS nor OSTRO_AUTH` | the leader asks nobody yet | give the leader `OSTRO_TOKENS` |
| `UNAVAILABLE`, `this server cannot read its own token, …` | the standby's own token setting is wrong | fix `OSTRO_TOKEN_FILE` or `OSTRO_TOKEN` of that server |
| the server does not start: `OSTRO_TOKENS and OSTRO_NO_AUTH=yes contradict each other: …` | both are set | remove one |
| the server does not start: `Error: OSTRO_TOKENS`, with the reason under `Caused by` | the file cannot be read or is wrong | correct what the reason names |
| `entry …: its sha256 was made of an empty text, …`, at start or in the log | the variable with the token was not set when the digest was made | make a token and its digest again, or remove the entry |
| the log says `OSTRO_TOKENS is not taken, …` | a later change of the file is wrong | correct the file |

The settings are listed in [Settings](/reference/settings#ostro-tokens). `docs/adr/0028-who-is-calling.md` records this decision.
