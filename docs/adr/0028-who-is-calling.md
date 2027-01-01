# 0028. Who is calling

Status: accepted, 2026-12-31. Amends 0008 and 0015, which say that nobody who reaches a server is asked who they are:
that stays true of a server without `OSTRO_TOKENS`. Amended by 0029, which adds two ways to sign in, by `OSTRO_AUTH`:
what is said below of a server with the file holds for one with either of them.
Amended by 0031, which says what a caller may do: a known caller has only the rights that a role gives.
Amended by 0033, with which a session in the browser counts at the console too.
Amended by 0034, which records who made a change.

A server took every request from whoever reached its port. A client could act as an agent, declare an agent dead or
publish a flow, and nothing could say afterwards who had done it. Roles and a record of who did what both need one thing
first: that each request has a known caller.

## Decision

**Every request has a principal, or is refused.** A principal is a name, a list of groups, and how the name was proven:
not at all (`anonymous`), by a token, or on behalf of somebody by the word of a server. One layer finds it, in front of
`Control` and of `Console`, before a request's body is read, and every handler finds it in the request's extensions. The
layer is what protects the calls. The handlers that use the principal, an agent's `Attach` and the console's three
changes, also refuse a request that has none; the others do not look. No call of either service is exempt, an agent's
`Attach` included. The console's own files are, since they are the same for everybody and hold nothing of a cluster. On
the console's port the rules of 0015 about `Host` and `Origin` come first.

**Without a setting nothing changes.** Every caller is then `anonymous`, whatever it sends as a token. A server that
serves one local run (0022) is always such a one: its socket is reached by one user alone.

**`OSTRO_TOKENS` names a file of tokens.** It is a JSON list of `{"sha256": "...", "name": "...", "groups": ["..."]}`,
and a caller sends `authorization: Bearer TOKEN`. No token, another scheme, two tokens or an unknown one is
`UNAUTHENTICATED`.

- **It holds digests, not tokens**, so whoever reads the file, a backup of it or the place it is deployed from cannot
  call with what is there. A plain SHA-256 is enough only for a token that nobody can guess, so make one from random
  bytes (`openssl rand -hex 32`) and not from words. The digest is also what is looked up, so the time that a lookup
  takes tells nothing of the token. The token is what a client sends, so without the line end that a file of it may
  have. This makes its digest: `printf %s "$TOKEN" | sha256sum`, or `shasum -a 256` where there is no `sha256sum`.
  With `TOKEN` not set it makes the digest of nothing: an entry with that digest is a wrong file, so it stops the
  start, also of a server that started with it before this was checked (0033).
- **It is read again every second**, by a task of its own, and taken when its content is another. So a token is given or
  withdrawn without a restart. The time and the size of the file say nothing here: one token in place of another leaves
  the size as it was, and what copies or unpacks files may put back the time. No request waits for the disk.
- **A wrong file stops the start and does not stop a server that runs.** At the start the server says why, and names an
  entry by its place, never by what is in it: somebody may have written the token itself there. Later the last good list
  stays, and the log says so once for each change. That keeps a slip of the pen from locking everybody out. It also
  means that a token taken out in a file that does not parse is still good, so look for the line that says that the file
  was read again.
- **It is a regular file**, or a link to one. A pipe or a device stops the start, and later is a wrong file: a read of a
  pipe waits for whoever writes to it. A read that takes longer than 5 s, as from a mount that hangs, is given up for
  that look: the last good list stays, and the log says so once, and once more when the file is read again. Meanwhile a
  withdrawn token is still good. A server that is told to stop waits at most 1 s for such a read.
- **An empty list is a wrong file too.** It would lock out the servers themselves, and is more likely a template that
  came out empty than a wish. To withdraw every token, stop the servers or leave one entry that nobody has the token of.
- **Neither the log nor an error repeats the value of a setting about tokens**, the name of a file included: a token is
  easily put where the file's name belongs.
- **An empty `OSTRO_TOKENS` is an error**, not a server that asks nobody.

**Two names of groups have a meaning here.** `system:servers` is for the tokens of the servers and `system:agents` for
those of the agents. The first is asked for below, and the second when an agent attaches (0031).

**Clients present a token by `OSTRO_TOKEN_FILE` or `OSTRO_TOKEN`.** They are the same two for the command line, an
agent, and a server that asks the leader something. The file wins, and is read again at every connection, so a token can
be replaced under a running agent. A file that is named and cannot be read is an error; the other variable does not
stand in for it. The agent keeps both variables from the runner host it starts, and so from the environment of tasks, as
it does the settings of object storage. That is no wall: a task runs as the agent's user and can read what that user
can, the token's file among it.

**A standby passes a change on in the person's name.** The console of a node that does not lead passes a change on to
the leader (0015). It presents its own token and adds the metadata `x-ostro-for`, which is the caller's principal in
JSON. The leader takes that principal for the request's, marked as on behalf of, with the name of the server that passed
it on. What a server asks for itself, the list of agents, goes in its own name. So a standby without the file shows that
list to whoever reaches it, as it does its other reads.

**A server with a token of its own also says when it asked nobody.** A standby whose deployment misses `OSTRO_TOKENS`
lets everybody in. If it kept silent about that, the leader would take their changes for the server's own wish, with a
server's rights. So it passes on the caller `anonymous`, and a leader that asks who calls refuses that as
`UNAUTHENTICATED`, naming the server. A leader that asks nobody takes it. Such a standby also warns once at its start.

**A way of proving that the leader does not know is taken as it is**, with the word for it kept for the log. The server
that passed it on is trusted for who the person is, and may be of a newer build while servers are replaced one by one.
That holds for a new word only, alone or as the one key of an object. What is no word, and a known word in another shape
or spelling, is refused as `INVALID_ARGUMENT`: it may say that nobody was asked. A name is still checked as one in the
file is.

**Only a server proven by a token of the file, in `system:servers`, may send `x-ostro-for`, and from anybody else it is
refused, not ignored** (`PERMISSION_DENIED`). The group alone gives no such right: a person who was passed on may have
it among their groups, and is still a person. A client that sends it wants to be taken for somebody else. If it were
ignored, the request would be done in the client's own name: the attempt would go unseen, and a server whose token lacks
the group would do every person's changes as its own. For the same reason a value that does not parse is refused too,
and so is one that names a person where nobody is asked.

**When the leader refuses the server itself, the person is not told that it is they who may not.** The leader marks a
refusal of an unknown token, of a server without the group, and of a person's name where nobody is asked, with
`x-ostro-refused-server`. The console then answers `UNAVAILABLE` and says that the leader refused this server, and why.
A refusal of the person reaches them as it is.

**A server listens beyond loopback with `OSTRO_TOKENS` or with `OSTRO_NO_AUTH=yes`.** Both ports follow this rule. The
second still means that the server is open to whoever reaches it. So the two contradict each other, and with both a
server does not start, wherever it listens. With tokens and an address beyond loopback it warns once at the start that
tokens cross the network unencrypted.

**The log.** A refused request is logged as a warning with the call and the reason, never the token or its digest. The
line that says that an agent connected has the caller's name. A request that is passed on is logged by the leader at
`debug`, with the person, their groups, how they were proven and the server.

## What this costs

- **Any known caller may do anything**, as anybody could before, until 0031. A token of an agent can still attach as an
  agent of any name.
- **A server's token is worth every person's,** an administrator's too. Its holder can act in any name.
- **An open stream outlives its token.** `Attach` is checked when it begins. An agent whose token is withdrawn stays
  connected until its connection breaks or the leader changes; to cut it off at once, restart the leader or the agent.
- **Turning it on takes an order.** First give every client, agent and server its token, which servers without
  `OSTRO_TOKENS` ignore; then restart the servers with the file. While some have it and some do not, a change made at a
  standby's console is refused: by a leader without the file, if the standby names a person, and by a leader with it, if
  the standby asked nobody.
- **The browser app cannot send a token yet.** Behind `OSTRO_TOKENS` the page loads and its calls are refused.
- **Every refusal is a line in the log**, so a client that retries for ever with a bad token fills it at its own pace.

## Not done

- Signing in: OpenID Connect and a check by another service over HTTP, which 0029 adds, and a session for the browser.
  Each is one more way to prove a principal, beside the token.
- Roles, that is, what a group may do, which 0031 adds, and tying an agent's name and pool to its token.
- A record of who did what, which 0034 adds beside the journal. No fact of the journal has the principal.
- TLS. Until then, tokens belong on a network that nobody else listens to, or behind a proxy that encrypts.

## Checked by

The unit tests of `crates/server/src/identity.rs`: what a file may hold, the lookup, reading it again, also from a disk
that does not answer, and who may send `x-ostro-for`. `crates/server/tests/identity.rs` asks real servers: the command
line with and without a token, an agent that runs a flow, a change at a standby's console that the leader hears of in
the person's name, one at a standby that asked nobody, a withdrawn and a replaced token, a file that became a pipe, and
the rule of where a server listens. `crates/proto/src/token.rs` has the client's two settings, and
`the_runner_host_does_not_get_the_agents_token` in `crates/agent/tests/agent.rs` what a task does not get.
