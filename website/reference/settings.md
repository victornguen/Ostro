---
title: Settings
description: Every environment variable that the server, the agent, the runner host and the SDK read, with its default, what it accepts and what happens when it is wrong.
---

# Settings

The programs of %product% are set up through environment variables. They read no configuration file.

| Read by | Variables |
| --- | --- |
| [`ostro-server serve`](#server) | `OSTRO_DATABASE_URL`, `OSTRO_LISTEN`, `OSTRO_NO_AUTH`, `OSTRO_TOKENS`, `OSTRO_AUTH`, `OSTRO_OIDC_*`, `OSTRO_AUTH_WEBHOOK*`, `OSTRO_CA_FILE`, `OSTRO_ADMINS`, `OSTRO_AUTHZ`, `OSTRO_AUTHZ_WEBHOOK*`, `OSTRO_TOKEN_FILE`, `OSTRO_TOKEN`, `OSTRO_ADDRESS`, `OSTRO_SHARD`, `OSTRO_SNAPSHOT_SECS`, `OSTRO_HISTORY_URL`, `OSTRO_KEEP_*`, `OSTRO_CONSOLE_*`, `OSTRO_SESSION_*`, `OSTRO_S3_*`, `RUST_LOG` |
| [the client commands of `ostro-server`](#several-programs) | `OSTRO_SERVERS`, `OSTRO_TOKEN_FILE`, `OSTRO_TOKEN`, `RUST_LOG`, and `OSTRO_S3_*` for `put-flow` |
| [`ostro-agent`](#agent) | `OSTRO_AGENT`, `OSTRO_AGENT_DIR`, `OSTRO_SERVERS`, `OSTRO_TOKEN_FILE`, `OSTRO_TOKEN`, `OSTRO_POOL`, `OSTRO_CAPACITY`, `OSTRO_COMMANDS`, `OSTRO_CODE`, `OSTRO_SECRETS*`, `OSTRO_SECRET_*`, its timings, `OSTRO_S3_*`, `RUST_LOG` and three for a supervising program |
| [the runner host](#runner-host) | `OSTRO_RUNNER_SOCKET`, `OSTRO_AGENT_DIR`, `OSTRO_KILL_AFTER_MS` |
| [`python -m ostro run` and the test kit](#sdk) | `OSTRO_BIN`, `OSTRO_COMMANDS`, `TMPDIR`; `run` also `OSTRO_SECRETS*` and `OSTRO_SECRET_*` |

`python -m ostro compile` reads none.

::: warning
By default nobody is asked who they are: whoever reaches a server may publish, trigger, cancel and pause. With
[`OSTRO_TOKENS`](#ostro-tokens) or [`OSTRO_AUTH`](#ostro-auth) a caller needs a token, and may do only what
[a role](/guides/roles), or [a service that decides](/guides/policy-service), gives it. See [Ask callers for a token](/guides/tokens) and
[Connect your sign-in](/guides/sign-in).
:::

An empty value is not the same as no value everywhere. Where an entry does not say that empty counts as unset, leave
the variable out instead of setting it to nothing.

## Server

These are read by `ostro-server serve`.

### OSTRO_DATABASE_URL

The database that holds the [journal](/learn/journal), as a URL: Postgres, or YugabyteDB 2026.1 or later, which has been
tried on three nodes on one machine and not across regions: see [Keep the journal in YugabyteDB](/guides/yugabytedb).
A password may also come from a `.pgpass` file.

- Default: none. Required.
- Wrong: without it the server does not start: `OSTRO_DATABASE_URL is not set`. At start the server creates its schema
  there, or brings it up to date.
- A YugabyteDB needs flags of its nodes and a colocated database: see
  [Keep the journal in YugabyteDB](/guides/yugabytedb). One that lacks something stops the start with
  `this database cannot be used: ...`, which names all that is missing.
- A server holds up to 14 connections to it: see [Connections a server holds](/learn/leader-and-standbys#connections-a-server-holds).

### OSTRO_LISTEN

Where the server listens for agents and clients.

- Default: `127.0.0.1:7400`.
- Allowed: an IP address and a port, not a host name. An address that is not loopback also needs
  [`OSTRO_TOKENS`](#ostro-tokens), [`OSTRO_AUTH`](#ostro-auth) set to `oidc` or `webhook`, or
  [`OSTRO_NO_AUTH`](#ostro-no-auth)`=yes`.
- Wrong: the server does not start.

### OSTRO_NO_AUTH

Your word that an address other than loopback may be opened, although nobody is asked who they are. It applies to
[`OSTRO_LISTEN`](#ostro-listen) and to [`OSTRO_CONSOLE_LISTEN`](#ostro-console-listen).

- Default: not set.
- Allowed: `yes`.
- Wrong: any other value counts as not set, and a server with such an address then needs
  [`OSTRO_TOKENS`](#ostro-tokens) or [`OSTRO_AUTH`](#ostro-auth) to start. `yes` together with `OSTRO_TOKENS`, or with
  `OSTRO_AUTH` set to `oidc` or `webhook`, is an error: they contradict each other, and the server does not start,
  wherever it listens.

### OSTRO_TOKENS

A file that says who may call, on both ports. A request without a token from the file is refused, unless
[`OSTRO_AUTH`](#ostro-auth) vouches for its token. See [Ask callers for a token](/guides/tokens).

- Default: not set. Without it and without `OSTRO_AUTH`, nobody is asked who they are.
- Allowed: the path of a regular file, or of a link to one, that holds a JSON list of
  `{"sha256": "...", "name": "...", "groups": ["..."]}`. The server reads it every second and takes it when its content
  has changed.
- Wrong: an empty value, a file that cannot be read or is not a regular file, one that is not such a list or names
  nobody, or has the digest of an empty text, stops the start, as does `OSTRO_NO_AUTH=yes` beside it. A later change that is wrong is not taken, and neither
  is a read that does not return within 5 s: the server keeps the last good list and says so in its log.

### OSTRO_ADMINS

Who has the role `admin` on this server, whatever the grants or a [service that decides](/guides/policy-service) say. The
service is never asked about them. They have it also while the server cannot read the roles. It is the way in for the first administrator: a server
that asks who calls allows nothing that no role or service gives. See [Who may do what](/guides/roles).

- Default: not set.
- Allowed: subjects separated by commas: `group:NAME`, or `user:PROOF:NAME` where `PROOF` is `token`, `oidc` or
  `webhook`. It is read at start, and each server goes by its own.
- Wrong: an empty value, or an entry that is not a subject, stops the start. A server that asks nobody who calls warns
  that the setting is not used.

### OSTRO_AUTHZ

What says who may do what: the roles, or [a service of yours](/guides/policy-service).

- Default: `roles`.
- Allowed: `roles`, `webhook`.
- Wrong: any other value stops the start, the empty one too. So does `webhook` on a server without `OSTRO_TOKENS` and
  `OSTRO_AUTH`.

### OSTRO_AUTHZ_WEBHOOK

The address of the service, which is asked about each call.

- Default: none. Required when `OSTRO_AUTHZ` is `webhook`.
- Allowed: an `https://` address.
- Wrong: missing or `http://` stops the start. A service that gives no answer gets the call refused with `UNAVAILABLE`.
  With `OSTRO_AUTHZ` `roles` the setting does nothing, and the server warns with its name, as for the two below.

### OSTRO_AUTHZ_WEBHOOK_TOKEN_FILE

The token that the server presents to the service. The file is read for each question.

- Default: not set, and no token is sent.
- Allowed: a regular file with one word of printable ASCII.
- Wrong: at start it stops the start. Later, calls that need the service get `UNAVAILABLE`, and the log warns.

### OSTRO_AUTHZ_WEBHOOK_INSECURE_HTTP

Allows `http://` for the service, for a test on one machine only: whoever is on the way can allow every call.

- Default: not set.
- Allowed: `yes`.
- Wrong: another value counts as not set, and an `http://` address then stops the start.

### OSTRO_ADDRESS

The address this node records when it leads. A standby that refuses a change names it, and agents and the console go
there.

- Default: `http://` followed by `OSTRO_LISTEN`.
- Allowed: a URL that agents and the other servers reach this node at. Set it when that is not the listen address.
- Wrong: it is not checked. Agents are then sent to an address that does not answer.

### OSTRO_SHARD

The shard of the journal that this server works on. Sharding is not built: leave it alone, and give every server of one
cluster the same value.

- Default: `0`.
- Allowed: a whole number from -32768 to 32767.
- Wrong: the server does not start.

### OSTRO_SNAPSHOT_SECS

How often a standby writes a snapshot of the state, from which a node can start without folding the whole journal. A
server that runs alone writes none.

- Default: `300`.
- Allowed: a whole number of seconds. `0` acts as `1`.
- Wrong: the server does not start.

### OSTRO_HISTORY_URL

A database, Postgres or YugabyteDB, in which every run that ended is kept, for the console. Old runs leave it only with [`OSTRO_KEEP_HISTORY_DAYS`](#ostro-keep-history-days), or by [`cleanup`](/reference/cli#cleanup).

- Default: not set, and then no history is kept.
- Allowed: a URL with `://`.
- Wrong: a value without `://`, the empty one too, stops the start. A database that is away does not: the server
  connects when it first needs to. Nor does a YugabyteDB that lacks what the history needs: the server warns.
- A server holds up to 5 connections to it: see [Connections a server holds](/learn/leader-and-standbys#connections-a-server-holds).

### OSTRO_KEEP_JOURNAL_DAYS

How many days of the [journal](/learn/journal) are kept. The leader removes a day once it is older and the oldest kept snapshot covers it. See [How long data is kept](/guides/retention).

- Default: `30`.
- Allowed: a whole number of days, 30 to 3650.
- Wrong: the server does not start: `OSTRO_KEEP_JOURNAL_DAYS is a whole number of days, 30 to 3650`.
- Give every server the same. Where they differ, the shortest counts in Postgres. In YugabyteDB the leader's counts
  alone, since a standby removes no days there.

### OSTRO_KEEP_HISTORY_DAYS

How many days after its end a run stays in the history, with its tasks and attempts. A version of a flow leaves once no run uses it; the newest of each flow stays.

- Default: not set, and then runs are kept for ever.
- Allowed: a whole number of days, 1 to 3650.
- Wrong: the server does not start: `OSTRO_KEEP_HISTORY_DAYS is a whole number of days, 1 to 3650`. An empty value is wrong too.
- Set without `OSTRO_HISTORY_URL`, it removes nothing: the server warns at start, `OSTRO_KEEP_HISTORY_DAYS is set and OSTRO_HISTORY_URL is not: while this server leads, no old runs leave the history`.
- Give every server the same. Where they differ, the leader's counts.

### OSTRO_KEEP_AUDIT_DAYS

How many days of [the record of who did what](/guides/audit) are kept. The leader removes older days whole. It is also the least that a call can ask for: [`cleanup`](/reference/cli#cleanup) refuses to remove the record sooner, and removes none of it while this is not set. A dry run may ask with any age.

- Default: not set, and then the record is kept for ever.
- Allowed: a whole number of days, 1 to 3650.
- Wrong: the server does not start: `OSTRO_KEEP_AUDIT_DAYS is a whole number of days, 1 to 3650`. An empty value is wrong too.
- Give every server the same. Where they differ, the leader's counts.

### OSTRO_CONSOLE_LISTEN

Where the server serves the browser [console](/guides/console), on a port of its own.

- Default: not set, and then there is no console.
- Allowed: an IP address and a port, under the same rule as [`OSTRO_LISTEN`](#ostro-listen).
- Wrong: the server does not start.

### OSTRO_CONSOLE_DIR

The directory of the built console app.

- Default: none. Required when `OSTRO_CONSOLE_LISTEN` is set.
- Wrong: without it, or without an `index.html` to read in it, the server does not start.

### OSTRO_CONSOLE_HOSTS

What a browser may have in its address bar, as `HOST:PORT` entries separated by commas. A request whose `Host` is not
among them is refused.

- Default: `localhost:PORT,127.0.0.1:PORT,[::1]:PORT`, with the console's port.
- Allowed: names as a browser sends them. On port 80 or 443, or behind a proxy, a browser may send the host alone: name
  it without a port then. With a [browser sign-in](/guides/browser-sign-in), the host of `OSTRO_CONSOLE_URL` must be one
  of them, without the port if that is the default of its scheme.
- Wrong: a value that names no host stops the start: `OSTRO_CONSOLE_HOSTS names no host`.

## Sign-in

Read by `ostro-server serve`. See [Connect your sign-in](/guides/sign-in). A setting of the way that `OSTRO_AUTH` did
not choose does nothing, and the server warns with its name. For a setting that takes `yes`, any other value counts as
not set.

### OSTRO_AUTH

Who else says whose a token is that `OSTRO_TOKENS` does not have.

- Default: `none`.
- Allowed: `none`, `oidc`, `webhook`.
- Wrong: any other value stops the start, the empty one too. So does `oidc` or `webhook` with `OSTRO_NO_AUTH=yes`.

### OSTRO_CA_FILE

Certificate authorities that a server trusts besides those of the system, for the HTTPS requests to a provider or a
webhook. `SSL_CERT_FILE` and `SSL_CERT_DIR` replace the system's.

- Default: not set.
- Allowed: the path of a PEM file with at least one certificate. It is read at start, and only when `OSTRO_AUTH` is
  `oidc` or `webhook`, or `OSTRO_AUTHZ` is `webhook`.
- Wrong: a file that is missing, is not PEM or has no certificate stops the start.

### OSTRO_OIDC_ISSUER

The `iss` of the provider's tokens. Discovery is asked under it.

- Default: none. Required for `oidc`.
- Allowed: an `https://` address, the same text as `iss`, character by character.
- Wrong: missing or `http://` stops the start. Another text than discovery names: the keys are not taken, the log says
  so at each try, and nobody signs in with the provider.

### OSTRO_OIDC_JWKS_URL

Where the provider's keys are. With it, discovery is not asked.

- Default: not set, and discovery gives the address.
- Allowed: an `https://` address.
- Wrong: `http://` stops the start. An address that does not answer is tried again, and the log warns.

### OSTRO_OIDC_AUDIENCES

Names separated by commas. The `aud` of a token must have one.

- Default: not set. One of this and `OSTRO_OIDC_CLIENTS` is required for `oidc`.
- Wrong: set without a name in it, or neither of the two set, stops the start.

### OSTRO_OIDC_CLIENTS

Names separated by commas. The `azp` of a token must be one. With both lists set, a token must pass both.

- Default: not set.
- Wrong: set without a name in it stops the start.

### OSTRO_OIDC_NAME_CLAIMS

Claims separated by commas. The first that is a string with something in it names the caller, with ASCII letters in
lower case.

- Default: `preferred_username,sub`.
- Allowed: claim names. `email` counts only in a token whose `email_verified` is `true`.
- Wrong: set without a name in it stops the start. Claims that the tokens lack get their bearers refused.

### OSTRO_OIDC_UNVERIFIED_EMAIL

Lets `email` name a caller without `email_verified`, for a provider that controls every address.

- Default: not set.
- Allowed: `yes`.
- Wrong: another value counts as not set.

### OSTRO_OIDC_GROUPS_CLAIM

The claim that holds the groups, or a path to it with dots, such as `realm_access.roles`.

- Default: `groups`.
- Wrong: a blank value stops the start. A claim that a token lacks gives no groups.

### OSTRO_OIDC_LEEWAY_S

How far the clocks of the server and the provider may differ, for `exp` and `nbf`.

- Default: `60`.
- Allowed: a whole number of seconds from 0 to 600.
- Wrong: the server does not start.

### OSTRO_OIDC_INSECURE_HTTP

Allows `http://` for the issuer, the keys and the two endpoints of a browser sign-in, for a test on one machine only.

- Default: not set.
- Allowed: `yes`.
- Wrong: another value counts as not set, and an `http://` address then stops the start.

### OSTRO_AUTH_WEBHOOK

The address that is sent each token that the file does not have.

- Default: none. Required for `webhook`.
- Allowed: an `https://` address.
- Wrong: missing or `http://` stops the start. A service that fails gets the call refused with `UNAVAILABLE`.

### OSTRO_AUTH_WEBHOOK_TOKEN_FILE

The token that the server presents to the webhook. The file is read for each question.

- Default: not set, and no token is sent.
- Allowed: a regular file with one word of printable ASCII.
- Wrong: at start it stops the start. Later, calls that need the webhook get `UNAVAILABLE`, and the log warns.

### OSTRO_AUTH_WEBHOOK_INSECURE_HTTP

Allows `http://` for the webhook, for a test on one machine only.

- Default: not set.
- Allowed: `yes`.
- Wrong: another value counts as not set, and an `http://` address then stops the start.

## Browser sign-in

Read by `ostro-server serve`. See [Sign in from a browser](/guides/browser-sign-in). Without `OSTRO_SESSION_KEY_FILE`
nobody signs in at the console. A setting of this section that has nothing to act on does nothing, and the server warns
with its name.

### OSTRO_SESSION_KEY_FILE

The key that signs the sessions of the console. Give every server the same file. Whoever has the key can be anybody at
the console.

- Default: not set.
- Allowed: a regular file of 32 bytes or more, taken as they are. It is read at start.
- Wrong: a file that cannot be read or is too short stops the start. So does `OSTRO_OIDC_CLIENT_ID` without this setting.

### OSTRO_CONSOLE_URL

The address of the console in a browser. The provider has to know it with `/auth/callback` after it.

- Default: none. Required with `OSTRO_SESSION_KEY_FILE`.
- Allowed: `https://HOST` or `https://HOST:PORT`, without a path. `http://` for `localhost`, `127.0.0.1` or `[::1]`: use
  `https://` for anything but a laptop. A default port that is written out, `:443` or `:80`, is dropped. The host, with
  the port if one is left, must be in `OSTRO_CONSOLE_HOSTS`.
- Wrong: the server does not start.

### OSTRO_CONSOLE_INSECURE_HTTP

Allows `http://` in `OSTRO_CONSOLE_URL` for a host other than this machine, for a test only: whoever is on the way can
take a session and use it, or put a person into another's. The server warns. The cookies are then not `Secure` and have
no `__Host-` name.

- Default: not set.
- Allowed: `yes`.
- Wrong: another value counts as not set, and such an `http://` address then stops the start.

### OSTRO_SESSION_HOURS

How long a session lasts from the sign-in. Use does not prolong it.

- Default: `8`.
- Allowed: a whole number from 1 to 168.
- Wrong: the server does not start.

### OSTRO_OIDC_CLIENT_ID

The console's own client at the provider. With it, people sign in at the console with the provider.

- Default: not set.
- Allowed: the client's name. It needs `OSTRO_AUTH=oidc` and `OSTRO_SESSION_KEY_FILE`.
- Wrong: a blank value or no key stops the start. With another `OSTRO_AUTH` the server warns and does not use it.

### OSTRO_OIDC_CLIENT_SECRET_FILE

The secret of that client. The file is read at start and at each sign-in.

- Default: not set, for a public client.
- Allowed: a regular file with one word of printable ASCII.
- Wrong: at start it stops the start. Later, sign-ins with the provider fail, and the log warns.

### OSTRO_OIDC_SCOPES

The scopes that the console asks the provider for, separated by spaces.

- Default: `openid profile email`.
- Allowed: the provider's scopes. `openid` is added if it is missing.
- Wrong: the server does not check them. The provider refuses the sign-in.

### OSTRO_OIDC_AUTH_URL

Where the browser is sent to sign in, instead of what discovery names.

- Default: not set, and discovery gives it.
- Allowed: an `https://` address without `#`. `OSTRO_OIDC_INSECURE_HTTP=yes` allows `http://`.
- Wrong: the server does not start.

### OSTRO_OIDC_TOKEN_URL

Where the server changes the code for the ID token, instead of what discovery names. With both this and
`OSTRO_OIDC_AUTH_URL`, discovery is not asked for the sign-in, and the client's secret goes in a header. For a provider
that takes it only in the body, leave one of the two unset.

- Default: not set, and discovery gives it.
- Allowed: an `https://` address without `#`. `OSTRO_OIDC_INSECURE_HTTP=yes` allows `http://`.
- Wrong: the server does not start.

## Several programs

### OSTRO_SERVERS

The servers of the cluster, as URLs separated by commas, without spaces. Read by `ostro-agent` and by every
`ostro-server` command that talks to a cluster.

- Default: `http://127.0.0.1:7400`.
- Wrong: a server that cannot be reached, or does not answer within 5 seconds, is passed over. When none takes the command, it fails with the last error. An
  agent keeps trying.

### OSTRO_TOKEN_FILE

The file that holds the token this program presents to a server that [asks who calls](/guides/tokens). The token may be one of the server's token file, or one from your [sign-in](/guides/sign-in). Read by
`ostro-agent`, by the client commands, and by `ostro-server serve`, which presents it to the leader. The agent keeps
this setting and `OSTRO_TOKEN` from the runner host and so from tasks. A task still runs as the agent's user and can
read what that user can, the token file among it.

- Default: not set. Empty counts as not set. Without it and without `OSTRO_TOKEN`, no token is sent.
- Allowed: the path of a file with one word of printable ASCII; a line end after it is left out. It wins over
  `OSTRO_TOKEN`. An agent reads it again at every connection, so a token can be replaced while the agent runs.
- Wrong: `OSTRO_TOKEN` does not stand in for a file that cannot be read. A client command fails, an agent cannot attach
  and keeps trying, and a standby that needs it changes nothing and answers `UNAVAILABLE`.

### OSTRO_TOKEN

The token itself.

- Default: not set. Empty counts as not set.
- Allowed: one word of printable ASCII. It is not used when `OSTRO_TOKEN_FILE` is set.
- Wrong: a value that is not one word fails the same way as a wrong token file. A token that the server does not know is
  refused with `UNAUTHENTICATED`.

### RUST_LOG

What `ostro-server` and `ostro-agent` log, to standard error, as a filter such as `debug` or `info,sqlx=warn`.

- Default: `info,sqlx=warn,sqlx_postgres::options=error` for the server, `info` for the agent. The server's default
  keeps a database password out of the log if a connection URL or a password file has a mistake: keep those two parts
  when you set your own filter.
- Wrong: a filter that cannot be read counts as not set.

## Object storage

Five settings, read by `ostro-server serve`, `ostro-server put-flow` and `ostro-agent`. Set all of them or none: an empty one counts as unset, and
with only some of them the program does not start. What the store is for is on [Data](/learn/data).

`put-flow` stores a flow's code and source there. The server reads source and logs there for the console. The agent
keeps values by reference and task logs there; at its start it checks the store and does not start if the check
fails.

The agent removes these five from the environment of the runner host and so of tasks. On Linux the agent
also hides its own environment and memory from them. But if an init process of the same user started the agent, as
under `docker run --init`, a task can read them in the environment of that process.

### OSTRO_S3_ENDPOINT

Where the store is.

- Allowed: `http://HOST` or `http://HOST:PORT`. TLS is not built. Leave out port 80, and write any other port as a
  plain number. Objects are addressed by path.
- Wrong: the program does not start.

### OSTRO_S3_BUCKET

The bucket.

- Allowed: 3 to 63 lowercase letters, digits, `-` or `.`.
- Wrong: the program does not start. The agent also needs the bucket to have versioning enabled.

### OSTRO_S3_REGION

The region that requests are signed for.

- Wrong: a control character in it makes every request fail; a region the store does not accept makes it refuse them.

### OSTRO_S3_KEY

The access key. It must be allowed to list the bucket, so that the store answers 404 for a missing object.

- Wrong: the agent does not start when its check fails.

### OSTRO_S3_SECRET

The secret key.

- Wrong: the store refuses requests, and the agent does not start.

## Agent

`ostro-agent --help` prints these too. See [Agents](/learn/agents).

For `OSTRO_CAPACITY` and every setting that ends in `_MS`, a value that is not a whole number stops the start, the
empty value too, and the error names the variable.

### OSTRO_AGENT

This agent's name. A result is accepted only from the agent an attempt was assigned to, so keep the name across
restarts on one machine, and never give a new machine the name of a dead one.

- Default: none. Required.
- Allowed: 1 to 250 bytes, without the zero character.
- Wrong: the agent does not start.

### OSTRO_AGENT_DIR

The directory for results not yet delivered, records and the runner's socket. Command tasks have their directories
under `work` in it.

- Default: none. Required.
- Wrong: the agent does not start if it cannot make or use it. Two agents cannot share one.

### OSTRO_POOL

The pool whose tasks this agent takes. A flow is compiled for one pool.

- Default: `default`.
- Allowed: 1 to 250 bytes, without the zero character.
- Wrong: the agent does not start. A pool that no flow names gets no work.

### OSTRO_CAPACITY

How many tasks may run on this agent at once.

- Default: `16`.
- Allowed: a whole number up to 1000. On Linux the soft limit of open files must cover it: 4 files a task plus 72,
  and 42 more with object storage.
- Wrong: the agent does not start. With `0` it is given no work.

### OSTRO_COMMANDS

The programs that a [command task](/reference/sdk#container) may run, separated by spaces: names or absolute paths, each
as the flow writes it.

- Default: none, and then no command task runs here.
- Wrong: a relative path, or a value that is not UTF-8, stops the start. A command whose first word is not listed is
  refused when its task arrives.

Listing a shell or an interpreter lets a flow run anything.

### OSTRO_CODE

Lets this worker run the code that flows are published with (`compile --code`), fetched from the bucket. See
[Published code](/guides/published-code).

- Default: not set. Python tasks then run only from the modules that the runner host was started with.
- Allowed: `yes`. It needs the `OSTRO_S3_*` settings, with keys that may read `code/`.
- Wrong: another value stops the start, as does a store that does not answer 404 for code nobody stored.

::: warning
With `yes`, whoever may publish a flow and write in the bucket runs any Python on this machine as the agent's user.
:::

### OSTRO_SECRETS

Where the [secrets](/guides/secrets-and-connections) are that tasks declare.

- Default: not set. The agent then takes no task that declares a secret.
- Allowed: `env`, `file` or `exec`. Give all agents of a pool the same, with the same values.
- Wrong: the agent does not start.

### OSTRO_SECRETS_DIR

The directory for `file`: a secret is the file `<namespace>/<name>` in it.

- Default: none.
- Allowed: the absolute path of a directory, with `OSTRO_SECRETS=file`, which needs it.
- Wrong: the agent does not start. With another source, setting it stops the start too.

### OSTRO_SECRETS_EXEC

The program for `exec`, run without a shell and without arguments.

- Default: none.
- Allowed: the absolute path of a file, with `OSTRO_SECRETS=exec`, which needs it.
- Wrong: the agent does not start. With another source, setting it stops the start too. A program that fails later
  fails the attempt.

### `OSTRO_SECRET_<NAMESPACE>__<NAME>` {#ostro-secret}

One secret, with `OSTRO_SECRETS=env`: the namespace and the name in upper case, `-` written as `_`.

- Default: none.
- Allowed: text in UTF-8, at most 64 KiB.
- Wrong: a task that declares a secret which is not set, is too long or is not UTF-8 fails and is not retried.

### OSTRO_AGAIN_MS

How often the agent repeats a question to the leader that was not answered: whether it may start, or the renewal of a
lease.

- Default: `3000`.

### OSTRO_ACCEPT_MS

How long after an assignment arrives the task's process must be ready. A task whose process is not ready by then fails
as its own; one with no known process, or of published code, is dropped at no cost.

- Default: `8000`. Keep it below the 10 seconds after which the leader gives an assignment up.
- The [secrets](/guides/secrets-and-connections#when-the-store-cannot-be-reached) of a task must be read by then too. A store that cannot be reached is
  asked again until then, and then the attempt fails as the platform's failure.

### OSTRO_START_MS

How long a prepared task waits for the word to start, and a started one for its record to be written, before the agent
drops it. It should cover a change of leader and a reconnect.

- Default: `10000`.

### OSTRO_RESEND_MS

How often a result is sent again until the leader has settled it.

- Default: `5000`.

### OSTRO_LOG_FLUSH_MS

At most how long what a task printed waits before it is sent to object storage. It is five times this long once the
task is older than 10 minutes.

- Default: `2000`.

### OSTRO_KILL_AFTER_MS

How long a stopped task has between the soft signal and the kill.

- Default: `10000`.
- Allowed: at most `10000`: a larger value stops the start.

### OSTRO_DISK_WAIT_MS

On `SIGTERM`, how long the agent waits for its writes to disk once its tasks are gone.

- Default: `10000`.

### OSTRO_KEEP_LOGS

Without object storage, keeps what each attempt prints in a file of its own,
`logs/{run}_{task}_{attempt}_{nonce}` under `OSTRO_AGENT_DIR`, where the four are numbers. Nothing bounds the size,
hides secrets in it or removes it.

- Default: not set. What tasks print then stays in one file, `processes`, in `OSTRO_AGENT_DIR`.
- Allowed: `yes`, and only without `OSTRO_S3_*`.
- Wrong: the agent does not start.

### OSTRO_STOP_WITH_STDIN

The end of standard input, or a failure to read it, stops the agent as `SIGTERM` does. It is for a program that starts
an agent for one run.

- Default: not set.
- Allowed: `yes`, with a pipe that is held open. A terminal is refused. An input that is already at its end stops the
  agent at once.
- Wrong: the agent does not start.

### OSTRO_LOCAL_STORAGE

Without object storage, lets tasks pass values by reference: they are files in `objects/` under `OSTRO_AGENT_DIR`. It
is for one worker on one machine. Nothing removes the values.

- Default: not set. Without it and without object storage, a task with a value by reference is refused.
- Allowed: `yes`, and only without `OSTRO_S3_*`.
- Wrong: the agent does not start.

## Runner host

The runner host is the program that the agent starts and in which tasks run: `python -m ostro.runner MODULE...`. It gets the
agent's environment without the storage and token settings and without every variable whose name starts with
`OSTRO_SECRET`. Of the settings it reads [`OSTRO_AGENT_DIR`](#ostro-agent-dir), for the directories of command tasks (without it, the system's temporary directory), and
[`OSTRO_KILL_AFTER_MS`](#ostro-kill-after-ms), for how long it waits, with 30 seconds more, for a task's processes to
end before it leaves their directory for its next start.

### OSTRO_RUNNER_SOCKET

The agent's socket. The agent sets it for the runner host that it starts.

- Default: none. Required.
- Wrong: the runner host ends with an error.

What a command task is given, such as `OSTRO_IN` and `OSTRO_ATTEMPT`, is listed under
[container](/reference/sdk#container).

## SDK

[`python -m ostro run`](/reference/cli#run) and [the test kit](/reference/testing) start a server and an agent of their
own. These, and the tasks, get your environment without any `OSTRO_` variable except `OSTRO_COMMANDS`, and then the
settings of this run's own worker.

The worker of `python -m ostro run` also gets your [`OSTRO_SECRETS`](#ostro-secrets), its two settings and every
[`OSTRO_SECRET_` variable](#ostro-secret), and the tasks get none of them. The test kit does not read them.

### OSTRO_BIN

The directory that holds `ostro-server` and `ostro-agent`.

- Default: not set, and the programs are looked for on `PATH`. Empty counts as not set.
- Wrong: there is no run; the error names the program that was not found.

### TMPDIR

Where the run's directory is made. Python reads it, as for any temporary file.

- Default: the system's temporary directory.
- Wrong: a `TMPDIR` that cannot be used is passed over for the next directory that Python tries. There is no run if the
  path is too long for a socket or has a comma in it. Nor is there if the directory, or one above it, belongs to another
  user who is not root, or lets other users write in it and lacks the sticky bit that `/tmp` has.

`OSTRO_COMMANDS` has [its entry above](#ostro-commands). Command tasks in a local run need it as they do on a worker.
