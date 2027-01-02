---
title: What is not built
description: What %product% does not have yet, so that you can judge whether it fits.
---

# What is not built

%product% is an early prototype, not usable yet. This page lists what is missing, from the code, the README and the decision records. It is not a roadmap: nothing here is promised.

## Security

- **No limits by flow, and no pages for rights.** A server can ask every caller for a token: [of a file](/guides/tokens), or [of one OpenID Connect provider, or one that a webhook vouches for](/guides/sign-in). It then allows only what [a role](/guides/roles), or [a service of yours](/guides/policy-service), gives. So a person can sign in from the command line with a token that they got elsewhere, and a server can [sign a person in from a browser](/guides/browser-sign-in). The console has a sign-in page, says who is signed in and says what they may not do. It has no page for roles and grants or for [the record of who did what](/guides/audit), and no list of sessions. A session is not renewed, one session cannot be withdrawn, and signing out does nothing at the provider. A role counts for all flows. Such a service is not told the flow, or the caller's roles. There is one provider, its userinfo endpoint is not asked, and no client program fetches or renews a token. By default nobody is asked, and whoever reaches a port may publish, trigger, cancel, pause and act as an agent, and on the console's port read parameters, task values, source and logs. A server listens beyond the local machine only with `OSTRO_TOKENS`, `OSTRO_AUTH` or `OSTRO_NO_AUTH=yes`.
- **No TLS**, between clients, agents and servers, or to object storage. Tokens cross the network unencrypted. Values of secrets do not travel between agents and servers; their names do.
- **A record of who did what, with limits.** The servers keep [a row for each change that a caller made](/guides/audit). No page of the console shows it, and the page of a run does not say who started it. Sign-ins, reads and refusals are not recorded. Rows are kept for ever unless [an age is set](/guides/retention), and they are not sent to another system or signed.
- **No separation between tasks and their agent.** All tasks of an agent run as the agent's user. So a task can read every file that this user can read, and it can write a result for another running attempt. On Linux the agent hides its own environment and memory, where the storage keys are, from tasks without the capability `CAP_SYS_PTRACE`. But any other process of the same user that was given the same variables still shows them to a task: an init that started the agent, as under `docker run --init`, or a process that `docker exec` or a health check starts in the container.
- **No signed code.** With [published code](/guides/published-code), whoever may publish runs any Python on those workers.
- **No client for Vault** for [secrets](/guides/secrets-and-connections). A program that `OSTRO_SECRETS_EXEC` names can ask it meanwhile.
- **No rights over secrets by flow.** Whoever may publish in a namespace can read its secrets.
- **No page of the console lists the secrets** that a flow declares.
- **Little is hidden.** Only the secrets that a task declares are replaced, in its log and in the reasons of its failures. Nothing is redacted from parameters or published source.

## Flows and the SDK

- **Airflow DAGs do not run.** Flows are written with the SDKs, in Python, [Rust or Go](/guides/rust-and-go).
- **No SDK for Java or Kotlin.** The Rust and Go SDKs are not published to registries, and no one command runs their flows on your machine.
- **No secrets in the SDKs for Rust and Go.** A command in any language reads them as files, if a Python flow declares it with its secrets.
- **The graph is fixed when a flow is compiled.** No task can be mapped over values that are known only during a run.
- **No backfill.** No command runs a flow over a range of past times, and a run that you trigger on a cluster has no partition.
- **No container image of its own for a task.** A [command task](/guides/command-tasks) runs a program of the worker's image; one that names an image fails.

## Workers

- **No CPU or memory limits** for tasks, and no cgroup for each attempt. A task that makes itself a daemon outlives its attempt.
- **Nothing detects a dead machine.** The core waits for the lease to run out, unless an operator says that the agent is gone with `ostro-server agent-gone`.

## Scale

- **No sharding.** Keys carry a shard number, and one leader does all the work.
- **No separate gateway replicas.** Each server is gateway and core in one.

## Data and history

- **Little expires by default.** The journal drops days older than 30 days. History and [the record of who did what](/guides/audit) are kept for ever unless [you set an age](/guides/retention). Servers remove nothing from the bucket: stored values, logs, published source and code stay until you remove them.
- **No archive of the journal.** The store can record which days are archived, but no server or command archives it.
- **No lineage** and no metrics.
- **No search in parameters**, and no way to rebuild history older than what the journal still holds.
- **No check of a value's checksum** by the reader: only the number of bytes is checked. JSON is the only format for values passed by reference.

## Console and operations

- The console does not publish flows or set limits, and keeps no history for pools and limits.
- The console asks for data at intervals. Nothing is pushed to it.
- A pause does not end by itself, and there is no way to pause all flows.
- The limits on a silent connection to Postgres have gaps: a server does not notice that the connection by which it hears of commits fell silent, and a snapshot that takes more than 35 seconds to send is not written. See [Leader and standbys](/learn/leader-and-standbys#known-gaps).

## Testing

- The test kit has no plugin for a test runner and no faster clock. A retry waits as long as it would on a cluster.

## Not proven

- **Real flows.** The check that was to port the 20 hardest flows is blocked: no flow repository was available.
- **More than one machine.** See [Measurements](/internals/measurements).
- **Several regions.** The journal can be in [YugabyteDB](/guides/yugabytedb), and [a node was stopped](/learn/geo-distribution#what-was-measured) on three nodes on one machine. No test had more than one machine, a delay between nodes, a lost region or two lost nodes, and a server takes one database address. Nothing shows yet that the system runs across regions.

What is built and checked is in [Guarantees](/internals/guarantees).
