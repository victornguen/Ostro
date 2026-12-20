# 0013. Outputs by reference: the agent hands out storage URLs and builds references from what storage says

Status: accepted, 2026-12-20. The points marked provisional below are not yet confirmed by the owner.

This is the first half of the data plane. An attempt can now get a write URL for an output it declared by reference
and a read URL for an input it was given by reference, and the reference its agent reports is built from the store's
own answer. The runner and the SDK do not use it yet: the runner still fails without retry an attempt with a value by
reference (0011), so nothing changes end to end.

## Decision

**What an assignment carries.** `Work` gains the flow's `namespace` and the attempt's declared outputs (`name`,
`inline`). Both are in the message to the agent only, not in the journal.

**The core judges a success against the declaration.** A success whose outputs are not exactly the declared ones,
each of its declared kind (inline or by reference), is the task's failure without retry: the same code would answer
the same again. The reason names the output (`declared output `x` is missing`, `output `x` is not declared`, `output
`x` is declared by reference but came inline` and the reverse, `output `x` came twice`); like every reason, it is
journaled only once `failure-cause` is enabled (0012). An inline value over `INLINE_MAX` is refused as before, with a
retry. The schema of a reference is the only text of a reference the task supplies, so it is bounded too:
`SCHEMA_MAX`, 16,384 bytes of JSON, next to `INLINE_MAX` in `crates/core/src/leader.rs`; a longer one is refused like
an inline value over its limit, with a retry. A late success of a suspected attempt that does not fit is ignored, as
a late one that is too large already was.

**No new journal content, so no feature.** `Value::Ref` was already part of the fact format; no fact, field or
snapshot content is new, and the golden journal and snapshot of `crates/core/tests/golden.rs` are unchanged byte for
byte, both pairs. What changes without a gate is a *decision*: a leader of this version refuses a success that a
leader of the version before accepted, and records `TaskFailed` where that one recorded `TaskSucceeded`. Both journals
are well formed and every node folds both alike. A promise made for a node whose feature is off is therefore about
the kinds and fields it writes, not about which facts its decisions record (0012 is corrected to say so).

**The agent signs storage requests itself.** AWS Signature Version 4: query-string presigning for the URLs it hands
out, header signing for its own requests, built on the `hmac` and `sha2` crates and `hyper`, all already in the tree
(no package was added to `Cargo.lock`). No storage SDK. Path-style addressing, `{endpoint}/{bucket}/{key}`. Plain
HTTP: the endpoint must be `http://HOST[:PORT]`. The store accepting the agent's signatures is the authority for the
signing code (the store tests below); no fixed vector is kept, because the published example could not be fetched
when this was built, and one written from memory would prove nothing.

**Settings.** `OSTRO_S3_ENDPOINT`, `OSTRO_S3_BUCKET`, `OSTRO_S3_REGION`, `OSTRO_S3_KEY`, `OSTRO_S3_SECRET`: all or
none. An agent without them works as before. An error names a setting, never its value. The key and the secret are
held in a type whose `Debug` prints nothing. The secret is not logged at any level, put in an error, spooled, or sent
to a task process: the runner host, and so every task process it forks, is started without any of the five
variables. The access key id is not secret: SigV4 puts it in every presigned URL (`X-Amz-Credential`), so a task sees
it there.

**The bucket must keep versions.** Without them "the accepted version cannot change" is false. When storage is set,
the agent asks `GET /{bucket}?versioning` once at start and refuses to start unless it answers `Enabled` (it also
refuses when the store cannot be asked, or refuses its keys).

**Keys.** The output of an attempt is stored at
`artifacts/{namespace}/{flow}/{run}/{task}/{attempt}-{nonce}/{output}`: `run` the run id, `attempt` the attempt
number, `nonce` the token's nonce in decimal, the others names from the flow. The nonce is there because the
reference is built from the newest version under the attempt's key, which is sound only if no other attempt can ever
hold that key: the attempt number alone repeats if the journal ever loses an acknowledged write, the nonce does not.
Nothing but the agent builds a key, and nothing parses one: a read URL is signed for the key of the input's `uri`.
The IR allows any text in these names, so
each is percent-encoded into one segment (every byte but `A-Z a-z 0-9 - _ . ~`): `a/b` is `a%2Fb`, and no name can add
a segment or leave the prefix. The URL path encodes the key once more, so a `%` of the key is sent as `%25`. An empty
name, `.` and `..` cannot be a segment, and a key over 1,024 bytes is not taken by a store: such a name makes the
request fail. A name is never cleaned into another.

**URLs on demand, for 15 minutes.** A task process asks on its own connection, while its code runs (after `start`,
before it answers), one URL per request. The lines, in the style of the runner protocol (0011):

| From | To | Line |
| --- | --- | --- |
| task | agent | `{"write_url": {"output": NAME}}` |
| agent | task | `{"write_url": {"output": NAME, "url": URL}}`, a `PUT` of that output's key |
| task | agent | `{"read_url": {"input": NAME}}` |
| agent | task | `{"read_url": {"input": NAME, "url": URL}}`, a `GET` of the input's pinned `versionId` |
| agent | task | `{"refused": {"reason": TEXT}}`, for anything else |
| task | agent | `{"result": {"outputs": [{"name": NAME, "schema": JSON}, {"name": NAME, "value": JSON}]}}` |

A write URL is given only for an output of this attempt declared by reference, a read URL only for an input of this
attempt passed by reference, in the agent's bucket and naming a version. Anything else is refused on the connection,
and the task may go on and fail by itself; it is never answered with a URL close to what was asked. A task cannot name
a version: a request with more fields is not a line the agent knows, and like every such line it is skipped with a
warning, so it gets no answer at all, not a `refused` line. A URL is a credential for 15
minutes: it is never logged; at debug the agent logs only the key it signed for.

**What the agent trusts: storage, not the task.** For an output by reference the task answers its name and the
schema (JSON) of what it wrote, nothing else. The agent then asks the store with a signed `HEAD` of the output's key
without a version, so the newest one (only this attempt ever got a URL to write that key), and builds the reference
from that answer: `uri` = `s3://{bucket}/{key}`, `version_id` = `x-amz-version-id`, `size` = `content-length`,
`checksum` = `etag:` and the ETag without its quotes, `schema_json` = the schema as the task wrote it. Nothing of the
task's answer goes to the store. While the agent asks, the attempt stays running and its lease is renewed; its
timeout no longer counts, as its code is done.

The agent checks the answer against the declaration it was sent: an output by reference answered inline, an output
answered with a schema that was not declared by reference, an answer that names an output twice, or one with neither
or both of `value` and `schema`, fails the attempt as the task's own without retry, saying which. An inline answer
under a name the agent was not told of is passed on, for the core to judge: a leader of the version before sends no
declaration, and this agent must work under it.

**Whose failure a storage problem is.** Nothing a task supplies may produce `infra: true` (0012), and nothing the
platform causes may spend a task's retries. The agent's `HEAD` carries nothing that came from the task, so only
"nothing is there" can be the task's:

| The store's answer to the `HEAD` | Outcome |
| --- | --- |
| 200 with a version, an ETag and a size | the success, with the reference |
| 404 | the task's failure, without retry: `output `x` was not written` |
| no answer or 5xx, on each of 5 tries (see below) | the platform's (`infra: true`), naming the last status |
| any other status, such as 400 or 403 (one try) | the platform's (`infra: true`), naming the status |
| 200 without a version (or with version `null`), an ETag or a size | the platform's (`infra: true`) |

No answer and 5xx are tried 5 times, with pauses of 0.25, 0.5, 1 and 2 s and 5 s per try: at most about 29 s. A 4xx
is not tried again: what causes it (keys, clock, policy) does not change within seconds. A rotated key or a skewed
clock therefore fails attempts as the platform's, with retry, and spends none of the task's own.

The tries have bounds of their own, not the agent's preparing deadline (`OSTRO_ACCEPT_MS`) nor its start window
(`OSTRO_START_MS`): the attempt is running and renewed meanwhile. If the lease does run out, the agent kills the
attempt and reports nothing, as for any lease.

**An agent without storage** refuses, while preparing it and before any process is forked, an attempt that declares
an output by reference or carries an input by reference: on `Start` it fails as the platform's
(`infra: true`, with retry, "this agent has no object storage"). It follows from the assignment alone, so no task can
steer it, and another agent may have storage. With no process, the failure is reported at once. A URL request on such
an agent is refused on the connection.

**The spool** keeps a result's references across a restart of the agent, as it keeps every field of a result.

## Provisional

- **The checksum is the ETag.** Every store returns one for a single `PUT`; for that it is an MD5 of the bytes on the
  local store, but S3 does not promise that in general. The upgrade is a SHA-256 bound into the write URL
  (`x-amz-checksum-sha256`), which the store then checks and returns; it is not built. Single `PUT` only, no
  multipart upload. Marked `ponytail:` in `crates/agent/src/agent.rs`.
- **Values in storage are JSON for now**, as everything else the core holds (0007); the schema is JSON text.

## Rolling upgrades

- A standby of the version before reads everything a leader of this version writes: the kinds and fields are the
  same. During a rolling upgrade the same answer may be accepted by an old leader and refused by a new one.
- An agent of the version before ignores the new fields of `Work`: it hands out no URL and its runner refuses values
  by reference, as before.
- An agent of this version under a leader of the version before gets no declaration: it hands out no write URL (no
  output is declared by reference), refuses an answer with a schema, and passes inline answers on as before.

## Not built

TLS to the store (a proxy, or a TLS connector, is the deployment's), retention and garbage collection of stored
objects and versions, lineage records, references to objects outside the agent's bucket, a schema registry,
multipart upload, the checksum bound into the write URL, and the runner and SDK side (the next step).

## What a deployment must provide

A bucket with versioning enabled; a store that answers a `HEAD` with `x-amz-version-id`, `ETag` and `Content-Length`;
a store reachable over plain HTTP from the agents and from the task processes; clocks close enough to the store's for
its signature checks.

## Tests

- Core (`crates/core/tests/facts.rs`): every kind of mismatch is the task's failure without retry, naming the output;
  the declared outputs in any order are accepted; a schema at the bound is accepted and one byte over is refused with
  a retry; a late mismatching success changes nothing; the assignment carries the namespace and the declaration. The
  golden files are unchanged. The simulator's tasks answer as declared, or on purpose not, and its own model judges
  each answer; `scripts/sim_mutants.py` has a mutant that accepts a mismatching success.
- Agent, without a store: keys from hostile names, the settings' `Debug`, errors that name no value, the `HEAD` holding
  nothing of the task's answer, every answer but 404 being the platform's (no answer, 5xx, 400, 403, a 200 without a
  version), URL requests refused for an undeclared output,
  an inline output, an input that is not a reference and another attempt's output, the answer checked against the
  declaration, references kept by the spool, an agent without storage failing such an attempt as the platform's.
- Agent, with the store (`OSTRO_TEST_S3`, `OSTRO_TEST_S3_KEY`, `OSTRO_TEST_S3_SECRET`; skipped with a message without
  them, failed when `CI` is set): the versioning check; a write URL that works only for its key, its method and its
  fifteen minutes (signed in the past to test expiry); a read URL that reads only its version, a tampered `versionId`
  refused by the store; 404 as the task's; the store's 403 to a wrong secret as the platform's;
  `inv13_an_accepted_reference_reads_the_version_that_was_accepted` through the agent binary (a reference whose size
  and checksum match what was written, an overwrite, and a later attempt's read URL that still reads the first bytes;
  the secret in no line a task heard, no log line and no spooled file); the runner host started without the storage
  settings. CI runs the store (`rustfs/rustfs:1.0.1`) as a service of the `rust` job. The tests set buckets up with
  `curl --aws-sigv4` and an explicit `x-amz-content-sha256` header, seen to work with curl 8.7.1 and 7.88.1.

## Not measured

Nothing: the time a `HEAD` adds to a result, and the store's own rates, are open.
