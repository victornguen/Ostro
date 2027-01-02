# 0013. Outputs by reference: the agent hands out storage URLs and builds references from what storage says

Status: accepted, 2026-12-20. The points marked provisional below are not yet confirmed by the owner.

The data plane. An attempt can get a write URL for an output it declared by reference and a read URL for an input it
was given by reference, and the reference its agent reports is built from the store's own answer. The runner uses
them: a value declared `Ref[...]` goes from one Python task to the next through storage, checked structurally against
the reader's type and pinned to the version the writer's attempt wrote ("The runner's side" below).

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
byte, both pairs. What changes without a gate are *decisions*. A leader of this version refuses a success that a
leader of the version before accepted, and records `TaskFailed` where that one recorded `TaskSucceeded`; it records
nothing where that one recorded a late `TaskSucceeded` of a suspected attempt; and it records no retry where that one
recorded one for a success both too large and undeclared. Both journals are well formed and every node folds both
alike. A promise made for a node whose feature is off is therefore about
the kinds and fields it writes, not about which facts its decisions record (0012 is corrected to say so).

**The agent signs storage requests itself.** AWS Signature Version 4: query-string presigning for the URLs it hands
out, header signing for its own requests, built on the `hmac` and `sha2` crates and `hyper`, all already in the tree
(no package was added to `Cargo.lock`). No storage SDK. Path-style addressing, `{endpoint}/{bucket}/{key}`. Plain
HTTP: the endpoint must be `http://HOST[:PORT]`. The store accepting the agent's signatures is the authority for the
signing code (the store tests below). One fixed vector is kept, in `crates/blob/tests/fixtures`: a request that the test
store accepted, its key id and signature replaced by those of a made-up key and secret. It is not the published example,
which could not be fetched when this was built.

**Settings.** `OSTRO_S3_ENDPOINT`, `OSTRO_S3_BUCKET`, `OSTRO_S3_REGION`, `OSTRO_S3_KEY`, `OSTRO_S3_SECRET`: all or
none. An agent without them works as before. An error names a setting, never its value. The key and the secret are
held in a type whose `Debug` prints nothing. The secret is never given to a task process, logged at any level, put in
an error, spooled, or sent: the runner host, and so every task process it forks, is started without any of the five
variables. But a task runs as the agent's user. Since 2027-01-02 the agent hides its environment from that user's
other processes on Linux
(`a_task_of_the_agents_user_cannot_read_the_storage_secret_from_the_agent_on_linux`), but an init of the same user that
started the agent with the same variables still shows the secret (0010). There the scope of a URL holds only against a
task that does not look. It is closed only by running tasks as another user, which is not built. The access key id is
not secret: SigV4 puts it in every presigned URL (`X-Amz-Credential`), so a task sees it there.

**The bucket must keep versions, and a missing key must answer 404.** Without versions "the accepted version cannot
change" is false. When storage is set, the agent asks `GET /{bucket}?versioning` once at start and refuses to start
unless it answers `Enabled` (it also refuses when the store cannot be asked, or refuses its keys). It then sends a
`HEAD` of a random key under `artifacts/` and refuses to start unless the store answers 404: on S3, a caller that may
not list the bucket gets 403 for a missing object, and an output a task never wrote would then count as the
platform's failure. For a 4xx the error says the keys must be allowed to tell a missing object from a forbidden one;
no answer or a 5xx is reported as an outage, and a 2xx as a key that should not exist.

**Keys.** The output of an attempt is stored at
`artifacts/{namespace}/{flow}/{run}/{task}/{attempt}-{nonce}/{output}`: `run` the run id, `attempt` the attempt
number, `nonce` the token's nonce in decimal, the others names from the flow. The nonce is there because the
reference is built from the newest version under the attempt's key, which is sound only if no other attempt can ever
hold that key: the attempt number alone repeats if the journal ever loses an acknowledged write, the nonce does not.
Nothing but the agent builds a key, and nothing parses one: a read URL is signed for the key of the input's `uri`.
The IR allows any text in these names, so each is percent-encoded into one segment (every byte but
`A-Z a-z 0-9 - _ . ~`): `a/b` is `a%2Fb`, and no name can add a segment or leave the prefix. The URL path encodes the
key once more, so a `%` of the key is sent as `%25`. An empty name, `.` and `..` cannot be a segment: a version with an
output by reference whose namespace, flow id, task id or output name is one of them is refused when it is put, and so
is a task that declares an output name twice (`Flow::check_outputs`, at `PutFlow` only, so that a version put before
still folds). A key over 1,024 bytes is not taken by a store: such a name makes the request fail at the agent, as the
task's failure; the compiler's names (at most 250 bytes each, none encoded) never come near it. A name is never
cleaned into another.

**URLs on demand, for 15 minutes.** A task process asks on its own connection, while its code runs (after `start`,
before it answers), one URL per request. The lines, in the style of the runner protocol (0011):

| From | To | Line |
| --- | --- | --- |
| task | agent | `{"write_url": {"output": NAME}}` |
| agent | task | `{"write_url": {"output": NAME, "url": URL}}`, a `PUT` of that output's key |
| task | agent | `{"read_url": {"input": NAME}}` |
| agent | task | `{"read_url": {"input": NAME, "url": URL}}`, a `GET` of the input's pinned `versionId` |
| agent | task | `{"refused": {"reason": TEXT}}`, for anything else, a request with other fields included |
| task | agent | `{"result": {"outputs": [{"name": NAME, "schema": JSON}, {"name": NAME, "value": JSON}]}}` |

A write URL is given only for an output of this attempt declared by reference, a read URL only for an input of this
attempt passed by reference, in the agent's bucket and naming a version. Anything else is refused on the connection,
and the task may go on and fail by itself; it is never answered with a URL close to what was asked. A task cannot name
a version: a request whose object holds any other field is refused. Answered are exactly the lines
`{"write_url": {...}}` and `{"read_url": {...}}` with a JSON object, of at most `LONGEST_LINE` (1 MiB), on the
attempt's connection while the attempt is not ending, whose answer fits the queue below. Any other line, such as
`{"write_url": 5}` or one with a second top-level key, does not parse and is skipped with a warning, as every unknown
line is, and so is a longer line; a request to an attempt being ended gets no answer, and neither does one whose
answer does not fit: it fails the attempt. At most 4,096 lines may wait for a task connection to read them; a task
that asks past that without reading fails as its own. While it runs: at once and without retry, since the same code
would ask the same way again. Before `Start`: on `Start` and with a retry, since every refusal while the runner
prepares the attempt (an entrypoint that cannot be loaded, a process that ended, one not ready in time) is told on
`Start` with a retry, through one path; a report before `Start` would be dropped by a core that holds the attempt as
only assigned, and have it assigned again for free. A flood before the attempt's process is identified waits,
unaccepted, for the agent's lookup of that process: found, the failure is reported only once it is gone; not found,
not readable or not answered by the preparing deadline, the attempt fails on `Start` all the same. A process that a
late lookup still finds before `Start` is ended before the failure is told; one never found is not ended (0010, known
gaps). A `start` line that does not fit fails the attempt as a flood while it runs does. A URL is a credential for 15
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
platform causes in the agent's own requests spends a task's retries. The agent's `HEAD` carries nothing that came from
the task, so only "nothing is there" can be the task's:

| The store's answer to the `HEAD` | Outcome |
| --- | --- |
| 200 with a version, an ETag and a size | the success, with the reference |
| 404 | the task's failure, without retry: `output `x` was not written` |
| no answer or 5xx, on each of 5 tries (see below) | the platform's (`infra: true`), naming the last status |
| any other status, such as 400 or 403 (one try) | the platform's (`infra: true`), naming the status |
| 200 without a version (or with version `null`), an ETag or a size | the platform's (`infra: true`) |

No answer and 5xx are tried 5 times, with pauses of 0.25, 0.5, 1 and 2 s and 5 s per try: at most about 29 s for one
output. The outputs of an answer are asked about one after another, all within one bound of 30 s; past it the attempt
is the platform's failure. A 4xx is not tried again: what causes it (keys, clock, policy) does not change within
seconds. A rotated key or a skewed clock therefore fails attempts as the platform's, with retry, and spends none of
the task's own. The agent signs its own requests and its URLs with one clock.

The bound is its own, not the agent's preparing deadline (`OSTRO_ACCEPT_MS`) nor its start window (`OSTRO_START_MS`):
the attempt is running and renewed meanwhile. If the lease does run out, the agent kills the attempt and reports
nothing, as for any lease. A stop (`SIGTERM`) does not wait for storage: it ends every attempt at once, as before,
so a kill still completes within the kill-after of the stop and of a lease's end. An answer storage is still being
asked about is lost then: the next agent reports the attempt as the platform's failure ("its agent ended while it
ran"), and the task runs again, its side effects with it. Waiting for storage at a stop would hold every other
attempt's kill and every renewal; keeping the loop running for such attempts alone is the upgrade, if a stop during
a store fault becomes common.

The task's own `PUT` or `GET` through a URL is the task's: a store outage or a skewed clock there fails the task, with
a retry, and spends its own retries (see the runner's side).

**An agent without storage**, neither a bucket nor the files below, refuses, while preparing it and before any process
is forked, an attempt that declares an output by reference or carries an input by reference: on `Start` it fails as the
platform's (`infra: true`, with retry, "this agent has no object storage"). It follows from the assignment alone, so no
task can steer it. The core does not route by storage, and an idle agent that refuses is the least loaded again at
once, so the retry usually comes back to it: every agent of a pool that runs flows with values by reference must have
storage (routing by what an agent can do is for later). With no process, the failure is reported at once. A URL request
on such an agent is refused on the connection.

**Values as files, for a run on one machine.** An agent with `OSTRO_LOCAL_STORAGE=yes` and none of the `OSTRO_S3_*`
settings takes such attempts and keeps the objects in `objects/` of its own directory, which only its user may enter.
It is for a program that starts an agent of its own for one run (0019, "Kept on the worker"). The setting next to any
of `OSTRO_S3_*` is refused at start. Declarations, keys, the lines above, the checks of an answer and whose failure a
problem is stay as they are, for they are the same code. The difference is in two places: the agent hands out a `file:`
URL and asks the file system instead of the store, and the runner opens a file instead of a connection.

- An object is written at `{hash}`, the SHA-256 of its key, since a key may be longer than a file's name. The runner
  writes `{hash}.part` and renames it once it is whole.
- When the task has answered, the agent renames the file to `{hash}.{version}`, the version being the time it was last
  written, in nanoseconds. A read URL names that file. What the write URL still writes afterwards is another file, as it
  is another version in a bucket. A link or a directory in the file's place counts as nothing written.
- The reference has `uri` = `local://` and the key, `version_id` = the version and `checksum` = `etag:{version}-{size}`.
  A reference of a bucket is refused there, and one of these by an agent with a bucket.
- An error of the disk is the platform's when the agent asks (told by its kind) and the task's own, with a retry, when
  the runner reads or writes (told by its type). Neither says a path. The runner does not try again.

What it does not give, and a bucket does:

- **A URL is a path.** Nothing limits it to one object, one method or 15 minutes, and a task that looks for the files of
  others finds them.
- **An accepted object can be changed**, by a process that writes to its file by the path. A reader notices only another
  size. No URL that the agent hands out for writing leads to it. A writer that is still at it after the task has
  answered can change it in two more ways: through a descriptor that it held open over the agent's rename, and by an
  upload that lands between the agent's look at the file and the rename, which is accepted under the size and version of
  the one before.
- **`checksum` is no digest of the bytes.** It is an opaque tag; no reader checks a checksum, a bucket's either. A
  command that reads the `uri` by itself, or takes the checksum for an MD5, works with a bucket and not here.
- **No network**: no outage, slow store, expired URL or skewed clock, and none of the failures and retries they cause,
  nor a store's limit on one `PUT`; but a disk that hangs while the agent asks holds up the end of the agent, which
  whoever started it then has to kill.
- **One worker.** Another worker that gets the task that reads a value finds no file, and the task fails with "status
  404".
- **Nothing removes the values**, those of failed attempts included. Whoever started the agent removes its directory.

**The spool** keeps a result's references across a restart of the agent, as it keeps every field of a result.

**The runner's side.** A value is stored as JSON, each value encoded as it is inline: a `Table[Row]` as JSON lines, one
row object per line, each ended by a newline; anything else as one JSON document. The schema a task answers is
`{"codec": "jsonl" | "json", "type": DESCRIPTOR}`, with the descriptor of the declared type as the compiler writes it.

- An output declared `Ref[T]`: its schema is known from the annotation, so one over `SCHEMA_MAX` fails the task
  without retry before its code runs. After the function returns, the value is checked against `T` as an inline value
  is and written to an unnamed temporary file (a table row by row: the function may return any iterable of rows, which
  is consumed once and never held whole), so the file is gone however the process ends. Then the task asks for the
  write URL and `PUT`s the file with `Host` and `Content-Length` only, and answers the output's name and schema.
- An input passed by reference: before the function runs, its stored schema is parsed and checked against the
  parameter's type with the compiler's own structural check (a writer's extra column passes); a schema that does not
  parse, a codec the runner does not read, or a type the parameter does not accept fails the task without retry,
  naming the input and the difference, before anything is read. Every input is checked before any is read. Then the
  task asks for the read URL and `GET`s it before the function runs; if a later input fails, the tables already
  opened are closed. A non-table value is read and decoded whole; a table is handed to the function as an iterator of
  rows decoded from the response as it is iterated, so it can be read once. A row that does not fit fails the task
  without retry. A body whose length is not the reference's `size` fails it with a retry: one cut short (a store that
  closed early), or one longer. Neither read takes more than `size + 1` bytes of the body, so a longer one fails as
  soon as a byte past `size` arrives; the rows wholly within `size` have reached the function by then, none past it.
  Both are the runner's verdict, which stands even if the function caught what was raised.
- One request at a time on the connection, each answered before the next is sent, and none before `start`. A `refused`
  answer, or a line the runner does not know while it waits (an agent of another version), fails the task without
  retry; no answer within 60 s fails it with a retry. A storage call has a 300 s socket timeout; no answer or a 5xx is
  tried 3 times with the same URL (pauses of 0.5 and 1 s), and then, or at once for any other status, the attempt fails
  as the task's own with a retry: nothing a task process says may be the platform's (0012). An upload is tried again
  without running the function again. The socket timeout bounds a store that goes silent, not one that answers
  slowly: only the task's own timeout bounds that, and nothing does for a task without one. A URL that cannot be
  parsed (a bad host or port) fails at once, the same way, told by the error's type; a refused connection, a host
  that does not resolve, or a URL the request line refuses (one with a space) counts as no answer and is tried 3 times.
- A URL is a credential: no failure reason, exception message or log line of the runner holds one or its query. A
  storage failure is told as the status, or "no answer" with the error's type, and the output's or input's name. The
  runner's tests check the reasons and everything the task processes write to stdout and stderr, on write and on read,
  for a 403, a 5xx, a reset, a line that is no HTTP status, a store that never answers, and URLs that cannot be used,
  one of them with a space, whose error message quotes the whole URL.
- To a type checker `Ref[T]` is `T` (a type alias) and `Table[Row]` is a protocol for an iterable of `Row`, so a task
  returns a generator or a list of rows, and iterates its input's rows, without a cast; a wrong return is still an
  error to it. At run time both only describe the value, as before.
- A ref given for a parameter not declared `Ref[...]`, a value given inline for one that is, and an inline `Table`
  fail the task without retry. The compiler already refuses such edges in a flow it compiles.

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
  by reference, as before. A runner of this version under such an agent gets no answer to its URL request (the agent
  skips the line), so the attempt fails, with a retry, after 60 s.
- An agent of this version under a leader of the version before gets no declaration: it hands out no write URL (no
  output is declared by reference), refuses an answer with a schema, and passes inline answers on as before.

## Not built

TLS to the store (a proxy, or a TLS connector, is the deployment's), retention and garbage collection of stored
objects and versions, lineage records, references to objects outside the agent's bucket, a schema registry,
multipart upload, the checksum bound into the write URL, a check of the bytes a task reads against the reference's
checksum (only their count is checked), and a codec other than JSON.

## What a deployment must provide

- A bucket with versioning enabled, and no lifecycle rule that expires noncurrent versions under `artifacts/`: an
  accepted reference pins a version that a later write makes noncurrent.
- Keys for the agent that may list the bucket, get its versioning, put and get objects, and get an object's version
  (on S3: `s3:ListBucket`, `s3:GetBucketVersioning`, `s3:PutObject`, `s3:GetObject`, `s3:GetObjectVersion`). Without
  the first, a missing key answers 403 and the agent does not start; without the last, every read URL fails.
- A store that answers a `HEAD` with `x-amz-version-id`, `ETag` and `Content-Length`, and reads its own writes: a
  `HEAD` right after a `PUT` must see it, or a written output counts as not written, the task's failure.
- A store that refuses unsigned `x-amz-*` headers on a presigned request (the local store does): otherwise a task
  could write with, say, its own encryption key, the agent's `HEAD` would then fail, and that is the platform's.
- A store reachable over plain HTTP from the agents and from the task processes; clocks close enough to the store's
  for its signature checks.
- Storage on every agent of a pool that runs flows with values by reference.

## Tests

- Core (`crates/core/tests/facts.rs`): every kind of mismatch is the task's failure without retry, naming the output;
  the declared outputs in any order are accepted; a schema at the bound is accepted and one byte over is refused with
  a retry; a late mismatching success changes nothing; the assignment carries the namespace and the declaration. The
  golden files are unchanged. The simulator's tasks answer as declared, or on purpose not, and its own model judges
  each answer; `scripts/sim_mutants.py` has a mutant that accepts a mismatching success.
- Core, at put: a task that declares an output twice, and a name that cannot be a key segment where an output is by
  reference, are refused; such a version is still read back.
- Agent, without a store: keys from hostile names, the settings' `Debug`, errors that name no value, the `HEAD` holding
  nothing of the task's answer (through the agent's own check and build), every answer but 404 being the platform's
  (no answer, 5xx, 400, 403, a 200 without a version), one bound for all of an answer's outputs, a start refused where
  a missing key answers 403, URL requests refused for an undeclared output, an inline output, an input that is not a
  reference, another attempt's output, after the answer and with other fields, a task that asks without reading, the
  answer checked against the declaration, references kept by the spool, an agent without storage failing such an
  attempt as the platform's, a task that floods its queue before `Start` failing on `Start` (through the agent binary
  too, with its process identified before the flood and after it), a refusal before the process is identified (a
  flood, a closed connection, a broken entrypoint, a child that exited before it connected) held until the lookup
  finds the process and reported once it is gone, or refused without it when the lookup finds none, fails or is
  late, and taking a process the late lookup still finds, with or without a `Start`; the first refusal kept against a
  later `ready` or `broken`, and a refusal after `ready` kept; a process found after its attempt was dropped,
  abandoned, killed or stopped ended with nothing told of it; a `start` line that does not fit failing the task, and
  a stop while storage is asked ending every attempt at once.
- Agent, with the store (`OSTRO_TEST_S3`, `OSTRO_TEST_S3_KEY`, `OSTRO_TEST_S3_SECRET`; skipped with a message without
  them, failed when `CI` is set): the versioning check; a write URL that works only for its key, its method and its
  fifteen minutes (signed in the past to test expiry); a read URL that reads only its version, a tampered `versionId`
  refused by the store; 404 as the task's, and as the answer for a key no one wrote; the store's 403 to a wrong secret
  as the platform's; `inv13_an_accepted_reference_reads_the_version_that_was_accepted` through the agent binary (a
  reference whose size and checksum match what was written, an overwrite, and a later attempt's read URL that still
  reads the first bytes; the secret in no line a task heard, no log line and no spooled file); the runner host
  started without the storage settings; on Linux, the known gap above. CI runs the store (`rustfs/rustfs:1.0.1`) as
  a service of the `rust` job, and waits until it refuses an anonymous request. The tests set buckets up with
  `curl --aws-sigv4` and an explicit `x-amz-content-sha256` header, seen to work with curl 8.7.1 and 7.88.1.
- Values as files, without a store: the file, its version, size and tag, an accepted object that a second write leaves
  as it was, nothing, a link or a directory in its place, a directory that cannot be used, paths with characters that
  mean something in a URL, and the refusals above for both kinds of storage. With the real runner
  (`OSTRO_TEST_PYTHON`), `with_local_storage_a_table_passes_between_tasks_and_logs_are_kept` and
  `a_local_object_that_is_gone_or_written_over_fails_its_reader_as_the_tasks_own_with_retry`. In the runner's own tests,
  one table of cases is run through the stand-in store and through files, and the answers must be equal, reasons
  included.
- Runner (`python/tests/test_runner.py`, the real runner host with the test as the agent and a stand-in store from the
  standard library): a table and a non-table value written and read back, the upload's headers, a narrower reader, a
  reader needing a column the writer lacks failing before its code runs and before anything is asked, unknown codecs
  and schemas that do not parse, a schema over the bound, refusals on write and on read, lines the runner does not
  know, a 5xx tried again with the same URL without running the code again, 503s and 403 and 404 failing with a retry
  and no URL in the reason, a store and an agent that never answer (the waits shortened by
  `tests/flows/runner_short.py`), a body cut short, a row that does not fit even when the task catches it, a returned
  row that does not fit, no temporary file left on success or failure, and one request at a time.
- End to end, through three servers, the agent binary, the runner and the store
  (`inv13_a_table_passes_by_reference_and_the_reader_gets_the_accepted_version` in `crates/server/tests/python.rs`,
  with the store variables as above): the journal's reference equals what the store answers and holds none of the
  rows; the reader, held back by a limit while the test overwrites the object, returns the count and digest of the
  version that was accepted; a reader whose deployed code needs a column the writer lacks fails without retry, naming
  the column, without running; no log and no fact holds a signed URL or the secret.

## Not measured

Nothing: the time a `HEAD` adds to a result, and the store's own rates, are open.
