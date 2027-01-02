# 0037. Secrets and connections for tasks

Status: accepted, 2027-01-02. Amends 0011, 0019, 0020, 0022, 0023 and 0025, each where it says so.

A flow moved from Airflow uses connections, and here it had nothing to use. An operator could put a password in a
variable of the agent, and then every task of that agent had it, and whatever a task printed of it was stored and shown.

## Decision

**A task declares the secrets it reads, by name.** `@task(secrets=["crm"])`, and in it `ostro.secret("crm")` gives the
text and `ostro.connection("crm")` the same text read as a connection. A name that is not declared raises a
`LookupError` that says to declare it. So a published flow says what it needs, and a task that reads another's secret by
mistake fails in its first test. 1 to 64 of `a-z`, `0-9`, `_` and `-`, beginning with a letter, no name twice, at most
32 for a task. The compiler checks that, and the core and the agent check it again: a name becomes a path and a
variable.

**A name is looked up in the namespace of the flow, always.** A flow cannot say another one. The namespace of a flow
that declares secrets is so checked as well: 1 to 250 letters, digits, `_`, `.` or `-`, which a directory and a
Kubernetes object can be called.

**A connection is a secret in a form that Airflow reads.** A URI or a JSON object, as in a variable `AIRFLOW_CONN_...`,
so an existing value moves as it is, and there is one store and one declaration. The rules are those of the Airflow Task
SDK that `python/pyproject.toml` pins. `python/oracle/connections.py` records what that code answers for a table of
made-up values, and `ostro.connection` is tested against the recording. Its `repr()` has neither the password nor
`extra`. Airflow's variables need nothing of their own either: they are secrets too. A configuration of a namespace that
has versions, for values that are no secrets, is still to come.

**The agent reads the values, and no server ever has one.** `OSTRO_SECRETS` says where:

| Value | Where | What to know |
| --- | --- | --- |
| not set | nowhere | no task that declares a secret is given to this agent: it waits for one with the setting, and the console names the setting |
| `env` | the agent's variable `OSTRO_SECRET_<NAMESPACE>__<NAME>`, upper case, `-` as `_` | no rotation without a restart of the agent. Under an init of the same user that was given the variables too, as `docker run --init` is, every task can read all of them in `/proc/1/environ` (0010). The agent warns of that at its start when its parent shows them |
| `file` | `OSTRO_SECRETS_DIR/<namespace>/<name>`, as Kubernetes mounts secrets as a volume | every task of the agent can read the directory, as it is the same user. The declaration protects against mistakes, not against a hostile task |
| `exec` | the program `OSTRO_SECRETS_EXEC`, an absolute path, run without a shell | any other store. What the program can reach a task can reach too, unless something else than the user tells them apart |

- `env`: two secrets can meet in one variable, as `crm-eu` and `crm_eu` do, or a namespace written in two cases. When
  the second of them is asked for, both are refused from then on. A name or a namespace with `__` or `--` in it, or a
  namespace that ends with `_` or `-`, is refused at once, as its variable could be read two ways. An agent sees only
  what it is asked for, so the first of two that meet is given until the second is asked for: where flows of several
  teams run, another source is the one to use.
- `file`: one line end at the end is left out. A link is followed only if it leads to the secret's own file through the
  directories that such a volume makes, whose names begin with `..`: never out of the directory, nor to another name or
  namespace in it. A file that is gone is looked for a second time, as a volume that is updated replaces its links.
- `exec`: `{"namespace", "names"}` on standard input, `{"secrets": {name: text}}` on standard output, without the names
  that it does not have. 10 s, or what the preparing deadline leaves if that is less (`OSTRO_ACCEPT_MS`, 8 s by
  default), and 1 MiB. It has answered once it has ended: what it started is not waited for, also if that holds the
  output open. It is in a process group of its own, which is killed with everything in it when the program has answered,
  is late, or its attempt is over; what left the group lives on. Its environment is what tasks get, without the agent's
  keys. What it writes to standard error is dropped, and a reason says how it ended and never what it printed.
- A value is at most 64 KiB and is text in UTF-8. So a task has at most 2 MiB, all in the one `start` line to its
  process.

**They are read while the attempt is prepared, for that attempt alone.** Nothing is kept for the next one, so a value
that was changed is used by the next attempt. The read runs beside the preparation and holds up no other attempt; eight
run at once and the others wait. A task that declares none is prepared as before. The values are in the agent's memory
only, are given to the task's process with `start` and to nobody before, and go with the attempt, also when it is
cancelled or given up before it began. An agent that was started again has none and needs none: it does not start while
a process of an earlier one lives, and reports the attempts that it finds as failed (0010).

- So a value can be as old as the time between its reading and `start`. That is bounded by the preparing deadline and
  the wait for `Start` after it: `OSTRO_ACCEPT_MS` and `OSTRO_START_MS`, 8 s and 10 s by default.
- The eight places are for what the agent starts or reads at once, not for threads that are stuck. Under `file` a disk
  that hangs keeps one thread of the agent for each attempt that asked it: the attempt is over at its deadline and gives
  its place back, and its thread waits on. Nothing bounds how many there are while the disk hangs.

**A store that is away is asked again while the attempt is prepared.** After 250 ms, then 500 ms, and then every second,
until the preparing deadline, for the failures that are the platform's and for no others. Between two tries an attempt
holds no place among the eight. Its reason then is the last error and how long it was asked:
`...; it was asked again for 8000 ms`.

- With the default deadline an attempt asks at 0, 0.25, 0.75 and 1.75 s and then every second, up to 10 times. Each
  try's own time comes on top. So it covers a store that is back about a second, and the time that one answer takes,
  before the 8 s are over. After that the attempt fails as the platform's, which is retried at once and at most three
  times for a task (0012). So the last time that a task asks is some 20 to 24 s after
  the first, and a store that is restarted in that time costs it nothing but the wait.
- It does not cover a longer outage: the task then fails for good. A pause between the three tries would, and is a
  change of the core for every failure of the platform.
- It costs the attempt's slot meanwhile, up to three times 8 s, and a wrong setting, as a program that always fails,
  shows that much later. Such a program is run up to 10 times for an attempt.

**Whose failure it is.**

| What | Whose | Tried again |
| --- | --- | --- |
| the store does not have the name; the value is too long, no text, no file, or a link that is not followed; the variable could be another secret's | the task's | no |
| the directory is not there or cannot be read; the program fails, is late or answers something else; and that is still so at the preparing deadline | the platform's | yes |
| such work came all the same to an agent where `OSTRO_SECRETS` is not set, or whose `ostro` package is from before this | the platform's | yes |

On a cluster where the feature `failure-cause` is not enabled every failure is the task's own and has no reason (0012),
those of this record too. A reason names the secret and the namespace and never a value.

**How it travels.** The flow's description has `secrets` for a task that declares any, and nothing for one that does
not, so every description, version and journal from before is byte for byte as it was. Older servers refuse a field that
they do not know, so there is a feature of the journal, `secrets`, and `put-flow` refuses such a flow until it is
enabled (0012). Work carries the names. An agent says the feature `secrets` (0025) where `OSTRO_SECRETS` is set, once
the runner host that connected to it says that it can take them (`{"host": {"protocol": 1, "features": ["secrets"]}}`),
and the leader gives such work to no other. A runner host from before this record would run the task and leave it to
find that something is missing, so the agent asks it for no process.

- **So the agents of a pool may differ in the setting**, as they do while it is rolled out. One that failed such work
  instead would at once be the least loaded again, and could take all three tries of a task that the agent beside it
  could have run (`a_task_with_secrets_waits_for_the_agent_of_its_pool_that_can_read_them`).
- Where no agent of the pool has it the task waits, and no run fails. The console says so and names `OSTRO_SECRETS`. The
  task goes out by itself once an agent has it.
- `python -m ostro run` has one worker, so a task would wait there for ever. It refuses a flow that declares secrets,
  before the core and the worker are started, if `OSTRO_SECRETS` is not set, and names the setting and the tasks.

**A command gets files.** `OSTRO_SECRETS_IN` names a directory in the attempt's own, mode 0700, with a file for each
secret, mode 0600, that holds the text and nothing after it. They are written after `start` and go with the attempt's
directory. Never in a variable: every process that the command starts would inherit it, and `/proc` shows it.

## What must not hold a value

The journal, the history, the spool, the logs of agents and servers, and every answer of a server.
`no_secret_of_a_task_is_in_anything_that_is_kept_or_answered` runs a flow that prints its secrets, raises them and
returns them, in Python and in a command, with every program at the log level `debug`, and then searches all of these.

**The agent replaces them, not the SDK.** What is looked for are the attempt's secrets and, of one that reads as a
connection, its password, in the spellings of the list below. In the log of the attempt and in the reason of a failure
each becomes `***`. In the agent, because it also holds for a command, for what a library
prints past Python's own streams, and for a process that ends in the middle of a word.

- **These spellings are looked for, and nothing else is:**
  - the text as it is, without spaces and line ends around it;
  - as JSON writes it, and that with every character outside ASCII as `\u....` in lower case, as Python's `json` does,
    or with `&`, `<` and `>` as `\u0026`, `\u003c` and `\u003e`, as Go's does;
  - with `\`, line ends and tabs escaped as Python's `repr()` does, and that with `'` as `\'`;
  - percent-encoded, all but letters, digits and `_.-~`, and that with `/` as it is, as Python's `quote()` leaves it,
    each in digits of upper and of lower case; and of a connection that is a URI, the password as it stands there.

  Not, for example: a space as `+`, other escapes of a URL or of JSON, base64, hexadecimal, or a part of a value. A task
  that writes a value in two pieces and has its log emptied between them leaves such a part.
- The agent and `ostro.connection` read a connection each with code of their own, and a text that only the SDK could
  read would have a password that the agent does not know. So the SDK refuses what the agent cannot read: JSON with `NaN`, a
  number like `1e400`, half a surrogate pair or more than 127 levels, and a password that is no text and no whole number
  of 64 bits. Airflow takes these. The recorded connections are tested on both sides.
- A chunk of a log ends where no value is cut in two, and the end of a log that is still being written is held back
  while it may be the beginning of one. So a value that is printed slowly or over the border of two chunks is found as
  well. A beginning of a value of 6 bytes or more at the very end of a log or a reason is replaced too: the runner cuts
  long reasons before the agent sees them. What a command's log says of why it failed is not cut.
- A program can empty the log while it runs, as a shell's `> /dev/stderr` does on Linux (0019), and fill it again past
  the place up to which it was sent before the agent looks. So the agent also reads what stands before that place, as
  much as the longest spelling is long: a value that lies across it is hidden whole, and one that may become that is
  waited for. And a chunk is sent only if the file still has the bytes that its end was chosen on.
- **A value of fewer than 6 characters is not looked for**: too much else of a log would be taken for it. The agent says
  so once for each such secret, with its name.
- **An output that holds a value fails the task**, and it is not retried. What a task returns is kept in the history for
  years, and replacing a part of it would hand the next task something that nobody returned. Names, schemas and every
  string and key in the JSON are looked at. What an output by reference holds is not: the agent never reads it.

**Where they still lie on the worker's disk.** The file of a running attempt's output, in `logs/` of the agent's
directory, is as the task wrote it, mode 0600, until the attempt is over and its log is stored; so is the file of an
agent without storage, `processes`, which every task of it shares, and with `OSTRO_KEEP_LOGS` the files stay. Three
more cases keep what a task printed:

- where an attempt's own file cannot be opened its output goes to `processes`, which is never removed;
- a log whose cursor was lost, as when the machine went down, is moved to `broken/` and stays there until somebody
  removes it (0019);
- logs that an earlier agent left stay where they are while the next one has no storage.

A command's `secrets/` lies there while it runs, and stays after a worker that was cut off until the next runner host
starts. With `OSTRO_AGENT_DIR` on a disk in memory none of it reaches a disk.

**An agent that finds the log of an earlier one sends no more of it** if the attempt declared secrets: it does not have
the values to look for. The stored log then ends with `[the agent ended before the rest of this log was sent: it was not
kept, as it may hold a secret]`, and the file is removed. The place up to which a log was sent is saved in a form that
makes an agent from before this record send nothing more either.

**The command `python -m ostro run` and the test kit show what a task prints as it is**, on the developer's own screen
and in the test's own process, which have the values anyway; reasons come from the agent and have `***`. The command
reads the settings of an agent and hands them to the worker alone. The kit takes `secrets={"crm": "..."}` and ignores
the settings, so that a test never reads a real one.

## What a process for each task cannot keep apart

All tasks of an agent run as one user (0010). The declaration and the lookup by namespace protect against mistakes, not
against a hostile task. Such a task can:

- read everything that the sources `env` under such an init and `file` have, and ask what `exec` asks where only the
  user is checked;
- read the secrets of a task that runs beside it: the files of a command, the memory of a process where the system lets
  one process of a user trace another, and what the other printed before it is stored;
- send its own secret out in a form that is not looked for: in another encoding, as base64 in the header of a request
  that it logs, in pieces, a line of a longer one by itself, or in an output by reference.

Only another user or a container for each task closes the first two. Nothing closes the third. Whoever may publish a
flow in a namespace can read its secrets.

## Not built

- A client for Vault: the next slice. Until then `exec` reaches it.
- `secrets` in the SDKs for Rust and Go. Their descriptions are valid as they are, and a command in any language reads
  the files.
- Rights over secrets by flow or by person, and a page of the console that lists the names a flow declares.
- TLS between agents and servers. No value travels there; the names do.
- A configuration of a namespace with versions.
- Looking for the other values of a connection than its password, as a key in `extra`. The whole text of the secret is
  found, and that part by itself is not. A token that must not be shown is better a secret of its own.

## Tried

On macOS, 2027-01-02: the suites named in `AGENTS.md` for the crates that this touches, and the test above against three
servers, a real agent, Postgres and a local object store. With the replacing in logs, the replacing in reasons or the
check of outputs taken out, that test fails. Not run there, as it needs Linux: the look at the parent's environment, of
which only the reading of its text is tested, and a shell's own `> /dev/stderr`, for which the test on macOS has a shell
that empties the file by its name. Not tried: a volume that Kubernetes itself mounted, which the tests
stand in for with the same links and directories.
