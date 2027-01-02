# 0026. A worker runs the code that a flow was published with

Status: accepted, 2026-12-31. Amends 0011: its section on importing modules stays true of a worker without the
setting.

`python -m ostro compile --code DIR` packs a flow's modules into one file, named by its SHA-256, and `put-flow` stores
it in the bucket as `code/{digest}`. The flow version's image is `code:sha256:{digest}`, and every assignment carries
it. A task process can import from such a file. This record is the part between: the agent fetches the file.

## Decision

**`OSTRO_CODE=yes` on an agent allows it. It is off by default, and each worker's own choice.** It needs the bucket's
settings (`OSTRO_S3_*`); without them, or with any value but `yes`, the agent does not start. Only with it does the
agent say the feature `code` (0025), so the leader gives packed code to no other agent. At start it also asks for a
key under `code/` that nobody wrote: any answer but 404 refuses the start, as keys that may not read there would look
like an outage for ever. A store that does not answer refuses it too, after a few tries, as it does for every agent
with a bucket: whatever supervises the agent starts it again.

**What moves is who decides what Python runs on a worker.** Without the setting it is whoever starts the worker: the
runner host is given its modules, from a directory that the operator mounted, and a flow only picks among their tasks.
With it, it is whoever may publish: a publisher runs any Python as the agent's user.

- Nobody is asked who they are. Whoever reaches the control port can publish (0008), and code runs once it is in the
  bucket too, so a publisher needs both.
- The second may come with the first task. A task runs as the agent's user and, on Linux, can read the bucket's keys in
  the environment of an init of that user that started the agent, though since 2027-01-02 no longer in the agent's own
  (0010). Whoever has run one task there can write code. It cannot take the place of
  another version's: the digest is checked, below. But it can store code of its own, for a flow that it then
  publishes.
- So this is for workers whose publishers are all trusted with everything the worker can reach. Before workers are
  shared there must be a sign-in for publishing, and code that is signed by who published it, which the agent checks
  against keys that no task can write. Neither is built.

**A task of packed code waits for its file and is then forked with it.** The attempt stays in `Preparing`, and the
leader hears nothing, until the file is there. It is fetched once for each digest, however many attempts wait for it,
and kept as `code/{digest}.zip` in the agent's directory, mode 0400 in a directory of mode 0700, written aside and
renamed. Eight digests are checked or fetched at once. The digest's form, 64 lower-case hex digits, is checked before
the text becomes a key or a path. At most 8 MiB are read, which is also the most that the compiler packs, and the
bytes are used only if their SHA-256 is the digest. The agent never opens the archive.

**The file is checked again before it is used**, as tasks run as the agent's user and one could replace it. Each time
attempts are to be forked, the agent reads the file and compares its size with the bound and its SHA-256 with the
digest; one check serves all the attempts that wait for that digest then. A file that is not right, or not a plain
file, is removed and fetched again, once. What this does not stop is a task that replaces the file between the check
and the import, which comes only after `Start`. Such a task can also end the agent or write results in its name
(0010): only another user for tasks closes that. For the same reason an agent empties `code/` when it starts, once no
process of the agent before is left.

**What the agent does with a Python task**, by the image of its version:

| Image | `OSTRO_CODE` | What the agent does |
| --- | --- | --- |
| packed code | `yes` | fetches it, forks with it, runs |
| packed code | not set | refuses it. A leader from before 0025 sends it, after a roll-back |
| begins with `code:` but names no digest | either | refuses it, naming the image |
| empty, from a leader that does not send it | either | runs what the host loaded: an empty image is not packed code, and to leave it alone would starve every flow that is not packed |
| any other | either | runs what the host loaded |

A command task runs a program of the worker's image, and the flow's code is nothing to it.

**Refused** means accepted, and failed on `Start` with nothing forked, as the platform's failure with a retry. The
run's author did nothing wrong, and the retry may reach a worker that can. It is bounded by the platform's budget, and
the console shows the reason. (Until the feature `failure-cause` is enabled the core charges the task's own retries
and keeps no reason: 0012.) The same is said when the bucket has nothing under the digest, more than code may have or
other bytes, and when this machine cannot keep the file.

**A store that is silent or failing costs the task nothing.** That is one that gives no answer in 5 s, or answers with
an error, a 403 for rotated keys too. The agent asks again half a second after each such try, for as long as an
attempt waits. At the preparing deadline (8 s) the attempt is dropped, unaccepted, as any that has no process by then,
and the leader assigns the task again. That is not bounded: while the store is away such a task goes round, its slot
taken and given back, and the agent's log says why.

**A process of packed code that is not ready by the preparing deadline is dropped too**, where one of a loaded module
fails as the task's (0010). There, code of the flow already runs while the process gets ready: its annotations. Of
packed code nothing runs before `Start`, and the store may have taken most of the 8 s. One trap is left: a process of
packed code that ends by itself before `Start` is still charged to the task, as any is, though nothing of the flow ran
in it.

**A runner host that says no protocol number is refused where the setting is on.** It may be from before packed code:
it would skip `code` and run a module of its own under the same entrypoint, and the run would succeed. Every host that
says a number (0025) knows `code`, so the number tells the two apart and did not have to be raised. A few builds
between them know `code` and say no number; they are refused too. The agent says in its log that the `ostro` package
is older than the setting needs, and has no room until there is a newer one.

**Ending an agent does not wait for a fetch.** The request is dropped with the agent, and the file is read, hashed and
written on a thread that the end of the agent does not wait for either. What was half written goes at the next start.

**The bound on open files stays as it was.** Each of the eight takes one descriptor: the connection of its request,
and after that the file. The part that is counted with a bucket was doubled for room, and they fit in that room, which
the compiler checks (`FILES_STORAGE` in `crates/agent/src/main.rs`). And each is started for an attempt that is not
forked yet, which holds none of the ten that are counted for it.

## Measured

What a check costs for the most that code may have, 8 MiB: 4.1 ms at p50 (4.24, 4.09 and 4.10 ms in three runs of 300
checks), 4.3 to 4.7 ms at p95, 12.8 ms at most. An Apple M4 Pro with macOS 27.3 and a load average of 7 to 9, release
build, the file in the system's cache; the thread that each check gets is in it. The command is `CODE_CHECKS=300 cargo
test -p ostro-agent --release --locked --bin ostro-agent -- --nocapture measure_checking`. It is off the loop that
renews leases, in the time a task takes to be prepared, and shared by attempts that come together, so it stays one
check each time and nothing is remembered between two. Not measured: a processor without instructions for SHA-256, a
file that has to come from the disk, and the fetch itself.

From the trigger to the task's result, the journal's `RunCreated` to its `TaskSucceeded`, for a flow of one task whose
module imports a helper of one line: packed code whose file the worker already has, and the same modules compiled with
`--image` and loaded by the runner host. The second has an agent and a pool of its own and another flow id, as a host
that has loaded the flow's modules refuses its packed code. One run at a time, the two ways in turn, ten runs each after
one that is not counted. The two sets taken last:

| Build | Packed code: median, slowest | Loaded by the host: median, slowest |
| --- | --- | --- |
| release | 198 ms, 683 ms | 178 ms, 460 ms |
| debug | 238 ms, 564 ms | 230 ms, 742 ms |

The same Apple M4 Pro (14 cores, 24 GiB) with macOS 27.3.1 and Python 3.12.13, Postgres 17.12 and RustFS 1.0.1 in
containers on it, a load average of 4.7 to 6.2. The machine was in use: just before and after these runs the disk was
moving 140 to 264 MB/s, reads and writes together. In each of the two sets the medians differ by less than the runs of
one way do among themselves.

**The figures do not hold still from set to set.** Seven sets were taken that day. All their runs are in
`docs/evidence/raw/published-code-starts.txt`, which also says how the first three were taken with an earlier form of
the test. Over the seven, the medians run from 181 to 528 ms for packed code and from 158.5 to 424 ms for the loaded
modules. Two others, taken with the same test as the table's, gave 528 against 424 ms in a release build and 343 against
323 ms in a debug build. Packed code had the higher median in all seven, by 8 to 104 ms.

A median here is the mean of the two middle values of ten; the `p50` that the test prints is the lower of the two. The
command is `CODE_RUNS=10 cargo test -p ostro-server --release --locked --test python -- --test-threads=1 --nocapture
published_code`, without `--release` for the debug build, with `TEST_DATABASE_URL`, `OSTRO_TEST_PYTHON`,
`OSTRO_TEST_S3`, `OSTRO_TEST_S3_KEY` and `OSTRO_TEST_S3_SECRET` set: without them the test skips and measures nothing.
Not measured: a cold bucket or the fetch itself, more than one machine, modules of any size or with imports besides the
SDK, runs under way together.

## Limits

- The files stay until the agent starts again: at most 8 MiB for each version that ran on the worker since.
- The runner host is started with libraries only. If it has itself loaded a module that the packed code brings, the
  task fails as its own and says so (`python/ostro/runner.py`).
- **A store that is away costs no retry, and has no bound.** Such a task is assigned again about every 10 s: two facts
  in the journal and one attempt number each time. It holds its slot and its limits nearly all the while. The console
  says only that it was sent to an agent which has not accepted it yet.
- **One worker that cannot reach the bucket can keep such tasks from one that can.** The leader picks the least loaded
  agent, and among equals by name, and an agent that drops everything is seldom loaded: with two idle agents a task
  went to the same one six times of six. The question at start catches keys that may not read, but not those that lose
  the right later, nor a network that fails later.
- **Up to 8 MiB must arrive within the 5 s of one request**: 13 Mbit/s for one, 107 for eight at once. On a slower
  link large code never arrives, each try begins anew, and it looks like an outage.
- **A disk that hangs while a file is looked at or written holds that digest until it answers, or the agent starts
  again**, and eight of them end packed code on that worker. Their attempts are dropped at the preparing deadline, and the log does not
  say that it was the disk. A task that puts a pipe in the file's place at the right moment does the same.
- An import for each attempt, where a loaded module is there already. What it takes by itself was not measured.
- The local stack (`compose.yaml`) does not set `OSTRO_CODE`: its workers still run the flows of a mounted directory.

## Checked by

In `crates/agent/tests/agent.rs`: the tests from `code_is_fetched_once_and_each_attempt_gets_its_versions` to the end
of the file. The last, `packed_flows_run_from_the_bucket_with_the_real_runner_host`, runs two versions of a flow that
the compiler packed, on a host that could import a third from its own path. What a store that refuses the agent's keys
and a disk that takes nothing do is in `crates/agent/src/code.rs`. That the store is asked at start is also in
`crates/agent/src/storage.rs`.

The whole way, with real servers and two real agents, is
`published_code_runs_from_compile_to_result_on_the_agent_that_allows_it` in `crates/server/tests/python.rs`: from
`compile --code` and `put-flow` to the result on the one agent that has the setting, while the console says before that
which feature is missing; then a changed module published under the running agents, and a run from before the publish
that still gives the first version's result. That test and the agent's suite also pass on Linux, in a container on the
same machine. Not run: a hung disk, a link too slow for the largest code, and
agents on other machines than the servers.
