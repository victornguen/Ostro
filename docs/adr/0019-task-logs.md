# 0019. Each attempt's output is a log of its own in object storage

Status: accepted, 2026-12-27; amended by 0037, for tasks that declare secrets.

What tasks printed went to one file per agent, which the runner host and all its tasks shared (0010). Lines of
different tasks were mixed in it, it grew without a bound, and it could be read only on the worker. A person who looks
at a failed task needs what that attempt printed, also while it runs, from any server and after the worker is gone.

## Decision

This holds for an agent with the `OSTRO_S3_*` settings. Without them no attempt gets a file, and output goes to the
shared one as before, unless the agent keeps logs ("Kept on the worker" below).

**A file for each attempt, held by a lock.** `fork` names a file `logs/{run}_{task}_{attempt}_{nonce}` in the agent's
directory. The task's process, before any user code, opens it, locks it (`flock`) without waiting and makes it its
stdout and stderr, and holds no other descriptor of it. The lock is what the shared file had, and has the same
purpose: an agent starts only once no process of an earlier agent is left (invariant 9), and a process that no process
table ties to the agent is still found by the output it holds. The lock belongs to the open file, so every subprocess
that inherits a stream holds it too. The process locks its own file while it still holds the shared one, and the agent
asks for the shared one first, so there is no moment at which a process holds neither. An agent waits for these locks
whether or not it has storage settings itself, since the one before it may have had them.

A file and not a pipe: a pipe would tie the task to its agent, block the task when nobody reads, and lose what is in
it when the agent dies.

A process that cannot open or lock its file, or finds it removed once it has the lock, says so in the shared one and
writes there, under the lock it has. The attempt runs all the same.

**What is in it.** All that the process and its subprocesses write to stdout and stderr. For a failure, the traceback,
before the failure is told; for an input whose rows do not fit, at least the reason. What `logging` is told from INFO
up, with time, level and logger, if no module of the flow has given the root logger a handler. That is set up before
the task's function is called: there `logging.basicConfig` does nothing without `force=True`, and a level that a
module gave the root logger without a handler is replaced by INFO.

**Objects.** The agent sends the file as it grows:

| Key | Holds |
| --- | --- |
| `logs/{namespace}/{flow}/{run}/{task}/{attempt}/{n}` | chunk `n`, six digits from `000000` |
| `logs/{namespace}/{flow}/{run}/{task}/{attempt}/end` | `{"chunks": n, "bytes": b, "cut": false}` |

- Names are encoded as those of `artifacts/` (0013). There is no nonce in the key: a reader knows the rest from the
  journal or the run history and needs no listing, and an attempt number is committed once.
- A chunk is at most 256 KiB (`LOG_CHUNK`) and ends at a line's end if its range has one. It goes when that much is
  unsent, or 2 s after the oldest unsent byte (`OSTRO_LOG_FLUSH_MS`; five times that once the attempt is older than 10
  minutes), or once the attempt is over. A chunk is never empty.
- Chunks are stored strictly in order, so chunk `n` is there only if all before it are. `end` comes last, once no
  process of the attempt is known to be left and every chunk is stored. It is there for an attempt that printed
  nothing, or that was given up before it started, too: with 0 chunks.
- 16 MiB of an attempt are kept (`MOST_LOG_BYTES`). Then one more chunk holds a line that says that the log is longer
  and the rest was not kept, and `cut` is true. `chunks` and `bytes` count what is stored, that line included.

**A chunk's range is in a file before it is sent.** A cursor file next to the log holds the attempt's place in the
key, how much is stored, and where the next chunk ends. It is written, to a side file that is then renamed, before the
chunk goes. A try that failed may have stored the chunk all the same, so every later one sends the same bytes.

**What is stored under a number does not change**, but for one case ("A late request" below). For each log that an
earlier agent left, the next one first asks the store for `end`, then for the chunks after those that the cursor
counts. It counts what it finds and goes on after it. So an agent that is killed neither loses output nor doubles it
(`a_chunk_sent_by_an_agent_that_died_is_not_sent_again`).

Neither the cursor nor the log is synced to the disk. A sync of the cursor alone would protect nothing: when the
machine itself goes down, the bytes it speaks of may be missing from the log. So a crash of the machine may cost the
end of a log, and nothing else: what is stored stays, what is still in the file after it follows, and `end` comes as
ever, unless the cursor is lost or torn ("A log without a cursor" below). A file shorter than what was sent of it has
lost its end, and is not read from its beginning (`what_is_stored_never_changes_after_the_machine_went_down`). `end`
does not say that something is missing, as the agent cannot know what the file held.

Syncing each chunk's range was tried, at 100 short tasks per second for 30 s with one agent of capacity 200
([what task logs cost](../evidence/task-logs-cost.md) has the method, every run and which build it is of). Synced one at
a time, the logs fell behind: 1,220 of 3,000 were still waiting when the run was over. Synced up to 8 at once, the
syncs held up those that starts wait for (0014): the median from `TaskReady` to `TaskRunning` was 1,000 ms, and 4,708 ms
with a store in memory, one run each. On Linux, where a sync costs something else, this was not measured.

**No attempt waits for it.** Files are read and sent on a thread of the agent's own for it, with a runtime of its own,
for at most 8 logs at once. At most 6 of these places go to attempts that are over, so a log that is followed live does
not wait behind a backlog of finished ones (`a_running_tasks_log_goes_before_a_backlog`). A store that is away is asked
again after a pause that grows from 250 ms to 30 s, for any fault. The agent's own log says so at most once a minute
for all logs together, with how many wait, and once when the store answers and no request fails any more. Meanwhile the
logs stay on disk and no chunk is kept in memory. Attempts start, end and report as ever. A stop does not wait for the
store either. The next agent on the directory ships what is left, and one without storage settings leaves it where it
is and says so. Once `end` is stored the cursor says so, and then the file and its cursor go.

**It uses few of the machine's local ports.** A connection that this side closes holds its port for a while after, 30 s
on macOS and 60 s on Linux, and a log takes two requests or more. With a connection for each request, a backlog of 5,000
logs used up all 16,384 ports of the machine it was measured on
([what task logs cost](../evidence/task-logs-cost.md)). A task's upload to the same store, or the agent's question what
it stored, can then fail for want of a port, and with it the attempt. So the client keeps its connections
(`ostro_blob::Storage`): a request goes out on one that an earlier request left. At most 8 wait for the next request,
none for longer than 10 s. A GET, HEAD or PUT whose kept connection turns out to be closed goes out once more on a new
one, within the same 5 s; sent twice, these do what they do sent once. The logs have a client of their own, since a
connection stands still while the thread that drives it does, and so 8 connections at most at a time. While a backlog of
600 logs goes out, with the store gone for a moment in the middle, a task's upload succeeds and there are 21 connections
at most (`a_backlog_takes_few_connections_and_an_upload_beside_it_succeeds`).

**The rest is shared**: the worker's processors, disk and network, and the store. An upload beside a backlog gets the
part of them that the backlog leaves. How much that is on a slow link was not measured, and an upload that finds too
little fails as it does on any slow link.

**Log bytes go nowhere else.** Not into the journal, not into what agents and servers say to each other, and into no
node's state. A server holds a part of a log only while it answers a call for it.

## Reading

`GetTaskLog` of the console's service gives a part of one attempt's log. It reads the chunks from object storage, so
any server answers, the leader is not asked and nothing is relayed: a log that is followed is the same call made again.
`console.proto` says what is answered and refused.

**The attempt is looked up first, as a task's data is (0017):** in the node's state, else in history. One thing
differs. A node also answers for an ended run whose tasks it still keeps, since all that finding a log takes is kept
there, where a task's values are not. So the last lines of a log that is followed do not wait for history to read that
the run ended, and a server without history has them. An attempt above the task's count of attempts is NOT_FOUND; from
history that count is one row. The node's turn is given back before the store is asked.

**The store is asked for `end` first.** Then chunks are read one after another: forward from `from`, or back from
`before` or from the newest, so that what was read is always a run of chunks without a hole. With `end` the newest is
known. Without it, it is searched for: since chunk `n` is there only if all before it are, numbers that double are
asked for and the gap is then halved, 24 requests at most. That finds it in a log of up to 4,094 chunks. Of a longer
one the answer is from before the newest, and `from` walks on from there.

**An answer is bounded** to whole chunks, 1 MiB and 64 of them. The count is there because a task that prints now and
then leaves a chunk every 2 to 10 s, and a MiB of those is thousands of requests. The reads share the two places for
reads of the store with `GetSource` (0018) and have 3 s for the wait and all of them together; what was read when they
are up, or when a later chunk cannot be read, is the answer.

**What is stored is not believed.** It comes from a worker. `end` is read up to 1 KiB and must have numbers that one
log can have, a chunk is read up to 257 KiB, and a chunk that `end` counts must be there: otherwise DATA_LOSS. The bytes
of a chunk are passed on as they are.

The agent and the server build the keys with the same code (`ostro_blob::log_key`, `log_chunk`, `LOG_END`) and take
the sizes of a chunk and of a log from there, and the test with a real task reads through the server what the agent
stored.

## A process that outlives its attempt

It may still hold the file and write to it. The log is what was in the file when the attempt was over: `end` is
written then, and what the process writes later is not kept. The file stays, with its lock, until the process is gone,
because the lock is how the next agent knows of it. The agent looks every 10 s (five times the flush time) and then
removes the file (`a_log_that_a_process_still_holds_ends_and_its_file_stays_until_it_is_let_go`). Waiting for the
process instead would leave the logs of tasks that start daemons without an end, and a reader waiting.

## Kept on the worker

An agent without the `OSTRO_S3_*` settings and with `OSTRO_KEEP_LOGS=yes` gives each attempt its file all the same and
never removes it. This, `OSTRO_STOP_WITH_STDIN` and `OSTRO_LOCAL_STORAGE` are for a program that starts an agent of its
own for one run on a developer's machine, reads these files and stops the agent by closing its standard input.

- The name and the lock are those above: `logs/{run}_{task}_{attempt}_{nonce}` in the agent's directory, the four
  numbers of the token in the journal's `TaskAssigned` (the task is its position in its flow). There is no cursor beside
  it. An attempt that is refused outright has none, and the task's process creates the file, so it is not there yet at
  the assignment.
- It is whole once the agent has told how the attempt ended, since it ends the attempt's processes first
  (`a_command_tasks_output_is_in_its_kept_file_which_is_whole_once_the_result_is_told`). Where the core ends an
  attempt without the agent's word (a lease that ran out), only once the agent has exited. A process that the agent
  does not find (0010) can write after either.
- Nothing bounds a file: the 16 MiB are of what is stored.
- A later agent with the setting leaves the files where they are. One without it treats them as any log without a
  cursor: the empty ones are removed, the others moved to `broken/`. A directory is meant to be used once.
- With object storage the setting is refused at start: a stored log is removed, and whoever asked for files that stay
  would not find them.
- `OSTRO_LOCAL_STORAGE=yes` keeps values by reference as files of the agent's directory too (0013). It is no storage for
  logs: with it an attempt has a file of its own only if `OSTRO_KEEP_LOGS` is set, as without it.
- Nothing is redacted in it, the secrets that a task declares neither (0037): what a task prints is in its file as
  printed. The file is its user's alone (mode 0600), and it stays until someone removes it; the agent with the setting
  never does.
- On Linux a file can shrink while its attempt runs ("Limits known" below).

`OSTRO_STOP_WITH_STDIN=yes` makes the end of standard input, or a failure to read it, stop the agent as SIGTERM does.
It is for a pipe that the other program holds open.

- An input that is at its end already (`< /dev/null`) stops the agent as soon as it has started, with status 0.
- A terminal is refused at start: an agent that reads it from the background is suspended whole, and SIGTERM no longer
  ends it (`a_terminal_as_standard_input_is_refused_where_its_end_is_to_stop_the_agent`).
- While the agent starts, before its log line `started`, the two stops differ. SIGTERM is not caught yet and kills it
  outright. An end of input is not looked at: the wait for the agent before it runs its course, its failure included,
  and then the agent starts and stops
  (`while_the_agent_starts_sigterm_kills_it_and_an_end_of_input_waits_until_it_has_started`). In a directory that no
  agent used before there is nothing to wait for.

## Limits known

- **Only declared secrets are redacted, and whoever reaches the console reads the rest.** Since 2027-01-02 the values of
  the secrets that a task declares are stored and shown as `***` (0037). Everything else is as it was written: a
  traceback quotes lines of source and the exception's message, which may hold data. The console has no sign-in (0015),
  so its address is all that keeps readers out, as it is for values (0017) and source (0018); besides, whoever can read
  the bucket can read the logs. The runner itself prints no storage URL.
- **The local file has no bound while its task writes.** `MOST_LOG_BYTES` bounds what is stored. The rest stays on the
  worker's disk until the attempt is over.
- **A log can stay without an end**: when the agent never comes back on its directory, or comes back without storage
  settings. An attempt that the agent refuses, such as one of a task with an image of its own (0020), has no log at
  all. A reader has to take from the journal that an attempt is over.
- **A planned stop leaves the rest for the next agent**: what was printed in the last 2 s or so, `end`, and any
  backlog. They wait on the worker's disk for an agent on the same directory. A worker whose disk goes with it loses
  them. An agent that sends for a few more seconds before it stops can come with the first such workers.
- **A log that could not be used looks like one of an attempt that printed nothing**: `end` with 0 chunks. What the
  attempt printed, and why it went there, is in the shared file on the worker.
- **Logs go with their journal.** A new journal numbers its runs from the start again, and so the keys repeat. Its
  agents would then store a second version over the logs of the old one, or count its chunks as their own. Whoever
  starts a new journal empties `logs/` in the bucket or takes another bucket.
- **An older agent does not wait for these locks.** After going back to a version from before this decision, a
  process that outlived its agent and holds only its own log is not waited for.
- **A link that carries less than about 52 KiB a second for each connection ships no full chunk.** One then takes
  longer than the 5 s that a request has, so the same bytes are sent again and again and the log gets no `end`. By
  arithmetic.
- **A file can stay until the next agent starts**: a process forked late, for an attempt given up early, may make its
  log after the agent found none to remove.
- **Nothing expires.** Logs stay in the bucket until a rule of the bucket removes them.
- **A subprocess that sends both its streams elsewhere holds no lock**, as before with the shared file.
- **On Linux, a program that opens `/dev/stdout` or `/dev/stderr` anew with truncation empties the log**, as a shell's
  `> /dev/stderr` does. When the agent sees the file shorter than what it has sent, or a chunk no longer as it was when
  its end was chosen, it goes on from the file's beginning under the next number
  (`a_log_that_its_task_empties_goes_on_after_what_is_stored`, on macOS, where the test empties the file). What was
  printed between its last look and the emptying is lost, and a file that has grown past that point by the next look is
  not noticed; 0037 says what keeps a secret from being sent in part then. The agent writes the new place to the cursor
  only with the next chunk, before which it may have to ask the store. If it dies before that, the next one goes on from
  the old place, or from the file's end if that is shorter, and what the file holds before it is lost too. With a store
  that answers this is a matter of seconds; with one that is away it can last as long as the outage. A kept file ("Kept
  on the worker") is emptied the same way: what was printed before is gone, and whoever follows the file finds it
  shorter than what it has read. No flag on the task's own descriptor prevents this: the program opens the file anew.
- **A late request can change one chunk.** A request that stores chunk `n` gets no answer in 5 s. The task then empties
  its file. The agent asks for `n`, finds nothing and stores what the file holds now under that number. If the store
  completes the first request after that, `n` has the bytes from before the emptying. A reader then sees those, which
  were printed, in place of the first chunk from after it, which only an older version of the object still holds. The
  chunks after it are right, and `bytes` in `end` counts the hidden one. Without an emptied file every try sends the
  same bytes, and a late one changes nothing. From the code: this was not seen.
- **A log without a cursor belongs nowhere.** The next agent, unless it keeps logs, removes it if it is empty and moves
  it to `broken/` otherwise. It takes an agent killed between the assignment and the first write of the cursor, before
  the function of the task starts, or a machine that went down.
- **Nothing empties `broken/` or bounds its size.** The directory is in the agent's own, and what other files the agent
  could not read are there too. Each arrival is a line in the agent's log ("moved to"), a rare one, but such a log can
  be as long as its task made it, and an agent whose disk is full takes no work. An operator reads what is there or
  copies it away, then deletes it, which can be done while the agent runs: it never reads the directory. The name of a
  log says whose it is: `logs-{run}_{task}_{attempt}_{nonce}`, with the task's position in its flow.
- **Output of a killed task that Python still buffered is lost.** Standard output is flushed at each line, as before.
- A task runs as the agent's user, so it can change or remove its own log and those of others, as it can the spool
  (0010).
- **A server without history gives the logs of an ended run only while it keeps the run's tasks**: of 200 ended runs
  at most.
- **What reading costs was not measured**, nor how many open logs two places serve. A call is one request for `end`, one
  for each chunk and, when there is no `end` and the call names no number, the search. A
  followed log with nothing new is two requests.
- **A wrong bucket reads as an empty log.** A 404 of the store is taken for an object that is not there, a missing
  bucket's too. A server given another bucket than the agents answers every log as empty and warns of nothing.
- **The servers need the right to list the bucket** (on S3, `s3:ListBucket`), without which a missing object answers
  403 (0013): every log without an `end` is then UNAVAILABLE "the store refused the request", while those with one are
  read. An agent looks for this when it starts, a server does not.
- **A slow store can fail the newest-first request at every poll.** `end` and up to 24 requests of the search are made
  one after another, before the first chunk. By arithmetic, not measured: at 125 ms a request, a log of some 4,000
  chunks without `end` leaves none of the 3 s for a chunk, and is UNAVAILABLE each time, though `from` = 0 gives its
  chunks.
- **Two readers of long logs on a slow store hold both places for up to 3 s**, so that a call for source (0018) made
  meanwhile is refused as busy, or has little of its own 3 s left.
- **A log whose oldest chunks a rule of the bucket has removed is not read back past them**: with `end` that is
  DATA_LOSS, and without it the search may find no chunk at all.
- **A slow store makes logs late.** A task that prints costs the store at least two objects. At 100 short tasks per
  second, a store in a container on the journal's machine did not keep up: after 30 s 1,877 to 2,566 of 3,000 logs
  waited on the worker's disk in three runs, which is the time their readers wait too. Kept connections did not change
  that; a store in memory did. More places help the logs and cost starts there, so it stays at 8: 32 places had fewer
  logs waiting in each of six pairs of runs and a higher median of the starts in five.
- **What storage costs starts is not settled.** Agent, store and journal shared the machine. No slowdown is shown
  against the one run before this decision, with a median of 177 ms: of the 21 runs since, 15 had 92 to 109 ms, two of
  an earlier build 223 and 224 ms, and four 301 to 429 ms. But of the last nine, the three without storage settings had
  88, 88 and 89 ms, and the three with them and kept connections 94, 109 and 301 ms. [What task logs
  cost](../evidence/task-logs-cost.md) has every run.
- The cost of a chunk on a real S3 service was not measured.

## If reversed

One file per agent again, and what a task printed is gone with its worker. Files without the lock: a process that
outlives its agent beside the next one's attempts, which
`inv9_the_next_agent_waits_for_a_process_that_holds_a_tasks_output` shows.
