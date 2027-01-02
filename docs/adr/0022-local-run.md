# 0022. Running one flow on a developer's machine

Status: accepted, 2026-12-30; amended by 0037, for secrets.

Whoever writes a flow wants to see it run before it is published: whether the values fit, what a task prints, what
happens when one fails. Until now that took a cluster, or the local stack with its Postgres and object store.

## Decision

`python -m ostro run MODULE:FLOW` runs one flow once and needs neither. It is a supervisor in the Python SDK
(`python/ostro/local.py`): it compiles the module, starts two programs, says what happens, and ends all it started.

```
python -m ostro run MODULE:FLOW      the supervisor: the developer's interpreter, the standard library only
 |- python -m ostro compile          ends before the rest starts
 |- ostro-server local               the core, one run on a journal in memory, on a socket
 `- ostro-agent                      the worker
     `- python -m ostro.runner       its runner host, with a process for each attempt
```

**The core is a cluster's.** It runs in a child process, not in the command's own: the same `ostro-server` binary, with
the same leader, facts and timers, on a journal in memory in place of Postgres. The worker and the runner are a
cluster's too. Nothing decides a second time, in Python, what a retry or a skip is, so nothing can decide it
differently. `a_local_run_takes_the_path_of_a_run_on_a_cluster` holds it: one flow with a limit, retries, a timeout,
both reasons to skip and a refused program runs both ways, and the two journals must say the same of every task.
`a_local_run_passes_references_as_a_cluster_does` holds it for values by reference.

**The facts are the account of the run.** The core prints each committed fact as a line, and the supervisor says them in
words, or as they are with `--json`. What a task prints comes from the file of its attempt (0019, "Kept on the worker"),
while it runs, and the rest of it before the attempt's end is said: the worker ends an attempt's processes before it
tells how it ended. The control characters in it, and in the reasons, are written out, all but tab: a carriage return
could otherwise put the task's words where the command's own line begins, and an escape could act on the terminal.

**Parameters from a file are not printed.** A secret goes in `--params FILE`, for the process list shows a command's
options to other users. The command then says those parameters' names and not their values, as its output may be a CI
job's log. `--json` prints the facts as they are, the values of all parameters included.

**The ends are kept apart.** A terminal's Ctrl-C goes to its whole foreground process group. Children left in it would
be interrupted at the same instant as the supervisor, and the core could be gone before the worker had told it anything.

- Each child is in a session of its own and has a pipe as standard input, whose other end only the supervisor holds.
- Each is stopped by closing that pipe. SIGTERM, then SIGKILL, are for one that does not stop in the time it may need:
  40 s for the worker, whose tasks have 10 s to end and whose disk has 10 s more, and 20 s for the core.
- On Ctrl-C, Ctrl-\, SIGTERM or SIGHUP the supervisor cancels the run through the core, waits for its end, stops the
  worker and waits for it, then ends the core. A second signal ends only the wait for the run: the worker is still
  waited for, because it is what ends the tasks.
- If the worker dies or has to be killed, the runner's processes end by themselves, but a program that a Python task
  started does not notice. The next worker on a cluster ends it by the dead one's records. Here no next worker comes, so
  the supervisor does it before it removes the records: it kills the process group of each recorded attempt, and of the
  runner host, by the worker's own rule. A group still is the recorded one unless a process with its id started at
  another time. It must also be in the session that the supervisor started for the worker, so nothing else can be hit.
  The kill is at once, where the next worker on a cluster asks first and waits: nothing is left to hear the answer.
- If the supervisor is killed outright, the system closes both pipes, and both children stop by themselves. Then
  nobody removes the run's directory.

**The run's directory is private and goes with the run.** `mkdtemp` makes it with mode 0700. It holds the compiled flow,
the request with the parameters, the socket, both programs' logs, the values passed by reference and what every attempt
printed, unredacted. There is no option to keep it. All a developer needs of it has been printed by then, the facts are
to be had with `--json` and the compiled flow with `python -m ostro compile`, a task can print what it wants to see of a
table, and what stays would hold whatever secret a task printed.

**The programs inherit no setting of Ostro's but `OSTRO_COMMANDS`,** and since 2027-01-02 the worker, and it alone,
those for secrets (0037). With a developer's `OSTRO_S3_*`, a worker would write its logs to a real bucket, under keys
made of run ids, which begin anew with every journal. `OSTRO_COMMANDS` is handed on so that an unlisted program is
refused here in the worker's own words. A task that reads another `OSTRO_*` variable of the developer's does not find
it; those it sees are the settings of this run's own worker. Without `OSTRO_SECRETS` a flow that declares secrets is
refused before anything is started: no worker would take its tasks, and the run would not end.

**Every feature of the core is on** (0012). A cluster has those that its operators enabled. Without `failure-cause`,
say, a cluster counts the failures that an agent reports of itself against the task's own attempts and records no
reason (a worker that is lost costs one of the platform's attempts either way). The command says so
in its first line.

**Retries wait as long as they would on a cluster**, a minute by default, and the wait is said.

**The schedule is taken off the flow** before the core gets it, or a long local run would have scheduled runs beside it.

**Values by reference are files in the run's directory.** The worker is started with `OSTRO_LOCAL_STORAGE=yes` (0013,
"Values as files, for a run on one machine") and keeps each object of a `Ref[...]` in `a/objects/`. No store and no
other process is needed for it. The declarations, the keys, the checks of size, schema and type, and whose failure a
problem is are the code that a cluster runs. The command prints such a value as `a reference to N bytes`.

## A run for a partition

`--partition` takes a time that the flow's schedule is due, or a date on which it is due once, and the task sees the
very text that the scheduled run has. The core reads it, not the command.

- It is still a run made by hand, with a key of its own. A manual run with a partition and the scheduled run of the same
  partition are two runs. Nothing relates them today; whoever builds generations of a partition decides what a manual
  one is.
- The parameters may be given with it, where a scheduled run gets their defaults.
- On a day the clocks change it can refuse a time that a catch-up would have run. A leader that comes back during the
  change can name a tick of the skipped hour that the schedule, walked in order, never reaches; the option knows only
  the times of that walk.

## What a local run does not show

- **Its side effects are real.** Tasks run with the developer's credentials, files, environment and working directory,
  and write where they write. The idempotency key is made of the run's key, so it differs from a cluster's: a local run
  neither blocks an outside write of a real run nor is blocked by one.
- **The worker of a cluster is another machine**: another Python, other packages, Linux where this is macOS, other
  programs in `OSTRO_COMMANDS`, another version of Ostro. A cluster's worker runs only modules that its runner was
  started with; here the module always is.
- **One worker, up to 16 tasks, one run.** There are no other runs, so nothing competes for a limit or for
  `max_active_runs`; and no lost workers, no change of leader, no pools. The limits have the capacities that the module
  declares, not those an operator set.
- **Time.** A machine that sleeps counts its sleep against timeouts and leases.
- **A bucket.** Values by reference are files here, and that shows in this:
  - A URL is a path. Nothing limits it to one object, one method or 15 minutes, and a task that looks for the files of
    other tasks finds them. On a cluster the store refuses that.
  - An accepted object has a name of its own, so a later write through the task's URL does not change it. Only another
    process that writes to that file by its path changes accepted bytes, or one that was still writing when its task
    answered (0013). In a bucket nothing changes an accepted version.
  - `uri`, `version_id` and `checksum` have other forms, and `checksum` is no digest of the bytes. A command that reads
    the `uri` by itself, or takes the checksum for an MD5, works on a cluster and not here.
  - There is no network: no outage, slow store, expired URL or skewed clock, none of the failures and retries they
    cause, and no limit of a store on the size of one object.
  - The disk is the developer's. Every value stays until the run ends, those of failed attempts too, and where the
    temporary directory is in memory, so are they.
  - Nothing stays after the run, but if the command is killed outright, its directory does, with the values in it.
- **An image of a task's own** is refused in the worker's words, as on every worker today.
- **No debugger.** A task has no terminal: its standard input is empty, and `breakpoint()` fails the attempt.
- **No history.** Nothing of the run is kept.

## Where the directory may be

Whoever can put another socket in the place of the core's, or change the compiled flow, decides what runs as this user.
So the core refuses a run unless the socket's directory belongs to this user and nobody else may write in it, and every
directory above it, by its path without links, belongs to this user or root and is closed to other writers or sticky.

The command makes its directory in the temporary one (`TMPDIR`, else `/tmp`), which fits on both systems as they come.
By this rule some layouts are refused. Only a plain directory of mode 0777 was tried, not the systems named here:

- a world-writable directory without the sticky bit, such as the build directory of some CI executors or a Kubernetes
  `emptyDir`;
- root in a container, in a directory that is mounted from the host and belongs to another user there.

What helps is `TMPDIR=/tmp`, where `/tmp` is sticky (mode 1777). A temporary directory with a long path is refused too:
a Unix socket's path has at most 103 bytes on macOS and 107 on Linux.

`ostro-server local DIR FLOW REQUEST_FILE` can also be driven by hand or by another SDK. It does not look at the modes
of the compiled files themselves, so whoever compiles for it keeps that directory private, as the command does.

## Limits known

- A process that a task starts as a daemon, out of its process group, is not found and stays, as on a worker (0010).
- A supervisor killed while it compiles leaves the compiler to finish: it imports the module and ends.
- A child that takes no heed of its closed input costs the 40 s or 20 s above before a signal ends it.
- After a worker died, a process that a task had put in a group or a session of its own is not ended. If it still holds
  the attempt's output, the command waits 15 s for it and says that not all has ended; otherwise nothing tells of it.
- A signal is not acted on while nobody reads the output, as with `| less` or a terminal paused with Ctrl-S: the command
  waits to write its line, and the tasks go on. It cancels the run once the line is read, or the reader is gone.
- There is no `ostro` command: the SDK is not packaged, which takes a build backend. `python -m ostro run` is the
  command.
