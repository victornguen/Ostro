# 0010. The agent

Status: accepted, 2026-12-19; amended twice on 2027-01-02, for how the agent sends signals and for what a task can read
of its agent (both at the end). What the agent does with the secrets of a task is in 0037. Two points marked provisional
below are not yet confirmed by the owner.

**The agent's process handling is still being revised.** What may change: how an attempt whose start record is not on
disk yet is listed in `Up`; how the process table is read when one entry cannot be read or a process shows as ended
while it has threads left. The rest of this record describes the code as it is.

## Decision

The agent (`crates/agent`) is one process per worker. It speaks only the protocol of `crates/proto/v2.proto`, depends on
`ostro-proto` and not on the core, and knows nothing about Airflow. One task owns every attempt: it hears the leader and
the runner, keeps the timers and decides. Slow work (ending processes, finding a process, connecting, disk) runs
elsewhere and reports back, so no lease timer waits for it. The steps of an attempt are in 0009; the runner protocol is
in 0011.

### Identity

The agent's name is configuration (`OSTRO_AGENT`). It is unique per machine incarnation (in Kubernetes the pod's UID,
not its name) and stable across restarts of the agent process on that machine. Two things need it: the core accepts a
result only from the agent an attempt was assigned to, so a restarted agent needs its name to deliver its spool; and
`AgentGone` names an identity that never returns, so a new machine must never take a dead one's name. A lock file in the
agent's directory lets one agent use it. The server refuses a capacity above 1,000 and an `Up` with more than 2,000
attempts; the agent refuses a capacity above 1,000 at start.

### The result spool

A result is written to the spool and synced before it is sent. It is sent again every 5 s and after every reconnect,
until the core answers `Settled`, also after a `Kill`, and it survives a restart of the agent
(`a_result_is_sent_until_settled_after_a_kill_and_across_a_restart`). A file is written whole: to a side file, synced,
renamed, and the directory synced (since 0014 the writes queued together share their directory syncs). Writes run on
a thread of their own, in order, so a hung disk holds up no kill and no renewal; an attempt whose start record cannot
be written is not renewed and ends within the start window. The spool also keeps a record of every attempt whose user
code was started, and the newest epoch seen, so that messages of a deposed leader are dropped after a restart too. An
epoch file that is there but does not parse stops the start, naming the file; none at all is epoch 0.

A restarted agent first ends everything its records name, and the runner host. A record that has a result next to it
stands as that result; a record without one is reported as a failure that may be retried, because user code ran and the
core, which never takes silence for death, would otherwise wait a lease. Then it waits up to 60 s for every process that
held a file of task output, the runner host's or that of an attempt's log (0019), and refuses to start if one remains.

### Room

The agent tells its capacity in `Up`, and the core gives a new attempt to the least loaded agent with room, of those
that have the feature the work needs if it needs one (0025). An agent
that cannot run work tells a capacity of 0 instead, by a new `Up` on the same stream whenever that changes (the core
takes the capacity of a later `Up` in place of the earlier one): while no runner host is connected, while its spool's
writer has ended, and from a refused spool write until a write succeeds. Meanwhile it rewrites its epoch every 5 s to
learn when the disk takes writes again. An assignment that still comes while its spool cannot record a start is
ignored, so that the core gives it up at no cost; one that comes while no host is connected waits for a host until
the preparing deadline, as before. Without this it would fail or drop what it gets, stay the least loaded, and draw
the pool's work.

### How it knows a process

- Linux: a process is its pid plus the boot id and its start time in clock ticks since boot, read from
  `/proc/<pid>/stat`. The kernel counts both, a step of the wall clock does not move them, and a record of another boot
  matches no live process.
- Elsewhere (development only): the start date that `ps` prints, to the second.
- Everything a task started is found by parent links while they hold and by the process groups its processes lead. A
  group is kept together with its leader's identity and dropped once its id belongs to a live process that started
  otherwise. Everything found is stopped before it is killed, so nothing starts another process unseen.
- Never signalled: the agent itself and its own group, the group of pid 1, and ids 0 and 1, whatever a record says.
- An attempt counts as gone, and a failure is reported, only when no process of the task is left.
- A read of the process table that fails once the soft signal was sent is tried again every second: the end goes on
  from where it was, without sending the soft signal again or waiting the grace again.

### What a deployment must provide

The agent refuses to start unless it can read every process, process 1 included, and on Linux unless `/proc` is mounted
without `hidepid` (the `gid=` exemption and capabilities are not supported) and in full (no `subset=pid`). It checks
this once, at start, before it opens its spool: remounting `/proc` under a running agent is not supported. Nothing may
deny the agent reading `/proc/<pid>/stat` later either (a security module, for example): the gaps below that begin with
a process that cannot be read all need that.

- A `kill` program that takes `kill -s NAME -- PID -PGID` (procps-ng's does), through which the agent sends every
  signal; at start it sends signal 0 that way to itself and its own group, and refuses to start if that fails.
- On Linux, a soft limit of open files of at least 10 per unit of `OSTRO_CAPACITY` plus 72, and 42 more with
  storage settings (derived in `main.rs`), checked at start; not checked on macOS, which is for development only.
- An init as the container's first process (`docker run --init`): as the first process the agent would not reap
  orphaned tasks' children, because that needs a system call that the rule against `unsafe` and the dependency list
  do not offer. Whichever process is first, the kernel ends every process of the container when it dies.
- A clock synchronised before the agent starts: a forward step of the wall clock is taken like a suspension (see
  "Time") and ends every running task whose lease has less left than the step; a task whose timeout has less left
  fails as its own, with a retry charged to it (as the platform's while its start is not recorded yet, see 0012).

### Time

Every second the agent compares the wall clock with the monotonic one. What the wall clock counted beyond it (more than
250 ms) is added to every deadline: a suspended machine does not stop a lease. Provisional: a forward step of the wall
clock is taken the same way, so it only kills tasks early, which is safe for the journal and costs a retry; a backward
step is ignored. If reversed: a large forward step of a worker's clock would no longer kill healthy tasks, but a suspend
would no longer be counted.

## Known gaps

- A process in a session of its own is found only while the process that started it lives. A task that does the
  usual daemon double fork (a child calls `setsid`, forks again and exits) therefore leaves a process whose parent the
  agent never saw, in a group no tracked process led: it is not found, and it outlives its task, whether the task
  answers, ends by itself or is killed, untracked and past any lease, beside the next attempt
  (`known_gap_a_daemon_of_a_task_outlives_the_end_of_the_task`). If it keeps the task's inherited output, it also
  holds the lock on that file: every later start of the agent waits 60 s for it and refuses to start, so
  spooled results are not delivered and the worker takes no work until someone ends it. A task process waits for
  its socket to close after it answers, so the agent ends it first; that keeps only a child whose own parent still
  lives. Closing this needs a cgroup per attempt (or a pod): not built.
- A process that cannot be read is neither signalled nor taken for gone: its number may be another process's by
  now. Its attempt stays unconfirmed, the agent says so once a minute, and the core starts the next attempt after the
  lease and its margin all the same, so the old process may then run beside the new one. See "What a deployment must
  provide".
- A recorded process group whose leader's entry cannot be read is kept on its record, and its readable members are
  signalled. With a record left from the same boot, or process numbers wrapping during an end, that can reach a
  group that is not the task's.
- The core gives work to the least loaded agent, so it prefers one whose attempts cannot be confirmed.
- A kill takes the grace plus four or five reads of the process table and three runs of `kill`, each a process of its
  own outside Linux's reads. By delaying the read on a development machine, the end of a task that ignores the soft
  signal moves by about four reads (each read delayed by 1 s: 4.2 s later, one run per value). The reads are made
  one at a time and shared: every end and every lookup of a new task's process waits for a read that began after it
  asked, and all that asked before a read began get that one. So a read costs the same however many tasks end
  together, and a read that hangs holds up every end and every lookup; nothing bounds how long one may take. On Linux
  1,000 attempts ending at once took 0.6 to 1.2 s beyond the grace ([measured](../evidence/agent-kill-timing.md));
  before the reads were shared it took 17.6 to 54.5 s.
- No privilege separation: tasks run as the agent's user. A task can therefore end its agent, and the restarted agent
  reports a platform failure for it (0012), or stop it (`SIGSTOP`), and the core then suspects its attempts and
  spends the platform's budget whether or not the feature is enabled: bounded by the platform's budget, closed only
  by another user or a container per task, not built.
- For the same reason a task can read the agent's environment on Linux, the storage secret in it (0013), so the
  scope of a storage URL holds only against a task that does not do that; closed only by another user, not built.
- For the same reason a task can read the tokens of every running attempt (the names of the files in `running/`)
  and write a result for any of them into `results/`, which the next start of the agent reports as that result.
- Without storage settings, task output goes to one file in the agent's directory, with no size bound and no shipping,
  unless `OSTRO_KEEP_LOGS` gives each attempt its own there. With them each attempt has a log of its own in the store
  (0019).
- A failure says whose it is and why (0012), but the core counts that only once the `failure-cause` feature is enabled:
  before, the failure of an attempt that was lost to a restart is charged to the task's own retries, and its reason is
  dropped. The agent logs a reason the task gave only at debug level: it may quote the task's data.
- A task process that ends without an answer is the task's failure even while the runner host is down: a task can end
  its own host first, so the host's state does not show whose doing the end was. A task that dies with its host is
  therefore charged to its own retries. Its reason says the host was lost only when the agent heard the host's
  connection close before the task's.
- An agent rolled back in place to a version before the failure's cause re-sends a spooled failure without its cause
  and reason, and it arrives as the task's own.
- A process the agent never identified as its runner host's child is neither ended nor tracked: it holds no slot,
  and neither shutdown nor the next agent ends it. A refusal that comes first (its connection closed, its root
  exited, it broke the protocol, its entrypoint cannot be loaded, it flooded its queue) waits, unaccepted, for the
  lookup of that process. By what the lookup answers:
  - It finds the process: the agent holds it, and a refusal, whenever it comes, is told on `Start` only once that
    process and all it started are gone.
  - It finds no such process: the attempt is refused at once, if it was not already, and fails on `Start` as the
    task's own, without the process. A process whose root exited first is rightly not found, but what it started
    runs on.
  - It cannot read the process table: with a refusal waiting, the attempt fails on `Start` without the process; with
    none, it waits for the preparing deadline, and is dropped there at no cost unless it is refused before then.
    Lookups share their reads of the table, so a read that could not read some process is tried once more before the
    lookup gives this answer: one passing failure would otherwise give it to every lookup that waited for that read.
  - It has not answered by the preparing deadline, or never began (the host did not say it forked): with a refusal
    waiting, the attempt is accepted without the process and fails on `Start`; with none, it is dropped at that
    deadline at no cost.
  - It finds the process only after the attempt left preparation: a refused attempt not started yet takes it, and is
    told only once it is gone, as above. An attempt dropped, abandoned by the core or held by an agent that is
    stopping has the process ended, and nothing is told of it. An attempt killed, or already started and failing, has
    it ended too, but its failure may be told first.

  A task can also bring this about while its process lives (each seen in the code, none tried): running as the
  agent's user, it can end its runner host before the host says it forked, so that no lookup begins, or after, so
  that its process has another parent and the lookup, which matches the parent, finds none; outside Linux it can use
  up the user's process limit, so that the `ps` the lookup runs cannot start; and it can start enough processes that
  a read of the table outlasts the deadline (not measured), so that its process may run on beside the next attempt
  until the read answers. On the other routes the lookup never finds it, and it runs on beside the next attempt. The
  next agent does wait up to 60 s for the file of output it holds, and refuses to start if it remains (above). It
  never gets its start line, so the task's function does not run in it, but what its imports started may.
- A `Start` that arrives after the agent's wait for it (`OSTRO_START_MS`) is dropped. The core then holds the
  attempt's slot until the lease and its margin end, and counts it against the platform's budget.
- A deposed leader can still send `Renewed` before the agent has heard the new epoch.
- No authentication on the runner socket beyond its mode (0600, in a 0700 directory) and a random id per attempt,
  compared in constant time; the runner host is accepted only if it is the process the agent started.

## Not measured

The start rate, the spool's cost and the time an attempt holds its slot are measured in
`docs/evidence/gate-start-rate.md`; the spool's one-write-at-a-time cap found there is changed by 0014. The kill path
was timed only on empty tasks (about 22 ms from the result to the processes gone) and not under tasks that resist the
soft signal. Its tests that end processes use real ones.

## Amended by the owner, 2027-01-02: signals by system call, no `kill` program

The agent sends its signals itself, with the system call, through the crate `rustix`. It ran the program `kill` before,
because signalling a process it did not start needed a system call that "the rule against `unsafe` and the dependency
list do not offer". That no longer holds: `rustix` has functions for it that are safe to call, its licence is on the
list, and it was in `Cargo.lock` already, as a dependency of a build tool. `unsafe_code = "forbid"` stays.

Why change it: the agent had to start a process in order to end one, which fails just when a machine is short of
processes, memory or descriptors, and it ran whatever `PATH` called `kill`.

What this replaces above:

- "What a deployment must provide" no longer has a `kill` program. At start the agent asks by the call, with signal 0,
  whether it may signal itself, and refuses to start if not, as under a sandbox that refuses the call. It no longer
  asks about its own group: that is the same call, and in group 1 it would mean every process. Provisional, not yet
  confirmed by the owner and not tried: it also refuses to start when its process group is outside its pid namespace,
  where the group's id reads 0 and the agent could not tell its own group. This refusal is new. Starting it in a
  session of its own (`setsid`) should be enough then.
- The soft limit of open files is at least **4** per unit of `OSTRO_CAPACITY` plus 72, and 42 more with storage
  settings. It was 10, for a run of `kill` took 8 descriptors while it started. An attempt may hold 3 now, and a read of
  the process table takes 2 once for the whole agent. The limit is read by a system call too. It is still not checked
  on macOS, where the default limit of 256 would refuse a capacity above 46.
- In "Known gaps", a kill no longer takes three runs of `kill`. The times given there were measured with them.
  Measured again on the day of this change, 1,000 attempts ended in 10.7 to 12.1 s by system call and in 10.7 to
  12.3 s with the program ([the record](../evidence/agent-kill-timing.md#2027-01-02-signals-by-system-call)).

Whom the agent signals, in which order and when an end counts as confirmed are as they were. What is never signalled
is refused once more in the one function through which every signal is sent (`send` in `crates/agent/src/procs.rs`);
the question at start, which sends nothing, is the one call outside it. One thing is new: the call answers for each
target. A target that is gone is fine, as before; anything else, such as "not permitted", is logged, at most once a
minute for all ends together. It changes nothing else: only the process table says that a process is gone.

On macOS the system answers "not permitted" for a group whose members have all ended and wait for their parents, so
that line can appear there without a fault.

## Amended, 2027-01-02: what a task can read of its agent

On Linux the agent makes itself not dumpable (`prctl`, through `rustix`) before it reads any setting. Another process
of its user, which every task is, can then read neither its environment (`/proc/<pid>/environ`) nor its memory, and
cannot trace it. If the call fails, the agent does not start and says why.

Why now: tasks are to get secrets that the agent fetches for them, so the agent will hold values that only some tasks
may have. Before this, a task needed one `cat` to read the storage secret.

What this replaces above: in "Known gaps", a task no longer reads the storage secret in the agent's own environment
(`a_task_of_the_agents_user_cannot_read_the_storage_secret_from_the_agent_on_linux`). The other ways stay open, below.

**A reserved prefix.** No variable whose name starts with `OSTRO_SECRET` reaches the runner host or a task, like the
storage settings and the agent's token before. Everything else of the agent's environment still does: a worker's tasks
count on what its operator gives it, so this is a list of what is held back and not a list of what is allowed. A secret
that an operator puts in a variable of another name is given to every task, as before.

What it costs: the agent leaves no core dump. A debugger, `strace`, or a look at its open files (`/proc/<pid>/fd`) needs
`CAP_SYS_PTRACE`, which root in a container does not have by default. What the agent reads itself does not change: the
`stat` files of all processes and the list of mounts are readable by everyone, whoever owns them. The setting ends with
`execve`, so the runner host and the tasks are as they were.

**What stays open.** All tasks of one agent run as one user, so a task can still:

- read the environment of any other process of that user that was given the same variables. The init that this
  record asks for is one: under `docker run --init`, or `init: true` as in `compose.yaml`, `/proc/1/environ` has the
  storage keys, the token and every `OSTRO_SECRET` variable that was given to the container. **So in a container with
  such an init this change does not yet keep the secrets in variables from a task**; secrets that reach the agent in
  another way are not there. A test shows it with a shell that stands in for the init
  (`known_gap_a_task_can_read_the_environment_of_the_init_that_started_its_agent_on_linux`); `docker run --init`
  itself was not tried. Without an init, a process that `docker exec` or a health check starts in the container shows
  them while it lives.
- change every file that this user can write, and end the agent. Where the agent's own program is one of them, as it
  is for root, what the container starts next is the task's and gets all the variables. So the image of this
  repository runs as a user that cannot write the programs in it.
- read every file that this user can read: the file of `OSTRO_TOKEN_FILE`, and what is in the agent's directory.
- read the environment of the runner host and of other tasks, and their memory where the kernel lets one process of a
  user trace another.
- answer for another running attempt: on the runner socket, if it gets the attempt's id and connects before the
  attempt's own process does (an id is good for one connection), or by a result written into `results/` with the token
  that the name of a file in `running/` shows, as said above.
- read the agent if it may trace any process (`CAP_SYS_PTRACE`), or if it opens the agent's environment or memory
  in the moment between the start of the agent and the call, as a task left by an agent before could. The kernel asks for
  the right when the file is opened, so what was opened then stays readable for as long as that agent runs.

Only another user or a container for each task closes these: not built.

`ostro-server serve` does not make the call, and a process of its user can read its environment on Linux. It runs no
tasks. It does not use `rustix`, so this is more than the one call and was left.

Tried on 2027-01-02 on Linux, in a container with one processor and as a user without capabilities: both tests named
here passed in three runs of the agent's suite. Without the call the first one failed in both runs, with "a task read the
storage secret in the agent's environment".

Not tried: a sandbox that refuses the call.
