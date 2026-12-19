# 0010. The agent

Status: accepted, 2026-12-19. One point marked provisional below is not yet confirmed by the owner.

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
renamed, and the directory synced. Writes run on a thread of their own, in order, so a hung disk holds up no kill and no
renewal; an attempt whose start record cannot be written is not renewed and ends within the accept window. The spool
also keeps a record of every attempt whose user code was started, and the newest epoch seen, so that messages of a
deposed leader are dropped after a restart too.

A restarted agent first ends everything its records name, and the runner host. A record that has a result next to it
stands as that result; a record without one is reported as a failure that may be retried, because user code ran and the
core, which never takes silence for death, would otherwise wait a lease. Then it waits up to 60 s for every process that
held the task output file, and refuses to start if one remains.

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

### Time

Every second the agent compares the wall clock with the monotonic one. What the wall clock counted beyond it (more than
250 ms) is added to every deadline: a suspended machine does not stop a lease. Provisional: a forward step of the wall
clock is taken the same way, so it only kills tasks early, which is safe for the journal and costs a retry; a backward
step is ignored. If reversed: a large forward step of a worker's clock would no longer kill healthy tasks, but a suspend
would no longer be counted.

## Known gaps

- A child that leaves into a session of its own and outlives a task that exits by itself is not found. A task process
  therefore waits for its socket to close after it answers, so the agent ends it first. Production would use a cgroup or
  a pod per attempt: not built.
- `/proc` must be readable. If the agent cannot read some process's `stat` for a reason other than its end (a `/proc`
  mounted with `hidepid`, for example), the whole table read fails, the agent logs an error and tries again every
  second, and nothing is signalled meanwhile.
- No privilege separation: tasks run as the agent's user.
- Task output goes to one file in the agent's directory, with no size bound and no shipping.
- A failure says whose it is and why (0012), but the core counts that only once the `failure-cause` feature is enabled:
  before, the failure of an attempt that was lost to a restart is charged to the task's own retries, and its reason is
  dropped. The agent logs a reason the task gave only at debug level: it may quote the task's data.
- "The runner host was lost" is told by whether the host's connection is closed when a task's connection closes. The
  two close in either order when the host dies, so a task that dies with its host may still be charged to its own
  retries.
- A deposed leader can still send `Renewed` before the agent has heard the new epoch.
- No authentication on the runner socket beyond its mode (0600, in a 0700 directory) and a random id per attempt,
  compared in constant time; the runner host is accepted only if it is the process the agent started.

## Not measured

No timing of this agent is recorded in `docs/evidence`: start rate, spool cost and kill time are open. Its tests that
end processes use real ones.
