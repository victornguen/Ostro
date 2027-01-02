# 0020. Tasks that are commands

Status: accepted, 2026-12-27; amended by 0037, for secrets.

## Decision

A task of kind `container` that names no image is a program in any language: it runs on a worker of its pool, in the
pool's own image, started by the runner. It gets its inputs as files and names its outputs in a manifest file. The
core, the journal and the protocol between server and agent are as they were: the kind and the entrypoint already
passed through them.

- **SDK.** `ostro.container(command=[...], inputs={...}, output=..., image=None)`. The entrypoint is an object that says
  where the command runs: `{"command": [...]}` in the pool's image, `{"image": ..., "command": [...]}` with one of its
  own. The agent refuses the second: the attempt fails on `Start`, without retry, saying that it needs a container
  runtime. It refuses in the same way the bare array that the SDK once wrote, which did not say where the command runs,
  and anything else that the compiler does not write: a `null` image, an empty command, an unknown or repeated key; and
  a `python` task whose entrypoint starts with `{` or `[`, whatever it names. `code_hash` covers image and command
  either way.
- **Which programs run.** Those that the operator of the worker lists in the agent's `OSTRO_COMMANDS`, names or absolute
  paths separated by spaces; unset or empty, none. The command's first word must be one of them as written: `./x` and
  `/usr/bin/x` do not match `x`. An entry with a `/` that is not an absolute path, or a value that is not UTF-8, keeps
  the agent from starting; it logs the list once. A listed program gets whatever arguments a flow gives it: a shell or
  an interpreter that takes code or a script's path as an argument (`sh`, `bash`, `python`, `env`, `xargs`, ...) allows
  everything and must not be listed; a wrapper script per job is the way. The agent checks before it asks for a process,
  and nothing else gives the runner a command. The list does not hold back code that already runs on the worker (0010).
- **What a flow can run.** On a worker, only functions that `task` made tasks in modules that its runner host loaded
  (0011), and programs that its operator listed.
- **Who runs it.** The agent treats the kind as it treats `python`, from assignment to result: the same fork, the same
  `start` line, lease, timeout, kill, log and storage rules. The task process that the runner host forked reads the
  form of its entrypoint. For a command it says `ready` when the program is found (on its `PATH`, or at the path given),
  `broken` otherwise, and runs nothing of it before `start`.
- **What the command gets.** A new directory of the attempt's own, mode 0700, under `$OSTRO_AGENT_DIR/work/`, with `in/`
  and `out/` inside, is its working directory. It is run without a shell, with stdin from `/dev/null`, its output in
  the attempt's log, in the task process's process group (so the agent's signals reach it), with the task process's
  environment and `OSTRO_IN`, `OSTRO_OUT`, `OSTRO_ATTEMPT`, `OSTRO_IDEMPOTENCY_KEY` and, when the run has one,
  `OSTRO_PARTITION`. A task that declares secrets has them as files in `secrets/` beside the two, which
  `OSTRO_SECRETS_IN` names (0037). It is not given the run's parameters: what it needs of them is bound as an input.
  `OSTRO_CONTRACT` is `1`: the number of this arrangement of directories, files and variables, which programs in
  any language are written against. Adding a variable or a file keeps the number; a change that a program written
  for it could not live with takes the next one, and such a program can refuse a number it does not know.
- **Inputs.** An inline input `x` is `in/x.json`. An input by reference is `in/x`, the stored object's bytes as they
  are, checked for the size its reference says, beside `in/x.ref.json` (`uri`, `version_id`, `checksum`, `size`,
  `schema`).
- **Outputs.** The command writes `out/manifest.json`, at most 1 MiB:
  `{"outputs": {"return": {"value": ...}}}` for an inline output,
  `{"outputs": {"return": {"file": "<under out/>", "schema": {...}}}}` for one declared by reference, whose file the
  task process uploads through a write URL. A task that declares no output needs no manifest.
- **How it ends.** Exit status 0 and a manifest that fits the declaration: a result. Otherwise a failure that is
  retried as an exception in a Python task is, with the reason (the exit status or signal, or what is wrong with the
  manifest; a file outside `out/`, also through a symlink, is refused). The reason is also the last line of the
  attempt's log. An input that cannot be given fails as it does for a Python task.
- **The command has finished writing when it exits.** It must not exit before everything it started has: what it
  left behind runs until the agent ends the attempt. The manifest and each output file are opened once, through no
  link once their path is resolved, and as many bytes are taken as the file then had; a file whose size changes while
  it is read or sent fails the attempt and says so. A change that keeps the size is not seen.
- **One process group.** The command shares the group of the task process, so that the agent's signals reach it and
  what it starts. It follows that a command that signals its group, as `trap 'kill 0' EXIT` in a shell does, ends the
  task process too: the attempt fails although the command succeeded. When the agent's socket closes, as when the
  agent dies, the task process kills the group, itself included, so that its command does not run on with nobody to
  hold its lease and its timeout. A command whose task process was killed first is for the agent, or the next one, to
  end. A process that leaves the group is as 0010 says.
- **`start` names the declared outputs.** A Python task has its declaration in its function's signature; a command has
  none, so the agent adds `outputs`, each `{"name", "inline"}`, to the `start` line of every task.
- **Cleaning up.** The task process removes the directory before it answers. For one that is killed, the runner host
  does, once it has reaped the process and its process group is empty: the directory's name holds the pid, which is
  the group's. So a command that acts on the soft signal has its directory for the agent's whole grace. The host waits
  for the group that long and 30 s more, then leaves the directory and says so. It removes in a process of its own,
  so that a large tree delays no task. At its start the host also removes what an earlier host left in `work/`. That
  one's tasks may still run, so each task process holds a lock (`flock`) on its directory, and the host leaves a
  locked one. A directory the command shut, with no permission to write or to list, is given those back first; what
  still cannot be removed is named in one line, in the attempt's log or in the host's output. Without
  `OSTRO_AGENT_DIR` the directory is a temporary one that only its task removes.

## The type of an output is not checked where it is made

The assignment carries each output's name and whether it is inline, not its type, so the worker checks an inline value
only as it checks any value: that it is JSON, at most 4,096 bytes, with no integer outside the 64-bit signed range.
A value of the wrong type is found by the Python task that reads it, which fails without retry and names the input; a
command that reads it gets it as it is. A value by reference has the schema that the command wrote in its manifest
(at most 16,384 bytes of JSON), and a Python task reads it only if that is `{"codec": "jsonl" or "json", "type": ...}`
with a type it accepts. Checking at the command would take the type in the assignment.

## Not built

- **No image of its own**: a task with one is refused. The pool's image must hold the program, and Python for the
  runner host.
- **No CPU or memory limits**, and the command runs as the task process's user, so what 0010 says of tasks running as
  the agent's user holds for it too.
- **Inputs by reference are whole copies on the worker's disk**: one larger than what is free fails with the system's
  error.
- **A directory can still stay until the host next starts**: of a task of an earlier host that ends after the new one
  started, and of one whose process group is not empty when the host's wait is over. A process that ended and was not
  waited for is still in its group, so in a container with no init (0010) this is every attempt killed with its
  command.

## Older versions

- A flow compiled by the SDK before this has a bare array as a command task's entrypoint, also where it named an
  image. The agent refuses it: compile and publish the flow again.
- While agents of two versions run, one from before commands fails a command task without retry. One from before the
  list takes the object for an image of its own and refuses it, and runs a bare array whatever its program.
- A runner from before the checks of 0011 imports any module that a flow names and runs any annotated function in it,
  `pip`'s included: upgrade a worker's Python package with its agent.
- A leader from before assignments carried the names of the outputs makes a command that has an output fail, as one
  whose manifest names an output the task does not declare.

Tests: the command cases of `python/tests/test_runner.py` (`Commands`, `CommandsByReference`, `Removal`, `Opening`
and one in `Lifetime`), the compiler's in `python/tests/test_ostro.py`, the agent's in `crates/agent/tests/agent.rs`,
and with the real agent and runner the `a_command_task_...` tests of `crates/server/tests/python.rs`. Not
measured: what a command task costs to start.

## If reversed

Every task is a Python function again, and a program is run by one that calls it: its author then writes the passing
of values, the upload and the reading of the exit status for each program.
