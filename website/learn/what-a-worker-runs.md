---
title: What a worker runs
description: The three things a worker may run, who allows each, and why published code is off by default.
---

# What a worker runs

A published flow says what to run. By default the servers ask nobody who they are, so whoever reaches them can publish one; where they ask who calls, by [a token](/guides/tokens) or [a sign-in](/guides/sign-in), it takes the permission [`publish`](/guides/roles). The workers hold your credentials and your network. By default the operator of a worker decides what it is able to run.

| A worker runs | Who allows it | By default |
| --- | --- | --- |
| Task functions in loaded modules | Whoever starts the runner host, by naming the modules | The modules named |
| Listed programs | The operator, in `OSTRO_COMMANDS` | None |
| Published code | The operator, with `OSTRO_CODE=yes` | Off |

## Task functions in loaded modules

The agent is started with the command of its [runner host](/learn/agents#the-runner-host-and-the-task-process), which names the modules:

```sh
ostro-agent python -m ostro.runner demo
```

The host imports these modules once, when it starts. A task runs only if it is a function that `task` made a task, in one of these modules or in a module that one of them imports. Nothing is imported because a flow names it. So publishing a flow cannot run the top level of whatever happens to be installed on the worker.

So a flow in a new module needs the runner host restarted with that module named. Until then its tasks fail with `the runner has not loaded this module: name it when the worker's runner is started`, followed by the module's name.

Two rules follow for your code.

- Importing a module has no side effects: no thread, no open file or connection, no network call. The host imports it once, and every task process starts from that copy.
- A task's work is in its function body. Its annotations are evaluated before the start, so they are plain types.

A published flow can use any task of a loaded module, with any arguments it likes. Name only modules for which that is acceptable.

## Listed programs

A [command task](/guides/command-tasks) names a program. The agent runs it only if the program is in its list:

```sh
OSTRO_COMMANDS="ostro-example-task add-one.sh"
```

The list holds names or absolute paths, separated by spaces. The first word of the task's command must be one of them exactly as written: `./add-one.sh` does not match `add-one.sh`. An entry with a `/` that is not an absolute path stops the agent from starting. Unset or empty, the worker runs no command task. A refused task fails with no retry:

```text
this worker does not run the program `ostro-example-task`: its operator lists the programs a task may run in OSTRO_COMMANDS
```

A listed program gets any arguments that a flow gives it.

::: warning Never list a shell or an interpreter
`sh`, `bash`, `python`, `env`, `xargs` and programs like them take code or a script's path as an argument. Listing one allows everything. Write a wrapper script for each job and list the script.
:::

The list decides what a flow can start. It does not restrict a program or a task function that already runs.

## Code that was published

Naming modules means that the workers' code and the flows are deployed apart. Published code removes that step. `python -m ostro compile --code DIR` packs the `.py` files under `DIR` into one file, at most 8 MiB, named by its SHA-256. `ostro-server put-flow` stores it in the bucket. Each version of the flow names its own file, so a run keeps the code of its version.

A worker runs such code only if its operator sets `OSTRO_CODE=yes` on the agent. The agent then needs the `OSTRO_S3_*` settings, with keys that may read the code. It tells the leader that it has the feature `code`, fetches each file once, and checks the SHA-256 before each use. Start the runner host of such a worker with libraries only. A module that the host has loaded and that the packed file also brings fails the task, or an old copy would run unseen.

With the setting off, tasks of such a flow [wait for a worker that has it](/learn/agents#what-an-agent-says-when-it-connects).

::: warning The setting moves who decides
Without it, whoever starts the worker decides what Python runs there. With it, whoever can publish a flow and write to the bucket runs any Python on the worker, as the agent's user. If an init process of the same user started the agent, as under `docker run --init`, a task can read the bucket's keys in the environment of that process. Then whoever has run one task can write to the bucket.
:::

That is why the setting is off by default, and why each worker has its own. Turn it on only where everyone who may publish may do anything that the worker can: that is everyone who reaches the server, or, where it asks who calls, everyone with the permission `publish`. A role counts for all flows, and signed code is not built.

[Publish code with a flow](/guides/published-code) has the steps.
