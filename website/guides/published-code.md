---
title: Publish code with a flow
description: Let workers run the Python code that is published with a flow, instead of code built into their image.
---

# Publish code with a flow

By default a worker runs only the code that its runner host loaded. A worker whose operator allows it also runs code that is published with a flow. A changed task then reaches the worker with the next publish, with no new image and no restart.

::: warning
Whoever may publish and write in the bucket then runs any Python as the agent's user. There are no roles: whoever may call the servers may publish, and where they ask nobody who they are, that is whoever reaches them. This is off by default. Read [what you accept](#know-what-you-accept) before you turn it on.
:::

## Allow it on a worker

Set these for the agent:

| Setting | Value |
| --- | --- |
| `OSTRO_CODE` | `yes`. Any other value, apart from empty, stops the agent from starting |
| `OSTRO_S3_ENDPOINT`, `OSTRO_S3_BUCKET`, `OSTRO_S3_REGION`, `OSTRO_S3_KEY`, `OSTRO_S3_SECRET` | all five. The keys must be allowed to read `code/` |

At start the agent asks the store for a key under `code/` that nobody wrote. Any answer but "no such key" stops it from starting, and so does a store that does not answer.

Start the runner host of this worker with libraries only, and no module of your flows:

```text
ostro-agent python -m ostro.runner
```

A task whose module the host has loaded itself fails on this worker, which would otherwise run its own old copy. An `ostro` package from before published code is refused: the agent takes no work and says so in its log.

The local stack does not set `OSTRO_CODE`.

## Compile with the code

Use `--code` in place of `--image`, with the directory that holds your modules. From the root of the repository, with the SDK importable:

```sh
python -m ostro compile demo --code examples --pool default --out ir
```

```text
5 files under examples are not Python files: they are not packed
```

The command packs the `.py` files under the directory into one file, named by its SHA-256, and writes it to `ir/code/`. The version of each flow then names that file. The same files always give the same name.

Choose the directory with these rules in mind:

| Rule | |
| --- | --- |
| Packed | `.py` files only. Data files and compiled extensions are left out, and so are names that start with a dot and `__pycache__` |
| Refused | links; a subdirectory with `.py` files and no `__init__.py`; a top-level name of Python's standard library or of the SDK; more than 2,000 files; more than 8 MiB |
| `--out` | must be outside the `--code` directory |

A module that your flow imports from elsewhere is not packed. The command says so when it finds it under the current directory, and the worker must have it installed. Libraries that your tasks need must be on the worker too.

## Rule out a roll-back first

Publish packed code only once you have ruled out a roll-back of the servers to a build from before published code. Such a leader gives the task to any agent. An agent from before published code then runs the module that it holds under that name, and reports success. That is old code, with nothing to show it. An agent that knows published code and has `OSTRO_CODE` unset refuses the task instead.

## Publish it

```sh
ostro-server put-flow ir/chain.json
```

`put-flow` needs the `OSTRO_S3_*` settings here. It stores the packed file in the bucket as `code/` and the digest, and only then registers the flow. If it cannot store the file, the flow is not registered.

Then trigger runs as for any flow: see [Publish and run a flow](/guides/publish-and-run).

## Publish a new version

Change the code, compile and publish again. The agents keep running.

- New runs use the new version.
- A run triggered before the publish keeps its version, and that version's code, also if none of its tasks had started.

## Know what the worker checks

The agent fetches the file once for each digest, reads at most 8 MiB, and uses the bytes only if their SHA-256 is the digest. It keeps the file in `code/` under its own directory and checks it again before it starts a process with it. It empties `code/` when it starts. [What a worker runs](/learn/what-a-worker-runs) explains the rest.

## When a task does not run

| What you see | Why |
| --- | --- |
| The run waits, and the console says `Needs the feature code, which no agent of pool default has, of 2 connected.` (with your pool and number) | no agent of the pool has `OSTRO_CODE=yes` |
| The console says that the task was sent to an agent which has not accepted it, again and again | the store does not answer that agent, or refuses it. The task loses no retry, and nothing limits how often this repeats. It holds its slot and its limits nearly all that while. The agent's log says why |
| An attempt fails as the platform's failure | the bucket has no file under the digest, or other bytes, or the worker cannot keep the file. Until the feature `failure-cause` is enabled, this costs the task's own retries and no reason is kept |

One worker that cannot reach the bucket can keep such tasks from a worker that can. The leader offers work to the least loaded worker, and one that drops everything is seldom loaded. Up to 8 MiB must arrive within 5 s. On a slower link large code never arrives.

A disk that hangs while the agent looks at the file or writes it holds up that code until the disk answers or the agent restarts. A task that puts a pipe in the file's place can do the same. The agent checks or fetches eight digests at once, so eight held up like this stop all published code on that worker.

## Know what you accept

With `OSTRO_CODE=yes`, the one who decides what Python runs on the worker is no longer the one who starts the worker. It is whoever may publish.

- There are no roles. Where the servers ask nobody, whoever reaches the control port can publish. Where they ask who calls, everyone whom they let in can: a [token of the file](/guides/tokens), an agent's too, or a token that [your sign-in](/guides/sign-in) accepts.
- Publishing code also needs write access to the bucket. That comes with the first task: a task runs as the agent's user and, on Linux, can read the bucket's keys in the agent's environment.
- A task cannot put other code in the place of an existing version, because the digest is checked. It can store code of its own.
- A task that replaces the file on the worker between the check and the import is not stopped.
- Such a task can also end the agent, or write results in its name, also for other running attempts. Only another user for tasks would close that, and it is not built.

Turn it on only for workers whose publishers you trust with everything those workers can reach. Workers that several people share need roles that limit who publishes, and signed code. Neither is built.

The record behind this is `docs/adr/0026-published-code-on-a-worker.md`. [Measurements](/internals/measurements#published-code) has what a start of published code took.
