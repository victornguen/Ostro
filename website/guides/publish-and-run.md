---
title: Publish and run a flow
description: Compile a flow, publish it to a cluster, trigger a run, follow it and cancel it from the command line.
---

# Publish and run a flow

This guide takes a flow from a Python module to a run on a cluster. It assumes that the servers and agents are up. To get a cluster on your own machine, see [Run the local stack](/guides/local-stack).

::: warning
By default the servers ask nobody who they are, and whoever reaches the control port can publish, trigger and cancel. A cluster can ask who calls, by [a file of tokens](/guides/tokens) or [your sign-in](/guides/sign-in): then set `OSTRO_TOKEN_FILE` or `OSTRO_TOKEN` for these commands, and a call to the cluster needs a [role](/guides/roles) that allows it, except `leader` and `whoami`.
:::

## Point the command line at the cluster

The client commands are part of `ostro-server`. They talk to the servers that `OSTRO_SERVERS` names, separated by commas, or to `http://127.0.0.1:7400` if it is unset. They find the leader themselves.

```sh
export OSTRO_SERVERS=http://127.0.0.1:7400
ostro-server leader
```

`leader` prints the leader's epoch and address, or `nobody leads`.

The local stack publishes no server port. Run the commands inside it, as in `docker compose run --rm cli leader`.

## Compile the flow

To compile, you need Python 3.12 with the SDK, and your module must be importable. In a checkout of the repository, for the flows in `examples/`:

```sh
(cd python && uv sync --locked) && . python/.venv/bin/activate
export PYTHONPATH=$PWD/python:$PWD/examples
python -m ostro compile demo --image local --pool default --out ir
```

This command reads the module `demo` and writes into `ir`:

- one `FLOW.json` for each flow in the module;
- `limits.json`, the limits that the tasks name and their capacities;
- `source/`, the source of the tasks, for the console.

`--pool` names the pool of agents that runs the tasks. `--image` names the workers' image that holds the code. To publish the code with the flow instead, use `--code`: see [Publish code with a flow](/guides/published-code).

## Give the workers the code

With `--image`, a worker runs what its own runner host loaded. Name the module when you start the agent's runner host:

```text
ostro-agent python -m ostro.runner demo
```

The agent reads its name, directory, servers and pool from [its settings](/reference/settings). After you change the code, restart the agent so that the runner loads the new version.

## Publish

`ostro-server check-flow ir/chain.json` runs the server's checks on a flow without a server. Create the limits first, one command for each entry of `limits.json`, then publish each flow:

```sh
ostro-server set-limit NAME CAPACITY
ostro-server put-flow ir/chain.json
```

A task that names a limit which does not exist waits until the limit is created. See [Limits](/learn/limits).

With the `OSTRO_S3_*` settings set, `put-flow` first stores the tasks' source in the bucket, and the console can then show it. Without them it publishes the flow and says that the source is not published.

When you publish a changed flow with `put-flow`, new runs use that version. The local stack publishes with `examples/setup.sh`. After you change a flow there, run `setup` again and restart the agents:

```sh
docker compose run --rm setup && docker compose restart agent-1 agent-2
```

### Enable features once

Enable each feature once for the cluster, when every node runs a build that knows it. You cannot undo this step.

```sh
ostro-server enable-feature failure-cause
ostro-server enable-feature attempt-times
ostro-server enable-feature schedule-pause
ostro-server enable-feature secrets
```

| Feature | What it gives |
| --- | --- |
| `failure-cause` | a failure says whether the task or the platform caused it, and the two are counted apart |
| `attempt-times` | the times of attempts are kept, which the console draws |
| `schedule-pause` | a flow's schedule can be [paused](/guides/pause-a-schedule) |
| `secrets` | tasks can declare [secrets](/guides/secrets-and-connections) |

## Trigger a run

```sh
ostro-server trigger chain my-first-run '{"n": 3}'
```

The arguments are the flow, the key and, optionally, the parameters as JSON. A parameter that you leave out takes its default. You must give a parameter that has no default.

The command prints the run's id, a tab, and `created` or `existed`. A key names one run of a flow: the same key again prints the run that exists and starts nothing. The server refuses a key in the form of a scheduled run's key, the text of a due time.

## Look at it

```sh
ostro-server get-run 42
```

Here `42` stands for the id that `trigger` printed. The first line holds the run's state, the flow and the key. Then comes a line for each task with its id, state and number of attempts.

| Run state | Meaning |
| --- | --- |
| `queued` | waits for its turn |
| `running` | under way |
| `cancelling` | told to stop, tasks still ending |
| `succeeded`, `failed`, `cancelled` | ended |

A task is `pending`, `ready`, `assigned`, `running`, `retry_wait`, `succeeded`, `failed`, `not_taken`, `upstream_failed`, `cancelling` or `cancelled`. [Runs and attempts](/learn/runs-and-attempts) says what these mean.

For a run that has ended, `get-run` prints only its state, and a server remembers the state of only a limited number of ended runs. For an older one it answers that it does not have the run. The [console](/guides/console) shows ended runs from history, where history is kept.

`get-run` does not say why a task waits, and there is no command that lists runs. Use the console for both.

## Cancel it

```sh
ostro-server cancel 42
```

The command prints nothing when it succeeds. Tasks that have not started will not run. The leader tells running tasks to stop, and the run is `cancelling` until they have stopped.

## Run it again

There is no command that runs an old run again. Trigger the flow with a new key and the same parameters:

```sh
ostro-server trigger chain my-first-run-again '{"n": 3}'
```

The new run takes the current version of the flow, which may differ from that of the old run.

## Stop new runs

```sh
ostro-server deactivate chain
```

After this, the server refuses `trigger` for the flow. Publishing the flow with `put-flow` makes it active again. To stop only the scheduled runs, [pause the schedule](/guides/pause-a-schedule) instead.

Every command and setting is in the [command line reference](/reference/cli).
