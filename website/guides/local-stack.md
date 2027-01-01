---
title: Run the local stack
description: Start a whole cluster on one machine with Docker Compose, run a flow on it and stop it.
---

# Run the local stack

The file `compose.yaml` at the root of the repository starts a whole cluster on one machine: Postgres, an object store, three servers and two agents that run the flows of `examples/demo.py`. You need Docker with Compose and a checkout of the repository. Run the commands below from its root.

::: warning
This is not a deployment. The servers ask nobody who they are, and the passwords and keys are written in `compose.yaml`. Use it only to try the system. %product% is an early prototype, not usable yet.
:::

## Start it

```sh
docker compose up -d --build
```

| Service | What it is |
| --- | --- |
| `postgres` | Postgres 17. It holds the journal, and a second database, `history`, with the runs that ended |
| `storage` | an S3-compatible object store |
| `server-1`, `server-2`, `server-3` | the [servers](/learn/leader-and-standbys): one leads, two are standbys |
| `agent-1`, `agent-2` | the [agents](/learn/agents), each with its worker, in the pool `default`, 8 tasks at a time each |
| `setup` | runs once: creates the bucket, sets the limits, publishes the flows and enables the features |
| `cli` | the command line. `up` does not start it; you use it with `docker compose run` |

The only ports published to your machine are those of the browser console, and only to `127.0.0.1`. Each server has its own:

- `http://localhost:7481`
- `http://localhost:7482`
- `http://localhost:7483`

Every server answers the console, a standby too. [Use the console](/guides/console) says what you find there.

## Know what was published

`setup` runs `examples/setup.sh` for the module `demo`. It publishes these flows:

| Flow | What it shows |
| --- | --- |
| `chain` | four Python tasks. The second fails its first attempt on purpose and is retried, and the third sleeps, 20 s unless you say otherwise |
| `orders` | a table passed by reference through the object store |
| `mixed` | tasks in Python, a compiled program and a shell script |
| `tick` | a schedule: it runs by itself every five minutes |

## Run a flow

Trigger a run. The arguments are the flow, a key that names the run, and the parameters as JSON:

```sh
docker compose run --rm cli trigger chain my-first-run '{"n": 3}'
docker compose run --rm cli trigger mixed my-second-run
```

Each command prints the run's id and the word `created`. With a key that has a run already, it prints that run's id and `existed`, and starts nothing.

Ask how the run is doing, with the id in place of `RUN`:

```sh
docker compose run --rm cli get-run RUN
```

The other client commands work the same way through `cli`. [Publish and run a flow](/guides/publish-and-run) goes through them.

## Read what a task printed

What a task prints goes to a log of its attempt, not to the container's log. The console shows it. While the attempt is on an agent, its files are there too:

```sh
docker compose exec agent-1 ls /var/lib/ostro/logs
```

After that the log is in the bucket, under `logs/`.

## Change a flow

The agents and `setup` mount `./examples`. After you change a flow there, publish it again and restart the agents:

```sh
docker compose run --rm setup && docker compose restart agent-1 agent-2
```

`setup` is safe to run again. The restart is needed because an agent's runner host loads its modules when it starts. A module other than `demo` has to be named in `compose.yaml`, in the command of `setup` and in the command of the agents.

The stack does not set `OSTRO_CODE`, so its workers run only the code they hold. See [Publish code with a flow](/guides/published-code).

## Stop it

```sh
docker compose down -v
```

This stops the stack and removes its volumes: the journal, the objects and the agents' directories are gone. If you have started the [server for signing in](/guides/browser-sign-in#try-it-on-the-local-stack), add `--profile signin` before `down`, so that it goes too.

## A stack with an old volume

The database `history` is made when the Postgres volume is new. A stack with a volume from before that needs it made once. Until then the stack works, and the console says that history does not answer.

```sh
docker compose exec postgres createdb -U postgres history
```
